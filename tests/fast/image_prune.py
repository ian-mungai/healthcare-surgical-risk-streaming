"""The operator's one command that removes the image tags of finished runs: ``python -m tests.fast.image_tag prune --registry <registry.jsonl> ...``.

A run never removes an image tag (owner decision B, Dec 15 2026): each tag that a runner builds is unique to its run, is named in the run's kept registry
file and stays. This module is how the operator removes them, once, on purpose. No runner, teardown step or test path calls it; its own tests call it with a
stand-in for Docker.

It removes a tag only when all of this holds: the registry file lists the tag as the run's (``Registry.owns``: marked free before its build, and not
refused), the tag's name holds the run's token, the tag carries the project's run label with that token, and no container, running or stopped, has the tag
as an ancestor. The removal is ``docker image rm <exact tag>``: never by image ID, never with force. Every read of the first pass comes before the first
removal. A registry file that cannot be read whole, or that holds an image build with no outcome line (its build may still make its tag), ends the command
before anything is sent. A reply of any command that is not whole (``whole``: a timeout, a client that a signal ended, a cut, any text that is none of
Docker's whole answers to that command, ``ANSWERS``) stops every later removal, and the tags that were not read back as gone count as kept. The last Docker
commands of the whole prune are its final pass (``read_again``): an inspect of each tag of a lost or unproven build read as absent or removed, then one
listing of them all; a tag is gone only when both say so. A tag published after its own inspect and dropped from a cut listing is not seen. The console
gives counts only, each of distinct tags and never a tag name, and the exit code is non-zero when any listed tag is left.

Recorded limit: a tag that its build publishes after the final pass, before or after the command returns, is not seen.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from pathlib import Path
from typing import TextIO

from tests.fast import run_registry

COMMAND_SECONDS = 120.0
# The listing of the containers that have the tag as an ancestor, stopped ones too, with their whole IDs.
ANCESTORS = ["ps", "--all", "--quiet", "--no-trunc", "--filter"]
CONTAINER_ID_LENGTH = 64
HEX = frozenset("0123456789abcdef")
REMOVABLE, USED, FOREIGN, GONE, KEPT, REMOVED = "removable", "used", "foreign", "gone", "kept", "removed"
# Docker's whole answers to the commands of this module, the one table that says what a reply may be: the command, the exit code, and standard output and
# standard error each in full, as a pattern in which ``{name}`` stands for an exact tag that the command names. A reply that no row matches whole says
# nothing of the engine, and neither does a listing of names that gives a name twice. The one answer that is not a row is an inspect that exits 0, whose
# output is the tag's labels (``run_registry.whole_labels``).
# The sources of the forms, in Docker's own code:
# - A missing name: moby ``daemon/images/image.go`` ("No such image: <name>"), which the client prints after "Error response from daemon: " and an older
#   client after "Error: ". A formatted inspect prints an empty line on standard output beside it (docker/cli ``cli/command/inspect/inspector.go``).
# - A listing of names: docker/cli ``cli/command/image/list.go`` with a reference filter for each name and the format ``{{.Repository}}:{{.Tag}}``. The
#   engine lists a tag that any of the filters names (moby ``daemon/images/image_list.go``), one line a tag.
# - A listing of containers: docker/cli ``cli/command/container/list.go`` with ``--quiet --no-trunc``, one 64-character ID a line.
# - A removed tag: docker/cli ``cli/command/image/remove.go``, ``Untagged: <name>``, then, when the tag was its image's last, one whole
#   ``Deleted: sha256:<64 hex>`` line for the image and for each layer that went with it. Another reference, or any other line, stops the removals; the
#   read-back of each tag still decides whether it is gone.
# - A tag in use: moby ``daemon/images/image_delete.go``, the conflict of a reference whose image a container uses, with both IDs cut to 12 characters
#   (``stringid.TruncateID``), in the words of Docker Engine 29.10.1 on the project's test VM (lead probe, Dec 15 2026): the name is not quoted.
ANSWERS: tuple[tuple[tuple[str, ...], int, str, str], ...] = (
    (("image", "inspect"), 1, "\n?", "Error response from daemon: No such image: {name}\n"),
    (("image", "inspect"), 1, "\n?", "Error: No such image: {name}\n"),
    (("image", "ls"), 0, "(?:{name}\n)*", ""),
    (("ps",), 0, "(?:[0-9a-f]{64}\n)*", ""),
    (("image", "rm"), 0, "Untagged: {name}\n(?:Deleted: sha256:[0-9a-f]{64}\n)*", ""),
    (
        ("image", "rm"),
        1,
        "",
        "Error response from daemon: conflict: unable to delete {name} \\(must be forced\\) - "
        "container [0-9a-f]{12} is using its referenced image [0-9a-f]{12}\n",
    ),
)


class NoAnswer(Exception):
    """A read or a removal whose reply is lost, cut or unclean: it proves nothing."""


def named(words: list[str]) -> list[str]:
    """The tags that the command ``words`` of this module names: the values of a listing's reference filters, else the command's last word."""
    return [word.removeprefix("reference=") for word in words if word.startswith("reference=")] or words[-1:]


def listing_of(names: Sequence[str]) -> list[str]:
    """The one listing of the tags ``names``: the exact-name listing of the first, with a reference filter more for each other one."""
    others = [word for name in names[1:] for word in ("--filter", f"reference={name}")]
    return [*run_registry.listing_words("image", names[0]), *others]


def whole(words: list[str], reply: tuple[int, str, str]) -> bool:
    """Whether ``reply`` is a whole answer of Docker to the command ``words`` of this module: a row of ``ANSWERS`` for that command and its tag, or the labels
    of an inspect that exits 0."""
    code, out, err = reply
    if words[:2] == ["image", "inspect"] and code == 0:
        return not err and run_registry.whole_labels(out) is not run_registry.NOT_WHOLE
    lines = out.splitlines()
    if words[:2] == ["image", "ls"] and len(lines) != len(set(lines)):
        return False
    name = "(?:" + "|".join(re.escape(each) for each in named(words)) + ")"
    return any(
        tuple(words[: len(command)]) == command
        and code == exit_code
        and re.fullmatch(output.replace("{name}", name), out) is not None
        and re.fullmatch(error.replace("{name}", name), err) is not None
        for command, exit_code, output, error in ANSWERS
    )


def answering(read: run_registry.Reader) -> run_registry.Reader:
    """``read`` as a reader that raises ``NoAnswer`` for every reply that is not whole (``whole``): a later step never decides from such a reply."""

    def call(words: list[str]) -> tuple[int, str, str]:
        reply = read(words)
        if not whole(words, reply):
            raise NoAnswer
        return reply

    return call


def container_ids(reply: tuple[int, str, str]) -> list[str]:
    """The IDs of a whole, clean listing of containers (``--quiet --no-trunc``): exit 0, no error text, and each line a whole ID with its line break."""
    code, out, err = reply
    lines = out.splitlines(keepends=True)
    whole = code == 0 and not err and all(len(line) == CONTAINER_ID_LENGTH + 1 and line.endswith("\n") and set(line[:-1]) <= HEX for line in lines)
    if not whole:
        raise NoAnswer
    return [line[:-1] for line in lines]


def assess(read: run_registry.Reader, name: str, run: str) -> str:
    """What the prune does with the tag ``name`` of the run ``run``, from reads alone: gone already, not carrying the run's label, used by a container or
    removable."""
    labels = run_registry.present_labels(read, "image", name)
    if labels is None:
        return GONE
    if labels.get(run_registry.RUN_LABEL) != run:
        return FOREIGN
    return USED if container_ids(read([*ANCESTORS, f"ancestor={name}"])) else REMOVABLE


def listed(paths: Sequence[Path]) -> tuple[dict[str, str], set[str], int, int, int]:
    """The tags that the registry files list as the run's, each with its run's token, those of them whose build some file does not show as returned (lost, or
    unproven with no launch or one that never started), the number of listed tags that no file lists as the run's, the number of files that cannot be read
    whole and the number of files that hold an image build with no outcome line. A tag counts once, however many files list it."""
    tags: dict[str, str] = {}
    unproven: set[str] = set()
    others: set[str] = set()
    unreadable = pending = 0
    for path in dict.fromkeys(paths):
        try:
            registry = run_registry.Registry.load(path)
        except OSError, ValueError:
            unreadable += 1
            continue
        pending += any(registry.awaiting(entry) for entry in registry.entries("image"))
        for entry in registry.entries("image"):
            if registry.owns(entry) and not registry.refused(entry) and registry.run in entry.name and ":" in entry.name:
                tags.setdefault(entry.name, registry.run)
                if not registry.returned(entry):
                    unproven.add(entry.name)
            else:
                others.add(entry.name)
    return tags, unproven, len(others - tags.keys()), unreadable, pending


def prune_images(paths: Sequence[Path], read: run_registry.Reader, out: TextIO) -> int:
    """Remove the image tags that the registry files in ``paths`` list, as the module's text says; write the counts to ``out``; give 0 when no listed tag
    is left and 1 otherwise."""
    tags, unproven, foreign, unreadable, pending = listed(paths)
    if unreadable:
        out.write(f"registry files unreadable: {unreadable}\nimage tags removed: 0\n")
        return 1
    if pending:
        out.write(f"registry files with a pending image build: {pending}\n")
        return summary(out, 0, foreign + len(tags), 0)
    reader = answering(read)
    try:
        found = {name: assess(reader, name, run) for name, run in tags.items()}
    except (NoAnswer, *run_registry.NO_ANSWER):
        return summary(out, 0, foreign + len(tags), 0)
    for name in [name for name, state in found.items() if state == REMOVABLE]:
        try:
            code, _, _ = reader(["image", "rm", name])
            # The one whole answer with another exit code than 0 is Docker's conflict: the tag is kept.
            left = code != 0 or run_registry.present_labels(reader, "image", name) is not None
        except (NoAnswer, *run_registry.NO_ANSWER):
            break
        found[name] = KEPT if left else REMOVED
    read_again(reader, found, unproven)
    states = list(found.values())
    kept = foreign + sum(state not in (REMOVED, GONE) for state in states)
    return summary(out, states.count(REMOVED), kept, states.count(GONE))


def read_again(read: run_registry.Reader, found: dict[str, str], unproven: set[str]) -> None:
    """The final pass, the last Docker commands of the whole prune, for every tag of a lost or unproven build (``unproven``) that was read as absent: first
    an inspect of each, whose only answer of absence is Docker's explicit No such image, then one listing of them all, the last command, because a build can
    publish its tag while another tag is read. A tag stays gone only when its inspect proved it absent and the listing does not name it; any other tag,
    and every tag of an inspect or a listing with no whole answer, is ``KEPT`` in ``found`` (a listing that exits 0 with a row missing reads as one of an
    absent tag, so it alone proves nothing). A tag published after its inspect and dropped from a cut listing, or published after the listing, is not
    seen."""
    names = [name for name, state in found.items() if name in unproven and state in (GONE, REMOVED)]
    if not names:
        return
    absent: set[str] = set()
    for name in names:
        try:
            code, _, _ = read(run_registry.inspect_words("image", name))
        except (NoAnswer, *run_registry.NO_ANSWER):
            continue
        if code == 1:
            absent.add(name)
    try:
        _, out, _ = read(listing_of(names))
        listed = set(out.splitlines())
    except (NoAnswer, *run_registry.NO_ANSWER):
        listed = set(names)
    for name in names:
        if name in listed or name not in absent:
            found[name] = KEPT


def summary(out: TextIO, removed: int, kept: int, gone: int) -> int:
    out.write(f"image tags removed: {removed}\nimage tags kept: {kept}\nimage tags gone already: {gone}\n")
    return 1 if kept else 0

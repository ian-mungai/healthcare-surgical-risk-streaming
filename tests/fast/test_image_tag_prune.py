"""The operator's one command that removes the image tags of finished runs: ``python -m tests.fast.image_tag prune --registry <registry.jsonl> ...``.

A run never removes an image tag (owner decision B, Dec 15 2026). This command is the one explicit way to remove them, and it is the operator's: no runner,
teardown or test path calls it. It removes only a tag that a given registry file lists as the run's (marked free before its build, not refused), that carries
the project's run label with the run's token, and that no container, running or stopped, uses. It removes by the exact tag, never by image ID and never with
force. It removes nothing on an unreadable or partial registry file, or on a reply that is lost, cut or unclean: the reads all come first, and one that does
not answer cleanly ends the command before any removal. It says on the console only how many tags it removed and kept, never which, and it exits non-zero
when any listed tag is left. Docker is a stand-in (``Daemon``): no image is built and no Docker runs.
"""

from __future__ import annotations

import ast
import contextlib
import io
import json
import re
import signal
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path

from scripts.process import TimeoutExpired
from tests.fast import admitted_launch, image_prune, image_tag, run_registry

FAST = Path(__file__).resolve().parent
RUN = "0a1b2c3d"
OTHER_RUN = "4e5f6a7b"
LABEL_KEY = run_registry.RUN_LABEL
NAME = f"surgical-risk-spark:p2-catalog-{RUN}"
SECOND = f"surgical-risk-spark:p2-lab-{RUN}"
THIRD = f"surgical-risk-spark:p2-decode-{OTHER_RUN}"
IMAGE_ID = "sha256:" + "ab" * 32
HEX_ID = "cd" * 32


def conflict_of(name: str) -> str:
    """Docker's whole refusal of the removal of ``name`` while a container uses it, written here and not read from the code under test: the text of
    Docker Engine 29.10.1 on the project's test VM (lead probe, Dec 15 2026), whose name is not quoted."""
    start = f"Error response from daemon: conflict: unable to delete {name} (must be forced)"
    return f"{start} - container {HEX_ID[:12]} is using its referenced image {'ab' * 6}\n"


class Daemon:
    """A Docker stand-in with image tags (labels and the image behind each), containers and every command it was sent. ``faults`` are consulted first for each
    command: one returns a reply, raises, or answers ``None`` to let the command through."""

    def __init__(self) -> None:
        self.tags: dict[str, dict[str, str]] = {}
        self.containers: list[tuple[str, str, bool]] = []
        self.commands: list[list[str]] = []
        self.removals: list[list[str]] = []
        self.faults: list[Callable[[list[str]], tuple[int, str, str] | None]] = []
        # A removal that exits 0 and leaves the tag, as an engine that refuses silently.
        self.keeps = False

    def add(self, name: str, labels: dict[str, str] | None = None) -> None:
        self.tags[name] = {LABEL_KEY: RUN} if labels is None else labels

    def use(self, name: str, *, running: bool) -> None:
        self.containers.append((HEX_ID, name, running))

    def __call__(self, words: list[str]) -> tuple[int, str, str]:
        self.commands.append(words)
        for fault in self.faults:
            reply = fault(words)
            if reply is not None:
                return reply
        if words[:2] == ["image", "inspect"]:
            return self.inspect(words[-1])
        if words[:2] == ["image", "ls"]:
            # As the engine: a tag is listed when any of the reference filters names it.
            names = [word.removeprefix("reference=") for word in words if word.startswith("reference=")]
            return 0, "".join(f"{name}\n" for name in names if name in self.tags), ""
        if words[:1] == ["ps"]:
            wanted = next(word.removeprefix("ancestor=") for word in words if word.startswith("ancestor="))
            every = "--all" in words
            return 0, "".join(f"{ident}\n" for ident, name, running in self.containers if name == wanted and (every or running)), ""
        if words[:2] == ["image", "rm"]:
            return self.remove(words)
        return 1, "", f"unexpected command: {words[:2]}\n"

    def inspect(self, name: str) -> tuple[int, str, str]:
        if name not in self.tags:
            return 1, "", f"Error response from daemon: No such image: {name}\n"
        return 0, json.dumps(self.tags[name] or None) + "\n", ""

    def remove(self, words: list[str]) -> tuple[int, str, str]:
        self.removals.append(words)
        name = words[-1]
        if name not in self.tags:
            return 1, "", f"Error response from daemon: No such image: {name}\n"
        if any(used == name for _, used, _ in self.containers):
            return 1, "", conflict_of(name)
        if not self.keeps:
            del self.tags[name]
        return 0, f"Untagged: {name}\n", ""


def whole_answer(text: str) -> Callable[[], tuple[int, str, str]]:
    """A reply that exits 0 with ``text`` on standard output and nothing on standard error."""
    return lambda: (0, text, "")


def fail_on(prefix: list[str], reply: Callable[[], tuple[int, str, str]]) -> Callable[[list[str]], tuple[int, str, str] | None]:
    """A fault for each command that starts with ``prefix``: ``reply`` answers it, or raises."""

    def fault(words: list[str]) -> tuple[int, str, str] | None:
        return reply() if words[: len(prefix)] == prefix else None

    return fault


def timing_out() -> tuple[int, str, str]:
    raise TimeoutExpired(["docker"], 1)


class WithRegistries(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="prune_")))
        self.daemon = Daemon()
        self.out = io.StringIO()
        self.count = 0

    def registry(self, run: str, built: dict[str, dict[str, str]], *, refused: tuple[str, ...] = ()) -> Path:
        """A registry file of the run ``run`` in a folder of its own: each tag of ``built`` is built through the shared build (marked free, launched, left
        with its labels), and each of ``refused`` was there before its build, so the run is refused it."""
        self.count += 1
        folder = self.folder / f"run{self.count}"
        folder.mkdir()
        registry = run_registry.Registry(folder, run)
        for name in refused:
            self.daemon.tags[name] = {}
            self.assertIsNone(image_tag.built_image(registry, name, lambda _entry: 0, self.daemon))

        for name, labels in built.items():

            def build(_entry: run_registry.Entry, name: str = name, labels: dict[str, str] = labels) -> int:
                self.daemon.tags[name] = labels
                return 0

            self.assertEqual(0, image_tag.built_image(registry, name, build, self.daemon))
        self.daemon.commands.clear()
        return registry.path

    def prune(self, *paths: Path) -> int:
        return image_prune.prune_images(list(paths), self.daemon, self.out)

    def console(self) -> str:
        return self.out.getvalue()

    def counts(self) -> dict[str, int]:
        """The numbers that the console gives, by their words (``removed``, ``kept``, ``gone already``, ``unreadable``)."""
        return {label: int(number) for label, number in re.findall(r"^(?:image tags|registry files) ([a-z ]+): (\d+)$", self.console(), re.MULTILINE)}


class Removal(WithRegistries):
    def test_a_tag_of_the_run_that_no_container_uses_is_removed_and_the_exit_is_zero(self) -> None:
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
        self.assertEqual(0, self.prune(path))
        self.assertEqual({}, self.daemon.tags)
        self.assertEqual(1, self.counts()["removed"])
        self.assertEqual(0, self.counts()["kept"])

    def test_the_removal_is_by_the_exact_tag_with_no_flag_and_no_image_id(self) -> None:
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
        self.prune(path)
        self.assertEqual([["image", "rm", NAME]], self.daemon.removals)
        for words in self.daemon.commands:
            self.assertNotIn(IMAGE_ID, words)
            self.assertFalse([word for word in words if word in ("-f", "--force") or word.startswith("sha256:")], f"a command forces or names an ID: {words}")
        self.assertNotIn("rmi", [words[0] for words in self.daemon.commands])

    def test_a_tag_that_a_container_uses_is_kept_whether_it_runs_or_not(self) -> None:
        for running in (True, False):
            with self.subTest(running=running):
                self.setUp()
                path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
                self.daemon.use(NAME, running=running)
                self.assertNotEqual(0, self.prune(path))
                self.assertEqual([], self.daemon.removals)
                self.assertIn(NAME, self.daemon.tags)
                self.assertEqual(1, self.counts()["kept"])

    def test_a_tag_without_the_run_label_or_with_another_runs_token_is_kept(self) -> None:
        for labels in ({}, {LABEL_KEY: OTHER_RUN}, {"other.label": RUN}, {LABEL_KEY: f"{RUN}x"}):
            with self.subTest(labels=labels):
                self.setUp()
                path = self.registry(RUN, {NAME: labels})
                self.assertNotEqual(0, self.prune(path))
                self.assertEqual([], self.daemon.removals)
                self.assertIn(NAME, self.daemon.tags)

    def test_a_tag_that_the_run_was_refused_is_never_read_or_removed(self) -> None:
        """A tag that was there before the build is not the run's, whatever its labels say."""
        path = self.registry(RUN, {}, refused=(NAME,))
        self.daemon.tags[NAME] = {LABEL_KEY: RUN}
        self.assertNotEqual(0, self.prune(path))
        self.assertEqual([], self.daemon.commands, "a command was sent about a tag that the run does not own")
        self.assertIn(NAME, self.daemon.tags)

    def test_only_the_tags_that_the_files_list_are_removed(self) -> None:
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
        self.daemon.add(SECOND)
        self.daemon.add(THIRD, {LABEL_KEY: OTHER_RUN})
        self.assertEqual(0, self.prune(path))
        self.assertEqual({SECOND, THIRD}, set(self.daemon.tags))

    def test_a_tag_that_is_already_gone_is_no_left_tag(self) -> None:
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
        del self.daemon.tags[NAME]
        self.assertEqual(0, self.prune(path))
        self.assertEqual([], self.daemon.removals)
        self.assertEqual(1, self.counts()["gone already"])

    def test_several_registry_files_are_pruned_and_a_tag_in_two_is_removed_once(self) -> None:
        first = self.registry(RUN, {NAME: {LABEL_KEY: RUN}, SECOND: {LABEL_KEY: RUN}})
        other = self.registry(OTHER_RUN, {THIRD: {LABEL_KEY: OTHER_RUN}})
        self.assertEqual(0, self.prune(first, other, first))
        self.assertEqual({}, self.daemon.tags)
        self.assertEqual(3, len(self.daemon.removals))

    def test_a_removal_that_exits_zero_and_leaves_the_tag_is_a_left_tag_and_the_next_tag_goes_on(self) -> None:
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}, SECOND: {LABEL_KEY: RUN}})
        self.daemon.keeps = True
        self.assertNotEqual(0, self.prune(path))
        self.assertEqual(2, self.counts()["kept"])
        self.assertEqual(2, len(self.daemon.removals), "a clean refusal of one tag stopped the others")

    def test_the_console_names_no_tag(self) -> None:
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}, SECOND: {}})
        self.prune(path)
        for text in (NAME, SECOND, RUN, "surgical"):
            self.assertNotIn(text, self.console())
        self.assertEqual(1, self.counts()["removed"])
        self.assertEqual(1, self.counts()["kept"])


class NoAnswer(WithRegistries):
    """Nothing is removed on a registry that cannot be read whole, or on any reply that is lost, cut or unclean."""

    def test_an_unreadable_or_partial_registry_removes_nothing_from_any_file(self) -> None:
        good = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
        whole = good.read_text()
        damaged = {
            "missing": self.folder / "none" / "registry.jsonl",
            "empty": self.folder / "empty.jsonl",
            "a line cut before its end": self.folder / "cut.jsonl",
            "a line of no known form": self.folder / "form.jsonl",
        }
        damaged["empty"].write_text("")
        damaged["a line cut before its end"].write_text(whole[: whole.rindex("\n") - 5])
        damaged["a line of no known form"].write_text(whole + '{"event": "delete", "number": 1}\n')
        for case, path in damaged.items():
            with self.subTest(case):
                self.out = io.StringIO()
                self.assertNotEqual(0, self.prune(good, path))
                self.assertEqual([], self.daemon.removals)
                self.assertEqual([], self.daemon.commands, "a command was sent though a registry file could not be read whole")
                self.assertIn(NAME, self.daemon.tags)

    def test_a_reply_that_is_lost_cut_or_unclean_ends_the_command_before_any_removal(self) -> None:
        """Both tags are healthy, so a removal would have been right for each: the lost read of one stops the other too."""
        replies: dict[str, Callable[[], tuple[int, str, str]]] = {
            "a timeout": timing_out,
            "a client that a signal ended": lambda: (-signal.SIGTERM, "", ""),
            "an error text on a successful read": lambda: (0, "", "Error response from daemon: i/o timeout\n"),
        }
        for command in (["image", "inspect"], ["image", "ls"], ["ps"]):
            for case, reply in replies.items():
                with self.subTest(command=command[-1], reply=case):
                    self.setUp()
                    path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}, SECOND: {LABEL_KEY: RUN}})
                    self.daemon.faults.append(fail_on([*command], reply))
                    self.assertNotEqual(0, self.prune(path))
                    self.assertEqual([], self.daemon.removals)
                    self.assertEqual({NAME, SECOND}, set(self.daemon.tags))
                    self.assertEqual(2, self.counts()["kept"])

    def test_a_listing_of_containers_that_is_cut_removes_nothing(self) -> None:
        """The listing that shows whether a container uses the tag is cut before its line break, or in the middle of an ID: it is no answer."""
        for cut in (HEX_ID[:20], f"{HEX_ID}\n{HEX_ID[:5]}", HEX_ID, "not an id\n", f"{HEX_ID}\n\n"):
            with self.subTest(cut=cut[:12]):
                self.setUp()
                path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
                self.daemon.faults.append(fail_on(["ps"], whole_answer(cut)))
                self.assertNotEqual(0, self.prune(path))
                self.assertEqual([], self.daemon.removals)
                self.assertIn(NAME, self.daemon.tags)

    def test_a_label_reply_that_is_cut_removes_nothing(self) -> None:
        for cut in ('{"surgical-risk.run": "0a1b', '{"surgical-risk.run": "0a1b2c3d"}', "[1]\n", ""):
            with self.subTest(cut=cut[:12]):
                self.setUp()
                path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
                self.daemon.faults.append(fail_on(["image", "inspect"], whole_answer(cut)))
                self.assertNotEqual(0, self.prune(path))
                self.assertEqual([], self.daemon.removals)

    def test_a_removal_whose_reply_is_lost_ends_the_command_and_keeps_every_later_tag(self) -> None:
        for case, reply in {"a timeout": timing_out, "a client that a signal ended": lambda: (-signal.SIGTERM, "", "")}.items():
            with self.subTest(case):
                self.setUp()
                path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}, SECOND: {LABEL_KEY: RUN}})
                self.daemon.faults.append(fail_on(["image", "rm"], reply))
                self.assertNotEqual(0, self.prune(path))
                self.assertEqual([], self.daemon.removals, "the lost reply was followed by another removal")
                self.assertEqual(2, self.counts()["kept"])
                self.assertEqual(1, len([words for words in self.daemon.commands if words[:2] == ["image", "rm"]]))

    def test_a_removal_that_answers_and_a_read_after_it_that_is_lost_ends_the_command(self) -> None:
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}, SECOND: {LABEL_KEY: RUN}})
        sent: list[list[str]] = []

        def after_removal(words: list[str]) -> tuple[int, str, str] | None:
            sent.append(words)
            removed = any(each[:2] == ["image", "rm"] for each in sent)
            return timing_out() if removed and words[:2] == ["image", "inspect"] else None

        self.daemon.faults.append(after_removal)
        self.assertNotEqual(0, self.prune(path))
        self.assertEqual(1, len(self.daemon.removals), "a removal followed a read that was lost")
        self.assertEqual(2, self.counts()["kept"], "the tag whose removal could not be read back is no removed tag")
        self.assertEqual(0, self.counts()["removed"])


def nth(number: int, reply: Callable[[], tuple[int, str, str]], daemon: Daemon) -> Callable[[list[str]], tuple[int, str, str] | None]:
    """A fault for the command number ``number`` (from 1) that ``daemon`` is sent: the daemon does what the command says, and ``reply`` answers in its place,
    or raises. So the client loses or cuts the reply of a command that the engine carried out."""

    def fault(words: list[str]) -> tuple[int, str, str] | None:
        if len(daemon.commands) != number:
            return None
        if words[:2] == ["image", "rm"]:
            daemon.remove(words)
        return reply()

    return fault


def answer(code: int, out: str, err: str) -> Callable[[], tuple[int, str, str]]:
    return lambda: (code, out, err)


class IncompleteReplies(WithRegistries):
    """Round 10, finding 2: a reply of any command of the prune that is not whole stops every later removal, whichever command it is and whatever the engine
    did with it."""

    NOT_WHOLE: dict[str, Callable[[], tuple[int, str, str]]] = {
        "a timeout": timing_out,
        "a client that a signal ended": answer(-signal.SIGTERM, "", ""),
        "unexpected EOF": answer(1, "", "unexpected EOF\n"),
        "a lost connection": answer(1, "", "error during connect: EOF\n"),
        "an error text beside exit 0": answer(0, "", "unexpected EOF\n"),
        "nonzero with no text": answer(1, "", ""),
        "another exit status": answer(125, "", "Error response from daemon: the engine is restarting\n"),
        "output cut before its line break": answer(0, "Untagged: surgical-risk-sp", ""),
        "error text cut before its line break": answer(1, "", "Error response from daemon: No such image: surgical-risk-sp"),
    }
    # The commands of a clean prune of two tags: three reads of each, then for each the removal and the two reads that show it gone.
    COMMANDS = 12

    def two(self) -> Path:
        self.setUp()
        return self.registry(RUN, {NAME: {LABEL_KEY: RUN}, SECOND: {LABEL_KEY: RUN}})

    def test_the_clean_prune_of_two_tags_sends_the_commands_that_the_table_counts(self) -> None:
        self.assertEqual(0, self.prune(self.two()))
        self.assertEqual(self.COMMANDS, len(self.daemon.commands))

    def test_no_removal_follows_a_reply_that_is_not_whole_at_any_command(self) -> None:
        for number in range(1, self.COMMANDS + 1):
            for case, reply in self.NOT_WHOLE.items():
                with self.subTest(command=number, reply=case):
                    path = self.two()
                    self.daemon.faults.append(nth(number, reply, self.daemon))
                    code = self.prune(path)
                    after = [words for words in self.daemon.commands[number:] if words[:2] == ["image", "rm"]]
                    self.assertEqual([], after, "a removal followed a reply that was not whole")
                    self.assertNotEqual(0, code, "the command exited 0 after a reply that was not whole")
                    self.assertGreaterEqual(self.counts()["kept"], 1)
                    for text in (NAME, SECOND, RUN, "surgical"):
                        self.assertNotIn(text, self.console())

    def test_a_removal_reply_that_is_cut_stops_the_second_removal(self) -> None:
        for cut in ("", "Untag", f"Untagged: {NAME}", f"Untagged: {NAME}\nDeleted: sha256:abab", f"Deleted: {IMAGE_ID}\n", "another text\n"):
            with self.subTest(cut=cut[:20]):
                path = self.two()
                self.daemon.faults.append(nth(7, answer(0, cut, ""), self.daemon))
                self.assertNotEqual(0, self.prune(path))
                self.assertEqual([["image", "rm", NAME]], self.daemon.removals)
                self.assertIn(SECOND, self.daemon.tags)
                self.assertEqual({"removed": 0, "kept": 2, "gone already": 0}, self.counts())

    def test_an_inspect_that_ends_in_unexpected_eof_before_an_empty_listing_removes_no_other_tag(self) -> None:
        """The listing alone would read the tag as gone already, and the prune would go on to remove the other one."""
        path = self.two()
        del self.daemon.tags[NAME]
        self.daemon.faults.append(nth(1, answer(1, "", "unexpected EOF\n"), self.daemon))
        self.assertNotEqual(0, self.prune(path))
        self.assertEqual([], self.daemon.removals)
        self.assertIn(SECOND, self.daemon.tags)

    def test_a_read_back_that_ends_in_unexpected_eof_before_an_empty_listing_stops_the_next_removal(self) -> None:
        path = self.two()
        self.daemon.faults.append(nth(8, answer(1, "", "unexpected EOF\n"), self.daemon))
        self.assertNotEqual(0, self.prune(path))
        self.assertEqual([["image", "rm", NAME]], self.daemon.removals)
        self.assertIn(SECOND, self.daemon.tags)
        self.assertEqual({"removed": 0, "kept": 2, "gone already": 0}, self.counts())

    def test_a_reply_that_is_lost_after_one_tag_was_removed_keeps_the_count_of_that_tag(self) -> None:
        path = self.two()
        self.daemon.faults.append(nth(10, timing_out, self.daemon))
        self.assertNotEqual(0, self.prune(path))
        self.assertEqual({"removed": 1, "kept": 1, "gone already": 0}, self.counts())

    def test_dockers_whole_answers_for_a_missing_name_are_answers(self) -> None:
        """The two texts that Docker prints for a tag that is not there, with or without the empty line that a formatted inspect prints."""
        for out in ("", "\n"):
            for err in (f"Error response from daemon: No such image: {NAME}\n", f"Error: No such image: {NAME}\n"):
                with self.subTest(out=out, err=err[:20]):
                    path = self.two()
                    del self.daemon.tags[NAME]

                    def missing(words: list[str], out: str = out, err: str = err) -> tuple[int, str, str] | None:
                        return (1, out, err) if words[:2] == ["image", "inspect"] and words[-1] == NAME else None

                    self.daemon.faults.append(missing)
                    self.assertEqual(0, self.prune(path))
                    self.assertEqual({"removed": 1, "kept": 0, "gone already": 1}, self.counts())

    def test_the_untagged_line_and_whole_deleted_lines_of_an_image_s_last_tag_are_the_answer_of_a_removal(self) -> None:
        """A run's built tag is most often its image's only tag, and Docker then deletes the image with it and says so in whole ``Deleted:`` lines
        (builder question of round 11, lead option b): the prune goes on to the next tag, and the read-back of each tag still decides whether it is gone."""
        path = self.two()
        self.daemon.faults.append(nth(7, answer(0, f"Untagged: {NAME}\nDeleted: {IMAGE_ID}\nDeleted: sha256:{'cd' * 32}\n", ""), self.daemon))
        self.assertEqual(0, self.prune(path))
        self.assertEqual({"removed": 2, "kept": 0, "gone already": 0}, self.counts())

    def test_the_one_untagged_line_of_the_tag_that_was_sent_is_the_answer_of_a_removal(self) -> None:
        path = self.two()
        self.daemon.faults.append(nth(7, answer(0, f"Untagged: {NAME}\n", ""), self.daemon))
        self.assertEqual(0, self.prune(path))
        self.assertEqual({"removed": 2, "kept": 0, "gone already": 0}, self.counts())

    def test_a_removal_reply_with_any_other_line_stops_the_second_removal(self) -> None:
        """Round 11, finding 1: a success is the ``Untagged:`` line of the tag that was sent, alone or followed by whole ``Deleted: sha256:<64 hex>`` lines
        (the last tag of an image). Anything else stops the removals: another name, a second ``Untagged:`` line, a cut ``Deleted:`` line, any other line."""
        replies = (
            "Untagged: !\n",
            f"Untagged: {NAME}\nUntagged: !\n",
            f"Untagged: !\nUntagged: {NAME}\n",
            f"Untagged: {NAME}\nUntagged: {NAME}\n",
            f"Untagged: {SECOND}\n",
            f"Untagged: {NAME}\nUntagged: surgical-risk-spark@{IMAGE_ID}\n",
            f"Untagged: {NAME}\nDeleted: {IMAGE_ID}\nanother text\n",
            f"Untagged: {NAME}\nDeleted: sha256:{'ab' * 31}\n",
            f"Untagged: {NAME}\n\n",
        )
        for out in replies:
            with self.subTest(out=out):
                path = self.two()
                self.daemon.faults.append(nth(7, answer(0, out, ""), self.daemon))
                self.assertNotEqual(0, self.prune(path))
                self.assertEqual([["image", "rm", NAME]], self.daemon.removals)
                self.assertIn(SECOND, self.daemon.tags)
                self.assertEqual({"removed": 0, "kept": 2, "gone already": 0}, self.counts())

    def test_a_refusal_of_a_removal_that_is_not_dockers_whole_conflict_for_that_tag_stops_the_second_removal(self) -> None:
        """Round 11, finding 1: the start of a conflict is no conflict, nor is the conflict of another tag, nor a missing name."""
        errors = (
            "Error response from daemon: conflict: unable to\n",
            "Error response from daemon: conflict: unable to \n",
            f"Error response from daemon: conflict: unable to remove repository reference {NAME}\n",
            f'Error response from daemon: conflict: unable to remove repository reference "{NAME}" (must force)\n',
            conflict_of(SECOND),
            conflict_of(NAME) + conflict_of(NAME),
            f"Error response from daemon: No such image: {NAME}\n",
            f"Error: No such image: {NAME}\n",
        )
        for err in errors:
            with self.subTest(err=err[30:]):
                path = self.two()

                def refused(words: list[str], err: str = err) -> tuple[int, str, str] | None:
                    if words != ["image", "rm", NAME]:
                        return None
                    self.daemon.removals.append(words)
                    return 1, "", err

                self.daemon.faults.append(refused)
                self.assertNotEqual(0, self.prune(path))
                self.assertEqual([["image", "rm", NAME]], self.daemon.removals)
                self.assertEqual({NAME, SECOND}, set(self.daemon.tags))
                self.assertEqual({"removed": 0, "kept": 2, "gone already": 0}, self.counts())

    def test_an_exact_name_listing_that_names_another_tag_too_removes_nothing(self) -> None:
        """Round 11, finding 1: the listing of one name answers with that name alone."""
        for out in (f"{NAME}\n{THIRD}\n", f"{THIRD}\n{NAME}\n", f"{NAME}\n{NAME}\n", f"{THIRD}\n"):
            with self.subTest(out=out):
                path = self.two()

                def listing(words: list[str], out: str = out) -> tuple[int, str, str] | None:
                    return (0, out, "") if words[:2] == ["image", "ls"] and f"reference={NAME}" in words else None

                self.daemon.faults.append(listing)
                self.assertNotEqual(0, self.prune(path))
                self.assertEqual([], self.daemon.removals)
                self.assertEqual({NAME, SECOND}, set(self.daemon.tags))
                self.assertEqual({"removed": 0, "kept": 2, "gone already": 0}, self.counts())

    def test_dockers_whole_refusal_of_a_tag_in_use_keeps_that_tag_and_the_next_goes_on(self) -> None:
        """A container that took the tag between the reads and the removal: Docker answers with its conflict, which is a whole answer."""
        path = self.two()

        def refused(words: list[str]) -> tuple[int, str, str] | None:
            if words != ["image", "rm", NAME]:
                return None
            return 1, "", conflict_of(NAME)

        self.daemon.faults.append(refused)
        self.assertNotEqual(0, self.prune(path))
        self.assertEqual({NAME}, set(self.daemon.tags))
        self.assertEqual({"removed": 1, "kept": 1, "gone already": 0}, self.counts())


def one_character_off(text: str) -> set[str]:
    """Every text that is ``text`` with one character cut out, or with one character put in before, between or after its characters."""
    cuts = {text[:at] + text[at + 1 :] for at in range(len(text))}
    return cuts | {text[:at] + extra + text[at:] for at in range(len(text) + 1) for extra in ("x", "0", "\n", " ")}


INSPECT_WORDS = run_registry.inspect_words("image", NAME)
LISTING_WORDS = run_registry.listing_words("image", NAME)
TWO_NAME_WORDS = [*LISTING_WORDS, "--filter", f"reference={SECOND}"]
CONTAINER_WORDS = [*image_prune.ANCESTORS, f"ancestor={NAME}"]


class ReplyForms(unittest.TestCase):
    """Round 11, finding 1: Docker's whole answers to the commands of the prune, written out here, and nothing that is one character away from one of them."""

    FORMS: tuple[tuple[str, list[str], tuple[int, str, str]], ...] = (
        ("a missing name of an inspect", INSPECT_WORDS, (1, "", f"Error response from daemon: No such image: {NAME}\n")),
        ("a missing name of a formatted inspect", INSPECT_WORDS, (1, "\n", f"Error response from daemon: No such image: {NAME}\n")),
        ("a missing name of an older client", INSPECT_WORDS, (1, "", f"Error: No such image: {NAME}\n")),
        ("a missing name of an older formatted inspect", INSPECT_WORDS, (1, "\n", f"Error: No such image: {NAME}\n")),
        ("a listing of the name", LISTING_WORDS, (0, f"{NAME}\n", "")),
        ("an empty listing", LISTING_WORDS, (0, "", "")),
        ("an empty listing of two names", TWO_NAME_WORDS, (0, "", "")),
        ("a listing of the first of two names", TWO_NAME_WORDS, (0, f"{NAME}\n", "")),
        ("a listing of the second of two names", TWO_NAME_WORDS, (0, f"{SECOND}\n", "")),
        ("a listing of two names", TWO_NAME_WORDS, (0, f"{NAME}\n{SECOND}\n", "")),
        ("a listing of two names in the other order", TWO_NAME_WORDS, (0, f"{SECOND}\n{NAME}\n", "")),
        ("no container", CONTAINER_WORDS, (0, "", "")),
        ("one container", CONTAINER_WORDS, (0, f"{HEX_ID}\n", "")),
        ("two containers", CONTAINER_WORDS, (0, f"{HEX_ID}\n{'ef' * 32}\n", "")),
        ("a removed tag", ["image", "rm", NAME], (0, f"Untagged: {NAME}\n", "")),
        ("a tag in use", ["image", "rm", NAME], (1, "", conflict_of(NAME))),
        ("the last tag of an image removed with it", ["image", "rm", NAME], (0, f"Untagged: {NAME}\nDeleted: {IMAGE_ID}\n", "")),
        (
            "the last tag of an image removed with its layers",
            ["image", "rm", NAME],
            (0, f"Untagged: {NAME}\nDeleted: {IMAGE_ID}\nDeleted: sha256:{'cd' * 32}\n", ""),
        ),
    )

    def answers(self, words: list[str]) -> set[tuple[int, str, str]]:
        return {reply for _, asked, reply in self.FORMS if asked == words}

    def test_each_form_is_a_whole_answer(self) -> None:
        for what, words, reply in self.FORMS:
            with self.subTest(what):
                self.assertTrue(image_prune.whole(words, reply))

    def test_no_output_one_character_away_from_a_form_is_an_answer(self) -> None:
        for what, words, (code, out, err) in self.FORMS:
            for changed in one_character_off(out):
                if (code, changed, err) in self.answers(words):
                    continue
                with self.subTest(what, out=changed):
                    self.assertFalse(image_prune.whole(words, (code, changed, err)))

    def test_no_error_text_one_character_away_from_a_form_is_an_answer(self) -> None:
        for what, words, (code, out, err) in self.FORMS:
            for changed in one_character_off(err):
                with self.subTest(what, err=changed):
                    self.assertFalse(image_prune.whole(words, (code, out, changed)))

    def test_no_form_is_an_answer_with_another_exit_code(self) -> None:
        for what, words, (code, out, err) in self.FORMS:
            for other in {-15, 0, 1, 2, 125} - {code}:
                with self.subTest(what, code=other):
                    self.assertFalse(image_prune.whole(words, (other, out, err)))

    def test_a_listing_that_gives_a_name_twice_or_a_name_that_was_not_asked_is_no_answer(self) -> None:
        for out in (f"{NAME}\n{NAME}\n", f"{NAME}\n{SECOND}\n{NAME}\n", f"{THIRD}\n", f"{NAME}\n{THIRD}\n"):
            with self.subTest(out=out):
                self.assertFalse(image_prune.whole(TWO_NAME_WORDS, (0, out, "")))

    def test_a_command_of_no_known_form_has_no_answer(self) -> None:
        for words in (["image", "tag", NAME], ["info"], ["volume", "ls"]):
            with self.subTest(words=words):
                self.assertFalse(image_prune.whole(words, (0, "", "")))


class LostBuildsReadAgain(WithRegistries):
    """Round 11, finding 2: the tag of a build that is lost or unproven can appear while the prune runs, so the prune reads it again before it exits."""

    def with_second(self, end: str | None, *, present: bool = False) -> Path:
        """A registry with the tag ``NAME`` of a build that returned, and the tag ``SECOND`` marked free, whose build ended as ``end`` (None: no launch of it is
        written). ``present``: the build left its tag."""
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
        registry = run_registry.Registry.load(path)
        entry = registry.add("image", SECOND)
        registry.clear(entry)
        if end is not None:
            registry.launch_ended(registry.launch_sent([entry]), end)
        if present:
            self.daemon.add(SECOND)
        return path

    def appears_at_the_removal_of(self, name: str) -> None:
        def appears(words: list[str]) -> tuple[int, str, str] | None:
            if words == ["image", "rm", name]:
                self.daemon.add(SECOND)
            return None

        self.daemon.faults.append(appears)

    def test_the_tag_of_a_lost_build_that_appears_while_another_tag_is_removed_is_kept(self) -> None:
        for case, end in {"a lost build": run_registry.LOST, "a build with no launch line": None, "a build that never started": run_registry.UNSTARTED}.items():
            with self.subTest(case):
                self.setUp()
                path = self.with_second(end)
                self.appears_at_the_removal_of(NAME)
                self.assertNotEqual(0, self.prune(path))
                self.assertEqual({"removed": 1, "kept": 1, "gone already": 0}, self.counts())
                self.assertEqual({SECOND}, set(self.daemon.tags))
                self.assertEqual([["image", "rm", NAME]], self.daemon.removals)
                for text in (NAME, SECOND, RUN, "surgical"):
                    self.assertNotIn(text, self.console())

    def test_a_final_listing_that_drops_a_present_tag_does_not_read_it_as_gone(self) -> None:
        """A listing that exits 0 with a row missing reads exactly as one of an absent tag (round 12 review): a tag of a lost build is gone only when its own
        inspect gave Docker's explicit No such image in the final pass and the final listing does not name it."""
        # A listing with another tag's row is no whole answer and stops the prune earlier (``IncompleteReplies``); a listing with no rows is whole.
        for label, rows in (("no rows", ""),):
            with self.subTest(label):
                self.setUp()
                path = self.with_second(run_registry.LOST)
                self.appears_at_the_removal_of(NAME)

                def cut(words: list[str], rows: str = rows) -> tuple[int, str, str] | None:
                    if words == image_prune.listing_of([SECOND]):
                        return 0, rows, ""
                    return None

                self.daemon.faults.append(cut)
                self.assertNotEqual(0, self.prune(path))
                self.assertEqual({"removed": 1, "kept": 1, "gone already": 0}, self.counts())

    def test_the_tag_of_a_lost_build_that_stays_absent_is_gone_already(self) -> None:
        path = self.with_second(run_registry.LOST)
        self.assertEqual(0, self.prune(path))
        self.assertEqual({"removed": 1, "kept": 0, "gone already": 1}, self.counts())

    def test_the_tag_of_a_returned_build_is_not_read_again(self) -> None:
        path = self.with_second(run_registry.RETURNED)
        self.assertEqual(0, self.prune(path))
        reads = [words for words in self.daemon.commands if words == run_registry.inspect_words("image", SECOND)]
        self.assertEqual(1, len(reads))

    def test_the_tag_of_a_lost_build_that_was_removed_and_is_there_again_is_kept(self) -> None:
        path = self.with_second(run_registry.LOST, present=True)

        def last_read(words: list[str]) -> tuple[int, str, str] | None:
            # Before the listing of the final pass: the listings of the tag before it are the one of its first read and the one of the read-back.
            listing = run_registry.listing_words("image", SECOND)
            if words == listing and self.daemon.commands.count(listing) == 3:
                self.daemon.add(SECOND)
            return None

        self.daemon.faults.append(last_read)
        self.assertNotEqual(0, self.prune(path))
        self.assertEqual({"removed": 1, "kept": 1, "gone already": 0}, self.counts())
        self.assertEqual({SECOND}, set(self.daemon.tags))
        self.assertEqual([["image", "rm", NAME], ["image", "rm", SECOND]], self.daemon.removals)

    def test_a_last_read_that_is_not_whole_keeps_the_tag(self) -> None:
        for case, reply in IncompleteReplies.NOT_WHOLE.items():
            with self.subTest(case):
                self.setUp()
                path = self.with_second(run_registry.LOST)

                def lost(words: list[str], reply: Callable[[], tuple[int, str, str]] = reply) -> tuple[int, str, str] | None:
                    again = self.daemon.removals and words == run_registry.listing_words("image", SECOND)
                    return reply() if again else None

                self.daemon.faults.append(lost)
                self.assertNotEqual(0, self.prune(path))
                self.assertEqual({"removed": 1, "kept": 1, "gone already": 0}, self.counts())

    def test_the_tag_is_read_again_after_a_removal_that_stopped_the_prune(self) -> None:
        path = self.with_second(run_registry.LOST)

        def lost_removal(words: list[str]) -> tuple[int, str, str] | None:
            if words[:2] == ["image", "rm"]:
                self.daemon.add(SECOND)
                return timing_out()
            return None

        self.daemon.faults.append(lost_removal)
        self.assertNotEqual(0, self.prune(path))
        self.assertEqual({"removed": 0, "kept": 2, "gone already": 0}, self.counts())

    def test_the_tag_of_a_lost_build_that_appears_with_nothing_to_remove_is_kept(self) -> None:
        path = self.with_second(run_registry.LOST)
        self.daemon.use(NAME, running=True)
        order = run_registry.Registry.load(path).entries("image")
        self.assertEqual([NAME, SECOND], [entry.name for entry in order])

        def after_its_first_read(words: list[str]) -> tuple[int, str, str] | None:
            listing = run_registry.listing_words("image", SECOND)
            if words == listing and self.daemon.commands.count(listing) == 2:
                self.daemon.add(SECOND)
            return None

        self.daemon.faults.append(after_its_first_read)
        self.assertNotEqual(0, self.prune(path))
        self.assertEqual({"removed": 0, "kept": 2, "gone already": 0}, self.counts())
        self.assertEqual([], self.daemon.removals)

    def test_a_tag_that_one_file_lists_from_a_lost_build_and_another_from_a_returned_one_is_read_again(self) -> None:
        returned = self.registry(RUN, {NAME: {LABEL_KEY: RUN}, SECOND: {LABEL_KEY: RUN}})
        folder = self.folder / "lost"
        folder.mkdir()
        registry = run_registry.Registry(folder, RUN)
        entry = registry.add("image", SECOND)
        registry.clear(entry)
        registry.launch_ended(registry.launch_sent([entry]), run_registry.LOST)
        del self.daemon.tags[SECOND]
        self.appears_at_the_removal_of(NAME)
        for paths in ((returned, registry.path), (registry.path, returned)):
            with self.subTest(first="returned" if paths[0] == returned else "lost"):
                self.daemon.tags.pop(SECOND, None)
                self.daemon.tags[NAME] = {LABEL_KEY: RUN}
                self.out = io.StringIO()
                self.assertNotEqual(0, self.prune(*paths))
                self.assertEqual({"removed": 1, "kept": 1, "gone already": 0}, self.counts())


class FinalPass(WithRegistries):
    """Round 12 and the lead's fix: the verdict on the tags of lost or unproven builds comes from the final pass, the last Docker commands of the whole
    prune, for each such tag that was read as absent or removed: an inspect of each, then one listing of them all. A tag published before its own
    inspect is seen; one published after its inspect is seen only when the listing is whole (recorded limit)."""

    def scenario(self, *files: dict[str, str]) -> list[Path]:
        """A fresh engine with no tag, and one registry file for each of ``files``: its tags, each marked free, with the end of the tag's build."""
        self.setUp()
        paths = []
        for number, ends in enumerate(files):
            folder = self.folder / f"file{number}"
            folder.mkdir()
            registry = run_registry.Registry(folder, RUN)
            for name, end in ends.items():
                entry = registry.add("image", name)
                registry.clear(entry)
                registry.launch_ended(registry.launch_sent([entry]), end)
            paths.append(registry.path)
        return paths

    def publishes(self, name: str, number: int) -> None:
        """The build of ``name`` publishes its tag while the engine answers the command number ``number`` (from 1) of the prune."""

        def fault(_words: list[str]) -> tuple[int, str, str] | None:
            if len(self.daemon.commands) == number:
                self.daemon.add(name)
            return None

        self.daemon.faults.append(fault)

    def test_a_lost_build_that_publishes_during_the_last_inspection_of_the_other_tag_is_kept(self) -> None:
        """The reviewer's reproduction: two absent tags, one of a lost build and then one of a build that never started."""
        files = {NAME: run_registry.LOST, SECOND: run_registry.UNSTARTED}
        self.assertEqual(0, self.prune(*self.scenario(files)))
        self.assertEqual({"removed": 0, "kept": 0, "gone already": 2}, self.counts())
        inspection = run_registry.inspect_words("image", SECOND)
        last = max(number for number, words in enumerate(self.daemon.commands, 1) if words == inspection)
        paths = self.scenario(files)
        self.publishes(NAME, last)
        self.assertEqual(1, self.prune(*paths))
        self.assertEqual({NAME}, set(self.daemon.tags), "the tag was not published, so the case proves nothing")
        self.assertEqual({"removed": 0, "kept": 1, "gone already": 1}, self.counts())

    def test_a_tag_that_is_published_during_any_command_between_its_first_read_and_the_final_pass_is_kept(self) -> None:
        """Two lost builds in two registry files, then a removal in a third: no order of one read after another would see both."""
        other = f"surgical-risk-spark:p2-silver-{RUN}"
        files = ({NAME: run_registry.LOST}, {SECOND: run_registry.LOST}, {other: run_registry.RETURNED})

        def fresh() -> list[Path]:
            paths = self.scenario(*files)
            self.daemon.add(other)
            return paths

        self.assertEqual(0, self.prune(*fresh()))
        clean = list(self.daemon.commands)
        removal = clean.index(["image", "rm", other]) + 1
        for name in (NAME, SECOND):
            first_read = clean.index(run_registry.listing_words("image", name)) + 1
            self.assertLess(first_read, removal)
            for number in range(first_read + 1, len(clean)):
                with self.subTest(published=name, during_command=number):
                    paths = fresh()
                    self.publishes(name, number)
                    self.assertEqual(1, self.prune(*paths))
                    self.assertEqual({"removed": 1, "kept": 1, "gone already": 1}, self.counts())
                    self.assertEqual({name}, set(self.daemon.tags))

    def test_the_final_pass_is_one_listing_of_every_such_tag_and_no_command_follows_it(self) -> None:
        paths = self.scenario({NAME: run_registry.LOST}, {SECOND: run_registry.UNSTARTED})
        self.assertEqual(0, self.prune(*paths))
        final = [*run_registry.listing_words("image", NAME), "--filter", f"reference={SECOND}"]
        self.assertEqual(final, self.daemon.commands[-1])
        both = [words for words in self.daemon.commands if f"reference={NAME}" in words and f"reference={SECOND}" in words]
        self.assertEqual([final], both)

    def test_the_final_pass_follows_the_last_removal_of_every_file(self) -> None:
        other = f"surgical-risk-spark:p2-silver-{RUN}"
        paths = self.scenario({NAME: run_registry.LOST}, {other: run_registry.RETURNED})
        self.daemon.add(other)
        self.assertEqual(0, self.prune(*paths))
        self.assertEqual([["image", "rm", other]], self.daemon.removals)
        self.assertEqual(run_registry.listing_words("image", NAME), self.daemon.commands[-1])
        self.assertLess(self.daemon.commands.index(["image", "rm", other]), len(self.daemon.commands) - 1)

    def test_a_final_pass_that_is_not_whole_keeps_every_such_tag(self) -> None:
        replies = {
            **IncompleteReplies.NOT_WHOLE,
            "a name that was not asked": answer(0, f"{THIRD}\n", ""),
            "a name twice": answer(0, f"{NAME}\n{NAME}\n", ""),
        }
        final = [*run_registry.listing_words("image", NAME), "--filter", f"reference={SECOND}"]
        for case, reply in replies.items():
            with self.subTest(case):
                paths = self.scenario({NAME: run_registry.LOST, SECOND: run_registry.LOST})
                self.daemon.faults.append(fail_on(final, reply))
                self.assertEqual(1, self.prune(*paths))
                self.assertEqual({"removed": 0, "kept": 2, "gone already": 0}, self.counts())
                self.assertEqual(final, self.daemon.commands[-1], "a command followed the final pass")


class PendingBuilds(WithRegistries):
    """Round 10, finding 3: a registry that holds an image launch with no outcome line lists a tag whose build may still make it, so nothing is removed."""

    def pending(self, path: Path, kind: str, name: str, *, marked: bool) -> None:
        registry = run_registry.Registry.load(path)
        entry = registry.add(kind, name)
        if marked:
            registry.clear(entry)
        registry.launch_sent([entry])

    def test_a_registry_with_a_pending_image_build_removes_nothing_and_sends_nothing(self) -> None:
        for marked in (True, False):
            for present in (False, True):
                with self.subTest(marked_free=marked, tag_present=present):
                    self.setUp()
                    path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
                    self.pending(path, "image", SECOND, marked=marked)
                    if present:
                        self.daemon.add(SECOND)
                    before = dict(self.daemon.tags)
                    self.assertNotEqual(0, self.prune(path))
                    self.assertEqual([], self.daemon.commands, "a command was sent though an image build of the registry is pending")
                    self.assertEqual(before, self.daemon.tags)
                    self.assertEqual(1, self.counts()["with a pending image build"])
                    self.assertEqual(0, self.counts()["removed"])

    def test_the_tag_of_a_pending_build_that_appears_later_never_meets_a_removal(self) -> None:
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
        self.pending(path, "image", SECOND, marked=True)

        def appears(words: list[str]) -> tuple[int, str, str] | None:
            if words[:2] == ["image", "rm"]:
                self.daemon.add(SECOND)
            return None

        self.daemon.faults.append(appears)
        self.assertNotEqual(0, self.prune(path))
        self.assertIn(NAME, self.daemon.tags)
        self.assertEqual([], self.daemon.removals)

    def test_a_pending_image_build_in_one_file_stops_the_removals_of_every_file(self) -> None:
        good = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
        other = self.registry(OTHER_RUN, {})
        self.pending(other, "image", THIRD, marked=True)
        self.assertNotEqual(0, self.prune(good, other))
        self.assertEqual([], self.daemon.commands)
        self.assertIn(NAME, self.daemon.tags)

    def test_a_later_pending_build_of_a_tag_that_an_earlier_build_made_refuses_too(self) -> None:
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
        registry = run_registry.Registry.load(path)
        registry.launch_sent(registry.entries("image"))
        self.assertNotEqual(0, self.prune(path))
        self.assertEqual([], self.daemon.commands)

    def test_an_image_build_that_ended_lost_is_not_pending(self) -> None:
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
        registry = run_registry.Registry.load(path)
        registry.launch_ended(registry.launch_sent(registry.entries("image")), run_registry.LOST)
        self.assertEqual(0, self.prune(path))
        self.assertEqual({}, self.daemon.tags)

    def test_a_pending_launch_of_another_kind_does_not_stop_the_prune(self) -> None:
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
        self.pending(path, "container", f"surgical-risk-test-{RUN}-box", marked=True)
        self.assertEqual(0, self.prune(path))
        self.assertEqual({}, self.daemon.tags)


class DistinctTags(WithRegistries):
    """Round 10, finding 5: the counts are of distinct tags, however many given files list one."""

    def copy_of(self, path: Path) -> Path:
        self.count += 1
        folder = self.folder / f"copy{self.count}"
        folder.mkdir()
        copied = folder / path.name
        copied.write_bytes(path.read_bytes())
        return copied

    def test_a_refused_tag_of_a_registry_and_its_copy_counts_once(self) -> None:
        path = self.registry(RUN, {}, refused=(NAME,))
        self.assertNotEqual(0, self.prune(path, self.copy_of(path), self.copy_of(path)))
        self.assertEqual({"removed": 0, "kept": 1, "gone already": 0}, self.counts())

    def test_two_refused_tags_of_a_registry_and_its_copy_count_twice_in_all(self) -> None:
        path = self.registry(RUN, {}, refused=(NAME, SECOND))
        self.assertNotEqual(0, self.prune(path, self.copy_of(path)))
        self.assertEqual({"removed": 0, "kept": 2, "gone already": 0}, self.counts())

    def test_a_tag_that_one_file_owns_and_another_lists_as_refused_counts_once(self) -> None:
        """A copy from between a refused launch and a later one of the same entry holds the refusal alone; the later file holds the free mark."""
        folder = self.folder / "first"
        folder.mkdir()
        registry = run_registry.Registry(folder, RUN)
        entry = registry.add("image", NAME)
        registry.refuse(entry)
        early = self.copy_of(registry.path)
        registry.clear(entry)
        self.daemon.add(NAME)
        self.assertEqual(0, self.prune(early, registry.path))
        self.assertEqual({"removed": 1, "kept": 0, "gone already": 0}, self.counts())

    def test_a_tag_that_is_removed_and_listed_by_a_copy_counts_once(self) -> None:
        path = self.registry(RUN, {NAME: {LABEL_KEY: RUN}})
        self.assertEqual(0, self.prune(path, self.copy_of(path)))
        self.assertEqual({"removed": 1, "kept": 0, "gone already": 0}, self.counts())


class OnlyTheOperator(unittest.TestCase):
    def test_the_command_is_wired_as_a_subcommand_with_one_or_more_registry_files(self) -> None:
        daemon, out = Daemon(), io.StringIO()
        with tempfile.TemporaryDirectory(prefix="prune_main_") as folder:
            path = Path(folder) / "registry.jsonl"
            registry = run_registry.Registry(Path(folder), RUN)

            def build(_entry: run_registry.Entry) -> int:
                daemon.add(NAME)
                return 0

            self.assertEqual(0, image_tag.built_image(registry, NAME, build, daemon))
            self.assertEqual(0, image_tag.main(["prune", "--registry", str(path), "--registry", str(path)], read=daemon, out=out))
        self.assertEqual({}, daemon.tags)

    def test_a_command_with_no_registry_or_another_word_is_refused_and_sends_nothing(self) -> None:
        daemon = Daemon()
        for argv in ([], ["prune"], ["remove", "--registry", "x"], ["prune", "--registry"], ["prune", "--registry", "x", "--force"]):
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as stopped:
                image_tag.main(argv, read=daemon, out=io.StringIO())
            self.assertNotEqual(0, stopped.exception.code)
        self.assertEqual([], daemon.commands)

    def test_no_runner_teardown_or_test_calls_the_prune_command(self) -> None:
        """The command is the operator's alone: nothing but its own module, its entry in ``image_tag`` and this test names it."""
        allowed = {"image_prune.py", "image_tag.py", "test_image_tag_prune.py"}
        roots = [FAST, FAST.parent / "e2e", FAST.parent / "slow", FAST.parent.parent / "scripts"]
        found = []
        for root in roots:
            for path in sorted(root.rglob("*.py")) if root.is_dir() else []:
                if path.name in allowed:
                    continue
                if calls_prune(path.read_text()):
                    found.append(str(path.relative_to(FAST.parent.parent)))
        self.assertEqual([], found, "a runner, teardown or test calls the operator's prune command")

    def test_the_rule_finds_a_call_of_the_command(self) -> None:
        self.assertTrue(calls_prune("from tests.fast import image_prune\nimage_prune.prune_images([], read, out)\n"))
        self.assertTrue(calls_prune("from tests.fast.image_prune import prune_images\n"))
        self.assertTrue(calls_prune('run("python", ["-m", "tests.fast.image_tag", "prune", "--registry", path])\n'))
        self.assertFalse(calls_prune("from tests.fast import image_tag\nimage_tag.built_image(registry, image, build, read)\n"))

    def test_the_prune_module_holds_no_built_in_removal_by_force_or_by_id(self) -> None:
        text = (FAST / "image_prune.py").read_text()
        words = {node.value for node in ast.walk(ast.parse(text)) if isinstance(node, ast.Constant) and isinstance(node.value, str)}
        self.assertFalse({"--force", "-f", "rmi", "prune"} & words, "the prune module sends a forced removal, rmi or a bulk prune")

    def test_the_prune_module_is_not_a_run_launch(self) -> None:
        """It writes nothing to a registry: a registry that it reads is whole and the same after it."""
        with tempfile.TemporaryDirectory(prefix="prune_unchanged_") as folder:
            daemon = Daemon()
            registry = run_registry.Registry(Path(folder), RUN)

            def build(_entry: run_registry.Entry) -> int:
                daemon.add(NAME)
                return 0

            image_tag.built_image(registry, NAME, build, daemon)
            before = registry.path.read_bytes()
            image_prune.prune_images([registry.path], daemon, io.StringIO())
            self.assertEqual(before, registry.path.read_bytes())
        self.assertFalse(admitted_launch.ledgered())


def referenced_names(tree: ast.AST) -> set[str]:
    """Every module, imported name, variable and attribute that a tree names."""
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            names |= {node.module or "", *[alias.name for alias in node.names]}
        elif isinstance(node, ast.Name):
            names.add(node.id)
        elif isinstance(node, ast.Attribute):
            names.add(node.attr)
    return names


def calls_prune(source: str) -> bool:
    """Whether a source file names the prune module or its function, or holds the command as words (``tests.fast.image_tag`` and ``prune``)."""
    tree = ast.parse(source)
    if any("image_prune" in name or name == "prune_images" for name in referenced_names(tree)):
        return True
    strings = [node.value for node in ast.walk(tree) if isinstance(node, ast.Constant) and isinstance(node.value, str)]
    return "tests.fast.image_tag" in strings and "prune" in strings


if __name__ == "__main__":
    unittest.main()

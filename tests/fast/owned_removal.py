"""The one way in which an end-to-end runner removes containers of its own after a deadline or a failure, shared by the runners in ``tests/e2e``.

An exit code of a removal proves nothing, and a listing that fails is not an empty one. Every ID that any listing returned is kept until a listing that
succeeds shows none, and is removed again meanwhile. An ID that only the last listing returned is removed too. When absence is not proven, the caller raises
or fails its record, so that no later case runs.
"""

from __future__ import annotations

import contextlib
import re
from collections.abc import Callable, Collection, Sequence
from typing import Any, Protocol

from scripts.process import TimeoutExpired
from tests.fast import run_registry
from tests.fast.closed_reply import strict_document

ROUNDS = 3


def remove_until_gone(
    listing: Callable[[], Collection[str] | None],
    remove: Callable[[list[str]], object],
    *,
    known: set[str],
    fallback: Sequence[str] = (),
    rounds: int = ROUNDS,
    within: Callable[[], bool] | None = None,
) -> bool:
    """Remove the containers that ``listing`` returns and say whether a listing that succeeded then showed none.

    ``listing`` gives the IDs, or None for a listing that failed or timed out (one that raises ``TimeoutExpired``, ``OSError`` or ``RuntimeError`` is the same).
    ``remove`` is given every ID in ``known``, or ``fallback`` (the run's own names)
    while no listing has returned one; its result decides nothing, and a removal that times out or cannot start does not end the others. ``known`` holds the
    IDs that earlier listings returned; each ID that a listing returns is added to it, and it is emptied only by a listing that succeeds and shows none. There
    are at most ``rounds`` removals before the last listing; an ID that the last listing returns is removed once more and listed again. ``within`` says whether
    the caller's deadline still allows another removal."""

    def read() -> Collection[str] | None:
        try:
            return listing()
        except TimeoutExpired, OSError, RuntimeError:
            return None

    def attempt() -> None:
        targets = sorted(known) or list(fallback)
        if targets:
            with contextlib.suppress(TimeoutExpired, OSError, RuntimeError):
                remove(targets)

    def gone(found: Collection[str] | None) -> bool:
        if found is None:
            return False
        if not found:
            known.clear()
            return True
        known.update(found)
        return False

    for _ in range(rounds):
        if within is not None and not within():
            break
        if gone(read()):
            return True
        attempt()
    found = read()
    if gone(found):
        return True
    if found and (within is None or within()):
        attempt()
        return gone(read())
    return False


# A full Docker ID: what an identity read must answer before anything is removed by it.
FULL_ID = re.compile(r"[0-9a-f]{64}")
# The kinds that ``remove_proven`` takes, in the order in which it removes them: a network goes only after the containers that use it.
PROVEN_ORDER = ("container", "network")
# The one identity read of an exact name: the ID and the labels of the same object, as JSON, in one reply, so that the label shown is the label of the ID read.
IDENTITY_FORMAT = {"container": "{{json .Id}} {{json .Config.Labels}}", "network": "{{json .Id}} {{json .Labels}}"}


class ProvenCleaner(Protocol):
    """What ``remove_proven`` needs of the shared cleaner (``run_registry.Cleaner``)."""

    def prove(self, entry: Any) -> bool: ...

    @property
    def registry(self) -> Any:
        """The run's registry, which records the retirement of each name before its removal (``run_registry.Registry.retire``)."""

    @property
    def destroyer(self) -> Callable[..., tuple[int, str]]:
        """The one stop or removal of an entry (``run_registry.Cleaner.destroyer``): the Docker step gate's ``destroy``, here with the recorded ID."""
        ...

    def read(self, words: list[str]) -> tuple[int, str, str]: ...

    def absent(self, entry: Any) -> bool: ...


def identity_read(cleaner: ProvenCleaner, entry: Any) -> str | None:
    """The full ID of the entry's exact name, taken only from one whole, clean reply (exit 0, no error text, one line that ends with its line break) that
    shows, for the same object, the run's label of the entry (``run_registry.labels_of``); else None."""
    code, out, err = cleaner.read([entry.kind, "inspect", "--format", IDENTITY_FORMAT[entry.kind], entry.name])
    if code != 0 or err or not out.endswith("\n") or "\n" in out[:-1]:
        return None
    found_text, _, labels_text = out[:-1].partition(" ")
    found, labels = strict_document(found_text), strict_document(labels_text)
    key, value = run_registry.labels_of(entry)
    if not isinstance(found, str) or FULL_ID.fullmatch(found) is None or not isinstance(labels, dict) or labels.get(key) != value:
        return None
    return found


class CreationIds:
    """The full ID of each container and network of the run's own project, recorded right after the run's own command that created it (``record``), for the
    removal in mid-run by that ID alone (``remove_proven``). The run's registry holds the creation proof but no Docker ID (``run_registry.Registry.created``
    takes an identity for a folder only), so the runner keeps the ID here, in the run's process, for the life of the run: a removal in mid-run happens in the
    same process, and the teardown removes by the registry's names."""

    def __init__(self) -> None:
        self._ids: dict[tuple[str, str], str] = {}

    def record(self, cleaner: ProvenCleaner, entries: Collection[Any]) -> None:
        """Record, right after the run's create command returned, the ID of each entry that the registry proves the run's (``prove``) and that one identity read
        (``identity_read``) shows with the run's label. An entry with no such proof or read loses any ID recorded before, so it is not removed by it."""
        for entry in entries:
            if entry.kind not in PROVEN_ORDER:
                continue
            key = (entry.kind, entry.name)
            found = identity_read(cleaner, entry) if cleaner.prove(entry) else None
            if found is None:
                self._ids.pop(key, None)
            else:
                self._ids[key] = found

    def of(self, entry: Any) -> str | None:
        return self._ids.get((entry.kind, entry.name))

    def forget(self, entry: Any) -> None:
        self._ids.pop((entry.kind, entry.name), None)


def remove_proven(cleaner: ProvenCleaner, created: CreationIds, entries: Collection[Any]) -> bool:
    """Remove containers and networks of the run's own project in mid-run, each only by the ID recorded at its creation (``CreationIds``), and say whether
    each is read gone (card "deletions without a creation proof", round 2 item 3; round 3, Sol P1). Before anything is sent, every entry must hold the
    registry's proof that the run made it (``prove``) and a recorded ID, and one identity read of its exact name now must answer that same ID with the run's
    label (``identity_read``); a name that answers another ID, or no whole reply, refuses the whole removal and nothing is sent. The removal names the
    recorded ID, never a later lookup and never a service or project name, and a read of the exact name must then show it absent; a removed entry forgets its
    ID, so a second removal needs a new creation. Each stop and removal goes through the cleaner's one ``destroyer`` (rule G2 of the Docker step gate), after
    the retirement of every name is written and read back: the run's next launch takes the same registered name again (``admitted_launch.launch_up_again``).
    A retirement that cannot be written sends nothing. The first removal that no read shows gone stops the rest, and the result is False."""
    if any(entry.kind not in PROVEN_ORDER for entry in entries):
        raise ValueError("only a container or a network of the run's own project is removed by its proven identity")
    ordered = sorted(entries, key=lambda item: PROVEN_ORDER.index(item.kind))
    targets: list[tuple[Any, str]] = []
    for entry in ordered:
        recorded = created.of(entry)
        if recorded is None or not cleaner.prove(entry) or identity_read(cleaner, entry) != recorded:
            return False
        targets.append((entry, recorded))
    try:
        for entry, _ in targets:
            cleaner.registry.retire(entry, removed=True)
    except run_registry.RegistryWriteError:
        return False
    for entry, recorded in targets:
        for verb in ("stop", "remove") if entry.kind == "container" else ("remove",):
            cleaner.destroyer(entry, verb, recorded)
        if not cleaner.absent(entry):
            return False
        created.forget(entry)
    return True

"""The minimal evidence record of an end-to-end run, its finalization with the stop signals blocked, its one save, and the source check of the runners that
use it. A runner of this form also records what it makes in ``tests.fast.run_registry``.

Failure modes (written before the code), each with the rule that closes it.

"A record, a log, an attachment or a console line holds a value that a service replied":

1. A runner writes a reply value into an observation's case, step or expectation, a flag or exit name, a limit, a fact, the record's name, its rerun command
   or its cleanup text. Closed: at save time each such text must be a string constant of the runner's declared source files (``literals_of``); the source check
   ``source_problems`` refuses a text built from a value where it is written. A run whose record fails the check is saved as one fixed refusal.
2. A value travels as the observed value of an observation. Closed: a ``MinimalObservation`` holds only flags that are exactly true or false, exit codes from
   -255 to 255 and durations in seconds, and its observed text is rendered from them; the older ``expect`` form, which shared helpers still call, keeps only
   whether it held. A plain observation, or an edited one, refuses the record.
3. A count travels as an exit code or a duration. Closed: the source check takes an exit code only from a name that says it is one, and a duration only from a
   name that says it is seconds.
4. A command line or a log line holds a name or a reply. Closed: a minimal record and its run keep none (``NoText``); the saved log is made from the journal
   and the observations.
5. A job's reply, a hash, a count or an error text goes into an attachment. Closed: the only attachment is a copy of the runner's own source file.
6. An error message is printed or saved. Closed: an error of the steps or of a teardown step is a failing observation with no part of the error; a blocked run
   gives one fixed reason.

"A stop leaves a pass":

7. A stop signal arrives during cleanup or the save, and the verdict is taken before it. Closed: from the first finalization step SIGINT, SIGTERM and SIGHUP are
   blocked in the main thread (a thread started after it inherits the mask). A thread started before keeps them unblocked and can take one, whose handler then
   runs in the main thread at any point: it appends to the controller's one list, which no check copies or clears. The pending signals are read right after the
   block, at the verdict and once more after the record's files are written and before the record is, and any makes the verdict blocked.
8. A verdict is printed or saved before cleanup is known, and a later step changes it. Closed: the verdict is taken, saved and printed once, after the
   read-back. In a runner's own process the last of those checks is the cutoff: no stop after it is part of the run, in whichever thread it is taken, and the
   signals are then ignored to the end of the process, so none changes the verdict or the exit code.
9. A stop cuts a cleanup step short. Closed: the controller admits the commands of the finalization and raises no stop in it.
10. The process ends in the middle of the teardown. Closed: each step is on disk in the journal before the next one, and no record is written yet, so nothing
    reads as a pass. A step that cannot be written to the journal is the last one: no later step starts, because it could remove what no journal would name,
    and the record fails.

11. The verdict cannot be printed. Closed: the failed print is a failing observation, and the record and its label are written again to say fail, or removed
    when they cannot be (``Record.report``).

12. A line of the run registry fails, or its file holds other than what the run holds, and the run saves a pass or keeps something for a later teardown that
    cannot load the file. Closed: ``passing_so_far`` and the finalization read the file back (``run_registry.Registry.whole``); a file that is not whole makes
    the record blocked.

"A folder that a run left is named by a text that no check reads": the record's ``left_for_owner`` holds a path that a runner or a reply wrote, an identifier
that a folder name embeds, or a count (``left_dropped``) that discloses a reply.

13. A name or a count in the record that the run did not build from its own registries. Closed: one function, ``leftover_report``, makes the typed
    ``LeftReport`` (the names and the count), and the finalization copies it into the record; no other code sets either field, and a fast source scan says so.
    The report is made from the folder entries (of this computer or on a host) of the registries that the run started or found (``MinimalRun.registries``:
    its own, those that its teardown took, and those that ``run_registry.kept_registry`` loaded for it, so a later failure drops none), as each entry's
    authority last observed it (``Registry.surviving_folders``: never the local disk for a folder on a host), but what the run kept on purpose. Each name must
    be the form of a scratch folder of the project (``folder_form``: a fixed prefix of words of letters with at most one digit, then ``_`` and the token of
    its registry's run), else it is dropped, and ``left_dropped`` counts only the registry names that were dropped. ``form_problem`` withholds a record whose
    two fields are not those of the report, and a legacy save withholds any record that holds either (``run_data.texts_problem``). A withheld record is
    given the report made again with the shared scan on each name (``leftover_report`` with the record).

"Cleanup is claimed without proof": the cleanup answer of a record is the read-back by run label (``Cleaner.read_back``), never an exit code of a removal. A
resource whose creation the run never proved is not removed: the record fails and names its kind, and nothing else of it.

What a runner calls: ``MinimalRecord`` (with the source files whose constants its record may hold), ``MinimalRun``, ``minimal_run(run, steps, teardown,
read_back)``, and in them ``record.check`` (or ``check(record, ...)`` in a helper that older records use too), ``new_names`` before a local setup, the
steps of ``Teardown`` and, in a teardown that keeps something of a passing run, ``passing_so_far``.
"""

from __future__ import annotations

import ast
import contextlib
import functools
import math
import posixpath
import re
import secrets
import signal
import sys
import threading
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import FrameType
from typing import Any

from tests.e2e import run_record
from tests.e2e.run_record import Observation, Record, remove_verified
from tests.fast import admitted_launch, closed_reply, data_cache, docker_gate, proven_gate, run_data, run_registry, run_save
from tests.fast.tool_reply import passed_deadline

STOP_SIGNALS = run_save.HELD_SIGNALS
# The form of the name of a folder of the project that a run registers (``run_registry.scratch_folder``, a folder of the host runner): words of lower case
# letters, each with at most one digit (``p6``, ``p5h``), joined by "_" or "-". A word of digits, or of letters with a run of digits, is none: no identifier
# that a run holds out can pass as part of a folder name.
FOLDER_WORD = r"[a-z]{1,24}[0-9]?[a-z]{0,2}"
# The run ID of the project (``scripts.infra.state_bootstrap``: the UTC date and minute, ``t`` between, then six hexadecimal digits), which the teardown's live
# staging folder holds in front of ``-live``: its one fixed form.
RUN_ID = r"[0-9]{8}t[0-9]{4}-[0-9a-f]{6}"
FOLDER_PREFIX = re.compile(rf"(?:{FOLDER_WORD}(?:[_-]{FOLDER_WORD})*|{RUN_ID}-live)")
# The source files whose string constants every minimal record may hold: the shared code that writes observations of its own.
GATED_BY_BOOL = "a gated check passes only on a proof that the gate issued"
SHARED_SOURCES = tuple(Path(str(module.__file__)) for module in (run_record, run_data, run_save, run_registry, closed_reply)) + (Path(__file__),)
FORM_CASE = "the minimal form of the record"
FORM_EXPECTED = "every text of the record is written in the runner's source, and every other value is true or false, an exit code or a duration"
STEPS_CASE = "the steps ran to their end"
STEPS_EXPECTED = "every step of the run completes with no error"
TEARDOWN_EXPECTED = "the teardown step holds"
READ_BACK = "read-back: nothing with the run label remains"
TEARDOWN_ENDED = "the teardown ran to its end"
UNNAMED_STEP = "a teardown step whose name the source does not write"
JOURNAL_STEP = "every teardown step is in the journal"
# One fixed failing observation for each kind of which the registry still holds a pending entry: nothing else of the entry is saved in it. The name of a
# Docker entry that may be left behind is the one line of the Docker step gate's report (``gate_report``, rule G4).
UNRESOLVED = {
    "container": "unresolved: a registered container whose creation the run did not confirm",
    "volume": "unresolved: a registered volume whose creation the run did not confirm",
    "network": "unresolved: a registered network whose creation the run did not confirm",
    "image": "unresolved: a registered image tag whose creation the run did not confirm",
    "folder": "unresolved: a registered folder whose creation the run did not confirm",
    "object": "unresolved: a registered object whose creation the run did not confirm",
    "branch": "unresolved: a registered branch whose creation the run did not confirm",
    "tag": "unresolved: a registered tag whose creation the run did not confirm",
    "topic": "unresolved: a registered topic whose creation the run did not confirm",
    "pod": "unresolved: a registered pod whose creation the run did not confirm",
    "namespace": "unresolved: a registered namespace whose creation the run did not confirm",
    "configmap": "unresolved: a registered config map whose creation the run did not confirm",
    "serviceaccount": "unresolved: a registered service account whose creation the run did not confirm",
    "job": "unresolved: a registered job whose creation the run did not confirm",
    "deployment": "unresolved: a registered deployment whose creation the run did not confirm",
    "hostfolder": "unresolved: a registered folder on a host whose creation the run did not confirm",
    "dagsterlaunch": "unresolved: a registered Dagster launch that the run did not resolve to its ended run or to none",
}
REGISTRY_NOT_WHOLE = "the run registry does not load back whole"
# The one fixed failing observation of a Docker name that the run possibly left behind (rule G4): the names are in the record's gate report and its log.
LEFT_BEHIND = "possibly left behind: a Docker name of the run that no read proved absent"
LEFT_BEHIND_EXPECTED = "each Docker name that the run launched is proved absent or kept: the gate report names each other one, so check it by hand"
# The one fixed failing observation of a refusal of the Docker step gate (rule G4, F7 of round 7): a command that the run asked for was not started, so the
# run does not pass; the refusal's fixed text is in the record's gate report and its log.
GATE_REFUSED = "refused by the Docker step gate: a command of the run was not started"
GATE_REFUSED_EXPECTED = "the Docker step gate starts every command that the run asks for: the gate report names each refusal"
REGISTRY_EXPECTED = "every line of the run registry is written whole, and the file loads back with the entries, hashes and proofs that the run holds"
UNRESOLVED_EXPECTED = "each registered resource is confirmed as made, or its create command ended without one: the run removes no other, so check it by hand"
# The one fixed failing observation of a launch that did not end with a confirmed state (``run_registry`` failure mode 23): the cleanup is inconclusive.
UNSETTLED_LAUNCH = "unsettled: a launch of the run whose command did not end with a confirmed state"
UNSETTLED_EXPECTED = (
    "each launch came back with its own answer or started no process that can create anything, or each name that its cut command can make was seen there "
    "and then proved absent, and no process of the run may still run: until then the cleanup is inconclusive, so check the run's names by hand"
)
# Owner decision B (Dec 15 2026, round 9): a run removes no image tag. Its record says so in one fixed literal line of its teardown section, which points to the
# run's kept registry file, where the tags are named; the record itself holds no name. The operator removes the tags with the prune command of
# ``tests.fast.image_tag``.
IMAGE_TAGS_KEPT_BY_DESIGN = "image tags are kept by design: the run removes none and lists each in its registry file"
IMAGE_TAGS_KEPT_BY_DESIGN_EXPECTED = "each image tag that the run built stays until the operator removes it: the run's registry.jsonl lists it"
LEFTOVER_STEP = "the cleanups that the run registered ran"
# One fixed failing observation for each container that the teardown could not confirm gone, named by its role: the word after the run's token in its name.
UNSETTLED = {
    "secrets": "unsettled: the one-off container that gave the secret files is not confirmed gone, so the run keeps its folders",
    "chown": "unsettled: the one-off container that gave the warehouse volume its owner is not confirmed gone, so the run keeps its folders",
    "volume": "unsettled: a one-off container that read the warehouse volume is not confirmed gone, so the run keeps its folders",
    "run": "unsettled: a one-off container of a program of the run is not confirmed gone, so the run keeps its folders",
}
UNSETTLED_OTHER = "unsettled: a registered container of the run is not confirmed gone, so the run keeps its folders"
NOT_GONE_EXPECTED = "each container that the run made or launched is confirmed gone before its folders are removed: check the registry's names by hand"
NEW_VOLUME_CASE = "a volume that was not there before the run's first one-off container is there after its teardown"
NEW_VOLUME_EXPECTED = (
    "every volume that is there after the teardown, but a kept one, was there before the first one-off: compare the volume listing by hand, nothing was removed"
)
# The removal step of each kind of registered resource (``remove_registered``).
REMOVAL_STEPS = {
    "container": "remove the run's registered containers",
    "volume": "remove the run's registered volumes",
    "network": "remove the run's registered networks",
    "folder": "remove the run's registered folders",
    "object": "delete the run's registered objects",
    "topic": "delete the run's registered topics",
    "branch": "delete the run's registered branches",
    "tag": "delete the run's registered tags",
    "pod": "delete the run's registered pods",
    "namespace": "delete the run's registered namespaces",
    "configmap": "delete the run's registered config maps",
    "serviceaccount": "delete the run's registered service accounts",
    "job": "delete the run's registered jobs",
    "deployment": "delete the run's registered deployments",
    "hostfolder": "remove the run's registered folders on a host",
}
FIXED_STEPS = (READ_BACK, TEARDOWN_ENDED, UNNAMED_STEP, LEFTOVER_STEP, *REMOVAL_STEPS.values())
CLEAN = "read-back by run label: nothing that the run made remains, but what it keeps"
LEFT = "read-back by run label: something that the run made remains, or a listing failed: check by the registry in the run folder"
PENDING = "pending"
BLOCKED_STEP = "a required step could not run"
WITHHELD = "withheld"
WITHHELD_FEATURE = "a run whose record is withheld"
REASONS = ("", run_save.INTERRUPTED, BLOCKED_STEP)
NAMES_CASE = "no name of the run is there before its setup"
NAMES_EXPECTED = (
    "each listing of every container, volume, network and image succeeds and shows no name that holds the run's token: else the run starts no setup and "
    "removes nothing"
)
# The setup check of the images of a run's one-off containers: each image that a one-off uses and that the run does not build is read where the one-off
# runs, before the setup makes anything (``one_off_images``).
IMAGES_CASE = "every image of the run's one-off containers is on the machine that runs them"
IMAGES_EXPECTED = (
    "each image that a one-off container of the run uses and that the run does not build is on the machine that runs it, read there by its ID without a "
    "pull: else the run starts no setup, and each absent image is named with the command that puts it there"
)
IMAGE_ID = re.compile(r"sha256:[0-9a-f]{64}\n")
REVISION = re.compile(r"no commit|[0-9a-f]{40}(?: with uncommitted changes)?")
DIGEST = re.compile(r"(?:[0-9a-f]{64})?")
STARTED = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z")
LAST_EXIT = 255
LONGEST_SECONDS = 10_000_000
GROUPS = ("flags", "exit codes", "seconds")


class NoText(list):  # type: ignore[type-arg]
    """The command list and the log of a minimal run: it keeps nothing, so that a shared helper that appends a command line saves none."""

    def append(self, item: object) -> None:
        return None

    def extend(self, items: Iterable[object]) -> None:
        return None

    def insert(self, index: Any, item: object) -> None:
        return None


def evidence(flags: Mapping[str, bool] | None = None, exits: Mapping[str, int] | None = None, seconds: Mapping[str, float] | None = None) -> dict[str, Any]:
    """The values of one observation, checked by their types. A value of another type or out of its range is a ``ValueError`` that names no value."""
    found: dict[str, Any] = {}
    if flags:
        if not all(isinstance(name, str) and type(value) is bool for name, value in flags.items()):
            raise ValueError("a flag is a name and true or false")
        found["flags"] = {str(name): value for name, value in flags.items()}
    if exits:
        # The status of a deadline (``tool_reply.passed_deadline``) is kept as its plain number.
        whole = all(type(value) is int or passed_deadline(value) for value in exits.values())
        if not whole or not all(isinstance(name, str) and -LAST_EXIT <= value <= LAST_EXIT for name, value in exits.items()):
            raise ValueError("an exit code is a name and a whole number from -255 to 255")
        found["exit codes"] = {str(name): int(value) for name, value in exits.items()}
    if seconds:
        if not all(
            isinstance(name, str) and type(value) in (int, float) and math.isfinite(value) and 0 <= value <= LONGEST_SECONDS for name, value in seconds.items()
        ):
            raise ValueError("a duration is a name and a number of seconds")
        found["seconds"] = {str(name): round(float(value), 3) for name, value in seconds.items()}
    return found


def rendered(values: Mapping[str, Any]) -> str:
    """The observed text of the values of one observation."""
    return ", ".join(f"{name}: {value}" for group in GROUPS for name, value in values.get(group, {}).items()) or "no further value"


@dataclass
class MinimalObservation(Observation):
    """An observation of a minimal record: its values by type, and the text that they render."""

    values: dict[str, Any] = field(default_factory=dict)


def observation(case: str, step: str, expected: str, passed: bool, values: dict[str, Any]) -> MinimalObservation:
    return MinimalObservation(case, step, expected, rendered(values), passed, values)


@dataclass(init=False, eq=False)
class MinimalRecord(Record):
    """A record whose observations hold only fixed text of its source files, true or false, exit codes and durations. ``sources`` are the runner's file and the
    files of the helpers that write observations for it; the shared files are always among them. ``gate_report`` is the report of the Docker step gate (rule
    G4): each refusal by its fixed text and each Docker name of the run's registry that is possibly left behind, which the save checks against the registry."""

    gate_report: list[str] = field(default_factory=list)

    def __init__(
        self, feature: str, slug: str, rerun: str, *, sources: Collection[Path], mode: str = "full", gated: Mapping[str, Sequence[str]] | None = None
    ) -> None:
        super().__init__(feature=feature, slug=slug, rerun=rerun, mode=mode)
        self.gate_report = []
        self.commands = NoText()
        self.cleanup = PENDING
        self._sources = tuple(sources)
        # Each gated check with the kinds of the proofs that it takes, in order (``proven_gate.KINDS``).
        if gated is not None and not isinstance(gated, Mapping):
            raise TypeError("the gated checks map each case to the kinds of the gate's proofs that it takes")
        self._gated = {case: tuple(kinds) for case, kinds in (gated or {}).items()}
        for kinds in self._gated.values():
            if not kinds or not set(kinds) <= proven_gate.KINDS:
                raise ValueError("a gated check names one or more kinds of the gate's proofs")
        self._registry: run_registry.Registry | None = None

    def bind(self, registry: run_registry.Registry) -> None:
        """Bind the record to its run's registry: a gated check passes only on a proof that the gate issued for that run (``proved``). A record with gated
        checks makes the registry a gated run's: it takes a settlement only from the gate."""
        if self._gated:
            registry.require_gate()
        self._registry = registry

    @property
    def sources(self) -> tuple[Path, ...]:
        return (*SHARED_SOURCES, *self._sources)

    def check(
        self,
        case: str,
        step: str,
        expected: str,
        passed: bool,
        *,
        flags: Mapping[str, bool] | None = None,
        exits: Mapping[str, int] | None = None,
        seconds: Mapping[str, float] | None = None,
    ) -> bool:
        """Add one observation and give back whether it held. ``passed`` is exactly true or false. A gated check (``gated``) is passed only by ``proved``:
        a true ``passed`` records it as failed and raises ``GateRefused``."""
        if type(passed) is not bool:
            raise ValueError("whether a check held is true or false")
        refused = passed and case in self._gated
        self.observations.append(observation(case, step, expected, passed and not refused, evidence(flags, exits, seconds)))
        if refused:
            raise run_registry.GateRefused(GATED_BY_BOOL)
        return passed

    def proved(
        self,
        case: str,
        step: str,
        expected: str,
        proofs: object,
        *,
        steps: Sequence[proven_gate.Step] = (),
        also: bool = True,
        flags: Mapping[str, bool] | None = None,
        exits: Mapping[str, int] | None = None,
        seconds: Mapping[str, float] | None = None,
    ) -> bool:
        """Add one observation of a gated check and give back whether it held: only when ``proofs`` (one proof or a tuple or list of them) are as many as
        the kinds that the check declares, each a distinct passing proof that the gate issued for this run, of the declared kind in its place and of exactly
        the step that ``steps`` names there (``proven_gate.step_of``), and ``also``, the runner's own further conditions, is true. A bool, a copy, another
        run's proof, a proof of another step or kind, a kept branch or one proof in two places fails it."""
        items = tuple(proofs) if isinstance(proofs, (tuple, list)) else (proofs,)
        kinds = self._gated.get(case, ())
        registry = self._registry
        passed = bool(
            registry is not None
            and kinds
            and len(items) == len(kinds) == len(steps)
            and len({id(item) for item in items}) == len(items)
            and type(also) is bool
            and also
            and all(
                proven_gate.genuine(item, registry) and item.passed and step.kind == kind and proven_gate.step_of(item) == step
                for item, kind, step in zip(items, kinds, steps, strict=True)
            )
        )
        self.observations.append(observation(case, step, expected, passed, evidence(flags, exits, seconds)))
        return passed

    def expect(self, case: str, step: str, expected: str, observed: str, passed: bool) -> bool:
        """The form of the shared helpers that older records use too: only whether it held is kept, never ``observed``."""
        return self.check(case, step, expected, passed, flags={"held": passed} if type(passed) is bool else None)

    def close(self, log: list[str], *, blocked: str = "", recheck: Callable[[], str] | None = None) -> int:
        raise TypeError("a minimal record is saved only by the end of its minimal run")


def check(
    record: Record,
    case: str,
    step: str,
    expected: str,
    passed: bool,
    *,
    flags: Mapping[str, bool] | None = None,
    exits: Mapping[str, int] | None = None,
    seconds: Mapping[str, float] | None = None,
) -> bool:
    """``record.check`` for a helper that serves both a minimal record and an older one, which keeps the rendered values as its observed text."""
    if isinstance(record, MinimalRecord):
        return record.check(case, step, expected, passed, flags=flags, exits=exits, seconds=seconds)
    return record.expect(case, step, expected, rendered(evidence(flags, exits, seconds)), passed)


def new_names(record: Record, docker: run_registry.Docker, run: str) -> bool:
    """The check that a local run makes before its setup, and registers nothing before it: no name that holds its token is there
    (``run_registry.names_unused``). A runner whose check did not hold starts nothing."""
    unused = run_registry.names_unused(docker, run)
    return check(record, NAMES_CASE, "setup", NAMES_EXPECTED, unused, flags={"no name that holds the run's token is there": unused})


@dataclass(frozen=True)
class OneOffImage:
    """An image that a runner's one-off containers use and that the run does not build: its reference, its role in the fixed refusal and the command that
    puts it on the machine. A runner keeps every such image in one list (``ONE_OFF_IMAGES``)."""

    image: str
    role: str
    obtain: str

    def refusal(self) -> str:
        return f"the {self.role} image is not on this machine: {self.obtain}"


def one_off_images(record: Record, docker: run_registry.Docker, images: Iterable[OneOffImage]) -> bool:
    """The setup check of ``images`` on the machine that ``docker`` reaches (``IMAGES_CASE``): each is read by its ID with ``docker image inspect``, which
    pulls nothing. An image whose read failed, gave no answer or printed anything but its one ID is absent: its fixed refusal is printed on standard error.
    A runner whose check did not hold starts nothing."""
    absent = []
    for item in images:
        try:
            code, out = docker(["image", "inspect", "--format", "{{.Id}}", item.image])
        except run_registry.NO_ANSWER:
            code, out = 1, ""
        if code != 0 or IMAGE_ID.fullmatch(out) is None:
            absent.append(item)
    for item in absent:
        sys.stderr.write(item.refusal() + "\n")
    present = not absent
    return check(record, IMAGES_CASE, "setup", IMAGES_EXPECTED, present, flags={"every one-off image is on the machine": present})


def constant_text(node: ast.AST) -> str | None:
    """The text of a string constant of a source file, or of a sum of such constants."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = constant_text(node.left), constant_text(node.right)
        return None if left is None or right is None else left + right
    return None


def literals_of(sources: Collection[Path]) -> frozenset[str]:
    """Every string constant of the source files. A file that cannot be read or parsed gives an error, so the record is withheld."""
    found: set[str] = set()
    for path in sources:
        for node in ast.walk(ast.parse(path.read_text())):
            text = constant_text(node)
            if text is not None:
                found.add(text)
    return frozenset(found)


@dataclass(frozen=True)
class LeftReport:
    """What a run leaves for its owner: the names of the folders (each of the form of ``folder_form``) and the count of the registry names that were dropped.
    Only ``leftover_report`` makes one."""

    names: tuple[str, ...] = ()
    dropped: int = 0


def folder_form(name: object, run_hex: str) -> bool:
    """Whether ``name`` is a plain absolute path whose last name is the form of a scratch folder of the project (``FOLDER_PREFIX``: words, or a run ID and
    ``-live``), ``_`` and ``run_hex``, the token of the run that registered it."""
    if not isinstance(name, str) or run_registry.RUN_HEX.fullmatch(run_hex) is None or run_registry.FOLDER.fullmatch(name) is None:
        return False
    last = name.rpartition("/")[2]
    return posixpath.normpath(name) == name and last.endswith(f"_{run_hex}") and FOLDER_PREFIX.fullmatch(last[: -len(run_hex) - 1]) is not None


def leftover_name(name: str, run_hex: str) -> str:
    """The one text by which a report names a folder that passed ``folder_form``: the token of its registry and its basename, never a folder above it."""
    return f"{run_hex}/{name.rpartition('/')[2]}"


def leftover_report(run: MinimalRun, scan_for: Record | None = None) -> LeftReport:
    """The one report of what ``run`` leaves for its owner, the only code that makes a ``LeftReport``: the folders of the registries that the run started or
    found that their authority did not say were gone (``Registry.surviving_folders``), but those that the run kept on purpose, each in the order of its
    registry and named by its registry's token and its basename only (``leftover_name``), never by a folder above it. A name that is not of the form of a
    scratch folder of its registry's run (``folder_form``) is dropped, and so is one that the shared scan of ``scan_for``, a withheld record, refuses; when
    that scan cannot be made every name is dropped. ``dropped`` counts only these registry names."""
    wanted: list[tuple[str, str]] = []
    for registry in run.registries():
        wanted += [(name, registry.run) for name in registry.surviving_folders(run.kept) if all(name != found for found, _ in wanted)]
    scan = None
    cannot = False
    if scan_for is not None:
        try:
            scan = run_save.shared_scan(scan_for, None)
        except OSError, UnicodeError, ValueError, RuntimeError, KeyError, TypeError:
            cannot = True
    shown = [leftover_name(name, token) for name, token in wanted if not cannot and folder_form(name, token)]
    names = tuple(text for text in shown if scan is None or not run_save.must_withhold(scan, [text]))
    return LeftReport(names, len(wanted) - len(names))


def form_problem(record: MinimalRecord, report: LeftReport | None = None) -> bool:
    """Whether anything of the record is not in the minimal form. The names and the count of ``left_for_owner`` and ``left_dropped`` must be exactly those of
    ``report``, the run's report (none: no name and no count)."""
    try:
        literals = literals_of(record.sources)
    except OSError, UnicodeError, SyntaxError, ValueError:
        return True

    def fixed(text: object) -> bool:
        return isinstance(text, str) and str(text) in literals

    texts: list[object] = [record.feature, record.slug, record.rerun, record.mode, *record.limits, *record.environment, *record.environment.values()]
    if not all(fixed(text) for text in texts) or list(record.commands) or record.cleanup not in (PENDING, CLEAN, LEFT):
        return True
    names, dropped = (report.names, report.dropped) if report is not None else ((), 0)
    if type(record.left_for_owner) is not tuple or record.left_for_owner != names or type(record.left_dropped) is not int or record.left_dropped != dropped:
        return True
    revision = isinstance(record.revision, str) and REVISION.fullmatch(record.revision) is not None
    if not revision or DIGEST.fullmatch(str(record.tree_sha256)) is None or STARTED.fullmatch(str(record.started_utc)) is None:
        return True
    for item in record.observations:
        if type(item) is not MinimalObservation or type(item.passed) is not bool or not all(fixed(text) for text in (item.case, item.step, item.expected)):
            return True
        values = item.values
        if not isinstance(values, dict) or not set(values) <= set(GROUPS) or not all(isinstance(group, dict) for group in values.values()):
            return True
        try:
            checked = evidence(values.get("flags"), values.get("exit codes"), values.get("seconds"))
        except ValueError:
            return True
        if checked != values or item.observed != rendered(values) or not all(fixed(name) for group in values.values() for name in group):
            return True
    return False


def withhold(record: MinimalRecord, report: LeftReport) -> None:
    """Replace everything that the record holds by one fixed failing observation, and give it the names and the count of ``report``, which the one function
    made with the shared scan on each name."""
    record.observations[:] = [observation(FORM_CASE, "control", FORM_EXPECTED, False, {"flags": {"held": False}})]
    record.feature, record.rerun, record.mode, record.revision, record.tree_sha256 = WITHHELD_FEATURE, WITHHELD, WITHHELD, "no commit", ""
    record.limits = []
    record.left_for_owner = report.names
    record.left_dropped = report.dropped
    record.environment = {}
    record.commands = NoText()
    record.cleanup = record.cleanup if record.cleanup in (PENDING, CLEAN, LEFT) else LEFT


class MinimalRun:
    """One run of a minimal record: its token, and once it starts its run folder under ``runs`` with the registry and the teardown journal. ``teardown_steps``
    are the names of the steps that its teardown gives, as the source writes them. ``source_copy`` is the runner's own file, saved beside the record."""

    def __init__(self, record: MinimalRecord, runs: Path, *, teardown_steps: Collection[str] = (), source_copy: Path | None = None, token: str | None = None):
        self.record = record
        self.runs = runs
        self.teardown_steps = tuple(teardown_steps)
        self.source_copy = source_copy
        self.token = token or secrets.token_hex(4)
        # The run's placement from the one entry point (``data_cache.started``), which ``start`` takes instead of a placement check of its own.
        self.placement: data_cache.Placement | None = None
        self.log = NoText()
        self.folder: Path | None = None
        self._registry: run_registry.Registry | None = None
        self._journal: run_registry.Journal | None = None
        # The registries of earlier runs that this run's teardown works on (``remove_registered``) and the entries that it keeps on purpose.
        self.taken: list[run_registry.Registry] = []
        self.kept: list[run_registry.Entry] = []
        # The report of what the run leaves for its owner, made once by ``leftover_report`` in the finalization.
        self.report: LeftReport | None = None
        # The one state of the Docker step gate for this run: every refusal goes to it, also one from before the run has a registry.
        self.state = run_registry.GateState()

    def report_on(self, registry: run_registry.Registry) -> None:
        """Share the run's state with ``registry``, which the run's cleanup reads (an earlier run's, for a teardown of what that run kept): a failure of either
        registry refuses every later Docker command of the run, and the saved record and log hold the refusals and the names left behind of both (rule G4)."""
        registry.join(self.state)

    def start(self) -> None:
        """Make the run folder, the registry and the journal. It runs before anything that the run makes. The folder is the run's from before the registry's
        first line is written, so a run whose registry cannot be started raises and is still saved in that one folder."""
        if self.folder is not None:
            return
        # The one placement check of the run, before its folder: the entry point's placement when it is of this runs/ folder, otherwise a check here (a
        # run started outside the entry point, or a runs/ folder that differs from the placed one). A refusal (data_cache.DataCacheError) writes nothing.
        placement = data_cache.reused(self.placement, self.runs)
        folder = run_save.new_folder(self.record, self.runs, placement=placement)
        registry = run_registry.Registry(folder, self.token, create=False, state=self.state)
        registry.placement = placement
        self._registry = registry
        if isinstance(self.record, MinimalRecord):
            self.record.bind(registry)
        self._journal = run_registry.Journal(folder, {*self.teardown_steps, *FIXED_STEPS})
        self.folder = folder
        registry.begin()

    @property
    def registry(self) -> run_registry.Registry:
        if self._registry is None:
            raise RuntimeError("the run has not started")
        return self._registry

    def registries(self) -> list[run_registry.Registry]:
        """The run's own registry, when it started, every other that its teardown works on, and every registry of an earlier run that the run loaded
        (``run_registry.kept_registry``, noted on the run's placement), each once."""
        found = [each for each in (self._registry, *self.taken) if each is not None]
        for each in () if self.placement is None else self.placement.found:
            if all(each is not other for other in found):
                found.append(each)
        return found

    def take(self, registry: run_registry.Registry, keep: Collection[run_registry.Entry]) -> None:
        """Note, before a removal, the registry that the teardown works on and the entries that it keeps on purpose."""
        if all(registry is not each for each in self.registries()):
            self.taken.append(registry)
        self.kept.extend(keep)

    @property
    def journal(self) -> run_registry.Journal:
        if self._journal is None:
            raise RuntimeError("the run has not started")
        return self._journal


class Teardown:
    """The steps of a teardown. Each runs, whatever the ones before it did, and one fixed line with its name and whether it held is on disk before the next.
    A step holds only when its action returns exactly true. After the first line that cannot be written, no further step runs, and none holds."""

    def __init__(self, run: MinimalRun) -> None:
        self.run = run
        self.journal_failed = False

    def check(self, step: str, action: Callable[[], object]) -> bool:
        """A step whose result is part of the verdict, such as a restore."""
        return self.take(step, action, check=True)

    def remove(self, step: str, action: Callable[[], object]) -> bool:
        """A removal step. Its result is in the journal and the log; the cleanup answer is the read-back alone."""
        return self.take(step, action, check=False)

    def take(self, step: str, action: Callable[[], object], *, check: bool) -> bool:
        if self.journal_failed:
            return False
        try:
            held = action() is True
        except BaseException:
            held = False
        try:
            try:
                self.run.journal.append(step, held, check=check)
            except ValueError:
                self.run.journal.append(UNNAMED_STEP, False, check=True)
        except OSError, ValueError:
            self.journal_failed = True
        return held


def remove_registered(steps: Teardown, cleaner: run_registry.Cleaner, kinds: Collection[str], keep: Collection[run_registry.Entry] = ()) -> None:
    """The one shared step of a teardown for what the run registered, one step for each kind, in the order given. It proves first each pending Docker entry of
    the kind that a command of the run was sent to create (``Cleaner.prove``: the engine holds its exact name with its label), so a create whose reply was
    lost by a deadline or a stop, or a launched one-off that survived, is the run's to remove. A proof that fails leaves only its own entry unresolved. Then
    every entry of the kind that the run owns, but the kept ones, the last registered first and the cleaner's ``catalog_data`` after all others, is removed
    by the shared cleaner whatever the ones before it did. The folders' step removes nothing unless the engine confirms each container that the run made or
    launched gone (``Cleaner.confirm_gone``). The runner's read-back is the last step. It runs in the finalization, where the stop rule refuses none of its
    commands."""
    if kept := [kind for kind in kinds if kind in run_registry.KEPT_DOCKER_KINDS]:
        raise ValueError(f"a run removes no image tag, so no teardown step takes the kind {kept[0]}")
    steps.run.take(cleaner.registry, keep)
    for kind in kinds:

        def remove(kind: str = kind) -> bool:
            entries = cleaner.registry.entries(kind)
            for entry in entries:
                if kind in run_registry.REMOVED_DOCKER_KINDS and entry not in keep and cleaner.registry.sent(entry):
                    with contextlib.suppress(Exception):
                        cleaner.prove(entry)
            if kind == "folder" and not cleaner.confirm_gone(keep):
                # A container that may mount one of them is not confirmed gone: every folder is kept, and the read-back fails.
                return False
            wanted = [entry for entry in reversed(entries) if entry not in keep and cleaner.registry.owns(entry)]
            wanted.sort(key=lambda entry: entry is cleaner.catalog_data)
            return all([cleaner.remove(entry) for entry in wanted])

        steps.remove(REMOVAL_STEPS[kind], remove)


def unsettled_case(token: str, name: str) -> str:
    """The fixed observation of a container ``name`` of the run ``token`` that is not confirmed gone: its role is the last word after the token, before an
    optional number (``<project>-wrong-secrets`` is the secrets role)."""
    role = re.fullmatch(rf".*{re.escape(token)}(?:-[a-z]+)*-([a-z]+)(?:-[0-9]+)?", name)
    return UNSETTLED.get(role[1], UNSETTLED_OTHER) if role else UNSETTLED_OTHER


def passing_so_far(run: MinimalRun) -> bool:
    """Whether the run observed something, every observation holds so far, its registry loads back whole and no stop arrived or waits. A teardown that keeps
    something of a passing run asks this. A check that fails later, or a stop that comes later, still makes the verdict not a pass, and what was kept stays."""
    # The waiting stops are read first: another thread can take one between the two reads, and then it has arrived.
    stopped = bool(signal.sigpending() & set(STOP_SIGNALS)) or run_save.stop_arrived()
    observed = run.record.observations
    own = any(item.case != run_record.ADMIT_CASE for item in observed)
    return not stopped and own and all(item.passed for item in observed) and run.registry.whole()


def log_text(run: MinimalRun, steps: list[tuple[str, bool, bool]]) -> str:
    """The saved log: the journal's lines, the observations' lines, each of fixed text, and the Docker step gate's report (rule G4)."""
    lines = [f"teardown: {step}: {held}\n" for step, held, _ in steps]
    return "".join([*lines, *run.record.report_lines(), *(f"{line}\n" for line in run.record.gate_report)])


def gate_report_problem(run: MinimalRun) -> bool:
    """Whether a line of the gate's report is not of its form: a fixed refusal of the gate, or the kind and exact name of a Docker entry of a registry of
    the run that is possibly left behind. No other text reaches the record or the log by it."""
    held = [entry for registry in run.state.registries for entry in registry.entries(*run_registry.DOCKER_KINDS)]
    names = {f"{docker_gate.LEFT_PREFIX}{entry.kind} {entry.name}" for entry in held}
    return not all(isinstance(line, str) and (line in docker_gate.REFUSALS or line in names) for line in run.record.gate_report)


def save(run: MinimalRun, reason: str, steps: list[tuple[str, bool, bool]], stopped: Callable[[], bool]) -> int:
    """The one save of a minimal run: the verdict from the observations and ``reason``, the log, the copy of the source, the label and the record, each written
    and read back, and the record printed once. ``stopped`` is the last stop check: it runs after the verdict is formed and the attachments are written and
    before the record is, and a stop that it finds makes the verdict blocked."""
    record, folder = run.record, run.folder
    if folder is None:
        raise RuntimeError("the run has not started")
    record.settle(reason)
    # The minimal form is stricter than the sealed values of an older sealed run, so only a refusal of admission or of the run's class is taken here.
    refused = run_data.output_problem(record)
    if gate_report_problem(run):
        record.gate_report = []
        record.check(LEFT_BEHIND, "teardown", LEFT_BEHIND_EXPECTED, False)
    withheld = run_data.class_of(record) is None or form_problem(record, run.report) or refused not in ("", run_data.UNSEALED)
    files: dict[str, str] = {}
    if not withheld:
        try:
            files["log.txt"] = log_text(run, steps)
            if run.source_copy is not None:
                files[f"{record.slug}.py.txt"] = str(run_data.source_text(run.source_copy))
            scan = run_save.shared_scan(record, None)
            withheld = scan is not None and run_save.must_withhold(scan, run_save.payload_of(record, files))
        except OSError, UnicodeError, ValueError:
            withheld = True
    if withheld:
        # What the run made in its folder goes (the folder is the run's own, so a program's files in it too), but its registry and teardown journal: no payload
        # stays beside the withheld record. A file that cannot be removed fails the save closed: no record is written (rule D-N4.8).
        if data_cache.remove_created(folder, keep={folder, folder / run_registry.REGISTRY_FILE, folder / run_registry.JOURNAL_FILE}):
            sys.stderr.write(f"{record.slug}: {data_cache.LEFT_BEHIND} ({leftover_name(folder.name, run.token)})\n")
            return 1
        run.registry.refresh_local()
        run.report = leftover_report(run, record)
        withhold(record, run.report)
        record.settle(reason)
        files = {"log.txt": log_text(run, [])}
    try:
        for name, text in files.items():
            run_save.write_text(folder / name, text)
            run_save.read_back(folder / name, text)
        if stopped():
            record.settle(run_save.INTERRUPTED)
        record.write_record(folder)
    except OSError:
        left = remove_verified(folder)
        said = "there is no record" if not left else "its record or label cannot be removed and may still say pass"
        sys.stderr.write(f"{record.slug}: the record cannot be written, so {said}\n")
        return 1
    if folder.is_relative_to(run_record.ROOT):
        return record.report(folder)
    return 0 if record.outcome == "pass" else 1


def run_cleanup(controller: run_save.StopController, cleanup: run_save.Cleanup) -> bool:
    """Run one cleanup that the run registered and did not run, and take it off the list whatever it does."""
    try:
        cleanup.run()
    finally:
        if cleanup in controller.cleanups:
            controller.cleanups.remove(cleanup)
    return True


# The seconds that the finalization waits for the launches of the run's other threads to end before its teardown.
SETTLE_SECONDS = 120


def finalize(
    controller: run_save.StopController,
    run: MinimalRun,
    teardown: Callable[[Teardown], object] | None,
    read_back: Callable[[], object] | None,
    blocked: Callable[[], bool],
) -> int:
    """The end of a minimal run, in the main thread only. The stop signals are blocked first and the pending ones read; then, once every launch of the run has
    ended (``admitted_launch.settled``, within ``SETTLE_SECONDS``), the teardown runs with every command admitted, so it sweeps what they made (when the
    wait expires, the registry is sealed first and the teardown removes nothing whose launch is open: rule M4.1(b)); then the registry is sealed and the
    read-back runs, which starts and marks nothing, and holds only when the launches had ended; then one verdict is taken, with
    any stop that arrived, saved and printed once. In a runner's own process the signals are then ignored to its end; else the handlers and the mask of
    before are put back."""
    if threading.current_thread() is not threading.main_thread():
        raise RuntimeError("a run is finalized in the main thread")
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, STOP_SIGNALS)

    def note(number: int, _frame: FrameType | None) -> None:
        if not controller.cut:
            controller.arrived.append(number)

    previous = {number: signal.signal(number, note) for number in STOP_SIGNALS}
    controller.finalizing = True

    def stopped() -> bool:
        run_save.take_pending(controller.arrived)
        return bool(controller.arrived)

    def last_stop() -> bool:
        # The cutoff is set before the count: a handler that ran before it is in the count, and one that runs after it does nothing.
        controller.cut = controller.final
        return stopped()

    try:
        stopped()
        record = run.record
        # A stop before the steps leaves the run to be started here. A registry that cannot be started is not whole, which the check below records.
        with contextlib.suppress(run_registry.RegistryWriteError):
            run.start()
        steps = Teardown(run)
        settled = admitted_launch.settled(SETTLE_SECONDS)
        if not settled:
            # Rule M4.1(b): the wait expired, so the registry is sealed before the teardown: nothing launches after it, the cleanup removes nothing whose
            # launch is still open, and each such entry is recorded below as possibly left behind (``Registry.unresolved``).
            with contextlib.suppress(RuntimeError):
                run.registry.seal()
        while controller.cleanups and not steps.journal_failed:
            leftover = controller.cleanups[-1]
            steps.take(LEFTOVER_STEP, functools.partial(run_cleanup, controller, leftover), check=True)
        if teardown is not None:
            try:
                teardown(steps)
            except BaseException:
                steps.take(TEARDOWN_ENDED, lambda: False, check=True)
        with contextlib.suppress(RuntimeError):
            run.registry.seal()
        answer = read_back if read_back is not None else lambda: True

        def read_back_held() -> bool:
            # ``run_registry`` failure mode 23: a launch that is not settled leaves the read-back incomplete, whatever the runner's own read-back says.
            # So does a process of the run that the in-memory record holds and that may still run, a client of the sealed read-back that outlived its kill
            # included (``admitted_launch`` failure mode 26, rule 3): a clean reply of such a client saves no pass.
            with admitted_launch.recorded(run.registry):
                held = answer() is True
            return held and not run.registry.unsettled_launches() and not admitted_launch.may_run(run.registry)

        clean = steps.take(READ_BACK, read_back_held if settled else lambda: False, check=True)
        # Whatever ended the cleanup, the one report names each folder of the registries that the run started or found that its authority did not say is gone.
        run.report = leftover_report(run)
        record.left_for_owner = run.report.names
        record.left_dropped = run.report.dropped
        record.require_observation()
        for kind in dict.fromkeys(entry.kind for entry in run.registry.unresolved()):
            record.check(UNRESOLVED[kind], "teardown", UNRESOLVED_EXPECTED, False)
        if run.registry.unsettled_launches() or admitted_launch.may_run(run.registry):
            record.check(UNSETTLED_LAUNCH, "teardown", UNSETTLED_EXPECTED, False)
        for case in dict.fromkeys(unsettled_case(run.registry.run, entry.name) for entry in run.registry.not_gone()):
            record.check(case, "teardown", NOT_GONE_EXPECTED, False)
        if run.registry.new_volumes:
            record.check(NEW_VOLUME_CASE, "teardown", NEW_VOLUME_EXPECTED, False)
        if run.registry.entries("image"):
            record.check(IMAGE_TAGS_KEPT_BY_DESIGN, "teardown", IMAGE_TAGS_KEPT_BY_DESIGN_EXPECTED, True)
        # No run passes, and no later teardown could trust its file, when a line of the registry failed or the file does not hold what the run holds.
        whole = run.registry.whole()
        if not whole:
            record.check(REGISTRY_NOT_WHOLE, "teardown", REGISTRY_EXPECTED, False)
        try:
            journal = run.journal.read()
        except OSError, ValueError:
            journal, steps.journal_failed = [], True
        for step, held, checked in journal:
            if checked:
                record.check(step, "teardown", TEARDOWN_EXPECTED, held, flags={"held": held})
        if steps.journal_failed:
            record.check(JOURNAL_STEP, "teardown", TEARDOWN_EXPECTED, False)
        record.cleanup = CLEAN if clean else LEFT
        # Rule G4: each refusal of the gate and each Docker name possibly left behind, in the saved record and its log, from the run's one state
        # (``MinimalRun.state``). The run already fails by the cleanup's read-back or the unresolved entry that left the name.
        record.gate_report = docker_gate.report(run.state)
        if any(line in docker_gate.REFUSALS for line in record.gate_report):
            record.check(GATE_REFUSED, "teardown", GATE_REFUSED_EXPECTED, False)
        try:
            is_blocked = blocked()
        except BaseException:
            is_blocked = True
        reason = run_save.INTERRUPTED if stopped() else (BLOCKED_STEP if is_blocked or not whole else "")
        return save(run, reason, journal, last_stop)
    finally:
        controller.finalizing = False
        if controller.final:
            # An ignored signal that is pending is discarded: nothing that comes after the verdict is part of the run.
            for number in STOP_SIGNALS:
                signal.signal(number, signal.SIG_IGN)
        else:
            after: list[int] = []
            run_save.take_pending(after)
            controller.arrived.extend(after)
            controller.raised = controller.raised or bool(controller.arrived)
            for number, handler in previous.items():
                signal.signal(number, signal.SIG_DFL if handler is None else handler)
            signal.pthread_sigmask(signal.SIG_SETMASK, mask)


def minimal_run(
    run: MinimalRun,
    steps: Callable[[], object],
    teardown: Callable[[Teardown], object],
    read_back: Callable[[], object],
    *,
    blocked: Callable[[], bool] = lambda: False,
    preflight: Callable[[], int | None] | None = None,
) -> int:
    """The one way a minimal run runs and ends, under the stop rule (``run_save.stop_rule``): ``steps`` is the only code that a stop cuts short, and
    ``teardown`` and ``read_back`` run in the finalization. The run starts through the one entry point (``data_cache.started``), whose placement check runs
    before anything else, before ``preflight`` too; a placement refusal, then or later, is one fixed line and exit 1. ``preflight`` makes nothing; its refusal
    code is returned and no run folder is made. A stop or an error in it ends the run with a record and no teardown, because nothing was made. ``blocked``
    says whether a required step could not run."""
    body = functools.partial(placed_run, run, steps, teardown, read_back, blocked=blocked, preflight=preflight)
    return data_cache.started(body, run.runs, name=run.record.slug)


def placed_run(
    run: MinimalRun,
    steps: Callable[[], object],
    teardown: Callable[[Teardown], object],
    read_back: Callable[[], object],
    placement: data_cache.Placement,
    *,
    blocked: Callable[[], bool],
    preflight: Callable[[], int | None] | None,
) -> int:
    """The body of ``minimal_run``, from the run's checked placement."""
    run.placement = placement
    refusal: int | None = None
    began = False

    if run_data.class_of(run.record) is None:
        run_data.refuse(run.record, run_data.NO_CLASS)
        steps, preflight = run_data.nothing_to_run, None

    def body() -> None:
        nonlocal refusal, began
        if preflight is not None:
            refusal = preflight()
            if refusal is not None:
                return
        try:
            run.start()
        except data_cache.DataCacheError as refused:
            # The placement check refused before any write: the run has no folder and no record, only its fixed line.
            sys.stderr.write(f"{run.record.slug}: {refused.reason}\n")
            refusal = 1
            return
        began = True
        steps()

    code = 1
    with docker_gate.running(run.state), run_save.stop_rule() as controller:
        try:
            if not controller.stopped():
                try:
                    run_save.run_steps(body)
                except run_save.Stopped:
                    pass
                except KeyboardInterrupt:
                    controller.arrived.append(signal.SIGINT)
                except BaseException as error:
                    run.record.check(STEPS_CASE, "setup", STEPS_EXPECTED, False)
                    if isinstance(error, SystemExit):
                        raise
        finally:
            if refusal is not None and not controller.stopped():
                code = refusal
            else:
                code = finalize(controller, run, teardown if began else None, read_back if began else None, blocked)
    return code or (1 if controller.arrived or controller.print_failed else 0)


run_save.HELD_CODES.update({minimal_run.__code__, placed_run.__code__, finalize.__code__})


TEXT_ARGUMENTS = ("case", "step", "expected")
SAVED_ATTRIBUTES = ("limits", "environment", "cleanup", "feature", "rerun", "commands")
# The two fields that only the finalization sets, from the one report (``leftover_report``): a runner source never writes them.
REPORT_ATTRIBUTES = ("left_for_owner", "left_dropped")
OLD_SAVES = ("save_run", "controlled_run")
# The owner's console exception (Dec 4 2026 09:14 PST: "A"), by runner: the functions whose text alone one ``sys.stderr.write`` of that runner may write, once
# each. The ingestion runner prints its run token before its first launch (``token_line``) and, when it ends not clean, one notice that names the token and
# the jobs and runs to check by hand (``not_clean_notice``): on the console only, never in a record or a log. No other runner and no other call has one.
CONSOLE_EXCEPTIONS = {"ingestion_host": ("token_line", "not_clean_notice")}


def terminal(node: ast.AST) -> str:
    return node.id if isinstance(node, ast.Name) else node.attr if isinstance(node, ast.Attribute) else ""


def fixed_expression(node: ast.AST) -> bool:
    """A text that is a constant of the source, or a name that the save-time check proves: never built in place from a value."""
    if isinstance(node, ast.IfExp):
        return fixed_expression(node.body) and fixed_expression(node.orelse)
    return constant_text(node) is not None or isinstance(node, ast.Name | ast.Attribute)


def fixed_console(node: ast.AST) -> bool:
    """A console line of constants and module constants in capitals, joined or chosen."""
    if isinstance(node, ast.IfExp):
        return fixed_console(node.body) and fixed_console(node.orelse)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return fixed_console(node.left) and fixed_console(node.right)
    return constant_text(node) is not None or (isinstance(node, ast.Name) and node.id.isupper())


def builds_text(node: ast.AST) -> bool:
    for child in ast.walk(node):
        if isinstance(child, ast.JoinedStr) or (isinstance(child, ast.BinOp) and isinstance(child.op, ast.Mod)):
            return True
        if isinstance(child, ast.Call) and terminal(child.func) in ("str", "repr", "format"):
            return True
    return False


def named_values(node: ast.AST | None, word: tuple[str, ...] | None) -> bool:
    """Whether a values argument is a written mapping with constant names, and each value is a name that holds one of ``word`` when it is given."""
    if node is None or (isinstance(node, ast.Constant) and node.value is None):
        return True
    if not isinstance(node, ast.Dict) or not all(key is not None and constant_text(key) is not None for key in node.keys):
        return False
    return word is None or all(isinstance(value, ast.Name | ast.Attribute) and any(part in terminal(value) for part in word) for value in node.values)


def check_call_problems(call: ast.Call, first: int) -> list[str]:
    given = {name: call.args[first + index] for index, name in enumerate(TEXT_ARGUMENTS) if first + index < len(call.args)}
    keywords = {keyword.arg: keyword.value for keyword in call.keywords if keyword.arg is not None}
    given |= {name: keywords[name] for name in TEXT_ARGUMENTS if name in keywords}
    found = ["text_not_fixed"] if not all(fixed_expression(value) for value in given.values()) else []
    for name, rule, word in (
        ("flags", "flag_names_not_fixed", None),
        ("exits", "exit_not_exit_code", ("code", "exit")),
        ("seconds", "seconds_not_duration", ("seconds",)),
    ):
        if not named_values(keywords.get(name), word):
            found.append(rule)
    return found


def call_problems(call: ast.Call) -> list[str]:
    name = terminal(call.func)
    owner = terminal(call.func.value) if isinstance(call.func, ast.Attribute) else ""
    if name == "expect" and isinstance(call.func, ast.Attribute):
        return ["old_observation"]
    if name == "Record" and isinstance(call.func, ast.Name):
        return ["old_record"]
    if name in OLD_SAVES:
        return ["old_save"]
    if name == "check" and owner == "record":
        return check_call_problems(call, 0)
    if name == "check" and owner in ("", "run_minimal"):
        return check_call_problems(call, 1)
    if (name == "print" and not owner) or (name == "write" and owner in ("stdout", "stderr")):
        return [] if all(fixed_console(argument) for argument in call.args) else ["console_not_fixed"]
    if name in ("append", "extend", "insert", "update", "clear", "remove", "pop", "add", "discard", "setdefault") and owner in REPORT_ATTRIBUTES:
        return ["leftover_written"]
    if name in ("append", "extend", "insert", "update") and owner in SAVED_ATTRIBUTES:
        return ["record_text_not_fixed"] if any(builds_text(argument) for argument in call.args) else []
    if name == "MinimalRecord":
        return ["record_text_not_fixed"] if any(builds_text(keyword.value) for keyword in call.keywords) else []
    return []


def excepted_console(call: ast.Call, left: dict[str, int]) -> bool:
    """Whether a call is one of the console writes that ``CONSOLE_EXCEPTIONS`` allows its runner (``left`` counts the ones not yet seen):
    ``sys.stderr.write(<function>(...))`` with that one argument and nothing joined to it. Each one is allowed once."""
    if not (isinstance(call.func, ast.Attribute) and call.func.attr == "write" and terminal(call.func.value) == "stderr"):
        return False
    if len(call.args) != 1 or call.keywords or not isinstance(call.args[0], ast.Call) or not isinstance(call.args[0].func, ast.Name):
        return False
    function = call.args[0].func.id
    if left.get(function, 0) < 1:
        return False
    left[function] -= 1
    return True


def source_problems(source: str, runner: str | None = None) -> list[tuple[str, int]]:
    """The rule and the 1-based line of each place where a runner of the minimal form could put a value into a record or on the console, or uses the older
    record or save. ``runner`` names the runner (its file's stem), whose console exception (``CONSOLE_EXCEPTIONS``) applies, if it has one."""
    found: list[tuple[str, int]] = []
    left = dict.fromkeys(CONSOLE_EXCEPTIONS.get(runner or "", ()), 1)
    tree = ast.parse(source)
    # In source order, so that the first use of an excepted function is the one allowed.
    calls = sorted((node for node in ast.walk(tree) if isinstance(node, ast.Call)), key=lambda node: (node.lineno, node.col_offset))
    for call in calls:
        if not excepted_console(call, left):
            found += [(rule, call.lineno) for rule in call_problems(call)]
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign | ast.AugAssign | ast.AnnAssign) and node.value is not None:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in (each for item in targets for each in (item.elts if isinstance(item, ast.Tuple | ast.List) else [item])):
                slot = target.value if isinstance(target, ast.Subscript) else target
                if isinstance(slot, ast.Attribute) and slot.attr in REPORT_ATTRIBUTES and terminal(slot.value) == "record":
                    found.append(("leftover_written", node.lineno))
                elif isinstance(slot, ast.Attribute) and slot.attr in SAVED_ATTRIBUTES and terminal(slot.value) == "record" and builds_text(node.value):
                    found.append(("record_text_not_fixed", node.lineno))
    return sorted(found, key=lambda item: (item[1], item[0]))

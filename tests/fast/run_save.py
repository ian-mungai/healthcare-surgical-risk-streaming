"""The one order in which an end-to-end run saves its run folder, and the one stop controller of its runs. Every runner in ``tests/e2e`` saves through it: a
runner with attachments calls ``save_run``, and ``Record.close`` and ``Record.close_after`` call it for every other runner. What a run of the table of
``tests.fast.run_data`` may put out is decided there: a development run puts nothing out before its development data check passed, a sealed run saves sealed
observations and proven texts only (``run_data.texts_problem``: the log, each attachment, limit, command, fact and the cleanup text), and the shared scan
(``shared_scan``) reads the final texts of every run whose line says so, so no runner filters its own output. A run that saves into a folder which already
holds its evidence declares each file of it (``same_text``, or ``closed`` for a closed form, the only kind of a sealed run): a file that is not declared, or
that differs from its declaration, withholds the run, and the declared texts are read by the scan too.

A refusal of the output class comes first, then a scan, on every text that the save would write (the log, each attachment and its name, each declared evidence
file, the record as it is serialized and each of its own texts as it is, and the label). A refusal, or a scan that finds what must not be saved or that cannot
run, withholds the run: nothing of it is written or printed, and the folder holds only a fixed failing record and its label (a save removes what the
creation journal of its own run holds for the folder, ``data_cache.remove_created``: each file and folder that the run made through the save layer, the
registry's scratch folders and the minimal finalization, with the identity that it was made with, deepest first and never through a link, but the run's
registry and teardown journal, and a folder that the run made whole, with what a started program wrote in it; it reads no other registry and removes nothing
that this run did not journal or make, so a folder that the runner gave keeps every link, every folder of an earlier run and every file that the run did not
make; a removal that fails ends the save with the fixed text ``data_cache.LEFT_BEHIND`` and no record).
A verdict file, the log and an attachment are made only by an exclusive create that never follows
a link, and a name that is already there and that the run did not make refuses the save, with the fixed text ``data_cache.PRESENT`` that names the folder:
nothing is written, replaced or removed. Then the order is fixed: every attachment (the log and each file of ``attachments``, such as the environment file and
the copy of the script) is written and read back whole, and compared with the text that was written, also by a runner that has no scan; the saving and the
scan are two of the record's checks; the retention label follows and is read back too; the record is scanned again as it will be written; and ``record.json``
is written last, from the final verdict. A failed write or read of an attachment, or of the label, therefore gives a failing record. The label and the record
are then written from the final verdict by one guarded path, which the reporter also uses when a print fails: no file of the folder says pass beside a record
that says fail. When ``record.json`` itself cannot be written, there is no record: the folder is removed (a folder that the runner gave, with its evidence,
stays), the reason goes to the error output and the exit code is 1. Each removal is checked (``proven_absent``): a folder or a file that cannot be removed or
checked is said to stay, and the earlier label and record are removed before a rewrite, so that a stop in the middle leaves no earlier pass.

Every rewrite of the record and its label, also the one after a failed print, checks the output class again (``Saving.rewrite``).

The stop rule (``stop_rule``) holds one ``StopController`` for SIGINT, SIGTERM and SIGHUP. It admits each command as the project's launcher starts it (after a
stop, only a command of the thread whose cleanup or end holds the signals), ends at once a command that a stop reached after its admission, ends within about
a second the wait of an image build and of each command of ``cancellable`` (the launcher then finds and stops every process of each), runs the cleanups
that a run registered before it made what they remove (``cleanup``, ``scratch_folder``), also one whose scope a stop skipped, and ends each run once
(``controlled_run``). The signals are held while a run is saved. One that
arrives makes the record and the label say interrupted, also over another reason for a blocked run, and it is handed on to the handler that was there only after
that. The verdict of a run is printed after stop handling ends: every stop that arrived has made the saved record blocked and run the late cleanups of the
finalizers (``Guard.after``), and then the signals are blocked. In the process of a runner (``final``) the cutoff holds in every thread: from it on the handler,
which Python runs in the main thread whichever thread took the signal, does nothing, and the three signals are then ignored by the whole process to its end. So
the console, the record and the exit code hold one verdict, and a stop that comes after the cutoff is not part of the run. A record with no observation of the
run itself fails (``Record.require_observation``), because the saving adds observations of its own. A runner that plans from the fixed-sample candidate list
reads it once through ``read_candidates_once``: a list that cannot be read is a failing observation, and the run does not start.

What a runner calls, and no more:

- ``sys.exit(sealed_exit(main, final=True))`` as its ``__main__`` guard;
- ``return controlled_run(record, steps, save, preflight=check)`` at the end of ``main``, which makes nothing and runs nothing before it. ``check``, when
  given, is a check that makes nothing: it prints its own refusal and gives the exit code (the run then writes no record), or gives None. A stop or an error
  in it is saved as the run's one record, with no attachment, because the check did not pass;
- in ``steps``: ``not_authorized`` for a case on a deployed service that the command did not name; ``with cleanup(remove):`` around what makes the things
  that ``remove`` removes, ``scratch_folder`` for a temporary folder and ``cancellable`` for waits that a stop ends;
- in ``save``: ``save_run`` (or ``Record.close``), and ``finalization`` around a cleanup that ends with the save.
"""

from __future__ import annotations

import contextlib
import errno
import json
import os
import re
import signal
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from subprocess import Popen
from types import FrameType
from typing import Any

from scripts import cleanup_engine, process
from scripts.sample.candidates import CANDIDATES_FILE, read_candidates
from tests.e2e import run_record
from tests.e2e.run_record import (
    BLOCKED_PREFIX,
    FAILED_END,
    PASSED_END,
    ROOT,
    RUN_PAYLOAD_CLASS,
    Observation,
    Record,
    proven_absent,
    remove_verified,
)
from tests.fast import data_cache, run_data, run_registry
from tests.fast.closed_reply import fits, keys_open, strict_document
from tests.fast.sealed_record import sealed_observed

SET_WORD = re.compile(r"\b(training|validation|test)\b")
LABEL, RECORD = "retention.json", "record.json"
# The name of a folder that a refusal names for the owner: a plain basename.
FOLDER_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
HELD_SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
INTERRUPTED = "interrupted"
WITHHELD = "withheld"
WITHHELD_FEATURE = "a run whose texts are withheld"
WITHHELD_TEXT = "a saved text holds what must not be saved, or the scan cannot run, so the run's texts are withheld"
WITHHELD_CLEANUP = "withheld: check by hand what the run may have left"
CLASS_EXPECTED = "the run puts out only what its output class allows"


@dataclass(frozen=True)
class ScanRule:
    """What a runner's scan checks, in the words of its observations: the case of the scan, what it expects and what the label's check expects."""

    case: str
    expected: str
    label: str


SET_NAME_SCAN = ScanRule(
    "no identifier beside a set name",
    "no text that is saved in the run folder (the log, the record, the attachments and the copy of this script) holds a fixed-sample case or patient "
    "number and a set name",
    "the label is written, read back and holds no fixed-sample number beside a set name, before the record",
)


class ReadBackError(OSError):
    """A saved file that holds another text than the one that was written: it is cut short, or it was never written."""


def write_text(path: Path, text: str) -> None:
    """Make the new file ``path`` and write ``text`` to it: exclusive, never through a link, journaled before any content (``data_cache.write_new``)."""
    data_cache.write_new(path, text)


def put_claimed(put: Callable[[Path, str], None], path: Path, text: str) -> None:
    """``put`` the new file ``path``, and have the journal hold what that write made when it did not journal it itself (a write that a hook made). A name that
    is there before the write is nothing of this call: ``FileExistsError``, and neither the write nor the journal touches it (rule D-N4.6)."""
    data_cache.write_path(path)
    if not data_cache.absent(path):
        raise FileExistsError(errno.EEXIST, "a name of the run folder is there before the write")
    put(path, text)
    with contextlib.suppress(OSError):
        data_cache.claim(path)


def leaks(texts: Iterable[str], numbers: set[str]) -> int:
    """The number of lines that hold both a fixed-sample case or patient number (alone, not inside a longer number or word) and a set name."""
    patterns = [re.compile(rf"(?<![0-9A-Za-z_.]){number}(?![0-9])") for number in sorted(numbers)]
    hits = 0
    for text in texts:
        for line in text.splitlines():
            if SET_WORD.search(line) and any(pattern.search(line) for pattern in patterns):
                hits += 1
    return hits


def read_candidates_once(record: Record, read: Callable[[], Iterable[Any]]) -> list[Any] | None:
    """The fixed-sample candidates, read once for the whole run (``read`` gives them). The runner calls this first, before any step that needs the list, and
    passes the list on. A list that cannot be read (an input or output error, or any ``ValueError`` such as a malformed header) is a failing observation of the
    record, never an error that stops the runner before it saves: the result is then None, and the run is not started, because its saved texts cannot be
    scanned for the numbers of the list. Only the class name of the error is recorded."""
    try:
        return list(read())
    except (RuntimeError, ValueError, OSError) as error:
        record.expect(
            run_data.written("the fixed-sample candidate list is read"),
            run_data.written("setup"),
            run_data.written("the tracked candidate list is read once, before the run, so that the saved texts are scanned for its numbers"),
            sealed_observed(error=error),
            False,
        )
        return None


def numbers_of(candidates: Iterable[Any]) -> set[str]:
    """The case and patient numbers of the candidates, as text."""
    items = list(candidates)
    return {str(item.case) for item in items} | {str(item.patient) for item in items}


def shared_scan(record: Record, own: Callable[[Iterable[str]], int] | None) -> Callable[[Iterable[str]], int] | None:
    """The scan of the final texts of a run: for a run of the table that is scanned (``tests.fast.run_data``), the lines that hold a fixed-sample case or
    patient number beside a set name, and the lines that hold a number that the run holds out; together with ``own``, the scan that the caller gives. The
    candidate list is read when the scan runs: a list that cannot be read withholds the run (``must_withhold``)."""
    if not run_data.scanned(record):
        return own

    def scan(texts: Iterable[str]) -> int:
        lines = list(texts)
        held = run_data.held_out(record)
        found = leaks(lines, numbers_of(read_candidates(CANDIDATES_FILE)))
        if held:
            pattern = re.compile("|".join(rf"(?<![0-9A-Za-z_.]){re.escape(number)}(?![0-9])" for number in sorted(held)))
            found += sum(1 for text in lines for line in text.splitlines() if pattern.search(line))
        return found + (own(lines) if own is not None else 0)

    return scan


def read_back(path: Path, text: str) -> str:
    """The text that ``path`` holds, which must be the text that was written."""
    found = path.read_text()
    if found != text:
        raise ReadBackError("a saved file differs from the text that was written")
    return found


def label_text(record: Record, outcome: str) -> str:
    label = {
        "class": RUN_PAYLOAD_CLASS,
        "purpose": record.feature,
        "created": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "end_condition": PASSED_END if outcome == "pass" else FAILED_END,
    }
    return json.dumps(label, indent=2) + "\n"


def stage(path: Path, text: str, put: Callable[[Path, str], None]) -> None:
    """Write ``text`` to a part file beside ``path`` and give ``path`` the whole file by one exclusive link (``data_cache.publish``), which refuses a name
    that is there. A failed or interrupted write removes the part file and raises. The part file is the new name that this call made (it was absent before
    the write), so a ``put`` that wrote it without the journal has it claimed (``data_cache.claim``); a part file that was there before is refused untouched."""
    staged = path.with_name(f"{path.name}.part")
    # A part file that is there before the write is not this call's: ``FileExistsError``, and it is never claimed or removed (rule D-N4.6).
    data_cache.write_path(staged)
    if not data_cache.absent(staged):
        raise FileExistsError(errno.EEXIST, "a part file is there before the write")
    try:
        put(staged, text)
        data_cache.claim(staged)
        data_cache.publish(staged, path)
    except BaseException:
        # The name was absent before the write, so what is there now is this call's own.
        with contextlib.suppress(OSError, data_cache.DataCacheError):
            data_cache.claim(staged)
            data_cache.remove_created(staged)
        raise


class Refused(Exception):
    """The scan, or with ``reason`` the output class of the run, refuses a text that was about to be written or printed: the run is withheld."""

    def __init__(self, reason: str = "") -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class SameText:
    """An evidence file of a run that holds exactly the text that the run wrote. A sealed run cannot declare one: it proves nothing of the text."""

    text: str

    def accepts(self, found: str, sealed: bool) -> bool:
        return not sealed and found == self.text


@dataclass(frozen=True)
class ClosedForm:
    """An evidence file of a run that is one JSON document of the closed form ``form`` (``tests.fast.closed_reply.fits``)."""

    form: object

    def accepts(self, found: str, sealed: bool) -> bool:
        document = strict_document(found)
        return document is not None and fits(self.form, document)


Declaration = SameText | ClosedForm


def same_text(text: str) -> SameText:
    return SameText(text)


def closed(form: object) -> ClosedForm:
    """The declaration of an evidence file of the closed form ``form``. A form that leaves keys open (``keys_open``) is a ``ValueError``."""
    if keys_open(form):
        raise ValueError("a form of a declared evidence file leaves its keys open")
    return ClosedForm(form)


def declared_evidence(folder: Path, written: set[str], declared: Mapping[str, Declaration], sealed: bool) -> dict[str, str] | None:
    """The text of each evidence file of ``folder``, by name, or None when the folder holds anything else than the files that the save writes (``written``) and
    the declared files, each a plain file that is as its declaration says. A folder or a link, or a file that cannot be listed or read, is not."""
    found: dict[str, str] = {}
    try:
        for entry in sorted(folder.iterdir()):
            if entry.name in written:
                continue
            declaration = declared.get(entry.name)
            if declaration is None or entry.is_symlink() or not entry.is_file():
                return None
            text = entry.read_text()
            if not declaration.accepts(text, sealed):
                return None
            found[entry.name] = text
    except OSError, UnicodeError:
        return None
    return found


def commit(
    record: Record,
    folder: Path,
    put: Callable[[Path, str], None],
    *,
    label_file: bool = True,
    record_file: bool = True,
    allowed: Callable[[str], bool] | None = None,
) -> None:
    """The one path that writes the final files: the retention label of the record's outcome, then ``record.json``, each unless its flag is false. The reporter
    calls it with both when a print fails, so the label and the record say fail together. ``allowed`` reads each text exactly as it will be written, before
    anything changes, and ``Refused`` is raised when it says no. The earlier file is removed and checked first, so that a stop in the middle leaves no earlier
    pass. It raises ``OSError`` at the first file that cannot be written."""
    texts: dict[str, str] = {}
    if label_file:
        texts[LABEL] = label_text(record, record.outcome)
    if record_file:
        texts[RECORD] = json.dumps(asdict(record), indent=2) + "\n"
    if allowed is not None and not all(allowed(text) for text in texts.values()):
        raise Refused
    names = tuple(name for wanted in texts for name in (wanted, f"{wanted}.part"))
    if any(data_cache.foreign(folder / name) for name in names):
        raise data_cache.DataCacheError(data_cache.PRESENT)
    left = remove_verified(folder, names)
    if left:
        raise OSError(f"cannot remove {', '.join(left)}")
    for name, text in texts.items():
        stage(folder / name, text, put)


def verdict_word(record: Record) -> str:
    """``pass``, ``fail``, ``blocked`` or ``pending``, without the reason of a blocked run."""
    return record.outcome.split(":", 1)[0]


def remove_run(folder: Path, record: Record, reason: str, *, keep_folder: bool = False) -> int:
    """Remove the run folder, check that it is proven gone (``proven_absent``) and say what is true: that there is no record, or that the folder cannot be
    removed or checked and may still say pass. With ``keep_folder`` (a folder that holds a run's evidence) only the record and its label are removed."""
    if keep_folder:
        left = remove_verified(folder)
        said = "the files " + ", ".join(left) + " cannot be removed or checked and may still say pass" if left else "there is no record"
        sys.stderr.write(f"{record.slug}: {reason}; the folder and its evidence are kept, and {said}; outcome would be {verdict_word(record)}\n")
        return 1
    if data_cache.remove_created(folder) or not proven_absent(folder):
        sys.stderr.write(
            f"{record.slug}: {reason}, and the run folder cannot be removed or checked: its files may still say pass; outcome would be {verdict_word(record)}\n"
        )
    else:
        sys.stderr.write(f"{record.slug}: {reason}, so there is no record; outcome would be {verdict_word(record)}\n")
    return 1


def save_placement(runs: Path | None) -> data_cache.Placement:
    """The placement of a save: that of the run under way when no ``runs`` folder is given, else the one of that ``runs`` folder (the project's when none is
    given), checked once here (``data_cache.reused``) when no run under way has it."""
    active = data_cache.ACTIVE[-1] if data_cache.ACTIVE else None
    if runs is None and active is not None and active.runs is not None:
        return active
    return data_cache.reused(active, runs if runs is not None else ROOT / "runs")


def new_folder(record: Record, runs: Path | None = None, *, placement: data_cache.Placement | None = None) -> Path:
    """A new run folder of ``record`` under ``runs`` (the project's ``runs`` folder when not given), made only in the resolved ``runs`` folder of the run's
    placement: ``placement``, else the placement of the run under way for that ``runs`` folder (never checked again), else a check made here
    (``data_cache.reused``). The folder is admitted for the run's writes. Raise ``data_cache.DataCacheError`` when the check refuses, before any write, and
    ``OSError`` when the folder cannot be made."""
    stamp = record.started_utc.replace(":", "").replace("-", "")
    mode = re.sub(r"[^a-z0-9]+", "_", record.mode.lower()).strip("_")
    if placement is None:
        placement = save_placement(runs)
    if placement.runs is None:
        raise data_cache.DataCacheError(data_cache.OVERLAP)
    placement.write_path(placement.runs).mkdir(exist_ok=True)
    folder = Path(tempfile.mkdtemp(prefix=f"{stamp}_{record.slug}_{mode}_", dir=placement.write_path(placement.runs)))
    data_cache.journal_folder(folder, placement)
    data_cache.admit(folder, placement)
    return folder


def own_texts(value: object) -> Iterator[str]:
    """Each text of a saved document as it is, its keys too."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            yield str(key)
            yield from own_texts(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from own_texts(item)
    else:
        yield str(value)


def payload_of(record: Record, files: Mapping[str, str]) -> list[str]:
    """Every text that a save of ``record`` would write or print: the record as it is serialized, each of its own texts as it is (the serialized form hides a
    line break behind the letter of its escape, which a pattern reads as part of a word), the report's lines as they are printed (each joins several fields),
    and the name and the text of each file."""
    document = asdict(record)
    return [json.dumps(document, indent=2), *own_texts(document), "".join(record.report_lines()), *files.keys(), *files.values()]


def must_withhold(scan: Callable[[Iterable[str]], int], texts: list[str]) -> bool:
    """Whether the scan finds what must not be saved in ``texts``. A scan that cannot run proves nothing, so it withholds too."""
    try:
        return scan(texts) != 0
    except OSError, UnicodeError, ValueError, RuntimeError, KeyError, TypeError:
        return True


class Stopped(KeyboardInterrupt):
    """A stop signal reached the run (``stop_rule``). It is raised once, in the steps of the run or when the command that is running has ended."""


LAUNCHES = (process.run_command.__code__, process.run_discarding_output.__code__)
CANCELLING = threading.local()
# A command that a stop may end is waited for in slices of this length: a signal that arrives just before a blocking wait does not interrupt it, and Python runs
# its handler only when the wait returns.
CANCEL_SLICE_SECONDS = 1.0


def launching(frame: FrameType | None) -> bool:
    """Whether the code at ``frame`` runs inside a command of the project's launcher."""
    while frame is not None:
        if frame.f_code in LAUNCHES:
            return True
        frame = frame.f_back
    return False


def image_build(command: object) -> bool:
    """Whether ``command`` builds an image: a build can run for as long as its deadline, so a stop ends its wait."""
    if not isinstance(command, (list, tuple)) or len(command) < 2 or os.path.basename(str(command[0])) != "docker":
        return False
    words = [str(word) for word in command[1:3]]
    return words[0] == "build" or words in (["buildx", "build"], ["compose", "build"])


@contextlib.contextmanager
def cancellable() -> Iterator[None]:
    """A stop ends the wait for each command that this thread starts in the block: the stop is raised from the wait, within ``CANCEL_SLICE_SECONDS``, and
    the launcher's cleanup then kills the command's own program by its process ID and checks that none of its run is left (``process.stop_group``) before
    it goes on. Without it, a command that runs when the stop comes ends by itself or at its own deadline, save an image build (``image_build``)."""
    before = getattr(CANCELLING, "depth", 0)
    CANCELLING.depth = before + 1
    try:
        yield
    finally:
        CANCELLING.depth = before


@dataclass(eq=False)
class StopController:
    """The one controller of the runs of this process while the stop rule holds: which command may start, which waits a stop ends, the cleanups that are
    still to run and the one end of each run."""

    arrived: list[int] = field(default_factory=list)
    raised: bool = False
    saved: list[Saving] = field(default_factory=list)
    cleanups: list[Cleanup] = field(default_factory=list)
    ended: dict[int, int] = field(default_factory=dict)
    # The late cleanups of the finalizers, which the last stop check runs again, and the saves whose verdicts it then prints.
    after: list[Callable[[], None]] = field(default_factory=list)
    reports: list[Saving] = field(default_factory=list)
    printing: bool = False
    # The final cutoff of a runner's process: from it on no stop is part of the run, in whichever thread it is taken.
    cut: bool = False
    print_failed: bool = False
    # Whether this is the rule of a runner's own process, which exits next, and whether the finalization of a minimal run (``tests.fast.run_minimal``) runs,
    # with the stop signals blocked: its commands are admitted and no stop is raised in it.
    final: bool = False
    finalizing: bool = False

    def stopped(self) -> bool:
        """Whether a stop signal arrived, also one that a cleanup holds now or that the cleanup engine's hold noted while a program was being created
        (``cleanup_engine.pending_signals``)."""
        return bool(self.arrived or (ACTIVE and ACTIVE[0].arrived) or cleanup_engine.pending_signals())

    def cleaning(self) -> bool:
        """Whether this thread is the one whose cleanup or end holds the signals, or runs a cleanup of the cleanup engine (``cleanup_engine.in_cleanup``):
        only its commands start after a stop."""
        return ((bool(ACTIVE) or self.finalizing) and threading.current_thread() is threading.main_thread()) or cleanup_engine.in_cleanup()

    def signals(self) -> int:
        """The count of the stop signals that arrived, those that a cleanup holds now too."""
        return len(self.arrived) + (len(ACTIVE[0].arrived) if ACTIVE and ACTIVE[0].arrived is not self.arrived else 0)

    def admit(self) -> int:
        """Refuse a command that is about to start after a stop signal, save one of the cleanup that holds the signals. Give back the count of the signals that
        the admission saw, taken before it was decided: one step, so that a signal that comes after the admission is always counted as new."""
        seen = self.signals()
        if self.stopped() and not self.cleaning():
            if threading.current_thread() is threading.main_thread():
                self.raised = True
            raise Stopped
        return seen

    def deliver(self) -> None:
        """Raise the stop, once, where the run stands. A cleanup that holds the signals, or one of the launcher, is not stopped, and no other thread is."""
        if (
            self.arrived
            and not self.raised
            and not ACTIVE
            and not self.finalizing
            and not cleanup_engine.in_cleanup()
            and threading.current_thread() is threading.main_thread()
        ):
            self.raised = True
            raise Stopped

    def arrive(self, number: int) -> None:
        """Note a stop signal. A command that a stop ends sees it in its wait (``AdmittedPopen.stop_if_arrived``): nothing is killed before the launcher's
        stop has read the program's start time."""
        self.arrived.append(number)

    def finish(self, record: Record, save: Callable[[], int]) -> None:
        """The one end of the run of ``record``: with the stop signals held, each cleanup that did not run runs, the last registered first, and then ``save``
        saves the run, once. A cleanup that raises fails the record, and the others still run. A second call does nothing."""
        if id(record) in self.ended:
            return
        self.ended[id(record)] = 1
        with finalization():
            while self.cleanups:
                try:
                    self.cleanups[-1].run()
                except BaseException as error:
                    case, step, expected = run_data.written(["cleanup of the run", "stop", "every cleanup of the run completes"])
                    record.expect(case, step, expected, sealed_observed(error=error), False)
            self.ended[id(record)] = save()


class AdmittedPopen(Popen):  # type: ignore[type-arg]
    """``subprocess.Popen`` while the stop rule holds. The project's one launcher (``scripts.process``) starts every command with it, so a command starts only
    when the controller admits it, whatever the launcher did before. It starts no program outside the launcher."""

    controller: StopController | None = None
    cancelled = False
    over = False

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        controller = STOPS[0] if STOPS else None
        if controller is None:
            super().__init__(*args, **kwargs)
            return
        before = controller.admit()
        super().__init__(*args, **kwargs)
        try:
            cancelled = not controller.cleaning() and (getattr(CANCELLING, "depth", 0) > 0 or image_build(self.args))
            self.controller, self.cancelled = controller, cancelled
        except BaseException:
            # The parent failed while it recorded the started child (an allocation failure, an interrupt): the child is stopped and reaped before the error
            # leaves, and the mark that its start made stays (``admitted_launch``).
            self.end_at_once()
            raise
        if (controller.signals() != before or cleanup_engine.pending_signals()) and not controller.cleaning():
            # The stop came after the command was admitted: it is ended at once, so that no command runs that did not run when the stop came.
            self.over = True
            failure: Exception | None = None
            try:
                self.end_at_once()
            except Exception as error:
                failure = error
            controller.raised = True
            raise Stopped from failure

    def end_at_once(self) -> None:
        """Stop this started command through the one cleanup engine (``process.stop_group``): it is killed by its own process ID and reaped, no process of its
        session may be left, and no process group is signalled."""
        process.stop_group(self)

    def communicate(self, input: Any = None, timeout: float | None = None) -> Any:
        try:
            return self.sliced_communicate(input, timeout) if self.cancelled else super().communicate(input, timeout)
        finally:
            self.command_ended()

    def sliced_communicate(self, input: Any, timeout: float | None) -> Any:
        """``communicate`` in slices of ``CANCEL_SLICE_SECONDS``, within the same deadline. A retry loses no output, and the input is given only once."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            left = CANCEL_SLICE_SECONDS if deadline is None else max(0.0, min(CANCEL_SLICE_SECONDS, deadline - time.monotonic()))
            try:
                return super().communicate(input, left)
            except process.TimeoutExpired as error:
                if deadline is not None and time.monotonic() >= deadline:
                    error.timeout = timeout if timeout is not None else error.timeout
                    raise
                input = None
                self.stop_if_arrived()

    def sliced_wait(self, timeout: float | None) -> int:
        """``wait`` in slices of ``CANCEL_SLICE_SECONDS``, within the same deadline, for a command whose streams are all discarded."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            left = CANCEL_SLICE_SECONDS if deadline is None else max(0.0, min(CANCEL_SLICE_SECONDS, deadline - time.monotonic()))
            try:
                return super().wait(left)
            except process.TimeoutExpired as error:
                if deadline is not None and time.monotonic() >= deadline:
                    error.timeout = timeout if timeout is not None else error.timeout
                    raise
                self.stop_if_arrived()

    def stop_if_arrived(self) -> None:
        """Raise the stop from the wait of a command that a stop ends, once one arrived. The launcher's cleanup (``process.stop_group``) then kills the
        command's own program and checks that no process of its run is left. A wait of a cleanup (the reap of the stop itself) is never cut short."""
        controller = self.controller
        if controller is not None and controller.arrived and not cleanup_engine.in_cleanup():
            if threading.current_thread() is threading.main_thread():
                controller.raised = True
            raise Stopped

    def wait(self, timeout: float | None = None) -> int:
        # A command whose streams are all discarded is waited for with ``wait``; one with a pipe is waited for with ``communicate``, which calls ``wait``.
        try:
            return self.sliced_wait(timeout) if self.cancelled and not self.over else super().wait(timeout)
        finally:
            if self.stdin is None and self.stdout is None and self.stderr is None:
                self.command_ended()

    def command_ended(self) -> None:
        """The launcher's wait for the command ended, in any way: a stop that came meanwhile is raised now, and the launcher then stops the
        command's program."""
        controller = self.controller
        if controller is None or self.over:
            return
        self.over = True
        controller.deliver()


@contextlib.contextmanager
def admitted_programs() -> Iterator[None]:
    """Put ``AdmittedPopen`` in the place of ``subprocess.Popen`` for the block, and put the earlier one back. The launcher's module is not changed, because the
    images hold it."""
    module: Any = vars(process)["subprocess"]
    earlier = module.Popen
    module.Popen = AdmittedPopen
    try:
        yield
    finally:
        module.Popen = earlier


STOPS: list[StopController] = []


def stop_arrived() -> bool:
    return bool(STOPS and STOPS[0].arrived)


class Cleanup:
    """One cleanup of a run, registered before the first command that makes what it removes (``cleanup``). It runs once, with the stop signals held: when its
    block ends, or in the end of the run when a stop kept the block from ending it."""

    def __init__(self, action: Callable[[], object]) -> None:
        self.action, self.done = action, False

    def run(self) -> None:
        with finalization():
            if self.done:
                return
            self.done = True
            try:
                self.action()
            finally:
                if STOPS and self in STOPS[0].cleanups:
                    STOPS[0].cleanups.remove(self)

    def __enter__(self) -> Cleanup:
        if STOPS:
            STOPS[0].cleanups.append(self)
        return self

    def __exit__(self, kind: object, error: object, trace: object) -> None:
        self.run()
        if kind is None and STOPS:
            STOPS[0].deliver()


def cleanup(action: Callable[[], object]) -> Cleanup:
    """``with cleanup(remove):`` around the steps that make what ``remove`` removes. ``remove`` is registered before the block runs."""
    return Cleanup(action)


def scratch_folder(prefix: str) -> Path:
    """A new folder of the run in the temporary root of its placement, made and registered in one step that no stop cuts short: the end of the run removes it
    when no cleanup of the runner did, only with the identity that it was journaled with (``data_cache.remove_created``)."""
    placement = data_cache.current()
    folder = Path(tempfile.mkdtemp(prefix=prefix, dir=placement.write_path(placement.temporary)))
    data_cache.journal_folder(folder, placement)
    data_cache.admit(folder, placement)
    if STOPS:
        STOPS[0].cleanups.append(Cleanup(lambda: data_cache.remove_created(folder)))
    return folder


@dataclass
class Guard:
    """The signals that arrived while a run was finalized, the saves that were made meanwhile and what follows when they are made blocked."""

    arrived: list[int] = field(default_factory=list)
    saved: list[Saving] = field(default_factory=list)
    after: list[Callable[[], None]] = field(default_factory=list)

    def settle(self) -> None:
        try:
            for saving in self.saved:
                saving.settle_interrupted()
        finally:
            for action in self.after:
                action()


ACTIVE: list[Guard] = []


def take_pending(arrived: list[int]) -> None:
    """Take each held signal that is blocked and waiting, so that it is not delivered, and note it."""
    while pending := signal.sigpending() & set(HELD_SIGNALS):
        arrived.append(signal.sigwait(pending))


def after_the_save(guard: Guard, number: int) -> Callable[[int, FrameType | None], None]:
    """The handler put in the place of the default one after a save: a signal that would end the process makes the saves blocked first."""

    def handle(_number: int, _frame: FrameType | None) -> None:
        guard.arrived.append(number)
        guard.settle()
        signal.signal(number, signal.SIG_DFL)
        signal.raise_signal(number)

    return handle


def end_guard(guard: Guard, handlers: Mapping[int, Any]) -> None:
    """Put the handlers back with the signals blocked, so that one that comes meanwhile waits and is taken. When any arrived, every save of the guard is made
    blocked before the signals are unblocked. A signal that comes after the last look is delivered at the unblock, to the handler that was put back: when that
    handler raises, the saves are made blocked before the exception goes on."""
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, HELD_SIGNALS)
    try:
        take_pending(guard.arrived)
        for number, handler in handlers.items():
            restored = signal.SIG_DFL if handler is None else handler
            signal.signal(number, after_the_save(guard, number) if restored == signal.SIG_DFL and guard.saved else restored)
        take_pending(guard.arrived)
        if guard.arrived:
            if STOPS:
                STOPS[0].arrived.extend(guard.arrived)
            guard.settle()
            take_pending(guard.arrived)
    finally:
        try:
            signal.pthread_sigmask(signal.SIG_SETMASK, mask)
        except BaseException:
            guard.settle()
            raise


@contextlib.contextmanager
def finalization(*, propagate: Callable[[list[int]], object] | None = None, restore: Mapping[int, Any] | None = None) -> Iterator[Guard]:
    """One guard for SIGINT, SIGTERM and SIGHUP, from the start of a run's cleanup or finalization through its last verdict check. A cleanup that runs inside it
    is not cut short: the commands of its thread are admitted after a stop (``StopController.admit``).

    A signal that arrives is noted (``Guard.arrived``) and raises nothing. A guard inside another joins it, so that no signal meets a verdict that is already
    final while an outer guard still runs. When the outer guard ends, the handlers are put back (``restore`` names another handler for a signal), every save
    that was made inside it is made blocked when a signal arrived, and only then are the signals handed on: by ``propagate`` when it is given, else raised
    again to the handlers. Outside the main thread no handler can be set, and no signal is delivered there.
    """
    if ACTIVE:
        yield ACTIVE[0]
        return
    guard = Guard()
    if threading.current_thread() is not threading.main_thread():
        yield guard
        return

    def note(number: int, _frame: FrameType | None) -> None:
        guard.arrived.append(number)

    previous: dict[int, Any] = {number: signal.signal(number, note) for number in HELD_SIGNALS}
    ACTIVE.append(guard)
    try:
        yield guard
    finally:
        try:
            end_guard(guard, {**previous, **(restore or {})})
        finally:
            ACTIVE.clear()
            if STOPS:
                STOPS[0].after.extend(action for action in guard.after if action not in STOPS[0].after)
        if guard.arrived:
            if propagate is not None:
                propagate(guard.arrived)
            else:
                for number in dict.fromkeys(guard.arrived):
                    signal.raise_signal(number)


@dataclass
class Saving:
    """One call of ``save_run``: what it was given, and the folder once there is one."""

    record: Record
    scan: Callable[[Iterable[str]], int] | None
    scan_rule: ScanRule
    reason: Callable[[], str]
    put: Callable[[Path, str], None]
    runs: Path | None
    given: Path | None
    echo: bool
    declared: Mapping[str, Declaration] = field(default_factory=dict)
    folder: Path | None = None
    # The placement that admitted ``folder``: the save's later work (its print, a late stop) admits the folder by it again (``data_cache.readmitted``).
    placement: data_cache.Placement | None = None
    withheld: bool = False
    log: list[str] = field(default_factory=list)
    attached: dict[str, str] = field(default_factory=dict)
    evidence: dict[str, str] = field(default_factory=dict)

    def kept(self, folder: Path) -> set[Path]:
        """What a withheld save keeps of what the run made in ``folder``: the folder itself, and the run's registry and teardown journal, which hold the names
        that the run composed from its token and fixed lines (the record of what it made), never a payload."""
        return {folder, folder / run_registry.REGISTRY_FILE, folder / run_registry.JOURNAL_FILE}

    def folder_name(self, folder: Path) -> str:
        """The basename of ``folder`` when it is of the form of a run folder and passes the scan, else the empty text: the one way a refusal names a folder."""
        scanned = self.scan is not None and must_withhold(self.scan, [folder.name])
        return folder.name if FOLDER_NAME.fullmatch(folder.name) is not None and not scanned else ""

    def left_behind(self, folder: Path | None) -> int:
        """Say the fixed reason ``data_cache.LEFT_BEHIND`` (with the folder's basename, when it passes ``folder_name``) on the error output and give exit 1:
        files that the run wrote could not be removed, so no record is written (rule D-N4.8)."""
        name = "" if folder is None else self.folder_name(folder)
        sys.stderr.write(f"{self.record.slug}: {data_cache.LEFT_BEHIND}{f' (the folder is {name})' if name else ''}\n")
        return 1

    def refuse(self, refused: data_cache.DataCacheError, folder: Path | None) -> int:
        """Say the fixed reason of a refusal on the error output (``PRESENT`` adds the folder's name, when it passes the scan) and give exit 1. A run that has
        made files of its own in ``folder`` removes those (``data_cache.remove_created``), and nothing else; when one cannot be removed the reason is
        ``data_cache.LEFT_BEHIND`` too."""
        if refused.reason == data_cache.PRESENT and folder is not None:
            left = data_cache.remove_created(folder, keep=self.kept(folder))
            name = self.folder_name(folder)
            sys.stderr.write(f"{self.record.slug}: {refused.reason}{f' (the folder is {name})' if name else ''}\n")
            if left:
                self.left_behind(folder)
        else:
            sys.stderr.write(f"{self.record.slug}: {refused.reason}\n")
        return 1

    def placed(self) -> data_cache.Placement:
        """The one placement of this save, checked once (``save_placement``) and used by every later step of it."""
        if self.placement is None:
            self.placement = save_placement(self.runs)
        return self.placement

    def allowed(self, text: str) -> bool:
        """Whether the scan lets ``text`` be written or printed as it is. A withheld run holds fixed texts only."""
        return self.withheld or self.scan is None or not must_withhold(self.scan, [text])

    def guarded(self, action: Callable[[], int]) -> int:
        """``action``, or the withheld run when the scan refuses a text that it was about to write or print. The folder of the save is admitted by the save's
        own placement meanwhile, also after the run's start ended."""
        with data_cache.readmitted(self.folder, self.placement):
            return self.withheld_on_refusal(action)

    def withheld_on_refusal(self, action: Callable[[], int]) -> int:
        """``action``, or the withheld run when the scan refuses a text, or the refusal of a name that the run did not make (``PRESENT``). It runs inside the
        block that admits the save's folder (``data_cache.readmitted``), so that the removal of what the save made still sees its journal entries."""
        try:
            return action()
        except Refused as refused:
            return self.withhold(refused.reason)
        except data_cache.DataCacheError as refused:
            if refused.reason != data_cache.PRESENT:
                raise
            return self.refuse(refused, self.folder if self.folder is not None else self.given)

    def settle_blocked(self, reason: str) -> bool:
        """Make the record and its label say blocked and write both again; when they cannot be written, remove them, so that no earlier pass stays. Give back
        whether they were written."""
        if self.folder is None:
            return False
        self.record.settle(reason)
        if not self.withheld and self.refused({}, self.record.outcome):
            raise Refused
        try:
            self.rewrite(self.folder, reason)
        except OSError:
            self.record.discard(self.folder, "pass")
            return False
        return True

    def rewrite(self, folder: Path, reason: str, *, label_file: bool = True, record_file: bool = True) -> None:
        """The one rewrite of this save's label and record: the output class is checked on the record as it is now, with ``reason``, the reason of a blocked run
        or an empty text, and the scan reads each text as it will be written (``commit``). A withheld run holds fixed texts only and is not checked again.
        Raises ``Refused``, or ``OSError`` at the first file that cannot be written."""
        refusal = "" if self.withheld else self.class_problem(reason)
        if refusal:
            raise Refused(refusal)
        commit(self.record, folder, self.put, label_file=label_file, record_file=record_file, allowed=self.allowed)

    def settle_interrupted(self) -> None:
        """A saved record that does not say blocked is made blocked, and its verdict printed again, after a signal arrived."""
        if self.folder is None or not (self.folder / RECORD).is_file() or self.record.outcome == f"{BLOCKED_PREFIX}{INTERRUPTED}":
            return

        def settle() -> int:
            if self.settle_blocked(INTERRUPTED):
                self.print_verdict()
            return 1

        self.guarded(settle)

    def verdict(self) -> str:
        found = self.reason()
        if found:
            return f"{BLOCKED_PREFIX}{found}"
        return "pass" if self.record.observations and all(item.passed for item in self.record.observations) else "fail"

    def class_problem(self, reason: str) -> str:
        """The fixed reason why the output class of the run refuses the record as it is now, with the log and the attachments of this save and ``reason``, the
        reason of a blocked run or an empty text; else the empty text."""
        return run_data.output_problem(self.record) or run_data.texts_problem(self.record, self.log, self.attached, reason, tuple(self.declared))

    def refused(self, files: Mapping[str, str], outcome: str) -> bool:
        """Whether the run must be withheld: the scan finds what must not be saved in the record as it is now, in ``files``, in a declared evidence file or in
        the label of ``outcome``."""
        texts = {**self.evidence, **files, LABEL: label_text(self.record, outcome)}
        return self.scan is not None and must_withhold(self.scan, payload_of(self.record, texts))

    def deferred(self) -> bool:
        """Whether a stop rule holds, which prints the verdict after its last stop check (``conclude``): this save is then on its list."""
        if not STOPS or STOPS[0].printing or not self.echo:
            return False
        if self not in STOPS[0].reports:
            STOPS[0].reports.append(self)
        return True

    def report(self) -> None:
        if self.deferred():
            return
        folder = self.folder
        if self.echo and folder is not None and folder.is_relative_to(run_record.ROOT):
            if not self.allowed("".join(self.record.report_lines(folder))):
                raise Refused
            self.record.report(folder, lambda again: self.rewrite(again, self.reason()))

    def withhold(self, refusal: str = "") -> int:
        """Replace everything of the run by one fixed failing observation, in a new folder that holds the record and its label only, and print only that.
        ``refusal`` is the fixed reason of a run that its output class refuses (``tests.fast.run_data``), else the scan found what must not be saved."""
        record, interrupted = self.record, self.reason() == INTERRUPTED
        self.withheld = True
        self.log, self.attached, self.evidence = [], {}, {}
        case, expected = (run_data.CLASS_CASE, CLASS_EXPECTED) if refusal else (self.scan_rule.case, self.scan_rule.expected)
        record.observations[:] = [Observation(case, "control", expected, refusal or WITHHELD_TEXT, False)]
        record.feature, record.rerun, record.revision, record.tree_sha256, record.mode = WITHHELD_FEATURE, WITHHELD, WITHHELD, "", WITHHELD
        record.environment.clear()
        record.commands.clear()
        record.limits.clear()
        record.left_dropped = 0
        record.left_for_owner = ()
        record.cleanup = WITHHELD_CLEANUP
        record.settle(INTERRUPTED if interrupted else "")
        if self.given is not None:
            try:
                self.folder = self.placed().write_path(self.given)
            except data_cache.DataCacheError as refused:
                sys.stderr.write(f"{record.slug}: {refused.reason}\n")
                return 1
            if data_cache.remove_created(self.folder, keep=self.kept(self.folder)):
                return self.left_behind(self.folder)
        else:
            if self.folder is not None:
                if data_cache.remove_created(self.folder) or not proven_absent(self.folder):
                    return remove_run(self.folder, record, "the run is withheld")
                self.folder = None
            try:
                self.folder = new_folder(record, self.runs, placement=self.placed())
            except data_cache.DataCacheError as refused:
                sys.stderr.write(f"{record.slug}: {refused.reason}\n")
                return 1
            except OSError as error:
                sys.stderr.write(f"{record.slug}: the run is withheld and there is no run folder, so no record: {type(error).__name__}\n")
                return 1
        try:
            commit(record, self.folder, self.put)
        except OSError as error:
            return remove_run(self.folder, record, f"the withheld record cannot be written ({type(error).__name__})", keep_folder=self.given is not None)
        self.report()
        return 1

    def run(self, log: list[str], attachments: Mapping[str, Callable[[], str]]) -> int:
        """The save, from its one placement check: the folder that the runner gave is admitted by that placement for the whole save, so that no write or
        removal of it looks the places up again. A save that no started run holds ends what it admitted and journaled when the block ends, after a refusal
        was handled in it."""
        try:
            placement = self.placed()
        except data_cache.DataCacheError as refused:
            sys.stderr.write(f"{self.record.slug}: {refused.reason}\n")
            return 1
        with data_cache.readmitted(self.given, placement):
            return self.withheld_on_refusal(lambda: self.write_all(log, attachments))

    def write_all(self, log: list[str], attachments: Mapping[str, Callable[[], str]]) -> int:
        record, scan, put = self.record, self.scan, self.put
        record.require_observation()
        refusal = run_data.output_problem(record)
        if refusal:
            return self.withhold(refusal)
        failure: BaseException | None = None
        files = {"log.txt": "\n".join(log) + "\n"}
        try:
            for name, text_of in attachments.items():
                files[name] = self.attached[name] = text_of()
        except (OSError, UnicodeError, ValueError) as error:
            failure = error
        self.log = list(log)
        saved_names = {name for wanted in ("log.txt", LABEL, RECORD, *attachments) for name in (wanted, f"{wanted}.part")}
        if self.given is not None:
            found = declared_evidence(self.given, saved_names, self.declared, run_data.class_of(record) == run_data.SEALED)
            if found is None:
                return self.withhold(run_data.EVIDENCE)
            self.evidence = found
        refusal = self.class_problem(self.reason())
        if refusal:
            return self.withhold(refusal)
        if self.refused(files, self.verdict()):
            return self.withhold()
        try:
            if self.given is None:
                folder = new_folder(record, self.runs, placement=self.placed())
            else:
                folder = self.placed().write_path(self.given)
                # A name of this save that holds what the run did not write refuses the save before anything is written or removed. What an earlier save of
                # this run wrote under these names goes first, so that a text left from before is never taken for one of this save.
                if any(data_cache.foreign(folder / name) for name in saved_names):
                    raise data_cache.DataCacheError(data_cache.PRESENT)
                left = remove_verified(folder, tuple(sorted(saved_names)))
                if left:
                    raise OSError(f"cannot remove {', '.join(left)}")
        except data_cache.DataCacheError as refused:
            return self.refuse(refused, self.given)
        except OSError as error:
            sys.stderr.write(f"{record.slug}: no run folder, so no record: {type(error).__name__}\n")
            return 1
        self.folder = folder
        keep = self.given is not None
        try:
            for name, text in files.items():
                put_claimed(put, folder / name, text)
            for name, text in files.items():
                read_back(folder / name, text)
        except (OSError, UnicodeError) as error:
            failure = failure or error
        record.expect(
            run_data.written("the run folder is saved and scanned"),
            run_data.written("control"),
            run_data.written(
                "the log and every attachment (the environment file and the copy of this script) are written into the run folder and read back whole, and "
                "scanned "
                "when the runner has a scan, before the record is written"
            ),
            sealed_observed({"written and read back": failure is None}, error=failure),
            failure is None,
        )
        if failure is None and scan is not None:
            case, expected = run_data.written([self.scan_rule.case, self.scan_rule.expected])
            record.expect(case, run_data.written("control"), expected, sealed_observed({"no line holds one": True}), True)
        try:
            first = self.verdict()
            text = label_text(record, first)
            try:
                put_claimed(put, folder / LABEL, text)
                read = read_back(folder / LABEL, text)
            except (OSError, UnicodeError) as error:
                case, step, expected = run_data.written(["the retention label is written", "control", "the label is written and read back before the record"])
                label_ok = record.expect(case, step, expected, sealed_observed(error=error), False)
            else:
                if scan is not None and must_withhold(scan, [read]):
                    return self.withhold()
                expected, seen = ("the label is written and read back before the record", {"written and read back": True})
                if scan is not None:
                    expected, seen = self.scan_rule.label, {"no line holds one": True}
                case, step, expected = run_data.written(["the retention label is written", "control", expected])
                label_ok = record.expect(case, step, expected, sealed_observed(seen), True)
            record.outcome = self.verdict()
            refusal = self.class_problem(self.reason())
            if refusal:
                return self.withhold(refusal)
            if self.refused(files, record.outcome):
                return self.withhold()
            if not label_ok or record.outcome != first:
                try:
                    self.rewrite(folder, self.reason(), record_file=False)
                except OSError:
                    data_cache.remove_own(folder / LABEL)
                    if not proven_absent(folder / LABEL):
                        return remove_run(folder, record, "the retention label cannot be made to say fail", keep_folder=keep)
            try:
                self.rewrite(folder, self.reason(), label_file=False)
                late = self.reason()
                if late and record.outcome != f"{BLOCKED_PREFIX}{late}":
                    record.settle(late)
                    if self.refused(files, record.outcome):
                        return self.withhold()
                    self.rewrite(folder, late)
            except OSError as error:
                return remove_run(folder, record, f"record.json cannot be written ({type(error).__name__})", keep_folder=keep)
        except KeyboardInterrupt:
            remove_verified(folder, (LABEL, RECORD, f"{LABEL}.part", f"{RECORD}.part"))
            raise
        self.report()
        late = self.reason()
        if late and record.outcome != f"{BLOCKED_PREFIX}{late}" and self.settle_blocked(late):
            self.print_verdict()
        return 0 if record.outcome == "pass" else 1

    def print_verdict(self) -> None:
        if self.deferred():
            return
        if self.echo and self.folder is not None and self.folder.is_relative_to(run_record.ROOT):
            line = self.record.verdict_line(self.folder)
            if not self.allowed(line):
                raise Refused
            with contextlib.suppress(OSError, ValueError, AttributeError):
                sys.stdout.write(line)
                sys.stdout.flush()


def class_only(kind: type[BaseException]) -> None:
    sys.stderr.write(f"the run stopped by {kind.__name__}\n")


def run_steps(steps: Callable[[], object]) -> None:
    """The one frame in which a stop is raised while a run is controlled (``controlled_run``)."""
    steps()


def nothing() -> None:
    """The steps of a run that is refused."""


def deliverable(frame: FrameType | None) -> bool:
    """Whether a stop may be raised where ``frame`` stands: in the steps of a controlled run, or outside any controller. The code of the controller itself
    (the start of a command, the entry and exit of a cleanup, the end of a run) is never cut short."""
    while frame is not None:
        if frame.f_code is run_steps.__code__:
            return True
        if frame.f_code in HELD_CODES:
            return False
        frame = frame.f_back
    return True


@contextlib.contextmanager
def stop_rule(*, final: bool = False) -> Iterator[StopController]:
    """The stop rule of a run, for SIGINT, SIGTERM and SIGHUP, held by one ``StopController``: after the first one no further command starts (a command that
    runs ends by itself or at its deadline, save an image build and a command of ``cancellable``, whose wait the stop ends), the cleanups run once with the
    signals held, each command under its own deadline, and every record that is saved says interrupted, never pass.

    At the end, stop handling ends (``conclude``): any signal that arrived makes every saved record blocked and runs the late cleanups, then the signals are
    blocked and only then are the verdicts printed. With ``final``, for the process of a runner that exits next, the cutoff holds in every thread and the
    signals are ignored to the end of the process, so none can end the process or change the verdict or the exit code after it. Else the earlier handlers are
    put back as a guard puts them back (``end_guard``), and a signal that waited is raised again to them after the records are blocked. A rule inside another
    joins it."""
    if STOPS or threading.current_thread() is not threading.main_thread():
        yield STOPS[0] if STOPS else StopController()
        return
    controller = StopController(final=final)

    def handle(number: int, frame: FrameType | None) -> None:
        if controller.cut:
            return
        controller.arrive(number)
        if not launching(frame) and deliverable(frame):
            controller.deliver()

    previous: dict[int, Any] = {number: signal.signal(number, handle) for number in HELD_SIGNALS}
    STOPS.append(controller)
    with admitted_programs():
        try:
            yield controller
        finally:
            conclude(controller, previous, final)


# A late cleanup can take long enough for another signal to arrive: the end of stop handling looks again this many times with the signals still delivered.
LATE_ROUNDS = 3


def end_stop_handling(controller: StopController, last: Guard, taken: list[int], final: bool) -> set[Any]:
    """Settle every stop that arrived while its signals are still delivered, so that the commands of the late cleanups start with none of them blocked, then
    block the signals and settle what was waiting: each saved record that a stop reached is then blocked. Gives the earlier signal mask; the signals stay
    blocked. ``taken`` gets each signal that was taken while blocked, which reached no handler.

    With ``final`` the cutoff (``StopController.cut``) is set before the last count of the stops is taken. The mask holds in this thread only, so a signal that
    another thread takes still runs the handler here: a handler that ran before the cutoff is in that count, and one that runs after it does nothing."""

    def block() -> set[Any]:
        mask = signal.pthread_sigmask(signal.SIG_BLOCK, HELD_SIGNALS)
        pending: list[int] = []
        take_pending(pending)
        taken.extend(pending)
        controller.arrived.extend(pending)
        return mask

    settled = 0
    for _ in range(LATE_ROUNDS):
        if len(controller.arrived) != settled:
            settled = len(controller.arrived)
            last.settle()
        mask = block()
        controller.cut = final
        if len(controller.arrived) == settled:
            return mask
        controller.cut = False
        signal.pthread_sigmask(signal.SIG_SETMASK, mask)
    mask = block()
    controller.cut = final
    if len(controller.arrived) != settled:
        last.settle()
    return mask


def conclude(controller: StopController, previous: Mapping[int, Any], final: bool) -> None:
    """The end of a rule: stop handling ends first (``end_stop_handling``) and only then does each save of the rule print its verdict, from the record as it
    is, with the signals blocked. With ``final``, the process of a runner, the whole process ignores the signals from the cutoff on: no stop comes between the
    printed verdict and its record, which are final. Without it the caller goes on, so the earlier handlers are put back as a guard puts them back
    (``end_guard``): a stop that waited during the print, or that comes while they are put back, makes each saved record blocked, prints that verdict and is
    then handed on to them."""
    last = Guard(controller.arrived, controller.saved, controller.after)
    ACTIVE.append(last)
    taken: list[int] = []
    mask: set[Any] | None = None
    try:
        mask = end_stop_handling(controller, last, taken, final)
        if final:
            # The ignored disposition is the process's, not a thread's, and the interpreter's own end does not put the default back in its place.
            for held in HELD_SIGNALS:
                signal.signal(held, signal.SIG_IGN)
        controller.printing = True
        for saving in controller.reports:
            print_report(controller, saving)
    finally:
        ACTIVE.clear()
        STOPS.clear()
        if not final:
            try:
                end_guard(Guard(controller.arrived, controller.saved), previous)
            finally:
                if mask is not None:
                    signal.pthread_sigmask(signal.SIG_SETMASK, mask)
            for number in dict.fromkeys(taken):
                signal.raise_signal(number)


def print_report(controller: StopController, saving: Saving) -> None:
    """Print one save's assertions and verdict. A print that fails changes the record (``Record.report``), and the run then exits 1."""
    earlier = saving.record.outcome

    def show() -> int:
        saving.report()
        return 0

    saving.guarded(show)
    if saving.record.outcome != earlier:
        controller.print_failed = True


NOT_AUTHORIZED_STEP = "authorization"


def not_authorized(record: Record, case: str, flag: str) -> None:
    """The one record of a case that would stop, restart or recreate a service that the run did not make, when the command of the run did not name that service
    with ``flag``: the case is not run, and its observation fails, so neither the case nor the run reads as a pass. A runner takes the flag from its own command
    line only, never from a variable of the environment, a default or a pattern. For a run whose class takes plain observations (a development run)."""
    name, step, expected = run_data.written(
        [case, NOT_AUTHORIZED_STEP, "the case runs only when the command of this run names the deployed service that it stops, restarts or recreates"]
    )
    record.expect(name, step, expected, run_data.written(f"not run: the command of this run did not name the service with {flag}"), False)


def controlled_run(record: Record, steps: Callable[[], object], save: Callable[[], int], *, preflight: Callable[[], int | None] | None = None) -> int:
    """The one way a runner runs and ends its run, under the stop rule. ``steps`` does the run and is, with ``preflight``, the only code that a stop cuts
    short. Then the run ends once (``StopController.finish``): the cleanups that did not run, then ``save``, whose exit code is returned. Steps that raise are a
    failing observation that names the class of the error only. A second call for the same record gives the same code and does nothing.

    ``preflight`` is a check that runs before the steps and makes nothing. It gives None to go on, or the exit code of its refusal after it printed its own
    message: that code is returned and the run writes no record. When a stop or an error cuts it short, the run ends with one record of the observations so far,
    saved with no attachment and not by ``save``, because the check that the runner's own save relies on did not pass."""
    if run_data.class_of(record) is None:
        run_data.refuse(record, run_data.NO_CLASS)
        steps, preflight = nothing, None
    passed = preflight is None
    refusal: int | None = None

    def run() -> None:
        nonlocal passed, refusal
        if preflight is not None:
            refusal = preflight()
            if refusal is not None:
                return
            passed = True
        steps()

    with stop_rule() as controller:
        ending = True
        try:
            if id(record) not in controller.ended and not controller.stopped():
                try:
                    run_steps(run)
                except Stopped:
                    pass
                except KeyboardInterrupt:
                    controller.arrived.append(signal.SIGINT)
                except BaseException as error:
                    case, step, expected = run_data.written(["run", "setup", "every step completes"])
                    record.expect(case, step, expected, sealed_observed(error=error), False)
                    if isinstance(error, SystemExit):
                        # The run ends as any other, and then the exit goes on with its own code.
                        raise
                if refusal is not None and not controller.stopped():
                    controller.ended[id(record)], ending = refusal, False
        finally:
            if ending:
                controller.finish(record, save if passed else lambda: record.close([]))
        code = controller.ended[id(record)]
    # A rule of its own has printed and settled by now: a stop that came meanwhile, or a print that failed, is not a pass.
    return code or 1 if controller.arrived or controller.print_failed else code


# The code that a stop never cuts short; ``tests.fast.run_minimal`` adds its finalization.
HELD_CODES = {
    function.__code__
    for function in (controlled_run, StopController.finish, Cleanup.__enter__, Cleanup.__exit__, Cleanup.run, scratch_folder, AdmittedPopen.__init__)
}


def sealed_exit(main: Callable[[], int], *, final: bool = False) -> int:
    """The exit of a sealed runner: ``main`` under the stop rule (``stop_rule``), with no way for the message of an exception to be printed. An exception that
    nothing took, in ``main`` or in one of its threads, is printed as its class name only. An interrupt passes on without the exceptions behind it, and an
    exit with a text keeps no text. A run that a stop signal reached exits 1."""
    sys.excepthook = lambda kind, _error, _trace: class_only(kind)
    threading.excepthook = lambda found: class_only(found.exc_type)
    with stop_rule(final=final) as controller:
        try:
            code = main()
        except Stopped:
            code = 1
        except KeyboardInterrupt:
            raise KeyboardInterrupt from None
        except SystemExit as error:
            code = error.code if isinstance(error.code, int) else 1
        except BaseException as error:
            class_only(type(error))
            code = 1
    if controller.arrived:
        sys.stderr.write("the run was stopped by a signal and is not a pass\n")
        return 1
    return code or 1 if controller.print_failed else code


def save_run(
    record: Record,
    log: list[str],
    attachments: Mapping[str, Callable[[], str]],
    *,
    scan: Callable[[Iterable[str]], int] | None = None,
    scan_rule: ScanRule = SET_NAME_SCAN,
    blocked: Callable[[], str] | None = None,
    folder: Path | None = None,
    evidence: Mapping[str, Declaration] | None = None,
    runs: Path | None = None,
    write: Callable[[Path, str], None] | None = None,
    echo: bool = True,
) -> int:
    """Save the run in a new folder under ``runs`` (the project's ``runs`` folder when not given), or in ``folder``, which holds the run's evidence already,
            and return 0 only when the record passes and is saved. A record with no observation of the run itself fails.

    ``attachments`` maps a file name to a function that gives its text, called inside the save so that a text that cannot be read fails the record too. Every
    file (the log and each attachment) is read back and must hold the text that was written. ``scan`` counts the lines of the texts that hold what must not be
    saved (``scan_rule`` names it: by default a fixed-sample number beside a set name); a runner without such a scan gives none. With ``folder``, ``evidence``
    declares each other file that the folder holds, by name (``same_text`` or ``closed``): the scan reads them too, a file that is not declared or not as
    declared withholds the run, and a withheld run removes from the folder only what the run made (its creation journal, ``data_cache.remove_created``: each
    file that it wrote and each folder that it made, whole) and keeps the folder, its registry and its teardown journal (``Saving.kept``); what the run did not
    make stays. ``blocked`` gives the reason for a blocked run, or an empty text. ``write`` writes one file (a test breaks it); it is read when the function
    runs, so that a test can replace ``write_text``. A save that no started run holds ends its admissions and its journal entries when it returns
    (``data_cache.readmitted``)."""
    put = write or write_text
    first_reason: list[str] = []
    with finalization() as guard:

        def reason() -> str:
            """The reason for a blocked run: an interruption before any other, which it never hides; else the first reason that the runner gave."""
            if guard.arrived or stop_arrived():
                return INTERRUPTED
            if not first_reason:
                found = blocked() if blocked is not None else ""
                if found:
                    first_reason.append(found)
            return first_reason[0] if first_reason else ""

        saving = Saving(record, shared_scan(record, scan), scan_rule, reason, put, runs, folder, echo, dict(evidence or {}))
        guard.saved.append(saving)
        if STOPS:
            STOPS[0].saved.append(saving)
        code = saving.guarded(lambda: saving.run(log, attachments))
    return 0 if code == 0 and record.outcome == "pass" else 1

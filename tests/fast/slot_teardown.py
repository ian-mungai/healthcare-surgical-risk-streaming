"""The Spark one-offs of a runner in the one Spark slot: each one pending in the teardown journal from before it is sent until its outcome is proved, and the
declared teardown step that settles what is pending and removes the run's own container from the slot.

Failure modes (written before the code), each with the rule that closes it.

1. A stop signal arrives after a Spark one-off started. The slot's own cleanup (``spark_slot.run_owned``) then runs outside a cleanup that holds the stop
   signals, so the stop controller refuses each of its commands, and the container with this process's owner label stays and holds the slot. Closed: every
   runner that starts a one-off runs as a ``SlotRun``, whose teardown takes ``SLOT_STEP`` first. It runs in the finalization with the stop signals held from
   its first step and its commands admitted (``end_own_slot``). The run registry cannot hold the one-off, whose name is the slot's fixed name and holds no run
   token (a recorded exception of the owner), so its owner label is what the run keeps of it.
2. The removal takes another launch's container. Closed: ``spark_slot.settle_owned`` removes only the container of the slot's name that carries this
   process's owner label (``spark_launch.RUN_OWNER``), by its full ID, and reads the engine again; any other holder of the slot is left as it is.
3. The client of a one-off ends (a stop, its deadline, a lost connection) while the engine still creates the container. The teardown's lookup finds the slot
   empty and the container appears after it: it holds the slot while the journal says that the slot is clean. Closed: ``SlotLaunches.sending`` writes
   ``PENDING_STEP`` to the journal before the one-off's command is sent, and only one of these proves a pending one-off (``PROVED_STEP``): its container was
   read in the slot with this process's owner and a later listing in its own form no longer shows it; the engine refused its create by the slot's name
   (``launching``); or the start of its own process failed (``admitted_launch.marked_at_launch``). No exit status, no other error of the launch and no empty
   listing proves one. ``end_own_slot`` reads and removes again until every one-off is proved and the slot holds no container of this process, for at most
   ``SETTLE_SECONDS``; else the step does not hold, the run does not pass and its read-back (``SlotLaunches.proved``) is not clean. A mark of the registry
   that fails before the send records nothing pending (``SlotLaunches.sending``).
4. A one-off is sent and the journal does not say so. Closed: a line that cannot be written raises before the command's process starts.
5. One container proves two one-offs. Closed: each container ID proves one only, because one ``docker compose run`` makes at most one container. A container
   of another owner proves none.
6. The container is removed and read gone, and the line that says so cannot be written (a full disk), so the journal still shows the one-off pending while the
   step passes. Closed: a proof counts only when its line is on disk and read back from the journal. A line that fails is written again each time the ledger is
   asked, until the settlement ends; a line that cannot be written or read back leaves the step failed and the read-back not clean.
7. Two processes write the same lines, so the journal does not say which one owns a launch. Closed: each line of a launch holds the exact owner label of its
   process (``OWNER_FIELD``), written before the command is sent. The label is the launcher's own random text (``spark_launch.RUN_OWNER``), never a reply
   value: the saved record and log do not hold it, because they take only the step, the result and the check of a line (``Journal.read``). Only the lines of
   this owner count in the read-back.
8. A Docker call of the settlement takes longer than the 60 s that are left, or its answer comes after the deadline, and is still used. Closed: each call is
   given the seconds that are left (at most what it asks for), a call that starts with none left is not sent, and an answer that comes after the deadline is
   no answer, so no proof or removal follows it. The settlement then ends with the step failed.
9. The journal steps of the settlement (the write of a proof line, the read-back of the journal) end after the deadline, fail after it, or start after it, and
   the step or a runner's read-back still says clean. Closed: ``end_own_slot`` opens the settlement's window (``SlotLaunches.begin``), and each journal
   step runs through ``SlotLaunches._journal_io``. It starts no step after the deadline, or once the settlement has failed, and after a step returns, with
   its result or with an error, it checks the deadline. A step that ended after the deadline fails the settlement for good (``expire``): a failed settlement
   never proves again, so the step, the verdict of ``proved`` and the read-back of each runner stay failed, whatever a later retry writes. A settlement that
   held ends the window, and a read-back after it counts as before. The check of the lines that a read-back returned is a step too: ``proved`` checks the
   deadline after it, and ``end_own_slot`` checks it once more before it accepts the settlement, so that no step of the settlement, I/O or not, ends after
   the deadline in a settlement that held. A partial append can leave a journal that retries cannot repair (a recorded limit): the
   read-back fails closed.
10. The setup of a one-off fails after its pending line, so the journal holds a pending one-off that no process sent. Closed: the line is written after
    the registry's mark is made, and a line that fails takes that mark back.
"""

from __future__ import annotations

import contextlib
import re
import threading
import time
from collections.abc import Callable, Collection, Iterator, Sequence
from pathlib import Path
from subprocess import CompletedProcess
from typing import Protocol, TypeVar

from scripts.cleanup_engine import current
from scripts.stack.spark_slot import LISTING, SLOT_NAME, SlotBusy, SlotError, new_run, run_teardown, settle_owned, slot_container, slot_settled
from tests.fast import run_minimal, run_registry

# The module's own file: a runner declares it as a source of its record, because ``SLOT_STEP`` is a case of that record.
SOURCE = Path(__file__)
SLOT_STEP = "end the run's container of the Spark slot"
PENDING_STEP = "a Spark one-off under this process's owner label is about to be sent: its outcome is pending"
PROVED_STEP = "the outcome of a pending Spark one-off under this process's owner label is proved"
JOURNAL_STEPS = (SLOT_STEP, PENDING_STEP, PROVED_STEP)
# The time in which the teardown waits for the outcome of a one-off that is still pending, and the pause between two reads of the slot.
SETTLE_SECONDS = 60.0
POLL_SECONDS = 1.0

# The key of a journal line that holds the owner label, and the form of a label (``spark_slot.new_owner``). ``Journal.read`` leaves the key out.
OWNER_FIELD = "owner"
OWNER = re.compile(r"[0-9a-f]{32}")

Run = Callable[[list[str], float], tuple[int, str, str]]
T = TypeVar("T")
Undo = Callable[[], None]


class Within(Protocol):
    """A ``docker`` of the settlement: the command's words and, optionally, the most seconds that it may take. A runner gives one that never runs longer
    than that, and that gives no answer for a command that wrote to standard error (``run_registry.TwoStreams``)."""

    def __call__(self, words: list[str], seconds: float = ..., /) -> tuple[int, str]: ...


class SlotLaunches:
    """The one-offs that one run sends into the Spark slot under ``owner``. ``journal`` gives the run's teardown journal; with none, nothing is written, for a
    stack that no run holds."""

    def __init__(self, owner: str, journal: Callable[[], run_registry.Journal] | None = None) -> None:
        if OWNER.fullmatch(owner) is None:
            raise ValueError("the owner label of a launch is the launcher's own random text")
        self.owner = owner
        self._journal = journal
        self._lock = threading.RLock()
        self._sent = 0
        # The proofs that the run holds, and how many of their lines are on disk.
        self._earned = 0
        self._written = 0
        # The IDs of this owner's containers that a listing showed, and of those that a later listing no longer showed.
        self._seen: set[str] = set()
        self._gone: set[str] = set()
        # The end of the settlement's window (None outside one) and whether the settlement failed, which it never undoes.
        self._ends: float | None = None
        self._expired = False

    def proved(self) -> bool:
        """Whether the outcome of every one-off that was sent is proved: each proof is held, its line is written (a line that failed is written again now),
        the journal read back holds the lines of every one-off of this owner and of every proof, and the run's teardown (``spark_slot.run_teardown``) holds
        no conflict and no stop that was not confirmed."""
        with self._lock:
            if self._late() or self._earned < self._sent or run_teardown(self.owner).settled():
                return False
            if self._journal is None:
                return not self._late()
            self._write_proofs()
            proved = self._written >= self._sent and self._on_disk()
            # The check of the lines that were read is a step of the settlement too: one that ends after the deadline fails it.
            return proved and not self._late()

    def begin(self, ends: float) -> None:
        """Open the settlement's window: from now on, a journal step that ends after ``ends`` (a ``time.monotonic`` value) fails the settlement."""
        with self._lock:
            self._ends = ends

    def end(self) -> None:
        """Close the window of a settlement that held. A read-back after it has no deadline, unless the settlement failed."""
        with self._lock:
            self._ends = None

    def expire(self) -> None:
        """The settlement failed: no proof counts from now on, whatever a later retry writes."""
        with self._lock:
            self._expired = True

    def _late(self) -> bool:
        """Whether the settlement has failed, or its deadline has come, which fails it now and for good: a step that ends at the deadline ended too late."""
        with self._lock:
            if self._ends is not None and time.monotonic() >= self._ends:
                self._expired = True
            return self._expired

    def _journal_io(self, step: Callable[[], T]) -> T:
        """One step of file I/O on the journal. After the settlement's deadline, or once the settlement has failed, no step starts: it raises ``TimeoutError``
        and does nothing. After a step returns, with its result or with an error, the deadline is checked, so that a step that ended after it fails the
        settlement whatever it returned."""
        with self._lock:
            if self._late():
                raise TimeoutError("the settlement's deadline has passed")
            try:
                return step()
            finally:
                self._late()

    def sending(self, mark: Callable[[], Undo | None] | None = None) -> Undo:
        """Make ``mark``, the registry's own mark of what the one-off can create, and then record that the one-off is pending, before its command is sent. A
        mark that raises leaves nothing pending, and a pending line that cannot be written takes the mark back: no one-off is pending without its launch. Give
        back the undo of both, for a command whose process never started. A runner on the one launch path (``admitted_launch.launch_one_off``), whose names
        its launch marks, gives no mark: only the pending line is written."""
        marked = None if mark is None else mark()
        try:
            with self._lock:
                self._append(PENDING_STEP)
                self._sent += 1
        except BaseException:
            if marked is not None:
                marked()
            raise

        def never_started() -> None:
            self._prove()
            if marked is not None:
                marked()

        return never_started

    @contextlib.contextmanager
    def launching(self) -> Iterator[None]:
        """Around one ``launch_in_slot``. It raises ``SlotBusy`` after the send only when the engine refused to create the one-off's container."""
        before = self._sent
        try:
            yield
        except SlotBusy:
            if self._sent > before:
                self._prove()
            raise

    def watched(self, run: Run) -> Run:
        """``run``, a runner of whole command lines, with each answer of a slot listing taken note of, read whole (``run_registry.docker_answer``): one
        with anything on standard error shows nothing. An answer that comes at or after the deadline of the cleanup that sent it (``cleanup_engine.current``)
        is no answer and is not noted."""

        def call(args: list[str], timeout: float) -> tuple[int, str, str]:
            code, out, err = run(args, timeout)
            cleanup = current()
            if cleanup is None or cleanup.left() > 0:
                self.listed(args[1:], code, out, err)
            return code, out, err

        return call

    def listed(self, words: Sequence[str], code: int, out: str, err: str = "") -> None:
        """Take note of what ``docker <words>``, answered with ``code``, ``out`` and ``err``, shows, when it is the listing of the slot. A listing that is no
        answer, one with anything on standard error included, shows nothing."""
        if list(words[:2]) != ["container", "ls"] or f"name=^/{SLOT_NAME}$" not in words or LISTING not in words:
            return
        try:
            held = slot_container(lambda *_: CompletedProcess(list(words), code, out, err))
        except SlotError:
            return
        with self._lock:
            if held is not None and held.owner == self.owner:
                self._seen.add(held.id)
            for gone in sorted(self._seen - self._gone - ({held.id} if held is not None else set())):
                self._gone.add(gone)
                self._prove()

    def _prove(self) -> None:
        with self._lock:
            if self._earned >= self._sent:
                return
            self._earned += 1
            if self._journal is not None:
                self._write_proofs()

    def _write_proofs(self) -> None:
        """Write the lines of the proofs that are held and not on disk. A line that cannot be written stays owed, and the next call writes it again: until it
        is on disk the one-off is not proved."""
        with self._lock:
            while self._written < self._earned:
                try:
                    self._append(PROVED_STEP)
                except OSError, ValueError:
                    return
                self._written += 1

    def _append(self, step: str) -> None:
        """Write the line of ``step`` for this owner. The journal's own ``append`` takes no owner, so this checks its two rules and writes the line."""
        if self._journal is None:
            return
        journal = self._journal()
        if step not in journal.steps:
            raise ValueError("a journal line is a step name of the source")
        line = {"step": step, "ok": step == PROVED_STEP, "check": False, OWNER_FIELD: self.owner}
        self._journal_io(lambda: run_registry.append_line(journal.path, line))

    def _on_disk(self) -> bool:
        """Whether the journal, read again, holds a line of this owner for each one-off that was sent and for each proof that is held, and no more."""
        if self._journal is None:
            return True
        try:
            path = self._journal().path
            lines = self._journal_io(lambda: run_registry.read_lines(path))
        except OSError, ValueError:
            return False
        if self._late():
            return False
        held = [line.get("step") for line in lines if line.get(OWNER_FIELD) == self.owner and line.get("check") is False]
        return held.count(PENDING_STEP) == self._sent and held.count(PROVED_STEP) == self._written


def end_own_slot(docker: Callable[[list[str], float], tuple[int, str]], launches: SlotLaunches) -> bool:
    """Whether, within ``SETTLE_SECONDS``, every one-off of ``launches`` is proved and no container of this process's own is left in the slot. ``docker`` is
    the teardown's own ``docker``, so that its environment and its time budget hold for these commands too.

    The settlement is one phase of the run's one teardown of the cleanup engine (``spark_slot.run_teardown`` of the owner, the object that the run's
    launches and watchers took), whose deadline is the settlement's: every round of it, every Docker call and the stop of each call's own processes take the
    time that is left of it, never a deadline of their own. A conflict or a stop that was not confirmed, which a launch or a watcher of the run recorded,
    fails the settlement. Each call is given that time, and an answer that comes at or after the deadline is no answer: the ledger takes no note of it, so
    it proves and removes nothing and the step fails. A journal step (a proof line, the read-back) that ends after the deadline fails the settlement too,
    and a failed settlement stays failed. The deadline is checked once more after ``proved`` returns, before the settlement is accepted. A conflict that one
    round recorded, or a stop of a command's processes that was not confirmed, blocks the rounds after it, and the settlement ends failed as soon as no round
    can free the slot."""
    teardown = run_teardown(launches.owner)

    def call(words: Sequence[str], timeout: float) -> CompletedProcess[str]:
        code, out = docker(list(words), teardown.within(timeout))
        teardown.due("the use of a reply of the settlement")
        launches.listed(words, code, out)
        return CompletedProcess(list(words), code, out, "")

    held = False
    try:
        with teardown.phase(SETTLE_SECONDS):
            launches.begin(teardown.begin())
            while True:
                if settle_owned(call, launches.owner, teardown=teardown) is None and launches.proved():
                    # Every step of the settlement, the check of the journal included, ends before it is accepted: one that ended after the deadline
                    # fails it.
                    if teardown.left() <= 0:
                        return False
                    held = True
                    return True
                if teardown.left() <= 0 or slot_settled(teardown):
                    return False
                time.sleep(max(0.0, min(POLL_SECONDS, teardown.left())))
    finally:
        # A settlement that did not hold fails for good: a later retry of a journal line proves nothing. One that held has no deadline for a read-back.
        if held:
            launches.end()
        else:
            launches.expire()


class SlotRun(run_minimal.MinimalRun):
    """A minimal run of a runner that sends Spark one-offs: the steps that its teardown journal takes for them, and their ledger (``slots``)."""

    def __init__(self, record: run_minimal.MinimalRecord, runs: Path, owner: str, *, source_copy: Path | None = None, steps: Collection[str] = ()) -> None:
        super().__init__(record, runs, teardown_steps=(*steps, *JOURNAL_STEPS), source_copy=source_copy)
        # The run starts its own teardown of the slot (``spark_slot.new_run``): its launches, watchers, settlement and read-back take it.
        new_run(owner)
        self.slots = SlotLaunches(owner, lambda: self.journal)

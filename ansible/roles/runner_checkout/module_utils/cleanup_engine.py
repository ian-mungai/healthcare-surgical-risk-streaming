"""The one cleanup engine: every stop of a program's processes and every cleanup of the Spark slot's container runs its steps through a ``Teardown``.

A teardown owns everything that its cleanup learns and decides, so no caller keeps a copy of its own:

- The deadline of the part of the run that cleans up now (``phase``): a launch with its cleanups and its stall watch, a settlement, or a wait for pending
  launches. The outermost caller sets it once (``begin``); a cleanup outside any phase is a phase of its own. Every step that is sent checks it first
  (``dispatch``, ``due``): each read of the process table and of one process, each signal, the reap and each command of a container cleanup. A reply that
  comes at or after it proves nothing. A cleanup that runs inside another in the same thread (the stop of a Docker command's own processes inside the
  slot's cleanup) takes the outer teardown (``current``) and so the time that is left of its deadline, never a deadline of its own.
- The start and the stop of a program. The engine signals only a program that it started itself (``start``, a context manager at every caller) and only
  that program's own process ID, never a process group and never a descendant. The identity of the program is read once, when it is created: ``start``
  holds the stop signals, starts the program in a session of its own (its session ID is its process ID, which no other process can take while a process of
  that session runs), and reads its start time (``read_row``: ``proc_pidinfo`` of libproc on macOS, field 22 of ``/proc/<pid>/stat`` on Linux, never the
  text of ``ps``) from the program's own child object, before any wait, poll or reap: a process ID cannot be given to another process before its parent
  reaped it. Nothing later enrolls a process by a later read. The stop reads the start time again, fresh, just before the one signal that it sends
  (SIGKILL), and sends nothing when that read fails, is cut off by the deadline or differs. After the reap it confirms the stop by session, not by
  parent chain: the stop is confirmed only when two whole enumerations of the machine's processes in a row, both after the last signal, find no process
  whose session ID is the program's, and every row of each enumeration was read whole (``read_session``: ``getsid`` and ``PROC_PIDT_SHORTBSDINFO`` on
  macOS, which read other users' processes; field 6 of ``/proc/<pid>/stat`` on Linux). An unreadable row, a refusal (EPERM), a list that was cut short, a
  read or a verdict that comes at or after the deadline and a process of the session that runs each leave the stop unconfirmed: nothing is reported ended
  while it runs, and a failed or cut-short read never counts as an end.
- The containers that a listing named as the teardown's own, with their newest states, for the whole teardown and for the phase that runs now
  (``named``: a launch's proof and report use only its own phase's), the one that the newest listing named (``fresh``), and the conflicts: an ID that a
  listing named as the teardown's own and a newer one as another launch's blocks the whole teardown.
- The attempts of each action, counted for the whole phase (``count``).
- The hold of the stop signals (``held``): the signals wait in every thread that runs a cleanup and are raised again when its outermost cleanup ends, and
  an interrupt of one step ends that step only and is raised then too.
- The verdict (``clean``): clean only when every item that the teardown owns was proved gone and every stop that it attempted was confirmed. A stop of a
  client that was not confirmed (``ProcessGroupSurvived``, or one that a caller kept with ``not_confirmed``) and a conflict stay in the verdict for the
  teardown's whole life, whatever a later listing shows (``stops_confirmed``).

A teardown lives as long as what it cleans up: one per run of the Spark slot (``scripts.stack.spark_slot.run_teardown``), which the launch, every watcher,
the final settlement and the read-back of the journal take, and one per stop of a program. A cleanup of another thread (the stall watch of a Spark launch)
takes the same object, and the cleanups of one teardown run one at a time.

Standard library only: the Ansible checker of a runner checkout's environment runs a byte-equal copy
(``ansible/roles/runner_checkout/module_utils/cleanup_engine.py``) on the host's Python, which ``tests/fast/test_cleanup_engine.py`` compares, and the host
script of the ingestion runner's table checks job starts with this source.

Known limits: a descendant that starts a session of its own is outside the program's session, so the stop does not see it. A process that is created
and ends again between the list and the reads of two enumerations in a row, and that created a member of the session just before it ended, can hide that
member from both (it needs a fork chain that is timed to the two lists). The engine never signals a descendant, so one that outlives the program leaves its
stop unconfirmed for the run's owner to end.
"""

from __future__ import annotations

import contextlib
import ctypes
import errno
import os
import re
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from typing import Any, TypeVar

T = TypeVar("T")

POLL_SECONDS = 0.02
# The signals that stop a run; a cleanup holds them until its outermost cleanup ends (``Teardown.held``).
STOP_SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
THREAD = threading.local()
# The name of the attribute that holds what ``record`` read when the program started.
RECORD = "engine_record"
# The length of the stop of a program that no cleanup gives a deadline to.
STOP_SECONDS = 10
LIBPROC_PATH = "/usr/lib/libproc.dylib"
PROC_ALL_PIDS = 1
PROC_PIDTBSDINFO = 3
PROC_PIDT_SHORTBSDINFO = 13
# ``pbi_status`` of a zombie (SZOMB): it has ended and only waits to be reaped.
MAC_ZOMBIE = 5
LINUX_ENDED = "ZXx"
NUMBER = re.compile(r"[0-9]+")


class ProcessGroupSurvived(RuntimeError):
    """A process of a stopped run may still be there: it was not proved gone before the deadline."""


class TimeUp(Exception):
    """The teardown's deadline left no time for a step, or a reply came after it."""


class Interrupted(Exception):
    """An interrupt (Ctrl-C or a stop) ended one step; the teardown raises it when its outermost cleanup ends."""


class Unreadable(Exception):
    """The operating system's process interface gave no whole reply: a short or cut record, a failure, or a table that lacks this process."""


class Refused(Unreadable):
    """The interface refused the record of one process (macOS gives EPERM for a process of another user): that process is not shown ended."""


@dataclass(frozen=True)
class Row:
    """One process as the operating system's interface gives it: its ID and its start time as a whole number (clock ticks after boot on Linux,
    microseconds after the epoch on macOS), which a process ID that is given to another process never keeps."""

    pid: int
    start: int


@dataclass(frozen=True)
class Recorded:
    """What ``record`` read as the program started: its row, or ``None`` when it had ended already, and the reason when it could not be read."""

    row: Row | None
    unread: str | None = None


@dataclass
class Run:
    """One stop of a program: its process ID (which is its session ID), the start time that ``start`` recorded, the failures of the steps, whether the kill
    was sent, whether the program was reaped and whether every process of the session was proved gone."""

    pid: int
    start: int | None = None
    failures: list[str] = field(default_factory=list)
    signalled: bool = False
    reaped: bool = False
    confirmed: bool = False


def current() -> Teardown | None:
    """The innermost teardown whose cleanup this thread runs, or ``None``."""
    stack: tuple[Teardown, ...] = getattr(THREAD, "teardowns", ())
    return stack[-1] if stack else None


def in_cleanup() -> bool:
    """Whether this thread runs a cleanup (``Teardown.held``)."""
    return current() is not None


def number(pid: int, text: str) -> int:
    if NUMBER.fullmatch(text) is None:
        raise Unreadable(f"the stat line of process {pid} is not whole")
    return int(text)


def stat_fields(pid: int, text: str) -> list[str]:
    """The fields of the Linux ``/proc/<pid>/stat`` line ``text`` after the command name (the first is the state), read whole: the command name sits in
    parentheses and may hold any character, so the fields are counted after its last closing parenthesis, and the line must end with its newline."""
    head, closing, tail = text.rpartition(")")
    fields = tail.split()
    if not closing or not head.startswith(f"{pid} (") or not text.endswith("\n") or len(fields) < 20 or len(fields[0]) != 1:
        raise Unreadable(f"the stat line of process {pid} is not whole")
    for index in (1, 2, 3, 19):
        number(pid, fields[index])
    return fields


def parse_stat(pid: int, text: str) -> Row | None:
    """The row of the Linux stat line ``text`` (field 22 is the start time), or ``None`` for a process that has ended (a zombie)."""
    fields = stat_fields(pid, text)
    row = Row(pid, number(pid, fields[19]))
    return None if fields[0] in LINUX_ENDED else row


def parse_session(pid: int, text: str) -> int | None:
    """The session ID of the Linux stat line ``text`` (field 6), or ``None`` for a process that has ended (a zombie)."""
    fields = stat_fields(pid, text)
    session = number(pid, fields[3])
    return None if fields[0] in LINUX_ENDED else session


def proc_text(pid: int) -> str:
    with open(f"/proc/{pid}/stat", "rb") as handle:
        return handle.read().decode("utf-8", "surrogateescape")


class BsdInfo(ctypes.Structure):
    """``struct proc_bsdinfo`` of macOS (``sys/proc_info.h``), the record of ``proc_pidinfo`` with ``PROC_PIDTBSDINFO``: 136 bytes. macOS refuses it for a
    process of another user (EPERM)."""

    _fields_ = (
        ("pbi_flags", ctypes.c_uint32),
        ("pbi_status", ctypes.c_uint32),
        ("pbi_xstatus", ctypes.c_uint32),
        ("pbi_pid", ctypes.c_uint32),
        ("pbi_ppid", ctypes.c_uint32),
        ("pbi_uid", ctypes.c_uint32),
        ("pbi_gid", ctypes.c_uint32),
        ("pbi_ruid", ctypes.c_uint32),
        ("pbi_rgid", ctypes.c_uint32),
        ("pbi_svuid", ctypes.c_uint32),
        ("pbi_svgid", ctypes.c_uint32),
        ("rfu_1", ctypes.c_uint32),
        ("pbi_comm", ctypes.c_char * 16),
        ("pbi_name", ctypes.c_char * 32),
        ("pbi_nfiles", ctypes.c_uint32),
        ("pbi_pgid", ctypes.c_uint32),
        ("pbi_pjobc", ctypes.c_uint32),
        ("e_tdev", ctypes.c_uint32),
        ("e_tpgid", ctypes.c_uint32),
        ("pbi_nice", ctypes.c_int32),
        ("pbi_start_tvsec", ctypes.c_uint64),
        ("pbi_start_tvusec", ctypes.c_uint64),
    )


class ShortInfo(ctypes.Structure):
    """``struct proc_bsdshortinfo`` of macOS, the record of ``proc_pidinfo`` with ``PROC_PIDT_SHORTBSDINFO``: 64 bytes, which macOS gives for a process of
    another user too."""

    _fields_ = (
        ("pbsi_pid", ctypes.c_uint32),
        ("pbsi_ppid", ctypes.c_uint32),
        ("pbsi_pgid", ctypes.c_uint32),
        ("pbsi_status", ctypes.c_uint32),
        ("pbsi_comm", ctypes.c_char * 16),
        ("pbsi_flags", ctypes.c_uint32),
        ("pbsi_uid", ctypes.c_uint32),
        ("pbsi_gid", ctypes.c_uint32),
        ("pbsi_ruid", ctypes.c_uint32),
        ("pbsi_rgid", ctypes.c_uint32),
        ("pbsi_svuid", ctypes.c_uint32),
        ("pbsi_svgid", ctypes.c_uint32),
        ("pbsi_rfu", ctypes.c_uint32),
    )


LIBPROC: list[Any] = []


def libproc() -> Any:
    """The library of macOS's process interface, with the types of the two calls that the engine makes."""
    if not LIBPROC:
        try:
            library = ctypes.CDLL(LIBPROC_PATH, use_errno=True)
            library.proc_pidinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
            library.proc_pidinfo.restype = ctypes.c_int
            library.proc_listpids.argtypes = [ctypes.c_uint32, ctypes.c_uint32, ctypes.c_void_p, ctypes.c_int]
            library.proc_listpids.restype = ctypes.c_int
        except (OSError, AttributeError):
            raise Unreadable("the process interface of macOS could not be loaded") from None
        LIBPROC.append(library)
    return LIBPROC[0]


def parse_bsdinfo(pid: int, info: BsdInfo) -> Row | None:
    """The row of a whole ``proc_bsdinfo`` record of process ``pid``, or ``None`` for a zombie."""
    if info.pbi_pid != pid or info.pbi_start_tvsec == 0:
        raise Unreadable(f"the record of process {pid} is not whole")
    if info.pbi_status == MAC_ZOMBIE:
        return None
    return Row(pid, info.pbi_start_tvsec * 1_000_000 + info.pbi_start_tvusec)


def pidinfo(pid: int, flavor: int, record: ctypes.Structure) -> bool | None:
    """One call of ``proc_pidinfo`` that fills ``record``: ``True`` for a whole record, ``None`` when no process has the ID, and ``Unreadable`` (``Refused``
    for EPERM) for anything else, a short record included."""
    ctypes.set_errno(0)
    size = libproc().proc_pidinfo(pid, flavor, 0, ctypes.byref(record), ctypes.sizeof(record))
    failure = ctypes.get_errno()
    if size == ctypes.sizeof(record):
        return True
    if size == 0 and failure == errno.ESRCH:
        return None
    if size == 0 and failure == errno.EPERM:
        raise Refused(f"the record of process {pid} was refused (error {failure})")
    raise Unreadable(f"the record of process {pid} is not whole ({size} bytes, error {failure})")


def read_row(pid: int) -> Row | None:
    """The row of process ``pid`` now, read whole from the operating system's process interface (never from the text of ``ps``): ``None`` when no process
    has the ID or it has ended; anything that is not whole (a short record, a failure, an error that says why) raises ``Unreadable``, and a refusal of the
    record (macOS: EPERM, for a process of another user) raises ``Refused``: a refusal is never the end of a process."""
    if not 0 < pid < 2**31:
        raise Unreadable(f"{pid} is not a process ID")
    if sys.platform.startswith("linux"):
        try:
            text = proc_text(pid)
        except (FileNotFoundError, ProcessLookupError):
            return None
        except OSError as error:
            raise Unreadable(f"the stat line of process {pid} could not be read ({error.strerror})") from None
        return parse_stat(pid, text)
    if sys.platform != "darwin":
        raise Unreadable("this machine has no process interface that the engine reads")
    info = BsdInfo()
    return parse_bsdinfo(pid, info) if pidinfo(pid, PROC_PIDTBSDINFO, info) else None


def read_session(pid: int) -> int | None:
    """The session ID of process ``pid`` now, read whole: ``None`` when no process has the ID or it has ended (a zombie); anything that is not whole raises
    ``Unreadable``, and a refusal raises ``Refused``. On macOS the status comes from ``PROC_PIDT_SHORTBSDINFO`` and the session from ``getsid``."""
    if not 0 < pid < 2**31:
        raise Unreadable(f"{pid} is not a process ID")
    if sys.platform.startswith("linux"):
        try:
            text = proc_text(pid)
        except (FileNotFoundError, ProcessLookupError):
            return None
        except OSError as error:
            raise Unreadable(f"the stat line of process {pid} could not be read ({error.strerror})") from None
        return parse_session(pid, text)
    if sys.platform != "darwin":
        raise Unreadable("this machine has no process interface that the engine reads")
    info = ShortInfo()
    if not pidinfo(pid, PROC_PIDT_SHORTBSDINFO, info):
        return None
    if info.pbsi_pid != pid:
        raise Unreadable(f"the record of process {pid} is not whole")
    if info.pbsi_status == MAC_ZOMBIE:
        return None
    try:
        return os.getsid(pid)
    except ProcessLookupError:
        return None
    except PermissionError:
        raise Refused(f"the session of process {pid} was refused") from None
    except OSError as error:
        raise Unreadable(f"the session of process {pid} could not be read ({error.strerror})") from None


def process_ids() -> list[int]:
    """Every process ID that the operating system lists now: on Linux the numbered folders of ``/proc``, on macOS ``proc_listpids``, read again with a larger
    buffer while the reply fills the buffer, so that a list is never cut short."""
    if sys.platform.startswith("linux"):
        try:
            return [int(name) for name in os.listdir("/proc") if name.isascii() and name.isdigit()]
        except OSError as error:
            raise Unreadable(f"/proc could not be listed ({error.strerror})") from None
    capacity = 1024
    for _ in range(12):
        buffer = (ctypes.c_int * capacity)()
        written = libproc().proc_listpids(PROC_ALL_PIDS, 0, buffer, ctypes.sizeof(buffer))
        if written < 0 or written % ctypes.sizeof(ctypes.c_int):
            raise Unreadable(f"the process list is not whole ({written} bytes)")
        if written < ctypes.sizeof(buffer):
            return [pid for pid in buffer[: written // ctypes.sizeof(ctypes.c_int)] if pid > 0]
        capacity *= 2
    raise Unreadable("the process list did not fit in its buffer")


def session_members(session: int, check: Callable[[], None]) -> list[int]:
    """The IDs of the processes whose session ID is ``session`` in one whole enumeration: the list of the machine's processes (it must show this process, or
    it is not whole) and the session of each one, read whole. ``check`` runs before each process is read and raises when no read may start. A process that
    ends while it is read is gone and a zombie has ended; a row that cannot be read whole raises ``Unreadable`` (``Refused`` for a refusal), so that an
    enumeration with a gap never shows a session empty."""
    ids = process_ids()
    if os.getpid() not in ids:
        raise Unreadable("the process list does not show this process")
    found: list[int] = []
    for pid in ids:
        check()
        if read_session(pid) == session:
            found.append(pid)
    return found


def record(child: subprocess.Popen[Any]) -> None:
    """Record the identity of the program ``child`` that was just created: its start time, read from the operating system once, from the parent's own
    unreaped child (nothing waited for it or polled it yet, so its process ID is its own). Only a program that carries this record is ever signalled. A
    program that carries one is not read again, and a read that fails leaves the program recorded as not readable: it is never signalled."""
    if recorded_of(child) is not None:
        return
    vars(child)[RECORD] = Recorded(None, "its start time was not read whole")
    try:
        vars(child)[RECORD] = Recorded(read_row(child.pid))
    except Unreadable as error:
        vars(child)[RECORD] = Recorded(None, str(error))


def recorded_of(child: subprocess.Popen[Any]) -> Recorded | None:
    found = getattr(child, "__dict__", {}).get(RECORD)
    return found if isinstance(found, Recorded) else None


def pending_signals() -> int:
    """How many stop signals the hold of ``noting`` in this thread has noted and not yet raised again: a caller that decides on a stop while its program is
    being created (the stop rule's admission of a command) counts them as arrived."""
    return len(getattr(THREAD, "noted", ()))


@contextlib.contextmanager
def noting() -> Iterator[None]:
    """Hold the Python handlers of the stop signals in the main thread for the block: a signal that comes meanwhile is noted (``pending_signals``) and raised
    again when the block ends, after the handlers are put back. No mask is set, so a program that starts inside the block does not inherit one."""
    noted: list[int] = []
    handlers: dict[signal.Signals, Any] = {}
    earlier = getattr(THREAD, "noted", None)
    if threading.current_thread() is threading.main_thread():
        THREAD.noted = noted
        for number in STOP_SIGNALS:
            if signal.getsignal(number) not in (None, signal.SIG_IGN):
                handlers[number] = signal.signal(number, lambda taken, _frame: noted.append(taken))
    try:
        yield
    finally:
        for held, handler in handlers.items():
            signal.signal(held, handler)
        THREAD.noted = earlier if earlier is not None else []
        for taken in noted:
            signal.raise_signal(taken)


class Started:
    """The context manager that ``start`` gives. Entering it starts the program and records its identity with the stop signals held, so that an interrupt
    cannot come between the program and its record; leaving it, in any way (a normal end, a deadline, an interrupt or another error), stops the program
    through a teardown (that of the cleanup that runs now, else one of ``stop_seconds``) and raises ``ProcessGroupSurvived`` when the stop is not confirmed,
    chained to the error that was on its way. An interrupt that comes after the program was recorded, also one that is raised when the hold ends, stops the
    program before it goes on."""

    def __init__(self, argv: Sequence[str], stop_seconds: float, options: dict[str, Any]) -> None:
        self.argv, self.stop_seconds, self.options = argv, stop_seconds, options
        self.child: subprocess.Popen[Any] | None = None

    def __enter__(self) -> subprocess.Popen[Any]:
        try:
            with noting():
                outer = current()
                if outer is not None:
                    outer.due("the start of a program")
                child = subprocess.Popen(self.argv, **self.options, start_new_session=True)  # noqa: S603 - full path, list arguments, no shell and a deadline of its caller
                self.child = child
                record(child)
                if outer is not None and outer.left() <= 0:
                    vars(child)[RECORD] = Recorded(None, "its start time was read at or after the deadline of the cleanup")
        except BaseException as error:
            if self.child is not None:
                self.stop(error)
            raise
        if self.child is None:
            raise RuntimeError("the program was not started")
        return self.child

    def stop(self, error: BaseException | None) -> None:
        child = self.child
        if child is None:
            return
        run = (current() or Teardown(self.stop_seconds)).stop(child)
        if not run.confirmed:
            raise ProcessGroupSurvived(f"a process of the run of process {child.pid} may be left: " + "; ".join(run.failures)) from error

    def __exit__(self, kind: object, error: BaseException | None, trace: object) -> None:
        self.stop(error)


def start(argv: Sequence[str], *, stop_seconds: float = STOP_SECONDS, **options: Any) -> Started:
    """Start a program in a session of its own and record its start time, as a context manager: ``with start(argv) as child:`` is the only way to a program that
    ``Teardown.stop`` signals, and its end stops the program and confirms that no process of its session is left (``Started``)."""
    return Started(argv, stop_seconds, options)


class Teardown:
    """The one state of one teardown (see the module's text). ``seconds`` is the length of the deadline of a phase that names none, counted from its first
    cleanup (``begin``); ``clock`` and ``sleep`` are the time of the outermost caller."""

    def __init__(self, seconds: float, *, clock: Callable[[], float] | None = None, sleep: Callable[[float], None] | None = None) -> None:
        self.seconds = seconds
        self.clock = clock if clock is not None else time.monotonic
        self.sleep = sleep if sleep is not None else time.sleep
        self.deadline: float | None = None
        # The phase that runs now: how many callers opened it, and the length or the end of its deadline.
        self.phases = 0
        self.length = seconds
        self.until: float | None = None
        self.runs: list[Run] = []
        self.containers: dict[str, str] = {}
        # The containers that a listing of the phase that runs now named as the teardown's own: a launch's proof and report use only these.
        self.named: dict[str, str] = {}
        self.fresh: str | None = None
        self.containers_gone: bool | None = None
        self.conflicts: list[str] = []
        self.attempts: dict[str, int] = {}
        self.unconfirmed: list[str] = []
        self.interrupt: BaseException | None = None
        # ``lock`` guards the state for one change; ``turn`` lets one cleanup of the teardown run at a time (``held``).
        self.lock = threading.RLock()
        self.turn = threading.RLock()

    def begin(self) -> float:
        """The deadline of the phase that runs now, set by its first call."""
        with self.lock:
            if self.deadline is None:
                self.deadline = self.until if self.until is not None else self.clock() + self.length
            return self.deadline

    @contextlib.contextmanager
    def phase(self, seconds: float | None = None, *, until: float | None = None) -> Iterator[Teardown]:
        """One part of the run whose cleanups share one deadline: ``until`` (on the teardown's clock), or ``seconds`` (the teardown's own length when it is
        ``None``) from the phase's first cleanup. A phase opened inside another is the outer one. The attempts and the fresh container end with the phase;
        what the teardown learned (its containers, conflicts and stops) stays for its whole life."""
        with self.lock:
            if self.phases == 0:
                self.length = self.seconds if seconds is None else seconds
                self.until, self.deadline = until, None
            self.phases += 1
        try:
            yield self
        finally:
            with self.lock:
                self.phases -= 1
                if self.phases == 0:
                    self.end_phase()

    def end_phase(self) -> None:
        with self.lock:
            self.deadline, self.until, self.length = None, None, self.seconds
            self.attempts.clear()
            self.named.clear()
            self.fresh = None

    def left(self) -> float:
        """The seconds left before the deadline, 0 or less once it passed."""
        return self.begin() - self.clock()

    def due(self, step: str) -> None:
        """Raise ``TimeUp`` at or after the deadline: no step starts then."""
        if self.left() <= 0:
            raise TimeUp(f"the cleanup's deadline passed before {step}")

    def within(self, limit: float, reserve: float = 0.0) -> float:
        """At most ``limit`` and the time that is left before ``reserve`` seconds of it, or ``TimeUp`` when none is left."""
        left = self.left() - reserve
        if left <= 0:
            raise TimeUp("the cleanup's deadline left no time for its next step")
        return min(limit, left)

    def command_seconds(self, limit: float, stop_seconds: float) -> float:
        """The seconds of a command whose own processes the launcher stops when it ends: at most ``limit``, and the time that is left less what that stop
        may take (``stop_seconds``, or half of the time that is left when that is less), so the stop ends by the deadline too."""
        return self.within(limit, min(stop_seconds, self.left() / 2))

    def pause(self, seconds: float) -> None:
        self.sleep(self.within(seconds))

    def count(self, action: str) -> int:
        """Count one attempt of ``action`` for the whole phase and give the count."""
        with self.lock:
            self.attempts[action] = self.attempts.get(action, 0) + 1
            return self.attempts[action]

    def used(self, action: str) -> int:
        return self.attempts.get(action, 0)

    def dispatch(self, step: str, send: Callable[[], T]) -> T:
        """Send one step: the deadline is checked before it, and a reply after it proves nothing (``TimeUp``). A stop of the step's own client that was not
        confirmed (``ProcessGroupSurvived``) stays in the verdict. An interrupt is kept, to be raised when the outermost cleanup ends, and ends this step as
        ``Interrupted``."""
        self.due(step)
        try:
            result = send()
        except ProcessGroupSurvived as error:
            self.not_confirmed(f"{step}: {error}")
            raise
        except Exception:
            raise
        except BaseException as error:
            self.interrupt = self.interrupt or error
            raise Interrupted(step) from None
        if self.left() <= 0:
            raise TimeUp(f"the reply of {step} came after the cleanup's deadline")
        return result

    def take_interrupt(self) -> BaseException | None:
        """The interrupt that a step kept, which is then no longer raised by ``held``."""
        with self.lock:
            interrupt, self.interrupt = self.interrupt, None
            return interrupt

    @contextlib.contextmanager
    def held(self) -> Iterator[Teardown]:
        """Run a cleanup of this teardown: its deadline starts, the stop signals are blocked in this thread and, in the main thread's outermost cleanup,
        the Python handlers of the stop signals only note a signal (a signal that another thread takes still has its handler run in the main thread, so the
        mask alone cannot hold it). The cleanups of one teardown run one at a time; one of another thread waits at most until the deadline. When this
        thread's outermost cleanup of the teardown ends, a cleanup outside any phase ends its phase, the handlers and the mask are put back, each noted
        signal is sent again and a kept interrupt is raised."""
        stack: tuple[Teardown, ...] = getattr(THREAD, "teardowns", ())
        outermost = not stack
        first = self not in stack
        self.begin()
        earlier = signal.pthread_sigmask(signal.SIG_BLOCK, STOP_SIGNALS)
        noted: list[int] = []
        handlers: dict[signal.Signals, Any] = {}
        if outermost and threading.current_thread() is threading.main_thread():
            for number in STOP_SIGNALS:
                if signal.getsignal(number) not in (None, signal.SIG_IGN):
                    handlers[number] = signal.signal(number, lambda taken, _frame: noted.append(taken))
        THREAD.teardowns = (*stack, self)
        locked = False
        try:
            locked = self.turn.acquire(timeout=max(self.left(), 0.0))
            if not locked:
                raise TimeUp("another cleanup of the teardown held it until its deadline")
            yield self
        finally:
            if locked:
                if first and self.phases == 0:
                    self.end_phase()
                self.turn.release()
            THREAD.teardowns = stack
            for held, handler in handlers.items():
                signal.signal(held, handler)
            signal.pthread_sigmask(signal.SIG_SETMASK, earlier)
            for taken in noted:
                signal.raise_signal(taken)
        interrupt = None if self in stack else self.take_interrupt()
        if interrupt is not None:
            raise interrupt

    def listed(self, found: tuple[str, str, bool] | None) -> bool:
        """Take a listing that worked: ``found`` is the container that it shows (its ID, its state and whether it is the teardown's own) or ``None``.
        Gives whether it proves the teardown's containers gone. A listing that shows one of them makes it ``fresh``, the only container that a stop or a
        removal is sent to; one that shows a kept ID with another owner records a conflict."""
        with self.lock:
            self.fresh = None
            if found is not None and found[2]:
                self.containers[found[0]] = found[1]
                self.named[found[0]] = found[1]
                self.fresh = found[0]
                self.containers_gone = False
                return False
            if found is not None and found[0] in self.containers:
                if found[0] not in self.conflicts:
                    self.conflicts.append(found[0])
                self.containers_gone = False
                return False
            self.containers_gone = True
            return not self.conflicts

    def expect_containers(self) -> None:
        """Mark that a cleanup of the teardown starts: until a listing of it proves the teardown's containers gone, the verdict is not clean."""
        with self.lock:
            self.containers_gone = False

    def unlisted(self) -> None:
        """Take a listing that failed: nothing is proved gone and no container is fresh."""
        with self.lock:
            self.fresh = None
            self.containers_gone = False

    def take_fresh(self) -> str | None:
        """The fresh container, which an action then makes stale: a failed action is followed by a listing and never by another action."""
        with self.lock:
            fresh, self.fresh = self.fresh, None
            return fresh

    def not_confirmed(self, stop: str) -> None:
        """Keep a stop of a client that the teardown's caller ran and that was not confirmed: it stays in the verdict for the teardown's whole life."""
        with self.lock:
            self.unconfirmed.append(stop)

    def stops_confirmed(self) -> bool:
        """Whether every stop that the teardown ran, or that its caller kept (``not_confirmed``), was confirmed."""
        with self.lock:
            return not self.unconfirmed and all(run.confirmed for run in self.runs)

    def settled(self) -> bool:
        """Whether no later step of the teardown can make it clean: a conflict, or a stop that it attempted and did not confirm."""
        return bool(self.conflicts or self.unconfirmed) or any(run.failures for run in self.runs)

    def clean(self) -> bool:
        """The verdict: every item that the teardown owns was proved gone and every stop that it attempted was confirmed."""
        with self.lock:
            return not self.settled() and all(run.confirmed for run in self.runs) and self.containers_gone is not False

    def stop(self, child: subprocess.Popen[Any]) -> Run:
        """Stop the program ``child`` that ``start`` started and confirm that no process of its session is left.

        The program is killed (SIGKILL: no handler runs) and reaped, and then the machine's processes are enumerated until two whole enumerations in a row
        find no process whose session ID is the program's (``gone``): that is the confirmation. The one signal goes to the program's own process ID only,
        after its start time is read again and matches the one that ``start`` recorded: a read that failed, is not whole, was cut off by the deadline or gives
        another start time sends nothing and leaves the stop unconfirmed at once: a program that runs and was not signalled is neither reaped nor waited for
        by enumerations (``gone``). A descendant is never signalled: one that runs when the deadline of the stop passes
        leaves the stop unconfirmed, and so does an enumeration that cannot be read whole. No SIGTERM is sent. Every step runs, also when one before it
        failed. A program that ``start`` did not start is not signalled: its stop is not confirmed."""
        recorded = recorded_of(child)
        run = Run(child.pid, None if recorded is None or recorded.row is None else recorded.row.start)
        with self.lock:
            self.runs.append(run)
        if recorded is None:
            run.failures.append(f"process {child.pid} was not started by the cleanup engine, so it is not signalled and its end is not confirmed")
            return run
        with self.held():
            deadline = self.begin()
            steps: tuple[tuple[str, Callable[[], None]], ...] = (
                ("the kill", lambda: self.end_program(run, child, deadline)),
                ("the reap", lambda: self.reap(run, child, deadline)),
                ("the check of absence", lambda: self.gone(run, deadline)),
            )
            for name, action in steps:
                try:
                    action()
                except Exception as error:
                    run.failures.append(f"{name}: {error}")
                except BaseException as error:
                    run.failures.append(f"{name}: interrupted")
                    self.interrupt = self.interrupt or error
            run.confirmed = not run.failures
        return run

    def before(self, by: float, step: str) -> None:
        """Raise ``TimeUp`` at or after ``by``: no read or signal starts then."""
        if self.clock() >= by:
            raise TimeUp(f"the time of the stop passed before {step}")

    def members(self, session: int, by: float) -> list[int]:
        """The processes of the session in one whole enumeration (``session_members``), no read of a process starting at or after ``by``, and an enumeration
        that ended at or after ``by`` proves nothing."""
        self.before(by, "an enumeration of the processes")
        found = session_members(session, lambda: self.before(by, "an enumeration of the processes"))
        if self.clock() >= by:
            raise TimeUp("the enumeration of the processes ended after the time of the stop")
        return found

    def identity(self, pid: int, by: float) -> Row | None:
        """The row of the process ``pid`` now (``read_row``), read only before ``by``; ``send`` signals nothing after ``by`` either."""
        self.before(by, f"the start time of process {pid} was read")
        return read_row(pid)

    def send(self, run: Run, child: subprocess.Popen[Any], number: int, by: float) -> bool:
        """The one place that signals: send ``number`` to the program ``child`` before ``by``, only after a fresh read of its start time shows the one that
        ``start`` recorded. Gives whether it was sent, or the program is gone; a read that failed or gives another start time sends nothing."""
        try:
            now = self.identity(child.pid, by)
        except Unreadable as error:
            run.failures.append(f"signal {number} to process {child.pid} was not sent: {error}")
            return False
        if now is None:
            return True
        if run.start is None or now.start != run.start:
            run.failures.append(f"signal {number} to process {child.pid} was not sent: its start time differs from the recorded one or was not recorded")
            return False
        self.before(by, f"signal {number} was sent")
        child.send_signal(number)
        return True

    def end_program(self, run: Run, child: subprocess.Popen[Any], deadline: float) -> None:
        self.before(deadline, "the check whether the program runs")
        if child.poll() is None:
            run.signalled = self.send(run, child, signal.SIGKILL, deadline)

    def reap(self, run: Run, child: subprocess.Popen[Any], deadline: float) -> None:
        """Wait for the killed program until ``deadline`` and close its streams. A program that was not signalled and runs is not waited for."""
        try:
            left = deadline - self.clock()
            if left > 0 and (run.signalled or child.poll() is not None):
                child.wait(timeout=left)
                run.reaped = True
        except subprocess.TimeoutExpired:
            pass
        finally:
            for stream in (child.stdin, child.stdout, child.stderr):
                if stream is not None:
                    stream.close()
        if not run.reaped:
            raise ProcessGroupSurvived(f"process {child.pid} was not reaped before the deadline of its stop")

    def gone(self, run: Run, deadline: float) -> None:
        """Enumerate the machine's processes again and again until two whole enumerations in a row show no process of the program's session (its session ID
        is its process ID). An enumeration that cannot be read whole (a row that is unreadable or refused, a list that is cut short), one that ends at or
        after the deadline, a verdict that comes at or after it and a process of the session that runs when the deadline passes each leave the stop
        unconfirmed, and an enumeration that shows a process of the session starts the count again. A program that was not reaped (one that was not
        signalled and runs) is a process of its own session, so no enumeration can confirm the stop: none is read and nothing is waited for."""
        if not run.reaped:
            raise ProcessGroupSurvived(f"process {run.pid} was not reaped, so its session was not enumerated")
        failure = "the processes were not enumerated"
        empty = 0
        while True:
            try:
                try:
                    members = self.members(run.pid, deadline)
                    if members:
                        empty, failure = 0, f"{len(members)} process(es) of the session of process {run.pid} still run"
                    else:
                        empty, failure = empty + 1, "one whole enumeration showed no process of the session, and a second was not read"
                        self.before(deadline, "the enumeration was judged")
                        if empty == 2:
                            return
                except Unreadable as error:
                    empty, failure = 0, f"the processes could not be enumerated whole ({error})"
                self.pause(POLL_SECONDS)
            except TimeUp:
                raise TimeUp(f"{failure}; the deadline of the stop passed") from None

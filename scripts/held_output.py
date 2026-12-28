"""The one output boundary of an operator command, a Spark job and the replay service: it passes only lines of the result table and the original exit status
(owner, Dec 5 2026: "Error messages use one closed result table"; ``scripts.results``).

While a command runs inside ``run_held``, every write to ``sys.stdout`` and ``sys.stderr`` is held, a warning, a job's line, a measured figure and a recap
count included. A whole line of the table that is written to ``sys.stderr``, by ``show``, by a nested command's boundary or by code that writes the table's
text itself, is taken out of the held output as the command's result: a row of ``results.WARNINGS`` is kept as a warning and any other row is a terminal
row. The command's reply is whole only with exactly one terminal row (rule E9, ``scripts.reply_reader``): a second terminal row, of any code, makes it
invalid and it ends with the row ``results.INVALID`` and the exit status of the command, whatever it is, so that a reader judges it invalid again, and releases
no output. A row ``results.INVALID`` that the command shows itself stays at every status, through every nesting (rule E9.9 d).
The same holds for a status of 0 beside a warning that marks a failed check and beside output that UTF-8 cannot write. When the command ends, only
what it wrote to standard output, its product, follows on standard output, byte for byte in the order written (a line that it wrote without its line break
is released cut, never completed: rule E9.5), and only when its reply is whole and its one terminal row has the exit status 0; otherwise it is dropped.
Everything that the command wrote to standard error besides rows (a library note, a progress line) is discarded on every ending: it is released nowhere, so
standard output holds the product alone and standard error holds rows alone (rule E9). Then the warnings and the terminal row are written to standard error,
and ``run_held`` returns that row's status, which the process exits with.
A nonzero status that the command's body gave wins over a row of another status (owner, Dec 8 2026: the original status wins): the command ends with the row of
its exit status in that row's place, so a success row never stands over a command that failed. Two terminal rows beside a nonzero status end with the row
``results.INVALID`` and that status (rule E9.9 d). A body that gave 0 keeps the status 0 (owner Q2, Dec 5 2026: the
original status is preserved, including zero) and the row that it showed, so a refusal that it showed is never turned into a success row. The reply is then a
conflict, a row of another status beside the status 0, which every reader refuses by rule E9 (``scripts.reply_reader``) and reports as its own generic
failure row. A command that showed no row ends with the row of its exit status (``results.BY_STATUS``); for a status that the table has no row for, it ends with
``results.UNLISTED`` and exits with that status, never with another number. An exception that leaves it ends with the row that
``describe`` gives it, by its refusal codes, its notices or its class, which is always a failure row (never a warning and never a row of the status 0), so
it releases no product; after a row that the command showed, that row and the exception's are two terminal rows, so it ends with ``results.INVALID`` at the
exception's status (rule E9.9 d). An operator's interrupt ends with the row ``command_interrupted`` and its status, also after another row (a row
``results.INVALID`` stays, at that status), never with a traceback; a nested command passes it on, with a row ``results.INVALID`` that it showed, so the
command around it stops too and keeps that row. A ``SystemExit`` gives the status that Python gives it (``exit_status``). ``live`` lets a long-running
service, whose log is its output while it runs, write to the real streams for a block. ``show_now`` writes a row at once to the real standard error of the
outermost command, for a process that ends at once (a job that passed its deadline). The module imports nothing of the project but the table, so the
argument parser and the output boundary can both use it.
"""

from __future__ import annotations

import contextlib
import io
import operator
import re
import sys
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import TextIO

from scripts import results

# The clause that an infra command adds to its advice to say where it kept its debugging copy (``terraform_wrapper.kept_note``): not part of the advice.
KEPT_CLAUSE = re.compile(r"; its [a-z ]+ (?:is in the run's raw folder as [A-Za-z0-9_.]+|could not be kept)\Z")


@dataclass
class Frame:
    """The held output, the warnings and the last row of one command, and the real streams that it was given."""

    out: TextIO
    err: TextIO
    held: list[tuple[TextIO, str]] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    terminals: list[str] = field(default_factory=list)

    def record(self, code: str) -> None:
        if code in results.WARNINGS:
            if code not in self.warnings:
                self.warnings.append(code)
        else:
            self.terminals.append(code)


# The row of a command that the operator interrupted.
INTERRUPTED = "command_interrupted"
# The warnings that mark a failed check: beside the status 0 they make the reply invalid (``scripts.reply_reader``).
FAILED_CHECK_WARNINGS = frozenset(code for code in results.WARNINGS if code.startswith("check_failed_"))


def writable(text: str) -> bool:
    """Whether UTF-8 can write ``text`` as it is: a text that it cannot write (a lone surrogate) is never replaced by another character (rule E9.5)."""
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


# The frames of the commands that run, the outermost first.
_FRAMES: list[Frame] = []


class HeldStream(io.TextIOBase):
    """A stream that holds each write for ``target``. On standard error, each whole line of the table is the command's result instead (``Frame.record``)."""

    def __init__(self, frame: Frame, target: TextIO, *, results_too: bool) -> None:
        super().__init__()
        self.frame = frame
        self.target = target
        self.results_too = results_too
        self.pending = ""
        self._encoding: str = getattr(target, "encoding", None) or "utf-8"

    def writable(self) -> bool:
        return True

    def write(self, text: str) -> int:
        self.pending += text
        while "\n" in self.pending:
            one, self.pending = self.pending.split("\n", 1)
            code = results.code_of(one) if self.results_too else None
            if code is None:
                self.frame.held.append((self.target, f"{one}\n"))
            else:
                self.frame.record(code)
        return len(text)

    def close_pending(self) -> None:
        """Hold the text of a line that was cut (written without its line break) exactly as it was written: no line break is added, so a cut line stays cut."""
        if self.pending:
            self.frame.held.append((self.target, self.pending))
            self.pending = ""

    def flush(self) -> None:
        return None

    def isatty(self) -> bool:
        return False

    @property
    def encoding(self) -> str:
        return self._encoding

    @encoding.setter
    def encoding(self, value: str) -> None:
        self._encoding = value


def show(code: str) -> int:
    """End the running command with the row ``code``, or keep it as a warning when it is one, and give its exit status. With no command running, the line is
    written to standard error at once."""
    row = results.TABLE[code]
    if _FRAMES:
        _FRAMES[-1].record(code)
    else:
        sys.stderr.write(results.line(code))
        sys.stderr.flush()
    return row.status


def show_now(code: str) -> None:
    """Write the row ``code`` at once to the real standard error of the outermost command: for a process that ends at once and gives its boundary no turn."""
    stream = _FRAMES[0].err if _FRAMES else sys.stderr
    stream.write(results.line(code))
    stream.flush()


def notice_row(notice: object) -> str | None:
    """The row of a notice (``scripts.ingestion.notice``): the row whose advice is the notice's whole text, or else the row of its code; None for neither."""
    text = str(notice)
    if text in results.BY_ADVICE:
        return results.BY_ADVICE[text].code
    name = getattr(getattr(notice, "code", None), "name", None)
    return f"notice_{name.lower()}" if isinstance(name, str) and f"notice_{name.lower()}" in results.TABLE else None


def show_notices(notices: object) -> int:
    """End the command with the row of its first notice (``notice_row``), or the row of status 1 when it has none."""
    first = next(iter(notices), None) if isinstance(notices, (list, tuple)) else None
    row = notice_row(first) if first is not None else None
    return show(row or results.BY_STATUS[1])


def show_advice(text: str, status: int = 1) -> int:
    """End the command with the row whose advice is ``text``, fixed advice that a check of the command returned, or the row of ``status``."""
    row = results.BY_ADVICE.get(text.rstrip("\n"))
    if row is not None:
        return show(row.code)
    if status in results.BY_STATUS:
        return show(results.BY_STATUS[status])
    show(results.UNLISTED)
    return status


def failure_row(code: str | None) -> bool:
    """Whether ``code`` is a terminal row of a failure: a row of the table that is no warning and whose status is not 0."""
    return code is not None and code in results.TABLE and code not in results.WARNINGS and results.TABLE[code].status != 0


def describe(error: BaseException) -> str:
    """The row of an exception, always a failure row (``failure_row``): the row whose advice is the exception's whole text (a fixed message that code in scope
    raises, without the clause of a kept debugging copy, ``KEPT_CLAUSE``), its first refusal code that the table names, the row of its first notice
    (``notice_row``), or the row of its class or of the nearest base class that ``results.RAISED`` names; ``results.UNEXPECTED`` for any other. A match that
    is a warning or a row of the status 0 is passed over, so an exception never ends a command as a warning or as a success. An exception whose refusal codes
    name no failure row but a warning (``warning_codes``), which its caller shows first, ends with the row of the warning's status (``results.BY_STATUS``)."""
    advice = KEPT_CLAUSE.sub("", error.args[0]) if len(error.args) == 1 and isinstance(error.args[0], str) else None
    if advice in results.BY_ADVICE and failure_row(code := results.BY_ADVICE[advice].code):
        return code
    for refusal in getattr(error, "refusal_codes", ()):
        if failure_row(str(refusal)):
            return str(refusal)
    for warning in warning_codes(error):
        if failure_row(status_row := results.BY_STATUS.get(results.TABLE[warning].status, results.UNLISTED)):
            return status_row
    notices = getattr(error, "notices", None)
    if isinstance(notices, (list, tuple)) and notices and failure_row(row := notice_row(notices[0])) and row is not None:
        return row
    for kind in type(error).__mro__:
        if kind.__name__ in results.RAISED and failure_row(results.RAISED[kind.__name__]):
            return results.RAISED[kind.__name__]
    return results.UNEXPECTED


def warning_codes(error: BaseException) -> tuple[str, ...]:
    """The refusal codes of ``error`` that are warning rows of the table, in their order: each is shown before the exception's row (``describe``)."""
    return tuple(str(code) for code in getattr(error, "refusal_codes", ()) if str(code) in results.WARNINGS and str(code) in results.TABLE)


def show_error(error: BaseException) -> int:
    """End the running command with the warnings of ``error`` (``warning_codes``) and its row (``describe``), and give the row's exit status."""
    for warning in warning_codes(error):
        show(warning)
    return show(describe(error))


def advise(text: str) -> None:
    """Write ``text``, whole lines, to standard error: a line of the table is the command's result, and any other line is held with its output."""
    sys.stderr.write(text)


def exit_status(code: object) -> int:
    """The status that Python gives a ``SystemExit`` with ``code``: the number (``False`` is 0 and ``True`` 1, as they are numbers), 0 for none, and 1 for
    any other value. The number of an int subclass is its own value, as Python takes it, never what its ``__int__`` gives."""
    if code is None:
        return 0
    return operator.index(code) if isinstance(code, int) else 1


def write_through(stream: TextIO | None, text: str) -> None:
    """Write ``text`` to ``stream``, which is None when the process was started with that standard stream closed: the text then goes nowhere, as it did
    before the boundary, and the command still ends with its row and its status."""
    if stream is not None:
        stream.write(text)


def flush_through(stream: TextIO | None) -> None:
    """Flush ``stream`` unless it is None (a closed standard stream, ``write_through``)."""
    if stream is not None:
        stream.flush()


def run_held(body: Callable[[], int | None]) -> int:
    """Run ``body`` with its output held, end it with one row of the table and give that row's status (the module's docstring)."""
    out, err = sys.stdout, sys.stderr
    frame = Frame(out, err)
    held_err = HeldStream(frame, err, results_too=True)
    held_out = HeldStream(frame, out, results_too=False)
    sys.stdout, sys.stderr = held_out, held_err
    _FRAMES.append(frame)
    status: int | None = None
    try:
        status = exit_status(body())
    except KeyboardInterrupt:
        if len(_FRAMES) > 1:
            # The command around this one shows the row; it takes over the warnings, which the operator still needs, and a row of an invalid reply, which
            # stays through every nesting (rule E9.9 d).
            for warning in frame.warnings:
                _FRAMES[-2].record(warning)
            if results.INVALID in frame.terminals:
                _FRAMES[-2].record(results.INVALID)
            raise
        # The operator's interrupt ends the command, whatever row it showed before: its one row is the interrupt's, but a row of an invalid reply that it
        # showed or relayed stays (rule E9.9 d).
        frame.terminals[:] = [results.INVALID if results.INVALID in frame.terminals else INTERRUPTED]
        status = results.TABLE[INTERRUPTED].status
    except SystemExit as exited:
        status = exit_status(exited.code)
    except Exception as error:  # noqa: BLE001 - the boundary of the command: whatever leaves it ends with its row of the table
        for warning in warning_codes(error):
            frame.record(warning)
        ended = describe(error)
        frame.record(ended)
        status = results.TABLE[ended].status
    finally:
        sys.stdout, sys.stderr = out, err
        _FRAMES.pop()
        held_out.close_pending()
        held_err.close_pending()
    code = frame.terminals[0] if len(frame.terminals) == 1 else None
    if code is None or (status and code != results.INVALID and results.TABLE[code].status != status):
        code = results.BY_STATUS.get(status if status is not None else 1, results.UNLISTED)
    if status and (len(frame.terminals) > 1 or results.INVALID in frame.terminals):
        # A failure whose reply holds two terminal rows, as a relayed child gives it, or then an exception that left the body, is no whole reply: the
        # invalid row, at the status of the command (rule E9.9 d), never a refusal row that the reply did not hold.
        code = results.INVALID
    invalid = status == 0 and (
        len(frame.terminals) > 1
        or bool(FAILED_CHECK_WARNINGS.intersection(frame.warnings))
        or not all(writable(text) for stream, text in frame.held if stream is out)
    )
    if invalid:
        # The reply is no whole reply of the table (rule E9.6) and the status 0 stays (owner Q2): it ends with the row of an invalid reply, not of success.
        code = results.INVALID
    row = results.TABLE[code]
    exit_with = row.status if status is None else status
    if not invalid and len(frame.terminals) <= 1 and row.status == 0:
        for stream, text in frame.held:
            if stream is out:
                write_through(out, text)
        flush_through(out)
    for warning in () if invalid else frame.warnings:
        write_through(err, results.line(warning))
    write_through(err, results.line(code))
    flush_through(err)
    return exit_with


@contextlib.contextmanager
def live() -> Iterator[None]:
    """Write to the real streams of the innermost command for the block: only a long-running service, whose log is its output while it runs."""
    if not _FRAMES:
        yield
        return
    held = sys.stdout, sys.stderr
    sys.stdout, sys.stderr = _FRAMES[-1].out, _FRAMES[-1].err
    try:
        yield
    finally:
        sys.stdout, sys.stderr = held

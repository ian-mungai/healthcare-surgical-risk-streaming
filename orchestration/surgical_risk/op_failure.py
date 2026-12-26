"""The one failure boundary of every Dagster op of the code location: ``fixed_failure``.

Dagster shows the text of an exception that leaves an op in its interface and its event log, and keeps it in the run's record and the run folder. Each op
is decorated with ``@fixed_failure(Failure)`` right under ``@op``, with Dagster's ``Failure`` class of its own module, so what leaves the op is a line of the
result table (``scripts.results``): a planted failure of the probes passes as it is (``PLANTED_FAILURES``), and every other failure, a ``Failure`` that the op
raised itself included, becomes a new ``Failure`` that holds that line as its description and no metadata. The line is the op's own description when that is a
whole line of the table, the row of the op's own failure for any other description, and the row of the error (``held_output.describe``) for any other
exception, never its text (lead rules E3 and E4, Dec 5 2026). That ``Failure`` is raised after the handler of the error has ended, so it has no ``__cause__``
and no ``__context__``: neither Dagster nor a traceback can show the error it replaced (lead, round 6). Before it leaves, the op logs that one line (or the
planted literal) at error level through its context's log, so a runner compares one whole event of the project's own text, its type and its message, and never
a part of Dagster's own wording of the failure (lead rule E6). An op that succeeds ends with the row ``op_finished`` at info level. The module imports nothing
from Dagster, so a test can give it a stand-in class.
"""

from __future__ import annotations

import functools
from collections.abc import Callable
from typing import ParamSpec, TypeVar

from scripts import results
from scripts.held_output import describe

# The literal failures that the probe jobs raise when they are asked to fail, which the stack's runners look for in the run's events and its run folder.
PLANTED_FAILURES = frozenset({"ping was asked to fail", "group_probe was asked to fail"})

# The row of an op's own ``Failure`` whose description is no advice of the result table, and the row of an op that succeeded.
OP_FAILED = "op_failed"
OP_FINISHED = "op_finished"

P = ParamSpec("P")
R = TypeVar("R")


def planted(error: Exception) -> bool:
    """Whether ``error`` is a planted failure: a plain RuntimeError whose one argument is one of the literal texts. Any other argument, a list or a mapping
    included, is no planted failure and leaves as fixed text."""
    return type(error) is RuntimeError and len(error.args) == 1 and isinstance(error.args[0], str) and error.args[0] in PLANTED_FAILURES


def log_failure(log: object, text: str) -> None:
    """Log the one fixed text of a failure at error level through the op's own log, when the op's first argument is its context: the event that a stack
    runner compares whole, by its type and its message (lead rule E6)."""
    error = getattr(log, "error", None)
    if callable(error):
        error(text)


def log_finished(log: object) -> None:
    """Log the one row of an op that succeeded at info level through the op's own log, when the op's first argument is its context."""
    info = getattr(log, "info", None)
    if callable(info):
        info(results.TABLE[OP_FINISHED].advice)


def fixed_failure(failure: type[Exception]) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """End the op with one line of the result table: any exception that leaves it, except a planted failure, becomes a new ``failure`` with that line and no
    metadata."""

    def guard(body: Callable[P, R]) -> Callable[P, R]:
        @functools.wraps(body)
        def guarded(*args: P.args, **kwargs: P.kwargs) -> R:
            log = getattr(args[0], "log", None) if args else None
            try:
                answer = body(*args, **kwargs)
            except failure as error:
                own = getattr(error, "description", None) or (error.args[0] if error.args else None)
                # Only a whole advice of the result table leaves the op: any other description is the row of the op's own failure.
                description = own if isinstance(own, str) and own in results.BY_ADVICE else results.TABLE[OP_FAILED].advice
            except Exception as error:  # noqa: BLE001 - the boundary of every op: whatever leaves it is shown as fixed text
                if planted(error):
                    log_failure(log, error.args[0])
                    raise
                description = results.TABLE[describe(error)].advice
            else:
                log_finished(log)
                return answer
            log_failure(log, description)
            # Raised here, after the handler: an exception raised inside it would keep the error it replaced as its context.
            raise failure(description=description)

        return guarded

    return guard

"""The output boundary of an operator command: it ends with one line of the result table and the row's exit status (``scripts.results``,
``scripts.held_output``), and its kept files hold only codes of that table.

``operator_command`` guards the ``main`` of each operator command: its output is held and passed on only when the command succeeded, and the command ends
with exactly one row of the table, which an exception that leaves it gets by ``describe``. Python would otherwise print the traceback, the text of the
exception included, and that text can name an input, a path or a value of the data. ``keep_codes`` keeps the codes of a command's problems privately in
``runs/local`` of the repository, or in the folder that ``OPERATOR_LOCAL_FOLDER`` names (a test or a runner that starts a command keeps nothing in the
repository's own folder); the Terraform, Ansible and AWS command line files of ``scripts/infra`` keep a child's output as the private debugging copy,
because they hold no project data.
"""

from __future__ import annotations

import functools
import os
from collections.abc import Callable, Iterable
from pathlib import Path

from scripts import results
from scripts.held_output import advise as advise
from scripts.held_output import describe as describe
from scripts.held_output import live as live
from scripts.held_output import run_held
from scripts.held_output import show as show
from scripts.held_output import show_error as show_error
from scripts.ingestion.closed import ClosedInputError
from scripts.ingestion.notice import Problem
from scripts.ingestion.output_file import replace_owned_file
from scripts.project_config import ROOT

# The folder of the kept codes of a command. ``runs/`` is not tracked.
LOCAL_FOLDER = Path(os.environ.get("OPERATOR_LOCAL_FOLDER") or ROOT / "runs" / "local")


def keep_codes(name: str, codes: Iterable[str]) -> bool:
    """Keep ``codes``, each a code of the table, one to a line, privately as ``name`` in ``LOCAL_FOLDER``, replacing an earlier file of that name. Gives
    whether the file was kept. ``name`` is fixed text of the caller."""
    kept = list(dict.fromkeys(codes))
    if any(code not in results.TABLE for code in kept):
        raise ValueError("a kept file holds only codes of the result table")
    try:
        LOCAL_FOLDER.mkdir(mode=0o700, parents=True, exist_ok=True)
        replace_owned_file(LOCAL_FOLDER / name, "".join(f"{code}\n" for code in kept), state_root=LOCAL_FOLDER)
    except OSError, ClosedInputError:
        return False
    return True


def keep_problems(name: str, problems: Iterable[Problem]) -> bool:
    """Keep one code for each problem kind of ``problems``, each once and in one order, as ``name`` (``keep_codes``): never a rule, a path, a count or the
    text of a finding (owner, Dec 8 2026)."""
    return keep_codes(name, sorted({problem.code.value for problem in problems}))


def operator_command[**P](main: Callable[P, int]) -> Callable[P, int]:
    """Guard an operator command's ``main``: it runs inside the output boundary (``run_held``) and gives the status of the one row that it ends with."""

    @functools.wraps(main)
    def guarded(*args: P.args, **kwargs: P.kwargs) -> int:
        return run_held(lambda: main(*args, **kwargs))

    return guarded

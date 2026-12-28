"""The folder of the run folders as the code location has it: real entries on this computer, read by the scripts that the jobs and run folders runner sends, in
this process and with the product's own module of the run folders. No Docker and no Dagster runs here."""

from __future__ import annotations

import contextlib
import io
import json
import runpy
import shutil
import traceback
import types
from collections.abc import Mapping
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

from orchestration.surgical_risk import run_folder
from scripts.process import run_command

RUNS_IN_CONTAINER = "/opt/dagster/runs"
Entries = dict[str, str | bytes | None]


def states(name: str, text: str) -> dict[str, tuple[Entries, bool]]:
    """What the run folders can hold for one run whose right folder is ``name`` with the record ``text``: the entries, and whether the run then has its one
    folder. The entries keep the run's ID at the end of their names, as the product looks them up."""
    stamp, rest = name.split("_", 1)
    record = json.loads(text)

    def moved(seconds: int) -> str:
        return f"{datetime.strptime(stamp, '%Y%m%dT%H%M%SZ') + timedelta(seconds=seconds):%Y%m%dT%H%M%SZ}_{rest}"

    def with_(**fields: object) -> str:
        return json.dumps(record | fields)

    later, other_run, other_job = moved(1), with_(run_id="another_run"), with_(job_name="another_job")
    moved_start = with_(started_utc=run_folder.iso(datetime.strptime(f"{later.split('_')[0]}+0000", "%Y%m%dT%H%M%SZ%z").timestamp()))
    return {
        "its folder": ({name: text}, True),
        "no entry": ({}, False),
        "a start one second later in the name": ({later: text}, False),
        "a start one second earlier in the name": ({moved(-1): text}, False),
        "a start one day later in the name": ({moved(86400): text}, False),
        "no start in the name": ({f"unknown_{rest}": text}, False),
        "another start in the name and in the record": ({later: moved_start}, False),
        "another start in the record": ({name: moved_start}, False),
        "another job in the name": ({f"{stamp}_another_job_{record['run_id']}": text}, False),
        "a cut record beside it": ({name: text, later: text[:-9]}, True),
        "a cut record before it": ({name: text, moved(-1): text[:-9]}, True),
        "an empty folder beside it": ({name: text, later: None}, True),
        "bytes that are no text beside it": ({name: text, later: b"\xff\xfe"}, True),
        "the record of another run beside it": ({name: text, later: other_run}, True),
        "two good records": ({name: text, later: text}, False),
        "two good records under wrong starts": ({moved(-1): text, later: text}, False),
        "the record of another run": ({name: other_run}, False),
        "the record of another job": ({name: other_job}, False),
        "a cut record": ({name: text[:-9]}, False),
    }


class RunFolders:
    """The run folders below ``path``, which exists and holds nothing else."""

    def __init__(self, path: Path) -> None:
        self.runs = path / "runs"
        self.source = path / "script.py"
        self.runs.mkdir()

    def place(self, name: str, text: str | bytes | None) -> Path:
        """The entry ``name`` with ``text`` as its ``record.json``, or an empty folder for None. Gives the record's path."""
        record = self.runs / name / "record.json"
        record.parent.mkdir()
        if text is not None:
            record.write_bytes(text.encode() if isinstance(text, str) else text)
        return record

    def hold(self, entries: Mapping[str, str | bytes | None]) -> None:
        """Make ``entries``, by name, the only ones."""
        shutil.rmtree(self.runs)
        self.runs.mkdir()
        for name, text in entries.items():
            self.place(name, text)

    def python(self, script: str, *words: str, **modules: types.ModuleType) -> tuple[int, str]:
        """The exit code and both streams of ``python -c script words`` in the code location, where ``modules`` are more modules of its package or beside it,
        by name with ``__`` for a dot."""
        known = {"surgical_risk": types.ModuleType("surgical_risk"), "surgical_risk.run_folder": run_folder}
        known |= {name.replace("__", "."): module for name, module in modules.items()}
        self.source.write_text(script)
        printed = io.StringIO()
        with (
            mock.patch.dict("sys.modules", known),
            mock.patch("sys.argv", ["-c", *(str(self.runs) if word == RUNS_IN_CONTAINER else word for word in words)]),
            contextlib.redirect_stdout(printed),
        ):
            try:
                runpy.run_path(str(self.source), run_name="__main__")
            except Exception:
                return 1, printed.getvalue() + traceback.format_exc()
        return 0, printed.getvalue()

    def shell(self, script: str) -> tuple[int, str]:
        """The exit code and both streams of ``sh -c script`` in the code location, where only the paths of the run folders are there."""
        done = run_command("/bin/sh", ["-c", script.replace(RUNS_IN_CONTAINER, str(self.runs))], timeout=30, keep_newlines=True)
        return done.returncode, done.stdout + done.stderr

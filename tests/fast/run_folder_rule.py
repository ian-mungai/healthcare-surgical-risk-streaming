"""The one reader of a Dagster run's folder for the end-to-end runners. The code location reads each entry on its own (``RUN_FOLDER``) and ``run_record`` judges
the whole rule: of the entries that end in the run's ID exactly one holds a record that names the run and its job, by the code location's own functions
(``held_records``), and that folder is named for the start that Dagster gives for the run, its job and its whole run ID (``one_record``)."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from orchestration.surgical_risk.run_folder import record_of_run, recorded_folders
from tests.fast.whole_reply import kept_record

RUNS_IN_CONTAINER = "/opt/dagster/runs"


def held_records(entries: Iterable[Path], run_id: str, job: str) -> dict[str, str]:
    """The name of each of ``entries`` that holds the record of the run ``run_id`` of ``job``, with the text of that record."""
    return {entry.name: (entry / "record.json").read_text() for entry in recorded_folders(entries, run_id, job)}


def one_record(held: dict[str, str], run_id: str, job: str, started: float | None) -> dict[str, Any] | None:
    """The record of the run's folder when ``held`` (``held_records``) is that one folder: its name is exactly the run's UTC start, which Dagster gives as
    ``started``, its job and its whole run ID, and its record has the same start. A run that never started has the time at which its record was made, and
    without a whole UTC time there it has no folder."""
    if len(held) != 1:
        return None
    [(name, text)] = held.items()
    record = record_of_run(text, run_id, job)
    form = "%Y-%m-%dT%H:%M:%SZ"
    start = None if started is None else f"{datetime.fromtimestamp(started, UTC):{form}}"
    if record is None or record.get("started_utc", "") != start:
        return None
    moment = start or record.get("recorded_utc")
    try:
        if not isinstance(moment, str) or f"{datetime.strptime(moment, form):{form}}" != moment:
            return None
    except ValueError:
        return None
    stamp = moment.replace("-", "").replace(":", "")
    return record if name == f"{stamp}_{job}_{run_id}" else None


# The names that the two functions above use, from the code location's own modules, and the functions themselves.
FOLDER_RULE = f"""
import json
import sys
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from scripts.ingestion.folder import list_folder
from surgical_risk.run_folder import record_of_run, recorded_folders
{inspect.getsource(held_records)}
{inspect.getsource(one_record)}
"""
# The one reply of the read: the name and the record's text of each entry that holds the record of the run, as one JSON object.
RUN_FOLDER = f"""{FOLDER_RULE}
runs, run_id, job = sys.argv[1:]
print(json.dumps(held_records(list_folder(Path(runs), f"*_{{run_id}}"), run_id, job)))
"""


def run_record(reply: Callable[..., tuple[int, str]], run_id: str, job: str, started: float | None) -> dict[str, Any] | None:
    """The record in the one folder of the run ``run_id`` of ``job``, which Dagster started at ``started``, or None. ``reply`` runs a Python script with its
    words in the code location and gives its exit code and whole output."""
    code, output = reply(RUN_FOLDER, RUNS_IN_CONTAINER, run_id, job)
    held = kept_record(output) if code == 0 else None
    return None if held is None else one_record(held, run_id, job, started)

"""The ``publish`` mode of every Silver and Gold job that writes tables, through each job's own command line.

Each job runs its ``verify`` at the head of the branch, every read at that hash, and publishes that commit with the shared step (``spark/publication.py``).
The Spark session, the Spark frame functions, the job's verify sequence and the Nessie server are stand-ins. The Nessie client, ``NessiePublisher``, each job's
result type and each job's own read steps are the real ones: the stand-in verify calls them, and the stand-in catalog records the snapshot that every read
gave to the checks. A read by a table's name gets the snapshot that the catalog serves by name; a read that names ``VERSION AS OF`` gets that one. The tests
hold the wiring (which hash and which snapshots the checks read, which tables are declared, which snapshots are reported, which refusal ends the call), not
Spark. The tables that each job reads and writes are written out here and are not read from the job.

Failure modes covered here:

- A job has no ``publish`` mode, so its branch is published by a caller's merge that checks nothing.
- The checks of a publication read the branch by its name, which can move, and not the commit that is published.
- A job declares too few or too many tables, so a change that it did not write is published or its own tables are refused.
- The checks report another snapshot of a table than the published commit holds, and the branch is published anyway.
- A read of the checks takes whatever snapshot the catalog serves by the table's name, and a separate lookup after the checks names the commit's snapshot, so
  data that no check read is published.
- The snapshot IDs of a result come from a second lookup, such as a ``/contents`` reply that names another commit.
- The inventory of the checked commit is read twice and the two answers differ, so the base is compared with one and the checks read the other.
- A column of a table of the job was dropped and added again after its snapshot was written, or its columns otherwise differ from the snapshot's, so an
  ordinary read of the published table gives other data than the checks read at the snapshot.
- A table that the job reads has no snapshot in the commit, and the call ends with a code of the job and not as a refused publication.
- Two Nessie keys with the same dotted name (``["silver", "patient_split"]`` and ``["silver.patient_split"]``) are taken for one, so an undeclared content is
  published.
- A page of an inventory names another commit than the one asked for, so a change is hidden from the comparison.
- A moved base, an extra table or a refused call ends with exit 0, with another code, or with the server's text on a stream or in the result.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import re
import tempfile
import unittest
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

from scripts.stack.nessie import NessieError
from spark import gold_dimensions_run, publication, silver_cases_run, split_table
from spark.jobs import gold_dimensions, patient_split, signal_profile, silver_cases, silver_hypotension, silver_labels, silver_reconcile, silver_signals
from spark.profile import checks as profile_checks
from spark.profile import frames as profile_frames
from spark.profile import run as profile_run
from spark.profile.grid_rule import RuleRead
from spark.publication import NessiePublisher
from spark.reconcile.checks import SOURCE_TABLES
from spark.silver import frames as silver_frames
from spark.silver import hypotension_frames, hypotension_run, label_frames, label_run
from spark.silver import run as signals_run
from spark.silver.checks import BronzeFacts, NumericFacts, WaveformFacts
from spark.silver.tables import HYPOTENSION_TABLES, LABEL_TABLES, SILVER_TABLES
from spark.silver_cases import CASE_COLUMNS, CutoffRow
from spark.silver_cases_sql import count_query
from tests.fast.publication_wire import BASE, BASE_HEAD, BRANCH, HEAD, MOVED, NO_REFERENCE, SERVER_TEXT, WireNessie, inventory, table_item

SAMPLE = ["the cases of the tracked fixed sample"]
# The head that the job's own client answers with: the shared step reads the head itself, so checks made at this hash read another commit than it publishes.
RESOLVED_AGAIN = "d" * 64


@dataclass(frozen=True)
class Job:
    module: ModuleType
    inputs: tuple[str, ...]
    tables: tuple[str, ...]
    pins_session: bool = False
    result_file: bool = True

    @property
    def read(self) -> tuple[str, ...]:
        return (*self.inputs, *self.tables)


JOBS = {
    "patient_split": Job(patient_split, ("bronze.clinical_cases",), ("silver.patient_split",)),
    "silver_signals": Job(
        silver_signals,
        ("bronze.numeric_observations", "bronze.waveform_seconds", "bronze.tracks"),
        ("silver.numeric_observations", "silver.waveform_seconds"),
    ),
    "silver_hypotension": Job(
        silver_hypotension,
        ("silver.waveform_seconds", "bronze.clinical_cases", "silver.patient_split"),
        ("silver.art_mbp_1s", "silver.hypotension_events"),
    ),
    "silver_labels": Job(
        silver_labels,
        ("silver.cases", "silver.lab_results", "silver.patient_split"),
        ("silver.icu_days_measure", "silver.icu_labels", "silver.kidney_injury_labels"),
    ),
    "silver_cases": Job(
        silver_cases,
        ("bronze.clinical_cases", "bronze.lab_results", "silver.patient_split"),
        ("silver.cases", "silver.lab_results", "silver.operation_length_measure", "silver.score_cutoffs"),
        pins_session=True,
    ),
    "signal_profile": Job(
        signal_profile,
        ("silver.numeric_observations", "silver.waveform_seconds", "silver.patient_split", "bronze.clinical_cases", "raw_records.track_list"),
        ("silver.warning_grid_rule", "silver.signal_profile", "silver.unscored_share", "silver.source_counts"),
        result_file=False,
    ),
    "gold_dimensions": Job(
        gold_dimensions,
        ("silver.cases", "silver.lab_results", "bronze.tracks"),
        ("gold.dim_case", "gold.dim_patient", "gold.dim_track", "gold.dim_department", "gold.dim_surgery_type", "gold.dim_lab_test"),
        pins_session=True,
        result_file=False,
    ),
}


def snapshots(job: Job) -> dict[str, int]:
    """The snapshot of each table that the job reads, as the branch holds it: a different number for each."""
    return {table: 100 + number for number, table in enumerate(job.read)}


def server(job: Job) -> WireNessie:
    """The base holds the job's inputs, and the branch holds them with the job's tables."""
    held = snapshots(job)
    return WireNessie(inventory({table: held[table] for table in job.inputs}), inventory(held))


class Reference:
    def __init__(self, hash_value: str) -> None:
        self.hash = hash_value


class Client:
    """The job's own Nessie client. A publication writes nothing but the assignment, so a branch creation is a fault."""

    def __init__(self, nessie: WireNessie) -> None:
        self.nessie = nessie

    def config(self) -> dict[str, Any]:
        return {}

    def reference(self, name: str) -> Reference:
        return Reference(RESOLVED_AGAIN)

    def request(self, method: str, path: str) -> Any:
        return self.nessie.request(method, path)

    def create_branch(self, name: str, base: str) -> Reference:
        raise AssertionError("a publication creates no branch")


# A table as a query names it: the catalog of the branch (``lake``) or of one hash (``pin_...``), the table and the snapshot that the read names, if any.
TABLE_READ = re.compile(r"(?<![\w.])(?:lake|pin_[0-9a-f]+)\.([a-z0-9_]+\.[a-z0-9_]+)(?![\w.])(?: VERSION AS OF (\d+))?")
# The column names and types that the real read steps ask of each table.
SCHEMAS: dict[str, tuple[tuple[str, str], ...]] = {
    **{f"bronze.{spec.name}": spec.columns for spec in silver_signals.SOURCES},
    **{f"silver.{name}": table.columns for name, table in {**SILVER_TABLES, **HYPOTENSION_TABLES, **LABEL_TABLES}.items()},
    **{f"silver.{name}": table.columns for name, table in signal_profile.OUTPUT_TABLES.items()},
    **{table: columns for table, columns, _ in signal_profile.INPUTS.values()},
    "silver.cases": tuple((column.name, column.type) for column in CASE_COLUMNS),
    "silver.lab_results": silver_labels.LAB_NEEDED,
    "silver.patient_split": split_table.COLUMNS,
}
# ``silver.hypotension`` and the signal profile ask the clinical table for different columns.
HYPOTENSION_CLINICAL = silver_hypotension.CLINICAL_COLUMNS
ROWS: dict[str, list[dict[str, Any]]] = {
    "bronze.clinical_cases": [{"caseid": "1", "subjectid": "10"}],
    "silver.patient_split": [{"subjectid": "10", "set": "training", "rule_version": split_table.RULE_VERSION, "source_snapshot_id": 5}],
}


class Field:
    def __init__(self, name: str, kind: str) -> None:
        self.name = name
        self.dataType = mock.Mock(simpleString=lambda: kind)


class Frame:
    """A table as a stand-in query gives it: the snapshot that its rows come from. ``consume`` records that the checks were given those rows."""

    def __init__(self, catalog: Catalog, table: str, served: int | None) -> None:
        self.catalog, self.table, self.served = catalog, table, served

    @property
    def schema(self) -> Any:
        return mock.Mock(fields=[Field(name, kind) for name, kind in self.catalog.columns[self.table]])

    def consume(self) -> None:
        self.catalog.consumed.append((self.table, self.served))

    def select(self, *_names: str) -> Frame:
        return self

    def collect(self) -> list[dict[str, Any]]:
        self.consume()
        return [dict(row) for row in ROWS.get(self.table, [])]


# The field ID of each column of a table, as ``TypeUtil.indexByName`` gives them for one schema.
FieldIds = dict[str, int]


def field_ids(table: str) -> FieldIds:
    """The field IDs of a table that no step changed: of the columns that the read steps ask for, or of two columns where they ask for none."""
    return {column: number for number, (column, _) in enumerate(SCHEMAS.get(table) or (("key", "string"), ("name", "string")), start=1)}


class IcebergSchema:
    def __init__(self, ids: FieldIds) -> None:
        self.ids = ids

    def asStruct(self) -> IcebergSchema:  # noqa: N802 - Iceberg's name
        return self


class IcebergTable:
    """The loaded Iceberg table: its current schema and the schema that the snapshot of the commit names (``None``: it names none)."""

    def __init__(self, held: int | None, current: FieldIds, pinned: FieldIds | None) -> None:
        self.held, self.current, self.pinned = held, current, pinned

    def schema(self) -> IcebergSchema:
        return IcebergSchema(self.current)

    def snapshot(self, snapshot_id: int) -> Any:
        if snapshot_id != self.held:
            return None
        return mock.Mock(schemaId=mock.Mock(return_value=None if self.pinned is None else 0))

    def schemas(self) -> dict[int, IcebergSchema]:
        return {} if self.pinned is None else {0: IcebergSchema(self.pinned)}


class Catalog:
    """The stand-in Spark catalog of one call. ``held`` is the snapshot of each table that the commit holds and ``by_name`` the one that a read of a table by
    its name gets. ``schemas`` changes the current and the snapshot's field IDs of a loaded table, and ``loads`` records the name of each table that was
    loaded."""

    def __init__(
        self, job: Job, held: dict[str, int | None], by_name: dict[str, int | None], schemas: Mapping[str, tuple[FieldIds, FieldIds | None]] | None = None
    ) -> None:
        self.held, self.by_name, self.schemas = held, by_name, schemas or {}
        self.loads: list[str] = []
        self.columns = {table: SCHEMAS.get(table, ()) for table in by_name}
        if job.module is silver_hypotension:
            self.columns["bronze.clinical_cases"] = HYPOTENSION_CLINICAL
        self.consumed: list[tuple[str, int | None]] = []

    def table(self, name: str) -> Frame:
        found = TABLE_READ.fullmatch(name)
        if found is None:
            raise AssertionError(f"a read of a name that is not a table: {name}")
        return Frame(self, found[1], self.by_name[found[1]])

    def sql(self, text: str) -> Any:
        reads = []
        for found in TABLE_READ.finditer(text):
            table, version = found[1], found[2]
            empty = text[found.end() :].startswith(" WHERE FALSE)")
            reads.append((table, None if empty else self.by_name[table] if version is None else int(version)))
        if text.startswith("SELECT * FROM") and len(reads) == 1:
            return Frame(self, *reads[0])
        self.consumed += reads
        return mock.Mock(collect=mock.Mock(return_value=[{"n": 0}]))

    def session(self) -> Any:
        session = mock.MagicMock()
        session.table.side_effect = self.table
        session.sql.side_effect = self.sql

        def load(_session: Any, name: str) -> IcebergTable:
            self.loads.append(name)
            table = name.split(".", 1)[1]
            return IcebergTable(self.held[table], *self.schemas.get(table, (field_ids(table), field_ids(table))))

        session._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable.side_effect = load
        session._jvm.org.apache.iceberg.types.TypeUtil.indexByName.side_effect = lambda struct: dict(struct.ids)
        return session


def consuming(result: Any = None) -> Callable[..., Any]:
    """A stand-in for a Spark frame function: the rows of every table that it is given reach the checks. It gives ``result``, or a new mock without one."""

    def step(*arguments: Any, **_options: Any) -> Any:
        for argument in arguments:
            if isinstance(argument, Frame):
                argument.consume()
        return mock.MagicMock() if result is None else result

    return step


def rule_read(frame: Frame, snapshot: int | None) -> RuleRead:
    frame.consume()
    return RuleRead(1, None, snapshot, True)


FINGERPRINT = signals_run.Fingerprint(0, 0)


@contextlib.contextmanager
def frame_functions() -> Any:
    """The Spark frame functions of the Silver jobs, as stand-ins that record the rows they are given."""
    patches: list[tuple[Any, dict[str, Any]]] = [
        (silver_frames, {name: consuming() for name in ("bronze_facts", "numeric_frame", "waveform_frame", "numeric_facts", "waveform_facts")}),
        (silver_frames, {"fingerprint": consuming(FINGERPRINT), "functions": consuming()}),
        (hypotension_frames, {name: consuming() for name in ("input_facts", "series_frame", "events_frame", "series_facts", "event_facts")}),
        (hypotension_frames, {"ownership_flag": consuming(0), "digest_of": consuming(FINGERPRINT)}),
        (silver_hypotension, {"fingerprint_of": consuming(FINGERPRINT), "split_rule_problems": lambda _rows: [], "importlib": mock.MagicMock()}),
        (label_frames, {name: consuming() for name in ("input_facts", "measure_frame", "icu_frame", "kidney_frame")}),
        (label_frames, {name: consuming() for name in ("icu_facts", "kidney_facts", "measure_facts")}),
        (label_frames, {"ownership_flag": consuming(0), "measure_rows": consuming([])}),
        (silver_labels, {"fingerprint_of": consuming(FINGERPRINT), "split_rule_problems": lambda _rows: [], "importlib": mock.MagicMock()}),
        (silver_signals, {"importlib": mock.MagicMock()}),
        (profile_frames, {name: consuming() for name in ("input_facts", "profile_frame", "unscored_frame", "development_grid", "counts_frame")}),
        (profile_frames, {name: consuming() for name in ("profile_facts", "unscored_facts", "counts_facts")}),
        (profile_frames, {"development_cases": consuming(mock.Mock(count=mock.Mock(return_value=0))), "rule_read": rule_read}),
        (profile_frames, {"fixed_counts": consuming({})}),
        (signal_profile, {"importlib": mock.MagicMock(), "count_rows": mock.Mock(return_value=[])}),
    ]
    with contextlib.ExitStack() as stack:
        for module, names in patches:
            stack.enter_context(mock.patch.multiple(module, **names))
        stack.enter_context(mock.patch.object(signal_profile.ProfileLake, "development_problems", development_problems))
        yield


def development_problems(lake: Any, held: dict[str, tuple[Any, Any]], _snapshots: Any) -> list[str]:
    lake.patients = {"training": 0, "validation": 0}
    for name in ("patient_split", "clinical_cases"):
        held[name][0].consume()
    return []


def outcome_of(name: str, at: str, subject: Any, reported: dict[str, int | None], skipped: str | None = None) -> Any:
    """The result of the job's verify at ``at``, of the job's real result type. The job's own read steps give the snapshot IDs: ``subject`` is the job's
    ``Operations``, or its lake for the Silver cases and Gold jobs, whose checks are one count of each table but ``skipped``. ``reported`` changes the snapshot
    that the result names for a table."""
    job = JOBS[name]

    def said(table: str, snapshot: int | None) -> int | None:
        return reported.get(table, snapshot)

    def sources(snapshots: Any) -> Any:
        return tuple(said(table, snapshot) for table, snapshot in zip(job.inputs, snapshots, strict=True))

    def tables(kind: Callable[..., Any], read: Callable[[str], Any]) -> dict[str, Any]:
        shorts = [table.partition(".")[2] for table in job.tables]
        return {short: kind(FINGERPRINT, said(f"silver.{short}", read(short).snapshot_id)) for short in shorts}

    if name == "patient_split":
        source = subject.read_source(at)
        state = subject.read_table(at)
        read = split_table.Source({}, set(), said(job.inputs[0], source.snapshot_id))  # type: ignore[arg-type]
        return split_table.Outcome(at, [], read, said(job.tables[0], state.snapshot_id), [], None, at, None)
    if name == "silver_signals":
        source = subject.read_input(at)
        subject.plan(at)
        held = tables(signals_run.TableRead, lambda short: subject.read_table(at, short, True))
        return signals_run.Outcome(at, None, at, signals_run.InputRead(None, sources(source.snapshots)), held, {})  # type: ignore[arg-type]
    if name == "silver_hypotension":
        source = subject.read_input(at)
        subject.plan(at)
        held = tables(hypotension_run.TableRead, lambda short: subject.read_table(at, short, True))
        return hypotension_run.Outcome(at, None, at, hypotension_run.InputRead(None, sources(source.snapshots)), held, {})  # type: ignore[arg-type]
    if name == "silver_labels":
        source = subject.read_input(at)
        subject.plan_measure(at)
        subject.plan_labels(at)
        held = tables(label_run.TableRead, lambda short: subject.read_table(at, short, True))
        return label_run.Outcome(at, None, at, label_run.InputRead(None, sources(source.snapshots)), held, (), {})  # type: ignore[arg-type]
    if name == "signal_profile":
        source = subject.read_input(at)
        rule = subject.read_rule(at)
        subject.plan(at, mock.MagicMock())
        shorts = {short: subject.read_table(at, short, True) for short in profile_run.TABLES}
        held = {short: profile_run.TableRead(FINGERPRINT, said(f"silver.{short}", read.snapshot_id)) for short, read in shorts.items()}
        inputs = profile_run.InputRead(profile_checks.InputFacts(0, 0, 0, 0), sources(source.snapshots), ())
        saved = RuleRead(1, None, said("silver.warning_grid_rule", rule.snapshot_id), True)
        return profile_run.Outcome("verified", at, None, at, inputs, held, {}, False, saved, False)
    for table in job.read:
        if table != skipped:
            subject.count(count_query(f"lake.{table}"))
    if hasattr(subject, "reads"):
        subject.reads.update(reported)
    if name == "silver_cases":
        cutoffs = [CutoffRow("start", "opstart", 0, "basis", "version", 3, 4)]
        return silver_cases_run.Outcome(False, [], cutoffs, {"lab_rows": 0, "lab_copies": 0}, subject.snapshot_ids())
    return gold_dimensions_run.Outcome("verified", {}, {}, subject.snapshot_ids())


@dataclass
class Call:
    code: int
    out: str
    err: str
    text: str
    result: dict[str, Any] | None
    nessie: WireNessie
    checked: list[str]
    sessions: list[tuple[str, str | None]]
    options: list[dict[str, Any]]
    consumed: list[tuple[str, int | None]]
    loads: list[str]


def call(
    name: str,
    plant: Callable[[WireNessie], None] | None = None,
    reads: dict[str, int | None] | None = None,
    flags: tuple[str, ...] = (),
    check_error: Exception | None = None,
    patches: dict[str, Any] | None = None,
    by_name: dict[str, int | None] | None = None,
    skipped: str | None = None,
    schemas: Mapping[str, tuple[FieldIds, FieldIds | None]] | None = None,
) -> Call:
    """One ``publish`` call of the job's own command line. ``reads`` changes the snapshot that the job's result names for a table. ``by_name`` changes the
    snapshot that the catalog serves to a read of a table by its name. ``check_error`` is raised by the job's checks. ``patches`` replaces more names of the
    job's module, such as the real ``run_verify``. ``schemas`` is the ``Catalog``'s."""
    job = JOBS[name]
    nessie = server(job)
    if plant is not None:
        plant(nessie)
    tables = [item for item in nessie.inventory[HEAD] if len(item["name"]["elements"]) == 2]
    held = {".".join(item["name"]["elements"]): item["content"].get("snapshotId") for item in tables}
    committed: dict[str, int | None] = {table: None if held.get(table) == -1 else held.get(table, snapshots(job)[table]) for table in job.read}
    reported = reads or {}
    catalog = Catalog(job, committed, {**committed, **(by_name or {})}, schemas)
    checked: list[str] = []
    sessions: list[tuple[str, str | None]] = []
    options: list[dict[str, Any]] = []

    def build_session(_job: str, ref: str, ref_hash: str | None = None) -> Any:
        sessions.append((ref, ref_hash))
        return catalog.session()

    def run_verify(subject: Any, *arguments: Any, **given: Any) -> Any:
        at = sessions[-1][1] if job.pins_session else arguments[0]
        options.append(given)
        checked.append(str(at))
        if nessie.move_during_checks:
            nessie.heads[BRANCH] = MOVED
        if check_error is not None:
            raise check_error
        return outcome_of(name, str(at), subject, reported, skipped)

    uri, warehouse = "http://nessie:19120/api/v2", "s3://warehouse/silver/"
    settings = mock.Mock(nessie_uri=uri, warehouse=warehouse, region="r", nessie_timeout_seconds=1.0, deadline_seconds=60.0)
    out, err = io.StringIO(), io.StringIO()
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "result.json"
        argv = ["publish", "--branch", BRANCH, "--base", BASE, *flags, *(["--result", str(path)] if job.result_file else [])]
        lake = "GoldLake" if job.module is gold_dimensions else "Lake"
        replaced: dict[str, Any] = {
            "read_settings": mock.Mock(return_value=settings),
            "open_client": mock.Mock(return_value=Client(nessie)),
            "start_deadline": mock.Mock(),
            "build_session": build_session,
            "run_verify": run_verify,
            "run_build": mock.Mock(side_effect=AssertionError("a publication builds nothing")),
            "NessiePublisher": lambda _client: NessiePublisher(nessie),
            **(patches or {}),
        }
        if job.module is patient_split:
            replaced["read_fixed_sample"] = mock.Mock(return_value=SAMPLE)
        checks_sources = mock.patch.object(getattr(job.module, lake), "check_sources") if job.pins_session else contextlib.nullcontext()
        publisher = mock.patch.object(publication, "NessiePublisher", lambda _client: NessiePublisher(nessie))
        streams = (contextlib.redirect_stdout(out), contextlib.redirect_stderr(err))
        storage = mock.patch.dict("os.environ", {"AWS_ENDPOINT_URL_S3": "http://aistor:9000"})
        with mock.patch.multiple(job.module, **replaced), checks_sources, publisher, frame_functions(), storage, streams[0], streams[1]:
            try:
                code = job.module.main(argv)
            except SystemExit as stop:
                code = int(stop.code or 0)
        result, text = None, ""
        if job.result_file and path.exists():
            text = path.read_text()
            result = json.loads(text)
        elif out.getvalue().startswith("RESULT "):
            result = json.loads(out.getvalue().removeprefix("RESULT "))
    return Call(code, out.getvalue(), err.getvalue(), text, result, nessie, checked, sessions, options, catalog.consumed, catalog.loads)


class JobCase(unittest.TestCase):
    def published(self, done: Call) -> None:
        self.assertEqual(0, done.code, done.err)
        self.assertEqual([(BASE, BASE_HEAD, BRANCH, HEAD)], done.nessie.assigns)
        self.assertEqual(HEAD, done.nessie.heads[BASE])

    def refused(self, name: str, code: str, done: Call) -> None:
        self.assertEqual(1, done.code, done.err)
        self.assertEqual(f"{name}: {code}: failed\n", done.err)
        self.assertNotIn("RESULT", done.out)
        if JOBS[name].result_file:
            self.assertNotIn("publication", done.result or {})
        self.assertEqual([], done.nessie.assigns)
        self.assertEqual(BASE_HEAD, done.nessie.heads[BASE])


class PublishModeTest(JobCase):
    def test_each_job_checks_the_head_of_the_branch_and_assigns_the_base_to_that_commit(self) -> None:
        for name, job in JOBS.items():
            with self.subTest(job=name):
                done = call(name)
                self.published(done)
                self.assertEqual([HEAD], done.checked)
                if job.pins_session:
                    self.assertEqual([(BRANCH, HEAD)], done.sessions)
                result = done.result or {}
                self.assertEqual("publish", result["mode"])
                self.assertEqual({"base": BASE, "base_hash_before": BASE_HEAD, "published_hash": HEAD}, result["publication"])

    def test_each_job_publishes_when_the_base_already_holds_one_of_its_tables_as_the_branch_has_it(self) -> None:
        for name, job in JOBS.items():
            with self.subTest(job=name):
                held = snapshots(job)

                def already(nessie: WireNessie, held: dict[str, int] = held, job: Job = job) -> None:
                    nessie.inventory[BASE_HEAD] = inventory({table: held[table] for table in (*job.inputs, job.tables[0])})

                self.published(call(name, already))

    def test_the_checks_of_a_publication_run_with_the_options_that_a_verify_takes(self) -> None:
        for name, flags, wanted in (
            ("patient_split", ("--pinned-release", "--fixed-sample", "candidates.tsv"), {"pinned": True, "sample": SAMPLE}),
            ("silver_cases", ("--pinned-release",), {"pinned": True}),
            ("signal_profile", ("--pinned-release",), {"pinned": True}),
            ("signal_profile", (), {"pinned": False}),
        ):
            with self.subTest(job=name, flags=flags):
                done = call(name, flags=flags)
                self.assertEqual(0, done.code, done.err)
                self.assertEqual([wanted], done.options)

    def test_each_job_refuses_a_base_that_moved(self) -> None:
        for name in JOBS:
            with self.subTest(job=name):
                self.refused(name, "base_moved", call(name, lambda nessie: setattr(nessie, "base_moved", True)))

    def test_each_job_refuses_a_table_in_the_diff_that_it_does_not_declare(self) -> None:
        for name, job in JOBS.items():
            with self.subTest(job=name):
                extra = [job.tables[0].split(".")[0], "not_declared"]

                def add(nessie: WireNessie, key: list[str] = extra) -> None:
                    nessie.inventory[HEAD].append(table_item(key, 77))

                self.refused(name, "publication_refused", call(name, add))

    def test_each_job_refuses_a_branch_that_lacks_one_of_its_tables(self) -> None:
        for name, job in JOBS.items():
            for key in job.tables:
                with self.subTest(job=name, table=key):

                    def leave_out(nessie: WireNessie, key: str = key) -> None:
                        nessie.left_out.add((HEAD, key))

                    done = call(name, leave_out)
                    self.refused(name, "publication_refused", done)
                    self.assertEqual([], done.checked)

    def test_a_branch_that_moves_while_it_is_checked_is_refused(self) -> None:
        for name in JOBS:
            with self.subTest(job=name):
                self.refused(name, "branch_moved", call(name, lambda nessie: setattr(nessie, "move_during_checks", True)))


def verified_reads(name: str) -> set[str]:
    """The tables whose rows the stand-in verify gets. The profile's verify reads the rows of the track list only for the pinned release."""
    return set(JOBS[name].read) - ({"raw_records.track_list"} if name == "signal_profile" else set())


class ReadBindingTest(JobCase):
    """The checks read each table at the snapshot that the published commit holds, and the result names those snapshots and no other lookup's."""

    def test_every_read_of_the_checks_gets_the_snapshot_that_the_published_commit_holds(self) -> None:
        for name, job in JOBS.items():
            with self.subTest(job=name):
                held = snapshots(job)
                done = call(name, by_name={table: held[table] - 50 for table in job.read})
                self.published(done)
                self.assertEqual(verified_reads(name), {table for table, _ in done.consumed})
                unread = sorted({(table, served) for table, served in done.consumed if served != held[table]})
                self.assertEqual([], unread, "the checks were given rows of snapshots that the published commit does not hold")

    def test_a_publication_reads_the_checked_commit_s_inventory_once_so_a_later_answer_with_other_snapshots_changes_nothing(self) -> None:
        for name, job in JOBS.items():
            with self.subTest(job=name):
                held = snapshots(job)
                changed = inventory({table: snapshot + 500 for table, snapshot in held.items()})

                def list_later(nessie: WireNessie, changed: list[dict[str, Any]] = changed) -> None:
                    nessie.later[HEAD] = changed

                done = call(name, list_later)
                self.published(done)
                self.assertEqual([], sorted({(table, served) for table, served in done.consumed if served != held[table]}))
                self.assertEqual(1, done.nessie.readings[HEAD])

    def test_a_table_that_the_checks_never_read_is_refused_as_read_differs(self) -> None:
        for name in ("silver_cases", "gold_dimensions"):
            for table in JOBS[name].read:
                with self.subTest(job=name, table=table):
                    self.refused(name, "read_differs", call(name, skipped=table))

    def test_the_snapshot_ids_of_a_result_are_the_commit_s_whatever_a_contents_reply_for_another_commit_says(self) -> None:
        for name in ("silver_cases", "gold_dimensions"):
            with self.subTest(job=name):
                job = JOBS[name]
                done = call(name, lambda nessie: setattr(nessie, "contents_elsewhere", 999))
                self.published(done)
                reported = (done.result or {})["snapshot_ids"]
                wanted = job.read if name == "silver_cases" else job.tables
                self.assertEqual({table: snapshots(job)[table] for table in wanted}, reported)

    def test_a_table_that_the_commit_holds_with_no_snapshot_is_refused_as_read_differs_and_nothing_is_assigned(self) -> None:
        for name, job in JOBS.items():
            for table in job.inputs:
                with self.subTest(job=name, table=table):

                    def no_snapshot(nessie: WireNessie, table: str = table) -> None:
                        for item in nessie.inventory[HEAD]:
                            if ".".join(item["name"]["elements"]) == table:
                                item["content"] = {**item["content"], "snapshotId": -1}

                    self.refused(name, "read_differs", call(name, no_snapshot))


def added_again(ids: FieldIds) -> FieldIds:
    """The last column dropped and added again with its name and type: Iceberg gives it a new field ID."""
    return {**ids, list(ids)[-1]: max(ids.values()) + 1}


class FieldIdTest(JobCase):
    """The columns that an ordinary read of a published table of a job finds are those of its snapshot, by name and field ID."""

    def test_a_table_of_the_job_whose_last_column_was_dropped_and_added_again_after_its_snapshot_is_refused_as_read_differs(self) -> None:
        for name, job in JOBS.items():
            for table in job.tables:
                with self.subTest(job=name, table=table):
                    changed = {table: (added_again(field_ids(table)), field_ids(table))}
                    self.refused(name, "read_differs", call(name, schemas=changed))

    def test_any_other_difference_between_the_current_columns_of_a_table_and_those_of_its_snapshot_is_refused_as_read_differs(self) -> None:
        table = "silver.patient_split"
        held = field_ids(table)
        last = list(held)[-1]
        kept = {column: number for column, number in held.items() if column != last}
        for case, current, pinned in (
            ("a column was added", {**held, "added": 99}, held),
            ("a column was dropped", kept, held),
            ("a column was renamed", {**kept, "renamed": held[last]}, held),
            ("the snapshot names no schema", held, None),
        ):
            with self.subTest(case=case):
                self.refused("patient_split", "read_differs", call("patient_split", schemas={table: (current, pinned)}))

    def test_each_job_compares_the_fields_of_every_table_that_it_declares_through_the_catalog_of_the_checked_commit(self) -> None:
        for name, job in JOBS.items():
            with self.subTest(job=name):
                done = call(name)
                self.published(done)
                catalog = "lake" if job.pins_session else f"pin_{HEAD[:20]}"
                self.assertEqual(sorted(f"{catalog}.{table}" for table in job.tables), sorted(done.loads))


class ReconcileBindingTest(unittest.TestCase):
    """The reconciliation, which publishes nothing, reads each table at the snapshot that the commit it resolved holds, and reports those snapshots."""

    def test_every_read_gets_the_commit_s_snapshot_and_the_result_names_it_whatever_a_contents_reply_says(self) -> None:
        held = {table: 100 + number for number, table in enumerate(SOURCE_TABLES)}
        nessie = WireNessie([], inventory(held))
        nessie.contents_elsewhere = 999
        job = Job(silver_reconcile, tuple(SOURCE_TABLES), ())
        catalog = Catalog(job, dict(held), {table: snapshot - 50 for table, snapshot in held.items()})
        sessions: list[tuple[str, str | None]] = []

        def build_session(_job: str, ref: str, ref_hash: str | None = None) -> Any:
            sessions.append((ref, ref_hash))
            return catalog.session()

        def run_verify(operations: Any, _head: str) -> Any:
            lake = operations.snapshot_ids.__self__
            for table in SOURCE_TABLES:
                lake.count(count_query(f"lake.{table}"))
            snapshot_ids = operations.snapshot_ids()
            return mock.Mock(facts=lambda: {"snapshots": snapshot_ids})

        settings = mock.Mock(nessie_uri="http://nessie:19120/api/v2", nessie_timeout_seconds=1.0, deadline_seconds=60.0)
        patches: dict[str, Any] = {
            "read_settings": mock.Mock(return_value=settings),
            "open_client": mock.Mock(return_value=nessie),
            "start_deadline": mock.Mock(),
            "build_session": build_session,
            "run_verify": run_verify,
        }
        publisher = mock.patch.object(publication, "NessiePublisher", lambda _client: NessiePublisher(nessie))
        with mock.patch.multiple(silver_reconcile, **patches), publisher:
            result = silver_reconcile.execute(argparse.Namespace(mode="verify", branch=BRANCH))
        self.assertEqual([(BRANCH, HEAD)], sessions)
        self.assertEqual([], sorted((table, served) for table, served in catalog.consumed if served != held[table]))
        self.assertEqual(set(SOURCE_TABLES), {table for table, _ in catalog.consumed})
        self.assertEqual(held, result["snapshots"])


class SnapshotBindingTest(JobCase):
    """The published commit holds the snapshot that the checks report, for every table that a job reads."""

    def test_checks_that_report_an_older_snapshot_of_any_table_than_the_commit_holds_are_refused(self) -> None:
        for name, job in JOBS.items():
            for table in job.read:
                with self.subTest(job=name, table=table):
                    self.refused(name, "read_differs", call(name, reads={table: snapshots(job)[table] - 1}))

    def test_a_written_table_that_the_commit_holds_with_no_snapshot_is_refused(self) -> None:
        for name, job in JOBS.items():
            with self.subTest(job=name):
                table = job.tables[0]

                def no_snapshot(nessie: WireNessie, table: str = table) -> None:
                    for item in nessie.inventory[HEAD]:
                        if ".".join(item["name"]["elements"]) == table:
                            item["content"] = {**item["content"], "snapshotId": -1}

                self.refused(name, "read_differs", call(name, no_snapshot, reads={table: None}))

    def test_the_real_silver_signals_verify_over_an_adapter_that_serves_older_snapshots_is_refused(self) -> None:
        job = JOBS["silver_signals"]
        for served, expected in ((snapshots(job), True), ({table: held - 1 for table, held in snapshots(job).items()}, False)):
            with self.subTest(older=not expected):
                nessie: list[WireNessie] = []

                def operations(_lake: Any, served: dict[str, int] = served, nessie: list[WireNessie] = nessie) -> signals_run.Operations:
                    def read_table(at: str, table: str, with_facts: bool) -> signals_run.TableRead:
                        numeric, waveform = NumericFacts(0, 0, 0, 0, 0, 0, 0), WaveformFacts(0, 0, 0, 0, 0, 0, 0)
                        return signals_run.TableRead(FINGERPRINT, served[f"silver.{table}"], numeric, waveform)

                    source = signals_run.InputRead(BronzeFacts(0, 0, 0, 0, 0, 0, 0, 0), tuple(served[table] for table in job.inputs))  # type: ignore[arg-type]
                    unused = mock.Mock(side_effect=AssertionError("a verify writes nothing"))
                    return signals_run.Operations(lambda: nessie[0].heads[BRANCH], lambda at: source, unused, read_table, unused, unused, unused, lambda: None)

                with mock.patch.object(silver_signals.SignalsLake, "operations", operations):
                    done = call("silver_signals", nessie.append, patches={"run_verify": signals_run.run_verify})
                if expected:
                    self.published(done)
                else:
                    self.refused("silver_signals", "read_differs", done)


class InventoryTest(JobCase):
    """Both inventories are compared by the name parts that Nessie gave, and every page of each must be of the commit that was asked for."""

    def test_an_undeclared_key_of_one_part_beside_a_declared_key_with_the_same_dotted_name_is_refused_in_both_orders(self) -> None:
        for name, job in JOBS.items():
            for position in ("before", "after"):
                with self.subTest(job=name, extra=position):

                    def collide(nessie: WireNessie, job: Job = job, position: str = position) -> None:
                        extra = table_item([job.tables[0]], 77)
                        held = nessie.inventory[HEAD]
                        nessie.inventory[HEAD] = [extra, *held] if position == "before" else [*held, extra]

                    self.refused(name, "publication_refused", call(name, collide))

    def test_the_same_key_twice_in_an_inventory_is_refused(self) -> None:
        for name, job in JOBS.items():
            with self.subTest(job=name):
                twice = table_item(job.tables[0].split("."), 77)

                def list_twice(nessie: WireNessie, twice: dict[str, Any] = twice) -> None:
                    nessie.inventory[HEAD].insert(0, twice)

                self.refused(name, "publication_refused", call(name, list_twice))

    def test_inventories_of_many_pages_that_name_the_asked_commit_are_published(self) -> None:
        for name in JOBS:
            with self.subTest(job=name):
                self.published(call(name, lambda nessie: setattr(nessie, "page_size", 2)))

    def test_a_page_of_either_inventory_that_names_another_commit_or_none_is_refused(self) -> None:
        for name in JOBS:
            for at in (HEAD, BASE_HEAD):
                for last in (False, True):
                    for named in (MOVED, NO_REFERENCE):
                        with self.subTest(job=name, inventory=at[0], last_page=last, named=named[0]):

                            def answered(nessie: WireNessie, at: str = at, last: bool = last, named: str = named) -> None:
                                nessie.page_size = 2
                                page = (len(nessie.inventory[at]) - 1) // 2 if last else 0
                                nessie.effective[(at, page)] = named

                            self.refused(name, "publication_refused", call(name, answered))

    def test_a_snapshot_id_below_nessie_s_no_snapshot_value_is_refused(self) -> None:
        for name, job in JOBS.items():
            with self.subTest(job=name):
                # The base holds it too, so that only the value refuses it and not a change of the table between the base and the branch.
                def negative(nessie: WireNessie, table: str = job.inputs[0]) -> None:
                    for item in (*nessie.inventory[HEAD], *nessie.inventory[BASE_HEAD]):
                        if ".".join(item["name"]["elements"]) == table:
                            item["content"] = {**item["content"], "snapshotId": -5}

                self.refused(name, "publication_refused", call(name, negative))

    def test_a_reply_that_leaves_out_an_extra_table_and_names_another_commit_does_not_publish_that_table(self) -> None:
        for name, job in JOBS.items():
            with self.subTest(job=name):
                extra = [job.tables[0].split(".")[0], "not_declared"]

                def hidden(nessie: WireNessie, extra: list[str] = extra) -> None:
                    nessie.inventory[HEAD].append(table_item(extra, 77))
                    nessie.left_out.add((HEAD, ".".join(extra)))
                    nessie.effective[(HEAD, 0)] = MOVED

                self.refused(name, "publication_refused", call(name, hidden))


class RefusedCallTest(JobCase):
    """A call of the publication that Nessie refuses ends as ``publication_refused``, and the server's text is on no stream and in no result."""

    def test_a_server_error_of_any_publication_call_is_publication_refused_with_no_server_text(self) -> None:
        for name in JOBS:
            for refused in ({"reference"}, {"entries"}, {"history"}, {"assign"}, {"assign", "reference after assign"}):
                with self.subTest(job=name, refused=sorted(refused)):

                    def refuse(nessie: WireNessie, refused: set[str] = refused) -> None:
                        nessie.refusals.update(refused)

                    done = call(name, refuse)
                    self.refused(name, "publication_refused", done)
                    self.assertNotIn(SERVER_TEXT, done.out + done.err + done.text)

    def test_an_error_of_the_job_s_own_checks_keeps_the_job_s_code(self) -> None:
        for name in JOBS:
            with self.subTest(job=name):
                done = call(name, check_error=NessieError(SERVER_TEXT, status=500))
                self.assertEqual(1, done.code, done.err)
                # The signal profile's command line still writes its problems as free text (a recorded limit of the paused phase): its boundary drops that
                # text, so it ends with the generic row of its status, which names no value either.
                self.assertIn(done.err, (f"{name}: catalog_error\n", f"{name}: catalog_error: failed\n", "the command failed; no further detail is shown\n"))
                self.assertNotIn(SERVER_TEXT, done.out + done.err + done.text)
                self.assertEqual([], done.nessie.assigns)


if __name__ == "__main__":
    unittest.main()

"""The Silver outcome labels: ``silver.icu_days_measure``, ``silver.icu_labels`` and ``silver.kidney_injury_labels``.

``python -m spark.jobs.silver_labels build --branch <name> --result <path> [--base <name>]``
``python -m spark.jobs.silver_labels verify --branch <name> --result <path>``
``python -m spark.jobs.silver_labels publish --branch <name> --result <path> [--base <name>]``

The result is one JSON file at ``--result`` (an absolute path that does not exist; it is written whole and linked in, see ``spark/silver/cli.py``), also a
refusal, whose file holds the refusal codes. Standard output stays empty and standard error is for an operator: a caller reads the exit code and the file.

``build`` creates the branch from ``main`` (or from ``--base``, which must hold ``silver.cases`` and ``silver.lab_results``), refuses a branch that exists and
takes the base hash from the answer that created it. It reads ``silver.cases``, ``silver.lab_results`` and ``silver.patient_split`` at that hash and writes the
three tables on the branch (the tables are in ``spark/silver/tables.py``, the rules in ``features/icu_label.py`` and ``features/kidney_label.py``). The measure
of ``icu_days`` is written first, from the development patients' values only, and the labels after it. It never writes to the base. ``verify`` runs the checks
on the tables that a branch holds and writes nothing.
``publish`` runs ``verify`` at the head of the branch, every read at that hash, and assigns ``--base`` to that commit only when every check passed, each table
was read at the snapshot that the commit holds and the change from the base is within the job's tables; a declared table may be one that the base already holds
(``spark/publication.py``). Every read at a hash is also pinned to the snapshot that the commit's inventory holds for the table.
The order, the freeze of a rerun that changes nothing, the writes and the read-back are in ``spark/silver/label_run.py``; the command line, its codes and its
exit codes are those of ``spark/silver/cli.py``. The settings come from the environment, as the other Silver jobs' do.

The test set is sealed. No rule is estimated from data. A label table has a row for every case, but the patient split is read after the check of who owns each
case, only to find the development cases (training and validation) for the measure, and it is trusted after its own rule check, which comes first. The labels
are outcomes, and a digest of a label table changes with a held-out row, so the result holds the snapshot IDs, one pass flag for each table and the development
measure, and every check about a label is a flag. It never names a count, a digest, a label, a case, a patient, a set, a time or a value; a refusal is a
code and a flag. The measure is planned, written and read back with every check passing before any intensive care label is planned.
"""

from __future__ import annotations

import importlib
import sys
from collections.abc import Mapping, Sequence
from typing import Any

from scripts.held_output import run_held
from scripts.stack.nessie import NessieClient
from spark.jobs.patient_split import WRITE_CATALOG, Lake
from spark.publication import Key, NessiePublisher, publish_checked, report_of, table_reads
from spark.session import build_session
from spark.silver import label_frames as frames
from spark.silver.checks import FLAG, SilverSignalsError
from spark.silver.cli import run
from spark.silver.frames import fingerprint as fingerprint_of
from spark.silver.frames import functions
from spark.silver.label_checks import ICU, KIDNEY, MEASURE, TABLES, InputFacts, TableFacts, fixed_codes, split_rule_problems
from spark.silver.label_run import InputRead, MeasurePlan, Operations, Outcome, TableRead, run_build, run_verify
from spark.silver.run import BRANCH_MOVED, Fingerprint
from spark.silver.tables import LABEL_TABLES, NAMESPACE
from spark.silver_cases import CASE_COLUMNS, LAB_COLUMNS
from spark.split_cli import open_client, read_settings, start_deadline
from spark.split_table import COLUMNS as SPLIT_COLUMNS
from spark.split_table import PatientSplitError, flag, schema_problems, table_rows

JOB = "silver_labels"
CASES_TABLE = f"{NAMESPACE}.cases"
LAB_TABLE = f"{NAMESPACE}.lab_results"
SPLIT_TABLE = f"{NAMESPACE}.patient_split"
OUTPUT_NAMES = tuple(f"{NAMESPACE}.{table}" for table in TABLES)
# The tables that the job reads, in the order of the snapshots of ``InputRead``.
INPUT_NAMES = (CASES_TABLE, LAB_TABLE, SPLIT_TABLE)
CASE_FIELDS = ("caseid", "subjectid", "anestart", "opend", "icu_days")  # every published column of the cases that the label frames read
CASE_TYPES = {column.name: column.type for column in CASE_COLUMNS}
CASES_NEEDED = tuple((name, CASE_TYPES[name]) for name in CASE_FIELDS)
CASES_CHANGED = "cases_schema_changed"
LAB_NEEDED = tuple((column.name, column.type) for column in LAB_COLUMNS)


class LabelsLake(Lake):
    """The Spark steps of a build, on one branch, over the read-only catalogs and the write catalog of the patient split's ``Lake``."""

    def __init__(self, session: Any, client: NessieClient, branch: str, settings: dict[str, str]) -> None:
        super().__init__(session, client, branch, settings)
        self.planned: dict[str, Any] = {}

    def prepare(self, checked: str) -> str:
        """The namespace commit of ``Lake``, whose refusal for a branch that moved is this job's refusal ``branch_moved``."""
        try:
            return super().prepare(checked)
        except PatientSplitError:
            raise SilverSignalsError(BRANCH_MOVED) from None

    def fields_of(self, frame: Any) -> list[tuple[str, str]]:
        return [(field.name, field.dataType.simpleString()) for field in frame.schema.fields]

    def table_columns(self, at: str, name: str) -> list[tuple[str, str]]:
        """The columns of the source table ``name`` at ``at``, which must be there."""
        table = f"{self.catalog(at)}.{name}"
        if not self.session.catalog.tableExists(table):
            raise SilverSignalsError(*fixed_codes(["source_table: 0 tables"]))
        return self.fields_of(self.session.table(table))

    def checked_frame(self, at: str, name: str, needed: tuple[tuple[str, str], ...], code: str = "schema") -> tuple[Any, int | None]:
        """The rows of a source table at ``at``, pinned, with the snapshot that they are read at, after its needed columns are checked to be there with their
        types. A table that differs is refused with the fixed code ``code``."""
        held = dict(self.table_columns(at, name))
        problems = schema_problems([(column, held.get(column, "")) for column, _ in needed], needed)
        if problems:
            raise SilverSignalsError(f"{code}: {FLAG}")
        return self.pinned_frame(at, name)

    def cases(self, at: str) -> tuple[Any, int | None]:
        """``silver.cases`` at ``at``, only when every column that the labels read has its type. A table of another schema (``icu_days`` as a whole number, the
        schema before the double) is refused as ``cases_schema_changed``: the labels read only the table that Silver cases rebuilt and checked."""
        return self.checked_frame(at, CASES_TABLE, CASES_NEEDED, CASES_CHANGED)

    def lab(self, at: str) -> tuple[Any, int | None]:
        return self.checked_frame(at, LAB_TABLE, LAB_NEEDED)

    def split(self, at: str) -> tuple[Any, int | None]:
        problems = schema_problems(self.table_columns(at, SPLIT_TABLE), SPLIT_COLUMNS)
        if problems:
            raise SilverSignalsError(*fixed_codes(problems))
        return self.pinned_frame(at, SPLIT_TABLE)

    def split_problems(self, frame: Any) -> list[str]:
        """The patient split table checked by the split job's own rules: a set is trusted only when this is empty."""
        rows, broken = table_rows(frame.collect())
        return [*([flag("table_row")] if broken else []), *split_rule_problems(rows)]

    def read_input(self, at: str) -> InputRead:
        """The three inputs at ``at``. The checks of who owns a case and of the split come first, and the facts that join a case to a set are read only when
        both passed, so no set is used before it is trusted."""
        cases, cases_snapshot = self.cases(at)
        lab, lab_snapshot = self.lab(at)
        split, split_snapshot = self.split(at)
        snapshots = (cases_snapshot, lab_snapshot, split_snapshot)
        if any(snapshot is None for snapshot in snapshots):
            raise SilverSignalsError(*fixed_codes(["source_no_snapshot: failed"]))
        held = (snapshots[0], snapshots[1], snapshots[2])
        if frames.ownership_flag(cases):
            return InputRead(InputFacts(0, 1, 0, (), 0), held)
        problems = self.split_problems(split)
        if problems:
            return InputRead(InputFacts(0, 0, 0, tuple(problems), 0), held)
        return InputRead(frames.input_facts(cases, split, lab), held)

    def persist(self, table: str, frame: Any) -> Fingerprint:
        """Keep a planned frame on disk for the write and give its fingerprint, which stays inside the run (a digest changes with a held-out row)."""
        self.planned[table] = frame.persist(importlib.import_module("pyspark").StorageLevel.DISK_ONLY)
        return fingerprint_of(self.planned[table])

    def plan_measure(self, at: str) -> MeasurePlan:
        """Plan the measure of ``icu_days`` alone, from the development patients' values only. No label is planned or evaluated here."""
        cases, _ = self.cases(at)
        split, _ = self.split(at)
        rows = frames.measure_rows(cases, split)
        return MeasurePlan(self.persist(MEASURE, frames.measure_frame(self.session, rows)), tuple(rows))

    def plan_labels(self, at: str) -> dict[str, Fingerprint]:
        """Plan the intensive care labels and the kidney injury labels at ``at``, the hash of the write of the measure that was read back with every check
        passing."""
        cases, _ = self.cases(at)
        lab, _ = self.lab(at)
        return {ICU: self.persist(ICU, frames.icu_frame(cases)), KIDNEY: self.persist(KIDNEY, frames.kidney_frame(cases, lab))}

    def read_label_table(self, at: str, table: str, with_facts: bool) -> TableRead | None:
        name = f"{self.catalog(at)}.{NAMESPACE}.{table}"
        if not self.session.catalog.tableExists(name):
            return None
        problems = schema_problems(self.fields_of(self.session.table(name)), LABEL_TABLES[table].columns)
        if problems:
            raise SilverSignalsError(*fixed_codes(problems))
        frame, snapshot = self.pinned_frame(at, f"{NAMESPACE}.{table}")
        held: Fingerprint = fingerprint_of(frame)
        if not with_facts:
            return TableRead(held, snapshot)
        cases, _ = self.cases(at)
        return TableRead(held, snapshot, self.table_facts(table, frame, cases, at))

    def table_facts(self, table: str, frame: Any, cases: Any, at: str) -> TableFacts:
        if table == ICU:
            return frames.icu_facts(frame, cases)
        if table == KIDNEY:
            lab, _ = self.lab(at)
            return frames.kidney_facts(frame, cases, lab)
        split, _ = self.split(at)
        return frames.measure_facts(frame, self.session, cases, split)

    def write_label_table(self, table: str, exists: bool) -> None:
        """Write the planned frame as the whole table, as one commit: create it, or overwrite every row of the table that exists, as the other Silver jobs do.

        A replace of a table that exists stalls in Spark with the Nessie catalog, and a dynamic overwrite of partitions does nothing for an empty input (Iceberg
        1.12.0), so an existing table is overwritten in place by the condition that holds for every row.
        """
        writer = self.planned[table].writeTo(f"{WRITE_CATALOG}.{NAMESPACE}.{table}")
        if exists:
            writer.overwrite(functions().lit(True))
            return
        writer.tableProperty("format-version", "2").create()

    def release(self) -> None:
        for frame in self.planned.values():
            frame.unpersist()
        self.planned = {}

    def write_hash_of(self, checked: str, table: str) -> str | None:
        return self.write_commit(checked, (LABEL_TABLES[table].table_key,))

    def operations(self) -> Operations:
        return Operations(
            self.head,
            self.read_input,
            self.plan_measure,
            self.plan_labels,
            self.read_label_table,
            self.write_label_table,
            self.write_hash_of,
            self.prepare,
            self.release,
        )


def reads_of(outcome: Outcome) -> dict[str, int | None]:
    """The snapshot of each table that a verify read, by its name."""
    return table_reads(INPUT_NAMES, outcome.source.snapshots, NAMESPACE, outcome.tables)


def execute(arguments: Any) -> dict[str, Any]:
    """Run one call. Every local step comes first: the settings, the Nessie client, the deadline and the Spark session. Then the first call to Nessie, which
    creates the branch (build) or finds it (verify), resolves its hash once and builds or checks the tables at that hash."""
    session = None
    try:
        settings = read_settings()
        client = open_client(settings.nessie_uri, settings.nessie_timeout_seconds)
        start_deadline(settings.deadline_seconds, job=JOB)
        session = build_session(JOB, arguments.branch)
        lake = LabelsLake(session, client, arguments.branch, {"nessie_uri": settings.nessie_uri, "warehouse": settings.warehouse, "region": settings.region})
        client.config()
        if arguments.mode == "publish":

            def check_at(at: str, pins: Mapping[Key, int | None]) -> tuple[dict[str, int | None], dict[str, Any]]:
                lake.pin(at, pins)
                return report_of(run_verify(lake.operations(), at), reads_of)

            facts, publication = publish_checked(
                NessiePublisher(client),
                check_at,
                arguments.branch,
                arguments.base,
                OUTPUT_NAMES,
                INPUT_NAMES,
                lake.field_ids,
            )
            identity = {"mode": arguments.mode, "branch": arguments.branch, "base_hash": None, "job": JOB, "tables": list(OUTPUT_NAMES)}
            return {**identity, **facts, "publication": publication}
        building = arguments.mode == "build"
        base = client.create_branch(arguments.branch, arguments.base).hash if building else client.reference(arguments.branch).hash
        outcome = (run_build if building else run_verify)(lake.operations(), base)
        return {
            "mode": arguments.mode,
            "branch": arguments.branch,
            "base_hash": base if building else None,
            "job": JOB,
            "tables": list(OUTPUT_NAMES),
            **outcome.facts(),
        }
    finally:
        if session is not None:
            session.stop()


def main(argv: Sequence[str] | None = None) -> int:
    """The command inside the output boundary: a runner starts this module itself (``python -m spark.jobs.silver_labels``), so the reply ends with the
    one row of the result table that its reader requires (lead rule E9.9), also with no launcher around it (a nested boundary keeps one row)."""
    return run_held(lambda: run(argv, execute, JOB))


if __name__ == "__main__":
    sys.exit(main())

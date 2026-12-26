"""The Silver job for the clinical and laboratory tables: ``silver.cases`` and ``silver.lab_results``, with the measured operation lengths and the score
cutoffs, on a private Nessie branch.

``python -m spark.jobs.silver_cases build --branch <name> [--base <name>] [--pinned-release] --result <path>``
``python -m spark.jobs.silver_cases verify --branch <name> [--pinned-release] --result <path>``
``python -m spark.jobs.silver_cases publish --branch <name> [--base <name>] [--pinned-release] --result <path>``

``build`` creates the branch from ``main`` (or ``--base``) and refuses a branch that exists. It reads ``bronze.clinical_cases``, ``bronze.lab_results`` and
``silver.patient_split`` on that branch. Silver does the standard steps only: it enforces types, keeps a missing value missing, collapses laboratory rows
that are equal in every published value into one row with their count, and checks. It fills nothing and converts no unit. ``subjectid`` stays on every case
row, and the fields that are never features stay in the table, named in its property ``never_feature_columns``.

It also measures the operation lengths (``opend`` minus ``opstart``) of the development patients (training and validation) and sets the score cutoffs from
the median (``spark/silver_cases.py``). Both are saved as tables. Once a branch holds them, a rebuild that would change either fails before it writes.
Every input check and that freeze come before the first write; the checks of the written tables come after the last. A table that already holds the
rows is not written again. A table whose columns or types changed (``icu_days`` from a whole number to a double) is a schema change of this job's own output:
on the private branch the old table is dropped and the new one is made as a new table, never replaced (a replace of an existing table stalls with the Nessie
catalog), and the checks of the written tables (every published value kept, the column types) run before any publication. ``verify`` runs the checks on a
branch and writes nothing.
``publish`` runs ``verify`` at the head of the branch, every read at that hash, and assigns ``--base`` to that commit only when every check passed, each table
was read at the snapshot that the commit holds and the change from the base is within the job's tables; a declared table may be one that the base already holds
(``spark/publication.py``). Every query of the checks of a verify, a publication and the written tables of a build reads each table through a pin, the snapshot
that the checked commit's inventory holds for it, and the result's snapshot IDs are those pins.

A ``silver.cases`` table of the legacy schema (``icu_days`` as a whole number, before the double) is never repaired in place and ``verify`` refuses it with the
fixed code ``cases_schema_legacy: failed``. Its rebuild needs this order, and the caller owns each step: (1) tag the base hash that holds the legacy table, so
that its old schema and snapshot stay readable through the tag after the publication; (2) ``build`` on a new branch from that base, which drops the legacy
table on that branch and makes the new one; (3) ``publish`` the new branch, which runs ``verify`` first. A ``build`` on a branch that exists is refused, so a
rebuild always needs a new branch name.

The test set is sealed, and the clinical table holds the outcome columns: a message is a code and a flag (``key_null: failed``) and never a count,
and the result holds hashes, snapshot IDs, the checks that ran, one pass flag for each of the four tables and measures of the development patients (the
cutoffs), never a case, a patient, a count over all cases or a field that says whether a table was written.
The result is one file at ``--result`` (an absolute path that must not exist, ``spark/result_file.py``). A refusal writes the file too, with one diagnostic for
each code and no count, and a bad call writes none.
Settings come from the environment: ``NESSIE_URI``, ``WAREHOUSE_LOCATION``, ``AWS_REGION`` for an s3 warehouse, ``NESSIE_TIMEOUT_SECONDS`` and
``JOB_DEADLINE_SECONDS``.
"""

from __future__ import annotations

import argparse
import re
import sys
from collections.abc import Mapping, Sequence
from typing import Any

from scripts.held_output import run_held
from scripts.stack.nessie import NessieClient, NessieError
from spark.publication import Key, NessiePublisher, commit_snapshots, key_of, publish_checked
from spark.session import build_session, pinned_relation, schema_field_ids, select_all
from spark.settings import CATALOG
from spark.silver_cases import (
    CASE_COLUMNS,
    CASES_TABLE,
    CUTOFFS_TABLE,
    LAB_COLUMNS,
    LAB_TABLE,
    MEASURE_TABLE,
    NEVER_FEATURE_COLUMNS,
    NEVER_FEATURE_PROPERTY,
    OWNERSHIP_PROBLEM,
    SOURCE_SCHEMAS,
    CutoffRow,
    MeasureRow,
    SilverCasesError,
    cutoff_table_rows,
    flag,
    measure_table_rows,
    same_rows,
    source_schema_problems,
    split_rule_problems,
)
from spark.silver_cases_run import JOB, Outcome, result_document, run, run_build, run_verify, start_deadline
from spark.silver_cases_sql import (
    BRONZE_CASES_SOURCE,
    BRONZE_LAB_SOURCE,
    CASES_SOURCE,
    CUTOFFS_SOURCE,
    LAB_SOURCE,
    MEASURE_SOURCE,
    SPLIT_SOURCE,
    case_duplicates_query,
    case_facts_query,
    case_key_query,
    case_output_query,
    cases_query,
    count_query,
    decode_case_facts,
    decode_lab_facts,
    development_lengths_query,
    lab_facts_query,
    lab_output_queries,
    lab_pinned_query,
    lab_query,
    lab_scope,
    lab_source_empty_query,
    lab_unmatched_query,
    outcome_facts_query,
    outcome_output_query,
    ownership_query,
    sealed_lab_form_query,
    sealed_lab_output_query,
    sealed_outcome_output_query,
    sealed_outcome_query,
    silver_lab_orphans_query,
    split_facts_queries,
    values_query,
)
from spark.split_cli import open_client, read_settings
from spark.split_table import BRANCH_MOVED, table_rows

MEASURE_COLUMNS = (("statistic", "string"), ("unit", "string"), ("value", "bigint"))
CUTOFF_COLUMNS = (
    ("cutoff", "string"),
    ("anchor", "string"),
    ("elapsed_seconds", "bigint"),
    ("basis", "string"),
    ("rule_version", "string"),
    ("development_cases", "bigint"),
    ("median_length_seconds", "bigint"),
)
NEVER_FEATURE_VALUE = ",".join(NEVER_FEATURE_COLUMNS)
READ_TABLES = (*SOURCE_SCHEMAS, CASES_TABLE, LAB_TABLE, MEASURE_TABLE, CUTOFFS_TABLE)
OUTPUT_NAMES = (CASES_TABLE, LAB_TABLE, MEASURE_TABLE, CUTOFFS_TABLE)
LEGACY_ICU_DAYS = "bigint"
# A table of the lake as a query names it: ``lake.<namespace>.<table>``.
LAKE_TABLE = re.compile(rf"(?<![\w.`]){CATALOG}\.[a-z0-9_]+\.[a-z0-9_]+(?![\w.`])")


class Lake:
    """The Spark steps of a build or a verify, on one branch, through the catalog of the branch (``lake``).

    A lake that reads a commit (made ``at`` a hash, or pinned by a build after its writes) reads each table of its checks through a pin: the snapshot that the
    commit's inventory holds for it, taken once. ``reads`` holds the pin that its reads used for each table, which the result and a publication report.
    """

    def __init__(self, session: Any, client: NessieClient, branch: str, at: str | None = None) -> None:
        self.session = session
        self.client = client
        self.branch = branch
        self.pinned_hash = at
        self.pins: Mapping[Key, int | None] | None = None
        self.reads: dict[str, int | None] = {}

    def pin(self, at: str, pins: Mapping[Key, int | None]) -> None:
        """Pin every later read to ``pins``, the snapshot of each table that the commit ``at`` holds."""
        self.pinned_hash, self.pins, self.reads = at, pins, {}

    def pin_written(self) -> None:
        """Pin the checks of a build's written tables to the commit that holds its writes: the head of the branch, which only the build moves."""
        head = self.client.reference(self.branch).hash
        self.pin(head, commit_snapshots(self.client, self.branch, head))

    def pinned_table(self, at: str, source: str) -> str:
        """The relation that a read asks for the table ``source`` at the pinned commit ``at``, which ``reads`` records. A lake made at a hash takes its pins
        from that commit's inventory before its first read. A table that the inventory does not hold is never read."""
        if self.pins is None:
            self.pins = commit_snapshots(self.client, self.branch, at)
        name = source.removeprefix(f"{CATALOG}.")
        key = key_of(name)
        if key not in self.pins:
            raise NessieError("the inventory of the commit does not hold a table that the checks read")
        self.reads[name] = self.pins[key]
        return pinned_relation(source, self.pins[key])

    def query(self, text: str) -> Any:
        """Run a query of the checks. On a lake that reads a commit, every table of the lake that it names is read through its pin."""
        at = self.pinned_hash
        return self.session.sql(text if at is None else LAKE_TABLE.sub(lambda found: self.pinned_table(at, found[0]), text))

    def frame(self, source: str) -> Any:
        """Every row of the table ``source``, as the checks read it."""
        return self.session.table(source) if self.pinned_hash is None else self.query(select_all(source))

    def count(self, query: str) -> int:
        return int(self.query(query).collect()[0]["n"])

    def exists(self, source: str) -> bool:
        return bool(self.session.catalog.tableExists(source))

    def columns(self, source: str) -> list[tuple[str, str]] | None:
        if not self.exists(source):
            return None
        return [(field.name, field.dataType.simpleString()) for field in self.session.table(source).schema.fields]

    def check_sources(self) -> None:
        """Refuse a missing source table and a source table whose columns or types are not the ones Bronze and the split write, before any other read."""
        found = {table: self.columns(f"{CATALOG}.{table}") for table in SOURCE_SCHEMAS}
        problems = source_schema_problems(found)
        if problems:
            raise SilverCasesError(*problems)

    def bronze_lab_scope(self, *, development: bool, strict: bool = False) -> str:
        return lab_scope(BRONZE_LAB_SOURCE, BRONZE_CASES_SOURCE, SPLIT_SOURCE, development=development, lab_text=True, strict=strict)

    def silver_lab_scope(self, *, development: bool) -> str:
        return lab_scope(LAB_SOURCE, BRONZE_CASES_SOURCE, SPLIT_SOURCE, development=development, lab_text=False, strict=True)

    def ownership_problems(self) -> list[str]:
        """The one code of an ambiguous Bronze owner, or none. It runs before any aggregate that joins a case to its patient."""
        return [OWNERSHIP_PROBLEM] if self.count(ownership_query(BRONZE_CASES_SOURCE)) else []

    def split_problems(self) -> list[str]:
        """The patient split table checked by the split job's own rules: a development patient's set is only trusted when this is empty."""
        rows, broken = table_rows(self.frame(SPLIT_SOURCE).collect())
        return [*([flag("table_row")] if broken else []), *split_rule_problems(rows, pinned=False)]

    def input_facts(self) -> dict[str, object]:
        """The counts over the inputs. The outcome columns are counted for development patients only; for the others one flag (0 or 1) says whether any value
        is not in its published form."""
        case_row = self.query(case_facts_query(BRONZE_CASES_SOURCE)).collect()[0].asDict()
        case_row |= self.query(outcome_facts_query(BRONZE_CASES_SOURCE, SPLIT_SOURCE)).collect()[0].asDict()
        lab_row = self.query(lab_facts_query(self.bronze_lab_scope(development=True))).collect()[0].asDict()
        lab_row["lab_rows_without_case"] = self.count(lab_unmatched_query(BRONZE_LAB_SOURCE, BRONZE_CASES_SOURCE))
        lab_row["lab_source_empty"] = self.count(lab_source_empty_query(BRONZE_LAB_SOURCE))
        without_one, patients = split_facts_queries(BRONZE_CASES_SOURCE, SPLIT_SOURCE)
        split = {"cases_without_one_split_row": self.count(without_one), "split_patients_without_case": self.count(patients)}
        sealed = {
            "sealed_outcome_form_bad": self.count(sealed_outcome_query(BRONZE_CASES_SOURCE, SPLIT_SOURCE)),
            "sealed_lab_form_bad": self.count(sealed_lab_form_query(self.bronze_lab_scope(development=False))),
            "lab_pinned_mismatch": self.count(lab_pinned_query(BRONZE_LAB_SOURCE)),
        }
        return {**decode_case_facts(case_row), **decode_lab_facts(lab_row), **split, **sealed}

    def development_lengths(self) -> list[int]:
        rows = self.query(development_lengths_query(BRONZE_CASES_SOURCE, SPLIT_SOURCE)).collect()
        return [int(row["length_seconds"]) for row in rows if row["length_seconds"] is not None]

    def properties(self, source: str) -> dict[str, str]:
        return {row["key"]: row["value"] for row in self.session.sql(f"SHOW TBLPROPERTIES {source}").collect()}

    def write_frame(self, frame: Any, source: str, properties: dict[str, str]) -> bool:
        """Write the rows of ``frame`` to the table ``source``. True when the table changed: it was made, its rows differ or its properties differ.

        A table that holds exactly the rows (same columns and types, no row of one missing from the other) is left as it is. A table with the same columns
        is overwritten in place, because a replace of an existing table stalls in Spark with the Nessie catalog. A table with other columns or types is a schema
        change of this job's own output (``icu_days`` from a whole number to a double): the job runs on a private branch that it just made, so the old table is
        dropped there (the base keeps it until a publication, after the checks of the written tables) and the new table is made as a new one. No write
        replaces a table that exists. One partition gives one data file.
        """
        held = self.session.table(source) if self.exists(source) else None
        same_columns = held is not None and held.dtypes == frame.dtypes
        if held is not None and same_columns:
            if held.exceptAll(frame).limit(1).count() == 0 and frame.exceptAll(held).limit(1).count() == 0:
                return self.set_properties(source, properties)
            frame.coalesce(1).writeTo(source).overwritePartitions()
            self.set_properties(source, properties)
            return True
        if held is not None:
            self.session.sql(f"DROP TABLE {source}")
        writer = frame.coalesce(1).writeTo(source).tableProperty("format-version", "2")
        for key, value in properties.items():
            writer = writer.tableProperty(key, value)
        writer.create()
        return True

    def set_properties(self, source: str, wanted: dict[str, str]) -> bool:
        """Set a property that the table does not hold yet, as one commit. True when it changed."""
        held = self.properties(source)
        changes = {key: value for key, value in wanted.items() if held.get(key) != value}
        if changes:
            pairs = ", ".join(f"'{key}' = '{value}'" for key, value in changes.items())
            self.session.sql(f"ALTER TABLE {source} SET TBLPROPERTIES ({pairs})")
        return bool(changes)

    def write_cases(self) -> bool:
        self.session.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.silver")
        return self.write_frame(self.session.sql(cases_query(BRONZE_CASES_SOURCE)), CASES_SOURCE, {NEVER_FEATURE_PROPERTY: NEVER_FEATURE_VALUE})

    def write_lab(self) -> bool:
        return self.write_frame(self.session.sql(lab_query(BRONZE_LAB_SOURCE)), LAB_SOURCE, {})

    def read_rows(self, source: str, expected: Sequence[tuple[str, str]]) -> list[Any] | None:
        fields = self.columns(source)
        if fields is None:
            return None
        if fields != list(expected):
            raise SilverCasesError(flag("inherited_schema"))
        return list(self.frame(source).collect())

    def existing_rules(self) -> tuple[list[MeasureRow] | None, list[CutoffRow] | None]:
        measure = self.read_rows(MEASURE_SOURCE, MEASURE_COLUMNS)
        cutoffs = self.read_rows(CUTOFFS_SOURCE, CUTOFF_COLUMNS)
        measure_rows, broken_measure = (None, 0) if measure is None else measure_table_rows(measure)
        cutoff_rows, broken_cutoffs = (None, 0) if cutoffs is None else cutoff_table_rows(cutoffs)
        if broken_measure or broken_cutoffs:
            raise SilverCasesError(flag("inherited_row"))
        return measure_rows, cutoff_rows

    def write_values(self, source: str, columns: Sequence[tuple[str, str]], rows: Sequence[Sequence[object]]) -> bool:
        """Write literal rows as a table. The values reach Spark as one ``VALUES`` text, built in the JVM, after each value was checked."""
        frame = self.session.sql(values_query(rows)).toDF(*(name for name, _ in columns))
        return self.write_frame(frame, source, {})

    def write_rules(self, measure: list[MeasureRow], cutoffs: list[CutoffRow]) -> bool:
        held_measure, held_cutoffs = self.existing_rules()
        changed = False
        if held_measure is None or not same_rows(held_measure, measure):
            changed |= self.write_values(MEASURE_SOURCE, MEASURE_COLUMNS, [(row.statistic, row.unit, row.value) for row in measure])
        if held_cutoffs is None or not same_rows(held_cutoffs, cutoffs):
            rows = [
                (row.cutoff, row.anchor, row.elapsed_seconds, row.basis, row.rule_version, row.development_cases, row.median_length_seconds) for row in cutoffs
            ]
            changed |= self.write_values(CUTOFFS_SOURCE, CUTOFF_COLUMNS, rows)
        return changed

    def cases_schema_legacy(self) -> bool:
        """Whether ``silver.cases`` is exactly the schema before the double: the columns of the rules with ``icu_days`` as a whole number."""
        return self.columns(CASES_SOURCE) == [(column.name, LEGACY_ICU_DAYS if column.name == "icu_days" else column.type) for column in CASE_COLUMNS]

    def output_schema_tables_wrong(self) -> int:
        """How many of the two written tables have other columns or types than the rules give, or are not there."""
        wanted = {CASES_SOURCE: [(column.name, column.type) for column in CASE_COLUMNS], LAB_SOURCE: [(column.name, column.type) for column in LAB_COLUMNS]}
        return sum(1 for table, fields in wanted.items() if self.columns(table) != fields)

    def output_facts(self) -> dict[str, object]:
        bronze_lab, silver_lab = self.bronze_lab_scope(development=True, strict=True), self.silver_lab_scope(development=True)
        differences, duplicates, gaps, copies = lab_output_queries(bronze_lab, silver_lab)
        held_out = sealed_lab_output_query(self.bronze_lab_scope(development=False, strict=True), self.silver_lab_scope(development=False))
        marked = self.properties(CASES_SOURCE).get(NEVER_FEATURE_PROPERTY) == NEVER_FEATURE_VALUE
        return {
            "case_rows": self.count(count_query(CASES_SOURCE)),
            "bronze_case_rows": self.count(count_query(BRONZE_CASES_SOURCE)),
            "case_value_differences": self.count(case_output_query(BRONZE_CASES_SOURCE, CASES_SOURCE))
            + self.count(outcome_output_query(BRONZE_CASES_SOURCE, CASES_SOURCE, SPLIT_SOURCE)),
            "case_key_differences": self.count(case_key_query(BRONZE_CASES_SOURCE, CASES_SOURCE)),
            "sealed_outcome_differs": self.count(sealed_outcome_output_query(BRONZE_CASES_SOURCE, CASES_SOURCE, SPLIT_SOURCE)),
            "case_key_duplicates": self.count(case_duplicates_query(CASES_SOURCE)),
            "lab_rows": self.count(count_query(silver_lab)),
            "lab_copies": self.count(copies),
            "bronze_lab_rows": self.count(count_query(bronze_lab)),
            "lab_value_differences": self.count(differences),
            "lab_key_duplicates": self.count(duplicates),
            "lab_occurrence_gaps": self.count(gaps),
            "silver_lab_orphans": self.count(silver_lab_orphans_query(LAB_SOURCE, BRONZE_CASES_SOURCE)),
            "sealed_lab_differs": self.count(held_out),
            "never_feature_marking_wrong": 0 if marked else 1,
        }

    def snapshot_ids(self) -> dict[str, int | None]:
        """The pin that the checks' reads used for each table that they read, or ``None`` for a table with no snapshot."""
        return {table: self.reads.get(table) for table in READ_TABLES}


def execute(arguments: argparse.Namespace) -> dict[str, Any]:
    """Run one call: the settings, the Nessie client and the deadline come first.

    A verify resolves the branch hash, opens its Spark session pinned to it, reads each table at the snapshot that its inventory holds, carries the hash in its
    result and fails with ``branch_moved`` when the branch head is another one at the end. A build creates the branch from the base and writes on it, so its
    session is not pinned: only this job moves a branch that it just made. After its writes it pins the checks of the written tables to the head, and it fails
    with ``branch_moved`` when the head is another one at the end.
    """
    session = None
    try:
        settings = read_settings()
        client = open_client(settings.nessie_uri, settings.nessie_timeout_seconds)
        start_deadline(settings.deadline_seconds)
        client.config()
        if arguments.mode == "publish":

            def check_at(at: str, pins: Mapping[Key, int | None]) -> tuple[dict[str, int | None], Outcome]:
                nonlocal session
                session = build_session(JOB, arguments.branch, at)
                lake = Lake(session, client, arguments.branch, at)
                lake.check_sources()
                lake.pin(at, pins)
                outcome = run_verify(lake, pinned=arguments.pinned_release)
                return dict(lake.reads), outcome

            verified, publication = publish_checked(
                NessiePublisher(client),
                check_at,
                arguments.branch,
                arguments.base,
                OUTPUT_NAMES,
                tuple(SOURCE_SCHEMAS),
                lambda _at, name, snapshot: schema_field_ids(session, f"{CATALOG}.{name}", snapshot),
            )
            return {**result_document(arguments, None, publication["published_hash"], verified), "publication": publication}
        building = arguments.mode == "build"
        pinned = None if building else client.reference(arguments.branch).hash
        session = build_session(JOB, arguments.branch, pinned)
        lake = Lake(session, client, arguments.branch, pinned)
        base = client.create_branch(arguments.branch, arguments.base).hash if building else None
        lake.check_sources()
        outcome = (run_build if building else run_verify)(lake, pinned=arguments.pinned_release)
        head = client.reference(arguments.branch).hash
        if lake.pinned_hash is not None and head != lake.pinned_hash:
            raise SilverCasesError(BRANCH_MOVED)
        return result_document(arguments, base, head, outcome)
    finally:
        if session is not None:
            session.stop()


def main(argv: Sequence[str] | None = None) -> int:
    """The command inside the output boundary: a runner starts this module itself (``python -m spark.jobs.silver_cases``), so the reply ends with the
    one row of the result table that its reader requires (lead rule E9.9), also with no launcher around it (a nested boundary keeps one row)."""
    return run_held(lambda: run(argv, execute))


if __name__ == "__main__":
    sys.exit(main())

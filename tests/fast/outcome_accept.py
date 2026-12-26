"""The pass or fail rules that the end-to-end runs of the outcome runners share, as plain functions on a job's output.

Nothing here imports Spark or Docker. The eight runners (``OUTCOME_RUNNERS``) stay untracked, so each rule that decides from a job's output lives here,
where ``tests/fast/test_outcome_acceptance.py`` tests it.

A runner reads one file with a closed schema and never a line of a job's streams. ``read_result_file`` reads the file, and ``bronze_problem``,
``split_problem`` and ``cases_problem`` judge it: exactly the fields that the job writes at every level, Boolean flags, whole-number snapshot IDs, the job,
the command or mode and the branch that the runner asked for, and the exit status. The clinical and laboratory tables hold the outcome columns and the
creatinine results, so a result holds no count, digest or field that says whether a table was written. A write is read from the base hash and the branch
hash, an equality with the loaded table from the checks that compare them, and a rebuild after the source moved from the snapshot IDs, which the runner also
compares with Nessie's own (``snapshots_are``).
"""

from __future__ import annotations

import ast
import json
import os
import re
import stat
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from spark.bronze_clinical_lab_cli import CHECKS_FAILED, EXIT_CODES
from spark.bronze_clinical_lab_run import CHECK_NAMES, CHECKS_PASSED
from spark.jobs.silver_cases import READ_TABLES

RESULT_NAME = "result.json"
PART_NAME = f"{RESULT_NAME}.part"
RESULT_LIMIT_BYTES = 1_000_000
NOT_ALLOWED = "the result is not a plain file of a size that is allowed"
NOT_WHOLE = "the result file is not one whole JSON document"
BRONZE_JOB = "bronze_clinical_lab"
BRONZE_COMMANDS = ("write", "verify")
BRONZE_TABLES = {
    "clinical_cases": ("clinical", "raw_records.clinical_data", "bronze.clinical_cases"),
    "lab_results": ("lab", "raw_records.lab_data", "bronze.lab_results"),
}
EQUALITY_CHECKS = ("row count", "no value changed", "key unique", "key not null")
REMOVED_FIELDS = ("outcome", "written", "patients", "counts", "rows", "source_rows", "keys_digest", "rows_digest", "digest", "checksum")
REMOVED_TOP_LEVEL = ("cases",)
CODE = re.compile(r"[a-z][a-z_]*")
HASH = re.compile(r"[0-9a-f]{64}")
# The exit status of a refusal of the patient split and the Silver cases jobs: a setting is 2, an unmapped error is 70 and any other code is 1.
SEALED_EXIT = {"settings": 2, "internal_error": 70}

Spec = Any


def is_hash(value: Any) -> bool:
    return isinstance(value, str) and HASH.fullmatch(value) is not None


def named(value: Any) -> bool:
    return isinstance(value, str) and bool(value)


def snapshot(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def fits(value: Any, spec: Spec) -> bool:
    """Whether ``value`` has exactly the form of ``spec``.

    A dict spec is closed: the value is a dict with exactly its keys, each of the form of its spec. A list spec of one item holds any number of items of that
    form. A tuple spec is a list of alternatives. A frozenset is a list of allowed text values. ``str``, ``int`` and ``bool`` are exact types (a bool is not a
    number, a float is not a whole number), ``None`` is none, a text is that text, and a function is a rule."""
    if isinstance(spec, dict):
        return isinstance(value, dict) and set(value) == set(spec) and all(fits(value[key], item) for key, item in spec.items())
    if isinstance(spec, list):
        return isinstance(value, list) and all(fits(item, spec[0]) for item in value)
    if isinstance(spec, tuple):
        return any(fits(value, item) for item in spec)
    if isinstance(spec, frozenset):
        return isinstance(value, str) and value in spec
    if spec is None:
        return value is None
    if isinstance(spec, str):
        return isinstance(value, str) and value == spec
    if spec in (str, int, bool):
        return type(value) is spec
    return bool(spec(value))


def pairs_without_repeat(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    names = [name for name, _ in pairs]
    if len(set(names)) != len(names):
        raise ValueError("a key is repeated")
    return dict(pairs)


def read_result_file(folder: Path) -> tuple[dict[str, Any] | None, str | None]:
    """The one result file that a job left in its fresh result folder, and why it is refused as a fixed text that holds nothing of it, or ``None``.

    A folder with no file is no result and no problem (a bad call and a job that the watchdog stopped write none); the caller decides whether one was due. A
    folder that holds only the part file is the same: a job that was killed after it reserved its result and before it linked it. A folder that holds anything
    else than ``result.json`` is refused (the result with its part file too: a cleanup that failed after the link), as is a file that is not a plain file of at
    most ``RESULT_LIMIT_BYTES``, is not text, is not one JSON document with no key written twice, or is not an object."""
    names = sorted(os.listdir(folder))
    if not names or names == [PART_NAME]:
        return None, None
    if names != [RESULT_NAME]:
        return None, "the result folder holds a file other than the result"
    path = folder / RESULT_NAME
    try:
        info = os.lstat(path)
        if not stat.S_ISREG(info.st_mode) or info.st_size > RESULT_LIMIT_BYTES:
            return None, NOT_ALLOWED
        with open(path, "rb") as handle:
            content = handle.read(RESULT_LIMIT_BYTES + 1)
    except OSError:
        return None, NOT_WHOLE
    return result_document(content)


def result_document(content: bytes) -> tuple[dict[str, Any] | None, str | None]:
    """The one document of a result file's bytes, and why it is refused as a fixed text that holds nothing of it, or ``None``."""
    if len(content) > RESULT_LIMIT_BYTES:
        return None, NOT_ALLOWED
    try:
        document = json.loads(content.decode("utf-8"), object_pairs_hook=pairs_without_repeat)
    except ValueError, RecursionError:
        return None, NOT_WHOLE
    if not isinstance(document, dict):
        return None, "the result is not one document"
    return document, None


def read_result_text(text: str) -> tuple[dict[str, Any] | None, str | None]:
    """``read_result_file`` for a result that was read over a connection as ``text``, so that nothing of it is written to disk before it is judged. No text is
    no result and no problem."""
    if not text:
        return None, None
    return result_document(text.encode("utf-8", errors="surrogateescape"))


def diagnostics_are(document: Mapping[str, Any], wanted: Sequence[str]) -> bool:
    items = document.get("diagnostics")
    return isinstance(items, list) and all(fits(item, {"code": str}) for item in items) and [item["code"] for item in items] == list(wanted)


def codes_are(document: Mapping[str, Any], wanted: Sequence[str]) -> bool:
    """Whether the codes of the diagnostics of a result are exactly the wanted ones, in order, each one a code and nothing else."""
    return diagnostics_are(document, wanted)


# --- Bronze clinical and laboratory

TABLE_SPEC: Spec = {
    "source_table": str,
    "bronze_table": str,
    "source_snapshot_id": (int, None),
    "bronze_snapshot_id": (int, None),
    "passed": bool,
    "checks": [{"name": frozenset(CHECK_NAMES), "passed": bool}],
}
RUN_SPEC: Spec = {
    "job": BRONZE_JOB,
    "command": str,
    "branch": str,
    "branch_hash": is_hash,
    "default_branch": named,
    "source_hash": is_hash,
    "passed": bool,
    "tables": {"clinical_cases": TABLE_SPEC, "lab_results": TABLE_SPEC},
    "diagnostics": [{"code": str}],
}
REFUSAL_SPEC: Spec = {"job": BRONZE_JOB, "command": str, "branch": str, "passed": bool, "diagnostics": [{"code": frozenset(EXIT_CODES)}]}


def sealed_table(table: Mapping[str, Any]) -> bool:
    """Whether a table of a Bronze result has exactly the fields that the job writes: the snapshot IDs, the flag and checks of a name and a flag, and no
    count, no digest, no metadata path and no check detail."""
    return fits(dict(table), TABLE_SPEC) and bool(table["checks"])


def passed_checks(table: Mapping[str, Any]) -> set[str]:
    return {check["name"] for check in table.get("checks") or [] if isinstance(check, Mapping) and check.get("passed") is True}


def table_problem(name: str, table: Mapping[str, Any]) -> str | None:
    kind, source_table, bronze_table = BRONZE_TABLES[name]
    names = [check["name"] for check in table["checks"]]
    if table["source_table"] != source_table or table["bronze_table"] != bronze_table:
        return "a table of the result is not the one that the job checks"
    if len(set(names)) != len(names) or not names:
        return "a check of a table is repeated or the table has none"
    if table["passed"] != all(check["passed"] for check in table["checks"]):
        return "the flag of a table does not agree with its checks"
    if table["passed"] and names != list(CHECKS_PASSED[kind]):
        return "a passed table does not hold exactly the checks of its kind"
    return None


def bronze_problem(document: Any, command: str, branch: str, exit_code: int) -> str | None:
    """Why a Bronze result file is not the closed schema of the job's result for this command and branch, as a fixed text that holds no value of it, or
    ``None``.

    There are two forms, both closed. A run (it holds ``tables``) holds the hashes, both tables and one diagnostic list that is empty when every table
    passed (exit 0) and is ``checks_failed`` when one did not (exit 1). A refusal holds the job, the command, the branch, ``passed`` false and one code
    of the closed list, with that code's exit status. The command and the branch are exactly the ones that the runner asked for."""
    if not isinstance(document, dict):
        return "the result is not one document"
    if command not in BRONZE_COMMANDS or document.get("command") != command or document.get("branch") != branch:
        return "a fixed value at the top of the result is not the expected one"
    if "tables" not in document:
        if not fits(document, REFUSAL_SPEC) or document["passed"] is not False:
            return "a refusal is not the closed schema"
        code = document["diagnostics"][0]["code"] if len(document["diagnostics"]) == 1 else None
        if code is None or EXIT_CODES[code] != exit_code:
            return "a refusal does not hold exactly one code that agrees with the exit status"
        return None
    if not fits(document, RUN_SPEC):
        return "the result is not the closed schema"
    for name, table in document["tables"].items():
        problem = table_problem(name, table)
        if problem is not None:
            return problem
    every = all(table["passed"] for table in document["tables"].values())
    if document["passed"] != every:
        return "the flag of the result does not agree with its tables"
    wanted = [] if every else [CHECKS_FAILED]
    if [item["code"] for item in document["diagnostics"]] != wanted or exit_code != (0 if every else 1):
        return "the diagnostics of the result do not agree with its flags and the exit status"
    return None


def equals_loaded(table: Mapping[str, Any]) -> bool:
    """Whether a table equals the loaded table: it is sealed, it passed, both snapshot IDs are named and the checks of the row count, the values, the key
    and its null check passed. The value check compares both tables as multisets, in both directions. It holds for the clinical and the laboratory
    table."""
    return (
        sealed_table(table)
        and table["passed"] is True
        and snapshot(table["source_snapshot_id"])
        and snapshot(table["bronze_snapshot_id"])
        and set(EQUALITY_CHECKS) <= passed_checks(table)
    )


def snapshots_are(table: Mapping[str, Any], source: int | None, bronze: int | None) -> bool:
    """Whether the snapshot IDs that a table reports are the ones that Nessie holds for the loaded table at the source hash and for the Bronze table on the
    branch. A missing ID (None) or a Boolean is never equal."""
    return (
        snapshot(source)
        and snapshot(bronze)
        and table.get("source_snapshot_id") == source
        and table.get("bronze_snapshot_id") == bronze
        and snapshot(table.get("source_snapshot_id"))
        and snapshot(table.get("bronze_snapshot_id"))
    )


def same_source(first: Mapping[str, Any], again: Mapping[str, Any]) -> bool:
    """Whether a second write read the same loaded table as the first and equals it."""
    return equals_loaded(first) and equals_loaded(again) and first["source_snapshot_id"] == again["source_snapshot_id"]


def moved(before: Mapping[str, Any], after: Mapping[str, Any]) -> bool:
    """Whether a write after the loaded table moved read a new source snapshot, wrote a new Bronze snapshot and equals the moved table."""
    return (
        equals_loaded(before)
        and equals_loaded(after)
        and after["source_snapshot_id"] != before["source_snapshot_id"]
        and after["bronze_snapshot_id"] != before["bronze_snapshot_id"]
    )


# --- Patient split and Silver cases


CASES_SNAPSHOT_TABLES = tuple(READ_TABLES)


def snapshot_map(value: Any) -> bool:
    """Whether a map of snapshot IDs holds exactly the seven tables that the Silver cases job reads, each a whole number (never ``None`` or a Boolean)."""
    return isinstance(value, dict) and set(value) == set(CASES_SNAPSHOT_TABLES) and all(snapshot(item) for item in value.values())


SPLIT_JOB, CASES_JOB = "patient_split", "silver_cases"
MODES = frozenset({"build", "verify"})
SPLIT_SPEC: Spec = {
    "mode": MODES,
    "branch": str,
    "base_hash": (is_hash, None),
    "pinned_release": bool,
    "table": "silver.patient_split",
    "source_table": "bronze.clinical_cases",
    "checked_hash": is_hash,
    "write_hash": (is_hash, None),
    "branch_hash": is_hash,
    "snapshot_id": snapshot,
    "source_snapshot_id": snapshot,
    "rule_version": named,
    "passed": {"patient_split": bool},
    "checks_run": [str],
    "fixed_sample_cases_checked": (int, None),
    "diagnostics": [],
}
CASES_TABLES = ("cases", "lab", "operation_length_measure", "score_cutoffs")
CASES_SPEC: Spec = {
    "mode": MODES,
    "branch": str,
    "base_hash": (is_hash, None),
    "branch_hash": is_hash,
    "pinned_release": bool,
    "checks_run": [str],
    "passed": dict.fromkeys(CASES_TABLES, bool),
    "development_lab_rows": int,
    "development_lab_copies": int,
    "development_cases": int,
    "snapshot_ids": snapshot_map,
    "measure": [{"statistic": str, "unit": str, "value": int}],
    "cutoffs": [
        {
            "cutoff": str,
            "anchor": str,
            "elapsed_seconds": (int, None),
            "basis": str,
            "rule_version": str,
            "development_cases": int,
            "median_length_seconds": int,
        }
    ],
    "diagnostics": [],
}
SEALED_REFUSAL_SPEC: Spec = {"mode": MODES, "branch": str, "job": str, "diagnostics": [{"code": CODE.fullmatch}]}


def sealed_problem(document: Any, spec: Spec, job: str, mode: str, branch: str, exit_code: int) -> str | None:
    """Why a result file of the patient split or the Silver cases job is not the closed schema of the job's result, as a fixed text, or ``None``.

    A clean result holds the facts of the job and no diagnostic (exit 0), and every pass flag is true. A refusal holds the mode, the branch, the job and one
    diagnostic for each code, each exactly a code and no count, with exit 70 for ``internal_error``, 2 for ``settings`` and 1 for the others. The mode and the
    branch are exactly the ones that the runner asked for."""
    if not isinstance(document, dict):
        return "the result is not one document"
    if document.get("mode") != mode or document.get("branch") != branch:
        return "a fixed value at the top of the result is not the expected one"
    if document.get("diagnostics"):
        if not fits(document, SEALED_REFUSAL_SPEC) or document["job"] != job:
            return "a refusal is not the closed schema"
        wanted = {SEALED_EXIT.get(item["code"], 1) for item in document["diagnostics"]}
        return None if wanted == {exit_code} else "the codes of a refusal do not agree with the exit status"
    if not fits(document, spec):
        return "the result is not the closed schema"
    if exit_code != 0:
        return "a clean result does not agree with the exit status"
    flags = document["passed"]
    return None if all(value is True for value in flags.values()) else "a pass flag of a clean result is not true"


def split_problem(document: Any, mode: str, branch: str, exit_code: int) -> str | None:
    return sealed_problem(document, SPLIT_SPEC, SPLIT_JOB, mode, branch, exit_code)


def cases_problem(document: Any, mode: str, branch: str, exit_code: int) -> str | None:
    return sealed_problem(document, CASES_SPEC, CASES_JOB, mode, branch, exit_code)


def wrote(result: Mapping[str, Any]) -> bool:
    """Whether a build moved its branch off the base: it names both hashes and they differ."""
    base, branch = result.get("base_hash"), result.get("branch_hash")
    return is_hash(base) and is_hash(branch) and base != branch


def kept_at_base(result: Mapping[str, Any]) -> bool:
    """Whether a build wrote nothing: the branch is at the base hash."""
    base, branch = result.get("base_hash"), result.get("branch_hash")
    return is_hash(base) and is_hash(branch) and base == branch


def all_passed(result: Mapping[str, Any], tables: Sequence[str]) -> bool:
    """Whether the result has one pass flag for each of ``tables``, each the Boolean true, and no other."""
    flags = result.get("passed")
    return isinstance(flags, Mapping) and set(flags) == set(tables) and all(flags[table] is True for table in tables)


def keys_of(value: Any) -> set[str]:
    if isinstance(value, Mapping):
        return {str(key) for key in value} | {name for item in value.values() for name in keys_of(item)}
    if isinstance(value, list | tuple):
        return {name for item in value for name in keys_of(item)}
    return set()


def no_removed_fields(result: Mapping[str, Any]) -> bool:
    """Whether the result holds none of the fields that a held-out outcome could change: no outcome, no written flag, no count and no digest at any depth, and
    no count of all cases at the top (``cases`` is also the name of a table in the pass flags)."""
    return not keys_of(result) & set(REMOVED_FIELDS) and not set(result) & set(REMOVED_TOP_LEVEL)


# --- The untracked runners

STREAMS = r"(?:out|err|output|stdout|stderr)"
# The keys of a result or a stand-in's answer that hold a count, a list of rows or causes, a digest or a length: a runner may compare them and never print them.
COUNT_KEYS = (
    "rows|columns|patients|csv_rows|copies|missing|extra|copies_differ|sampled_cases|sampled_found|cells_wrong|lab_columns|fixed_sample_cases_checked"
    "|development_cases|development_lab_rows|development_lab_copies|lab_development_rows|lab_development_collapsed"
    "|bronze_numeric|bronze_duplicates|bronze_waveform|silver_numeric|silver_waveform|numeric_causes|waveform_causes|arterial_seconds|series_rows"
    "|series_absent|series_mismatch|clinical_rows|split_rows|waveform_rows|duplicate_keys|seconds|expected_events|stored_events|probes|plant_events"
    "|planted|tracks_added|expected_rows|absent|verdict_mismatch|sample_mismatch|field_mismatch|ledger_mismatch|value_mismatch"
    "|arterial_track_of_the_plant_case|numeric|waveform"
)
SPEC_CALL = "write_spec("
# A key that names itself as computed from development cases alone may hold a count (the Silver cases job writes ``development_cases``).
DEVELOPMENT_KEY = re.compile(r"[\"'](?:lab_)?development_[a-z_]+[\"']:")
COMPARED = r"[^()=<>!]*(?:\([^()]*\)[^()=<>!]*)*"
RUNNER_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("stream_length", re.compile(rf"\blen\((?:os\.fsencode\()?\s*{STREAMS}\b")),
    ("stream_tail", re.compile(rf"\b{STREAMS}\[-\d+:\]")),
    ("stream_logged", re.compile(rf"\{{{STREAMS}\}}")),
    ("digest_saved", re.compile(r"(?:facts|environment)[^#\n]*digest|digest[^#\n]*\b(?:facts|environment)\b", re.IGNORECASE)),
    ("count_in_result", re.compile(rf"\.get\(['\"](?:{COUNT_KEYS})['\"]\)(?!\s*[=!]=)")),
    ("count_printed", re.compile(r"print\(.*\"[a-z_]+\": [^,}=]*(?:\.count\(\)|\blen\()[^,}=]*(?=[,}])")),
    (
        "count_emitted",
        re.compile(rf"[\"'][a-z_]+[\"']:\s*(?:[^,}}=]*(?:\.count\(\)(?!\s*[=!<>])|\blen\((?!{COMPARED}\)\s*[=!<>]))|[^,}}=]*\b(?:int|sum)\({COMPARED}\))"),
    ),
    ("data_identifier", re.compile(r"\b(?:differing_group|zero_cell|lab_key)\b")),
    ("count_in_text", re.compile(r"\bf(?:\"[^\"]*|'[^']*)\{[^{}=<>]*\blen\([^{}=<>]*\}")),
    ("refusal_count", re.compile(r"[\"'][a-z]+(?:_[a-z]+)*: \d")),
)


def runner_leaks(source: str) -> list[tuple[str, int]]:
    """The rule and the 1-based line of each line of a runner that records what the sealed outputs forbid, one rule for each line (the first that matches).

    The rules: the length of a stream (``stream_length``), a tail of one (``stream_tail``), a stream put into a text (``stream_logged``), a digest in a saved
    fact (``digest_saved``), a count that a result or a stand-in answers (``count_in_result``, ``count_printed``) or emits (``count_emitted``), an identifier
    that was chosen by looking at data (``data_identifier``), a length in an f-string (``count_in_text``) and a refusal code with a count after it
    (``refusal_count``). A comparison
    is not a leak (``==``, ``!=`` or an order in a line, or a count that is only compared): only whether it matched may be recorded. A comment is not read. A
    ``write_spec(`` call holds the values that go into the scratch folder, not into a result, so ``count_emitted`` skips it, and so a key that begins
    ``development_`` (``DEVELOPMENT_KEY``)."""
    found: list[tuple[str, int]] = []
    depth = 0
    for number, line in enumerate(source.splitlines(), 1):
        if line.lstrip().startswith("#"):
            continue
        start = line.find(SPEC_CALL) if depth == 0 else 0
        inside_spec = depth > 0 or start >= 0
        if inside_spec:
            depth = max(depth + line[max(start, 0) :].count("(") - line[max(start, 0) :].count(")"), 0)
        for name, pattern in RUNNER_RULES:
            if name == "count_emitted" and (inside_spec or DEVELOPMENT_KEY.search(line)):
                continue
            if pattern.search(line):
                found.append((name, number))
                break
    return found


# --- The sealed helper: what a runner may print or save

OUTCOME_RUNNERS = (
    "bronze_clinical_lab.py",
    "bronze_clinical_lab_container.py",
    "silver_patient_split.py",
    "silver_cases.py",
    "silver_signals.py",
    "silver_hypotension.py",
    "gold_dimensions.py",
    "signal_profile.py",
)
# The runners that the line lint of printed counts reads: the first six. The Gold and profile runners hold Spark programs that count rows inside the container
# and compare the counts there, so they are read by the sink check only.
COUNT_LINTED_RUNNERS = OUTCOME_RUNNERS[:6]
SEALED_CALL = "sealed_observed"
RAW_TEXT_CALLS = frozenset({"str", "repr", "format"})
FACT_NAMES = frozenset({"facts", "environment"})
STREAM_NAMES = frozenset({"out", "err", "output", "stdout", "stderr"})
# The module constants that the written text of a record may name as a field of an f-string (an expectation, a log line, a limit, a cleanup line). Any other
# name is refused, a capital name too, so a text is never built from a value that the allowlist does not name. ``tests/fast/test_heldout_figures.py`` renders
# each such text with the constant's value in the runner and requires that it holds no count from which a test-set count follows.
EXPECTATION_CONSTANTS = frozenset(
    {"IMAGE", "JOB_SECONDS", "NO_PROGRESS_SECONDS", "STALL_SECONDS", "NESSIE_USER", "CASE_COUNT", "FULL_CASES", "CUTOFF_FRACTIONS"}
)
BOOLEAN_CALLS = frozenset({"bool", "all", "any", "isinstance"})
# The lists and texts that the record saves besides the observations and the facts, with the rule that each one breaks.
SAVED_LISTS = {"log": "log_not_sealed", "limits": "limits_not_fixed", "cleanup": "cleanup_not_fixed", "commands": "command_not_sealed"}


def outcome_runner_paths(folder: Path) -> list[Path]:
    """The files of the eight outcome runners that are in ``folder``, by name and in the order of ``OUTCOME_RUNNERS``. Another local runner is not read."""
    return [folder / name for name in OUTCOME_RUNNERS if (folder / name).is_file()]


def count_linted_paths(folder: Path) -> list[Path]:
    """The files of the first six outcome runners (``COUNT_LINTED_RUNNERS``) that are in ``folder``: the ones that ``runner_leaks`` reads."""
    return [folder / name for name in COUNT_LINTED_RUNNERS if (folder / name).is_file()]


def call_name(node: ast.AST) -> str | None:
    """The last name of what a call calls (``expect`` for ``self.record.expect(...)``), or ``None``."""
    if not isinstance(node, ast.Call):
        return None
    func = node.func
    return func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else None


def is_sealed_call(node: ast.AST) -> bool:
    return call_name(node) == SEALED_CALL


def is_fixed_text(node: ast.AST) -> bool:
    return isinstance(node, ast.Constant) and isinstance(node.value, str)


def is_fixed_choice(node: ast.AST) -> bool:
    """A text that is written in the runner: a string constant, or a choice between two of them."""
    return is_fixed_text(node) or (isinstance(node, ast.IfExp) and is_fixed_text(node.body) and is_fixed_text(node.orelse))


def fact_target(node: ast.AST) -> str | None:
    """``facts`` or ``environment`` when the node names one of them, as a variable, an attribute or an item of either."""
    if isinstance(node, ast.Subscript):
        return fact_target(node.value)
    name = node.id if isinstance(node, ast.Name) else node.attr if isinstance(node, ast.Attribute) else None
    return name if name in FACT_NAMES else None


def sealed_facts(node: ast.AST) -> bool:
    """The facts of one sealed text (``sealed_observed(...).facts``), or the accumulated facts of the run itself, which hold nothing else by this rule."""
    if isinstance(node, ast.Attribute) and node.attr == "facts" and is_sealed_call(node.value):
        return True
    return fact_target(node) is not None and not isinstance(node, ast.Subscript)


def fact_value_problem(target: ast.AST, value: ast.AST | None) -> bool:
    """Whether the value written to a fact target is anything but written text, empty facts or the facts of the run."""
    if value is None or call_name(value) == "written":
        return False
    if isinstance(target, ast.Subscript):
        return not is_fixed_choice(value)
    if isinstance(value, ast.Dict):
        return not all(key is not None and is_fixed_text(key) and is_fixed_choice(item) for key, item in zip(value.keys, value.values, strict=True))
    if isinstance(value, ast.Call):
        return not (call_name(value) == "run_local" or (call_name(value) == "dict" and not value.keywords and all(sealed_facts(arg) for arg in value.args)))
    return not sealed_facts(value)


def raw_text_in(node: ast.AST) -> bool:
    """Whether an f-string, ``str()``, ``repr()`` or ``format`` makes text anywhere under the node."""
    return any(isinstance(item, ast.JoinedStr) or call_name(item) in RAW_TEXT_CALLS for item in ast.walk(node))


def constant_keys(node: ast.AST) -> bool:
    return isinstance(node, ast.Dict) and all(key is not None and is_fixed_text(key) for key in node.keys)


def plain_word(node: ast.AST) -> bool:
    """A word of a command line that the runner wrote or took from its own arguments: a string constant, a name (never one that holds a stream), or the
    words of a name or a slice of one (``*arguments[:3]``). A call, an attribute, an f-string or a sum is not."""
    if isinstance(node, ast.Starred):
        node = node.value.value if isinstance(node.value, ast.Subscript) else node.value
    return is_fixed_text(node) or (isinstance(node, ast.Name) and node.id not in STREAM_NAMES)


def plain_words(node: ast.AST) -> bool:
    """Whether the ``words`` of a sealed call are a written list or tuple of plain words."""
    return isinstance(node, ast.List | ast.Tuple) and all(plain_word(item) for item in node.elts)


def sealed_call_problem(call: ast.Call) -> str | None:
    """The rule that a call of ``sealed_observed`` breaks, or ``None``: flags and exit names are constants, a confirmed value is never a constant or text made
    by the runner, and no text is made inside the call."""
    flags = call.args[0] if call.args else next((item.value for item in call.keywords if item.arg == "flags"), None)
    named = {item.arg: item.value for item in call.keywords}
    if (flags is not None and not constant_keys(flags)) or ("exits" in named and not constant_keys(named["exits"])):
        return "flag_name_not_constant"
    words = named.get("words")
    if words is not None and not plain_words(words):
        return "raw_in_sealed"
    confirmed = named.get("confirmed")
    if confirmed is not None and (
        isinstance(confirmed, (ast.Constant, ast.JoinedStr, ast.BinOp))
        or (isinstance(confirmed, ast.Dict) and any(isinstance(item, (ast.Constant, ast.JoinedStr, ast.BinOp)) for item in confirmed.values))
    ):
        return "confirmed_not_made"
    return "raw_in_sealed" if raw_text_in(call) else None


def is_print(call: ast.Call) -> bool:
    func = call.func
    if isinstance(func, ast.Name):
        return func.id == "print"
    return isinstance(func, ast.Attribute) and func.attr == "write" and isinstance(func.value, ast.Attribute) and func.value.attr == "stdout"


def sealed_line(node: ast.AST) -> bool:
    """The printed line of one sealed text: ``sealed_observed(...).line(...)``."""
    return isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "line" and is_sealed_call(node.func.value)


def printed_problem(call: ast.Call) -> bool:
    """Whether a printed line holds anything but written text or the line of a sealed text."""
    return any(not (is_fixed_choice(arg) or sealed_line(arg)) for arg in call.args)


def is_constant_name(node: ast.AST) -> bool:
    """A name of the allowlist ``EXPECTATION_CONSTANTS``, as ``JOB_SECONDS`` or ``IMAGE``."""
    return isinstance(node, ast.Name) and node.id in EXPECTATION_CONSTANTS


def is_constant_text(node: ast.AST) -> bool:
    """Text that the runner writes: a string constant, an f-string whose only fields are names of ``EXPECTATION_CONSTANTS`` (no conversion, no format), or a
    choice between two of them."""
    if is_fixed_text(node):
        return True
    if isinstance(node, ast.JoinedStr):
        return all(
            is_fixed_text(item)
            or (isinstance(item, ast.FormattedValue) and item.conversion == -1 and item.format_spec is None and is_constant_name(item.value))
            for item in node.values
        )
    return isinstance(node, ast.IfExp) and is_constant_text(node.body) and is_constant_text(node.orelse)


def is_saved_text(node: ast.AST) -> bool:
    """Text that may be saved or logged: written text, the output of ``sealed_observed`` itself, or a text that the shared code proves (``PROVEN_CALLS``; its
    arguments are judged by ``proof_problem``)."""
    return is_constant_text(node) or is_sealed_call(node) or is_proof_call(node)


def is_proof_call(node: ast.AST) -> bool:
    """A call of ``written``, ``named`` or ``joined``, each of which gives proven text only for arguments that it can prove."""
    return call_name(node) in ("written", "named", "joined")


def is_exact_boolean(node: ast.AST) -> bool:
    """An expression that is always exactly ``True`` or ``False``: a Boolean constant, ``not``, a comparison, ``bool()``, ``all()``, ``any()`` or
    ``isinstance()``, and ``and``, ``or`` and a choice between such expressions (``and`` and ``or`` give one of their operands, so each operand counts). A name,
    an attribute, a call of anything else, a number or a list is not."""
    if isinstance(node, ast.Constant):
        return isinstance(node.value, bool)
    if isinstance(node, ast.UnaryOp):
        return isinstance(node.op, ast.Not)
    if isinstance(node, ast.Compare):
        return True
    if isinstance(node, ast.BoolOp):
        return all(is_exact_boolean(item) for item in node.values)
    if isinstance(node, ast.IfExp):
        return is_exact_boolean(node.body) and is_exact_boolean(node.orelse)
    return isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in BOOLEAN_CALLS


def terminal_name(node: ast.AST) -> str | None:
    """The last name of a variable or an attribute (``limits`` for ``self.record.limits``), or ``None``."""
    return node.id if isinstance(node, ast.Name) else node.attr if isinstance(node, ast.Attribute) else None


def call_argument(call: ast.Call, position: int, name: str) -> ast.AST | None:
    return call.args[position] if len(call.args) > position else next((item.value for item in call.keywords if item.arg == name), None)


def saved_list(node: ast.AST | None) -> bool:
    """Whether the value of a saved list is a written list of saved texts, or one that ``written`` proves."""
    return (isinstance(node, ast.List) and all(is_saved_text(item) for item in node.elts)) or (node is not None and call_name(node) == "written")


def joined_cleanup(node: ast.AST | None) -> bool:
    """Whether the value is ``"; ".join(cleanup)``: the join of the list that holds the cleanup lines, each of which is checked where it is added."""
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "join"
        and isinstance(node.func.value, ast.Constant)
        and node.func.value.value == "; "
        and len(node.args) == 1
        and not node.keywords
        and isinstance(node.args[0], ast.Name)
        and node.args[0].id == "cleanup"
    )


def list_sink_problem(call: ast.Call) -> str | None:
    """The rule that an item put into a saved list breaks (``log``, ``limits``, ``cleanup`` or ``commands``), or ``None``."""
    if not isinstance(call.func, ast.Attribute) or (rule := SAVED_LISTS.get(terminal_name(call.func.value) or "")) is None:
        return None
    if call.func.attr in ("append", "insert", "extend") and not call.keywords:
        item = call.args[-1] if call.args else None
        wrong = item is None or not (saved_list(item) if call.func.attr == "extend" else is_saved_text(item))
        return rule if wrong or len(call.args) != (2 if call.func.attr == "insert" else 1) else None
    return None


def saved_assignment_problem(target: ast.AST, value: ast.AST | None, augmented: bool = False) -> str | None:
    """The rule that a value written to a saved list or to the cleanup text breaks, or ``None``."""
    rule = SAVED_LISTS.get(terminal_name(target) or "")
    if rule is None or value is None or (not augmented and rule not in ("limits_not_fixed", "cleanup_not_fixed")):
        return None
    if rule == "cleanup_not_fixed" and not augmented and not isinstance(target, ast.Name):
        return None if is_saved_text(value) or joined_cleanup(value) else rule
    return None if saved_list(value) else rule


def expect_problem(call: ast.Call, forwarded: frozenset[int] = frozenset()) -> str | None:
    """The rule that a call of ``expect`` breaks, or ``None``: the expectation is written text or a sealed text, the observation is a sealed text or written
    text and the verdict is an exact Boolean."""
    observed, expected, passed = call_argument(call, 3, "observed"), call_argument(call, 2, "expected"), call_argument(call, 4, "passed")
    if observed is not None and not (is_fixed_text(observed) or is_sealed_call(observed)):
        return "observation_not_sealed"
    if expected is not None and not is_saved_text(expected) and id(call) not in forwarded:
        return "expected_not_fixed"
    return "passed_not_boolean" if passed is not None and not is_exact_boolean(passed) else None


def sink_problem(node: ast.AST, forwarded: frozenset[int] = frozenset()) -> str | None:
    """The rule that a node breaks, or ``None``. A sink is an observation, its expectation or its verdict (``expect``), a saved fact, a printed line, a line of
    the log, a limit, a cleanup line, a command or a ``sealed_observed`` call itself."""
    if isinstance(node, ast.Call):
        name = call_name(node)
        if (problem := proof_problem(node)) is not None:
            return problem
        if name == "expect":
            return expect_problem(node, forwarded)
        if (problem := list_sink_problem(node)) is not None:
            return problem
        if name == "ConfirmedId":
            return "forged_id"
        if name == SEALED_CALL:
            return sealed_call_problem(node)
        if is_print(node):
            return "printed_raw" if printed_problem(node) else None
        if name == "update" and isinstance(node.func, ast.Attribute) and fact_target(node.func.value):
            return "fact_not_sealed" if node.keywords or not all(sealed_facts(arg) for arg in node.args) else None
    targets: list[tuple[ast.AST, ast.AST | None]] = []
    if isinstance(node, ast.Assign):
        targets = [(target, node.value) for target in node.targets]
    elif isinstance(node, ast.AnnAssign):
        targets = [(node.target, node.value)]
    elif isinstance(node, ast.AugAssign):
        return saved_assignment_problem(node.target, node.value, augmented=True)
    for target, value in targets:
        if fact_target(target) and fact_value_problem(target, value):
            return "fact_not_sealed"
        if (problem := saved_assignment_problem(target, value)) is not None:
            return problem
    return None


def parameters(function: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
    arguments = function.args
    return [item.arg for item in (*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs)]


def innermost_functions(tree: ast.AST) -> dict[ast.Call, ast.FunctionDef | ast.AsyncFunctionDef]:
    """The function that holds each call (the innermost one); a call outside every function is not in the map."""
    holder: dict[ast.Call, ast.FunctionDef | ast.AsyncFunctionDef] = {}

    def visit(node: ast.AST, function: ast.FunctionDef | ast.AsyncFunctionDef | None) -> None:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            function = node
        if isinstance(node, ast.Call) and function is not None:
            holder[node] = function
        for child in ast.iter_child_nodes(node):
            visit(child, function)

    visit(tree, None)
    return holder


def forwarded_expectations(
    tree: ast.AST, slot: int = 2, label: str = "expected"
) -> tuple[frozenset[int], dict[ast.Call, tuple[ast.FunctionDef | ast.AsyncFunctionDef, str]]]:
    """The calls that pass a parameter of their function on as an expectation, and the calls of the functions that receive one, in the same source. ``slot``
    and ``label`` name another argument of ``expect`` to follow in the same way.

    A call of ``expect`` whose expectation is a parameter of its function makes that function a forwarder of that parameter. A call of a forwarder that
    gives one of its own parameters makes its function a forwarder too (the text passes through any number of functions). The text is checked where it
    enters: each call of a forwarder that gives anything but a parameter must give written text or a sealed text (``forwarded_text_ok``)."""
    holder = innermost_functions(tree)
    calls = [item for item in ast.walk(tree) if isinstance(item, ast.Call)]
    forwarded: set[int] = set()
    forwarders: dict[str, tuple[ast.FunctionDef | ast.AsyncFunctionDef, str]] = {}
    for call in calls:
        function = holder.get(call)
        expected = call_argument(call, slot, label) if call_name(call) == "expect" else None
        if function is not None and isinstance(expected, ast.Name) and expected.id in parameters(function):
            forwarded.add(id(call))
            forwarders[function.name] = (function, expected.id)
    changed = True
    while changed:
        changed = False
        for call in calls:
            name = call_name(call)
            if name not in forwarders or name == "expect":
                continue
            given = forwarded_argument(call, forwarders[name])
            function = holder.get(call)
            if function is not None and isinstance(given, ast.Name) and given.id in parameters(function) and function.name not in forwarders:
                forwarders[function.name] = (function, given.id)
                changed = True
    called = {
        call: forwarders[name]
        for call in calls
        if (name := call_name(call)) in forwarders and name != "expect" and not forwarded_parameter(call, forwarders[name], holder.get(call))
    }
    return frozenset(forwarded), called


def forwarded_argument(call: ast.Call, forwarder: tuple[ast.FunctionDef | ast.AsyncFunctionDef, str]) -> ast.AST | None:
    """The argument that a call of a forwarder gives for the forwarded parameter."""
    function, name = forwarder
    names = parameters(function)
    position = names.index(name) - (1 if names and names[0] in ("self", "cls") and isinstance(call.func, ast.Attribute) else 0)
    return call_argument(call, position, name)


def forwarded_parameter(
    call: ast.Call, forwarder: tuple[ast.FunctionDef | ast.AsyncFunctionDef, str], holder: ast.FunctionDef | ast.AsyncFunctionDef | None
) -> bool:
    """Whether a call of a forwarder gives a parameter of its own function, which makes that function a forwarder, so the text is checked at its calls."""
    given = forwarded_argument(call, forwarder)
    return holder is not None and isinstance(given, ast.Name) and given.id in parameters(holder)


def forwarded_text_ok(call: ast.Call, forwarder: tuple[ast.FunctionDef | ast.AsyncFunctionDef, str]) -> bool:
    """Whether a call of a function that passes a parameter on as the expectation gives written text for it."""
    given = forwarded_argument(call, forwarder)
    return given is not None and is_saved_text(given)


def sink_leaks(source: str) -> list[tuple[str, int]]:
    """The rule and the 1-based line of each observation, saved fact or printed line of a runner that is not the output of ``sealed_observed``.

    The rules, in line order:

    - ``observation_not_sealed``: an observation that is not written text or a sealed text.
    - ``fact_not_sealed``: a fact written by hand.
    - ``printed_raw``: a printed line that is not written text or the line of a sealed text.
    - ``forged_id``: a ``ConfirmedId`` made by hand.
    - ``flag_name_not_constant``: a flag or exit name that is not a constant.
    - ``confirmed_not_made``: a confirmed value that is a constant or made text.
    - ``raw_in_sealed``: an f-string, ``str()``, ``repr()`` or ``format`` inside a sealed call, or ``words`` that are not a written list of constants and
      names (a call, an attribute or the name of a stream is not one).
    - ``expected_not_fixed``: an expectation that is not written text or a sealed text, or a call that gives such a text to a function that passes it on as
      the expectation of ``expect`` (a parameter of that function).
    - ``passed_not_boolean``: a verdict that is not an exact Boolean expression (``and`` and ``or`` count each operand).
    - ``log_not_sealed``, ``limits_not_fixed``, ``cleanup_not_fixed`` and ``command_not_sealed``: a line of the log, a limit, a cleanup line or a command that
      is not written text, a sealed text or a text that the shared code proves. Written text may name the allowlisted constants (``EXPECTATION_CONSTANTS``) in
      an f-string, and nothing else.
    - ``written_not_fixed``: a call of ``written``, or a template of ``named``, that is not written text, or a key of a document that is written out and not
      proven (``proof_problem``).
    - ``made_not_composed``: a call of ``made`` with no part that the source writes, or with a part that is a text built in place (an f-string, a sum, a call
      of another function or a value taken out of another), and a call of ``one_of`` whose set is not a constant of the source (``proof_problem``).

    A source that does not parse raises ``SyntaxError``."""
    tree = ast.parse(source)
    forwarded, called = forwarded_expectations(tree)
    found = [(problem, getattr(node, "lineno", 0)) for node in ast.walk(tree) if (problem := sink_problem(node, forwarded)) is not None]
    found += [("expected_not_fixed", call.lineno) for call in called if not forwarded_text_ok(call, called[call])]
    return sorted(found, key=lambda item: item[1])


def saved_text_nodes(tree: ast.AST) -> list[ast.AST]:
    """The expressions that give the written text of a record, in source order: the expectation of each ``expect`` call (not one that passes a parameter on,
    which is read at the calls of its function), each item put into a saved list, the value assigned to one or to the cleanup text, and the text that a call
    gives to a function that passes it on as an expectation. A choice between two texts is one node."""
    forwarded, called = forwarded_expectations(tree)
    found: list[ast.AST] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            if call_name(node) == "expect":
                expected = call_argument(node, 2, "expected")
                if expected is not None and id(node) not in forwarded:
                    found.append(expected)
            elif (
                isinstance(node.func, ast.Attribute)
                and SAVED_LISTS.get(terminal_name(node.func.value) or "")
                and node.func.attr in ("append", "insert", "extend")
            ):
                item = node.args[-1] if node.args else None
                found += (item.elts if isinstance(item, ast.List) else []) if node.func.attr == "extend" else ([item] if item is not None else [])
        elif isinstance(node, ast.Assign | ast.AnnAssign | ast.AugAssign) and node.value is not None:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            written = any(
                (rule := SAVED_LISTS.get(terminal_name(target) or "")) is not None
                and (isinstance(node, ast.AugAssign) or rule in ("limits_not_fixed", "cleanup_not_fixed"))
                for target in targets
            )
            if written and not joined_cleanup(node.value):
                found += node.value.elts if isinstance(node.value, ast.List) else [node.value]
    found += [given for call, forwarder in called.items() if (given := forwarded_argument(call, forwarder)) is not None]
    return sorted((text for item in found for text in written_nodes(item)), key=lambda item: (getattr(item, "lineno", 0), getattr(item, "col_offset", 0)))


def written_nodes(node: ast.AST) -> list[ast.AST]:
    """The texts of the source that a saved text holds: those inside a call of ``written`` (a text, or each item of a list or a mapping), the template of
    ``named``, the items of a list that ``joined`` joins, else the node itself. A list that ``joined`` names is read where its items are added."""
    name = call_name(node) if isinstance(node, ast.Call) else None
    if name == "named" and node.args:  # type: ignore[attr-defined]
        return [node.args[0]]  # type: ignore[attr-defined]
    if name not in ("written", "joined") or not node.args:  # type: ignore[attr-defined]
        return [node]
    value = node.args[0]  # type: ignore[attr-defined]
    if isinstance(value, ast.List):
        return [text for item in value.elts for text in written_nodes(item)]
    if name == "joined":
        return []
    if isinstance(value, ast.Dict):
        return [text for item in value.values for text in written_nodes(item)]
    return [value]


# The calls that make a proven text of a sealed run's record (``tests.fast.run_data.is_typed``), besides ``sealed_observed``.
PROVEN_CALLS = frozenset({SEALED_CALL, "written", "made", "one_of", "named", "joined", "document", "formed", "source_text"})
FACT_UPDATES = frozenset({"facts", "environment"})


def is_proven(node: ast.AST) -> bool:
    """An expression that is proven text, a list or a mapping of proven text with proven keys, or the facts of a sealed value or of the run, which hold nothing
    else."""
    if isinstance(node, ast.IfExp):
        return is_proven(node.body) and is_proven(node.orelse)
    if isinstance(node, ast.List | ast.Tuple):
        return all(is_proven(item) for item in node.elts)
    if isinstance(node, ast.Dict):
        return all(key is not None and is_proven(key) and is_proven(item) for key, item in zip(node.keys, node.values, strict=True))
    # The facts of a run hold nothing else, because each write into them is read by this rule.
    if isinstance(node, ast.Attribute | ast.Name):
        return terminal_name(node) == "facts"
    if isinstance(node, ast.Call) and call_name(node) == "dict":
        return not node.keywords and all(is_proven(item) for item in node.args)
    return call_name(node) in PROVEN_CALLS


def is_written_value(node: ast.AST) -> bool:
    """A value that ``written`` may take: written text, a sealed value, or a list or a mapping, with written keys, of such values."""
    if isinstance(node, ast.List | ast.Tuple):
        return all(is_written_value(item) for item in node.elts)
    if isinstance(node, ast.Dict):
        return all(key is not None and is_constant_text(key) and is_written_value(item) for key, item in zip(node.keys, node.values, strict=True))
    if isinstance(node, ast.IfExp):
        return is_written_value(node.body) and is_written_value(node.orelse)
    return is_constant_text(node) or is_sealed_call(node)


def composed(node: ast.AST) -> bool:
    """A text that the source composes: an f-string or a sum with text of its own beside what it holds."""
    if isinstance(node, ast.JoinedStr):
        return any(isinstance(item, ast.Constant) and item.value for item in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return any(is_fixed_text(side) or composed(side) for side in (node.left, node.right))
    return False


def open_document_keys(node: ast.AST) -> bool:
    """Whether a document that the source writes out holds a key that is not proven text, at any depth of its written mappings and lists."""
    if isinstance(node, ast.Dict):
        return any(key is not None and not is_proven(key) for key in node.keys) or any(open_document_keys(item) for item in node.values)
    if isinstance(node, ast.List | ast.Tuple):
        return any(open_document_keys(item) for item in node.elts)
    return False


def name_part(node: ast.AST) -> bool:
    """An expression that a call of ``made`` may take as a part: a call of ``written``, ``one_of``, ``run_token`` or ``RunCounter.next``, or a name or an
    attribute, which ``made`` takes at run time only when the shared code proved it. A text built in place is none of these."""
    if isinstance(node, ast.Call):
        return call_name(node) in ("written", "one_of", "run_token") or (isinstance(node.func, ast.Attribute) and node.func.attr == "next" and not node.args)
    return isinstance(node, ast.Name | ast.Attribute)


def proof_problem(node: ast.Call) -> str | None:
    """``written_not_fixed``: a call of ``written`` whose argument, or of ``named`` whose template, is not text that the source writes, or a ``document``
    whose written keys are not proven. ``made_not_composed``: a call of ``made`` or ``one_of`` as ``sink_leaks`` states it."""
    name = call_name(node)
    if name == "made":
        sourced = any(call_name(item) == "written" for item in node.args)
        return None if sourced and not node.keywords and all(name_part(item) for item in node.args) else "made_not_composed"
    if name == "one_of":
        constant = len(node.args) == 2 and isinstance(node.args[1], ast.Name) and node.args[1].id.isupper()
        return None if constant and not node.keywords else "made_not_composed"
    if name == "document":
        return "written_not_fixed" if any(open_document_keys(item) for item in node.args) else None
    if name == "written":
        return None if len(node.args) == 1 and not node.keywords and is_written_value(node.args[0]) else "written_not_fixed"
    if name == "named":
        return None if node.args and is_constant_text(node.args[0]) else "written_not_fixed"
    return None


def untyped_target(target: ast.AST, value: ast.AST) -> str | None:
    """The saved slot of an assignment whose value is not proven: the log, the limits, the cleanup text, the commands, the environment or a fact."""
    slot = terminal_name(target.value) if isinstance(target, ast.Subscript) else terminal_name(target)
    if slot not in SAVED_LISTS and slot not in FACT_UPDATES:
        return None
    # An empty list or mapping holds no text: what is put into it later is read where it is put.
    if (isinstance(value, ast.List) and not value.elts) or (isinstance(value, ast.Dict) and not value.keys):
        return None
    # The list of the log is handed on as itself, and the facts that the local run gives back are the run's own facts.
    if (slot == "log" and isinstance(value, ast.Name) and value.id == "log") or (slot == "facts" and call_name(value) == "run_local"):
        return None
    # The name of a fact is saved as its value is.
    if isinstance(target, ast.Subscript) and slot in FACT_UPDATES and not is_proven(target.slice):
        return f"untyped_{slot}"
    return None if is_proven(value) else f"untyped_{slot}"


def attachment_mapping(node: ast.AST) -> ast.Dict | None:
    """A written mapping of attachments: one that a save is given, or one that is named ``attachments``."""
    mapping: ast.AST | None = None
    if isinstance(node, ast.Call) and call_name(node) in ("save_run", "save_run_folder"):
        mapping = call_argument(node, 2, "attachments")
    elif isinstance(node, ast.Assign) and any(terminal_name(target) == "attachments" for target in node.targets):
        mapping = node.value
    return mapping if isinstance(mapping, ast.Dict) else None


def attachment_problems(node: ast.AST) -> list[tuple[str, int]]:
    """Each attachment of a written mapping whose name is not proven, or whose text is not given by a function that proves it."""
    mapping = attachment_mapping(node)
    if mapping is None:
        return []
    names = [("untyped_attachment_name", item.lineno) for item in mapping.keys if item is not None and not is_proven(item)]
    return names + [("untyped_attachment", item.lineno) for item in mapping.values if not (isinstance(item, ast.Lambda) and is_proven(item.body))]


def uncomposed_name(node: ast.AST) -> bool:
    """Whether a mapping of names of a sealed value that the source writes out (flags, exit codes or confirmed IDs) holds a name that is neither text of the
    source nor composed from it, also in a mapping that it spreads in. A mapping that the code builds elsewhere is not read here: the runners build theirs
    from names of their own, and the value that goes with each name is checked by ``sealed_observed``."""
    if isinstance(node, ast.Dict):
        return any(
            uncomposed_name(item) if key is None else not (is_constant_text(key) or composed(key)) for key, item in zip(node.keys, node.values, strict=True)
        )
    if isinstance(node, ast.BoolOp):
        return any(uncomposed_name(item) for item in node.values)
    return isinstance(node, ast.IfExp) and (uncomposed_name(node.body) or uncomposed_name(node.orelse))


def sealed_names_problem(call: ast.Call) -> list[tuple[str, int]]:
    if not is_sealed_call(call):
        return []
    given = [*call.args[:1], *(item.value for item in call.keywords if item.arg in ("flags", "exits", "confirmed"))]
    return [("sealed_name_not_composed", call.lineno) for item in given if uncomposed_name(item)]


# The texts that a runner names a record and each observation with, besides the observation itself: the position and the name of each argument.
OBSERVATION_TEXTS = ((0, "case"), (1, "step"), (2, "expected"))
RECORD_TEXTS = ((0, "feature"), (2, "rerun"))


def untyped_observation_texts(tree: ast.AST) -> list[tuple[str, int]]:
    """Each case, step and expectation of an observation that is not proven text, followed through the functions that pass it on as a parameter."""
    found: list[tuple[str, int]] = []
    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call) and call_name(node) == "expect"]
    for slot, label in OBSERVATION_TEXTS:
        forwarded, called = forwarded_expectations(tree, slot, label)
        given = [(call, call_argument(call, slot, label)) for call in calls if id(call) not in forwarded]
        given += [(call, forwarded_argument(call, forwarder)) for call, forwarder in called.items()]
        found += [(f"untyped_{label}", call.lineno) for call, text in given if text is not None and not is_proven(text)]
    return found


def untyped_record_texts(call: ast.Call) -> list[tuple[str, int]]:
    """The feature and the rerun command of a record that is made, when either is not proven text."""
    if call_name(call) != "Record":
        return []
    given = [(label, call_argument(call, position, label)) for position, label in RECORD_TEXTS]
    return [(f"untyped_{label}", call.lineno) for label, text in given if text is not None and not is_proven(text)]


def untyped_sinks(source: str) -> list[tuple[str, int]]:
    """The rule and the 1-based line of each text, key or name that a sealed runner puts into a saved slot of its record and that the shared save cannot prove,
    and of each call that would prove a text that the source does not write. Read by ``tests/fast/test_sealed_runners.py``."""
    tree = ast.parse(source)
    found = untyped_observation_texts(tree)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            found += untyped_record_texts(node)
            if (problem := proof_problem(node)) is not None:
                found.append((problem, node.lineno))
            found += sealed_names_problem(node)
            func = node.func
            if isinstance(func, ast.Attribute):
                slot = terminal_name(func.value)
                if slot in SAVED_LISTS and func.attr in ("append", "insert", "extend") and node.args:
                    if not is_proven(node.args[-1]):
                        found.append((f"untyped_{slot}", node.lineno))
                elif slot in FACT_UPDATES and func.attr == "update" and not (not node.keywords and all(is_proven(item) for item in node.args)):
                    found.append((f"untyped_{slot}", node.lineno))
        if isinstance(node, ast.Assign | ast.AnnAssign | ast.AugAssign) and node.value is not None:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            found += [(problem, node.lineno) for target in targets if (problem := untyped_target(target, node.value)) is not None]
        found += attachment_problems(node)
    return sorted(found, key=lambda item: (item[1], item[0]))

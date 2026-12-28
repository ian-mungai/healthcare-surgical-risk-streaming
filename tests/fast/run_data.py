"""What an end-to-end run may put out, decided once for every runner that reads a lake or a catalog, in the one table ``CLASSES``.

There are two classes (an assumption that the owner reviews; to move a runner, change its line in ``CLASSES``).

- ``DEVELOPMENT``: before the run puts anything out, ``admit`` checks that every case that its lake, plan or manifest holds is in the verified development
  set or is one of the runner's declared synthetic numbers (``SYNTHETIC_CASES``). A lake with no case-keyed table is admitted by name
  (``admit_no_case_tables``). A run that did not pass the check is saved as one fixed refusal.
- ``SEALED``: its lake holds test-set rows on purpose, so no value that a case gives leaves it. Each observation is a sealed value
  (``tests.fast.sealed_record.sealed_observed``: flags, exit codes, seconds, fixed codes and IDs that Nessie confirmed), and every other text that the run
  saves (the log, each attachment, each limit, command, fact and the cleanup text, the record's feature and rerun command, each observation's case, step
  and expectation and the reason of a blocked run) is one that the shared code can prove (``is_typed``): a sealed value,
  text that the runner wrote in its source (``written``, ``named``, ``joined``), a document of such values (``document``, ``formed``) or a copy of a source
  file (``source_text``). A key and a name are checked as a value is: the name of each fact, each key of a document, the name of each attachment and of each
  declared evidence file are proven text too, and no form of a saved document leaves its keys open. Else the run is saved as one fixed refusal. A run can make
  itself sealed (``seal``), never the other way.

What a runner calls: it adds its line to ``CLASSES``; a development run calls ``admit`` (or ``admit_no_case_tables``) before its first output; a sealed run
builds each text with ``sealed_observed``, ``written``, ``made``, ``named``, ``joined``, ``document``, ``formed`` or ``source_text``. A field of ``named``
takes a proven value only: the name of a resource of the run is proven where the run composes it (``made``) from text of its source and parts that the shared
code minted for it (``run_token``, ``RunCounter``, ``one_of``), and an ID or a reference that a service replied is proven when Nessie confirms it
(``tests.fast.sealed_record.confirm_id``, ``confirm_reference``). Form alone never grants origin: a text that has the form of a name, with a fixed prefix too,
proves nothing, and no form of a saved document (``formed``, a declared evidence file) leaves its keys open.

The verified development set is the frozen patient rule (``scripts.sample.split``, seed 1) applied to the ``caseid`` and ``subjectid`` columns of the
``clinical_data.csv`` whose size and SHA-256 ``tests/fixtures/vitaldb/release.json`` pins. It is made in memory, and nothing of it is saved. The lake's own
patient split is not used: some lakes hold none, and a job under test writes it.

The shared save (``tests.fast.run_save``) reads this module: it refuses a run as above and scans the final texts of each run whose line says so.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import secrets
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any, overload

from scripts.ingestion.closed import PinRowError, one_row_per_key
from scripts.ingestion.notice import Subject
from scripts.sample.candidates import RELEASE_FILE
from scripts.sample.publisher import CLINICAL_KEY
from scripts.sample.split import is_development
from tests.e2e.run_record import ADMIT_CASE, NO_OBSERVATION_SEEN, Record
from tests.fast.closed_reply import REFUSED, fits, keys_open, strict_document
from tests.fast.sealed_record import ConfirmedId, Sealed, Written, mint_written, sealed_observed

DEVELOPMENT, SEALED = "development", "sealed"


@dataclass(frozen=True)
class Policy:
    """The class of one runner, and whether the shared save scans its final texts for a fixed-sample case or patient number beside a set name."""

    output: str
    scanned: bool = True


# One line for each runner, by the slug of its record. A runner with no line is refused by the controlled run.
CLASSES: Mapping[str, Policy] = MappingProxyType(
    {
        "bronze_clinical_lab": Policy(DEVELOPMENT),
        "bronze_decode": Policy(DEVELOPMENT, scanned=False),
        "bronze_host": Policy(SEALED),
        "capacity_sampler": Policy(DEVELOPMENT, scanned=False),
        "catalog_proof": Policy(DEVELOPMENT, scanned=False),
        "deploy_ssh_path": Policy(DEVELOPMENT, scanned=False),
        "environment_plan": Policy(DEVELOPMENT, scanned=False),
        "state_bootstrap": Policy(DEVELOPMENT, scanned=False),
        "table_checks": Policy(SEALED),
        "teardown_fixtures": Policy(DEVELOPMENT, scanned=False),
        "fixed_sample": Policy(SEALED),
        "gold_dimensions": Policy(DEVELOPMENT),
        "ingestion_check": Policy(SEALED),
        "ingestion_host": Policy(SEALED),
        "stack_groups": Policy(SEALED),
        "secret_sinks": Policy(SEALED),
        "signal_profile": Policy(SEALED),
        "snapshot_retention": Policy(DEVELOPMENT, scanned=False),
        "record_load_spark": Policy(DEVELOPMENT, scanned=False),
        "silver_cases": Policy(SEALED),
        "silver_hypotension": Policy(SEALED),
        "silver_labels": Policy(SEALED),
        "silver_patient_split": Policy(SEALED),
        "silver_reconcile": Policy(SEALED),
        "silver_signals": Policy(DEVELOPMENT),
        "stack_admission": Policy(DEVELOPMENT, scanned=False),
        "stack_airbyte": Policy(DEVELOPMENT, scanned=False),
        "stack_caddy": Policy(DEVELOPMENT, scanned=False),
        "stack_dagster": Policy(DEVELOPMENT, scanned=False),
        "stack_jobs_records": Policy(DEVELOPMENT, scanned=False),
        "stack_joined": Policy(DEVELOPMENT, scanned=False),
        "stack_kafka": Policy(DEVELOPMENT, scanned=False),
        "stack_monitoring": Policy(DEVELOPMENT, scanned=False),
        "stack_nessie": Policy(DEVELOPMENT, scanned=False),
        "stack_openbao": Policy(DEVELOPMENT, scanned=False),
        "stack_postgres": Policy(DEVELOPMENT, scanned=False),
        "stack_replay": Policy(DEVELOPMENT, scanned=False),
        "stream_features": Policy(DEVELOPMENT, scanned=False),
        "stream_features_teardown": Policy(DEVELOPMENT, scanned=False),
        "stream_host": Policy(DEVELOPMENT, scanned=False),
        "stream_host_teardown": Policy(DEVELOPMENT, scanned=False),
    }
)
# The synthetic case numbers that a development runner may put in its lake beside development cases (the lead's decision of Nov 27 2026, an assumption of an
# unattended run that the owner reviews): the late-event probe of the streaming runners sends occurrences of 9101 and 9102, and night 3 of the Gold
# dimensions appends 900000001. When the pinned clinical table holds a case of one of a runner's declared numbers, the runner is refused.
LATE_PROBE_CASES = frozenset({9101, 9102})
SYNTHETIC_CASES: Mapping[str, frozenset[int]] = MappingProxyType(
    {"stream_features": LATE_PROBE_CASES, "stream_host": LATE_PROBE_CASES, "gold_dimensions": frozenset({900000001})}
)
# The runs that read no table with a case key: the catalog proof and the snapshot retention runs read only the synthetic table of the proof that they write,
# a teardown of a streaming run reads none, and the five stack service runs (Kafka, monitoring, Nessie, OpenBao, PostgreSQL) read no case table.
# The admission check, the Airbyte run and the two Dagster runs read none either, and the check of the deployment's SSH path reads no lake at all.
NO_CASE_TABLES = frozenset(
    {
        "catalog_proof",
        "snapshot_retention",
        "stream_features_teardown",
        "stream_host_teardown",
        "stack_kafka",
        "stack_monitoring",
        "stack_nessie",
        "stack_openbao",
        "stack_postgres",
        "record_load_spark",
        "stack_caddy",
        "capacity_sampler",
        "environment_plan",
        "state_bootstrap",
        "stack_admission",
        "stack_airbyte",
        "stack_dagster",
        "stack_jobs_records",
        "teardown_fixtures",
        "stack_groups",
        "secret_sinks",
        "deploy_ssh_path",
    }
)

CLINICAL_UNVERIFIED = "the clinical table is not the pinned one, so there is no verified development set"
NOT_ADMITTED = "the development data check did not pass, so the run puts nothing out"
UNSEALED = "an observation of a sealed run is not a sealed value, so the run puts nothing out"
UNTYPED = "a text of a sealed run is not one that the shared code can prove, so the run puts nothing out"
EVIDENCE = "the run's folder holds a file that the run did not declare, or that differs from its declaration, so the run puts nothing out"
NO_CLASS = "the runner has no output class, so it runs nothing and puts nothing out"
CLASS_CASE = "the output class of the run"
# The fixed observations of the shared code that a sealed record may hold beside the sealed values.
SHARED_TEXTS = frozenset({NO_OBSERVATION_SEEN, REFUSED})
# The reason of a blocked run that the shared code itself gives.
SHARED_REASONS = frozenset({"interrupted"})
# The cleanup texts of the shared code that a sealed record may hold: a record that no cleanup has set yet.
SHARED_CLEANUPS = frozenset({"pending"})
# The shape of the name of a resource that a run makes (``made``): a hexadecimal ID or hash of at least 12 digits, a name that starts with a letter and has
# parts joined by "_" or "-", or an absolute path. A number, a word on its own and a sentence are none of these. The shape alone proves nothing: each part of a
# name is the source's or the shared code's own.
RESOURCE = re.compile(r"[0-9a-f]{12,64}|[A-Za-z][A-Za-z0-9.]{0,100}(?:[_-][A-Za-z0-9.]{1,100}){1,12}|(?:/[A-Za-z0-9_.][A-Za-z0-9_.-]{0,100}){2,12}")
ADMIT_EXPECTED = (
    "before the run puts anything out, every case that its lake, plan or manifest holds is in the development set of the frozen patient split over the pinned "
    "clinical table, or is a synthetic number that the runner declares and that the table holds for no case"
)
NO_TABLES_EXPECTED = "before the run puts anything out, its lake holds no table with a case key"


class DataRefused(ValueError):
    """The verified development set cannot be made. The message is one fixed code."""


@dataclass
class State:
    record: Record
    admitted: bool = False
    sealed: bool = False
    refused: str = ""
    held_out: frozenset[str] = field(default_factory=frozenset)


STATES: dict[int, State] = {}


def state_of(record: Record) -> State:
    found = STATES.get(id(record))
    if found is None or found.record is not record:
        found = STATES[id(record)] = State(record)
    return found


def class_of(record: Record) -> str | None:
    policy = CLASSES.get(record.slug)
    if policy is None:
        return None
    return SEALED if state_of(record).sealed else policy.output


def scanned(record: Record) -> bool:
    policy = CLASSES.get(record.slug)
    return policy is not None and (policy.scanned or state_of(record).sealed)


def seal(record: Record) -> None:
    """Make the run sealed, as for a scope that loads test-set rows."""
    state_of(record).sealed = True


def hold_out(record: Record, numbers: Iterable[str]) -> None:
    """Numbers that no saved text of the run may hold, such as the synthetic held-out cases of a run."""
    state_of(record).held_out |= frozenset(numbers)


def held_out(record: Record) -> frozenset[str]:
    return state_of(record).held_out


def nothing_to_run() -> None:
    """The steps of a run that its class refuses."""


def refuse(record: Record, code: str) -> None:
    state_of(record).refused = code


def pinned_clinical() -> tuple[int, str]:
    """The size and SHA-256 that the release pin gives for the clinical table, read through the one shared pin reader (``one_row_per_key``): a key in two
    rows anywhere in the pin's tables, or a row that is not an object, refuses the pin, so no row that nobody reviewed decides (round 3, Sol)."""
    release = strict_document(RELEASE_FILE.read_text(encoding="utf-8"))
    pins = release.get("tables") if isinstance(release, dict) else None
    if not isinstance(pins, list) or not all(isinstance(pin, dict) for pin in pins):
        raise DataRefused(CLINICAL_UNVERIFIED)
    try:
        found = one_row_per_key(pins, lambda pin: str(pin.get("key")), Subject.PIN_TABLE).get(CLINICAL_KEY)
    except PinRowError:
        raise DataRefused(CLINICAL_UNVERIFIED) from None
    if found is None:
        raise DataRefused(CLINICAL_UNVERIFIED)
    return int(found["size_bytes"]), str(found["sha256"])


def development_set(clinical: Path) -> frozenset[int]:
    """The case numbers of the development patients in the pinned clinical table at ``clinical`` (``pinned_cases``)."""
    return pinned_cases(clinical)[1]


def pinned_cases(clinical: Path) -> tuple[frozenset[int], frozenset[int]]:
    """Every case number of the pinned clinical table at ``clinical``, and those of the development patients. Only the ``caseid`` and ``subjectid`` columns are
    read, and any file that is not the pinned table gives one fixed refusal that names no value of it."""
    try:
        size, digest = pinned_clinical()
        content = clinical.read_bytes()
        if len(content) != size or hashlib.sha256(content).hexdigest() != digest:
            raise DataRefused(CLINICAL_UNVERIFIED)
        rows = csv.reader(io.StringIO(content.decode("utf-8-sig"), newline=""))
        header = next(rows)
        case, patient = header.index("caseid"), header.index("subjectid")
        pairs = [(int(row[case]), int(row[patient])) for row in rows]
        found = frozenset(number for number, owner in pairs if is_development(owner))
    except OSError, ValueError, IndexError, StopIteration, csv.Error:
        raise DataRefused(CLINICAL_UNVERIFIED) from None
    return frozenset(number for number, _ in pairs), found


def admit(record: Record, cases: Iterable[object], clinical: Path) -> bool:
    """The development data check: whether every case in ``cases`` (every case that the run's lake, plan or manifest holds, as whole numbers) is in the
    verified development set of the pinned table at ``clinical``. It adds one sealed observation that names no case and no count. A development run puts
    nothing out unless its last check passed."""
    wanted: Collection[object] = list(cases)
    try:
        table, development = pinned_cases(clinical)
    except DataRefused:
        table, development = frozenset(), None
    verified = development is not None
    synthetic = SYNTHETIC_CASES.get(record.slug, frozenset())
    unused = not synthetic & table
    inside = development is not None and unused and bool(wanted) and all(type(case) is int and (case in development or case in synthetic) for case in wanted)
    state_of(record).admitted = inside
    return record.expect(
        written(ADMIT_CASE),
        written("setup"),
        written(ADMIT_EXPECTED),
        sealed_observed(
            {
                "the clinical table is the pinned one": verified,
                "no declared synthetic number is a case of the table": unused,
                "every case is in the verified development set or a declared synthetic number": inside,
            }
        ),
        inside,
    )


def admit_no_case_tables(record: Record) -> None:
    """The check of a run whose lake holds no table with a case key (``NO_CASE_TABLES``)."""
    if record.slug not in NO_CASE_TABLES:
        raise ValueError("this runner's lake holds case-keyed tables: it is admitted by its cases")
    state_of(record).admitted = True
    observed = sealed_observed({"the runner reads no case-keyed table": True})
    record.expect(written(ADMIT_CASE), written("setup"), written(NO_TABLES_EXPECTED), observed, True)


def is_sealed(observed: object) -> bool:
    return isinstance(observed, Sealed) or (type(observed) is str and observed in SHARED_TEXTS)


def is_typed(value: object) -> bool:
    """Whether the shared code can prove the text ``value``: a sealed value or written text."""
    return isinstance(value, (Sealed, Written))


@overload
def written(value: str) -> str: ...


@overload
def written(value: list[Any]) -> list[Any]: ...


@overload
def written(value: dict[str, Any]) -> dict[str, Any]: ...


def written(value: Any) -> Any:
    """Text that the runner writes in its source: a text, or a list or a mapping of them, whose keys are written text too. A sealed value stays as it is. The
    syntax check ``sink_leaks`` of ``tests/fast/outcome_accept.py`` holds the argument to written text, so no value of a run reaches it."""
    if is_typed(value):
        return value
    if type(value) is str:
        return mint_written(value)
    if type(value) is list:
        return [written(item) for item in value]
    if type(value) is dict and all(type(key) is str or is_typed(key) for key in value):
        return {written(key): written(item) for key, item in value.items()}
    raise ValueError("written text is a text, a list or a mapping of texts")


_OWN = object()


class RunPart(str):
    """A part of a name that the shared code made for this run: a random token or a number of the run's own count."""

    def __new__(cls, text: str, token: object) -> RunPart:
        if token is not _OWN:
            raise TypeError("a part of a run's own name is made by tests.fast.run_data only")
        return super().__new__(cls, text)


def run_token(nbytes: int) -> RunPart:
    """A new random token of the run, ``2 * nbytes`` hexadecimal digits, for the names of the resources that the run makes."""
    return RunPart(secrets.token_hex(nbytes), _OWN)


class RunCounter:
    """The run's own count of what it names, from 1."""

    def __init__(self) -> None:
        self.count = 0

    def next(self) -> RunPart:
        self.count += 1
        return RunPart(str(self.count), _OWN)


def one_of(value: str, names: Collection[str]) -> str:
    """``value`` as written text, when it is one of ``names``, a closed set that the source writes (the syntax check ``untyped_sinks`` requires a constant). A
    value equal to one that the source writes carries nothing else. Any other value is a ``ValueError`` that names no value."""
    if not isinstance(value, str) or str(value) not in names:
        raise ValueError("a part of a name is not one of the names that the source writes")
    return mint_written(str(value))


def made(*parts: object) -> str:
    """The name that the run composes for a resource of its own (a branch, a tag, a topic, a project, a container or a folder), as proven text. Each part is
    text of the source (``written``, ``one_of``, a name already made) or the run's own (``run_token``, ``RunCounter``): a text that a job, a tool or a service
    replied is refused whatever its form, alone, after a fixed prefix or inside one text. A name that has not the shape of ``RESOURCE`` is a ``ValueError``
    that names no value."""
    if not parts or not all(isinstance(part, Written | RunPart) for part in parts):
        raise ValueError("a part of the name of a resource is neither text of the source nor the run's own")
    name = "".join(str(part) for part in parts)
    if RESOURCE.fullmatch(name) is None:
        raise ValueError("the name of a resource that a run makes has not the shape of one")
    return mint_written(name)


def resource_text(value: object) -> str | None:
    """``value`` as a field of a written text may hold it: exactly ``True``, ``False`` or ``None``, an ID that Nessie confirmed, proven text (the name of a
    resource of the run is proven by ``made``), or a list of these. Anything else gives None."""
    if value is None or value is True or value is False:
        return str(value)
    if isinstance(value, ConfirmedId):
        return str(value.value)
    if isinstance(value, str):
        return value if is_typed(value) else None
    if type(value) in (list, tuple):
        items = [item for item in value if resource_text(item) is not None]  # type: ignore[attr-defined]
        return str([str(item) for item in items]) if len(items) == len(value) else None  # type: ignore[arg-type]
    return None


def named(template: str, *values: object) -> str:
    """A written text with proven values in its ``{}`` fields (``resource_text``). A value that is none of these gives a plain text, which a sealed run cannot
    save: the cleanup that builds the text is never stopped by it. ``template`` is written text (``sink_leaks``)."""
    fields = [resource_text(value) for value in values]
    if any(field is None for field in fields):
        return template.format(*values)
    return mint_written(template.format(*fields))


def joined(parts: Sequence[object], separator: str = "; ") -> str:
    """The parts joined: written text when each part is proven, else a plain text."""
    text = separator.join(str(part) for part in parts)
    return mint_written(text) if all(is_typed(part) for part in parts) else text


def proven_document(value: object) -> bool:
    """Whether every key and value of the document is proven: proven text, ``True``, ``False``, ``None`` or a list or a mapping of these with proven texts as
    its keys."""
    if is_typed(value) or value is None or value is True or value is False:
        return True
    if type(value) is dict:
        return all(is_typed(key) and proven_document(item) for key, item in value.items())
    return type(value) in (list, tuple) and all(proven_document(item) for item in value)  # type: ignore[attr-defined]


def serialized(value: object) -> str:
    return mint_written(json.dumps(value, indent=2, sort_keys=True) + "\n")


def document(value: Mapping[str, object]) -> str:
    """The JSON text of ``value``, an attachment of a sealed run. A document with a value that is not proven is a ``ValueError`` that names no value."""
    if not proven_document(dict(value)):
        raise ValueError("a document of a sealed run holds a value that is not proven")
    return serialized(value)


def formed(value: object, form: object) -> str:
    """The JSON text of ``value``, an attachment of a sealed run, when it fits the closed form ``form`` exactly (``tests.fast.closed_reply.fits``). A form that
    leaves keys open (``keys_open``) forms nothing."""
    if keys_open(form) or not fits(form, value):
        raise ValueError("a document of a sealed run does not fit its closed form")
    return serialized(value)


def source_text(path: Path) -> str:
    """The text of a Python source file, the copy of its script that a run attaches."""
    if path.suffix != ".py":
        raise ValueError("a copy of a script is a copy of a Python source file")
    return mint_written(path.read_text())


def error_name(error: BaseException) -> str:
    """The name of an exception's class, which code defines, as a proven text. Nothing of its message is read."""
    return mint_written(type(error).__name__)


def texts_problem(
    record: Record, log: Sequence[object] = (), files: Mapping[str, object] | None = None, reason: str = "", evidence: Iterable[object] = ()
) -> str:
    """The fixed reason why a text of a sealed run cannot be saved, or the empty text: each line of ``log``, the name and the text of each attachment of
    ``files``, the name of each declared evidence file in ``evidence``, the record's feature, rerun command, limits, commands, cleanup text and the name and
    value of each fact, each observation's case, step and expectation and the ``reason`` of a blocked run are proven (``is_typed``). ``observed`` is held to a
    sealed value by ``output_problem``. In every class, a record that holds a name in ``left_for_owner`` or a count in ``left_dropped`` is refused: only the
    one report of the minimal run (``tests.fast.run_minimal.leftover_report``) makes them, and its own form check reads them (``form_problem``), so a record
    of any other save holds none, whatever type its text has."""
    if record.left_for_owner or record.left_dropped:
        return UNTYPED
    if class_of(record) != SEALED:
        return ""
    names: list[object] = [text for item in record.observations for text in (item.case, item.step, item.expected)]
    names += [*(files or {}), *evidence, *record.environment]
    texts = (*log, *(files or {}).values(), record.feature, record.rerun, *names, *record.limits, *record.commands, *record.environment.values())
    cleanup = is_typed(record.cleanup) or record.cleanup in SHARED_CLEANUPS
    blocked = not reason or is_typed(reason) or reason in SHARED_REASONS
    return "" if cleanup and blocked and all(is_typed(item) for item in texts) else UNTYPED


def output_problem(record: Record) -> str:
    """The fixed reason why nothing of ``record`` may be put out, or the empty text. A run outside the table (a runner that reads no lake) is not judged."""
    state = state_of(record)
    if state.refused:
        return state.refused
    found = class_of(record)
    if found == DEVELOPMENT and not state.admitted:
        return NOT_ADMITTED
    if found == SEALED and not all(is_sealed(item.observed) for item in record.observations):
        return UNSEALED
    return ""

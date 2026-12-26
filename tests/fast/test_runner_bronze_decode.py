"""The report of the checks in a reply of the Bronze decoder job: what its closed form reads (``tests/fast/bronze_replies.py``) and what the decoder
acceptance runner (``tests/e2e/bronze_decode.py``) takes from a decode.

The runner stays untracked, so each of its tests skips when it is not on this machine. No Docker is used: the job is stood in by its reply.

Failure modes covered here:

- A reply with no check, or with one short, twice, outside the plan or under another guard, is read as a report of the checks.
- A reply of a stopped publication, whose report holds every planned check with one that failed, is not read, so a planted fault cannot be judged.
- The decoder runner uses a decode that exits 0 although its report is not a complete passing one, or records nothing for it.
- A decode whose reply was not taken goes on to read its fields and ends the run with an error in place of its failed case.
"""

from __future__ import annotations

import contextlib
import importlib
import io
import json
import os
import re
import runpy
import shutil
import sys
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from subprocess import CompletedProcess, TimeoutExpired
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts import results
from scripts.process import run_command
from spark.bronze import passes as job_passes
from tests.fast import data_cache, proven_gate, run_minimal, run_registry
from tests.fast.bronze_replies import decoder_reply, publish_reply
from tests.fast.closed_reply import read_reply
from tests.fast.engine_one_off import OneOffEngine
from tests.fast.runner_import import import_runner
from tests.fast.test_run_registry import Engine
from tests.fast.test_runner_bronze_host import UNPASSED, checks_document
from tests.fast.test_stream_disclosure import decoder_document

# The decoder job, loaded at run time as the other tests of the job load it: its Spark imports are outside the type check.
job = importlib.import_module("spark.jobs.bronze_decode")
BRANCH = "bronze_a_0123ab"
HASH = "a" * 64
FAULT = ("numeric_observations", "key unique")

# Every report that does not hold each planned check once, under its guard.
INCOMPLETE: tuple[tuple[str, Callable[[dict[str, Any]], object]], ...] = (
    ("no check", lambda d: d.update(checks=[])),
    ("a check short", lambda d: d["checks"].pop()),
    ("a check twice in place of another", lambda d: d.update(checks=[*d["checks"][:-1], dict(d["checks"][0])])),
    ("a check twice and all the others", lambda d: d["checks"].append(dict(d["checks"][0]))),
    ("a check that the plan does not hold", lambda d: d["checks"][-1].update(name="not in the plan")),
    ("a check of another table", lambda d: d["checks"][0].update(table="tracks")),
    ("a check under another guard", lambda d: d["checks"][0].update(guard="structure")),
)


def line(document: dict[str, Any]) -> str:
    return "RESULT " + json.dumps(document) + "\n"


def written(checks: dict[str, Any]) -> dict[str, Any]:
    """A reply of ``write`` with that report of the checks."""
    return {**decoder_document(BRANCH), "checks": checks}


def published(checks: dict[str, Any]) -> dict[str, Any]:
    """A reply of ``publish`` that the key guard stopped, with that report of the checks."""
    publication: dict[str, Any] = {
        "status": "blocked",
        "base": "base",
        "base_hash_before": None,
        "published_hash": None,
        "snapshots": {},
        "blocked_by": ["key"],
    }
    return {"branch": BRANCH, "checked_hash": HASH, "passed": False, "checks": checks, "publication": publication}


class ClosedForm(unittest.TestCase):
    FORMS: tuple[tuple[str, Callable[[dict[str, Any]], dict[str, Any]], object], ...] = (
        ("write", written, decoder_reply(BRANCH, "main", False)),
        ("publish", published, publish_reply(BRANCH, "base")),
    )

    def test_a_report_of_every_planned_check_is_read_whether_or_not_each_passed(self) -> None:
        for name, reply, form in self.FORMS:
            for report in (checks_document(), checks_document(failed={FAULT})):
                with self.subTest(command=name, passed=report["passed"]):
                    self.assertEqual(reply(report), read_reply(line(reply(report)), form))

    def test_a_report_that_does_not_hold_every_planned_check_once_is_not_read(self) -> None:
        for name, reply, form in self.FORMS:
            for label, change in (*INCOMPLETE, ("the real report of a check with no result", lambda d: d.update(checks_document(missing={FAULT})))):
                with self.subTest(command=name, report=label):
                    report = checks_document()
                    change(report)
                    self.assertIsNone(read_reply(line(reply(report)), form))


def runner() -> ModuleType:
    return import_runner("bronze_decode")


class Decodes(unittest.TestCase):
    def setUp(self) -> None:
        self.module = runner()

    def decoding(self, document: dict[str, Any], code: int = 0) -> Any:
        """A decoder run whose job is stood in by ``document``."""
        run = object.__new__(self.module.Run)
        run.registry = SimpleNamespace(add=lambda *_: None)
        run.record = run_minimal.MinimalRecord(
            feature="test", slug="bronze_decode", rerun="test", sources=(Path(str(self.module.__file__)),), gated=getattr(self.module, "GATED_CHECKS", None)
        )
        row = results.line(results.BY_STATUS[code]) if code in results.BY_STATUS else ""
        run.job = lambda *_a, **_k: (code, line(document) if code == 0 else "", row, 1.0)
        return run

    def decoded(self, document: dict[str, Any], code: int = 0) -> tuple[dict[str, Any], list[bool]]:
        run = self.decoding(document, code)
        result = run.decode(BRANCH, "reference.json", (908,))[1]
        return result, [item.passed for item in run.record.observations]

    def test_a_decode_with_a_complete_passing_report_is_used(self) -> None:
        document = written(checks_document())
        self.assertEqual((document, []), self.decoded(document))

    def test_a_decode_that_exits_0_with_any_other_report_is_not_used_and_fails_the_record(self) -> None:
        for label, _, change in UNPASSED:
            with self.subTest(label):
                report = checks_document()
                change(report)
                self.assertEqual(({}, [False]), self.decoded(written(report)))

    def test_a_decode_that_exits_0_and_says_that_it_did_not_pass_is_not_used(self) -> None:
        self.assertEqual(({}, [False]), self.decoded({**written(checks_document()), "passed": False}))

    def test_a_decode_that_checked_another_hash_than_its_branch_is_not_used_and_fails_the_record(self) -> None:
        for label, change in (("another hash", {"checked_hash": "b" * 64}), ("no checked hash", {"checked_hash": None})):
            with self.subTest(label):
                self.assertEqual(({}, [False]), self.decoded({**written(checks_document()), **change}))

    def test_a_decode_that_failed_gives_nothing_and_adds_no_failure_of_its_own(self) -> None:
        self.assertEqual(({}, []), self.decoded({**written(checks_document(failed={FAULT})), "passed": False}, code=1))

    def test_the_cases_stop_at_a_decode_whose_reply_was_not_taken(self) -> None:
        scratch = Path(tempfile.mkdtemp(prefix="bronze_decode_test_"))
        self.addCleanup(shutil.rmtree, scratch, ignore_errors=True)
        run = self.decoding({**written(checks_document()), "a field more": 1})
        run.scratch, run.out, run.cases = scratch, scratch / "out", (908,)
        run.nessie = SimpleNamespace(reference=lambda _: SimpleNamespace(hash=HASH), entries=lambda _: {})
        run.suffix = "0123ab"
        run.out.mkdir()
        reference = scratch / "reference.json"
        reference.write_text("{}")
        with mock.patch.object(self.module, "land", return_value=(None, reference, {})):
            self.module.run_cases(run, {})
        self.assertEqual([False, False], [item.passed for item in run.record.observations])
        self.assertEqual("decode on a private branch", run.record.observations[-1].case)


RUN_HEX_ID = "0123abcd"
REPLY = "RESULT {}\n"


class OneOffContainers(unittest.TestCase):
    """``Run.container`` through the gate's one-off (``proven_gate.one_off``) with the engine stood in: the launch is marked before it runs, a survivor
    of an exit 125 or an interrupt is removed by the teardown's shared removal, and a launch with no answer or none at all gives the callers a failed exit
    and no reply."""

    def setUp(self) -> None:
        self.module = runner()
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="bronze_decode_one_off_")))
        self.registry = run_registry.Registry(folder, RUN_HEX_ID)
        self.engine = Engine()
        self.decoder: Any = object.__new__(self.module.Run)
        self.decoder.project, self.decoder.containers, self.decoder.registry = self.module.project_of(RUN_HEX_ID), 0, self.registry
        self.marked: list[bool] = []
        self.enterContext(mock.patch.object(run_registry, "local_docker", lambda _: self.engine))

    def launched(self, answer: Callable[[list[str]], CompletedProcess[str]], status: str = "exited") -> tuple[int, str, str]:
        def job(words: list[str], _stdin: str | None) -> tuple[int, str, str]:
            (entry,) = [entry for entry in self.registry.entries("container") if entry.name == words[words.index("--name") + 1]]
            self.marked.append(self.registry.sent(entry))
            done = answer(words)
            return done.returncode, done.stdout, done.stderr

        # Round 18 (rule G2): the gate creates, starts, reads and removes the one-off (``proven_gate.one_off``); the stand-in engine gives the one-off's
        # command to ``answer`` and shows it in the state ``status`` after it. Every other read, the volume listing too, goes to the shared engine.
        engine = OneOffEngine(job, other=lambda words: (*self.engine(words), ""), document=lambda found: {**found, "Status": status}, own_volumes=False)
        with mock.patch.object(proven_gate, "run_command", engine):
            code, both, out = self.decoder.container("image:1", [], ["-c", "pass"])
            return int(code), str(both), str(out)

    def survivor(self, words: list[str]) -> str:
        """The engine made the container and holds it, running, with the run's name and label."""
        name = words[words.index("--name") + 1]
        self.engine.add("container", name, words[words.index("--label") + 1], running=True)
        return name

    def teardown(self) -> list[bool]:
        held: list[bool] = []
        steps: Any = SimpleNamespace(remove=lambda _step, action: held.append(action()), run=SimpleNamespace(take=lambda *_: None))
        run_minimal.remove_registered(steps, run_registry.Cleaner(self.registry, self.engine), ("container",))
        return held

    def test_the_launch_is_marked_before_it_runs_under_the_run_s_name_and_label(self) -> None:
        code, both, out = self.launched(lambda words: CompletedProcess(words, 0, REPLY, ""))
        (entry,) = self.registry.entries("container")
        self.assertEqual(([True], 0, REPLY, REPLY), (self.marked, code, both, out))
        self.assertIn(RUN_HEX_ID, entry.name)
        self.assertEqual(f"{run_registry.COMPOSE_LABEL}={self.module.project_of(RUN_HEX_ID)}", entry.label)
        self.assertTrue(self.registry.owns(entry))

    def test_a_survivor_of_an_exit_125_or_an_interrupt_is_removed_by_its_name_and_label_at_the_teardown(self) -> None:
        def refused(words: list[str]) -> CompletedProcess[str]:
            self.survivor(words)
            return CompletedProcess(words, 125, "", "")

        def interrupted(words: list[str]) -> CompletedProcess[str]:
            self.survivor(words)
            raise KeyboardInterrupt

        # A start that exit 125 refused leaves the created container, which never ran.
        for label, answer, status in (("exit 125", refused, "created"), ("an interrupt", interrupted, "exited")):
            with self.subTest(label):
                self.setUp()
                try:
                    code = self.launched(answer, status)[0]
                except KeyboardInterrupt:
                    code = None
                (name,) = [item for _, item in self.engine.held]
                self.assertEqual([True], self.marked)
                self.assertNotEqual(0, code)
                self.assertEqual([True], self.teardown())
                self.assertEqual({}, self.engine.held)
                self.assertIn(name, self.engine.removed())

    def test_a_launch_with_no_answer_or_none_at_all_gives_a_failed_exit_and_no_reply(self) -> None:
        def lost(words: list[str]) -> CompletedProcess[str]:
            raise TimeoutExpired(words, 1)

        code, both, out = self.launched(lost)
        self.assertEqual((run_registry.LOST_EXIT, "", ""), (code, both, out))
        self.setUp()
        self.engine.broken_listing = True
        code, both, out = self.launched(lambda words: CompletedProcess(words, 0, REPLY, ""))
        self.assertEqual((run_registry.NOT_LAUNCHED, "", "", []), (code, both, out, self.marked))

    def test_no_reply_of_a_launch_that_failed_lost_its_answer_or_was_not_launched_is_read(self) -> None:
        record = run_minimal.MinimalRecord(
            feature="test", slug="bronze_decode", rerun="test", sources=(Path(str(self.module.__file__)),), gated=getattr(self.module, "GATED_CHECKS", None)
        )
        reply = "MOVED " + json.dumps({"908/ECG_II": 1}) + "\n"
        self.assertEqual((0, {"908/ECG_II": 1}), self.module.accepted_reply(record, 0, reply, self.module.moved_form((908,)), "MOVED "))
        for code in (run_registry.LOST_EXIT, run_registry.NOT_LAUNCHED, 125):
            with self.subTest(code=code):
                self.assertEqual((code, {}), self.module.accepted_reply(record, code, reply, self.module.moved_form((908,)), "MOVED "))
        self.assertEqual([], record.observations)


DUMP_TABLES = ("numeric_observations", "waveform_seconds", "tracks", "string_events")
DECODED = {name: {"rows": 1, "checksum": "c" * 16, "duplicate_keys": 0} for name in DUMP_TABLES}
SYNTHETIC_ROWS = {"numeric_observations": 12, "string_events": 2, "tracks": 5, "waveform_seconds": 3}
OVERLAP_ROWS = {"numeric_observations": 6, "string_events": 0, "tracks": 3, "waveform_seconds": 0}
MANIFEST_KEY = "landing/manifests/" + "d" * 64 + ".json"
# The one-off callers of run_cases and the checks whose evidence each one is.
CALLERS = {
    "library": ("independent read", "samples that rounding would move", "a changed payload and a changed waveform sample"),
    "parity": ("the stand-in for the library",),
    "bench": ("grouped and per-track reads",),
    "synthetic": ("four-byte integer tracks, a text track and a waveform before a second",),
    "overlap": ("tracks whose names end alike, of mixed formats",),
}
# Each failed answer of a one-off: the exit code, whether the container still wrote its files and whether its reply is still printed in full.
# Each failed answer of a one-off: its code, whether the files that an earlier write left are still there, and whether it printed its reply. A one-off that
# was not launched wrote nothing, and the files of the folder are the ones an earlier write left, so the check is judged on them and not on a missing file.
FAILED = (
    ("lost", run_registry.LOST_EXIT, True, False),
    ("not launched, with the files that an earlier write left", run_registry.NOT_LAUNCHED, True, False),
    ("an exit of its own", 2, True, True),
)
# The one line of the job's refusal of the substituted version: the row of the gate's refusal. The key and the cause that the gate found are in no line: that
# the gate refused before a payload was read is the read log's proof.
GATE_SUBSTITUTED = results.line("bronze_decode_gate_refused")


class LocalRows:
    """The rows of one Spark partition, computed once in this process: the stand-in for Spark's own parallel collection in ``job_decode``."""

    def __init__(self, rows: Any) -> None:
        self.rows = list(rows)

    def mapPartitions(self, function: Callable[[Any], Any]) -> LocalRows:
        return LocalRows(function(iter(self.rows)))

    def collect(self) -> list[Any]:
        return list(self.rows)


class LocalCounter:
    """A Spark accumulator in this process, added to with its own parameter."""

    def __init__(self, zero: Any, parameter: Any) -> None:
        self.parameter, self.value = parameter, parameter.zero(zero)

    def add(self, value: Any) -> None:
        self.value = self.parameter.addInPlace(self.value, value)


class LocalSession:
    """The stand-in for a Spark session: one partition in this process, no table written."""

    version = "local"

    def __init__(self) -> None:
        self.sparkContext = SimpleNamespace(parallelize=lambda rows, _slices: LocalRows(rows), accumulator=LocalCounter)

    def sql(self, _text: str) -> None:
        return None

    def stop(self) -> None:
        return None


def synthetic_land(land: Callable[..., Any], folder: Path) -> tuple[Any, Path, dict[str, tuple[str, str]]]:
    """Land a synthetic clinical table and a synthetic file of case 908 in ``folder`` with the runner's own ``land`` and the manifest that binds them."""
    source = folder.parent / f"synthetic_{folder.name}"
    source.mkdir(parents=True, exist_ok=True)
    clinical, case = source / "clinical_data.csv", source / "0908.vital"
    clinical.write_text("caseid,casestart,opstart,opend,caseend\n908,0,1,2,3\n")
    case.write_bytes(b"synthetic decoder input")
    landed: tuple[Any, Path, dict[str, tuple[str, str]]] = land(
        folder, {"clinical_data.csv": clinical, "vital_files/0908.vital": case}, {"vital_files/0908.vital": case.read_bytes()}
    )
    return landed


def job_words(landed: Path, reference: Path, log: Path, cases: tuple[int, ...]) -> list[str]:
    cases_text = ",".join(str(case) for case in cases)
    return ["--branch", BRANCH, "--cases", cases_text, "--manifest-reference", str(reference), "--landed-folder", str(landed), "--read-log", str(log)]


def job_decode(landed: Path, reference: Path, log: Path, cases: tuple[int, ...]) -> None:
    """The real Bronze job's ``decode`` on a landed folder, with its read log: every read is the job's own. Only Spark, Nessie, the tables written and the
    decoding of a file's tracks (which reads nothing) are stood in."""
    stand_ins = {
        (job, "build_session"): lambda *_: LocalSession(),
        (job, "nessie_client"): lambda: SimpleNamespace(config=lambda: None, create_branch=lambda *_: None, reference=lambda _: SimpleNamespace(hash=HASH)),
        (job, "write_table"): lambda _session, rows, _table: rows.collect(),
        (job, "table_facts"): lambda *_: {},
        (job, "read_memory_limit_mib"): lambda: 1,
        (job, "peak_memory_mib"): lambda: None,
        (job_passes, "case_problem"): lambda *_: None,
        (job_passes, "case_rows"): lambda *_: iter(()),
    }
    with contextlib.ExitStack() as stack:
        for (module, name), value in stand_ins.items():
            stack.enter_context(mock.patch.object(module, name, value))
        job.decode(job.parser().parse_args(job_words(landed, reference, log, cases)))


def job_refusal(landed: Path, reference: Path, log: Path, cases: tuple[int, ...]) -> tuple[int, str]:
    """The real Bronze job's ``main`` on a landed folder whose gate refuses before Spark starts: its exit code and its error stream."""
    error = io.StringIO()
    with mock.patch.object(job, "start_deadline"), contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(error):
        code = job.main(job_words(landed, reference, log, cases))
    return code, error.getvalue()


def plant_each_read(log: str) -> list[tuple[str, str]]:
    """One planted read log for each element of the expected set: each distinct read once fewer and once more, each at another version, then a read of
    another key and the log with its last line cut."""
    lines = log.splitlines()
    plants = []
    for read in dict.fromkeys(lines):
        fewer = list(lines)
        fewer.remove(read)
        key, version = read.split(" ")
        plants += [
            (f"{key} once fewer", "".join(f"{item}\n" for item in fewer)),
            (f"{key} once more", log + read + "\n"),
            (f"{key} at another version", log.replace(read + "\n", f"{key} {version}x\n", 1)),
        ]
    return [*plants, ("a read of another key", log + "landing/vital_files/5754.vital v0001\n"), ("the last line cut", log[:-1])]


def comparison_line() -> Callable[[Any, Any], str]:
    """The runner's own row form of a dump and of the independent read (``COMPARISON_FORM``): a key and the SHA-256 of its payload."""
    with tempfile.TemporaryDirectory(prefix="comparison_form_") as folder:
        script = Path(folder) / "comparison_form.py"
        script.write_text(runner().COMPARISON_FORM)
        line: Callable[[Any, Any], str] = runpy.run_path(str(script))["line"]
        return line


def dumped(folder: Path, *, changed: bool = False, proved: bool = True) -> str:
    """Write one row in each of the four files of a dump or a read in ``folder``, in the runner's own row form (``comparison_line``), and give its reply:
    with ``proved``, the line that proves the files whole. ``changed`` writes another payload for the numeric value and the waveform second, as the planted
    branch holds."""
    folder.mkdir(parents=True, exist_ok=True)
    line = comparison_line()
    for name in DUMP_TABLES:
        payload = "changed" if changed and name in ("numeric_observations", "waveform_seconds") else "payload"
        (folder / f"{name}.tsv").write_text(line([name], payload))
    return "WRITTEN " + json.dumps(dict.fromkeys(DUMP_TABLES, 1)) + "\n" if proved else ""


# The real parity program's run of each program text that a runner sends, as it ran here over the stand-in library (``parity_run``).
PARITY_RUNS: dict[tuple[str, ...], tuple[int, str, str]] = {}
PARITY_MODULE = "tests.fast.test_fake_vitaldb_parity"


def parity_run(program: list[str], folder: Path) -> tuple[int, str, str]:
    """The exit code, standard output and standard error of ``python`` with ``program`` here, as the Spark image runs it, over a library that is the stand-in
    (``tests.fast.fake_vitaldb``): the real test module runs whole, and its report is the real one."""
    key = tuple(program)
    if key not in PARITY_RUNS:
        library = folder / "library"
        library.mkdir(exist_ok=True)
        (library / "vitaldb.py").write_text("from tests.fast.fake_vitaldb import FakeVitalFile as VitalFile\n")
        root = Path(__file__).resolve().parents[2]
        environment = {**os.environ, "PYTHONPATH": f"{library}{os.pathsep}{root}", "PYTHONDONTWRITEBYTECODE": "1"}
        done = run_command(sys.executable, program, cwd=root, env=environment, timeout=120)
        PARITY_RUNS[key] = (done.returncode, done.stdout, done.stderr)
    return PARITY_RUNS[key]


def replaced(old: str, new: str) -> Callable[[str], str]:
    """A plant that replaces the first ``old`` of a text with ``new``."""
    return lambda text: text.replace(old, new, 1)


def parity_plants(report: str) -> list[tuple[str, Callable[[str], str]]]:
    """Rule S6: for each test line of the real report, the line gone, skipped and under another class; and the report's summary, end and form changed."""
    plants: list[tuple[str, Callable[[str], str]]] = []
    for line in [line for line in report.split("\n") if line.endswith(" ... ok")]:
        name = line.split(" ")[0]
        qualified = line[line.index("(") + 1 : line.index(")")]
        other = qualified.replace(f"{PARITY_MODULE}.", f"{PARITY_MODULE}.Copy", 1)
        plants += [
            (f"{name} gone", replaced(line + "\n", "")),
            (f"{name} skipped", replaced(line, line.removesuffix("ok") + "skipped 'planted'")),
            (f"{name} under another class", replaced(f"({qualified})", f"({other})")),
        ]
    first = next(line for line in report.split("\n") if line.endswith(" ... ok"))
    return [
        *plants,
        ("another count of tests", lambda text: re.sub(r"^Ran (\d+) ", lambda match: f"Ran {int(match.group(1)) + 1} ", text, flags=re.MULTILINE)),
        ("a last line that is not OK", lambda text: text.rstrip("\n").removesuffix("OK") + "OK (skipped=1)\n"),
        ("the report without its final newline", lambda text: text.rstrip("\n")),
        ("a test line twice", lambda text: text.replace(first + "\n", first + "\n" + first + "\n", 1)),
    ]


class CallerOutcomes(unittest.TestCase):
    """``run_cases`` with every service and one-off stood in: each check that a one-off's result is evidence for passes on that one-off's complete answer of
    this run, and fails on a lost answer, no launch or an exit of its own, whatever files or reply the one-off left; a dump or a read passes only with its own
    proof that it wrote its files whole; the gate's refusal passes only on the read log that the job writes before the gate."""

    def setUp(self) -> None:
        self.module = runner()
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="bronze_decode_callers_")))
        self.failing: dict[str, tuple[int, bool, bool]] = {}
        self.unproved: set[str] = set()
        self.dump_codes: dict[str, int] = {}
        # A change of the read log that the real job wrote (``None`` removes it), and an error stream in place of the job's own.
        self.gate_plant: Callable[[str], str | None] | None = None
        self.gate_error: str | None = None
        self.control_plant: Callable[[str], str | None] | None = None
        self.job_answers: dict[str, tuple[int, str]] = {}
        # Each dump folder's change of its numeric file after the dump wrote it, which gives the rows that its reply then says.
        self.dump_edits: dict[str, Callable[[Path], int]] = {}
        # A change of the real parity report, and whether the report comes on standard error alone.
        self.parity_plant: Callable[[str], str] | None = None
        self.parity_on_error = False

    def program(self, mounts: list[str], program: list[str]) -> tuple[str, str]:
        """The caller that ``program`` is, and its complete reply after it wrote its files."""
        out = self.folder / "out"
        if program[0] == "/out/bench.py":
            loads = 2 if program[1] == "per_track" else 1
            digests = dict.fromkeys(self.module.BENCH_KINDS, "e" * 64)
            cases = {case: {"header_reads": 1, "loads": loads, "seconds": 0.1, "rows": 1, "digests": digests} for case in json.loads(program[2])}
            return "bench", "BENCH " + json.dumps({**cases, "peak_mib": 1}) + "\n"
        caller, folder = (
            {"/cases": "library", "/out/synthetic_cases": "synthetic", "/out/overlap_cases": "overlap"}[program[2]],
            program[3].removeprefix("/out/"),
        )
        written = dumped(out / folder, proved=folder not in self.unproved)
        return caller, "MOVED " + json.dumps({"908/ECG_II": 0}) + "\n" + written

    def parity(self, program: list[str]) -> tuple[int, str, str]:
        """The real parity program's run (``parity_run``), with the report planted: both streams together and standard output, as ``container`` gives."""
        code, out, err = parity_run(program, self.folder)
        if self.parity_on_error:
            out, err = "", out + err
        if self.parity_plant is not None:
            out, err = (self.parity_plant(out), err) if "\nRan " in out else (out, self.parity_plant(err))
        if "parity" in self.failing:
            failed, _, printed = self.failing["parity"]
            return failed, out + err if printed else "", out if printed else ""
        return code, out + err, out

    def container(self, image: str, mounts: list[str], program: list[str], timeout: float = 0) -> tuple[int, str, str]:
        if PARITY_MODULE in " ".join(program):
            return self.parity(program)
        caller, reply = self.program(mounts, program)
        if caller not in self.failing:
            return 0, reply, reply
        code, files, printed = self.failing[caller]
        if not files and program[0] == "-c":
            for name in DUMP_TABLES:
                (self.folder / "out" / program[3].removeprefix("/out/") / f"{name}.tsv").unlink(missing_ok=True)
        return code, reply if printed else "", reply if printed else ""

    def script(self, name: str, text: str, *arguments: str) -> tuple[int, str, str, float]:
        if name == "dump.py":
            folder = arguments[1].removeprefix("/out/")
            reply = dumped(self.folder / "out" / folder, changed=folder == "spark_f", proved=folder not in self.unproved)
            if folder in self.dump_edits:
                rows = self.dump_edits[folder](self.folder / "out" / folder / "numeric_observations.tsv")
                reply = "WRITTEN " + json.dumps({**dict.fromkeys(DUMP_TABLES, 1), "numeric_observations": rows}) + "\n"
            return self.dump_codes.get(folder, 0), reply, "", 0.0
        if name == "shapes.py":
            return 0, "SHAPES " + json.dumps({"bytes": {"array_double": 1, "array_float": 1, "array_int": 1}, "rows": 1, "samples": 1}) + "\n", "", 0.0
        if arguments[1] == "duplicate":
            return 0, "PLANT " + json.dumps({"numeric_observations": {"rows": 2, "checksum": "c" * 16, "duplicate_keys": 1}}) + "\n", "", 0.0
        return 0, "", "", 0.0

    @staticmethod
    def planted(path: Path, plant: Callable[[str], str | None] | None) -> None:
        if plant is None:
            return
        text = plant(path.read_text())
        if text is None:
            path.unlink()
        else:
            path.write_text(text)

    def decode(self, branch: str, reference: str, cases: tuple[int, ...], **options: Any) -> tuple[int, dict[str, Any], str, float]:
        log = options.get("read_log", "")
        landed, out = self.folder / "scratch" / options.get("landed", "landed"), self.folder / "out"
        if reference == "reference_substituted.json":
            code, error = job_refusal(landed, out / reference, out / log, cases)
            self.job_answers["refusal"] = (code, error)
            self.planted(out / log, self.gate_plant)
            return code, {}, error if self.gate_error is None else self.gate_error, 0.0
        if log:
            job_decode(landed, out / reference, out / log, cases)
            self.planted(out / log, self.control_plant)
        tables = {
            "reference_synthetic.json": {name: {**DECODED[name], "rows": rows} for name, rows in SYNTHETIC_ROWS.items()},
            "reference_overlap.json": {name: {**DECODED[name], "rows": rows} for name, rows in OVERLAP_ROWS.items()},
        }.get(reference, DECODED)
        reads = {"numeric_load": 2 if options.get("passes") == "per_track" else 1, "waveform_load": 1}
        memory = {"memory_limit_mib": 4096, "largest_worker_peak_mib": 10, "container_peak_mib": 100}
        return 0, {"tables": tables, "branch_hash": "a" * 64, "library_reads": reads, **memory}, "", 1.0

    def cases(self) -> dict[str, bool]:
        """Every check of ``run_cases`` over the stand-ins, by its case."""
        scratch, out = self.folder / "scratch", self.folder / "out"
        for folder in (scratch, out):
            # As the run makes them: its own journaled folders, where it can copy a landed tree.
            if not folder.exists():
                data_cache.make_folder(folder)
        reference = self.folder / "reference.json"
        land = self.module.land
        record = run_minimal.MinimalRecord(
            feature="test", slug="bronze_decode", rerun="test", sources=(Path(str(self.module.__file__)),), gated=getattr(self.module, "GATED_CHECKS", None)
        )
        nessie = SimpleNamespace(reference=lambda name: SimpleNamespace(hash="a" * 64), entries=lambda name: [f"bronze.{table}" for table in DUMP_TABLES])
        run = SimpleNamespace(
            cases=(908,), scratch=scratch, out=out, cache=self.folder, image="spark:1", suffix="0123ab", record=record, nessie=nessie,
            decode=self.decode, container=self.container, script=self.script, create=lambda branch, source: None, last_output="",
        )  # fmt: skip
        paths = dict.fromkeys(("vital_files/0908.vital", "clinical_data.csv", "SHA256SUMS.txt"), reference)
        stand_ins = {
            # The runner's own landing of a synthetic clinical table and case file, read by the real job (``job_decode``, ``job_refusal``).
            "land": lambda folder, *_: synthetic_land(land, folder),
            "corrupt_files": lambda _: {},
            "corrupt_file_refusals": lambda *_: None,
            "packet_refusals": lambda *_: None,
            "caseend_of": lambda *_: 100,
            "synthetic_case": lambda *_, **__: b"synthetic",
            "overlap_case": lambda *_: b"overlap",
            "nessie_names": lambda _: ["main"],
        }
        with contextlib.ExitStack() as stack:
            for name, value in stand_ins.items():
                stack.enter_context(mock.patch.object(self.module, name, value, create=True))
            self.module.run_cases(run, paths)
        return {item.case: item.passed for item in record.observations}

    def test_each_check_passes_on_complete_answers(self) -> None:
        found = self.cases()
        checks = [case for cases in CALLERS.values() for case in cases] + ["rerun reconciles", "a substituted object version"]
        self.assertEqual({case: True for case in checks}, {case: found.get(case) for case in checks})

    def test_each_caller_s_checks_fail_on_a_lost_answer_no_launch_or_an_exit_of_its_own(self) -> None:
        for caller, checks in CALLERS.items():
            for label, code, files, printed in FAILED:
                with self.subTest(caller=caller, answer=label):
                    self.setUp()
                    self.failing = {caller: (code, files, printed)}
                    found = self.cases()
                    self.assertEqual({case: False for case in checks}, {case: found.get(case) for case in checks})
                    self.assertTrue(found["decode on a private branch"])

    def test_a_dump_or_a_read_without_its_own_proof_of_whole_files_is_no_answer(self) -> None:
        for folder, check in (
            ("library", "independent read"),
            ("spark_a", "independent read"),
            ("spark_a", "rerun reconciles"),
            ("spark_b", "rerun reconciles"),
            ("library", "a changed payload and a changed waveform sample"),
            ("spark_f", "a changed payload and a changed waveform sample"),
            ("library_s", "four-byte integer tracks, a text track and a waveform before a second"),
            ("spark_n", "tracks whose names end alike, of mixed formats"),
        ):
            with self.subTest(folder=folder, check=check):
                self.setUp()
                self.unproved = {folder}
                self.assertFalse(self.cases()[check])

    def test_the_parity_check_fails_on_each_test_line_of_the_real_report_planted(self) -> None:
        """Fix round 7 item 7 and rules S6 and S7: the check took any output that held "Parity" and a summary, so a report without a test, with a test under
        another class or cut passed, and the report was read from both streams together. The expected set is every test of the real module's report."""
        self.assertTrue(self.cases()["the stand-in for the library"])
        report = next(text for _, out, err in PARITY_RUNS.values() for text in (out, err) if "\nRan " in text)
        for label, plant in parity_plants(report):
            with self.subTest(report=label):
                self.setUp()
                self.parity_plant = plant
                self.assertFalse(self.cases()["the stand-in for the library"])
        with self.subTest(report="on standard error alone"):
            self.setUp()
            self.parity_on_error = True
            self.assertFalse(self.cases()["the stand-in for the library"])

    def test_a_dump_row_whose_digest_is_not_a_whole_sha256_fails(self) -> None:
        """Fix round 7 item 7 and rule S7: a row was whole with any two fields, so two dumps whose digests were cut alike reconciled."""

        def edited(change: Callable[[str], str]) -> Callable[[Path], int]:
            def edit(path: Path) -> int:
                rows = [line.split("\t") for line in path.read_text().splitlines()]
                path.write_text("".join(f"{key}\t{change(digest)}\n" for key, digest in rows))
                return len(rows)

            return edit

        self.assertTrue(self.cases()["rerun reconciles"])
        for label, change in (
            ("a digest cut by one character", lambda digest: digest[:-1]),
            ("a digest one character longer", lambda digest: digest + "0"),
            ("a digest in capitals", str.upper),
            ("a digest that is not hexadecimal", lambda digest: "g" + digest[1:]),
        ):
            with self.subTest(row=label):
                self.setUp()
                self.dump_edits = {"spark_a": edited(change), "spark_b": edited(change)}
                self.assertFalse(self.cases()["rerun reconciles"])

    def test_the_rerun_does_not_reconcile_with_a_first_dump_that_failed(self) -> None:
        for code in (1, run_registry.LOST_EXIT):
            with self.subTest(code=code):
                self.setUp()
                self.dump_codes = {"spark_a": code}
                self.assertFalse(self.cases()["rerun reconciles"])

    def test_the_read_logs_that_pass_are_the_ones_the_real_job_writes(self) -> None:
        """Fix round 7 item 1 and rule S6: the expected read logs were written by hand (each payload once, the manifest once), so every correct decode failed:
        the real job reads the manifest twice (in ``verify_inputs`` and again in the gate's ``verify_before_read``) and each case file once in the structural
        check and once in each pass. Here the logs are the real job's own, from its ``decode`` and its gate's refusal on a landed folder."""
        found = self.cases()
        self.assertEqual(self.job_answers["refusal"], (1, GATE_SUBSTITUTED))
        self.assertEqual(
            {"payload reads of the control": True, "a substituted object version": True},
            {case: found[case] for case in ("payload reads of the control", "a substituted object version")},
        )

    def test_the_control_fails_on_each_read_planted_in_or_out_of_the_real_job_s_log(self) -> None:
        """Rule S6: one planted log for each element of the expected set (``plant_each_read``) and the log removed or emptied."""
        self.cases()
        real = (self.folder / "out" / "reads_good.txt").read_text()
        for label, log in [*plant_each_read(real), ("no read log", None), ("an empty read log", "")]:
            with self.subTest(log=label):
                self.setUp()
                self.control_plant = lambda _, log=log: log
                self.assertFalse(self.cases()["payload reads of the control"])

    def test_the_gate_refusal_fails_on_each_read_planted_in_or_out_of_the_real_job_s_log_or_another_line(self) -> None:
        """Rule S6: one planted log for each element of the refusal's expected set, and every line of the error stream other than the gate's own."""
        self.cases()
        real = (self.folder / "out" / "reads_substituted.txt").read_text()
        for label, log in [*plant_each_read(real), ("no read log", None), ("an empty read log", "")]:
            with self.subTest(log=label):
                self.setUp()
                self.gate_plant = lambda _, log=log: log
                self.assertFalse(self.cases()["a substituted object version"])
        for label, error in (
            ("another refusal of the job", results.line("bronze_decode_refused_case_check_incomplete")),
            ("the gate's line with a cause and a key", GATE_SUBSTITUTED.replace("\n", ": requested key 2: version_substituted\n")),
            ("the gate's words in another refusal", "bronze_decode: refused: GateRefused: gate refused the run\n"),
            ("the gate's line twice", GATE_SUBSTITUTED * 2),
        ):
            with self.subTest(refusal=label):
                self.setUp()
                self.gate_error = error
                self.assertFalse(self.cases()["a substituted object version"])

    def test_a_dump_compares_as_a_multiset_of_whole_rows(self) -> None:
        """Fix round 6 item 4 and rule S5: a duplicate row was dropped by a comparison by key, and a cut last row with an unchanged line count passed."""

        def duplicate(path: Path) -> int:
            path.write_text(path.read_text() * 2)
            return 2

        def cut(path: Path) -> int:
            path.write_text(path.read_text()[:-4])
            return 1

        for folder, edit, checks in (
            ("spark_a", duplicate, ("independent read", "rerun reconciles")),
            ("spark_f", cut, ("a changed payload and a changed waveform sample",)),
            ("spark_a", cut, ("independent read", "rerun reconciles")),
        ):
            with self.subTest(folder=folder, edit=edit.__name__):
                self.setUp()
                self.dump_edits = {folder: edit}
                found = self.cases()
                self.assertEqual(dict.fromkeys(checks, False), {check: found[check] for check in checks})


if __name__ == "__main__":
    unittest.main()

"""The Gold dimensions and signal profile runners record through the sealed helper only (fix round 7, owner decision D).

The runners stay untracked, so each test skips when its runner is not on this machine. Docker, Nessie and Spark are stand-ins. The syntax guard (``sink_leaks``)
reads both runners in ``tests/fast/test_outcome_acceptance.py``. This module tests what the guard cannot see: which replies reach a record at all.

Failure modes covered here:

- Gold recorded the member counts of a build reply before Nessie had confirmed its branch hash (``dim_case`` members), and a build reply reached a record as
  text. A value of a reply reaches a record only as a flag, a fixed code or a confirmed ID.
- Gold saved the IDs of a build and merged after its first build observation failed: a failed observation returns nothing.
- The profile runner recorded fields of the ``RESULT`` line of a job that exited 1. A failed reply is discarded entirely, in both runners.
- The profile filter dropped ``STEP first_read 31337`` and the wrong-pin checks passed. A dropped step or pin line of the stand-in is counted, and a case that
  expects exact lines refuses a run that dropped one.
- The profile and Gold adapters accepted lines that the producer never prints (``grid_rule_rows: 1 row``, the split-only ``sample_file: failed``) and raised
  ``ValueError`` on a count of 4,301 digits. Only the producer's reachable forms pass, and the digits of a count are bounded before the conversion.
- Gold had a loader predicate of its own beside the one of the Silver cases runner.
"""

from __future__ import annotations

import ast
import contextlib
import io
import json
import tempfile
import unittest
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock

from scripts import results
from spark import split_table
from spark.profile.run import SOURCE_NAMES, Outcome
from spark.profile.tables import GRID_RULE, PROFILE_TABLES, UNSCORED
from tests.e2e.run_record import Record
from tests.fast import run_minimal
from tests.fast.test_runner_gold_sealed import gold_record, healthy_result, run_registry_stand_in, runner, texts
from tests.fast.test_runner_setup_builds import stand_in_stack

HUGE = "9" * 4301
MEMBERS = 4417
ROOT = Path(__file__).resolve().parents[2]


def saved(record: Record) -> str:
    return json.dumps(asdict(record), default=str)


class GoldBuildObservation(unittest.TestCase):
    """The first build of Gold records flags only, and saves IDs and returns the build only when its observation passed."""

    def setUp(self) -> None:
        self.module = runner("gold_dimensions")
        self.names = [item.name for item in self.module.DIMENSIONS if not item.sealed]

    def run_of(self, answer: dict[str, Any], *, head: str = "b" * 64, code: int = 0, left: list[str] | None = None) -> tuple[Any, Record]:
        record = gold_record()
        run = self.module.GoldRun.__new__(self.module.GoldRun)
        run.registry, run.labels, run.taken = run_registry_stand_in(), {}, set()
        run.record, run.trunk = record, "p7_trunk_x1"
        run.gold = SimpleNamespace(gold=lambda mode, branch, **__: (code, answer, branch, 0.1), unknown_lines=0, last_codes="")
        run.stack = SimpleNamespace(spark_containers=lambda: left or [])
        run.nessie = SimpleNamespace(entries=lambda branch: {item.table: 1 for item in self.module.DIMENSIONS})
        run.head = lambda branch: head if branch != "p7_trunk_x1" else "a" * 64
        run.table_snapshot = lambda branch, table: 7
        run.name = lambda base: f"p7_{base}_x1"
        return run, record

    def control(self, run: Any) -> Any:
        with contextlib.redirect_stdout(io.StringIO()):
            return run.control()

    def counted(self, **edits: Any) -> dict[str, Any]:
        found = healthy_result(self.module)
        return {**found, "members": {name: MEMBERS for name in self.names}, **edits}

    def test_the_member_counts_of_a_build_reply_are_never_recorded_even_when_nessie_confirms_it(self) -> None:
        run, record = self.run_of(self.counted())
        self.assertTrue(self.control(run))
        self.assertNotIn(str(MEMBERS), texts(record))
        self.assertNotIn(str(MEMBERS), saved(record))

    def test_the_member_counts_of_a_build_reply_whose_branch_hash_nessie_rejects_are_never_recorded(self) -> None:
        run, record = self.run_of(self.counted(), head="c" * 64)
        self.assertFalse(self.control(run))
        self.assertNotIn(str(MEMBERS), texts(record))
        self.assertNotIn(str(MEMBERS), saved(record))

    def test_a_build_whose_first_observation_fails_saves_no_id_and_returns_nothing(self) -> None:
        wrong: dict[str, dict[str, Any]] = {
            "another outcome": {"outcome": "unchanged"},
            "a write indicator that is false": {"written": {name: False for name in self.names}},
            "a base hash that is not the trunk's": {"base_hash": "d" * 64},
        }
        for label, edits in wrong.items():
            with self.subTest(label):
                run, record = self.run_of(self.counted(**edits))
                self.assertFalse(self.control(run))
                self.assertFalse(record.observations[0].passed)
                self.assertEqual(1, len(record.observations), "nothing was observed after the first failed observation")
        with self.subTest("a container left"):
            run, record = self.run_of(self.counted(), left=["spark"])
            self.assertFalse(self.control(run))
            self.assertEqual(1, len(record.observations))

    def test_the_first_build_is_never_merged_after_its_observation_failed(self) -> None:
        merges: list[tuple[Any, ...]] = []
        run, _ = self.run_of(self.counted(outcome="unchanged"))
        run.read_dimensions = lambda built: True
        run.verify_and_merge = lambda *arguments, **_: merges.append(arguments)
        run.rebuild = run.planted_faults = run.nights = run.bounded = lambda: None
        run.setup = lambda: True
        with contextlib.redirect_stdout(io.StringIO()):
            self.module.cases(run)
        self.assertEqual([], merges)

    def test_a_trunk_or_a_branch_that_is_not_a_reference_name_saves_no_fact_and_stops_the_run(self) -> None:
        for label, trunk, name in (("a trunk", "trunk", "p7_gold_x1"), ("a trunk with a space", "p7 trunk", "p7_gold_x1"), ("a branch", "p7_trunk_x1", "gold")):
            with self.subTest(label):
                run, record = self.run_of(healthy_result(self.module))
                run.trunk = trunk
                run.name = lambda base, name=name: name
                run.head = lambda branch, trunk=trunk: "a" * 64 if branch == trunk else "b" * 64
                self.assertFalse(self.control(run))
                self.assertEqual("b" * 64 in saved(record), False)


class GoldFailedReplies(unittest.TestCase):
    """A job that did not exit 0 returns an empty reply: no field of its ``RESULT`` line reaches a record."""

    def setUp(self) -> None:
        self.module = runner("gold_dimensions")

    def job(self, code: int, reply: dict[str, Any] | None = None, *, product_beside_failure: bool = False) -> tuple[int, dict[str, Any], str, float]:
        record = gold_record()
        directory = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gold_failed_")))
        stack = self.module.GoldStack(Path("compose"), "proj_x1", directory, record)

        def answer(program: str, arguments: list[str], **_: Any) -> Any:
            if "--entrypoint" not in arguments:
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            line = json.dumps(reply if reply is not None else {"mode": "verify", "branch": "b", "members": MEMBERS})
            product = f"RESULT {line}\n" if code == 0 or product_beside_failure else ""
            return SimpleNamespace(returncode=code, stdout=product, stderr=results.line("gold_dimensions_branch_missing" if code else "exited_0"))

        with mock.patch.object(self.module.base, "run_command", side_effect=answer):
            exit_code, result, _, seconds = stack.gold("verify", "b")
        return exit_code, result, stack.last_codes, seconds

    def test_a_failed_job_gives_no_reply_and_its_codes_are_kept(self) -> None:
        code, result, err, _ = self.job(1)
        self.assertEqual((1, {}), (code, result))
        self.assertEqual(results.line("gold_dimensions_branch_missing"), err)

    def test_a_result_line_beside_a_failure_is_no_whole_reply_and_none_of_it_is_kept(self) -> None:
        code, result, err, _ = self.job(1, product_beside_failure=True)
        self.assertEqual((1, {}, ""), (code, result, err))

    def test_the_result_line_of_a_job_that_exited_0_is_returned(self) -> None:
        reply = verify_reply(self.module)
        code, result, _, _ = self.job(0, reply)
        self.assertEqual((0, reply), (code, result))

    def test_a_result_line_outside_the_closed_form_fails_a_job_that_exited_0(self) -> None:
        code, result, _, _ = self.job(0)
        self.assertEqual((1, {}), (code, result))


def profile_document(mode: str, branch: str, *, pinned: bool) -> dict[str, Any]:
    """The reply of the profile job as ``spark.jobs.signal_profile`` builds it: the fields of its command and the facts of a real ``Outcome``."""
    held = "a" * 64
    table = SimpleNamespace(snapshot_id=1, fingerprint=SimpleNamespace(rows=1, digest="d"), unscored=None)
    unscored = SimpleNamespace(snapshot_id=1, fingerprint=table.fingerprint, unscored=SimpleNamespace(cutoffs=1, waveform=1, numeric=1, either=1, no_grid=0))
    outcome = Outcome(
        outcome="written" if mode == "build" else "verified",
        checked_hash=held,
        write_hash=held if mode == "build" else None,
        branch_hash=held,
        source=cast(
            Any, SimpleNamespace(snapshots=(1,) * len(SOURCE_NAMES), facts=SimpleNamespace(numeric_rows=1, waveform_rows=1, tracks=1, arterial_cases=1))
        ),
        tables=cast(Any, {name: unscored if name == UNSCORED.name else table for name in PROFILE_TABLES}),
        fingerprints=cast(Any, {name: table.fingerprint for name in PROFILE_TABLES}),
        pinned=pinned,
        rule=cast(Any, SimpleNamespace(rule=SimpleNamespace(rule_version="v1", split_snapshot_id=1), snapshot_id=1)),
        rule_written=mode == "build",
    )
    command = {"mode": mode, "branch": branch, "base_hash": held if mode == "build" else None, "pinned_release": pinned, "job": "signal_profile"}
    names = [f"silver.{name}" for name in (GRID_RULE.name, *PROFILE_TABLES)]
    return dict(json.loads(json.dumps({**command, "tables": names, **outcome.facts()})))


def verify_reply(module: Any, **edits: Any) -> dict[str, Any]:
    """The result of a Gold verify of the branch ``b`` as the job prints it."""
    open_names = [item.name for item in module.DIMENSIONS if not item.sealed]
    return {
        **healthy_result(module),
        "mode": "verify",
        "branch": "b",
        "outcome": "verified",
        "base_hash": None,
        "written": {n: False for n in open_names},
        **edits,
    }


class GoldContradictoryReplies(unittest.TestCase):
    """A reply that names another mode or another branch than the one that was asked is refused at the launcher, which fails the call, so no verify gate
    accepts it and nothing is merged."""

    def setUp(self) -> None:
        self.module = runner("gold_dimensions")

    def stack(self, reply: dict[str, Any], code: int = 0) -> Any:
        record = gold_record()
        directory = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gold_contra_")))
        stack = self.module.GoldStack(Path("compose"), "proj_x1", directory, record)

        def answer(program: str, arguments: list[str], **_: Any) -> Any:
            if "--entrypoint" not in arguments:
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            # A job of the project ends with one row of the result table, and the runner credits its product only with that whole reply (rule E9.7).
            return SimpleNamespace(returncode=code, stdout="RESULT " + json.dumps(reply) + "\n", stderr=results.line(results.BY_STATUS[code]))

        self.enterContext(mock.patch.object(self.module.base, "run_command", side_effect=answer))
        return stack

    def test_a_reply_of_another_mode_or_another_branch_is_discarded_and_fails_the_call(self) -> None:
        healthy = verify_reply(self.module)
        for label, reply, wanted in (
            ("healthy", healthy, True),
            ("another mode", {**healthy, "mode": "build"}, False),
            ("another branch", {**healthy, "branch": "other"}, False),
            ("no mode", {key: value for key, value in healthy.items() if key != "mode"}, False),
            ("no branch", {key: value for key, value in healthy.items() if key != "branch"}, False),
        ):
            with self.subTest(label):
                code, result, _, _ = self.stack(reply).gold("verify", "b")
                self.assertEqual((0, reply) if wanted else (1, {}), (code, result))

    def test_the_branch_that_was_passed_to_the_job_is_the_one_that_the_reply_must_name(self) -> None:
        stack = self.stack(verify_reply(self.module, branch="argument"))
        self.assertEqual({}, stack.gold("verify", "b")[1])
        stack = self.stack(verify_reply(self.module, branch="argument"))
        self.assertEqual("argument", stack.gold("verify", "b", branch_argument="argument")[1]["branch"])
        stack = self.stack(verify_reply(self.module, branch="b"))
        self.assertEqual({}, stack.gold("verify", "b", branch_argument="argument")[1])

    def test_a_build_reply_of_another_mode_is_discarded_too(self) -> None:
        reply = {**healthy_result(self.module), "mode": "verify"}
        self.assertEqual({}, self.stack(reply).gold("build", "branch", base_branch="trunk")[1])
        self.assertEqual(healthy_result(self.module), self.stack(healthy_result(self.module)).gold("build", "branch", base_branch="trunk")[1])

    def verified(self, reply: dict[str, Any]) -> tuple[Any, list[Any], Record]:
        stack = self.stack(reply)
        record = stack.record
        run = self.module.GoldRun.__new__(self.module.GoldRun)
        run.registry, run.labels, run.taken = run_registry_stand_in(), {}, set()
        merges: list[Any] = []
        run.record, run.gold, run.trunk = record, stack, "p7_trunk_x1"
        run.head = lambda branch: "b" * 64

        def merge(*arguments: Any, **keywords: Any) -> str:
            merges.append((arguments, keywords))
            return "m" * 64

        run.merge = merge
        return run, merges, record

    def test_a_verify_gate_merges_a_healthy_reply_and_merges_nothing_for_a_contradictory_one(self) -> None:
        healthy = verify_reply(self.module)
        for label, reply, wanted in (
            ("healthy", healthy, True),
            ("a build reply to a verify", {**healthy, "mode": "build"}, False),
            ("a reply for another branch", {**healthy, "branch": "other"}, False),
        ):
            with self.subTest(label):
                run, merges, record = self.verified(reply)
                self.assertEqual("m" * 64 if wanted else None, run.verify_and_merge("b", "message"))
                self.assertEqual(1 if wanted else 0, len(merges))
                self.assertEqual(wanted, record.observations[0].passed, texts(record))


class GoldLines(unittest.TestCase):
    """The adapter reads only the job's rows of the result table: a line with a detail or a count is dropped, whatever its length."""

    def setUp(self) -> None:
        self.module = runner("gold_dimensions")

    def test_a_detail_line_of_any_length_is_dropped_and_raises_nothing(self) -> None:
        for line in (f"key_rule: dim_case, {HUGE} members", f"unknown_member: dim_track, {HUGE} rows", f"source_missing: {HUGE} tables"):
            with self.subTest(line=line[:30]):
                self.assertEqual([], self.module.codes(f"gold_dimensions: {line}\n", 1))

    def test_the_split_only_codes_are_dropped(self) -> None:
        for line in ("sample_file: failed", "sample_empty: failed", "bad_subjectid: failed"):
            with self.subTest(line=line):
                self.assertEqual([], self.module.codes(f"gold_dimensions: {line}\n", 1))

    def test_the_runner_has_no_loader_predicate_of_its_own(self) -> None:
        source = (ROOT / "tests" / "e2e" / "gold_dimensions.py").read_text()
        self.assertNotIn("LOAD_FLAGS", source)
        self.assertNotIn("set(result) ==", source)
        self.assertIn("loader_answered(", source)


class ProfileFailedReplies(unittest.TestCase):
    """A profile job or stand-in that did not exit 0 returns an empty reply, and the codes of its stream are kept."""

    OUT = 'RESULT {"outcome": "written", "rows": {"signal_profile": 31337}, "development": {"numeric_rows": 31337}}\n'
    LOADED = {"rows": {"numeric": 31337, "waveform": 1, "tracks": 1}, "arterial_track_of_the_plant_case": 1}

    def setUp(self) -> None:
        self.module = runner("signal_profile")

    def test_the_result_line_of_a_failed_job_is_discarded_entirely(self) -> None:
        for arguments, err in (
            (["-m", "spark.jobs.signal_profile", "build", "--branch", "b"], "signal_profile: usage\n"),
            (["/data/stand_in.py", "load", "b"], "STEP pin_check\n"),
        ):
            for code in (1, 2, 124):
                with self.subTest(arguments=arguments[:2], code=code):
                    stack, _, _ = stand_in_stack(self, self.module, None, code, out=self.OUT, err=err)
                    got, result, kept, _ = stack.job(arguments)
                    self.assertEqual((code, {}), (got, result))
                    self.assertEqual(err, kept)

    def test_the_result_line_of_a_job_that_exited_0_is_returned(self) -> None:
        stack, _, _ = stand_in_stack(self, self.module, None, 0, out="RESULT " + json.dumps(self.LOADED) + "\n", err="")
        _, result, _, _ = stack.stand_in("load", "b")
        self.assertEqual(31337, result["rows"]["numeric"])

    def test_a_reply_of_another_mode_or_another_branch_is_discarded_by_the_profile_launcher_and_fails_the_call(self) -> None:
        healthy = profile_document("verify", "b", pinned=True)
        for label, reply, wanted in (
            ("healthy", healthy, True),
            ("another mode", {**healthy, "mode": "build"}, False),
            ("another branch", {**healthy, "branch": "other"}, False),
            ("no mode", {"branch": "b"}, False),
            ("no branch", {"mode": "verify"}, False),
        ):
            with self.subTest(label):
                stack, _, _ = stand_in_stack(self, self.module, None, 0, out="RESULT " + json.dumps(reply) + "\n", err="")
                code, result, _, _ = stack.profile("verify", "b", pinned=True)
                self.assertEqual((0, reply) if wanted else (1, {}), (code, result))
        built = profile_document("build", "b", pinned=False)
        stack, _, _ = stand_in_stack(self, self.module, None, 0, out="RESULT " + json.dumps(built) + "\n", err="")
        self.assertEqual(built, stack.profile("build", "b", base="trunk")[1])

    def test_the_independent_read_takes_a_reply_with_the_columns_of_the_grid_rule_table(self) -> None:
        kinds: dict[str, Any] = {"bigint": 1, "int": 1, "double": 1.0, "string": "a", "boolean": True, "timestamp": "2026-01-01 00:00:00"}
        reply = {
            "profile": dict.fromkeys(("expected_rows", "stored_rows", "absent", "extra", "value_mismatch", "share_mismatch"), 1),
            "development": dict.fromkeys(("numeric_rows", "waveform_rows", "tracks"), 1),
            "arterial": {},
            "grid": {},
            "unscored": [],
            "count_names_equal": True,
            "development_values_equal": True,
            "expected_equal": True,
            "sealed_values_empty": True,
            "count_flags": ["True"],
            "rule": [{name: kinds[kind] for name, kind in GRID_RULE.columns}],
            "schema": {name: [["a", "b"]] for name in ("signal_profile", "unscored_share", "source_counts", "warning_grid_rule")},
        }
        stack, _, _ = stand_in_stack(self, self.module, None, 0, out="RESULT " + json.dumps(reply) + "\n", err="")
        stack.write_spec({"dev_cases": []})
        self.assertEqual((0, reply), stack.stand_in("dump", "b")[:2])

    def test_a_reply_with_a_number_too_large_is_the_one_fixed_refusal(self) -> None:
        document = {**profile_document("verify", "b", pinned=False), "unscored": {"extra": 0}}
        out = "RESULT " + json.dumps(document).replace('"extra": 0', '"extra": 1e999') + "\n"
        stack, _, _ = stand_in_stack(self, self.module, None, 0, out=out, err="")
        self.assertEqual((1, {}), stack.profile("verify", "b")[:2])
        self.assertIn("the reply of a job", [item.case for item in stack.record.observations])

    def test_an_observation_of_a_failed_build_holds_no_field_of_its_reply(self) -> None:
        record = run_minimal.MinimalRecord(feature="test", slug="signal_profile", rerun="none", sources=(Path(str(self.module.__file__)),))
        stack, _, _ = stand_in_stack(self, self.module, None, 1, out=self.OUT, err="")
        run = self.module.Run.__new__(self.module.Run)
        run.registry, run.labels, run.taken = run_registry_stand_in(), {}, set()
        run.record, run.stack, run.trunk = record, stack, "trunk"
        run.name = lambda base: base
        run.head = lambda branch: "a" * 64
        stack.spark_containers = lambda: []
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertFalse(run.control())
        for text in (texts(record), saved(record)):
            self.assertNotIn("31337", text)


class ProfileDroppedSteps(unittest.TestCase):
    """A step or pin line of the stand-in that the filter drops is counted, and a case that expects exact lines refuses a run that dropped one."""

    DROPPED = "STEP pin_check\nSTEP first_read 31337\npin_mismatch: clinical_data\n"

    def setUp(self) -> None:
        self.module = runner("signal_profile")

    def test_a_dropped_step_or_pin_line_of_the_stand_in_is_counted(self) -> None:
        for stream, wanted in (
            ("STEP pin_check\npin_mismatch: clinical_data\n", 0),
            (self.DROPPED, 1),
            ("STEP first_read 31337\n", 1),
            ("pin_mismatch: clinical_data 31337\n", 1),
            ("pin_mismatch: 31337\n", 1),
            ("STEP\n", 1),
            ("STEP first_read 31337\nSTEP anything\npin_ok\n", 3),
            ("WARN jvm 31337\nTraceback (most recent call last):\nsomething STEP first_read\n", 0),
        ):
            with self.subTest(stream=stream[:40]):
                kept, dropped = self.module.Stack.known_lines(["/data/stand_in.py", "load_clinical", "b"], stream, 1)
                self.assertEqual(wanted, dropped)
                for line in kept:
                    self.assertTrue(self.module.STAND_IN_LINE.fullmatch(line))

    def test_a_line_of_the_old_diagnostic_shape_is_dropped_and_counted_on_every_exit_code(self) -> None:
        # The job prints no diagnostic line any more (the output boundary shows one row of the result table), so the runner accepts none.
        job = ["-m", "spark.jobs.signal_profile"]
        stream = "signal_profile: internal_error\nsignal_profile: internal_error class=builtins.KeyError frames=spark/result_file.py:ending\n"
        for status in (0, 1, 2, 70):
            with self.subTest(status=status):
                self.assertEqual((["signal_profile: internal_error"], 1), self.module.Stack.known_lines(job, stream, status))

    def test_the_stack_keeps_the_count_for_the_case(self) -> None:
        stack, _, _ = stand_in_stack(self, self.module, None, 1, out="", err=self.DROPPED)
        stack.job(["/data/stand_in.py", "load_clinical", "b"])
        self.assertEqual(1, stack.unknown_lines)

    def wrong_pin(self, unknown: int) -> list[bool]:
        record = run_minimal.MinimalRecord(feature="test", slug="signal_profile", rerun="none", sources=(Path(str(self.module.__file__)),))
        run = self.module.Run.__new__(self.module.Run)
        run.registry, run.labels, run.taken = run_registry_stand_in(), {}, set()
        run.record = record
        run.fork = lambda base, label: label
        run.head = lambda branch: "h"
        run.name = lambda base: base
        run.nessie = SimpleNamespace(entries=lambda branch: {})
        names = {"load_clinical": "clinical_data", "load_track_list": "track_list"}
        run.stand = lambda mode, branch, **values: (1, {}, f"STEP pin_check\npin_mismatch: {names[mode]}\n", 0.1)
        run.stack = SimpleNamespace(unknown_lines=unknown)
        run.wrong_pin()
        return [item.passed for item in record.observations]

    def test_the_wrong_pin_cases_pass_with_the_clean_lines_and_fail_when_a_step_line_was_dropped(self) -> None:
        self.assertEqual([True, True], self.wrong_pin(0))
        self.assertEqual([False, False], self.wrong_pin(1))

    def test_the_whole_chain_from_the_stream_to_the_case_refuses_a_dropped_step(self) -> None:
        stack, _, _ = stand_in_stack(self, self.module, None, 1, out="", err=self.DROPPED)
        record = run_minimal.MinimalRecord(feature="test", slug="signal_profile", rerun="none", sources=(Path(str(self.module.__file__)),))
        run = self.module.Run.__new__(self.module.Run)
        run.registry, run.labels, run.taken = run_registry_stand_in(), {}, set()
        run.record, run.stack = record, stack
        run.fork = lambda base, label: label
        run.head = lambda branch: "h"
        run.name = lambda base: base
        run.nessie = SimpleNamespace(entries=lambda branch: {})
        run.stand = lambda mode, branch, **values: stack.job(["/data/stand_in.py", mode, branch])
        run.wrong_pin()
        self.assertEqual([False, False], [item.passed for item in record.observations])


class ProfileLines(unittest.TestCase):
    """The profile adapter keeps the lines that the profile job can reach, and raises nothing on a count of any length."""

    PREFIX = "signal_profile: "

    def setUp(self) -> None:
        self.module = runner("signal_profile")

    def test_a_count_of_4301_digits_is_dropped_and_raises_nothing(self) -> None:
        for line in (f"counts_rows: {HUGE} rows", f"profile_rows_differ: {HUGE} rows", f"table_missing: {HUGE} tables", f"grid_rule_rows: {HUGE} rows"):
            with self.subTest(line=line[:30]):
                self.assertFalse(self.module.known_line(line))
                self.assertEqual([], self.module.codes(f"{self.PREFIX}{line}\n"))

    def test_a_count_is_bounded_by_its_digits_before_it_is_converted(self) -> None:
        digits = self.module.MAX_COUNT_DIGITS
        self.assertTrue(self.module.known_line(f"profile_rows_differ: {'9' * digits} rows"))
        self.assertFalse(self.module.known_line(f"profile_rows_differ: {'9' * (digits + 1)} rows"))
        self.assertFalse(self.module.known_line(f"profile_rows_differ: 0{'9' * digits} rows"))

    def test_a_stored_rule_table_with_one_row_is_never_a_row_count_refusal(self) -> None:
        self.assertFalse(self.module.known_line("grid_rule_rows: 1 row"))
        self.assertEqual([], self.module.codes(f"{self.PREFIX}grid_rule_rows: 1 row\n"))
        for count, noun in ((0, "rows"), (2, "rows"), (3, "rows")):
            line = f"grid_rule_rows: {count} {noun}"
            with self.subTest(line=line):
                self.assertTrue(self.module.known_line(line))

    def test_the_refusal_of_a_split_row_that_is_not_in_form_is_kept_as_the_exact_line(self) -> None:
        """``table_row: failed`` is printed by the job's own split check (``ProfileLake.development_problems``): the adapter keeps it and no other form."""
        self.assertEqual({"table_row"}, emitted_by_the_job())
        self.assertIn("table_row", self.module.FLAG_CODES)
        self.assertTrue(self.module.known_line("table_row: failed"))
        self.assertEqual(["table_row: failed"], self.module.codes(f"{self.PREFIX}table_row: failed\n"))
        for line in (
            "table_row: 1 row",
            "table_row: 3 rows",
            "table_row: 0 rows",
            "table_row: failed 3",
            "table_row:failed",
            "table_row: FAILED",
            "table_rows: failed",
        ):
            with self.subTest(line=line):
                self.assertFalse(self.module.known_line(line))
                self.assertEqual([], self.module.codes(f"{self.PREFIX}{line}\n"))

    def test_the_flag_codes_are_the_ones_that_the_profile_job_can_reach(self) -> None:
        reached = reachable_flag_codes()
        self.assertEqual(reached, self.module.FLAG_CODES)
        self.assertNotIn("sample_file", self.module.FLAG_CODES)
        self.assertFalse(self.module.known_line("sample_file: failed"))
        for code in sorted(split_table.CODES - reached):
            with self.subTest(code=code):
                self.assertFalse(self.module.known_line(f"{code}: failed"))
        for code in sorted(reached):
            with self.subTest(code=code):
                self.assertTrue(self.module.known_line(f"{code}: failed"))


def reachable_flag_codes() -> set[str]:
    """The ``<code>: failed`` lines that the profile job can print, read from the producer's own source: the codes of the functions that the job calls on
    the split table (``source_cases``, ``table_problems`` with ``share_problems``, ``source_problems`` and ``schema_problems``), and the two lines of the
    profile plan."""
    tree = ast.parse((ROOT / "spark" / "split_table.py").read_text())
    called = {"source_cases", "table_problems", "share_problems", "source_problems", "schema_problems"}
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name in called:
            found |= {
                item.value for item in ast.walk(node) if isinstance(item, ast.Constant) and isinstance(item.value, str) and item.value in split_table.CODES
            }
    return found | emitted_by_the_job() | {"plan_differs", "readback_differs"}


def emitted_by_the_job() -> set[str]:
    """The ``<code>: failed`` lines that the job itself builds with ``flag("<code>")`` (``spark/jobs/signal_profile.py``): the codes of its own checks of the
    split table, which the functions of ``spark/split_table.py`` do not print."""
    tree = ast.parse((ROOT / "spark" / "jobs" / "signal_profile.py").read_text())
    return {
        node.args[0].value
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "flag"
        and node.args
        and isinstance(node.args[0], ast.Constant)
        and isinstance(node.args[0].value, str)
    }


if __name__ == "__main__":
    unittest.main()

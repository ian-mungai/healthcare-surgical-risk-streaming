"""The decisions of the phase 5 host runner (``tests/e2e/bronze_host.py``): what it refuses before it touches the host, what counts as a match with the
independent read, what counts as a passed control or a held planted fault, and what folder it may remove.

The runner stays untracked, so each test skips when it is not on this machine. No host, no Docker and no AWS access are used: every decision here is a pure
function. The steps that change something are in ``test_runner_bronze_host_run.py``.

Failure modes covered here:

- A reference file that is not a manifest reference, or a source hash that is not a Nessie hash, starts a run on the host with nothing to read.
- A manifest that did not pass, one with no case file or two clinical tables, one that holds a case outside the development set, one that holds only some
  of the fixed sample's cases or one that names a case twice, is read or decoded.
- The comparison with the independent read passes when a payload differs, when a key is on one side only, when a table is empty, when a row count differs,
  when a key is written twice with other payloads on each side, or when a key is repeated on both sides.
- A passing control is accepted although main moved, a table is missing, the published hash is not the checked hash, the snapshots differ or the branch is not
  one that the job confirmed it made. Two runs are taken for different parallelism when the job reports the same one for both.
- A report of the checks is taken as passing although the checks listed are not exactly the planned ones, one did not pass, a failure is listed, the report or a
  guard says that it failed, or the parts disagree. An entry with no table or name ends the run with an error in place of a fixed code.
- A clinical verify is accepted although its hash or a snapshot ID is not the one that the write reported and Nessie held.
- A planted fault is accepted as held although the guard that stopped it is not the named one, the named check did not fail, or the base or the trunk moved.
  A check that never returned a result is taken for one that failed, or a report whose detailed results, failure list, summary and guards disagree is taken
  for a stop of the planted fault.
- A folder outside the run's own is removed.
- The wait for pending launches stops its listing client by a stop of its own, which polls, signals and reaps after the wait's deadline.
- A removal client of the Spark slot's container whose stop was not confirmed is forgotten: a later empty listing, or a later stop of the containers, takes
  the containers for confirmed gone.
"""

from __future__ import annotations

import contextlib
import io
import json
import subprocess
import types
import unittest
from collections.abc import Callable, Collection
from types import ModuleType
from typing import Any, cast
from unittest import mock

from scripts import cleanup_engine, process
from scripts.stack import spark_slot
from scripts.stack.spark_slot import new_owner
from spark.bronze.checks import CheckResult, plan, result_document, verdict
from tests.fast import admitted_launch
from tests.fast.bronze_replies import PLANNED as PLANNED_TRIPLES
from tests.fast.runner_import import E2E, import_runner, present
from tests.fast.spark_engine import separate_runs

HASH = "a" * 64
OTHER = "b" * 64
REFERENCE = json.dumps({"bucket": "b", "key": "manifests/x/" + HASH + ".json", "sha256": HASH, "version_id": "v1"})
TABLES = ("numeric_observations", "waveform_seconds", "tracks", "string_events")
PLANNED = tuple(check.ident for check in plan())
STRUCTURE_FAULT = next(check.ident for check in plan() if check.guard == "structure")


def checks_document(*, failed: Collection[tuple[str, str]] = (), missing: Collection[tuple[str, str]] = ()) -> dict[str, Any]:
    """The report of the checks as the job writes it (``spark.bronze.checks``): the checks of ``failed`` ran and did not pass, those of ``missing`` never
    returned a result."""
    results = [CheckResult(check, check.ident not in failed, int(check.ident in failed)) for check in plan() if check.ident not in missing]
    return result_document(verdict(plan(), results))


def listed_failure(table: str, name: str, guard: str = "key") -> dict[str, Any]:
    return {"table": table, "name": name, "guard": guard, "unexpected": 1}


def entry_of(document: dict[str, Any], table: str, name: str) -> dict[str, Any]:
    """The one executed entry of a check in a report."""
    entries: list[dict[str, Any]] = [item for item in document["checks"] if (item["table"], item["name"]) == (table, name)]
    (found,) = entries
    return found


def nameless(document: dict[str, Any]) -> None:
    del document["checks"][1]["name"]


def unhashable_name(document: dict[str, Any]) -> None:
    document["checks"][1]["name"] = ["a name"]


# Every way in which a report of a run that published is not a complete passing one, by what it is, with the code that the first control gives it.
UNPASSED: tuple[tuple[str, str, Callable[[dict[str, Any]], object]], ...] = (
    ("a check that did not pass although no failure is listed", "checks_not_passed", lambda d: d["checks"][1].update(passed=False)),
    ("a pass that is not exactly true", "checks_not_passed", lambda d: d["checks"][1].update(passed=1)),
    ("a failure listed although every check passed", "checks_failed", lambda d: d["failed"].append(listed_failure(*PLANNED[0]))),
    ("no list of failures", "checks_failed", lambda d: d.pop("failed")),
    ("no check", "checks_plan", lambda d: d.update(checks=[])),
    ("a check short", "checks_plan", lambda d: d["checks"].pop()),
    ("a check twice in place of another", "checks_plan", lambda d: d.update(checks=[*d["checks"][:-1], dict(d["checks"][0])])),
    ("a check that the plan does not hold", "checks_plan", lambda d: d["checks"][-1].update(name="not in the plan")),
    ("a check with no name", "checks_plan", nameless),
    ("a check whose name is no text", "checks_plan", unhashable_name),
    ("a check that is no entry", "checks_plan", lambda d: d["checks"].__setitem__(1, "a check")),
    ("a report that says it failed", "checks_summary", lambda d: d.update(passed=False)),
    ("a report with no summary", "checks_summary", lambda d: d.pop("passed")),
    ("a key guard that says it failed", "checks_summary", lambda d: d["guards"].update(key=False)),
    ("a structure guard that says it failed", "checks_summary", lambda d: d["guards"].update(structure=False)),
    ("a guard that is not exactly true", "checks_summary", lambda d: d["guards"].update(key=1)),
    ("a guard short", "checks_summary", lambda d: d["guards"].pop("key")),
    ("no guard", "checks_summary", lambda d: d.pop("guards")),
)


def runner() -> ModuleType:
    return import_runner("bronze_host")


def dumps(**changes: str) -> dict[str, str]:
    base = {name: f'["k1"]\t{HASH}\n["k2"]\t{OTHER}\n' for name in TABLES}
    return {**base, **changes}


class Inputs(unittest.TestCase):
    def setUp(self) -> None:
        self.module = runner()

    def test_a_reference_file_and_no_source_hash(self) -> None:
        reference, source = self.module.read_inputs(REFERENCE, None)
        self.assertEqual(("b", "v1"), (reference.bucket, reference.version_id))
        self.assertIsNone(source)

    def test_a_reference_that_is_not_json_is_refused_and_names_the_phase_4_step(self) -> None:
        with self.assertRaises(self.module.Refusal) as caught:
            self.module.read_inputs("not json", None)
        self.assertEqual("reference_unreadable", caught.exception.code)
        self.assertIn("phase 4", str(caught.exception))

    def test_a_reference_with_a_missing_field_is_refused(self) -> None:
        text = json.dumps({"bucket": "b", "key": "k", "sha256": HASH})
        with self.assertRaises(self.module.Refusal) as caught:
            self.module.read_inputs(text, None)
        self.assertEqual("reference_unreadable", caught.exception.code)

    def test_a_source_hash_that_is_not_a_nessie_hash_is_refused(self) -> None:
        for bad in ("main", "xyz", "", HASH[:-1] + "g"):
            with self.subTest(bad=bad), self.assertRaises(self.module.Refusal) as caught:
                self.module.read_inputs(REFERENCE, bad)
            self.assertEqual("source_hash_form", caught.exception.code)

    def test_a_source_hash_of_the_nessie_form_is_kept(self) -> None:
        self.assertEqual(HASH, self.module.read_inputs(REFERENCE, HASH)[1])


class Sample(unittest.TestCase):
    DEVELOPMENT = frozenset({908, 1147})
    KEYS = ["vitaldb/1.0.0/vital_files/0908.vital", "vitaldb/1.0.0/vital_files/1147.vital", "vitaldb/1.0.0/clinical_data.csv"]

    def setUp(self) -> None:
        self.module = runner()

    def test_a_passed_manifest_of_development_cases_is_accepted(self) -> None:
        self.assertIsNone(self.module.sample_problem("passed", self.KEYS, self.DEVELOPMENT))

    def test_a_manifest_that_did_not_pass_is_refused(self) -> None:
        self.assertEqual("manifest_not_passed", self.module.sample_problem("failed", self.KEYS, self.DEVELOPMENT))

    def test_a_manifest_with_no_case_file_is_refused(self) -> None:
        self.assertEqual("no_case_files", self.module.sample_problem("passed", ["vitaldb/1.0.0/clinical_data.csv"], self.DEVELOPMENT))

    def test_a_manifest_with_no_clinical_table_or_two_is_refused(self) -> None:
        self.assertEqual("clinical_table", self.module.sample_problem("passed", self.KEYS[:2], self.DEVELOPMENT))
        self.assertEqual("clinical_table", self.module.sample_problem("passed", [*self.KEYS, "other/clinical_data.csv"], self.DEVELOPMENT))

    def test_a_case_outside_the_admitted_list_is_refused_before_any_read(self) -> None:
        keys = [*self.KEYS, "vitaldb/1.0.0/vital_files/0565.vital"]
        self.assertEqual("case_set", self.module.sample_problem("passed", keys, self.DEVELOPMENT))

    def test_without_an_admitted_list_only_the_names_are_judged_and_the_runner_admits_the_cases_next(self) -> None:
        keys = [*self.KEYS, "vitaldb/1.0.0/vital_files/0565.vital"]
        self.assertIsNone(self.module.sample_problem("passed", keys, None))

    def test_a_manifest_that_holds_only_some_of_the_fixed_samples_cases_is_refused(self) -> None:
        self.assertEqual("case_set", self.module.sample_problem("passed", self.KEYS[1:], self.DEVELOPMENT))
        self.assertEqual("case_set", self.module.sample_problem("passed", [self.KEYS[0], self.KEYS[2]], self.DEVELOPMENT))

    def test_a_manifest_that_names_a_case_twice_is_refused(self) -> None:
        keys = [*self.KEYS, "vitaldb/1.0.0/vital_files/0908.vital"]
        self.assertEqual("case_set", self.module.sample_problem("passed", keys, self.DEVELOPMENT))

    def test_the_cases_are_the_numbers_of_the_case_files_in_order(self) -> None:
        self.assertEqual([908, 1147], self.module.case_numbers(list(reversed(self.KEYS))))


class Comparison(unittest.TestCase):
    def setUp(self) -> None:
        self.module = runner()

    def test_equal_dumps_match(self) -> None:
        report = self.module.compare_tables(dumps(), dumps())
        self.assertTrue(self.module.tables_equal(report))

    def test_a_different_payload_is_found(self) -> None:
        other = dumps(numeric_observations=f'["k1"]\t{OTHER}\n["k2"]\t{OTHER}\n')
        report = self.module.compare_tables(dumps(), other)
        self.assertEqual(1, report["numeric_observations"]["different"])
        self.assertFalse(self.module.tables_equal(report))

    def test_a_key_on_one_side_only_is_found_on_that_side(self) -> None:
        short = dumps(tracks=f'["k1"]\t{HASH}\n')
        report = self.module.compare_tables(dumps(), short)
        self.assertEqual((1, 0), (report["tracks"]["only_left"], report["tracks"]["only_right"]))
        self.assertFalse(self.module.tables_equal(report))

    def test_a_key_that_is_in_the_other_dump_only_is_found_when_the_row_counts_are_equal(self) -> None:
        swapped = dumps(string_events=f'["k1"]\t{HASH}\n["k3"]\t{OTHER}\n')
        report = self.module.compare_tables(dumps(), swapped)
        self.assertEqual((1, 1), (report["string_events"]["only_left"], report["string_events"]["only_right"]))
        self.assertFalse(self.module.tables_equal(report))

    def test_an_empty_table_on_both_sides_is_not_a_match_but_is_identical(self) -> None:
        report = self.module.compare_tables(dumps(string_events=""), dumps(string_events=""))
        self.assertFalse(self.module.tables_equal(report))
        self.assertTrue(self.module.tables_identical(report))

    def test_a_missing_table_is_not_equal(self) -> None:
        half = {name: text for name, text in dumps().items() if name != "tracks"}
        self.assertFalse(self.module.tables_equal(self.module.compare_tables(dumps(), half)))

    def test_a_repeated_key_is_not_hidden_by_the_dictionary(self) -> None:
        doubled = dumps(numeric_observations=f'["k1"]\t{HASH}\n["k1"]\t{HASH}\n["k2"]\t{OTHER}\n')
        report = self.module.compare_tables(dumps(), doubled)
        self.assertEqual([2, 3], report["numeric_observations"]["rows"])
        self.assertFalse(self.module.tables_equal(report))

    def test_a_key_written_twice_with_other_payloads_on_each_side_is_not_hidden_by_the_last_one(self) -> None:
        left = dumps(numeric_observations=f'["k1"]\t{HASH}\n["k1"]\t{OTHER}\n["k2"]\t{OTHER}\n')
        right = dumps(numeric_observations=f'["k1"]\t{OTHER}\n["k1"]\t{OTHER}\n["k2"]\t{OTHER}\n')
        report = self.module.compare_tables(left, right)
        self.assertEqual([3, 3], report["numeric_observations"]["rows"])
        self.assertFalse(self.module.tables_equal(report))
        self.assertFalse(self.module.tables_identical(report))

    def test_a_key_repeated_on_both_sides_with_the_same_payloads_is_refused(self) -> None:
        twice = dumps(numeric_observations=f'["k1"]\t{HASH}\n["k1"]\t{HASH}\n["k2"]\t{OTHER}\n')
        report = self.module.compare_tables(twice, twice)
        self.assertFalse(self.module.tables_equal(report))

    def test_the_same_rows_in_another_order_match(self) -> None:
        reversed_rows = dumps(tracks=f'["k2"]\t{OTHER}\n["k1"]\t{HASH}\n')
        self.assertTrue(self.module.tables_equal(self.module.compare_tables(dumps(), reversed_rows)))


class PendingSettlement(unittest.TestCase):
    """The wait for pending launches (``settle_pending``) ends the run's Spark container through the run's one teardown, under the wait's own deadline: no
    listing or removal of the slot is sent at or after it."""

    def test_no_call_of_the_slot_cleanup_is_sent_at_or_after_the_deadline_of_the_wait(self) -> None:
        module = runner()
        now = [module.PENDING_SETTLE_SECONDS - 0.1]
        sent: list[tuple[str, float]] = []
        alive = True
        container = "c" * 64
        owner = new_owner()
        clock = types.SimpleNamespace(monotonic=lambda: now[0], sleep=lambda seconds: now.__setitem__(0, now[0] + seconds))
        stack = object.__new__(module.HostStack)
        stack.clock, stack.sleep = clock.monotonic, clock.sleep
        stack.pending = {"launch": 0.0}
        stack.ended = dict(stack.pending)
        stack.launched = ["launch"]
        stack.registry = types.SimpleNamespace(entries=lambda _kind: [])
        stack.inventory = lambda timeout: [(container, "launch")] if timeout > 0 else []

        def remote(words: list[str], *, timeout: float) -> tuple[int, str, str]:
            nonlocal alive
            sent.append((words[2], now[0]))
            if words[2] == "ls":
                now[0] = max(now[0], module.PENDING_SETTLE_SECONDS + 0.01)
                return 0, f"{container}|exited|{owner}\n" if alive else "", ""
            alive = False
            return 0, "", ""

        stack.target = types.SimpleNamespace(run=remote)
        run = types.SimpleNamespace(stack=stack, registry=stack.registry, nessie=None)
        with (
            mock.patch.object(module, "RUN_OWNER", owner),
            mock.patch.object(cleanup_engine, "time", clock),
            mock.patch.object(spark_slot, "time", clock),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            self.assertEqual({"launch"}, module.settle_pending(run))
        self.assertEqual([], [(call, at) for call, at in sent if at >= module.PENDING_SETTLE_SECONDS])
        self.assertIn("ls", [call for call, _ in sent])

    def bronze_run(self, module: ModuleType, remote: Callable[..., tuple[int, str, str]], now: list[float], *, pending: bool) -> Any:
        """A run of one launch on a stand-in host whose commands are ``remote``, on the test's clock ``now``, in a run registry of the test's own."""
        separate_runs(self)
        clock = types.SimpleNamespace(monotonic=lambda: now[0], sleep=lambda seconds: now.__setitem__(0, now[0] + seconds))
        for patched in (cleanup_engine, spark_slot):
            self.enterContext(mock.patch.object(patched, "time", clock))
        self.enterContext(mock.patch.object(module, "RUN_OWNER", new_owner()))
        self.enterContext(contextlib.redirect_stderr(io.StringIO()))
        stack = object.__new__(module.HostStack)
        stack.suffix = "stand_in"
        stack.clock, stack.sleep = clock.monotonic, clock.sleep
        stack.launched = ["launch"]
        stack.pending = {"launch": 0.0} if pending else {}
        stack.ended = dict(stack.pending)
        stack.registry = types.SimpleNamespace(entries=lambda _kind: [], unsettled_launches=lambda: [])
        stack.settle_until = None
        stack.target = types.SimpleNamespace(run=remote)
        return types.SimpleNamespace(stack=stack, registry=stack.registry, nessie=None)

    def test_the_listing_client_of_the_wait_is_stopped_under_the_waits_deadline(self) -> None:
        """The wait's listing takes its last moment: the stop of its client, which ends at the deadline, polls, signals and reaps nothing then."""
        module = runner()
        now = [0.0]
        trace: list[tuple[str, float]] = []

        def poll() -> int:
            trace.append(("poll", now[0]))
            return 0

        def wait(*_: float, timeout: float = 0) -> int:
            trace.append(("reap", now[0]))
            return 0

        def remote(words: list[str], *, timeout: float) -> tuple[int, str, str]:
            self.assertEqual("ps", words[1])
            self.assertGreater(timeout, 0)
            trace.append(("listing", now[0]))
            now[0] = module.PENDING_SETTLE_SECONDS
            client = types.SimpleNamespace(pid=2**30, poll=poll, wait=wait, stdin=None, stdout=None, stderr=None)
            cleanup_engine.record(cast("subprocess.Popen[Any]", client))
            with contextlib.suppress(process.ProcessGroupSurvived):
                process.stop_group(cast("subprocess.Popen[Any]", client))
            return 255, "", ""

        run = self.bronze_run(module, remote, now, pending=True)
        now[0] = module.PENDING_SETTLE_SECONDS - 0.25
        self.assertEqual(set(), module.settle_pending(run))
        self.assertEqual([("listing", module.PENDING_SETTLE_SECONDS - 0.25)], trace)

    def test_the_wait_gives_its_remaining_time_to_every_question_whether_a_client_still_runs(self) -> None:
        """The question whether the group of a client still runs waits a moment for its answer (``admitted_launch.may_still_run``): inside the wait it has the
        wait's remaining time and no more."""
        module = runner()
        now = [0.0]
        left: list[float | None] = []

        def remote(words: list[str], *, timeout: float) -> tuple[int, str, str]:
            left.append(admitted_launch.time_left())
            now[0] = module.PENDING_SETTLE_SECONDS
            return 255, "", ""

        run = self.bronze_run(module, remote, now, pending=True)
        now[0] = module.PENDING_SETTLE_SECONDS - 0.25
        module.settle_pending(run)
        self.assertEqual([True], [seconds is not None and seconds <= 0.25 for seconds in left])
        self.assertIsNone(admitted_launch.time_left(), "the limit ends with the wait")

    def test_the_time_that_the_waits_own_setup_takes_does_not_move_its_deadline(self) -> None:
        """The setup of the teardown takes a part of the last moment: the cleanup's time still ends at the wait's deadline, not that part later."""
        module = runner()
        now = [0.0]
        left: list[tuple[float, float | None]] = []

        def remote(words: list[str], *, timeout: float) -> tuple[int, str, str]:
            left.append((now[0], admitted_launch.time_left()))
            now[0] = module.PENDING_SETTLE_SECONDS
            self.assertTrue(admitted_launch.out_of_time(), "at the deadline no removal may start")
            return 255, "", ""

        def slow_teardown(owner: str) -> Any:
            now[0] += 0.1
            return spark_slot.run_teardown(owner)

        run = self.bronze_run(module, remote, now, pending=True)
        now[0] = module.PENDING_SETTLE_SECONDS - 0.25
        with mock.patch.object(module, "run_teardown", slow_teardown):
            module.settle_pending(run)
        self.assertEqual(1, len(left))
        at, seconds = left[0]
        self.assertAlmostEqual(module.PENDING_SETTLE_SECONDS - at, seconds or 0)

    def test_a_listing_of_the_wait_that_answers_at_its_deadline_shows_nothing(self) -> None:
        """The wait's last listing answers at the deadline and names the launch's container: the answer proves and shows nothing, and no removal follows."""
        module = runner()
        now = [0.0]
        sent: list[str] = []

        def remote(words: list[str], *, timeout: float) -> tuple[int, str, str]:
            sent.append(words[1] if words[1] == "ps" else words[2])
            now[0] = module.PENDING_SETTLE_SECONDS
            return 0, f"{'c' * 64} launch\n", ""

        run = self.bronze_run(module, remote, now, pending=True)
        now[0] = module.PENDING_SETTLE_SECONDS - 0.25
        self.assertEqual(set(), module.settle_pending(run))
        self.assertEqual(["ps"], sent)

    def test_a_removal_client_whose_stop_was_not_confirmed_keeps_the_containers_unconfirmed(self) -> None:
        """The removal of the slot's container ends it, and its client's stop is not confirmed: the listings after it are empty, and neither this stop of the
        containers nor a later one takes the containers for confirmed gone."""
        module = runner()
        container = "c" * 64
        present = True
        removals: list[str] = []

        def remote(words: list[str], *, timeout: float) -> tuple[int, str, str]:
            nonlocal present
            self.assertGreater(timeout, 0)
            if words[1] == "ps":
                return 0, f"{container} launch\n" if present else "", ""
            if words[2] == "ls":
                return 0, f"{container}|exited|{module.RUN_OWNER}\n" if present else "", ""
            self.assertEqual("rm", words[2])
            removals.append(words[-1])
            present = False
            raise process.ProcessGroupSurvived("a stand-in removal client whose stop was not confirmed")

        run = self.bronze_run(module, remote, [0.0], pending=False)
        self.assertFalse(module.stop_containers(run))
        self.assertFalse(present)
        self.assertEqual([container], removals)
        self.assertIs(False, run.containers_clear)
        self.assertFalse(module.stop_containers(run), "a later stop whose listings are empty")
        self.assertIs(False, run.containers_clear)


class Control(unittest.TestCase):
    def setUp(self) -> None:
        self.module = runner()
        self.tables = {name: {"snapshot_id": 10 + number} for number, name in enumerate(TABLES)}
        self.snapshots = {f"bronze.{name}": facts["snapshot_id"] for name, facts in self.tables.items()}
        self.result: dict[str, Any] = {
            "passed": True,
            "checked_hash": "c" * 64,
            "tables": self.tables,
            "checks": checks_document(),
            "publication": {"status": "published", "published_hash": "c" * 64, "snapshots": self.snapshots, "blocked_by": []},
        }

    def problem(self, **changes: object) -> str | None:
        held = {
            "code": 0,
            "result": self.result,
            "main_before": "m" * 64,
            "main_after": "m" * 64,
            "base_after": "c" * 64,
            "entries": [("bronze", n) for n in TABLES],
            "planned": PLANNED_TRIPLES,
            "created": True,
            "branch_head": "c" * 64,
        }
        problem: str | None = self.module.control_problem(**{**held, **changes})
        return problem

    def test_a_published_control_passes(self) -> None:
        self.assertIsNone(self.problem())

    def test_main_that_moved_fails(self) -> None:
        self.assertEqual("main_moved", self.problem(main_after="n" * 64))

    def test_a_failed_exit_fails(self) -> None:
        self.assertEqual("exit_code", self.problem(code=1))

    def test_a_published_hash_that_is_not_the_checked_hash_fails(self) -> None:
        self.result["publication"]["published_hash"] = "d" * 64
        self.assertEqual("published_hash", self.problem())

    def test_a_base_that_is_not_at_the_checked_hash_fails(self) -> None:
        self.assertEqual("base_hash", self.problem(base_after="d" * 64))

    def test_a_missing_table_on_the_base_fails(self) -> None:
        self.assertEqual("tables_missing", self.problem(entries=[("bronze", "tracks")]))

    def test_a_key_of_one_component_that_reads_as_a_bronze_name_is_no_bronze_table(self) -> None:
        self.assertEqual("tables_missing", self.problem(entries=[("bronze", n) for n in TABLES if n != "tracks"] + [("bronze.tracks",)]))

    def test_other_snapshots_fail(self) -> None:
        self.result["publication"]["snapshots"] = {**self.snapshots, "bronze.tracks": 999}
        self.assertEqual("snapshots", self.problem())

    def test_a_report_that_is_not_a_complete_passing_one_fails_with_its_fixed_code(self) -> None:
        for label, code, change in UNPASSED:
            with self.subTest(label):
                self.result["checks"] = checks_document()
                change(self.result["checks"])
                self.assertEqual(code, self.problem())
                self.assertIn(code, self.module.CONTROL_STOPS)

    def test_a_publication_that_names_a_blocking_guard_is_not_a_passing_control(self) -> None:
        for blocked in (["key"], ["structure"], ["branch_moved"], ["base_moved"], ["key", "structure"]):
            with self.subTest(blocked_by=blocked):
                self.result["publication"]["blocked_by"] = blocked
                self.assertEqual("publication_blocked", self.problem())
        self.assertIn("publication_blocked", self.module.CONTROL_STOPS)

    def test_a_publication_with_no_list_of_blockers_or_one_that_is_no_list_is_not_a_passing_control(self) -> None:
        del self.result["publication"]["blocked_by"]
        self.assertEqual("publication_blocked", self.problem())
        others: tuple[object, ...] = (None, "", "key", {}, ())
        for other in others:
            with self.subTest(blocked_by=other):
                self.result["publication"]["blocked_by"] = other
                self.assertEqual("publication_blocked", self.problem())

    def test_a_control_whose_checked_hash_is_not_the_head_that_the_run_read_fails(self) -> None:
        heads: tuple[object, ...] = ("b" * 64, "", None, 5, "c" * 63, "C" * 64)
        for head in heads:
            with self.subTest(head=head):
                self.assertEqual("branch_head", self.problem(branch_head=head))
        self.assertIn("branch_head", self.module.CONTROL_STOPS)

    def test_a_control_whose_checked_hash_and_published_hash_differ_fails_whatever_the_head(self) -> None:
        self.result["checked_hash"] = "b" * 64
        for head in ("b" * 64, "c" * 64):
            with self.subTest(head=head):
                self.assertEqual("published_hash", self.problem(branch_head=head))

    def test_a_result_with_no_report_of_its_checks_fails(self) -> None:
        reports: tuple[object, ...] = (None, [], "passed")
        for report in reports:
            with self.subTest(report=report):
                self.result["checks"] = report
                self.assertEqual("checks_plan", self.problem())

    def test_the_plan_is_matched_whatever_the_order_of_its_entries(self) -> None:
        self.result["checks"]["checks"].reverse()
        self.assertIsNone(self.problem())

    def test_a_status_other_than_published_fails(self) -> None:
        self.result["publication"]["status"] = "unchanged"
        self.assertEqual("status", self.problem())

    def test_a_result_that_did_not_pass_fails(self) -> None:
        self.result["passed"] = False
        self.assertEqual("not_passed", self.problem())

    def test_a_branch_that_the_job_did_not_confirm_it_made_fails(self) -> None:
        self.assertEqual("branch_not_made", self.problem(created=False))


class Parallelism(unittest.TestCase):
    def setUp(self) -> None:
        self.module = runner()

    def problem(self, first: object, second: object, cases: int = 9, requested: tuple[int, int] = (1, 9)) -> str | None:
        found: str | None = self.module.parallelism_problem(first, second, cases=cases, requested=requested)
        return found

    def test_the_effective_parallelism_that_the_job_reports_is_distinct_and_as_asked(self) -> None:
        self.assertIsNone(self.problem(1, 9))

    def test_two_runs_that_report_the_same_parallelism_are_refused(self) -> None:
        self.assertEqual("parallelism_not_distinct", self.problem(1, 1))
        self.assertEqual("parallelism_not_distinct", self.problem(1, 1, cases=1, requested=(1, 1)))

    def test_a_parallelism_that_is_not_the_one_asked_for_is_refused(self) -> None:
        self.assertEqual("parallelism_not_as_asked", self.problem(1, 4))
        self.assertEqual("parallelism_not_as_asked", self.problem(2, 9))

    def test_a_missing_or_wrong_type_is_refused(self) -> None:
        for bad in (None, "1", True, 1.0):
            with self.subTest(bad=bad):
                self.assertEqual("parallelism_not_reported", self.problem(bad, 9))
                self.assertEqual("parallelism_not_reported", self.problem(1, bad))

    def test_a_request_above_the_number_of_cases_is_the_number_of_cases(self) -> None:
        self.assertIsNone(self.problem(1, 3, cases=3, requested=(1, 12)))


class ClinicalVerify(unittest.TestCase):
    NAMES = ("clinical_cases", "lab_results")

    def setUp(self) -> None:
        self.module = runner()
        self.bronze = {"clinical_cases": 11, "lab_results": 12}
        self.source = {"clinical_cases": 21, "lab_results": 22}
        self.result: dict[str, Any] = {
            "passed": True,
            "branch_hash": HASH,
            "source_hash": OTHER,
            "tables": {name: {"bronze_snapshot_id": self.bronze[name], "source_snapshot_id": self.source[name]} for name in self.NAMES},
        }

    def problem(self, **changes: object) -> str | None:
        held = {"branch_hash": HASH, "source_hash": OTHER, "bronze": self.bronze, "source": self.source}
        found: str | None = self.module.verify_problem(self.result, **{**held, **changes})
        return found

    def test_a_verify_at_the_write_ids_passes(self) -> None:
        self.assertIsNone(self.problem())

    def test_a_verify_that_did_not_pass_fails(self) -> None:
        self.result["passed"] = False
        self.assertEqual("not_passed", self.problem())

    def test_a_verify_at_another_branch_hash_fails(self) -> None:
        self.result["branch_hash"] = "c" * 64
        self.assertEqual("branch_hash", self.problem())

    def test_a_verify_at_another_source_hash_fails(self) -> None:
        self.assertEqual("source_hash", self.problem(source_hash="c" * 64))

    def test_a_verify_at_another_snapshot_of_either_table_fails(self) -> None:
        self.result["tables"]["lab_results"]["bronze_snapshot_id"] = 99
        self.assertEqual("snapshots", self.problem())
        self.result["tables"]["lab_results"]["bronze_snapshot_id"] = 12
        self.result["tables"]["clinical_cases"]["source_snapshot_id"] = 99
        self.assertEqual("snapshots", self.problem())

    def test_ids_that_nessie_does_not_hold_or_a_boolean_never_match(self) -> None:
        self.assertEqual("snapshots", self.problem(bronze={**self.bronze, "lab_results": None}))
        self.result["tables"]["lab_results"]["bronze_snapshot_id"] = True
        self.assertEqual("snapshots", self.problem(bronze={**self.bronze, "lab_results": 1}))

    def test_a_table_that_the_verify_lacks_fails(self) -> None:
        del self.result["tables"]["lab_results"]
        self.assertEqual("snapshots", self.problem())


FAULT = ("numeric_observations", "case_id not null")
OTHER_CHECK = ("numeric_observations", "key unique")

# Every way in which the parts of the reply of a stopped fault disagree about what ran and what failed, each made on the reply that the real job writes.
DISAGREEING: tuple[tuple[str, Callable[[dict[str, Any]], object]], ...] = (
    ("the entry says that the check passed while the failure list names it", lambda r: entry_of(r["checks"], *FAULT).update(passed=True)),
    ("the entry's result is not exactly false", lambda r: entry_of(r["checks"], *FAULT).update(passed=0)),
    ("the check has no executed entry", lambda r: r["checks"]["checks"].remove(entry_of(r["checks"], *FAULT))),
    ("a second entry of the check says that it passed", lambda r: r["checks"]["checks"].append({**entry_of(r["checks"], *FAULT), "passed": True})),
    ("the failure list is empty", lambda r: r["checks"].update(failed=[])),
    ("the failure list names another check only", lambda r: r["checks"].update(failed=[listed_failure(*OTHER_CHECK)])),
    ("the failure list names a check that passed too", lambda r: r["checks"]["failed"].append(listed_failure(*OTHER_CHECK))),
    ("another check did not pass and the failure list does not name it", lambda r: entry_of(r["checks"], *OTHER_CHECK).update(passed=False)),
    ("another check whose result is no true or false", lambda r: entry_of(r["checks"], *OTHER_CHECK).update(passed=None)),
    ("a failure with no name", lambda r: r["checks"]["failed"].append({"table": "tracks"})),
    ("an entry with no name", lambda r: nameless(r["checks"])),
    ("no failure list", lambda r: r["checks"].pop("failed")),
    ("no report of the checks", lambda r: r.update(checks=None)),
    ("the reply says that it passed", lambda r: r.update(passed=True)),
    ("the report says that the checks passed", lambda r: r["checks"].update(passed=True)),
    ("the named guard says that it passed", lambda r: r["checks"]["guards"].update(key=True)),
    ("the other guard says that it failed", lambda r: r["checks"]["guards"].update(structure=False)),
    ("a guard that is not exactly true", lambda r: r["checks"]["guards"].update(structure=1)),
    ("no guard", lambda r: r["checks"].pop("guards")),
    (
        "a structure check failed too and both lists name it, while the structure guard says that it held and only the key guard blocked",
        lambda r: (r.update(checks=checks_document(failed={FAULT, STRUCTURE_FAULT})), r["checks"]["guards"].update(structure=True)),
    ),
    (
        "a structure check failed too and both lists name it, and both guards say so",
        lambda r: r.update(checks=checks_document(failed={FAULT, STRUCTURE_FAULT})),
    ),
    ("the failure row of the check names the other guard", lambda r: r["checks"]["failed"][0].update(guard="structure")),
    ("the executed entry of the check names the other guard", lambda r: entry_of(r["checks"], *FAULT).update(guard="structure")),
    (
        "an entry of a check that is not in the plan",
        lambda r: r["checks"]["checks"].append({**entry_of(r["checks"], *FAULT), "name": "not in the plan", "passed": True}),
    ),
)


class Planted(unittest.TestCase):
    def setUp(self) -> None:
        self.module = runner()
        self.found: dict[str, Any] = {"passed": False, "publication": {"status": "blocked", "blocked_by": ["key"]}, "checks": checks_document(failed={FAULT})}

    def held(self, **changes: object) -> bool:
        asked = {
            "code": 1,
            "found": self.found,
            "guard": "key",
            "table": "numeric_observations",
            "check": "case_id not null",
            "base_unchanged": True,
            "trunk_unchanged": True,
        }
        return bool(self.module.planted_held(**{**asked, **changes}))

    def test_a_stopped_fault_with_everything_unchanged_is_held(self) -> None:
        self.assertTrue(self.held())

    def test_an_exit_of_zero_is_not_held(self) -> None:
        self.assertFalse(self.held(code=0))

    def test_another_guard_is_not_held(self) -> None:
        self.assertFalse(self.held(guard="structure"))

    def test_a_check_that_did_not_fail_is_not_held(self) -> None:
        self.assertFalse(self.held(check="key unique"))

    def test_a_check_that_never_returned_a_result_is_not_a_check_that_failed(self) -> None:
        self.found["checks"] = checks_document(missing={FAULT})
        self.assertEqual([(*FAULT, -1)], [(item["table"], item["name"], item["unexpected"]) for item in self.found["checks"]["failed"]])
        self.assertFalse(self.held())

    def test_another_check_with_no_result_does_not_hide_a_named_check_that_ran_and_failed(self) -> None:
        self.found["checks"] = checks_document(failed={FAULT}, missing={OTHER_CHECK})
        self.assertTrue(self.held())

    def test_a_reply_whose_parts_disagree_about_the_planted_fault_is_not_held(self) -> None:
        for label, change in DISAGREEING:
            with self.subTest(label):
                self.setUp()
                self.assertTrue(self.held())
                change(self.found)
                self.assertFalse(self.held())

    def test_a_moved_base_or_trunk_is_not_held(self) -> None:
        self.assertFalse(self.held(base_unchanged=False))
        self.assertFalse(self.held(trunk_unchanged=False))

    def test_a_published_fault_is_not_held(self) -> None:
        self.found["publication"]["status"] = "published"
        self.assertFalse(self.held())


class ContainerListing(unittest.TestCase):
    def setUp(self) -> None:
        self.module = runner()

    def test_a_listing_of_ids_and_names_is_a_list_of_pairs(self) -> None:
        self.assertEqual(
            [("0123456789ab", "p5h_ab12cd_c1"), ("fedcba987654", "other")],
            self.module.container_listing(0, "0123456789ab p5h_ab12cd_c1\nfedcba987654 other\n", ""),
        )

    def test_no_container_is_an_empty_list_only_when_the_command_succeeded(self) -> None:
        self.assertEqual([], self.module.container_listing(0, "", ""))
        self.assertIsNone(self.module.container_listing(255, "", ""))
        self.assertIsNone(self.module.container_listing(1, "0123456789ab p5h_ab12cd_c1", ""))

    def test_output_that_is_not_an_id_and_a_name_per_line_is_not_a_list(self) -> None:
        for out in ("ssh: connection timed out", "0123456789ab", "0123456789ab a b", "xyz p5h_ab12cd_c1", "0123456789ab p5h_ab12cd_c1\nWarning: x"):
            with self.subTest(out=out):
                self.assertIsNone(self.module.container_listing(0, out, ""))


class Placement(unittest.TestCase):
    """The Bronze run runs from this computer's checkout and drives the host over SSH: it writes what the host runs (the clinical helper and the scripts of
    its replay containers) to the run's host folder itself. Its instructions therefore name no runner placement on the host, and no file is read from a placed
    copy, which could not run there (a copy without Git metadata cannot record its state)."""

    def test_the_runner_names_no_placement_and_writes_the_clinical_helper_to_the_host_itself(self) -> None:
        if not present("bronze_host"):
            self.skipTest("the untracked runners are not on this machine")
        module = import_runner("bronze_host")
        source = (E2E / "bronze_host.py").read_text()
        self.assertFalse(hasattr(module, "PLACED_RUNNERS"))
        self.assertNotIn("host-runners-place", source)
        self.assertIn("Run from the repository root", module.__doc__ or "")
        self.assertIn('stack.write("helper.py", clinical_lab.HELPER.read_text())', source)


if __name__ == "__main__":
    unittest.main()

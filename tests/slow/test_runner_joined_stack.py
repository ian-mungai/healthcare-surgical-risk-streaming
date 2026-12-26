"""The local joined-stack runner follows the deploy's order with task files that exist, never builds an image, and checks the admission check and the group
command as the code behaves now. It is of the minimal form: what its Compose project, its socket probe and its Spark one-off make is registered before it is
made, marked as sent only at dispatch and removed only through the shared cleaner.

The runner is not tracked, so each check skips when it is absent. The admission step runs the project's own admission and group commands: both answer from
their arguments and refuse a Spark group before any Docker call, so no Docker, server or stand-in program is used.
"""

from __future__ import annotations

import contextlib
import io
import itertools
import json
import re
import shutil
import tempfile
import threading
import time
import types
import unittest
from collections.abc import Callable
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast
from unittest import mock

import yaml

from scripts import results
from scripts.process import CompletedProcess, TimeoutExpired
from scripts.stack.groups import LICENSED_SERVICES
from scripts.stack.guard import compose_guard
from scripts.stack.limits import load_limits
from scripts.stack.spark_slot import SLOT_NAME, SlotBusy
from tests.fast import admitted_launch, data_cache, local_secrets, run_data, run_minimal, run_registry, run_settings
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import ABSENT, E2E, import_runner, present
from tests.fast.test_launch_names import Steps
from tests.fast.test_pilot_runners import old_removals
from tests.fast.test_run_registry import Engine
from tests.fast.test_runner_record_load import Slot
from tests.slow.test_run_settings import owner_differences

ROOT = Path(__file__).resolve().parents[2]
RUN = "0a1b2c3d"
IMAGE_ID = "sha256:" + "c3" * 32


def classes() -> Any:
    """The line of the output class that the runner needs in ``run_data``; a line that the table holds already wins."""
    table = {"stack_joined": run_data.Policy(run_data.DEVELOPMENT, scanned=False)} | dict(run_data.CLASSES)
    return mock.patch.object(run_data, "CLASSES", MappingProxyType(table))


def minimal_record(module: Any) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="test", slug="stack_joined", rerun="none", sources=(Path(module.__file__),))


STEP = re.compile(r"name: (?P<role>\w+)\n        tasks_from: (?P<file>\w+\.yml)\n(?:      vars:\n(?P<vars>(?:        .*\n)+))?")


@unittest.skipUnless(present("stack_joined"), ABSENT)
class JoinedGateResult(unittest.TestCase):
    """The joined runner credits the gate's refusal of a substituted version only on the kept result's exact code of the table, with that row's exit status
    3 (owner, Dec 5 2026: "Error messages use one closed result table"); a result whose error only quotes the gate's words is no refusal of the gate."""

    def verdict(self, error: object, exit_code: int = 3, extra: dict[str, object] | None = None) -> bool:
        extra = extra or {}
        joined: Any = import_runner("stack_joined")
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        run = mock.Mock()
        run.replay_run = run.scratch = scratch
        run.health.return_value = "running/healthy"
        run.sent_since.return_value = 8
        run.compose_run.return_value = (0, "", "")
        run.replay_command.side_effect = [
            (0, "", ""),
            (0, "", ""),
            (0, "", results.line("replay_submit_queued")),
            (0, json.dumps({"events": 8, "occurrences": 2, "schedule_sha256": "d" * 64}) + "\n", ""),
            (0, "", results.line("replay_submit_unchanged")),
            (0, "", results.line("replay_submit_queued")),
        ]
        target, substitute = scratch / "before.vital", scratch / "after.vital"
        for path in (target, substitute):
            path.write_bytes(b"synthetic bytes")
        store = mock.Mock()
        store.list_versions.return_value = [types.SimpleNamespace(key="landing/vital_files/0908.vital")]
        store.path_of.side_effect = [target, substitute]
        answers: list[tuple[dict[str, object], list[str], float]] = [
            ({"request": "synthetic_run", "outcome": "finished", "exit_code": 0, "error": ""}, [], 0.0),
            ({"request": "synthetic_run", "outcome": "failed", "exit_code": exit_code, "error": error, **extra}, [], 0.0),
        ]
        with (
            mock.patch.object(joined, "wait_result", side_effect=answers),
            mock.patch.object(joined, "make_run_id", return_value="synthetic_run"),
            mock.patch.object(joined.time, "sleep"),
        ):
            joined.replay_cases(run, store)
        return bool(next(item.args[3] for item in run.record.check.call_args_list if item.args[0] == "replay service: a substituted version (planted)"))

    def test_only_the_gate_s_exact_code_with_its_status_is_credited(self) -> None:
        self.assertTrue(self.verdict("replay_gate_version_substituted"))
        for label, error, status in (
            ("a quote of the gate's words", 'another failure quotes "refused before any payload was read"', 3),
            ("the gate's advice as text", results.TABLE["replay_gate_version_substituted"].advice, 3),
            ("another code", "unexpected_error", 3),
            ("the row of another cause", "replay_gate_missing", 3),
            ("the code with another status", "replay_gate_version_substituted", 2),
            ("no error", None, 3),
        ):
            with self.subTest(label):
                self.assertFalse(self.verdict(error, status))
        with self.subTest("an extra field"):
            self.assertFalse(self.verdict("replay_gate_version_substituted", extra={"reason": "synthetic"}))


@unittest.skipUnless(present("stack_joined"), ABSENT)
class JoinedStackSteps(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_joined")

    def steps(self, name: str) -> list[tuple[str, str, str]]:
        text = "".join(getattr(self.runner, name)("10.0.0.1"))
        return [(found["role"], found["file"], found["vars"] or "") for found in STEP.finditer(text)]

    def test_every_role_step_names_a_task_file_that_exists(self) -> None:
        for name in ("deploy_steps", "old_order_steps"):
            for role, file, _ in self.steps(name):
                with self.subTest(order=name, step=f"{role}/{file}"):
                    self.assertTrue((ROOT / "ansible" / "roles" / role / "tasks" / file).is_file())

    def test_the_lake_profile_is_turned_on_after_the_render_and_before_the_first_start(self) -> None:
        for name in ("deploy_steps", "old_order_steps"):
            with self.subTest(order=name):
                text = "".join(getattr(self.runner, name)("10.0.0.1"))
                render, lake, start = (
                    text.find("tasks_from: render_environment.yml"),
                    text.find("COMPOSE_PROFILES={{ compose_stack_lake_profile }}"),
                    text.find("tasks_from: start.yml"),
                )
                self.assertTrue(0 <= render < lake < start, "the runner's stack starts the services that use the lake only with the profile on")
                self.assertIn('dest: "{{ compose_stack_profiles_file }}"', text[render:start])

    def test_the_grafana_password_is_made_after_openbao_started_alone_and_got_its_bootstrap(self) -> None:
        for name in ("deploy_steps", "old_order_steps"):
            with self.subTest(order=name):
                found = self.steps(name)
                alone = next(index for index, step in enumerate(found) if step[1] == "start.yml" and '["openbao"]' in step[2])
                files = [(role, file) for role, file, _ in found]
                self.assertLess(files.index(("openbao", "prepare.yml")), alone)
                self.assertLess(alone, files.index(("openbao", "bootstrap.yml")))
                self.assertLess(files.index(("openbao", "bootstrap.yml")), files.index(("compose_stack", "grafana_password.yml")))

    def test_the_run_ends_with_the_deploy_s_own_orchestration_start_after_the_topics_and_the_registry_rules(self) -> None:
        """The later services start from the task file of the deploy, so the run proves its order. The first start leaves each of them out."""
        files = [(role, file) for role, file, _ in self.steps("deploy_steps")]
        self.assertEqual([("compose_stack", name) for name in ("kafka.yml", "registry.yml", "start_orchestration.yml")], files[-3:])
        self.assertEqual(["trino", "replay", "dagster_code_location", "dagster_daemon", "dagster_webserver", "spark_stream"], self.runner.LATER_SERVICES)
        self.assertEqual(sorted(self.runner.START_SERVICES), sorted([*self.runner.FIRST_SERVICES, *self.runner.LATER_SERVICES]))

    def test_the_last_start_names_every_service_that_the_run_waits_for_and_no_storage_service(self) -> None:
        """The guarded start selects the services of an empty list without a profile, so the lake's services start only when the run names them."""
        self.assertLessEqual({"replay", "dagster_code_location", "dagster_daemon", "dagster_webserver"}, set(self.runner.START_SERVICES))
        for name, services in (("deploy_steps", self.runner.FIRST_SERVICES), ("old_order_steps", self.runner.ALWAYS_ON)):
            starts = [step[2] for step in self.steps(name) if step[1] == "start.yml"]
            with self.subTest(order=name):
                self.assertIn(f"compose_stack_start_services: {json.dumps(services)}\n", starts[-1])
                self.assertFalse([step for step in starts if "compose_stack_start_services: []" in step or "compose_stack_start_except" in step])
        for service in LICENSED_SERVICES:
            self.assertNotIn(service, self.runner.ALWAYS_ON)
            self.assertNotIn(service, self.runner.START_SERVICES)

    def test_loki_s_readiness_is_read_right_after_the_start_of_the_services_as_the_deploy_reads_it(self) -> None:
        files = [(role, file) for role, file, _ in self.steps("deploy_steps")]
        last_start = len(files) - 1 - files[::-1].index(("compose_stack", "start.yml"))
        self.assertEqual(("compose_stack", "loki_ready.yml"), files[last_start + 1])

    def test_the_run_stops_before_any_step_when_a_pinned_image_is_not_on_this_computer(self) -> None:
        asked: list[tuple[str, ...]] = []

        def absent(*arguments: str) -> tuple[int, str]:
            asked.append(arguments)
            return 1, "no such image"

        references = {"IMAGE_DAGSTER": "example/x@sha256:" + "a" * 64}
        with mock.patch.object(self.runner, "committed_references", return_value=references):
            with self.assertRaisesRegex(self.runner.Blocked, "IMAGE_DAGSTER.*not on this computer"):
                self.runner.require_pinned_images(absent)
            self.assertIsNone(self.runner.require_pinned_images(lambda *arguments: (0, f"{IMAGE_ID}\n")))
        self.assertEqual([("image", "inspect", "--format", "{{.Id}}", references["IMAGE_DAGSTER"])], asked)

    def test_an_image_lookup_that_does_not_print_one_image_id_stops_the_run(self) -> None:
        references = {"IMAGE_DAGSTER": "example/x@sha256:" + "a" * 64}
        replies = {"blank output": "", "an empty line": "\n", "an empty document": "[]\n", "a short ID": "sha256:abc\n", "no newline": IMAGE_ID}
        replies["two IDs"] = f"{IMAGE_ID}\n{IMAGE_ID}\n"
        for label, printed in replies.items():
            with (
                self.subTest(label),
                mock.patch.object(self.runner, "committed_references", return_value=references),
                self.assertRaisesRegex(self.runner.Blocked, "IMAGE_DAGSTER"),
            ):
                self.runner.require_pinned_images(lambda *arguments, printed=printed: (0, printed))


class Listings:
    """What the two Docker listings of the runner answer: the running services of the project, and the containers of one service (none)."""

    def __init__(self, running: list[str], *, services: tuple[int, str] | None = None, containers: tuple[int, str] = (0, "")) -> None:
        self.services = services if services is not None else (0, "".join(f"{name}\n" for name in running))
        self.containers = containers
        self.asked: list[tuple[str, ...]] = []

    def __call__(self, *arguments: str) -> tuple[int, str]:
        self.asked.append(arguments)
        return self.containers if "-aq" in arguments else self.services


FAILED_ANSWERS = ((1, "Cannot connect to the Docker daemon"), (1, ""))


@unittest.skipUnless(present("stack_joined"), ABSENT)
class JoinedStackAdmission(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_joined")
        limits = load_limits()
        self.running = sorted(name for name, entry in limits.services.items() if entry.group == "supporting" and name not in LICENSED_SERVICES)
        self.observed: list[tuple[str, bool, str]] = []

    def run_with(self, listings: Listings) -> Any:
        """The runner's own ``Run`` with its Docker command replaced, so its lookups are the ones that the host's check uses."""
        run = self.runner.Run.__new__(self.runner.Run)
        run.record = self.record = minimal_record(self.runner)
        run.docker = listings
        run.compose, run.project, run.environment = ROOT / "compose", "p2_join3_test", {}
        scratch = tempfile.TemporaryDirectory(prefix="joined_admission_")
        self.addCleanup(scratch.cleanup)
        run.scratch = Path(scratch.name)
        return run

    def first_values(self) -> dict[str, Any]:
        return cast(run_minimal.MinimalObservation, self.record.observations[0]).values

    def held(self) -> list[bool]:
        return [item.passed for item in self.record.observations]

    def test_the_boundary_and_the_spark_group_refusal_hold_against_the_real_commands_with_aistor_skipped(self) -> None:
        run = self.run_with(Listings(self.running))
        self.runner.admission_cases(run)
        self.assertEqual([True] * 4, self.held(), [(item.case, item.observed) for item in self.record.observations])
        self.assertTrue((run.scratch / "admission_local" / "admission_wait.txt").is_file(), "the wait's decision is kept in the run's scratch folder")

    def test_the_short_case_needs_the_fixed_wait_line_and_the_kept_code(self) -> None:
        """A wait that prints text of its own, or whose kept code is missing, is no pass (lead rule E3: a failure shows no figure)."""
        real = self.runner.run_command

        def printed(program: str, arguments: list[str], **options: Any) -> Any:
            result = real(program, arguments, **options)
            if result.returncode != 75:
                return result
            kept = Path(options["env"]["OPERATOR_LOCAL_FOLDER"]) / "admission_wait.txt"
            text = kept.read_text()
            kept.unlink()
            return CompletedProcess(result.args, 75, f"admission: {text}", "")

        def unkept(program: str, arguments: list[str], **options: Any) -> Any:
            result = real(program, arguments, **options)
            if result.returncode == 75:
                (Path(options["env"]["OPERATOR_LOCAL_FOLDER"]) / "admission_wait.txt").unlink()
            return result

        for label, command in (("the decision printed", printed), ("no decision kept", unkept)):
            with self.subTest(label), mock.patch.object(self.runner, "run_command", command):
                self.runner.admission_cases(self.run_with(Listings(self.running)))
                held = {item.case: item.passed for item in self.record.observations}
                self.assertFalse(held["batch group one MiB short (planted)"])

    def test_the_kept_decision_and_each_reply_must_be_exactly_the_expected_lines(self) -> None:
        """Lead rule E5: an extra, missing or changed line in the kept decision or in a reply fails its case."""
        real = self.runner.run_command

        def kept_changed(change: Any) -> Any:
            def command(program: str, arguments: list[str], **options: Any) -> Any:
                result = real(program, arguments, **options)
                if result.returncode == 75:
                    kept = Path(options["env"]["OPERATOR_LOCAL_FOLDER"]) / "admission_wait.txt"
                    kept.write_text(change(kept.read_text()))
                return result

            return command

        def replied(code: int, change: Any) -> Any:
            def command(program: str, arguments: list[str], **options: Any) -> Any:
                result = real(program, arguments, **options)
                return CompletedProcess(result.args, result.returncode, *change(result.stdout, result.stderr)) if result.returncode == code else result

            return command

        cases = (
            ("an extra kept line", "batch group one MiB short (planted)", kept_changed(lambda text: text + "  an indented diagnostic\n")),
            ("another kept code", "batch group one MiB short (planted)", kept_changed(lambda text: "admission_waits_slot\n")),
            ("the kept line twice", "batch group one MiB short (planted)", kept_changed(lambda text: text * 2)),
            ("an extra wait line", "batch group one MiB short (planted)", replied(75, lambda out, err: (out, err + "  a diagnostic\n"))),
            ("an extra control line", "batch group at its figures (control)", replied(0, lambda out, err: (out + "  a diagnostic\n", err))),
            ("a control error line", "batch group at its figures (control)", replied(0, lambda out, err: (out, "a warning\n"))),
        )
        for label, case, command in cases:
            with self.subTest(label), mock.patch.object(self.runner, "run_command", command):
                self.runner.admission_cases(self.run_with(Listings(self.running)))
                held = {item.case: item.passed for item in self.record.observations}
                self.assertFalse(held[case])

    def test_a_listing_of_the_running_services_that_fails_stops_the_cases_before_the_boundary(self) -> None:
        for answer in FAILED_ANSWERS:
            with self.subTest(answer=answer), mock.patch.object(self.runner, "run_command") as command:
                self.runner.admission_cases(self.run_with(Listings(self.running, services=answer, containers=answer)))
                self.assertEqual([False], self.held())
                self.assertEqual({"listing exit": 1}, self.first_values()["exit codes"])
                command.assert_not_called()

    def test_running_services_other_than_the_always_on_ones_stop_the_cases_before_the_boundary(self) -> None:
        twice = [*self.running, self.running[0]]
        for words, running in (("one missing", self.running[1:]), ("one more", [*self.running, "spark_bronze"]), ("none", []), ("one twice", twice)):
            with self.subTest(words), mock.patch.object(self.runner, "run_command") as command:
                self.runner.admission_cases(self.run_with(Listings(running)))
                self.assertEqual([False], self.held())
                self.assertEqual({"exactly the always-on services": False}, self.first_values()["flags"])
                command.assert_not_called()

    def test_a_container_lookup_that_fails_is_an_error_and_never_proof_that_no_container_exists(self) -> None:
        self.assertTrue(issubclass(self.runner.ListingFailed, RuntimeError), "the run's own steps record it as a failed run")
        for answer in FAILED_ANSWERS:
            with self.subTest(answer=answer):
                run = self.run_with(Listings(self.running, containers=answer))
                with self.assertRaisesRegex(self.runner.ListingFailed, "exit 1"):
                    run.container("spark_bronze")
                with self.assertRaisesRegex(self.runner.ListingFailed, "exit 1"):
                    self.runner.admission_cases(run)
                self.assertNotIn("group command on the Spark group (planted)", [item.case for item in self.record.observations if item.passed])


def offsets(counts: list[int], topic: str = "replay_events") -> str:
    """The reply of ``kafka-get-offsets.sh``: one line for each partition."""
    return "".join(f"{topic}:{partition}:{count}\n" for partition, count in enumerate(counts))


@unittest.skipUnless(present("stack_joined"), ABSENT)
class JoinedStackOffsets(unittest.TestCase):
    """A count of Kafka's messages comes only from a whole reply: every partition of the topic list once, each with an offset."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_joined")
        self.partitions = 10

    def read(self, code: int, out: str) -> Any:
        stack = self.runner.Run.__new__(self.runner.Run)
        stack.compose_run = lambda *words, **options: (code, out, "")
        return stack.kafka_messages("replay_events")

    def test_control_a_whole_reply_is_the_sum_of_its_offsets_in_any_order(self) -> None:
        whole = offsets(list(range(self.partitions)))
        self.assertEqual(45, self.read(0, whole))
        self.assertEqual(45, self.read(0, "".join(reversed(whole.splitlines(keepends=True)))))

    def test_a_failed_or_incomplete_reply_is_no_count(self) -> None:
        whole = offsets([1] * self.partitions)
        for label, code, out in (
            ("a failed command", 1, whole),
            ("nothing", 0, ""),
            ("a partition is missing", 0, offsets([1] * (self.partitions - 1))),
            ("the last line is cut off", 0, whole.removesuffix("\n")),
            ("an offset is missing", 0, whole.replace("replay_events:3:1\n", "replay_events:3:\n")),
            ("a partition twice", 0, whole.replace("replay_events:3:1\n", "replay_events:4:1\n")),
            ("another topic", 0, offsets([1] * self.partitions, "feature_ready")),
            ("a warning among the lines", 0, "WARN: leader not available\n" + whole),
            ("a negative offset", 0, whole.replace("replay_events:3:1\n", "replay_events:3:-1\n")),
        ):
            with self.subTest(label):
                self.assertIsNone(self.read(code, out))

    def replay_observations(
        self, replies: list[tuple[int, str]], *, events: Any = 5, listing: Callable[[tuple[str, ...], list[str]], tuple[int, str]] | None = None
    ) -> dict[str, bool]:
        """``replay_cases`` with a replay that finishes, keeps and refuses as it should, expects five events and answers each offset read with the next of
        ``replies``."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="joined_replay_")))
        landed = folder / "0908.vital"
        landed.write_bytes(b"synthetic stand-in bytes")
        substitute = folder / "substitute_version"
        substitute.write_bytes(b"x")
        version = types.SimpleNamespace(key="landing/synthetic/vital_files/0908.vital")
        changed = types.SimpleNamespace(key=version.key)
        store = types.SimpleNamespace(
            list_versions=lambda prefix: [version],
            path_of=lambda item: landed if item is version else substitute,
            land_file=lambda key, source: changed,
        )
        stack = self.runner.Run.__new__(self.runner.Run)
        stack.record = minimal_record(self.runner)
        stack.scratch, stack.replay_run = folder, folder
        read = iter(replies)
        submitted: list[str] = []

        def replay_command(*words: str, **options: Any) -> tuple[int, str, str]:
            if words[0] == "manifest":
                return 0, json.dumps({"events": events, "occurrences": events, "schedule_sha256": "0" * 64}) + "\n", results.line("exited_0")
            if words[0] == "submit":
                run_id = json.loads(options["input_text"])["run_id"]
                row = "replay_submit_unchanged" if run_id in submitted else "replay_submit_queued"
                submitted.append(run_id)
                return 0, "", results.line(row)
            if words[0] == "formats":
                replay: Any = import_runner("stack_replay")
                return 0, replay.formats_line({key: ("1", index) for index, key in enumerate(replay.FORMATS, start=1)}) + "\n", results.line("exited_0")
            return 0, "", results.line("exited_0")

        answers = iter(
            [
                ({"outcome": "finished", "exit_code": 0, "error": ""}, ["running"], 1.0),
                ({"outcome": "failed", "exit_code": 3, "error": "replay_gate_version_substituted"}, [], 1.0),
            ]
        )

        def wait_result(run: Any, run_id: str) -> tuple[dict[str, Any], list[str], float]:
            result, statuses, seconds = next(answers)
            return {"request": run_id, **result}, statuses, seconds

        stack.replay_command = replay_command
        stack.health = lambda service: "running/healthy"

        def compose_run(*words: str, **options: Any) -> tuple[int, str, str]:
            if "/opt/kafka/bin/kafka-get-offsets.sh" in words:
                return (*next(read), "")
            kept = [f"{run_id}.json" for run_id in submitted]
            return (*(listing or (lambda _, names: (0, "".join(f"{name}\n" for name in names))))(words, kept), "")

        stack.compose_run = compose_run
        with mock.patch.object(self.runner, "wait_result", wait_result), mock.patch.object(self.runner, "REPLAY_POLL_SECONDS", 0):
            self.runner.replay_cases(stack, store)
        return {item.case: item.passed for item in stack.record.observations}

    def sums(self, *totals: int) -> list[tuple[int, str]]:
        return [(0, offsets([total] + [0] * (self.partitions - 1))) for total in totals]

    def test_control_whole_replies_pass_every_replay_case(self) -> None:
        found = self.replay_observations(self.sums(0, 5, 5, 5))
        self.assertEqual(4, len(found))
        self.assertEqual([True] * 4, list(found.values()), found)

    def test_a_failed_opening_read_passes_no_case_that_counts_the_events(self) -> None:
        found = self.replay_observations([(1, ""), *self.sums(4, 4, 4)])
        self.assertEqual({"replay service waiting"}, {case for case, passed in found.items() if passed}, found)

    def test_a_count_of_events_in_the_manifest_that_is_no_whole_number_is_no_count(self) -> None:
        for events, sums in ((5.0, (0, 5, 5, 5)), (True, (0, 1, 1, 1))):
            with self.subTest(events=events):
                self.assertFalse(self.replay_observations(self.sums(*sums), events=events)["replay service: a submitted run"])

    def test_the_record_is_kept_only_when_the_listing_of_the_done_folder_succeeds_and_names_it(self) -> None:
        def failed(words: tuple[str, ...], names: list[str]) -> tuple[int, str]:
            return 1, "".join(f"{name}\n" for name in names)

        def still_in_the_inbox(words: tuple[str, ...], names: list[str]) -> tuple[int, str]:
            if "/opt/replay/state/inbox" not in words:
                return 0, ""
            waiting = "".join(f"{name}\n" for name in names)
            return 0, f"/opt/replay/state/inbox:\ndone\n{waiting}\n/opt/replay/state/inbox/done:\n"

        for label, listing in (("the listing fails", failed), ("the record is still in the inbox", still_in_the_inbox)):
            with self.subTest(label):
                self.assertFalse(self.replay_observations(self.sums(0, 5, 5, 5), listing=listing)["replay service: a submitted run"])

    def test_a_later_failed_read_fails_the_case_that_counts_with_it(self) -> None:
        cases = ("replay service: a submitted run", "replay service: the same record submitted again", "replay service: a substituted version (planted)")
        for position, failed in enumerate(cases, start=1):
            with self.subTest(failed):
                replies = self.sums(0, 5, 5, 5)
                replies[position] = (1, "")
                self.assertFalse(self.replay_observations(replies)[failed])


class Vault:
    """OpenBao's answers: each AppRole login gives a new token of its role, and a token reads only its role's own path. ``nessie_login`` replaces the answer
    of nessie's login."""

    def __init__(self, passwords: dict[str, str], nessie_login: tuple[int, dict[str, Any]] | None = None) -> None:
        self.passwords, self.nessie_login = passwords, nessie_login
        self.roles: dict[str, str] = {}
        self.logins: list[str] = []
        self.reads: list[tuple[str, str | None, int]] = []

    def __call__(self, method: str, path: str, token: str | None = None, body: Any = None) -> tuple[int, dict[str, Any]]:
        if path == "auth/approle/login":
            role = body["role_id"]
            self.logins.append(role)
            if role == "nessie" and self.nessie_login is not None:
                return self.nessie_login
            issued = f"token-{role}-{len(self.logins)}"
            self.roles[issued] = role
            return 200, {"auth": {"client_token": issued}}
        service = path.split("/")[3]
        allowed = self.roles.get(token or "") == service
        self.reads.append((service, token, 200 if allowed else 403))
        return (200, {"data": {"data": {"password": self.passwords[service]}}}) if allowed else (403, {})


@unittest.skipUnless(present("stack_joined"), ABSENT)
class JoinedStackRoleIsolation(unittest.TestCase):
    """A denial of another tool's path counts only for the token with which nessie's role just read its own path and got its own password."""

    CASE = "nessie's role on another tool's path"

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_joined")
        listed = (line.split("#", 1)[0].partition(":")[0].strip() for line in (ROOT / "compose" / "postgres_tools.txt").read_text().splitlines())
        self.tools = [name for name in listed if name]
        self.passwords = {tool: f"synthetic-password-{tool}" for tool in self.tools}

    def isolation(
        self, *, nessie_login: tuple[int, dict[str, Any]] | None = None, held: dict[str, str] | None = None, taken: str | None = None
    ) -> tuple[bool, Vault]:
        """Whether the role isolation case of ``secrets_cases`` passes, with ``held`` as the passwords in the host's files and ``taken`` as a token that OpenBao
        takes for nessie's role."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="joined_roles_")))
        stack = self.runner.Run.__new__(self.runner.Run)
        stack.record, stack.secrets, stack.platform = minimal_record(self.runner), folder / "secrets", folder
        stack.root_owner, stack.owner, stack.expected_owners = "0:0", "0:0", {}
        for name in ("postgres", "openbao"):
            (stack.secrets / name).mkdir(parents=True)
        (folder / ".env").write_text("synthetic\n")
        (stack.secrets / "openbao" / "bootstrap.secret_id").write_text("synthetic\n")
        for tool, password in (self.passwords | (held or {})).items():
            (stack.secrets / "postgres" / f"{tool}.password").write_text(f"{password}\n")
            (stack.secrets / "openbao" / f"{tool}.secret_id").write_text("synthetic-secret-id\n")
        vault = Vault(self.passwords, nessie_login)
        if taken is not None:
            vault.roles[taken] = "nessie"
        stack.api = vault
        stack.container = lambda service: "c" * 64
        stack.docker = lambda *words: (0, "1\n")
        stack.health = lambda service: "running/healthy"
        self.runner.secrets_cases(stack)
        (found,) = [item.passed for item in stack.record.observations if item.case == self.CASE]
        return found, vault

    def test_control_the_token_of_the_passing_own_read_is_the_one_that_the_other_path_refuses(self) -> None:
        passed, vault = self.isolation()
        self.assertTrue(passed)
        self.assertEqual(1, vault.logins.count("nessie"), "no second login for the denial")
        own = next(token for service, token, status in vault.reads if service == "nessie" and status == 200)
        self.assertEqual([403], [status for service, token, status in vault.reads if token == own and service != "nessie"])

    def test_a_login_whose_token_cannot_read_its_own_path_counts_no_denial(self) -> None:
        for label, login in (
            ("a token of blanks", (200, {"auth": {"client_token": "   "}})),
            ("a token with a line end", (200, {"auth": {"client_token": "abc\n"}})),
            ("a token that OpenBao does not know", (200, {"auth": {"client_token": "unknown-token"}})),
            ("the login answers 503", (503, {})),
            ("the login answers 503 with a token", (503, {"auth": {"client_token": "synthetic-token"}})),
            ("no token", (200, {"auth": {}})),
            ("an empty token", (200, {"auth": {"client_token": ""}})),
            ("a token that is no text", (200, {"auth": {"client_token": 7}})),
            ("no answer", (-1, {})),
        ):
            with self.subTest(label):
                passed, vault = self.isolation(nessie_login=login)
                self.assertFalse(passed)
                self.assertEqual([], [service for service, _, _ in vault.reads if service != "nessie" and service not in vault.roles.values()])

    def test_a_login_that_does_not_answer_200_with_one_token_in_its_form_counts_no_denial_even_if_openbao_took_the_token(self) -> None:
        for label, status, token in (
            ("a login that answers 503", 503, "synthetic-token"),
            ("a token of blanks", 200, "   "),
            ("a token of two words", 200, "a b"),
        ):
            with self.subTest(label):
                self.assertFalse(self.isolation(nessie_login=(status, {"auth": {"client_token": token}}), taken=token)[0])
        self.assertTrue(self.isolation(nessie_login=(200, {"auth": {"client_token": "synthetic-token"}}), taken="synthetic-token")[0])

    def test_an_own_read_that_does_not_give_the_host_s_password_counts_no_denial(self) -> None:
        self.assertFalse(self.isolation(held={"nessie": "another-synthetic-password"})[0])


class Replies:
    """``run_command`` for the runner: each Docker command answers with the next reply of its first word, the last one again and again."""

    def __init__(self, **replies: list[tuple[int, str, str]]) -> None:
        self.replies = replies
        self.asked: list[list[str]] = []

    def __call__(self, program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
        self.asked.append(list(arguments))
        queue = self.replies[arguments[0]]
        code, out, err = queue.pop(0) if len(queue) > 1 else queue[0]
        return CompletedProcess([program, *arguments], code, out, err)


FULL = "d4" * 32
OTHER_FULL = "e5" * 32


@unittest.skipUnless(present("stack_joined"), ABSENT)
class JoinedStackLookups(unittest.TestCase):
    """A check uses the result of a lookup only when the lookup exited 0 and gave one value in its exact form."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_joined")

    def stack(self) -> Any:
        stack = self.runner.Run.__new__(self.runner.Run)
        stack.record, stack.project, stack.environment = minimal_record(self.runner), f"p2_join3_{RUN}", {}
        return stack

    def passed(self, stack: Any, case: str) -> bool:
        (found,) = [item.passed for item in stack.record.observations if item.case == case]
        return bool(found)

    def test_a_container_is_one_full_id_of_the_standard_output_alone(self) -> None:
        for label, reply, expected in (
            ("one full ID", (0, f"{FULL}\n", ""), FULL),
            ("one full ID beside a warning", (0, f"{FULL}\n", "WARNING: a warning\n"), FULL),
            ("no container", (0, "", ""), ""),
            ("no container beside a warning", (0, "", "WARNING: a warning\n"), ""),
        ):
            with self.subTest(label), mock.patch.object(self.runner, "run_command", Replies(ps=[reply])):
                self.assertEqual(expected, self.stack().container("nessie"))
        for label, out in (("two containers", f"{FULL}\n{OTHER_FULL}\n"), ("a short ID", "d4d4d4d4d4d4\n"), ("no newline", FULL), ("a message", "error\n")):
            replies = Replies(ps=[(0, out, "")])
            with self.subTest(label), mock.patch.object(self.runner, "run_command", replies), self.assertRaises(self.runner.ListingFailed):
                self.stack().container("nessie")
        self.assertEqual(["--no-trunc"], [word for word in replies.asked[0] if word == "--no-trunc"])

    def test_health_inspects_only_a_container_that_the_lookup_named_and_reads_one_state(self) -> None:
        for label, listed, inspected, expected in (
            ("healthy", (0, f"{FULL}\n", ""), (0, "running/healthy\n", ""), "running/healthy"),
            ("no container", (0, "", ""), (0, "running/healthy\n", ""), "absent"),
            ("the inspect fails", (0, f"{FULL}\n", ""), (1, "running/healthy\n", ""), "unread"),
            ("another form", (0, f"{FULL}\n", ""), (0, "Error: no such object\n", ""), "unread"),
        ):
            replies = Replies(ps=[listed], inspect=[inspected])
            with self.subTest(label), mock.patch.object(self.runner, "run_command", replies):
                self.assertEqual(expected, self.stack().health("nessie"))
            self.assertEqual([FULL] if listed[1] else [], [words[-1] for words in replies.asked if words[0] == "inspect"])

    def test_the_old_order_passes_only_on_a_state_of_nessie_that_was_read(self) -> None:
        past = float(self.runner.OLD_ORDER_DEADLINE_SECONDS + 1)
        for state, postgres, seconds, expected in (
            ("running/unhealthy", "running/healthy", past, True),
            ("running/starting", "running/healthy", past, True),
            ("running/starting", "running/healthy", 1.0, False),
            ("running/healthy", "running/healthy", past, False),
            ("absent", "running/healthy", past, False),
            ("unread", "running/healthy", past, False),
            ("exited/unhealthy", "running/healthy", past, False),
            ("running/starting", "running/starting", past, False),
            ("running/starting", "running/unhealthy", past, False),
            ("running/starting", "exited/unhealthy", past, False),
            ("running/starting", "absent", past, False),
            ("running/starting", "unread", past, False),
        ):
            with self.subTest(state=state, postgres=postgres, seconds=seconds):
                stack = self.stack()
                stack.address = "10.0.0.1"
                # The start in parts gives the seconds of its ansible-playbook calls alone (tool-reply module, part B).
                stack.first_start = lambda *_, seconds=seconds, **__: (1, (1, 0, 1), seconds, self.parts())
                stack.health = lambda service, state=state, postgres=postgres: postgres if service == "postgres" else state
                self.runner.old_order(stack)
                self.assertEqual(expected, stack.record.observations[-1].passed)

    def parts(self) -> int:
        """The number of the last part of the old order, which holds the start of every service."""
        parts = self.runner.given_parts([self.runner.UNLOCK_KEY, *self.runner.old_order_steps("10.0.0.1")])
        everything = f"compose_stack_start_services: {json.dumps(self.runner.ALWAYS_ON)}\n"
        self.assertEqual([len(parts)], [number for number, (part, _) in enumerate(parts, start=1) if everything in "".join(part)])
        return len(parts)

    def test_the_old_order_passes_only_when_the_start_of_every_service_is_the_part_that_failed(self) -> None:
        """A bootstrap that failed after more than the deadline, with a Nessie that another start left, is no proof about the start (review 3, C1)."""
        for part in range(self.parts() + 1):
            with self.subTest(failed_part=part):
                stack = self.stack()
                stack.address = "10.0.0.1"
                stack.first_start = lambda *_, part=part, **__: (2, (1, 0, 1), float(self.runner.OLD_ORDER_DEADLINE_SECONDS + 1), part)
                stack.health = lambda service: "running/healthy" if service == "postgres" else "running/starting"
                self.runner.old_order(stack)
                self.assertEqual(part == self.parts(), stack.record.observations[-1].passed)

    def test_the_old_order_needs_ansible_s_own_recap_of_one_failed_task(self) -> None:
        """An exit code and a long run alone are also those of a playbook that broke or lost the host: the planted failure is one task that failed."""
        for label, recap, expected in (
            ("one failed task", (1, 0, 1), True),
            ("no recap", (-1, -1, -1), False),
            ("no failed task", (1, 0, 0), False),
            ("the host was lost", (0, 1, 0), False),
        ):
            with self.subTest(label):
                stack = self.stack()
                stack.address = "10.0.0.1"
                stack.first_start = lambda *_, recap=recap, **__: (2, recap, float(self.runner.OLD_ORDER_DEADLINE_SECONDS + 1), self.parts())
                stack.health = lambda service: "running/healthy" if service == "postgres" else "running/starting"
                self.runner.old_order(stack)
                self.assertEqual(expected, stack.record.observations[-1].passed)

    def containers(self, *rounds: dict[str, str]) -> Any:
        """``Run.container`` that answers from one mapping of services for each round of lookups, the last one again and again."""
        asked: list[str] = []

        def container(service: str) -> str:
            asked.append(service)
            return rounds[min((len(asked) - 1) // len(self.runner.START_SERVICES), len(rounds) - 1)].get(service, "")

        return container

    def every(self) -> dict[str, str]:
        return {service: f"{index:064x}" for index, service in enumerate(self.runner.START_SERVICES, start=1)}

    def test_a_second_deploy_keeps_containers_only_when_each_one_was_found_both_times(self) -> None:
        for label, found, expected in (
            ("every container", self.every(), True),
            ("no container", {}, False),
            ("one missing", self.every() | {"nessie": ""}, False),
        ):
            with self.subTest(label):
                stack = self.stack()
                stack.deploy = lambda *_, **__: (0, "", (0, 0, 0), 1.0)
                stack.container = self.containers(found)
                self.runner.second_deploy(stack)
                self.assertEqual(expected, self.passed(stack, "second deploy"))

    def planted_change(self, before: dict[str, str], after: dict[str, str]) -> dict[str, bool]:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="joined_config_")))
        stack = self.stack()
        stack.platform = folder
        placed = folder / "compose" / "openbao" / "start.sh"
        data_cache.make_folder(placed.parent, parents=True)
        tracked = (ROOT / "compose" / "openbao" / "start.sh").read_text()
        data_cache.write_text(placed, tracked)

        def deploy(name: str, *_: Any, **__: Any) -> tuple[int, str, tuple[int, int, int], float]:
            placed.write_text(tracked)
            return 0, "", (0, 0, 0) if name == "planted_config_control" else (1, 0, 0), 1.0

        stack.deploy = deploy
        stack.health = lambda service: "running/healthy"
        stack.container = self.containers(before, after)
        self.runner.planted_config_change(stack)
        return {item.case: item.passed for item in stack.record.observations}

    def test_only_openbao_is_recreated_only_when_every_container_was_found_before_and_after(self) -> None:
        every = self.every()
        recreated = every | {"openbao": "f" * 64}
        case, control = "a placed configuration file changed (planted)", "the deploy after the recreation (control)"
        self.assertEqual({case: True, control: True}, self.planted_change(every, recreated))
        self.assertFalse(self.planted_change(every | {"openbao": ""}, recreated)[case], "openbao had no container before")
        missing = {service: found for service, found in recreated.items() if service != "nessie"}
        self.assertEqual({case: False, control: False}, self.planted_change(missing, every | missing | {"nessie": ""}))
        self.assertEqual({case: False, control: False}, self.planted_change({}, {"openbao": "f" * 64}))

    def test_the_first_commit_needs_the_hash_of_the_empty_history_and_of_main(self) -> None:
        empty, head = "0" * 64, "1" * 64
        for label, config, found, expected in (
            ("both hashes", {"noAncestorHash": empty}, head, True),
            ("main is the empty history", {"noAncestorHash": empty}, empty, False),
            ("no hash of the empty history", {}, head, False),
            ("a hash of the empty history that is no hash", {"noAncestorHash": "none"}, head, False),
            ("a head that is no hash", {"noAncestorHash": empty}, "main", False),
        ):
            nessie = types.SimpleNamespace(
                config=lambda config=config: config,
                reference=lambda name, found=found: types.SimpleNamespace(hash=found),
                entries=lambda name: [self.runner.PROJECT_NAMESPACE],
            )
            stack = self.stack()
            stack.ports = {"nessie": 1}
            with self.subTest(label), mock.patch.object(self.runner, "NessieClient", return_value=nessie):
                self.runner.nessie_first_commit(stack)
                self.assertEqual(expected, stack.record.observations[-1].passed)

    def proof(self, main: str, branch: str, hashes: list[str], error: str | None = None, launch: Callable[..., tuple[int, str, str]] | None = None) -> bool:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="joined_proof_")))
        registry = run_registry.Registry(folder, RUN)
        stack = self.stack()
        stack.run = types.SimpleNamespace(token=RUN, registry=registry, record=stack.record)
        stack.compose_entries, stack.docker_command, stack.ports = [], ["docker", "compose"], {"nessie": 1}
        stack.reader = lambda: Engine().apart
        output = "".join(f"RESULT {json.dumps({'branch_hash': found})}\n" for found in hashes)
        nessie = types.SimpleNamespace(reference=lambda name: types.SimpleNamespace(hash=main if name == "main" else branch))
        with (
            mock.patch.object(self.runner, "NessieClient", return_value=nessie),
            mock.patch.object(self.runner, "launch_in_slot", launch or (lambda *_: (0, output, results.line("exited_0") if error is None else error))),
            mock.patch.object(run_registry, "local_docker", lambda _: Engine()),
        ):
            self.runner.spark_proof(stack)
        return self.passed(stack, "Spark catalog proof job") if any(item.case == "Spark catalog proof job" for item in stack.record.observations) else False

    def test_the_spark_proof_s_launch_adds_no_progress_line_to_the_job_s_reply(self) -> None:
        commands: list[list[str]] = []

        def launch(_run: Any, command: list[str], *_args: Any, **_options: Any) -> tuple[int, str, str]:
            commands.append(command)
            return 0, "", ""

        self.proof("1" * 64, "2" * 64, ["2" * 64], launch=launch)
        self.assertEqual(1, len(commands))
        words = commands[0]
        before, job = words[: words.index("run")], words[words.index("run") + 1 : words.index(self.runner.service_of(self.runner.PROOF_JOB))]
        self.assertIn(("--progress", "quiet"), list(itertools.pairwise(before)), "Compose writes its own lines before the job's reply")
        self.assertIn(("--env", self.runner.progress_off()[1]), list(itertools.pairwise(job)), "Spark writes its progress bar beside the job's reply")

    def test_the_spark_proof_needs_one_result_and_hashes_in_their_form(self) -> None:
        main, branch = "1" * 64, "2" * 64
        self.assertTrue(self.proof(main, branch, [branch]))
        for label, found in (
            ("an empty hash on both sides", self.proof(main, "", [""])),
            ("a word on both sides", self.proof(main, "main", ["main"])),
            ("two results, the last one right", self.proof(main, branch, ["3" * 64, branch])),
            ("two results, the first one right", self.proof(main, branch, [branch, "3" * 64])),
            ("a main that is no hash", self.proof("main", branch, [branch])),
            ("a traceback beside the result", self.proof(main, branch, [branch], "Traceback (most recent call last):\nRuntimeError: synthetic\n")),
            ("a refusal row beside the result", self.proof(main, branch, [branch], results.line("catalog_proof_catalog_error"))),
            ("no row beside the result", self.proof(main, branch, [branch], "")),
        ):
            with self.subTest(label):
                self.assertFalse(found)

    def test_the_group_of_the_docker_socket_is_one_line_of_ascii_digits(self) -> None:
        for label, reply, good in (
            ("one number", (0, "20\n", ""), True),
            ("another script's digits", (0, "\u0662\u0660\n", ""), False),
            ("blanks around it", (0, " 20 \n\n", ""), False),
            ("no newline", (0, "20", ""), False),
            ("a failed command", (1, "20\n", ""), False),
        ):
            folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="joined_socket_")))
            stack = self.stack()
            stack.run = types.SimpleNamespace(token=RUN, registry=run_registry.Registry(folder, RUN))
            free = {"container": [(1, "", "Error response from daemon: No such container\n")], "ps": [(0, "", "")]}
            with self.subTest(label), mock.patch.object(self.runner, "run_command", Replies(run=[reply], **free)):
                if good:
                    self.assertEqual("20", stack.socket_gid())
                else:
                    with self.assertRaises(RuntimeError):
                        stack.socket_gid()

    def test_a_listing_of_the_running_containers_holds_one_full_id_and_one_service_a_line(self) -> None:
        good = f"{FULL}\tnessie\tp-nessie-1\n{OTHER_FULL}\tkafka\tp-kafka-1\n"
        with mock.patch.object(self.runner, "run_command", Replies(ps=[(0, good, "")])):
            self.assertEqual({FULL: "nessie", OTHER_FULL: "kafka"}, self.stack().running_containers())
        for label, out in (
            ("a short ID", "d4d4d4d4d4d4\tnessie\tp-nessie-1\n"),
            ("no newline", f"{FULL}\tnessie\tp-nessie-1"),
            ("a service with a space", f"{FULL}\tness ie\tp-nessie-1\n"),
            ("no name", f"{FULL}\tnessie\n"),
        ):
            with self.subTest(label), mock.patch.object(self.runner, "run_command", Replies(ps=[(0, out, "")])), self.assertRaises(self.runner.ListingFailed):
                self.stack().running_containers()

    def test_a_listing_that_names_one_container_twice_is_no_listing(self) -> None:
        """Two ``docker ps`` rows for one ID, with the same or contradictory service labels, gave the last label (delta recheck of the error table, N7): a
        listing that names a container twice is no whole listing and raises."""
        for label, out in (
            ("contradictory service labels", f"{FULL}\tpostgres\tp-1\n{FULL}\topenbao\tp-1\n"),
            ("the same row twice", f"{FULL}\tnessie\tp-1\n{FULL}\tnessie\tp-1\n"),
            ("one ID twice around another", f"{FULL}\tnessie\tp-1\n{OTHER_FULL}\tkafka\tp-2\n{FULL}\tnessie\tp-1\n"),
        ):
            with self.subTest(label), mock.patch.object(self.runner, "run_command", Replies(ps=[(0, out, "")])), self.assertRaises(self.runner.ListingFailed):
                self.stack().running_containers()


@unittest.skipUnless(present("stack_joined"), ABSENT)
class JoinedStackRegistry(unittest.TestCase):
    """What the project makes is registered and read free before the one launch path sends it (design M4), and removed by its exact registered name."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_joined")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="joined_registry_")))
        self.registry = run_registry.Registry(folder, RUN)
        self.engine = Engine()
        self.enterContext(mock.patch.object(run_registry, "local_docker", lambda _: self.engine))
        self.run_of = types.SimpleNamespace(token=RUN, registry=self.registry, record=minimal_record(self.runner))

    def stack(self) -> Any:
        stack = self.runner.Run.__new__(self.runner.Run)
        stack.run, stack.record, stack.project, stack.compose_entries = self.run_of, self.run_of.record, f"p2_join3_{RUN}", []
        stack.reader = lambda: self.engine.apart
        return stack

    def deploy(self, stack: Any, command: Any) -> None:
        stack.scratch = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="joined_deploy_")))
        stack.variables, stack.environment, stack.address = {}, {}, "10.0.0.1"
        stack.own, stack.own_files, stack.settings = stack.scratch, {}, {}
        with mock.patch.object(self.runner, "run_command", command):
            stack.deploy("first")

    def appear(self, stack: Any) -> str:
        """The container of one always-on service is on the engine with the project's label."""
        entry = next(entry for entry in stack.compose_entries if entry.kind == "container")
        self.engine.add("container", entry.name, entry.label)
        return str(entry.name)

    def test_each_always_on_container_each_named_volume_and_the_network_are_registered_with_the_token(self) -> None:
        stack = self.stack()
        stack.register()
        names = {(entry.kind, entry.name) for entry in self.registry.entries()}
        project = f"p2_join3_{RUN}"
        for service in self.runner.ALWAYS_ON:
            self.assertIn(("container", f"{project}-{service}-1"), names)
        for volume in ("postgres_data", "caddy_data", "replay_state", "workload_access_replay", "lake_warehouse"):
            self.assertIn(("volume", f"{project}_{volume}"), names)
        self.assertIn(("network", f"{project}_default"), names)
        self.assertTrue(all(RUN in name for _, name in names))

    def test_control_a_deploy_that_fails_has_what_it_made_removed_by_name_and_read_back_clean(self) -> None:
        stack = self.stack()
        stack.register()
        made: list[str] = []

        def failing(*_: Any, **__: Any) -> CompletedProcess[str]:
            launched()
            made.append(self.appear(stack))
            return CompletedProcess(["ansible-playbook"], 2, "", "")

        self.deploy(stack, failing)
        self.assertTrue(all(self.registry.cleared(entry) for entry in stack.compose_entries))
        cleaner = stack.cleaner()
        self.assertTrue(all([cleaner.remove(entry) for entry in stack.compose_entries]))
        self.assertEqual(made, [name for name in self.engine.removed() if name in made])
        self.assertTrue(cleaner.read_back())

    def test_a_deploy_with_a_taken_name_launches_nothing_and_marks_nothing(self) -> None:
        stack = self.stack()
        stack.register()
        name = self.appear(stack)

        def never(*_: Any, **__: Any) -> CompletedProcess[str]:
            raise AssertionError("the deploy was sent")

        with self.assertRaises(admitted_launch.NameTaken):
            self.deploy(stack, never)
        self.assertFalse(any(self.registry.cleared(entry) for entry in stack.compose_entries))
        cleaner = stack.cleaner()
        run_minimal.remove_registered(Steps(), cleaner, run_registry.REMOVED_DOCKER_KINDS)  # type: ignore[arg-type]
        self.assertEqual(([], True), (self.engine.removed(), ("container", name) in self.engine.held))
        self.assertTrue(cleaner.read_back(), "a refused launch launched nothing, so its taken name is no left resource (lead answer d)")

    def test_a_spark_proof_that_the_slot_check_refuses_leaves_its_names_read_back_absent(self) -> None:
        stack = self.stack()
        stack.register()
        stack.docker_command, stack.environment, stack.ports = ["docker", "compose"], {}, {"nessie": 1}
        nessie = mock.Mock()
        nessie.return_value.reference.return_value.hash = "1" * 64
        with (
            mock.patch.object(self.runner, "NessieClient", nessie),
            mock.patch.object(self.runner, "launch_in_slot", side_effect=SlotBusy("held")),
            self.assertRaises(SlotBusy),
        ):
            self.runner.spark_proof(stack)
        volumes = [entry for entry in self.registry.entries("volume") if self.registry.cleared(entry)]
        self.assertTrue(volumes, "the proof's own volumes are read free and marked before its launch")
        self.assertTrue(all(stack.cleaner().absent(entry) for entry in volumes))

    def test_the_socket_probe_is_a_registered_container_with_the_run_s_label_read_free_before_it_starts(self) -> None:
        seen: list[tuple[bool, bool, list[str]]] = []

        def command(program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
            name = arguments[arguments.index("--name") + 1]
            entries = self.registry.entries("container")
            seen.append((name in [entry.name for entry in entries], all(self.registry.cleared(entry) for entry in entries), arguments))
            return CompletedProcess([program, *arguments], 0, "0\n", "")

        with mock.patch.object(self.runner, "run_command", command):
            self.assertEqual("0", self.stack().socket_gid())
        ((registered, cleared, words),) = seen
        self.assertEqual((True, True), (registered, cleared))
        self.assertIn(f"{run_registry.RUN_LABEL}={RUN}", words)

    def test_no_record_of_the_runner_can_hold_a_value_and_it_removes_only_through_the_shared_code(self) -> None:
        source = (E2E / "stack_joined.py").read_text()
        self.assertEqual([], run_minimal.source_problems(source))
        self.assertEqual([], old_removals(source))


# The role steps that make a secret file on an empty host, each with the files that it makes in the platform folder.
MADE_BY = {
    "name: unlock_key": (".env",),
    "tasks_from: passwords.yml": tuple(f"secrets/postgres/{name}.password" for name in ("postgres", "nessie", "dagster", "alloy", "apicurio", "airbyte")),
    "tasks_from: prepare.yml": ("secrets/openbao/bootstrap.secret_id",),
    "tasks_from: grafana_password.yml": ("secrets/grafana/admin.password",),
}


@unittest.skipUnless(present("stack_joined"), ABSENT)
class JoinedStackSecretFiles(unittest.TestCase):
    """The services mount copies of the role's secret files with the host's owner and mode, each given before the first service that mounts it starts. The
    role's own files stay the runner's, so the role and the runner still read them (on Linux a file of another user cannot be read)."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_joined")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="joined_secrets_"))).resolve()
        self.registry = run_registry.Registry(folder, RUN)
        self.scratch = run_registry.scratch_folder(self.registry, "stack_joined", within=folder)
        self.engine = Engine()
        self.events: list[str] = []
        self.given: dict[str, str] = {}
        self.environments: list[dict[str, str]] = []
        self.texts: list[str] = []
        self.failing = ""
        self.recap = "localhost : ok=1 changed=1 unreachable=0 failed=0 skipped=0 rescued=0 ignored=0\n"
        self.differing: list[str] = []
        patches: list[Any] = [
            mock.patch.object(run_registry, "local_docker", lambda _: self.engine),
            mock.patch.object(self.runner, "run_command", self.command),
            mock.patch.object(self.runner, "free_ports", lambda count: [16200 + number for number in range(count)]),
            mock.patch.object(self.runner.Run, "socket_gid", lambda _: "0"),
            mock.patch.object(self.runner.Run, "reader", lambda _: self.engine.apart),
            mock.patch.object(local_secrets, "image_volumes", lambda *_: []),
            mock.patch.object(local_secrets.LocalSecrets, "differing", lambda _: self.differing),
        ]
        for patch in patches:
            self.enterContext(patch)
        run = types.SimpleNamespace(token=RUN, registry=self.registry, record=minimal_record(self.runner))
        run.record.revision = "no commit"
        self.stack = self.runner.Run(run, self.scratch)
        self.stack.register()
        self.stack.place_k3s_stand_ins()

    def command(self, program: str, words: list[str], **options: Any) -> CompletedProcess[str]:
        """A playbook, which makes the files of its role steps as this user, or the one-off that gives the files."""
        if program.endswith("ansible-playbook"):
            text = Path(words[-1]).read_text()
            self.environments.append(dict(options["env"]))
            self.texts.append(text)
            for place, step in enumerate(STEP.finditer(text)):
                self.events += [f"start {step['vars'].splitlines()[0].partition(': ')[2]}"] if step["file"] == "start.yml" else []
                self.events += ["accounts"] if step["file"] == "provision.yml" else []
                if step["file"] == self.failing:
                    return CompletedProcess(words, 2, "", "")
                for path in [self.stack.platform / name for key, names in MADE_BY.items() if key in step[0] for name in names]:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    if not path.exists():
                        path.write_text(f"synthetic {path.name} {place}\n")
                        path.chmod(0o400)
            return CompletedProcess(words, 0, self.recap, "")
        if words[:1] == ["run"] and "--volume" in words:
            folder = Path(words[words.index("--volume") + 1].removesuffix(f":{local_secrets.MOUNT}"))
            lines = str(options["input_text"]).splitlines()
            self.events.append("give " + " ".join(sorted(line.split()[2] for line in lines)))
            for owner, mode, relative in (line.split() for line in lines):
                self.given[relative] = f"{owner} {mode} {(folder / relative).read_text()}"
                (folder / relative).chmod(0)
            self.folder = folder
            return CompletedProcess(words, 0, "", "")
        return CompletedProcess(words, *self.engine.apart(words))

    def test_each_file_is_given_with_the_hosts_owner_before_the_first_service_that_mounts_it_starts(self) -> None:
        code, recap, _, failed = self.stack.first_start("first")
        self.assertEqual((0, (3, 0, 0), 0), (code, recap, failed))
        first = "give " + " ".join(
            sorted(
                [
                    *(item.relative for item in local_secrets.stand_in_plan(self.folder)),
                    *("openbao/bootstrap.secret_id", "openbao/unlock.env"),
                    *(f"postgres/{name}.password" for name in ("alloy", "apicurio", "dagster", "nessie", "postgres")),
                ]
            )
        )
        last = f"start {json.dumps(self.runner.FIRST_SERVICES)}"
        self.assertEqual([first, 'start ["openbao"]', "give grafana/admin.password", 'start ["postgres"]', "accounts", last], self.events)
        plan = [
            *local_secrets.host_plan(self.folder, ("alloy", "apicurio", "dagster", "nessie")),
            *local_secrets.service_plan(self.folder, ("openbao", "openbao_unlock_key", "grafana")),
        ]
        stand_ins = {item.relative: f"10001:10001 0400 {local_secrets.STAND_IN_TEXT}" for item in local_secrets.stand_in_plan(self.folder)}
        self.assertEqual(stand_ins, {name: self.given.pop(name) for name in stand_ins})
        self.assertEqual({item.relative for item in plan}, set(self.given))
        for item in plan:
            source = self.stack.platform / (".env" if item.relative == "openbao/unlock.env" else f"secrets/{item.relative}")
            self.assertEqual(f"{item.owner[0]}:{item.owner[1]} 0400 {source.read_text()}", self.given[item.relative])
        self.assertEqual([True, True], [item.passed for item in self.stack.record.observations if item.case == "secret files"])

    def test_every_deploy_and_compose_command_mounts_the_given_folder_and_the_role_s_own_folder_is_another_one(self) -> None:
        self.stack.first_start("first")
        self.stack.deploy("second")
        for environment in [*self.environments, self.stack.environment]:
            self.assertEqual(set(), environment.keys() & run_settings.compose_names(ROOT / "compose"), "the start reads the scratch host.env alone")
        self.assertEqual(str(self.folder), self.stack.settings["SECRETS_DIR"])
        self.assertEqual(str(self.folder / "openbao" / "unlock.env"), self.stack.settings["OPENBAO_UNLOCK_KEY_FILE"])
        rendering = [text for text in self.texts if "tasks_from: render_environment.yml" in text]
        self.assertEqual(2, len(rendering), "the first deploy and the later one")
        for text in rendering:
            put = text.index("~ run_settings_lines", text.index("tasks_from: render_environment.yml"))
            self.assertEqual(2, text.count(json.dumps(run_settings.lines(self.stack.settings))), "taken out before the render and put after it")
            self.assertLess(put, (text + "tasks_from: start.yml").index("tasks_from: start.yml"), "the run's lines stand before the first start")
        self.assertNotEqual(self.stack.secrets, self.folder)
        self.assertNotIn("compose_stack_secrets_directory", self.stack.variables)
        self.assertEqual(4, len(self.environments), "three parts of the first deploy, and a later deploy is one playbook")

    def test_the_steps_that_read_a_service_on_the_local_address_get_the_run_s_own_port(self) -> None:
        for variable, service in (("compose_stack_registry_port", "apicurio"), ("compose_stack_loki_port", "loki")):
            with self.subTest(service):
                self.assertEqual(self.stack.ports[service], self.stack.variables.get(variable))

    def test_aistor_s_stand_in_record_is_readable_in_the_folder_that_the_code_location_mounts_whole(self) -> None:
        self.stack.first_start("first")
        self.assertEqual(0o644, (self.folder / "aistor_state" / "state").stat().st_mode & 0o777)

    def test_the_start_checks_each_mounted_file_against_the_owner_that_the_run_gave_it(self) -> None:
        self.stack.first_start("first")
        given = {relative: line.split()[0] for relative, line in self.given.items()}
        self.assertEqual({}, owner_differences(given, self.runner.ALWAYS_ON, self.stack.variables))

    def test_the_run_s_compose_folder_holds_every_change_and_no_command_takes_a_second_file(self) -> None:
        self.assertEqual(1, self.stack.docker_command.count("--file"))
        self.assertEqual(self.stack.docker_command, self.stack.variables["compose_stack_command"])
        self.stack.first_start("first")
        self.stack.deploy("second")
        for text in [text for text in self.texts if "tasks_from: place_files.yml" in text]:
            for name in self.stack.own_files:
                self.assertGreater(text.rindex(str(self.stack.own / name)), text.index("tasks_from: place_files.yml"), name)

    def test_each_mount_of_the_run_s_services_has_a_source_that_the_guard_allows(self) -> None:
        """The guard takes a bind source only from the Compose folder, a listed setting or the host's own paths, and a volume of a workload's folder only
        from an access setting (compose_guard.py, ``ROOTS``, ``ACCESS_SETTINGS`` and ``HOST_PATHS``)."""
        defined = {name: yaml.safe_load((self.stack.own / name).read_text()) for name in self.stack.own_files if name.endswith(".yml")}
        for path in sorted((ROOT / "compose" / "services").glob("*.yml")):
            defined.setdefault(f"services/{path.name}", yaml.safe_load(path.read_text()))
        for name, document in defined.items():
            for service, definition in document["services"].items():
                for mount in definition.get("volumes") or [] if service in self.runner.ALWAYS_ON else []:
                    source = str(mount).split(":")[0]
                    with self.subTest(file=name, service=service, source=source):
                        self.assertTrue(source in compose_guard.HOST_PATHS or source in (document.get("volumes") or {}))
            devices = [str(((volume or {}).get("driver_opts") or {}).get("device", "")) for volume in (document.get("volumes") or {}).values()]
            for setting in [device.removeprefix("${").partition(":")[0] for device in devices if device]:
                self.assertIn(setting, compose_guard.ACCESS_SETTINGS)
                if document["services"].keys() & set(self.runner.ALWAYS_ON) and not setting.startswith("START_"):
                    self.assertTrue(Path(self.stack.settings[setting]).is_dir(), f"{setting}: the guard refuses a volume whose folder is missing")
        caddy = defined["services/caddy.yml"]["services"]["caddy"]
        self.assertNotIn("/var/run/tailscale:/var/run/tailscale:ro", caddy["volumes"])
        self.assertNotIn("network_mode", caddy)

    def test_the_fixed_subnet_is_a_network_of_the_run_s_own_that_the_trial_project_does_not_make_again(self) -> None:
        """Two networks of one subnet cannot exist together, so the guard's trial project could not be made beside the started project."""
        document = yaml.safe_load((self.stack.own / "services" / "caddy.yml").read_text())
        self.assertEqual({"edge": {"name": self.stack.edge, "external": True}}, document["networks"])
        self.assertEqual({"edge": {"ipv4_address": self.stack.address}}, document["services"]["caddy"]["networks"])
        texts = [(self.stack.own / name).read_text() for name in self.stack.own_files]
        self.assertFalse([text for text in texts if "subnet" in text])
        made: list[list[str]] = []

        def command(program: str, words: list[str], **options: Any) -> CompletedProcess[str]:
            if words[:2] == ["network", "create"]:
                made.append(words)
                return CompletedProcess(words, 0, "0" * 64 + "\n", "")
            return self.command(program, words, **options)

        with mock.patch.object(self.runner, "run_command", command):
            self.stack.make_edge()
        ((*_, last),) = made
        self.assertEqual(self.stack.edge, last)
        (entry,) = [entry for entry in self.registry.entries("network") if entry.name == last]
        self.assertTrue(self.registry.cleared(entry), "the network's name is registered and read free before its launch")
        self.assertIn(f"10.231.{self.stack.address.split('.')[2]}.0/24", made[0])

    def test_caddy_reaches_the_real_trino_on_the_run_s_network_through_the_tracked_route(self) -> None:
        gateway = (self.stack.own / "caddy" / "Caddyfile.test").read_text()
        tracked = (ROOT / "compose" / "caddy" / "Caddyfile").read_text()
        self.assertEqual(tracked.replace(*self.runner.TEST_CERTIFICATES), gateway.replace("reverse_proxy trino:8080\n", "reverse_proxy 127.0.0.1:8080\n"))
        self.assertEqual(1, gateway.count("reverse_proxy trino:8080\n"))
        caddy = yaml.safe_load((self.stack.own / "services" / "caddy.yml").read_text())["services"]["caddy"]
        self.assertEqual([f"127.0.0.1:{self.stack.ports['caddy']}:9444"], caddy["ports"])
        trino = yaml.safe_load((self.stack.own / "services" / "trino.yml").read_text())
        service = yaml.safe_load((ROOT / "compose" / "services" / "trino.yml").read_text())["services"]["trino"]
        self.assertEqual(service | {"networks": ["default", "edge"]}, trino["services"]["trino"])
        self.assertEqual({"edge": {"name": self.stack.edge, "external": True}}, trino["networks"])

    def test_trino_through_caddy_passes_only_on_a_whole_answer_of_a_started_trino(self) -> None:
        asked: list[tuple[Any, ...]] = []

        def passed(answer: object) -> bool:
            def get(*words: Any, **_options: Any) -> object:
                asked.append(words)
                return answer

            with mock.patch.object(self.runner, "try_get", get):
                self.runner.gateway_case(self.stack)
            return bool(self.stack.record.observations[-1].passed)

        def reply(status: int, body: str) -> types.SimpleNamespace:
            return types.SimpleNamespace(status=status, body=body)

        self.assertTrue(passed(reply(200, '{"starting": false}')))
        self.assertEqual([("127.0.0.1", self.stack.ports["caddy"], self.runner.GATEWAY_NAME, "/v1/info")], asked)
        # Caddy asks the Tailscale daemon for the certificate of a name under ts.net, and the run starts no daemon.
        self.assertFalse(self.runner.GATEWAY_NAME.endswith(".ts.net"))
        for name, answer in (
            ("the forwarded headers are refused", reply(406, "")),
            ("a refusal with a good body", reply(406, '{"starting": false}')),
            ("the gateway error", reply(502, "Gateway error 502")),
            ("a Trino that still starts", reply(200, '{"starting": true}')),
            ("a body that is no JSON", reply(200, "gateway ok")),
            ("a body that is no object", reply(200, "[]")),
            ("no answer", "no answer"),
        ):
            with self.subTest(name):
                self.assertFalse(passed(answer))

    def test_the_replay_s_files_are_in_the_access_folder_that_its_service_mounts(self) -> None:
        access = Path(self.stack.settings["REPLAY_ACCESS_DIR"])
        record = self.runner.replay_record("synthetic")
        for inside, path in (
            (record["object_store"]["root"], self.runner.landed_folder(self.scratch)),
            (record["manifest_reference"], self.stack.replay_run / "manifest_reference.json"),
        ):
            self.assertEqual(path, access / Path(inside).relative_to("/run/workload_access"))
        self.assertNotIn("services/replay.yml", self.stack.own_files)

    def test_the_starter_s_folders_are_the_run_s_own(self) -> None:
        folder = Path(self.stack.variables["host_starter_directory"])
        self.assertTrue(folder.is_relative_to(self.scratch))
        self.assertTrue(all((folder / name).is_dir() for name in ("requests/ready", "requests/jobs", "requests/inputs", "results")))

    def test_a_file_that_keeps_another_owner_starts_no_service(self) -> None:
        self.differing = ["nessie"]
        code, _, _, failed = self.stack.first_start("first")
        self.assertNotEqual(0, code)
        self.assertEqual(1, failed)
        self.assertEqual([], [event for event in self.events if event.startswith("start")])
        self.assertEqual([False], [item.passed for item in self.stack.record.observations if item.case == "secret files"])

    def test_the_sums_of_the_recaps_are_no_recap_when_one_part_gave_none(self) -> None:
        self.recap = "ok=1 changed=1 unreachable=0 failed=0\n"
        code, recap, _, _ = self.stack.first_start("first")
        self.assertEqual((0, (-1, -1, -1)), (code, recap))

    def test_a_part_that_fails_gives_no_file_and_runs_no_later_part(self) -> None:
        self.failing = "passwords.yml"
        code, _, _, failed = self.stack.first_start("first")
        self.assertEqual((2, [], 1), (code, self.events, failed))

    def test_the_old_order_gives_the_files_in_the_same_way(self) -> None:
        self.stack.first_start("old", [self.runner.UNLOCK_KEY, *self.runner.old_order_steps("10.0.0.1")])
        self.assertEqual(["give", "start", "give", "start", "accounts"], [event.split()[0] for event in self.events])

    def old_order_verdict(self, *seconds: float, fails: int = 3) -> bool:
        """The verdict of the old order whose parts take ``seconds``: each before part ``fails`` ends well, and that part (the last one, the start, when none
        is given) fails while Nessie still starts."""
        parts = iter(seconds)

        def deploy(name: str, steps: list[str], extra: dict[str, Any]) -> tuple[int, str, tuple[int, int, int], float]:
            return (2, "", (0, 0, 1), next(parts)) if name == f"old_order_{fails}" else (0, "", (1, 0, 0), next(parts))

        with (
            mock.patch.object(self.stack, "deploy", deploy),
            mock.patch.object(self.stack, "give", lambda names: True),
            mock.patch.object(self.stack, "health", lambda service: "running/healthy" if service == "postgres" else "running/starting"),
        ):
            self.runner.old_order(self.stack)
        return bool(self.stack.record.observations[-1].passed)

    def test_the_preparation_of_the_old_order_counts_no_second_toward_the_health_deadline(self) -> None:
        """Two preparation parts of 46 and 45 seconds and a start that failed after one second passed the 90 second check (review 2, F1)."""
        self.assertFalse(self.old_order_verdict(46.0, 45.0, 1.0))
        self.assertTrue(self.old_order_verdict(1.0, 1.0, float(self.runner.OLD_ORDER_DEADLINE_SECONDS)))

    def test_a_preparation_of_the_old_order_that_fails_after_the_deadline_is_not_the_start_s_failure(self) -> None:
        late = float(self.runner.OLD_ORDER_DEADLINE_SECONDS + 1)
        for part in (1, 2):
            with self.subTest(failed_part=part):
                self.assertFalse(self.old_order_verdict(late, late, late, fails=part))

    def test_the_seconds_of_a_first_deploy_that_ends_well_are_those_of_all_its_parts(self) -> None:
        with (
            mock.patch.object(self.stack, "deploy", lambda *_: (0, "", (1, 0, 0), 2.0)),
            mock.patch.object(self.stack, "give", lambda names: True),
        ):
            self.assertEqual((0, (3, 0, 0), 6.0, 0), self.stack.first_start("first"))

    def test_a_memory_sample_while_a_set_up_container_gives_the_secret_files_is_a_whole_listing(self) -> None:
        """Both set-up containers carry the project's label and no service label: a sample during either raised ``ListingFailed`` (review 2, F5)."""
        asked: list[str] = []

        def command(program: str, words: list[str], **options: Any) -> CompletedProcess[str]:
            if words[:1] == ["run"] and "--volume" in words:
                name = words[words.index("--name") + 1]
                asked.append(name)
                template = {"{{.ID}}": KAFKA, '{{.Label "com.docker.compose.service"}}': "kafka", "{{.Names}}": f"{self.stack.project}-kafka-1"}
                one_off = {"{{.ID}}": UNLABELLED, '{{.Label "com.docker.compose.service"}}': "", "{{.Names}}": name}
                self.listing = [template, one_off]
                self.assertEqual({KAFKA: "kafka"}, self.stack.running_containers())
                self.listing = [template, one_off | {"{{.Names}}": f"{name}-of-another"}]
                with self.assertRaises(self.runner.ListingFailed):
                    self.stack.running_containers()
            if words[:2] == ["ps", "--no-trunc"] and "--format" in words:
                lines = []
                for row in self.listing:
                    line = words[words.index("--format") + 1]
                    for field, value in row.items():
                        line = line.replace(field, value)
                    lines.append(f"{line}\n")
                return CompletedProcess(words, 0, "".join(lines), "")
            return self.command(program, words, **options)

        with mock.patch.object(self.runner, "run_command", command):
            self.assertEqual(0, self.stack.first_start("first")[0])
        self.assertEqual([f"{self.stack.project}-secrets", f"{self.stack.project}-grafana-secrets"], asked)

    def test_the_parts_of_a_first_deploy_are_its_steps_in_their_order(self) -> None:
        for steps in (self.runner.deploy_steps("10.0.0.1"), self.runner.old_order_steps("10.0.0.1")):
            parts = self.runner.given_parts(steps)
            self.assertEqual(steps, [step for part, _ in parts for step in part])
            self.assertEqual([True, True, False], [bool(names) for _, names in parts])


class HeldRead:
    """A read that the sampler is still making: it ends, with ``outcome`` raised, only when ``release`` is set."""

    def __init__(self, outcome: BaseException) -> None:
        self.release = threading.Event()
        self.outcome = outcome


KAFKA, POSTGRES, OPENBAO, OTHER = ("a" * 64, "b" * 64, "c" * 64, "d" * 64)
KAFKA_ROW = (KAFKA, "p2_join3_test-kafka-1", "512MiB / 1GiB")
OPENBAO_ROW = (OPENBAO, "p2_join3_test-openbao-1", "64MiB / 1GiB")
# What Docker CLI 29.9.3 prints for a running container whose first stats response timed out: no name and no figure.
NAMELESS_ROW = (OPENBAO, "--", "-- / --")
SPARK, UNLABELLED = ("e" * 64, "f" * 64)
# The catalog proof's one-off: its container has the Spark slot's name, which does not start with the project's name.
SPARK_ROW = (SPARK, SLOT_NAME, "512MiB / 4GiB")
# The Compose service label of each listed container; an ID that is not here has no such label.
SERVICE_LABELS = {KAFKA: "kafka", POSTGRES: "postgres", OPENBAO: "openbao", SPARK: "spark_maintenance"}


class Sample:
    """One read of the sampler: the rows of ``docker stats``, each as container ID, name and memory usage, and the IDs that the listing of the project's
    running containers names before the stats command and after it. A listing can also be a failed answer or an exception."""

    def __init__(self, *rows: tuple[str, str, str], before: Any = (KAFKA,), after: Any = None) -> None:
        self.rows, self.before, self.after = rows, before, before if after is None else after


class Stats:
    """The Docker commands of the memory sampler. It answers the planted reads in their order, an exception being raised, and then complete samples. Each
    row of the listing and of ``docker stats`` is printed as the runner's own ``-q`` or ``--format`` asks for it. ``answered`` is set at the first read after
    the planted ones, or at a held one, when the sampler has finished each read before it."""

    LISTING = ["ps", "--no-trunc", "--filter", "label=com.docker.compose.project=p2_join3_test"]

    def __init__(self, *reads: Any) -> None:
        self.reads = list(reads)
        self.answered = threading.Event()
        self.after: Any = None

    @staticmethod
    def completed(code: int, out: str, error: str = "") -> CompletedProcess[str]:
        return CompletedProcess(["docker", "stats"], code, out, error)

    @classmethod
    def sample(cls) -> Sample:
        return Sample(KAFKA_ROW)

    def listing(self, listed: Any, template: str) -> CompletedProcess[str]:
        if isinstance(listed, BaseException):
            raise listed
        if isinstance(listed, CompletedProcess):
            return listed
        lines = []
        for identifier in listed:
            label = SERVICE_LABELS.get(identifier, "")
            line = template.replace("{{.ID}}", identifier).replace('{{.Label "com.docker.compose.service"}}', label)
            line = line.replace("{{.Names}}", f"synthetic-{label or 'unlabelled'}-1")
            lines.append(f"{line}\n")
        return self.completed(0, "".join(lines))

    def __call__(self, program: str, arguments: list[str], **_: object) -> CompletedProcess[str]:
        words, template = list(arguments), "{{.ID}}"
        if "--format" in words and words[0] == "ps":
            at = words.index("--format")
            template = words[at + 1]
            del words[at : at + 2]
        if program == "docker" and [word for word in words if word != "-q"] == self.LISTING:
            if self.after is not None:
                listed, self.after = self.after, None
                return self.listing(listed, template)
            upcoming = self.reads[0] if self.reads and isinstance(self.reads[0], Sample) else self.sample()
            failing = isinstance(upcoming.before, (BaseException, CompletedProcess))
            if failing or any(identifier not in SERVICE_LABELS for identifier in upcoming.before):
                self.reads.pop(0)  # a listing that fails, or names a container with no service label, ends its read before the stats command
            return self.listing(upcoming.before, template)
        if (program, arguments[0]) != ("docker", "stats"):
            raise AssertionError("no other command of the computer runs in this test")
        self.after = None
        if not self.reads:
            self.answered.set()
            planted: Any = self.sample()
        else:
            planted = self.reads.pop(0)
        if isinstance(planted, HeldRead):
            self.answered.set()
            planted.release.wait(30)
            planted = planted.outcome
        if isinstance(planted, BaseException):
            raise planted
        if isinstance(planted, CompletedProcess):
            return planted
        self.after = planted.after
        template = arguments[arguments.index("--format") + 1]
        lines = []
        for identifier, name, usage in planted.rows:
            line = template.replace("{{.Container}}", identifier).replace("{{.Name}}", name).replace("{{.MemUsage}}", usage)
            lines.append(f"{line}\n")
        return self.completed(0, "".join(lines))


@unittest.skipUnless(present("stack_joined"), ABSENT)
class JoinedStackCleanup(unittest.TestCase):
    """The runner's own ``main`` with the images, the landed copy and Docker replaced. Whatever stops a step or the project's removal, the scratch folder is
    removed and the run's record is saved with the failure."""

    def setUp(self) -> None:
        self.places_secrets = False
        self.runner: Any = import_runner("stack_joined")
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name).resolve()
        (self.root / "manifest_reference.json").write_text("{}")
        self.scratch: list[Path] = []
        self.runs_made: list[Any] = []
        self.peaks_evaluated: list[Any] = []

    def sampler(self, *, ends: bool) -> threading.Thread:
        """A thread in the place of the memory sampler. With ``ends`` False it stays alive, as a sampler does whose command outlasts the runner's wait."""
        release = threading.Event()
        thread = threading.Thread(target=release.wait, args=(30,), daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(release.set)
        if ends:
            release.set()
        return thread

    def main(
        self,
        step: BaseException | None = None,
        sampler: threading.Thread | None = None,
        stats: Stats | None = None,
        held: HeldRead | None = None,
        ends_at_last_join: bool = False,
        after_reads: BaseException | None = None,
    ) -> int:
        """With ``stats`` the runner's own sampler runs, its ``docker stats`` command answered by it, and the first deploy ends after its planted reads, with
        ``after_reads`` raised when given. ``held`` is the read of ``stats`` that outlasts the runner's wait; with ``ends_at_last_join`` it ends when the
        teardown asks the sampler to stop, which is the second stop of the run."""
        real_run = self.runner.Run
        if held is not None:
            self.addCleanup(lambda: [run.sampler.join(5) for run in self.runs_made])
            self.addCleanup(held.release.set)

        def make_run(minimal: Any, scratch: Path, *others: object) -> Any:
            self.scratch.append(scratch)
            self.addCleanup(shutil.rmtree, scratch, True)
            run = real_run.__new__(real_run)
            run.run, run.record, run.scratch, run.project = minimal, minimal.record, scratch, "p2_join3_test"
            run.sampling, run.sampler = self.runner.threading.Event(), sampler
            run.replay_run = scratch / "replay_run"
            run.place_k3s_stand_ins = lambda: None
            run.make_edge = lambda: None
            # No deploy of these cases runs, so nothing of the project is registered.
            run.register = lambda: None
            run.compose_entries = []
            if stats is None:
                run.start_sampling = lambda: None
            run.peaks, run.failed_reads, run.grafana_mib = {}, [], None
            self.runs_made.append(run)
            if held is not None and ends_at_last_join:
                stop = run.stop_sampling
                stops: list[None] = []

                def stop_sampling() -> bool:
                    stops.append(None)
                    if len(stops) == 2:
                        held.release.set()
                    return bool(stop())

                run.stop_sampling = stop_sampling
            return run

        def first_deploy(run: Any) -> bool:
            if self.places_secrets:
                with mock.patch.object(local_secrets.LocalSecrets, "give", lambda *_, **__: (0, [])):
                    local_secrets.LocalSecrets([], {}).place(run.record, run.run.registry, project="p", label="l", image="i", run=lambda *_: (0, "", ""))
            if step is not None:
                raise step
            if stats is not None:
                deadline = time.monotonic() + 5
                while not stats.answered.wait(0.01) and run.sampler.is_alive() and time.monotonic() < deadline:
                    pass
                self.assertTrue(stats.answered.is_set() or not run.sampler.is_alive(), "the sampler made its planted reads or ended")
            if after_reads is not None:
                raise after_reads
            return False

        def admit(record: Any, cases: object, clinical: object) -> bool:
            run_data.state_of(record).admitted = True
            return True

        replaced: dict[str, Any] = {
            "Run": make_run,
            "ROOT": self.root,
            "first_deploy": first_deploy,
            "peak_memory": self.peaks_evaluated.append,
            "COMMAND_SECONDS": 0.2 if sampler is not None or held is not None else self.runner.COMMAND_SECONDS,
            "require_pinned_images": lambda docker: None,
            "recorded_state": lambda root: ("0" * 40, "0" * 64),
            "fill_landed_cache": lambda folder, cases: {"clinical_data.csv": folder / "clinical_data.csv"},
            "build_landed_copy": lambda paths, folder: (None, self.root / "manifest_reference.json"),
            "run_command": stats or mock.Mock(side_effect=AssertionError("no command of the computer runs in this test")),
            "SAMPLE_SECONDS": 0.01 if stats is not None else self.runner.SAMPLE_SECONDS,
        }
        with (
            classes(),
            mock.patch.multiple(self.runner, **replaced),
            mock.patch.object(run_data, "admit", admit),
            mock.patch.object(run_registry, "local_docker", lambda _: Engine()),
            mock.patch.object(self.runner.spark_slot, "local_docker", lambda env=None: Slot()),
            mock.patch("tests.e2e.run_record.ROOT", self.root),
            mock.patch.object(data_cache, "temporary_root", lambda: self.root),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            return int(self.runner.main([]))

    def test_the_check_of_the_secret_files_is_in_the_minimal_form_of_the_runner_s_record(self) -> None:
        self.places_secrets = True
        self.main()
        self.assertIn("secret files", [item["case"] for item in self.saved()["observations"]])

    def saved(self) -> dict[str, Any]:
        records = list((self.root / "runs").glob("*/record.json"))
        self.assertEqual(1, len(records), "the run's record is saved once")
        self.assertEqual([False], [scratch.exists() for scratch in self.scratch], "the scratch folder is removed")
        document: dict[str, Any] = json.loads(records[0].read_text())
        self.assertNotEqual("pending", document["cleanup"])
        return document

    @staticmethod
    def failed(document: dict[str, Any]) -> list[str]:
        return [item["case"] for item in document["observations"] if not item["passed"]]

    @staticmethod
    def read_checks(document: dict[str, Any]) -> list[tuple[bool, str]]:
        return [(item["passed"], item["observed"]) for item in document["observations"] if item["case"] == "memory samples read without a failure"]

    def reads_failed(self) -> list[str]:
        """The failed reads of the run, which it keeps in memory only."""
        return list(self.runs_made[-1].failed_reads)

    def again(self) -> None:
        """Clear what the run before this one left, for the next case of a table."""
        self.root.joinpath("runs").exists() and shutil.rmtree(self.root / "runs")
        self.scratch.clear()
        self.runs_made.clear()
        self.peaks_evaluated.clear()

    def test_a_sampler_that_misses_its_deadline_fails_the_run_before_the_memory_peaks_are_evaluated(self) -> None:
        self.assertEqual(1, self.main(sampler=self.sampler(ends=False)))
        document = self.saved()
        self.assertEqual("fail", document["outcome"])
        self.assertEqual([], self.peaks_evaluated, "peaks that the sampler can still change are not evaluated")
        self.assertLessEqual({"memory sampling ended before the peaks", self.runner.SAMPLING_STEP}, set(self.failed(document)))
        self.assertEqual([(False, "the sampler has ended: False, no read failed: True")], self.read_checks(document))

    def test_a_read_that_fails_while_the_teardown_waits_for_the_sampler_fails_the_check_of_the_reads(self) -> None:
        held = HeldRead(TimeoutExpired("docker", 120))
        self.assertEqual(1, self.main(stats=Stats(Stats.sample(), held), held=held, ends_at_last_join=True))
        document = self.saved()
        self.assertIn("memory sampling ended before the peaks", self.failed(document))
        self.assertNotIn(self.runner.SAMPLING_STEP, self.failed(document), "the teardown's wait saw the sampler end")
        self.assertEqual([(False, "the sampler has ended: True, no read failed: False")], self.read_checks(document))
        self.assertEqual(1, len(self.reads_failed()))
        self.assertIn("TimeoutExpired", self.reads_failed()[0])
        self.assertNotIn("TimeoutExpired", json.dumps(document))
        self.assertEqual([], self.peaks_evaluated)

    def test_a_read_that_never_ends_leaves_the_check_of_the_reads_failed_as_incomplete(self) -> None:
        held = HeldRead(OSError("planted"))
        self.assertEqual(1, self.main(stats=Stats(Stats.sample(), held), held=held))
        document = self.saved()
        self.assertEqual([(False, "the sampler has ended: False, no read failed: True")], self.read_checks(document))
        self.assertEqual([], self.peaks_evaluated)

    def test_a_failed_read_of_a_run_that_an_error_stops_is_still_in_the_check_of_the_reads(self) -> None:
        stats = Stats(Stats.sample(), OSError("planted read"), Stats.sample())
        self.assertEqual(1, self.main(stats=stats, after_reads=RuntimeError("planted case")))
        document = self.saved()
        self.assertIn(run_minimal.STEPS_CASE, self.failed(document))
        self.assertEqual([False], [passed for passed, _ in self.read_checks(document)])
        self.assertEqual(1, len(self.reads_failed()))
        self.assertNotIn("planted", json.dumps(document))

    def test_a_sampler_that_ends_in_time_lets_the_memory_peaks_be_evaluated_and_is_a_clean_stop(self) -> None:
        self.main(sampler=self.sampler(ends=True))
        document = self.saved()
        self.assertEqual(1, len(self.peaks_evaluated))
        self.assertEqual([True], [item["passed"] for item in document["observations"] if item["case"] == self.runner.SAMPLING_STEP])

    def test_a_stats_read_that_fails_after_a_complete_sample_fails_the_run_before_the_memory_peaks_are_evaluated(self) -> None:
        for words, read, named in (
            ("a deadline", TimeoutExpired("docker", 120), "TimeoutExpired"),
            ("a command that cannot start", OSError("planted"), "OSError: planted"),
            ("an exit that is not zero", Stats.completed(1, "", "Cannot connect to the Docker daemon"), "exit 1: no whole listing of its form"),
            ("a figure that is no number", Sample((KAFKA, "p2_join3_test-kafka-1", "1.2.3MiB / 1GiB")), "p2_join3_test-kafka-1: '1.2.3MiB / 1GiB'"),
            ("no figure for a container", Sample((KAFKA, "p2_join3_test-kafka-1", "N/A / 1GiB")), "p2_join3_test-kafka-1: 'N/A / 1GiB'"),
            ("a dash for a container", Sample((KAFKA, "p2_join3_test-kafka-1", "-- / --")), "p2_join3_test-kafka-1: '-- / --'"),
            ("a unit that is not known", Sample((KAFKA, "p2_join3_test-kafka-1", "5PiB / 9PiB")), "p2_join3_test-kafka-1: '5PiB / 9PiB'"),
            ("a row with no usage", Sample((KAFKA, "p2_join3_test-kafka-1", "")), "p2_join3_test-kafka-1: ''"),
            (
                "one container without a figure beside one with it",
                Sample((POSTGRES, "p2_join3_test-postgres-1", "64MiB / 1GiB"), (KAFKA, "p2_join3_test-kafka-1", "N/A / 1GiB"), before=(KAFKA, POSTGRES)),
                "p2_join3_test-kafka-1: 'N/A / 1GiB'",
            ),
            (
                "the nameless row of a running container whose first stats response timed out",
                Sample(KAFKA_ROW, NAMELESS_ROW, before=(KAFKA, OPENBAO)),
                f"--: '-- / --' (container {OPENBAO[:12]})",
            ),
            (
                "a figure with no name for a running container",
                Sample(KAFKA_ROW, (OPENBAO, "--", "64MiB / 1GiB"), before=(KAFKA, OPENBAO)),
                f"--: '64MiB / 1GiB' (container {OPENBAO[:12]})",
            ),
            (
                "a nameless row of a container that started during the read and still runs",
                Sample(KAFKA_ROW, NAMELESS_ROW, before=(KAFKA,), after=(KAFKA, OPENBAO)),
                f"--: '-- / --' (container {OPENBAO[:12]})",
            ),
            (
                "a figure with a blank name for a running container",
                Sample(KAFKA_ROW, (OPENBAO, "", "64MiB / 1GiB"), before=(KAFKA, OPENBAO)),
                f": '64MiB / 1GiB' (container {OPENBAO[:12]})",
            ),
            (
                "a listing before the read that names a container with no service label",
                Sample(KAFKA_ROW, (UNLABELLED, SLOT_NAME, "64MiB / 1GiB"), before=(KAFKA, UNLABELLED)),
                f"no Compose service label for the container {UNLABELLED[:12]}",
            ),
            (
                "a listing after the read that names a container with no service label",
                Sample(KAFKA_ROW, before=(KAFKA,), after=(KAFKA, UNLABELLED)),
                f"no Compose service label for the container {UNLABELLED[:12]}",
            ),
            ("no row for a running container", Sample(KAFKA_ROW, before=(KAFKA, OPENBAO)), f"no row for the running containers {OPENBAO[:12]}"),
            ("no row at all while a container runs", Sample(), f"no row for the running containers {KAFKA[:12]}"),
            (
                "a listing before the read that fails",
                Sample(KAFKA_ROW, before=Stats.completed(1, "", "Cannot connect to the Docker daemon")),
                "docker ps exit 1: Cannot connect to the Docker daemon",
            ),
            (
                "a listing after the read that passes its deadline",
                Sample(KAFKA_ROW, before=(KAFKA,), after=TimeoutExpired("docker", 120)),
                "TimeoutExpired",
            ),
        ):
            with self.subTest(words):
                self.again()
                stats = Stats(Stats.sample(), read, read, Stats.sample())
                self.assertEqual(1, self.main(stats=stats))
                document = self.saved()
                self.assertEqual("fail", document["outcome"])
                self.assertEqual([], self.peaks_evaluated, "peaks of a sampling with a failed read are not evaluated")
                self.assertEqual([False], [passed for passed, _ in self.read_checks(document)])
                self.assertEqual(2, len(self.reads_failed()), "every failed read is kept")
                self.assertEqual(2, "\n".join(self.reads_failed()).count(named))
                self.assertNotIn(named, json.dumps(document))
                self.assertEqual([], stats.reads, "the sampler reads on after a failed read")

    def test_sampling_with_no_failed_read_lets_the_memory_peaks_be_evaluated_and_the_run_passes(self) -> None:
        self.assertEqual(0, self.main(stats=Stats(Stats.sample(), Stats.sample())))
        document = self.saved()
        self.assertEqual([], self.failed(document))
        self.assertEqual([{"kafka": 512.0}], [run.peaks for run in self.peaks_evaluated])
        self.assertEqual([True], [passed for passed, _ in self.read_checks(document)])

    def test_a_valid_row_of_the_spark_slot_container_is_a_peak_of_its_compose_service(self) -> None:
        spark = Sample(KAFKA_ROW, SPARK_ROW, before=(KAFKA, SPARK))
        self.assertEqual(0, self.main(stats=Stats(Stats.sample(), spark, Stats.sample())))
        document = self.saved()
        self.assertEqual([], self.failed(document))
        self.assertEqual([{"kafka": 512.0, "spark_maintenance": 512.0}], [run.peaks for run in self.peaks_evaluated])
        self.assertEqual([True], [passed for passed, _ in self.read_checks(document)])

    def test_the_rows_of_containers_outside_the_project_are_ignored_whatever_their_names_and_figures(self) -> None:
        for words, row in (
            ("another project", (OTHER, "another_project-kafka-1", "N/A / 1GiB")),
            ("no name and no figure", (OTHER, "--", "-- / --")),
            ("a name that starts as the project's names do", (OTHER, "p2_join3_test-kafka-9", "N/A / 1GiB")),
            ("a name of the project and a large figure", (OTHER, "p2_join3_test-kafka-9", "900GiB / 900GiB")),
        ):
            with self.subTest(words):
                self.again()
                other = Sample(KAFKA_ROW, row)
                self.assertEqual(0, self.main(stats=Stats(Stats.sample(), other, Stats.sample())))
                document = self.saved()
                self.assertEqual([], self.failed(document))
                self.assertEqual([{"kafka": 512.0}], [run.peaks for run in self.peaks_evaluated])

    def test_a_container_that_stops_or_starts_during_a_read_needs_no_row_and_one_that_stopped_needs_no_figure(self) -> None:
        for words, read, peaks in (
            ("stopped, with no row", Sample(KAFKA_ROW, before=(KAFKA, OPENBAO), after=(KAFKA,)), {"kafka": 512.0}),
            ("stopped, with a nameless row", Sample(KAFKA_ROW, NAMELESS_ROW, before=(KAFKA, OPENBAO), after=(KAFKA,)), {"kafka": 512.0}),
            ("stopped, with a figure", Sample(KAFKA_ROW, OPENBAO_ROW, before=(KAFKA, OPENBAO), after=(KAFKA,)), {"kafka": 512.0, "openbao": 64.0}),
            ("started, with no row", Sample(KAFKA_ROW, before=(KAFKA,), after=(KAFKA, OPENBAO)), {"kafka": 512.0}),
            ("started, with a figure", Sample(KAFKA_ROW, OPENBAO_ROW, before=(KAFKA,), after=(KAFKA, OPENBAO)), {"kafka": 512.0, "openbao": 64.0}),
            ("no container yet", Sample(before=()), {"kafka": 512.0}),
        ):
            with self.subTest(words):
                self.again()
                stats = Stats(Stats.sample(), read, Stats.sample())
                self.assertEqual(0, self.main(stats=stats))
                document = self.saved()
                self.assertEqual([], self.failed(document))
                self.assertEqual([peaks], [run.peaks for run in self.peaks_evaluated])
                self.assertEqual([], stats.reads)

    def test_a_step_whose_command_times_out_is_a_failed_run_with_a_saved_record(self) -> None:
        self.assertEqual(1, self.main(TimeoutExpired("ansible-playbook", 3600)))
        document = self.saved()
        self.assertEqual("fail", document["outcome"])
        self.assertIn(run_minimal.STEPS_CASE, self.failed(document))

    def test_a_step_that_raises_an_unexpected_error_or_an_interrupt_still_saves_the_record(self) -> None:
        for error, outcome in ((KeyError("planted"), "fail"), (KeyboardInterrupt(), "blocked: interrupted")):
            with self.subTest(error=type(error).__name__):
                self.again()
                self.assertEqual(1, self.main(error))
                document = self.saved()
                self.assertEqual(outcome, document["outcome"])
                self.assertNotIn("planted", json.dumps(document))


if __name__ == "__main__":
    unittest.main()

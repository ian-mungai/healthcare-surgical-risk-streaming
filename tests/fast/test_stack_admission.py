"""The admission check decides from stated figures: which services run, the host's available memory and the limits file.

Each case changes one figure of a good setup and expects the decision, its four figures or its refusal to follow from that figure alone.
"""

from __future__ import annotations

import contextlib
import io
import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import operator_output
from scripts.ingestion.notice import Code, FixedTextError, Notice, render
from scripts.stack import admission
from scripts.stack.admission import (
    COMPOSE_PROJECT,
    EXIT_ADMITTED,
    EXIT_REFUSED,
    EXIT_WAIT,
    AdmissionError,
    decide,
    describe,
    main,
    parse_available_mib,
    parse_running,
)
from scripts.stack.groups import settings_from_environment
from scripts.stack.limits import LIMITS_FILE, Limits, load_limits, parse_limits
from scripts.stack.yaml_text import load_yaml

GOOD = """\
host_reserve_mib: 4096
services:
  postgres:
    runtime: compose
    group: supporting
    memory_limit_mib: 1024
  heavy_one:
    runtime: compose
    group: heavy
    memory_limit_mib: 4096
  heavy_two:
    runtime: compose
    group: heavy
    memory_limit_mib: 2048
  airbyte_worker:
    runtime: k3s
    group: ingestion
    memory_limit_mib: 3072
  airbyte_server:
    runtime: k3s
    group: ingestion
    memory_limit_mib: 1024
  stream_broker:
    runtime: compose
    group: ingestion
    memory_limit_mib: 512
  chart_registry:
    runtime: k3s
    group: supporting
    memory_limit_mib: 256
"""
HEAVY_NEED = 4096 + 2048
SUPPORTING_NEED = 1024 + 256
ALL_IN = 4096 + SUPPORTING_NEED + HEAVY_NEED


UNKNOWN_GROUP = "unknown group: the groups of this project are supporting, ingestion, batch_records, batch_bronze, batch_silver, batch_gold, batch_maintenance"
STARTING_REFUSED = "a service that is named as starting is neither in the group nor a supporting service, so it would count for nothing"


def limits() -> Limits:
    return parse_limits(GOOD)


def limits_of(path: Path) -> Limits:
    return parse_limits(path.read_text())


def decided(group: str, available: int, running: frozenset[str] = frozenset(), text: str = GOOD):  # type: ignore[no-untyped-def]
    return decide(parse_limits(text), group, running, available)


def refused(group: str, text: str = GOOD) -> str:
    try:
        decide(parse_limits(text), group, frozenset(), 100000)
    except AdmissionError as error:
        return str(error)
    raise AssertionError("the check accepted a group that it must refuse")


class DecisionTest(unittest.TestCase):
    def test_a_group_that_fits_is_admitted_with_its_four_figures(self) -> None:
        decision = decided("heavy", ALL_IN + 1000)
        self.assertTrue(decision.admitted)
        self.assertEqual(
            (4096, SUPPORTING_NEED, HEAVY_NEED, ALL_IN + 1000), (decision.reserve_mib, decision.supporting_mib, decision.group_mib, decision.available_mib)
        )

    def test_a_group_that_exceeds_the_available_memory_waits_with_the_same_figures(self) -> None:
        decision = decided("heavy", ALL_IN - 1000)
        self.assertFalse(decision.admitted)
        self.assertEqual(
            (4096, SUPPORTING_NEED, HEAVY_NEED, ALL_IN - 1000), (decision.reserve_mib, decision.supporting_mib, decision.group_mib, decision.available_mib)
        )

    def test_the_edge_where_the_need_equals_what_is_left_after_the_reserve_is_admitted(self) -> None:
        self.assertTrue(decided("heavy", ALL_IN).admitted)
        self.assertFalse(decided("heavy", ALL_IN - 1).admitted)

    def test_a_supporting_service_that_runs_is_not_counted_again(self) -> None:
        running = frozenset({"postgres", "chart_registry"})
        decision = decided("heavy", 4096 + HEAVY_NEED, running)
        self.assertEqual(0, decision.supporting_mib)
        self.assertTrue(decision.admitted)
        self.assertFalse(decided("heavy", 4096 + HEAVY_NEED - 1, running).admitted)

    def test_only_the_supporting_services_that_do_not_run_are_counted(self) -> None:
        self.assertEqual(256, decided("heavy", 100000, frozenset({"postgres"})).supporting_mib)
        self.assertEqual(1024, decided("heavy", 100000, frozenset({"chart_registry"})).supporting_mib)

    def test_a_service_of_the_group_that_runs_is_not_counted_again(self) -> None:
        self.assertEqual(2048, decided("heavy", 100000, frozenset({"heavy_one"})).group_mib)

    def test_a_group_whose_services_all_run_is_admitted_with_nothing_to_start(self) -> None:
        running = frozenset({"postgres", "chart_registry", "heavy_one", "heavy_two"})
        decision = decided("heavy", 100, running)
        self.assertEqual((0, 0), (decision.supporting_mib, decision.group_mib))
        self.assertTrue(decision.admitted)

    def test_a_running_name_that_the_limits_file_does_not_hold_is_ignored(self) -> None:
        self.assertEqual(decided("heavy", 20000), decided("heavy", 20000, frozenset({"grafana", "heavy"})))

    def test_both_runtimes_are_counted_in_the_group_and_in_the_supporting_services(self) -> None:
        decision = decided("ingestion", 100000)
        self.assertEqual(3072 + 1024 + 512, decision.group_mib)
        self.assertEqual(SUPPORTING_NEED, decision.supporting_mib)

    def test_a_k3s_workload_that_runs_is_left_out_like_a_compose_service(self) -> None:
        self.assertEqual(1024 + 512, decided("ingestion", 100000, frozenset({"airbyte_worker"})).group_mib)

    def test_the_supporting_group_does_not_count_its_services_twice(self) -> None:
        decision = decided("supporting", 100000)
        self.assertEqual((0, SUPPORTING_NEED), (decision.supporting_mib, decision.group_mib))
        self.assertTrue(decided("supporting", 4096 + SUPPORTING_NEED).admitted)
        self.assertFalse(decided("supporting", 4096 + SUPPORTING_NEED - 1).admitted)

    def test_the_reserve_comes_from_the_limits_file(self) -> None:
        decision = decided("heavy", 100000, text=GOOD.replace("host_reserve_mib: 4096", "host_reserve_mib: 512"))
        self.assertEqual(512, decision.reserve_mib)

    def test_the_decision_does_not_change_its_inputs(self) -> None:
        running = frozenset({"postgres"})
        parsed = limits()
        decide(parsed, "heavy", running, 5000)
        self.assertEqual((limits(), frozenset({"postgres"})), (parsed, running))


class StreamingJobAdmissionTest(unittest.TestCase):
    """The tracked limits: the streaming job is a supporting service, counted while it is down, and it never holds the batch Spark slot."""

    def supporting(self, limits: Limits) -> set[str]:
        return {name for name, entry in limits.services.items() if entry.group == "supporting"}

    def test_a_batch_spark_group_counts_the_stopped_streaming_job_as_a_supporting_service(self) -> None:
        limits = load_limits(LIMITS_FILE)
        decision = decide(limits, "batch_bronze", self.supporting(limits) - {"spark_stream"}, 1_000_000)
        self.assertIn("spark_stream", limits.services)
        self.assertEqual(limits.services["spark_stream"].memory_limit_mib, decision.supporting_mib)

    def test_a_batch_spark_group_is_admitted_beside_the_running_streaming_job(self) -> None:
        limits = load_limits(LIMITS_FILE)
        self.assertIn("spark_stream", self.supporting(limits))
        for group in ("batch_bronze", "batch_silver", "batch_gold", "batch_maintenance"):
            with self.subTest(group=group):
                needed = limits.host_reserve_mib + limits.services[f"spark_{group.removeprefix('batch_')}"].memory_limit_mib
                decision = decide(limits, group, self.supporting(limits), needed)
                self.assertEqual(((), True), (decision.slot_holders, decision.admitted))


class StartingServiceTest(unittest.TestCase):
    """A start that names services it will start or replace counts each by its limit, also while its container runs."""

    ALL_RUNNING = frozenset({"postgres", "chart_registry", "heavy_one", "heavy_two"})

    def setUp(self) -> None:
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.limits_path = Path(self.folder.name) / "limits.yml"
        self.limits_path.write_text(GOOD)

    def command(self, group: str, available: int, starting: str, running: frozenset[str] = ALL_RUNNING) -> tuple[int, str, str]:
        return run(group, "--limits", str(self.limits_path), "--available-mib", str(available), "--running", ",".join(sorted(running)), "--starting", starting)

    def test_a_running_service_that_the_start_will_replace_is_counted_by_its_limit(self) -> None:
        running = ",".join(sorted(self.ALL_RUNNING))
        code, _, _, kept = run_kept(
            "supporting", "--limits", str(self.limits_path), "--available-mib", str(4096 + 1024 - 1), "--running", running, "--starting", "postgres"
        )
        self.assertEqual(EXIT_WAIT, code)
        self.assertEqual("admission_waits_memory\n", kept)
        self.assertEqual(EXIT_ADMITTED, self.command("supporting", 4096 + 1024, "postgres")[0])

    def test_a_named_service_that_is_down_is_counted_once(self) -> None:
        code, out, _ = self.command("supporting", 100000, "postgres", self.ALL_RUNNING - {"postgres"})
        self.assertEqual(EXIT_ADMITTED, code)
        self.assertIn("group 1024 MiB", out)

    def test_each_named_service_is_counted_in_its_own_sum(self) -> None:
        code, out, _ = self.command("heavy", 100000, "postgres,heavy_two")
        self.assertEqual(EXIT_ADMITTED, code)
        self.assertIn("supporting services 1024 MiB, group 2048 MiB", out)

    def test_a_name_that_the_check_would_not_count_is_refused_and_not_shown(self) -> None:
        for group, name in (("supporting", "heavy_one"), ("supporting", "postgress"), ("heavy", "stream_broker"), ("supporting", "Not A Name")):
            with self.subTest(group=group, name=name):
                code, out, err = self.command(group, 100000, f"postgres,{name}")
                self.assertEqual(
                    (EXIT_REFUSED, "", "a service that is named as starting is neither in the group nor a supporting service, so it would count for nothing\n"),
                    (code, out, err),
                )
                with self.assertRaisesRegex(AdmissionError, "starting") as caught:
                    decide(limits_of(self.limits_path), group, self.ALL_RUNNING, 100000, starting=frozenset({name}))
                self.assertNotIn(name, str(caught.exception))

    def test_a_spark_service_that_runs_still_holds_the_slot_when_the_start_names_it(self) -> None:
        limits = load_limits(LIMITS_FILE)
        decision = decide(limits, "batch_bronze", frozenset(limits.services), 1_000_000, starting=frozenset({"spark_bronze"}))
        self.assertEqual((("spark_bronze",), False), (decision.slot_holders[:1], decision.admitted))


class DeployProjectTest(unittest.TestCase):
    """The running services are those of the deploy's Compose project, whose containers carry its name in a label."""

    def looked_up(self, environment: dict[str, str]) -> tuple[list[str], frozenset[str]]:
        seen: list[str] = []

        def listing(program: str, arguments: list[str], **keywords: object) -> subprocess.CompletedProcess[str]:
            seen.extend(arguments[arguments.index("--filter") + 1 : arguments.index("--filter") + 2])
            return subprocess.CompletedProcess([program, *arguments], 0, "postgres\n" if seen[-1].endswith("=named") else "", "")

        with mock.patch.dict(os.environ, environment, clear=True), mock.patch.object(admission, "run_command", listing):
            return seen, admission.read_running()

    def test_a_named_project_is_the_one_that_is_listed(self) -> None:
        self.assertEqual((["label=com.docker.compose.project=named"], frozenset({"postgres"})), self.looked_up({"COMPOSE_PROJECT_NAME": "named"}))

    def test_with_no_project_name_or_an_empty_one_the_project_of_the_compose_file_is_listed(self) -> None:
        for environment in ({}, {"COMPOSE_PROJECT_NAME": ""}):
            with self.subTest(environment=environment):
                self.assertEqual([f"label=com.docker.compose.project={COMPOSE_PROJECT}"], self.looked_up(environment)[0])

    def test_the_code_location_gets_the_effective_project_name_from_compose(self) -> None:
        document: Any = load_yaml((LIMITS_FILE.parent / "services" / "dagster_code_location.yml").read_text())
        self.assertEqual("${COMPOSE_PROJECT_NAME}", document["services"]["dagster_code_location"]["environment"].get("COMPOSE_PROJECT_NAME"))

    def test_the_group_commands_and_the_spark_launches_of_the_code_location_use_the_same_name(self) -> None:
        with mock.patch.dict(os.environ, {"COMPOSE_PROJECT_NAME": "named"}):
            self.assertEqual("named", settings_from_environment(LIMITS_FILE.parent).project)


class MessageTest(unittest.TestCase):
    def test_a_waiting_message_names_and_gives_the_four_figures_in_mebibytes(self) -> None:
        message = describe(decided("heavy", 7000))
        for name, figure in (("reserve", 4096), ("supporting services", SUPPORTING_NEED), ("group", HEAVY_NEED), ("available", 7000)):
            with self.subTest(name=name):
                self.assertRegex(message, rf"{name} {figure} MiB")
        self.assertIn("waits", message)
        self.assertIn("heavy", message)

    def test_a_waiting_message_gives_the_shortfall(self) -> None:
        self.assertIn(f"{ALL_IN - 7000} MiB short", describe(decided("heavy", 7000)))

    def test_an_admitted_message_says_admitted_and_gives_the_four_figures_and_the_spare(self) -> None:
        message = describe(decided("heavy", ALL_IN + 500))
        self.assertIn("admitted", message)
        self.assertNotIn("waits", message)
        self.assertIn("500 MiB spare", message)
        for figure in (4096, SUPPORTING_NEED, HEAVY_NEED, ALL_IN + 500):
            self.assertIn(f"{figure} MiB", message)


INVALID_GROUP = "the group name is not valid: it must be lower case letters, digits and underscores, starting with a letter"


class RefusalTest(unittest.TestCase):
    def test_an_unknown_group_is_refused_with_the_fixed_project_groups_and_never_the_typed_name(self) -> None:
        self.assertEqual(UNKNOWN_GROUP, refused("planted_marker"))

    def test_a_group_name_that_cannot_be_a_group_is_refused_apart_from_an_unknown_one_and_never_repeated(self) -> None:
        for name in ("", "Planted_marker", "planted marker", "planted_marker;"):
            with self.subTest(name=name):
                self.assertEqual(INVALID_GROUP, refused(name))
        self.assertEqual(UNKNOWN_GROUP, refused("planted_marker"))


class HostReadingTest(unittest.TestCase):
    MEMINFO = "MemTotal:       32768000 kB\nMemFree:         1000000 kB\nMemAvailable:   20971520 kB\nBuffers:           10000 kB\n"

    def test_the_available_memory_is_read_in_whole_mebibytes_rounded_down(self) -> None:
        self.assertEqual(20480, parse_available_mib(self.MEMINFO))
        self.assertEqual(1, parse_available_mib("MemAvailable:   2047 kB\n"))

    def test_a_memory_report_that_cannot_be_read_is_fixed_advice_without_its_path(self) -> None:
        with self.assertRaises(AdmissionError) as caught:
            admission.read_available_mib(Path("/planted_marker/meminfo"))
        self.assertEqual("cannot read the host's available memory from its memory report; state it with --available-mib", str(caught.exception))
        self.assertIsInstance(caught.exception, FixedTextError)

    def test_a_meminfo_without_the_available_figure_is_refused_and_not_guessed_from_free_memory(self) -> None:
        with self.assertRaisesRegex(AdmissionError, "MemAvailable"):
            parse_available_mib("MemTotal: 1 kB\nMemFree: 1 kB\n")

    def test_the_running_services_are_the_distinct_names_of_the_lines(self) -> None:
        self.assertEqual(frozenset({"postgres", "kafka"}), parse_running("postgres\nkafka\npostgres\n\n"))
        self.assertEqual(frozenset(), parse_running(""))

    def test_the_compose_project_is_the_one_the_compose_file_names(self) -> None:
        text = (LIMITS_FILE.parent / "compose.yml").read_text()
        found = re.search(r"^name: (\S+)$", text, re.MULTILINE)
        if found is None:
            self.fail("the Compose file names no project")
        self.assertEqual(COMPOSE_PROJECT, found.group(1))


def run(*arguments: str) -> tuple[int, str, str]:
    code, out, err, _ = run_kept(*arguments)
    return code, out, err


def run_kept(*arguments: str) -> tuple[int, str, str, str]:
    """The command's status, its two streams and the code that a wait keeps in ``runs/local`` (empty when it kept none)."""
    out, err = io.StringIO(), io.StringIO()
    with tempfile.TemporaryDirectory(prefix="admission_local_") as local, mock.patch.object(operator_output, "LOCAL_FOLDER", Path(local)):
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code = main(list(arguments))
            except SystemExit as stop:
                code = int(stop.code or 0)
        kept = Path(local) / "admission_wait.txt"
        return code, out.getvalue(), err.getvalue(), kept.read_text() if kept.exists() else ""


class CommandTest(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.limits_path = Path(self.folder.name) / "limits.yml"
        self.limits_path.write_text(GOOD)

    def command(self, group: str, available: int, running: str = "") -> tuple[int, str, str]:
        return run(group, "--limits", str(self.limits_path), "--available-mib", str(available), "--running", running)

    def test_the_tracked_limits_file_gives_an_admitted_supporting_group_on_a_large_host(self) -> None:
        code, out, _ = run("supporting", "--available-mib", "30000", "--running", "")
        self.assertEqual(EXIT_ADMITTED, code)
        self.assertIn("admitted", out)

    def test_an_admitted_group_exits_zero_and_a_waiting_group_exits_with_the_wait_status_fixed_text_and_only_its_code_kept(self) -> None:
        self.assertEqual(EXIT_ADMITTED, self.command("heavy", ALL_IN)[0])
        code, out, err, kept = run_kept("heavy", "--limits", str(self.limits_path), "--available-mib", str(ALL_IN - 1), "--running", "")
        self.assertEqual((EXIT_WAIT, "", "admission: the group does not fit in the available memory\n"), (code, out, err))
        self.assertIn("waits", kept)

    def test_the_three_statuses_differ(self) -> None:
        self.assertEqual(3, len({EXIT_ADMITTED, EXIT_REFUSED, EXIT_WAIT}))

    def test_an_unknown_group_exits_with_the_refusal_status_and_not_the_wait_status(self) -> None:
        code, out, err = self.command("planted_marker", 100000)
        self.assertEqual((EXIT_REFUSED, ""), (code, out))
        self.assertEqual(
            "unknown group: the groups of this project are supporting, ingestion, batch_records, batch_bronze, batch_silver, batch_gold, batch_maintenance\n",
            err,
        )
        self.assertNotIn("planted_marker", err)

    def test_a_limits_file_that_fails_its_checks_exits_with_the_refusal_status_and_the_loaders_message(self) -> None:
        self.limits_path.write_text(GOOD.replace("memory_limit_mib: 4096", "memory_limit_mib: 0"))
        code, out, err = self.command("heavy", 100000)
        self.assertEqual((EXIT_REFUSED, ""), (code, out))
        self.assertEqual("a service of the limits file: memory_limit_mib must be a positive whole number\n", err)

    def test_a_missing_limits_file_exits_with_the_refusal_status(self) -> None:
        code, _, err = run("heavy", "--limits", str(Path(self.folder.name) / "none.yml"), "--available-mib", "1", "--running", "")
        self.assertEqual(EXIT_REFUSED, code)
        self.assertEqual("cannot read the limits file: it is missing or not readable\n", err)

    def test_the_running_names_are_a_comma_list_and_the_empty_text_is_none(self) -> None:
        code, out, _ = self.command("heavy", 4096 + HEAVY_NEED, "postgres,chart_registry")
        self.assertEqual(EXIT_ADMITTED, code)
        self.assertIn("supporting services 0 MiB", out)
        self.assertIn(f"supporting services {SUPPORTING_NEED} MiB", self.command("heavy", 100000, "")[1])

    def test_a_figure_that_is_not_a_whole_number_is_a_usage_error(self) -> None:
        for text in ("lots", "-1", "1.5", "", "\u0663\u0660\u0660\u0660\u0660", "\u00b2"):
            with self.subTest(text=text):
                code, out, err = run("heavy", "--available-mib", text, "--running", "")
                self.assertEqual((2, ""), (code, out))
                self.assertIn(render(Notice(Code.USAGE)), err)
                self.assertNotIn(text or "\0", err)


if __name__ == "__main__":
    unittest.main()

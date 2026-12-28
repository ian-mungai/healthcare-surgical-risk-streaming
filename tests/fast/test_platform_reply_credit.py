"""Rule E9.9 (b) (lead, Dec 9 2026) in the phase 2 runners: a check credits only the reader's verdict on the bytes of the one call that it claims, never the
exit status of a project command alone. Each case is a reply that the review of round 6 named (synthetic values only): an exit 0 whose reply is no whole
reply of the result table (a refusal row beside the status 0) and, as its control, the same call with its own success row. The runners are Git-ignored,
so a class is skipped where its runner is not present."""

from __future__ import annotations

import contextlib
import re
import unittest
from collections.abc import Callable
from functools import partial
from pathlib import Path
from subprocess import CompletedProcess
from tempfile import TemporaryDirectory
from typing import Any
from unittest import mock

from scripts import results
from scripts.project_config import ROOT
from tests.fast.gate_stand_in import bare_words
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.inherited_support import rows_reply
from tests.fast.runner_import import import_runner, present
from tests.fast.test_runner_minimal_runners import SKIPPED
from tests.fast.test_workload_grants import TFVARS, read_workloads

# A refusal row beside the exit status 0: the reader judges it invalid, so no check may credit it.
REFUSAL_AT_0 = results.line("exited_1")
# A whole passing reply of another command's success row: the reader passes it, but it is not the row of the call that a check claims (M3).
FOREIGN_SUCCESS = results.line("groups_up_started")


class Observed(Exception):
    """The case reached the record observation under test."""


def capture(name: str, seen: dict[str, bool]) -> Callable[..., bool]:
    """A ``record.check`` that keeps the verdict of the check ``name`` and stops the case there."""

    def check(case: str, _kind: str, _expected: str, passed: bool, **_: object) -> bool:
        if case == name:
            seen[case] = passed
            raise Observed
        return passed

    return check


def keep(verdicts: list[bool], _record: object, _case: str, _kind: str, _expected: str, passed: bool, **_: object) -> bool:
    """A ``check`` of a runner that keeps each verdict in ``verdicts`` and gives it back."""
    verdicts.append(passed)
    return passed


def groups_runner() -> Any:
    return import_runner("stack_groups")


def with_a_start(groups: mock.Mock) -> mock.Mock:
    """``groups`` with the ledger of a run that started one workload of the ingestion group: its stop is the runner's own ``down_ingestion``, whose reply is
    the one that ``in_container`` of the stand-in gives."""
    groups.started.return_value = {"airbyte_server"}
    groups.down_ingestion.side_effect = lambda: groups_runner().HostGroups.down_ingestion(groups)
    return groups


@unittest.skipUnless(present("stack_groups"), SKIPPED)
class GroupDownIsCreditedOnlyWithItsOwnRow(unittest.TestCase):
    def host(self, err: str) -> mock.Mock:
        runner = groups_runner()
        groups = mock.Mock()
        groups.in_container.return_value = (0, runner.Streams("", err))
        groups.at_zero.return_value = True
        groups.record.check.side_effect = lambda _case, _kind, _expected, passed, **_: passed
        return with_a_start(groups)

    def test_the_stop_before_the_jobs_is_not_credited_on_a_refusal_at_exit_0(self) -> None:
        self.assertFalse(groups_runner().stopped_before(self.host(REFUSAL_AT_0), "stop"))

    def test_the_stop_before_the_jobs_is_credited_on_its_own_row(self) -> None:
        for row in ("groups_down_stopped", "groups_down_nothing_running"):
            with self.subTest(row=row):
                self.assertTrue(groups_runner().stopped_before(self.host(results.line(row)), "stop"))

    def test_the_final_stop_is_not_credited_on_a_refusal_at_exit_0(self) -> None:
        self.assertFalse(groups_runner().ingestion_stopped(self.host(REFUSAL_AT_0)))

    def test_the_final_stop_is_credited_on_its_own_row(self) -> None:
        self.assertTrue(groups_runner().ingestion_stopped(self.host(results.line("groups_down_stopped"))))


def group_up_of(groups: Any) -> Callable[..., Any]:
    """The one launch path of the group runner stood in: a start goes to the stand-in's ``make``, or to its ``cli`` when the runner asks for it directly."""

    def start(_services: object, group: str, *, available: int = 0, direct: bool = False) -> Any:
        return groups.cli("up", group, available=available) if direct else groups.make("up", group, available=available)

    return start


@unittest.skipUnless(present("stack_groups"), SKIPPED)
class GroupUpFromMakeIsCreditedOnlyWithItsOwnRow(unittest.TestCase):
    def fits(self, up_err: str) -> bool:
        runner = groups_runner()
        seen: dict[str, bool] = {}
        with TemporaryDirectory() as folder:
            groups = mock.Mock()
            groups.local = Path(folder)
            groups.group_up.side_effect = group_up_of(groups)
            groups.cli.return_value = (75, runner.Streams("", results.line(runner.WAIT_CODE)))
            groups.marks.return_value, groups.mark.return_value = {runner.WORKER: "id exited start"}, "id running later"
            groups.make.side_effect = lambda action, _group, **_: (0, runner.Streams("", up_err if action == "up" else results.line("groups_down_stopped")))
            groups.record.check.side_effect = capture("group that fits, from make", seen)
            with self.assertRaises(Observed):
                runner.admission_from_make(groups)
        return seen["group that fits, from make"]

    def test_a_refusal_at_exit_0_is_not_a_group_that_fits(self) -> None:
        self.assertFalse(self.fits(REFUSAL_AT_0))

    def test_the_started_row_is_a_group_that_fits(self) -> None:
        self.assertTrue(self.fits(results.line("groups_up_started")))

    def ran_before(self, up_err: str) -> bool:
        runner = groups_runner()
        seen: dict[str, bool] = {}
        key = f"{runner.TAG_PREFIX}/{runner.GROUP}"
        groups = mock.Mock()
        groups.group_up.side_effect = group_up_of(groups)
        groups.make.return_value = (0, runner.Streams("", up_err))
        groups.marks.return_value, groups.mark.return_value = {runner.WORKER: "id running start"}, "id exited earlier"
        groups.job.return_value = ("run", "SUCCESS", {f"{key}/stopped": "none"}, "")
        groups.record.check.side_effect = capture("group that ran before the job", seen)
        with self.assertRaises(Observed):
            runner.job_cases(groups)
        return seen["group that ran before the job"]

    def test_a_refusal_at_exit_0_is_not_a_group_that_ran_before_the_job(self) -> None:
        self.assertFalse(self.ran_before(REFUSAL_AT_0))

    def test_the_started_row_is_a_group_that_ran_before_the_job(self) -> None:
        self.assertTrue(self.ran_before(results.line("groups_up_started")))


@unittest.skipUnless(present("stack_groups"), SKIPPED)
class IngestionGroupDownTwiceIsCreditedOnlyWithItsRows(unittest.TestCase):
    def twice(self, first_err: str) -> bool:
        runner = groups_runner()
        seen: dict[str, bool] = {}
        groups = with_a_start(mock.Mock())
        groups.at_zero.return_value = True
        groups.marks.return_value = {"postgres": "id running start"}
        groups.scale_of_each_workload.return_value = {"server": "1"}
        downs = iter([first_err, results.line("groups_down_nothing_running")])
        groups.in_container.side_effect = lambda *_args, **_kw: (0, runner.Streams("", next(downs)))
        groups.record.check.side_effect = capture("group-down of the ingestion group twice", seen)
        first_up = results.line("groups_scaled_from_zero_airbyte_server") + results.line("groups_up_started")
        ups = iter([first_up, results.line("groups_up_nothing_to_start")])
        with (
            mock.patch.object(runner, "stopped_before", return_value=True),
            mock.patch.object(runner, "start_job", return_value=("run", "SUCCESS", {}, "")),
            mock.patch.object(runner, "start_group", side_effect=lambda _groups, **_kw: (0, runner.Streams("", next(ups)))),
            self.assertRaises(Observed),
        ):
            runner.k3s_group(groups)
        return seen["group-down of the ingestion group twice"]

    def test_a_refusal_at_exit_0_is_not_the_first_group_down(self) -> None:
        self.assertFalse(self.twice(REFUSAL_AT_0))

    def test_the_stopped_row_is_the_first_group_down(self) -> None:
        self.assertTrue(self.twice(results.line("groups_down_stopped")))


@unittest.skipUnless(present("stack_groups"), SKIPPED)
class EndedJobPodsAreCreditedOnlyWithTheRowsOfBothStops(unittest.TestCase):
    def cleanup(self, first_err: str, second_err: str) -> bool:
        runner = groups_runner()
        seen: dict[str, bool] = {}
        kept = [base for base, _, _, labelled in runner.ENDED_PODS if not labelled]
        groups = with_a_start(mock.Mock())
        groups.outstanding, groups.at_zero.return_value, groups.case_steps.journal_failed = {}, True, False
        # The case's own start answers first, then the two stops.
        replies = iter([rows_reply("groups_up_started", scaled=runner.ingestion_members())[2], first_err, second_err])
        groups.in_container.side_effect = lambda *_args, **_kw: (0, runner.Streams("", next(replies)))
        groups.record.check.side_effect = capture("ended job pods after group-down", seen)
        listings = iter([[base for base, _, _, _ in runner.ENDED_PODS], kept])
        with (
            mock.patch.object(runner, "pod_name", side_effect=lambda _groups, base: base),
            mock.patch.object(runner, "run_probe", return_value=True),
            mock.patch.object(runner, "listed_pods", side_effect=lambda _groups: next(listings)),
            mock.patch.object(runner, "own_pod", return_value=True),
            mock.patch.object(runner, "remove_probe_pods"),
            self.assertRaises(Observed),
        ):
            runner.k3s_job_pod_cleanup(groups)
        return seen["ended job pods after group-down"]

    def test_a_refusal_at_exit_0_of_the_first_stop_is_not_credited(self) -> None:
        self.assertFalse(self.cleanup(REFUSAL_AT_0, results.line("groups_down_nothing_running")))

    def test_a_refusal_at_exit_0_of_the_second_stop_is_not_credited(self) -> None:
        self.assertFalse(self.cleanup(results.line("groups_down_stopped"), REFUSAL_AT_0))

    def test_both_stops_with_their_own_rows_are_credited(self) -> None:
        self.assertTrue(self.cleanup(results.line("groups_down_stopped"), results.line("groups_down_nothing_running")))


@unittest.skipUnless(present("environment_plan"), SKIPPED)
class ExpectedCreatesOfTheHostPlan(unittest.TestCase):
    """The plan that the runner accepts creates every resource of the deploy and host modules and none for a workload, as no workload has an AWS role."""

    def test_the_expected_creates_are_the_resources_that_the_configuration_makes_for_the_environment(self) -> None:
        self.assertEqual({}, read_workloads(TFVARS.read_text()))
        made = [
            f"{module}.{kind}.{name}"
            for module, folder in (("module.deploy", "deploy"), ("module.host[0]", "host"))
            for kind, name in re.findall(r'^resource "(\w+)" "(\w+)"', (ROOT / "infra" / "modules" / folder / "main.tf").read_text(), re.M)
        ]
        self.assertEqual(sorted(made), import_runner("environment_plan").EXPECTED_CREATES)
        self.assertEqual([], [path.name for path in (ROOT / "infra").glob("*.tf") if re.search(r"^resource ", path.read_text(), re.M)])


@unittest.skipUnless(present("environment_plan"), SKIPPED)
class PlanCommandsAreCreditedOnlyWithTheirOwnWholeReply(unittest.TestCase):
    CONFIRM = "to apply exactly this plan after review: apply --confirm 0123456789ab\n"

    def observed(self, name: str, create: tuple[str, str], plan: tuple[str, str]) -> bool:
        runner: Any = import_runner("environment_plan")
        seen: dict[str, bool] = {}
        replies = iter([create, plan])

        def command(*_args: object, **_kw: object) -> CompletedProcess[str]:
            out, err = next(replies)
            return CompletedProcess(["synthetic"], 0, out, err)

        run = mock.Mock()
        run.record.check.side_effect = capture(name, seen)
        binding = {"bucket": "synthetic-bucket-test-0", "status": "verified", "run_id": "synthetic_run_00000000"}
        with (
            mock.patch.object(runner, "timed_command", side_effect=command),
            mock.patch.object(runner, "read_binding", return_value=binding),
            mock.patch.object(runner, "free", return_value=True),
            self.assertRaises(Observed),
        ):
            runner.run_cases(run, runner.Cloud(), {"S3_BUCKET": "synthetic-bucket"}, [], mock.Mock(), Path("binding.json"), Path("refusal.json"))
        return seen[name]

    def test_a_refusal_at_exit_0_is_not_a_test_bucket(self) -> None:
        self.assertFalse(self.observed("test bucket", ("", REFUSAL_AT_0), ("", "")))

    def test_the_test_bucket_with_its_own_success_row_is_credited(self) -> None:
        self.assertTrue(self.observed("test bucket", ("", results.line("exited_0")), ("", "")))

    def test_a_refusal_at_exit_0_is_not_a_saved_plan(self) -> None:
        self.assertFalse(self.observed("saved plan", ("", results.line("exited_0")), (self.CONFIRM, REFUSAL_AT_0)))

    def test_a_plan_without_its_confirmation_line_is_not_a_saved_plan(self) -> None:
        self.assertFalse(self.observed("saved plan", ("", results.line("exited_0")), ("no change\n", results.line("exited_0"))))

    def test_the_plan_with_its_whole_reply_and_its_confirmation_line_is_credited(self) -> None:
        self.assertTrue(self.observed("saved plan", ("", results.line("exited_0")), (self.CONFIRM, results.line("exited_0"))))

    def test_a_success_row_of_another_command_is_no_test_bucket_and_no_saved_plan(self) -> None:
        """A whole passing reply whose row is not the row that the command ends with (``groups_up_started`` where ``exited_0`` is) was credited (final
        review of the error table, M3)."""
        self.assertFalse(self.observed("test bucket", ("", FOREIGN_SUCCESS), ("", "")))
        self.assertFalse(self.observed("saved plan", ("", results.line("exited_0")), (self.CONFIRM, FOREIGN_SUCCESS)))


WROTE = "wrote 3 candidates; the checksum list, the clinical table and the track list match their pins\n"
CHECKED = "3 tracked candidates equal the rebuild and match the pinned checksum list (seed 7)\n"
AWS_VERSION = "aws-cli/2.0.0 Python/3.12.0 Linux/6.0 exe/x86_64.ubuntu.24\n"
CURL_VERSION = "curl 8.5.0 (x86_64-pc-linux-gnu) libcurl/8.5.0\nRelease-Date: 2023-12-06\nProtocols: http https\nFeatures: IPv6 SSL\n"
# The whole replies of the candidate command in each case, as the result table now ends them.
WHOLE = {
    "build": (0, WROTE, results.line("exited_0")),
    "check": (0, CHECKED, results.line("exited_0")),
    "planted_check": (1, "", results.line("notice_listing_checksum")),
    "pin_build": (1, "", results.line("notice_pinned_digest")),
    "pin_check": (1, "", results.line("notice_pinned_digest")),
}


@unittest.skipUnless(present("fixed_sample"), SKIPPED)
class FixedSampleCreditsOnlyWholeReplies(unittest.TestCase):
    def checks(self, replies: dict[str, tuple[int, str, str]], versions: tuple[str, str] = (AWS_VERSION, CURL_VERSION)) -> list[tuple[str, bool]]:
        runner: Any = import_runner("fixed_sample")
        candidates: Any = __import__("scripts.sample.candidates", fromlist=["Candidate"])
        seen: list[tuple[str, bool]] = []
        tracked = [candidates.Candidate(1, 1, "vitaldb/1.0.0/vital_files/0001.vital", 10, "a" * 64, True, "s")]

        def kind(args: list[str]) -> str:
            if "--candidates" in args:
                return "planted_check"
            if "--release" in args:
                return f"pin_{args[0]}"
            return args[0]

        def command(program: str, args: list[str], **_: object) -> CompletedProcess[str]:
            if args == ["--version"]:
                return CompletedProcess([program], 0, versions[0] if program == "aws" else versions[1], "")
            words = list(args[len(runner.MODULE) :])
            code, out, err = replies[kind(words)]
            if words[0] == "build" and code == 0:
                Path(words[words.index("--output") + 1]).write_text("same")
            return CompletedProcess([program], code, out, err)

        def download(key: str, path: Path) -> None:
            path.write_text("subjectid\n1\n" if key == runner.CLINICAL_KEY else f"{'a' * 64}  vital_files/0001.vital\n")

        def check(case: str, _kind: str, _expected: str, passed: bool, **_: object) -> bool:
            seen.append((case, passed))
            return passed

        with TemporaryDirectory() as folder:
            scratch = Path(folder)
            (scratch / "candidates.tsv").write_text("header\n" + "a" * 64 + "\n")
            (scratch / "release.json").write_text('{"checksum_list": {"key": "vitaldb/1.0.0/SHA256SUMS.txt", "sha256": "' + "b" * 64 + '"}}')
            run = mock.Mock()
            run.record.check.side_effect = check
            with (
                mock.patch.object(runner, "run_command", side_effect=command),
                mock.patch.object(runner, "recorded_state", return_value=("revision", "tree")),
                mock.patch.object(runner, "CANDIDATES_FILE", scratch / "candidates.tsv"),
                mock.patch.object(runner, "RELEASE_FILE", scratch / "release.json"),
                mock.patch.object(runner, "read_candidates", return_value=tracked),
                mock.patch.object(runner, "holds_the_tracked_rows", return_value=True),
                mock.patch.object(runner, "spark_gate_accepts", return_value=True),
                mock.patch.object(runner, "download_key", side_effect=download),
                mock.patch.object(runner, "file_sha256", return_value="b" * 64),
                mock.patch.object(runner, "list_release", return_value={}),
            ):
                runner.run_cases(run, scratch)
        return seen

    def verdicts(self, replies: dict[str, tuple[int, str, str]]) -> dict[str, list[bool]]:
        found: dict[str, list[bool]] = {}
        for case, passed in self.checks(replies):
            found.setdefault(case, []).append(passed)
        return found

    def test_the_whole_replies_of_the_table_are_credited(self) -> None:
        found = self.verdicts(WHOLE)
        self.assertEqual([True], found["rebuild from the publisher's files"])
        self.assertEqual([True], found["check of the tracked files"])
        self.assertEqual([True], found["planted change of one candidate's checksum"])
        self.assertEqual([True, True], found["planted change of the checksum list's pin"])

    def test_a_product_beside_a_refusal_at_exit_0_is_no_check_and_no_build(self) -> None:
        found = self.verdicts(WHOLE | {"build": (0, WROTE, REFUSAL_AT_0), "check": (0, CHECKED, REFUSAL_AT_0)})
        self.assertEqual([False], found["rebuild from the publisher's files"])
        self.assertEqual([False], found["check of the tracked files"])

    def test_a_product_beside_a_success_row_of_another_command_is_no_check_and_no_build(self) -> None:
        found = self.verdicts(WHOLE | {"build": (0, WROTE, FOREIGN_SUCCESS), "check": (0, CHECKED, FOREIGN_SUCCESS)})
        self.assertEqual([False], found["rebuild from the publisher's files"])
        self.assertEqual([False], found["check of the tracked files"])

    def test_a_refusal_of_another_row_is_not_the_planted_fault(self) -> None:
        other = (1, "", results.line("notice_candidate_line"))
        found = self.verdicts(WHOLE | {"planted_check": other, "pin_build": other, "pin_check": other})
        self.assertEqual([False], found["planted change of one candidate's checksum"])
        self.assertEqual([False, False], found["planted change of the checksum list's pin"])

    def test_the_old_free_text_beside_its_status_is_no_refusal(self) -> None:
        text = "candidate file line 2: the checksum is not the one the publisher's checksum list gives\n"
        pin = "the checksum list does not match the pinned SHA-256\n"
        found = self.verdicts(WHOLE | {"planted_check": (1, "", text), "pin_build": (1, "", pin), "pin_check": (1, "", pin)})
        self.assertEqual([False], found["planted change of one candidate's checksum"])
        self.assertEqual([False, False], found["planted change of the checksum list's pin"])

    def test_a_version_reply_with_the_lines_of_another_program_is_no_tool(self) -> None:
        """``aws --version`` that also printed curl's lines passed the tool check (final review of the error table, L2): each program's reply is exactly its
        own version form, curl's line once and the AWS command line's one line."""
        runner: Any = import_runner("fixed_sample")
        for program, out, expected in (
            ("aws", AWS_VERSION, True),
            ("curl", CURL_VERSION, True),
            ("aws", AWS_VERSION + CURL_VERSION, False),
            ("aws", AWS_VERSION + AWS_VERSION, False),
            ("aws", AWS_VERSION + "Features: IPv6\n", False),
            ("curl", CURL_VERSION + AWS_VERSION, False),
            ("curl", CURL_VERSION + CURL_VERSION, False),
            ("curl", AWS_VERSION, False),
            ("curl", "Release-Date: 2023-12-06\n" + CURL_VERSION, False),
        ):
            with (
                self.subTest(program=program, out=out),
                mock.patch.object(runner, "run_command", return_value=CompletedProcess([program], 0, out, "")),
            ):
                self.assertEqual(expected, runner.tool_version(program))

    def test_a_curl_version_with_a_detail_line_missing_twice_or_out_of_order_is_no_tool(self) -> None:
        """curl's first line alone, or with a detail line left out or a second contradictory one, passed the tool check (delta recheck of the error table, N7):
        curl's reply is its first line and then its three detail lines, Release-Date, Protocols and Features, each once and in that order."""
        runner: Any = import_runner("fixed_sample")
        first, *details = CURL_VERSION.splitlines(keepends=True)
        for label, out in (
            ("the first line alone", first),
            *((f"no {line.split(':')[0]} line", first + "".join(item for item in details if item != line)) for line in details),
            ("a contradictory second Features line", CURL_VERSION + "Features: synthetic contradiction\n"),
            ("a second Release-Date line", CURL_VERSION + details[0]),
            ("the detail lines out of order", first + "".join(reversed(details))),
        ):
            with self.subTest(label), mock.patch.object(runner, "run_command", return_value=CompletedProcess(["curl"], 0, out, "")):
                self.assertFalse(runner.tool_version("curl"))

    def test_a_version_line_that_is_cut_or_beside_a_diagnostic_is_no_tool(self) -> None:
        for versions in ((AWS_VERSION[:-1], CURL_VERSION), (AWS_VERSION, "curl: warning\n" + CURL_VERSION)):
            with self.subTest(versions=versions):
                self.assertEqual(("tools", False), self.checks(WHOLE, versions)[0])
        self.assertEqual(("tools", True), self.checks(WHOLE)[0])


class LimitsAreWrittenOnlyFromAWholeRender(unittest.TestCase):
    def test_the_render_gives_the_limits_environment_of_the_tracked_list(self) -> None:
        from scripts.stack.limits import load_limits, render_environment
        from tests.fast.closed_reply import rendered_limits

        self.assertEqual(render_environment(load_limits()), rendered_limits())

    def test_a_render_that_is_no_whole_passing_reply_gives_nothing(self) -> None:
        from scripts.stack.limits import load_limits, render_environment
        from tests.fast import closed_reply

        whole = render_environment(load_limits())
        for out, err, code in ((whole, REFUSAL_AT_0, 0), (whole[:-1], results.line("exited_0"), 0), ("", results.line("exited_1"), 1), ("free text\n", "", 0)):
            with (
                self.subTest(out=out, err=err, code=code),
                mock.patch.object(closed_reply, "run_command", return_value=CompletedProcess(["x"], code, out, err)),
            ):
                self.assertIsNone(closed_reply.rendered_limits())
        with mock.patch.object(closed_reply, "run_command", return_value=CompletedProcess(["x"], 0, whole, results.line("exited_0"))):
            self.assertEqual(whole, closed_reply.rendered_limits())

    def test_a_render_of_another_row_or_without_a_line_for_every_compose_service_gives_nothing(self) -> None:
        """A render that ended with another command's success row, or that gave limit lines for only some of the Compose services, a service twice or one
        that the limits file does not hold, gave a limits environment (final review of the error table, M3)."""
        from scripts.stack.limits import load_limits, render_environment
        from tests.fast import closed_reply

        whole = render_environment(load_limits())
        lines = whole.splitlines(keepends=True)
        self.assertGreater(len(lines), 1)
        for label, out, err in (
            ("another command's success row", whole, FOREIGN_SUCCESS),
            ("one service only", lines[0], results.line("exited_0")),
            ("a service left out", "".join(lines[1:]), results.line("exited_0")),
            ("a service twice", whole + lines[0], results.line("exited_0")),
            ("a service that the file does not hold", whole + "MEM_LIMIT_SYNTHETIC=8m\n", results.line("exited_0")),
        ):
            with (
                self.subTest(label),
                mock.patch.object(closed_reply, "run_command", return_value=CompletedProcess(["x"], 0, out, err)),
            ):
                self.assertIsNone(closed_reply.rendered_limits())

    def test_no_runner_starts_the_limits_render_itself(self) -> None:
        """The module's name stands in no runner, but for one declaration: ``PROJECT_MODULES`` of the secret search, the set of modules that it may import."""
        import ast

        def names(runner: str, source: str) -> bool:
            tree = ast.parse(source)
            declared: set[int] = set()
            for node in tree.body if runner == "secret_sinks.py" else []:
                if isinstance(node, ast.Assign) and isinstance(node.value, ast.Set) and [ast.unparse(target) for target in node.targets] == ["PROJECT_MODULES"]:
                    declared |= {id(item) for item in node.value.elts}
            return any(isinstance(node, ast.Constant) and node.value == "scripts.stack.limits" and id(node) not in declared for node in ast.walk(tree))

        declaration, search = "PROJECT_MODULES = {'scripts.process', 'scripts.stack.limits'}\n", "secret_sinks.py"
        for case, runner, source, wanted in (
            ("the declaration", search, declaration, False),
            ("a command beside the declaration", search, declaration + "run([PYTHON, '-m', 'scripts.stack.limits'])", True),
            ("the declaration of another runner", "stack_groups.py", declaration, True),
            ("the declaration in a function", search, f"def main():\n    {declaration}", True),
            ("a set of another name", search, declaration.replace("PROJECT_MODULES", "RENDERED"), True),
            ("a set with a second name", search, f"RENDERED = {declaration}", True),
            ("a list", search, "run([PYTHON, '-m', 'scripts.stack.limits'])", True),
            ("a tuple", search, "(*PYTHON, 'scripts.stack.limits')", True),
            ("a set unpacked into a command", search, "run([PYTHON, '-m', *{'scripts.stack.limits'}])", True),
            ("a loop over a set", search, "for module in {'scripts.stack.limits'}:\n    run([PYTHON, '-m', module])", True),
        ):
            with self.subTest(case):
                self.assertIs(wanted, names(runner, source))
        root = Path(__file__).resolve().parents[2] / "tests" / "e2e"
        self.assertEqual([], sorted(path.name for path in root.glob("*.py") if names(path.name, path.read_text())))


@unittest.skipUnless(present("secret_sinks"), SKIPPED)
class SecretSinksGroupStartIsCreditedOnlyWithItsRow(unittest.TestCase):
    def started(self, err: str) -> bool:
        runner: Any = import_runner("secret_sinks")
        seen: dict[str, bool] = {}
        stack, record = mock.Mock(), mock.Mock()
        record.limits = []
        stack.compose_run.side_effect = [(0, "listing\n"), (0, "")]
        stack.compose_reply.return_value = (0, "", err)
        record.check.side_effect = capture("ingestion group", seen)
        with mock.patch.object(runner, "wanted_reply", return_value=(0, ["airbyte-server"])), self.assertRaises(Observed):
            runner.start_ingestion_group(stack, record, True)
        return seen["ingestion group"]

    def test_a_refusal_at_exit_0_is_no_start(self) -> None:
        self.assertFalse(self.started(REFUSAL_AT_0))

    def test_the_rows_of_a_start_are_credited(self) -> None:
        for row in ("groups_up_started", "groups_up_nothing_to_start"):
            with self.subTest(row=row):
                self.assertTrue(self.started(results.line(row)))

    def left_running(self, code: int, err: str) -> bool:
        """Whether the record names the group as left running after an admitted start whose reply is ``code`` and ``err``."""
        runner: Any = import_runner("secret_sinks")
        stack, record = mock.Mock(program_missing=False), mock.Mock()
        record.limits = []
        stack.compose_run.return_value = (0, "")
        stack.compose_reply.return_value = (code, "", err)

        @contextlib.contextmanager
        def admitted(mark: Callable[[], Callable[[], None]]) -> Any:
            mark()
            yield

        with (
            mock.patch.object(runner, "wanted_reply", return_value=(0, [])),
            mock.patch.object(runner.admitted_launch, "marked_at_launch", admitted),
        ):
            runner.start_ingestion_group(stack, record, True)
        return runner.GROUP_LEFT_LIMIT in record.limits

    def test_the_group_is_named_as_left_running_until_a_whole_refusal_proves_it_did_not_start(self) -> None:
        """After an admitted start, an exit 75 with text that is no whole refusal cleared the left-running limit (final review of the error table, M5): only
        a whole reply that names no workload that it scaled, as the admission's refusal does, takes it back. A start names each workload that it scaled."""
        for code, err in (
            (75, "synthetic unrecognized failure\n"),
            (75, results.line("exited_75")),
            (75, ""),
            (127, ""),
            (1, results.line("exited_1")),
            (0, results.line("groups_scaled_from_zero_airbyte_server") + results.line("groups_up_started")),
        ):
            with self.subTest(code=code, err=err):
                self.assertTrue(self.left_running(code, err))
        for row in ("groups_waits_memory", "groups_waits_slot"):
            with self.subTest(row=row):
                self.assertFalse(self.left_running(75, results.line(row)))


@unittest.skipUnless(present("stack_groups"), SKIPPED)
class ImageProbeIsCreditedOnlyOnItsFixedLines(unittest.TestCase):
    def built(self, probe: tuple[int, str]) -> bool:
        runner = groups_runner()
        groups = mock.Mock(registry=gate_record())
        groups.record.check.side_effect = lambda _case, _kind, _expected, passed, **_: passed
        with (
            mock.patch.object(runner.admitted_launch, "launch", lambda _registry, _read, _entries, send: send()),
            mock.patch.object(runner, "run_command", return_value=CompletedProcess(["docker"], 0, "", "")),
            mock.patch.object(runner, "one_off", return_value=(*probe, "")),
        ):
            return bool(runner.build_image(groups, f"synthetic:{groups.registry.run}"))

    def test_the_fixed_lines_of_the_probe_are_credited(self) -> None:
        runner = groups_runner()
        self.assertTrue(self.built((0, "".join(f"{line}\n" for line in runner.IMAGE_PROBE_LINES))))

    def test_free_text_that_holds_the_words_is_not_credited(self) -> None:
        self.assertFalse(self.built((0, "error: 29.10.2, 10001 compose.yml limits.yml services\n")))

    def test_the_fixed_lines_beside_a_diagnostic_of_docker_are_not_credited(self) -> None:
        """The probe's fixed lines with a Docker diagnostic on standard error were credited (final review of the error table, L2): the probe's reply is its
        fixed lines and nothing on standard error."""
        runner = groups_runner()
        groups = mock.Mock(registry=gate_record())
        groups.record.check.side_effect = lambda _case, _kind, _expected, passed, **_: passed
        product = "".join(f"{line}\n" for line in runner.IMAGE_PROBE_LINES)
        for error, expected in (("", True), ("synthetic Docker diagnostic\n", False)):
            groups.registry = gate_record()
            groups.project = f"synthetic-{groups.registry.run}"

            def tool(program: str, given: list[str], error: str = error, **_: object) -> CompletedProcess[str]:
                arguments = bare_words(program, given)
                probe = arguments[0] == "run"
                return CompletedProcess([program, *arguments], 0, product if probe else "", error if probe else "")

            with (
                self.subTest(error=error),
                mock.patch.object(runner.admitted_launch, "launch", lambda _registry, _read, _entries, send: send()),
                mock.patch.object(runner, "run_command", side_effect=tool),
            ):
                self.assertEqual(expected, bool(runner.build_image(groups, f"synthetic:{groups.registry.run}")))

    def test_a_probe_that_misses_a_line_adds_one_or_fails_is_not_credited(self) -> None:
        runner = groups_runner()
        lines = list(runner.IMAGE_PROBE_LINES)
        for label, probe in (
            ("a line missing", (0, "".join(f"{line}\n" for line in lines[1:]))),
            ("a line added", (0, "".join(f"{line}\n" for line in [*lines, "synthetic"]))),
            ("a cut last line", (0, "".join(f"{line}\n" for line in lines)[:-1])),
            ("a failed probe", (1, "".join(f"{line}\n" for line in lines))),
        ):
            with self.subTest(label):
                self.assertFalse(self.built(probe))


class RunFailureEventsMayCarryANullError(unittest.TestCase):
    """Dagster 1.13.31 declares the error of a ``RunFailureEvent`` nullable: a present error member whose value is null is a whole event of that type only;
    a missing member is still no answer, and a step failure's error is never null."""

    ERROR = {"message": "synthetic", "stack": ["synthetic"], "causes": []}

    def shapes(self) -> list[tuple[str, dict[str, Any], bool]]:
        found: list[tuple[str, dict[str, Any], bool]] = []
        from tests.fast import whole_reply

        found.append(("whole_reply", whole_reply.EVENTS_SHAPE, True))
        if present("stack_dagster"):
            found.append(("stack_dagster", import_runner("stack_dagster").STEP_EVENTS_SHAPE, True))
        if present("stack_jobs_records"):
            found.append(("stack_jobs_records", import_runner("stack_jobs_records").EVENTS_SHAPE, False))
        return found

    def asks_run(self, shape: dict[str, Any]) -> bool:
        """Whether each event of ``shape`` holds the run that it is of."""
        [kinds] = shape["logsForRun"]["events"]
        return all("runId" in kind for kind in kinds)

    def answer(self, event: dict[str, Any], shape: dict[str, Any], message: bool) -> bool:
        import json

        from scripts.reply_reader import Answer, graphql_reply

        whole = event if not message else {"message": "synthetic", **({"runId": "run"} if self.asks_run(shape) else {}), **event}
        document = json.dumps({"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": [whole]}}})
        return isinstance(graphql_reply(document, shape), Answer)

    def test_a_run_failure_with_a_null_error_is_a_whole_event(self) -> None:
        for name, shape, message in self.shapes():
            with self.subTest(name):
                self.assertTrue(self.answer({"__typename": "RunFailureEvent", "error": None}, shape, message))
                self.assertTrue(self.answer({"__typename": "RunFailureEvent", "error": self.ERROR}, shape, message))

    def test_an_engine_event_and_a_cancellation_with_a_null_error_are_whole_events(self) -> None:
        for name, shape, message in self.shapes():
            for kind in ("EngineEvent", "RunCanceledEvent"):
                with self.subTest(name, kind=kind):
                    self.assertTrue(self.answer({"__typename": kind, "error": None}, shape, message))
                    self.assertTrue(self.answer({"__typename": kind, "error": self.ERROR}, shape, message))

    def test_a_failure_without_its_error_member_or_a_step_failure_with_a_null_error_is_no_answer(self) -> None:
        for name, shape, message in self.shapes():
            with self.subTest(name):
                self.assertFalse(self.answer({"__typename": "RunFailureEvent"}, shape, message))
                self.assertFalse(self.answer({"__typename": "ExecutionStepFailureEvent"}, shape, message))
                self.assertFalse(self.answer({"__typename": "ExecutionStepFailureEvent", "error": None}, shape, message))


@unittest.skipUnless(present("stack_joined"), SKIPPED)
class JoinedStackMemoryReadGivesOneFigurePerContainer(unittest.TestCase):
    """A ``docker stats`` read with two contradictory figures for one container ID gave a peak (final review of the error table, L2): a listing that names
    a container twice is no whole listing and raises, as one of another form does."""

    IDENTIFIER = "a" * 64

    def peaks(self, listing: str) -> dict[str, float]:
        runner: Any = import_runner("stack_joined")
        run = mock.Mock(peaks={})
        run.running_containers.return_value = {self.IDENTIFIER: "postgres"}
        with mock.patch.object(runner, "run_command", return_value=CompletedProcess(["docker"], 0, listing, "")):
            runner.Run.read_memory(run)
        return dict(run.peaks)

    def test_one_row_per_container_gives_its_peak(self) -> None:
        self.assertEqual({"postgres": 12.5}, self.peaks(f"{self.IDENTIFIER}\tfixture\t12.5MiB / 1GiB\n"))

    def test_two_rows_for_one_container_are_no_listing(self) -> None:
        other = "b" * 64
        for listing in (
            f"{self.IDENTIFIER}\tfixture\t12.5MiB / 1GiB\n{self.IDENTIFIER}\tfixture\t32MiB / 1GiB\n",
            f"{self.IDENTIFIER}\tfixture\t12.5MiB / 1GiB\n{self.IDENTIFIER}\tfixture\t12.5MiB / 1GiB\n",
            f"{other}\tother\t1MiB / 1GiB\n{self.IDENTIFIER}\tfixture\t12.5MiB / 1GiB\n{other}\tother\t2MiB / 1GiB\n",
        ):
            with self.subTest(listing=listing), self.assertRaises(RuntimeError):
                self.peaks(listing)


class ProductsAreTakenOnlyWithTheRowThatTheCallerExpects(unittest.TestCase):
    """A product reader passed a whole passing reply of any success row (final review of the error table, M3): each reader of a product
    (``job_product``, ``job_document``, ``accepted_job_reply``) now takes the row that its caller expects and refuses any other."""

    PRODUCT = 'RESULT {"synthetic": 1}\n'

    def test_each_reader_takes_the_product_only_with_the_expected_row(self) -> None:
        from tests.fast.closed_reply import accepted_job_reply, job_document, job_product

        own, other = results.line("exited_0"), FOREIGN_SUCCESS
        self.assertEqual(self.PRODUCT, job_product(0, self.PRODUCT, own, row="exited_0"))
        self.assertIsNone(job_product(0, self.PRODUCT, other, row="exited_0"))
        self.assertEqual(self.PRODUCT, job_product(0, self.PRODUCT, other, row="groups_up_started"))
        self.assertEqual({"synthetic": 1}, job_document(0, self.PRODUCT, own, row="exited_0"))
        self.assertEqual({}, job_document(0, self.PRODUCT, other, row="exited_0"))
        record = mock.Mock()
        self.assertEqual((0, {"synthetic": 1}), accepted_job_reply(record, 0, self.PRODUCT, own, {"synthetic": int}, row="exited_0"))
        self.assertEqual((1, {}), accepted_job_reply(record, 0, self.PRODUCT, other, {"synthetic": int}, row="exited_0"))

    def test_every_call_of_a_product_reader_names_its_row(self) -> None:
        """Every call of ``job_product``, ``job_document`` and ``accepted_job_reply`` in the runners and the fast tests passes the row that it expects by
        name, so no consumer takes a product of another row."""
        import ast

        root = Path(__file__).resolve().parents[2] / "tests"
        readers = {"job_product", "job_document", "accepted_job_reply"}
        calls: list[tuple[str, int, bool]] = []
        for path in sorted([*(root / "e2e").glob("*.py"), *(root / "fast").glob("*.py")]):
            tree = ast.parse(path.read_text())
            # The readers of ``tests.fast.closed_reply`` by the names that the file imports them as; a method of another object of the same name is not one.
            imported = {
                alias.asname or alias.name
                for node in ast.walk(tree)
                if isinstance(node, ast.ImportFrom) and node.module == "tests.fast.closed_reply"
                for alias in node.names
                if alias.name in readers
            }
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                direct = isinstance(node.func, ast.Name) and node.func.id in imported
                through = isinstance(node.func, ast.Attribute) and node.func.attr in readers and ast.unparse(node.func.value) == "closed_reply"
                if direct or through or (path.name == "closed_reply.py" and isinstance(node.func, ast.Name) and node.func.id in readers):
                    calls.append((f"{path.parent.name}/{path.name}", node.lineno, any(item.arg == "row" for item in node.keywords)))
        self.assertTrue(any(place.startswith("e2e/") for place, _, _ in calls) or not present("stack_airbyte"))
        self.assertEqual([], [(place, line) for place, line, named in calls if not named])


class CaddyGuardLinesAreRowsOfTheTable(unittest.TestCase):
    """The guard of the Caddy service's command (``compose/services/caddy.yml``) writes each refusal as one line on standard error: each is a row of the
    result table, so the reader judges the one-off's reply (rule E9.9 b) and no runner reads it as free text."""

    def problems(self, root: Path) -> list[str]:
        """What is wrong with the Caddy guards of the service file under ``root``: the coverage's own guard runs (``guard_runs``) give each guard's line and
        exit status as the shell gives them; there must be three, one for each line that the service holds, each a row of its status."""

        from collections import Counter

        from tests.fast.test_result_coverage import guard_runs, held_guard_lines

        runs, found = guard_runs(root)
        held, problems = held_guard_lines(root)
        found += [problem for problem in problems if "caddy" in problem]
        guards = runs.get(("caddy.yml", "caddy"), [])
        lines = held.get(("caddy.yml", "caddy"), Counter())
        if len(guards) != 3 or Counter(line for line, _ in guards) != lines:
            found.append(f"{sum(lines.values())} guard lines, {len(guards)} runs that write one")
        for line, status in guards:
            code = results.code_of(line)
            if code is None or results.TABLE[code].status != int(status):
                found.append(f"{line}: no row of status {status}")
        return found

    def test_every_guard_line_of_the_service_is_a_row_of_its_exit_status(self) -> None:
        self.assertEqual([], self.problems(Path(__file__).resolve().parents[2]))

    def test_a_line_of_the_service_that_writes_to_standard_error_unread_is_a_problem(self) -> None:
        """The Caddy check dropped the lines that the reader cannot read (round 7 review): a nested ``sh -c`` that writes to standard error in Caddy's
        script is a problem here as it is in the coverage's check."""
        text = (Path(__file__).resolve().parents[2] / "compose" / "services" / "caddy.yml").read_text()
        planted = text.replace("exec caddy run", "if false; then sh -c 'echo \"caddy: extra\" >&2; exit 2'; fi\n        exec caddy run", 1)
        self.assertNotEqual(text, planted)
        with TemporaryDirectory() as folder:
            services = Path(folder) / "compose" / "services"
            services.mkdir(parents=True)
            (services / "caddy.yml").write_text(planted)
            self.assertNotEqual([], self.problems(Path(folder)))

    def test_a_guard_whose_status_is_not_a_whole_number_or_another_is_found(self) -> None:
        """``exit 1x`` passed as ``exit 1`` (delta recheck of the error table, N8): the status is read as a whole token."""
        text = (Path(__file__).resolve().parents[2] / "compose" / "services" / "caddy.yml").read_text()
        for status in ("1x", "2", "10", "1_"):
            with self.subTest(status=status), TemporaryDirectory() as folder:
                services = Path(folder) / "compose" / "services"
                services.mkdir(parents=True)
                (services / "caddy.yml").write_text(text.replace("exit 1", f"exit {status}", 1))
                self.assertNotEqual([], self.problems(Path(folder)))


@unittest.skipUnless(present("stack_caddy"), SKIPPED)
class CaddyRefusalIsCreditedOnlyWithItsWholeReply(unittest.TestCase):
    def refused(self, reply: tuple[int, str, str]) -> tuple[list[bool], list[tuple[str, ...]]]:
        runner: Any = import_runner("stack_caddy")
        stack, local = mock.Mock(), mock.Mock()
        local.compose_entries = []
        local.dispatched.side_effect = lambda sent, *_: sent()
        local.launched.side_effect = lambda sent, *_: sent()
        stack.compose_split.return_value = reply
        verdicts: list[bool] = []
        with (
            mock.patch.object(runner, "check", side_effect=partial(keep, verdicts)),
            mock.patch.object(runner, "UNUSABLE_ADDRESSES", ("10.1.2",)),
            mock.patch.object(runner, "UNUSABLE_NAMES", ()) if hasattr(runner, "UNUSABLE_NAMES") else contextlib.nullcontext(),
            contextlib.suppress(Observed),
        ):
            runner.refusal_cases(stack, local)
        return verdicts, [call.args for call in stack.compose_split.call_args_list]

    def test_the_guard_row_alone_on_standard_error_is_credited(self) -> None:
        runner: Any = import_runner("stack_caddy")
        verdicts, calls = self.refused((1, "", f"{runner.GUARD_IPV4}\n"))
        self.assertTrue(verdicts[0])
        self.assertEqual(("--progress", "quiet", "run"), calls[0][:3])

    def test_the_guard_line_beside_other_text_or_a_product_is_not_credited(self) -> None:
        runner: Any = import_runner("stack_caddy")
        for reply in ((1, "", f"synthetic note\n{runner.GUARD_IPV4}\n"), (1, "synthetic\n", f"{runner.GUARD_IPV4}\n"), (1, "", runner.GUARD_IPV4)):
            with self.subTest(reply=reply):
                self.assertFalse(self.refused(reply)[0][0])


@unittest.skipUnless(present("stack_caddy"), SKIPPED)
class CaddyBoundedStartIsJudgedByTheContainerNotByComposeText(unittest.TestCase):
    def bounded(self, code: int, text: str, health: str, seconds: float | None = None, after: float = 0.0) -> bool:
        """The verdict of the bounded start whose Compose call gives ``code`` and ``text`` after ``seconds`` (the short deadline when None) on the runner's
        clock, through the runner's own ``up`` and its dispatch, whose ownership read after Compose takes ``after`` seconds more."""
        runner: Any = import_runner("stack_caddy")
        clock = [0.0]

        def compose_run(*_words: str, **_options: object) -> tuple[int, str]:
            clock[0] += float(runner.SHORT_DEADLINE_SECONDS) if seconds is None else seconds
            return code, text

        def prove_pending() -> None:
            clock[0] += after

        def launched(command: Callable[[], Any], *_entries: object) -> Any:
            result = command()
            prove_pending()
            return result

        stack = mock.Mock()
        stack.health.return_value = health
        stack.compose_run.side_effect = compose_run
        local = runner.LocalRun(mock.Mock(**{"token": "0a1b2c3d"}))
        local.compose_entries = []
        verdicts: list[bool] = []
        with (
            # The one launch path stood in: the command, then the ownership read after it.
            mock.patch.object(local, "launched", launched),
            mock.patch.object(runner, "check", side_effect=partial(keep, verdicts)),
            mock.patch.object(runner.time, "monotonic", side_effect=lambda: clock[0]),
        ):
            runner.bounded_start(stack, local, mock.Mock())
        self.assertEqual(1, stack.compose_run.call_count)
        return verdicts[0]

    def test_the_ownership_read_after_compose_is_not_counted_as_time_of_the_start(self) -> None:
        """The elapsed time held the ownership read that the dispatch runs after Compose, so an immediate failure of Compose followed by a slow read was
        credited as an end at the short deadline (delta recheck of the error table, N1): only the Compose call is timed."""
        runner: Any = import_runner("stack_caddy")
        for after in (0.0, runner.SHORT_DEADLINE_SECONDS + 0.1, 60.0):
            with self.subTest(after=after):
                self.assertFalse(self.bounded(1, "", "starting", 0.05, after))
                self.assertTrue(self.bounded(1, "", "starting", None, after))

    def test_a_start_that_failed_at_its_short_deadline_whose_container_is_not_healthy_is_credited(self) -> None:
        runner: Any = import_runner("stack_caddy")
        for health in ("starting", "unhealthy"):
            for seconds in (float(runner.SHORT_DEADLINE_SECONDS), runner.SHORT_DEADLINE_SECONDS + 5.0):
                with self.subTest(health=health, seconds=seconds):
                    self.assertTrue(self.bounded(1, "", health, seconds))

    def test_a_start_that_failed_before_its_short_deadline_is_no_bounded_start(self) -> None:
        """An immediate exit 1 while Caddy is 'starting' was credited (final review of the error table, M2): a start that failed before the short deadline
        passed did not end at that deadline, whatever the container's health says."""
        runner: Any = import_runner("stack_caddy")
        for seconds in (0.0, 0.2, runner.SHORT_DEADLINE_SECONDS - 0.01):
            with self.subTest(seconds=seconds):
                self.assertFalse(self.bounded(1, "", "starting", seconds))

    def test_text_that_names_a_wait_is_no_bounded_start(self) -> None:
        self.assertFalse(self.bounded(1, "synthetic: wait\n", "healthy"))
        self.assertFalse(self.bounded(1, "synthetic: wait\n", "unreadable"))
        self.assertFalse(self.bounded(0, "synthetic: wait\n", "starting"))


@unittest.skipUnless(present("stack_joined"), SKIPPED)
class OldOrderIsJudgedByItsDeadlineAndTheServiceNotByRoleText(unittest.TestCase):
    def planted(self, code: int, output: str, seconds: float, nessie: str) -> bool:
        runner: Any = import_runner("stack_joined")
        run = mock.Mock()
        # The deploy gives the seconds of its ansible-playbook call alone (tool-reply module, part B). The part that starts every service, the last one, is
        # the one that fails.
        last = f"old_order_{len(runner.given_parts([runner.UNLOCK_KEY, *runner.old_order_steps('10.0.0.1')]))}"
        run.deploy.side_effect = lambda name, *_: (code, output, (0, 0, 1), seconds) if name == last else (0, "", (1, 0, 0), 1.0)
        # The runner's own start in parts, over the stand-in of one playbook: the role's text reaches it as the output of that playbook.
        run.first_start.side_effect = lambda *words: runner.Run.first_start(run, *words)
        run.health.side_effect = lambda service: nessie if service == "nessie" else "running/healthy"
        found: dict[str, bool] = {}
        run.record.check.side_effect = lambda case, _kind, _expected, passed, **_: found.setdefault(case, passed)
        runner.old_order(run)
        return next(iter(found.values()))

    def test_a_start_that_failed_after_its_deadline_with_nessie_not_healthy_is_credited(self) -> None:
        runner: Any = import_runner("stack_joined")
        self.assertTrue(self.planted(2, "", runner.OLD_ORDER_DEADLINE_SECONDS + 1.0, "running/starting"))

    def test_the_role_text_alone_is_no_planted_failure(self) -> None:
        self.assertFalse(self.planted(2, "synthetic did not become healthy\n", 1.0, "running/starting"))


if __name__ == "__main__":
    unittest.main()

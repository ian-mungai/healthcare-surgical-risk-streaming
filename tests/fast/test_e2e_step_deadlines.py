"""The outer deadline of an end-to-end step covers the steps that the step itself bounds, and a timeout is a failed step in the saved record.

Failure modes covered here:

- A runner's outer deadline for a Terraform wrapper or teardown command is shorter than the sum of that command's own bounded steps (the init, the plans
  and shows, the apply, the waits), so the runner stops a command that is still inside its own deadline.
- The sums drift from the commands: a step is added to a command and the outer deadline does not grow.
- A timed-out step names its arguments, which can hold private names, or is not told apart from another failure.
- A timeout leaves a runner without a record, removes the binding that the fixture's bucket needs for its cleanup or removes the bucket while a nested child
  may still run.

The deadline table and the timed command are in the tracked ``tests/e2e/run_record.py`` and run everywhere. The runners of the cloud checks stay untracked;
the tests of their handling of a timeout run only where a runner is on disk, with the cloud replaced by stand-ins, and are skipped elsewhere.
"""

from __future__ import annotations

import ast
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts import results
from scripts.aws_cli import AWS_TIMEOUT_SECONDS
from scripts.infra import teardown, terraform_wrapper
from scripts.infra.host import RELEASE_DEADLINE_SECONDS
from scripts.infra.terraform_wrapper import APPLY_TIMEOUT_SECONDS, INIT_TIMEOUT_SECONDS, PLAN_TIMEOUT_SECONDS
from scripts.process import TimeoutExpired
from scripts.reply_reader import Invalid, process_reply
from tests.e2e import run_record
from tests.e2e.run_record import StepTimedOut, command_deadline, timed_command
from tests.fast import data_cache, run_minimal
from tests.fast.aws_answers import answer_of
from tests.fast.runner_import import import_runner, present
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_runner_tool_checks import listed_classes

REPOSITORY = Path(__file__).resolve().parents[2]
MARGIN = 10 * AWS_TIMEOUT_SECONDS
DEFAULT = 300
TERRAFORM_CALLS = {
    ("scripts/infra/terraform_wrapper.py", "initialise"): 2,
    ("scripts/infra/terraform_wrapper.py", "save_plan"): 3,
    ("scripts/infra/terraform_wrapper.py", "apply_plan"): 2,
    ("scripts/infra/terraform_wrapper.py", "read_state"): 1,
    ("scripts/infra/terraform_wrapper.py", "shown_state"): 0,
    ("scripts/infra/terraform_wrapper.py", "state_json"): 0,
    ("scripts/infra/teardown.py", "state_identity"): 0,
    ("scripts/infra/teardown.py", "plan_teardown"): 0,
    ("scripts/infra/teardown.py", "saved_targets"): 1,
    ("scripts/infra/teardown.py", "apply_destroy"): 1,
}


def calls_of(path: str, function: str, name: str) -> int:
    tree = ast.parse((REPOSITORY / path).read_text())
    (node,) = (item for item in ast.walk(tree) if isinstance(item, ast.FunctionDef) and item.name == function)
    return sum(1 for call in ast.walk(node) if isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == name)


def request_sites(path: str, function: str, names: set[str]) -> tuple[int, list[int]]:
    """The request call sites of a function outside its loops, and for each loop the number of request call sites in it. A request is ``aws.call`` or a
    call of one of ``names``."""
    tree = ast.parse((REPOSITORY / path).read_text())
    (node,) = (item for item in ast.walk(tree) if isinstance(item, ast.FunctionDef) and item.name == function)

    def is_request(call: ast.Call) -> bool:
        target = call.func
        if isinstance(target, ast.Attribute):
            return target.attr == "call" and isinstance(target.value, ast.Name) and target.value.id == "aws"
        return isinstance(target, ast.Name) and target.id in names

    outside = 0
    loops: list[int] = []

    def walk(parent: ast.AST) -> None:
        nonlocal outside
        for child in ast.iter_child_nodes(parent):
            if isinstance(child, ast.For | ast.While):
                loops.append(sum(1 for call in ast.walk(child) if isinstance(call, ast.Call) and is_request(call)))
                continue
            outside += isinstance(child, ast.Call) and is_request(child)
            walk(child)

    walk(node)
    return outside, loops


class DeadlineTableTest(unittest.TestCase):
    def test_each_command_that_runs_terraform_gets_more_than_the_sum_of_its_own_bounded_steps(self) -> None:
        sums = {
            ("scripts.infra.terraform_wrapper", "plan"): INIT_TIMEOUT_SECONDS + 5 * PLAN_TIMEOUT_SECONDS,
            ("scripts.infra.terraform_wrapper", "apply"): 3 * PLAN_TIMEOUT_SECONDS + APPLY_TIMEOUT_SECONDS,
            ("scripts.infra.inventory", ""): INIT_TIMEOUT_SECONDS + 2 * PLAN_TIMEOUT_SECONDS,
            ("scripts.infra.teardown", "plan"): 2 * INIT_TIMEOUT_SECONDS + 7 * PLAN_TIMEOUT_SECONDS,
            ("scripts.infra.teardown", "destroy"): 2 * PLAN_TIMEOUT_SECONDS
            + APPLY_TIMEOUT_SECONDS
            + RELEASE_DEADLINE_SECONDS
            + 2 * teardown.GONE_DEADLINE_SECONDS
            + run_record.S3_FIXED_CALLS * AWS_TIMEOUT_SECONDS,
        }
        for (module, command), steps in sums.items():
            with self.subTest(module=module, command=command):
                arguments = [command] if command else []
                self.assertEqual(steps + MARGIN, command_deadline(module, arguments, DEFAULT))
                self.assertGreater(command_deadline(module, [*arguments, *(["--confirm", "x"] if arguments else [])], DEFAULT), steps)

    def test_the_destroy_deadline_grows_by_the_s3_calls_of_each_version_in_the_bucket_and_no_other_command_grows(self) -> None:
        destroy = ("scripts.infra.teardown", ["destroy"])
        base = command_deadline(*destroy, DEFAULT)
        for versions in (1, 5, 40):
            with self.subTest(versions=versions):
                self.assertEqual(
                    versions * run_record.S3_CALLS_PER_VERSION * AWS_TIMEOUT_SECONDS, command_deadline(*destroy, DEFAULT, versions=versions) - base
                )
        for module, arguments in (("scripts.infra.terraform_wrapper", ["apply"]), ("scripts.infra.teardown", ["plan"]), ("scripts.evidence.export", [])):
            with self.subTest(module=module):
                self.assertEqual(command_deadline(module, arguments, DEFAULT), command_deadline(module, arguments, DEFAULT, versions=5))

    def test_a_five_version_fixture_s_worst_case_destroy_fits_inside_its_deadline(self) -> None:
        own_steps = 2 * PLAN_TIMEOUT_SECONDS + APPLY_TIMEOUT_SECONDS + RELEASE_DEADLINE_SECONDS + 2 * teardown.GONE_DEADLINE_SECONDS
        calls = run_record.S3_FIXED_CALLS + run_record.S3_CALLS_PER_VERSION * 5
        self.assertGreater(command_deadline("scripts.infra.teardown", ["destroy"], DEFAULT, versions=5), own_steps + calls * AWS_TIMEOUT_SECONDS)

    def test_the_counted_s3_calls_are_the_s3_calls_that_the_teardown_cleanup_holds(self) -> None:
        names = {"delete_entry", "bucket_entries", "bucket_exists", "owned"}
        fixed = per_version = 0
        for function, loops in (("purge", 1), ("clean_bucket", 0), ("guard_problems", 0), ("owner_problem", 0)):
            outside, inside = request_sites("scripts/infra/teardown.py", function, names)
            fixed += outside
            self.assertEqual(loops, len(inside), function)
            per_version = max(per_version, sum(inside))
        self.assertEqual(fixed, run_record.S3_FIXED_CALLS)
        self.assertEqual(per_version, run_record.S3_CALLS_PER_VERSION)

    def test_a_command_without_a_terraform_step_keeps_the_deadline_the_runner_gives_it(self) -> None:
        for module, arguments in (("scripts.evidence.export", []), ("scripts.infra.state_bootstrap", ["create"]), ("scripts.infra.teardown", ["other"])):
            with self.subTest(module=module):
                self.assertEqual(DEFAULT, command_deadline(module, arguments, DEFAULT))

    def test_the_apply_step_alone_fits_inside_every_outer_deadline_of_a_command_that_applies(self) -> None:
        for module, command in (("scripts.infra.terraform_wrapper", "apply"), ("scripts.infra.teardown", "destroy")):
            self.assertGreater(command_deadline(module, [command], DEFAULT), APPLY_TIMEOUT_SECONDS + PLAN_TIMEOUT_SECONDS)

    def test_the_counted_terraform_steps_are_the_terraform_steps_that_the_commands_hold(self) -> None:
        for (path, function), count in TERRAFORM_CALLS.items():
            with self.subTest(function=function):
                self.assertEqual(count, calls_of(path, function, "terraform"))
        self.assertEqual(1, calls_of("scripts/infra/terraform_wrapper.py", "save_plan", "initialise"))
        self.assertEqual(1, calls_of("scripts/infra/teardown.py", "plan_teardown", "save_plan"))
        self.assertEqual(1, calls_of("scripts/infra/teardown.py", "guard_problems", "saved_targets"))
        # The destroy's guards read the plan against the whole state, so they show the plan and the state once each.
        self.assertEqual(1, calls_of("scripts/infra/teardown.py", "saved_targets", "shown_state"))
        self.assertEqual(2, calls_of("scripts/infra/teardown.py", "plan_teardown", "state_identity"))
        self.assertEqual(0, calls_of("scripts/infra/teardown.py", "guard_problems", "state_identity"))
        self.assertEqual(1, calls_of("scripts/infra/teardown.py", "plan_teardown", "write_run_inventory"))
        self.assertEqual(1, calls_of("scripts/infra/inventory.py", "write_run_inventory", "settled_state"))
        self.assertEqual(1, calls_of("scripts/infra/terraform_wrapper.py", "shown_state", "read_state"))
        # A state read asks Terraform once: for the whole state (``shown_state``) or for the host alone (``read_state``).
        self.assertEqual(1, calls_of("scripts/infra/terraform_wrapper.py", "state_json", "read_state"))
        # Only the step that completes the creation record shows the whole state. An apply takes it once before its own intent, which also completes the
        # record of a killed apply, and once after it, on the path of a success or of a failure. A failed destroy holds no intent and so takes none.
        self.assertEqual(1, calls_of("scripts/infra/terraform_wrapper.py", "settle_record", "shown_state"))
        for function, settles in (("save_plan", 1), ("apply_plan", 2), ("close_failed_apply", 1), ("settled_state", 1), ("state_json", 0), ("write_intent", 0)):
            with self.subTest(function=function):
                self.assertEqual(settles, calls_of("scripts/infra/terraform_wrapper.py", function, "settle_record"))
                self.assertEqual(0, calls_of("scripts/infra/terraform_wrapper.py", function, "shown_state"))
        for function in ("destroy", "apply_destroy", "plan_teardown", "holds_again"):
            with self.subTest(function=function):
                self.assertEqual(0, calls_of("scripts/infra/teardown.py", function, "settle_record"))
                self.assertEqual(0, calls_of("scripts/infra/teardown.py", function, "shown_state"))
        self.assertTrue(callable(terraform_wrapper.terraform))


class TimedCommandTest(unittest.TestCase):
    def test_a_timeout_is_a_step_timeout_that_names_the_step_and_never_its_arguments(self) -> None:
        with mock.patch.object(run_record, "run_command", side_effect=TimeoutExpired("python", 5)), self.assertRaises(StepTimedOut) as caught:
            timed_command("scripts.ingestion.cli publish", "python", ["-m", "a_private_name"], timeout=5)
        self.assertEqual("scripts.ingestion.cli publish timed out after 5 seconds", str(caught.exception))
        self.assertNotIn("a_private_name", str(caught.exception))
        self.assertNotIsInstance(caught.exception, RuntimeError)

    def test_a_command_that_finishes_returns_its_result_with_the_arguments_and_the_deadline_it_was_given(self) -> None:
        done = subprocess.CompletedProcess(["x"], 3, "out", "err")
        with mock.patch.object(run_record, "run_command", return_value=done) as launched:
            self.assertIs(done, timed_command("step", "python", ["-m", "x"], timeout=7, cwd=Path("here")))
        launched.assert_called_once_with("python", ["-m", "x"], keep_newlines=True, timeout=7, cwd=Path("here"))

    def test_the_captured_bytes_reach_the_reader_exactly_and_a_cr_lf_reply_is_invalid(self) -> None:
        broken = results.line("exited_0").replace("\n", "\r\n").encode()
        code = f"import sys; sys.stderr.buffer.write({broken!r})"
        done = timed_command("synthetic transport", sys.executable, ["-c", code], timeout=10)
        self.assertEqual(broken.decode(), done.stderr)
        self.assertEqual(Invalid(0), process_reply(done.stdout, done.stderr, done.returncode))


def runner(name: str) -> ModuleType | None:
    return import_runner(name) if present(name) else None


CONFIGURATION = {
    "AWS_PROFILE": "no-such-profile",
    "AWS_REGION": "us-west-2",
    "AWS_ACCOUNT_ID": "<AWS_ACCOUNT_ID>",
    "S3_BUCKET": "example-bucket",
    "PROJECT_NAME": "example",
    "ENVIRONMENT": "dev",
}


class RunnerCase(unittest.TestCase):
    """Run an untracked runner's ``main`` with a temporary root, the cloud replaced by a stand-in and the launcher replaced by a function that answers each
    command. Without the runner on disk every test is skipped."""

    name = ""

    def setUp(self) -> None:
        private_tempdir(self)
        module = runner(self.name)
        if module is None:
            self.skipTest(f"tests/e2e/{self.name}.py is untracked and not on this disk")
        self.module: Any = module
        scratch = tempfile.TemporaryDirectory(prefix="runner_")
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name).resolve()
        (self.root / "runs").mkdir()
        self.output = io.StringIO()
        self.aws = mock.MagicMock()
        self.aws.answer.side_effect = lambda *arguments, **options: answer_of(self.aws.call(*arguments, **options))
        self.launched: list[tuple[str, list[str], float]] = []
        for patcher in (
            mock.patch.object(run_record, "ROOT", self.root),
            mock.patch.object(self.module, "ROOT", self.root, create=True),
            mock.patch.object(self.module, "run_command", self.launch, create=True),
            mock.patch.object(self.module, "load_configuration", lambda: dict(CONFIGURATION)),
            mock.patch.object(self.module, "Aws", lambda profile, region: self.aws),
            mock.patch.object(self.module, "secrets", SimpleNamespace(token_hex=lambda size: "abcd"), create=True),
            mock.patch.object(sys, "stdout", self.output),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def answer(self, program: str, args: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        raise NotImplementedError

    def launch(self, program: str, args: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        self.launched.append((program, list(args), options["timeout"]))
        return self.answer(program, args, **options)

    def run_main(self, *arguments: str) -> int:
        with mock.patch.object(run_record, "run_command", self.launch), mock.patch.object(sys, "argv", ["runner", *arguments]):
            code: int = self.module.main()
            return code

    def saved(self) -> dict[str, Any]:
        (path,) = (self.root / "runs").glob("*/record.json")
        record: dict[str, Any] = json.loads(path.read_text())
        return record

    def failed(self) -> list[str]:
        return [f"{item['case']}: {item['observed']}" for item in self.saved()["observations"] if not item["passed"]]


def done(code: int = 0, text: str = "") -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(["x"], code, text, "")


# The token of a stood-in run of the minimal form.
RUN_HEX = "abcdef01"
# A run record of the form that the state bootstrap writes: with the token in its name, the proof that the binding is the run's own
# (``data_cache.remove_bound``).
RUN_RECORD = "20260101t0000-abcdef"
# The creation record of a bucket that the run's own create call answered for , as ``state_bootstrap.removal_proven`` asks for it.
CREATED_BY_REPLY = {"bucket_mode": "short_lived", "bucket_creation": "created", "bucket_location": "http://example-bucket-test-1.s3.amazonaws.com/"}
TIMED_OUT = "it timed out: True"
# The second flag of the teardown fixtures' live case, which names what the case does.
LIVE_FLAG = "--run-teardown-destroy-on-the-live-run"


class MinimalRunnerCase(RunnerCase):
    """A runner of the minimal form, with its run's token and its output classes stood in."""

    def setUp(self) -> None:
        super().setUp()
        self.enterContext(mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN_HEX)))
        self.enterContext(listed_classes())

    def minimal_run_of(self, slug: str) -> Any:
        """A started run of the runner ``slug`` under the temporary root, for a case that calls a part of the runner."""
        record = run_minimal.MinimalRecord(feature="f", slug=slug, rerun="r", sources=(Path(str(self.module.__file__)),))
        run = run_minimal.MinimalRun(record, self.root / "runs", token=RUN_HEX)
        run.start()
        return run


def observed(record: Any, expected: str) -> str:
    """The observed text of the last observation whose expectation is ``expected``."""
    return str([item.observed for item in record.observations if item.expected == expected][-1])


class TeardownRunnerTest(MinimalRunnerCase):
    name = "teardown_fixtures"

    def binding(self) -> Path:
        path = self.root / "runs" / f"binding_teardown_local_{RUN_HEX}.json"
        path.write_text(json.dumps({"bucket": "example-bucket-test-1", "run_id": RUN_RECORD}))
        return path

    def answer(self, program: str, args: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        # The create step writes its binding before it creates anything, then passes its deadline.
        if "scripts.infra.state_bootstrap" in args:
            Path(args[args.index("--binding") + 1]).write_text(json.dumps({"bucket": "example-bucket-test-1", "run_id": RUN_RECORD}))
        raise TimeoutExpired(program, options["timeout"])

    def fixture(self, backend: str = "local") -> Any:
        return self.module.Fixture(backend, backend, self.minimal_run_of("teardown_fixtures"), dict(CONFIGURATION))

    def test_a_timeout_saves_a_failure_record_that_names_the_command_and_keeps_the_binding_and_the_bucket(self) -> None:
        binding = self.root / "runs" / f"binding_teardown_local_{RUN_HEX}.json"
        code = self.run_main("local")
        self.assertEqual(1, code)
        self.assertIn(f"the state bootstrap create command: {TIMED_OUT}", self.failed())
        self.assertEqual("fail", self.saved()["outcome"])
        self.assertEqual(run_minimal.LEFT, self.saved()["cleanup"])
        self.assertTrue(binding.is_file(), "the binding that names the bucket stays for the cleanup by hand")
        self.assertEqual([], self.aws.call.mock_calls, "no bucket is removed while a nested child may still run")

    def test_a_fixture_that_stopped_before_its_own_cleanup_keeps_its_binding_and_one_that_finished_it_removes_it(self) -> None:
        for settled in (False, True):
            with self.subTest(settled=settled):
                run = self.minimal_run_of("teardown_fixtures")
                fixture = self.module.Fixture("local", "local", run, dict(CONFIGURATION))
                self.addCleanup(shutil.rmtree, fixture.scratch, ignore_errors=True)
                binding = self.binding()
                fixture.claimed = True
                fixture.settled = settled
                self.assertEqual(settled, fixture.settle())
                self.assertEqual(not settled, binding.is_file())
                self.assertEqual(settled, fixture.clear())
                binding.unlink(missing_ok=True)
                shutil.rmtree(fixture.scratch, ignore_errors=True)
                shutil.rmtree(self.root / "runs" / run.folder.name)

    def test_a_failed_step_that_is_not_a_timeout_keeps_the_binding_too(self) -> None:
        binding = self.root / "runs" / f"binding_teardown_local_{RUN_HEX}.json"
        run = self.minimal_run_of("teardown_fixtures")
        fixtures: list[Any] = []

        def fails_after_its_create(fixture: Any) -> None:
            fixture.claimed = True
            self.binding()
            raise RuntimeError("a step failed")

        with mock.patch.object(self.module.Fixture, "build", fails_after_its_create):
            self.module.run_fixture("local", run, fixtures, dict(CONFIGURATION))
        self.addCleanup(shutil.rmtree, fixtures[0].scratch, ignore_errors=True)
        self.assertFalse(fixtures[0].settle())
        self.assertTrue(binding.is_file())
        self.assertIn("the binding is kept: resources may remain: True", observed(run.record, fixtures[0].settle_expected))

    def test_a_failed_build_settles_its_fixture_only_when_s3_reports_the_unused_bucket_gone(self) -> None:
        for reported_gone in (False, True):
            with self.subTest(reported_gone=reported_gone):
                run = self.minimal_run_of("teardown_fixtures")
                fixture = self.module.Fixture("local", "local", run, dict(CONFIGURATION))
                self.addCleanup(shutil.rmtree, fixture.scratch, ignore_errors=True)
                binding = self.binding()
                binding.write_text(json.dumps({"bucket": "example-bucket-test-1", "run_id": RUN_RECORD, "state_keys": ["state"], **CREATED_BY_REPLY}))
                heads: Any = iter([{}, *([None] if reported_gone else [])])

                def answered(*arguments: str, heads: Any = heads, **options: Any) -> Any:
                    return next(heads, {}) if arguments[1] == "head-bucket" else {}

                self.aws.call.side_effect = answered
                with mock.patch.object(self.module, "GONE_DEADLINE_SECONDS", 0.2), mock.patch.object(self.module.time, "sleep", lambda seconds: None):
                    fixture.remove_unused_bucket()
                self.assertEqual(reported_gone, fixture.settled)
                shutil.rmtree(fixture.scratch, ignore_errors=True)
                shutil.rmtree(self.root / "runs" / run.folder.name)

    def unused_bucket_fixture(self, **binding: Any) -> Any:
        fixture = self.fixture()
        self.addCleanup(shutil.rmtree, fixture.scratch, ignore_errors=True)
        path = self.binding()
        path.write_text(json.dumps({"bucket": "example-bucket-test-1", "run_id": RUN_RECORD, "state_keys": ["state"], **binding}))
        self.aws.call.side_effect = lambda *arguments, **options: {}
        return fixture

    def test_a_bucket_whose_binding_holds_no_identity_from_its_create_reply_is_not_removed_and_the_fixture_is_not_settled(self) -> None:
        created = {"bucket_mode": "short_lived", "bucket_creation": "created"}
        for binding in (created, created | {"bucket_location": "/other-bucket"}, {}):
            with self.subTest(binding=binding):
                fixture = self.unused_bucket_fixture(**binding)
                self.aws.call.reset_mock()
                fixture.remove_unused_bucket()
                self.assertFalse(fixture.settled)
                self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])
                shutil.rmtree(fixture.scratch, ignore_errors=True)

    def test_a_binding_that_says_this_run_created_no_bucket_removes_no_object_and_no_bucket_and_settles_the_fixture(self) -> None:
        fixture = self.unused_bucket_fixture(bucket_creation="none")
        fixture.remove_unused_bucket()
        self.assertTrue(fixture.settled)
        self.assertEqual([], [call for call in self.aws.call.mock_calls if "delete" in str(call)])

    def test_the_removal_of_an_unused_bucket_reads_the_binding_once(self) -> None:
        fixture = self.unused_bucket_fixture(**CREATED_BY_REPLY)
        with (
            mock.patch.object(self.module, "GONE_DEADLINE_SECONDS", 0.2),
            mock.patch.object(self.module.time, "sleep", lambda seconds: None),
            mock.patch.object(Path, "read_text", autospec=True, side_effect=Path.read_text) as reads,
        ):
            fixture.remove_unused_bucket()
        self.assertEqual(1, len([call for call in reads.call_args_list if call.args[0] == fixture.binding_path]))

    def test_a_timeout_of_the_live_run_s_own_case_saves_a_failure_record_and_removes_no_binding(self) -> None:
        live = self.root / "runs" / "run_binding.json"
        live.write_text('{"run_id": "live_run"}')
        code = self.run_main("live", LIVE_FLAG)
        self.assertEqual(1, code)
        self.assertIn(f"the inventory command: {TIMED_OUT}", self.failed())
        self.assertEqual('{"run_id": "live_run"}', live.read_text())
        self.assertEqual(run_minimal.LEFT, self.saved()["cleanup"], "a child of the command may still write into the case's copy, so it stays")
        self.assertEqual(1, len(list((self.root / "runs").glob("live_run-live_*"))))
        self.assertEqual([], self.aws.call.mock_calls)

    def staged_live(self) -> Any:
        """The live case's copy, staged by the runner itself (``stage_live``): its binding holds the run ID of the copy, ``<live run>-live_<token>``."""
        (self.root / "runs" / self.module.LIVE_BINDING).write_text(json.dumps({"run_id": RUN_RECORD}))
        (self.root / "runs" / RUN_RECORD).mkdir()
        run = self.minimal_run_of("teardown_fixtures")
        fixtures: list[Any] = []
        self.addCleanup(lambda: [shutil.rmtree(each.scratch, ignore_errors=True) for each in fixtures])
        fixture = self.module.stage_live(run, fixtures, dict(CONFIGURATION))
        self.assertIsNotNone(fixture)
        self.assertEqual(f"{RUN_RECORD}-live_{RUN_HEX}", json.loads(fixture.binding_path.read_text())["run_id"])
        return fixture

    def test_review_p2_the_live_cases_own_binding_is_removed_by_its_journaled_form(self) -> None:
        """Sol, Dec 16, P2: the live case's binding holds the ``-live_<token>`` run ID, which the bound-file rule refused, so the cleanup left it and failed."""
        fixture = self.staged_live()
        self.assertTrue(fixture.settle_stage())
        self.assertFalse(os.path.lexists(fixture.binding_path))

    def test_review_p2_a_link_at_the_binding_that_the_cleanup_refused_fails_the_read_back(self) -> None:
        """Sol, Dec 16, P2: a dangling link at the binding's name was refused, and the cleanup then read it as gone (``exists`` follows the link)."""
        fixture = self.staged_live()
        fixture.binding_path.unlink()
        fixture.binding_path.symlink_to(self.root / "runs" / "nowhere.json")
        self.assertFalse(fixture.settle_stage())
        self.assertFalse(fixture.clear())
        self.assertTrue(fixture.binding_path.is_symlink())
        local = self.fixture()
        self.addCleanup(shutil.rmtree, local.scratch, ignore_errors=True)
        local.claimed = True
        local.binding_path.symlink_to(self.root / "runs" / "nowhere.json")
        self.assertFalse(local.settle())
        self.assertFalse(local.clear())
        self.assertTrue(local.binding_path.is_symlink())

    def test_a_live_form_binding_of_another_token_or_not_journaled_is_kept(self) -> None:
        fixture = self.staged_live()
        for label, content in (("another token", f"{RUN_RECORD}-live_ffffffff"), ("not the live form", f"{RUN_RECORD}-other_{RUN_HEX}")):
            with self.subTest(label):
                text = json.dumps({"run_id": content})
                with data_cache.open_file(fixture.binding_path, "w") as handle:
                    handle.write(text)
                self.assertFalse(fixture.settle_stage())
                self.assertEqual(text, fixture.binding_path.read_text())
        # The other binding is written beside the run's and then takes its name: made after an unlink it could get the freed inode number and birth time.
        other = fixture.binding_path.with_name("other_binding.json")
        other.write_text(json.dumps({"run_id": f"{RUN_RECORD}-live_{RUN_HEX}"}))
        other.replace(fixture.binding_path)
        self.assertFalse(fixture.settle_stage(), "a binding that the run's journal does not hold is not the run's")
        self.assertTrue(fixture.binding_path.is_file())

    def test_the_outer_deadline_of_the_wrapper_and_teardown_commands_covers_their_own_steps(self) -> None:
        self.binding()
        fixture = self.fixture()
        self.addCleanup(shutil.rmtree, fixture.scratch, ignore_errors=True)
        with mock.patch.object(run_record, "run_command", self.launch), mock.patch.object(self, "answer", lambda *a, **k: done()):
            for module, command in (
                ("scripts.infra.terraform_wrapper", "apply"),
                ("scripts.infra.terraform_wrapper", "plan"),
                ("scripts.infra.teardown", "destroy"),
            ):
                fixture.tool(module, command, "--confirm", "x")
        timeouts = [timeout for _, _, timeout in self.launched]
        self.assertGreater(timeouts[0], 2 * PLAN_TIMEOUT_SECONDS + APPLY_TIMEOUT_SECONDS)
        self.assertGreater(timeouts[1], INIT_TIMEOUT_SECONDS + 4 * PLAN_TIMEOUT_SECONDS)
        self.assertGreater(timeouts[2], 2 * PLAN_TIMEOUT_SECONDS + APPLY_TIMEOUT_SECONDS + 2 * teardown.GONE_DEADLINE_SECONDS)


class IngestionRunnerTest(RunnerCase):
    name = "ingestion_check"

    def setUp(self) -> None:
        super().setUp()
        self.enterContext(mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: "abcd0123")))

    def answer(self, program: str, args: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        if program == "aws" or ("scripts.ingestion.cli" in args and "publish" in args):
            raise TimeoutExpired(program, options["timeout"])
        if "scripts.infra.state_bootstrap" in args:
            Path(args[args.index("--binding") + 1]).write_text(json.dumps({"bucket": "example-bucket-test-1", "status": "verified", **CREATED_BY_REPLY}))
        return done()

    def test_a_publish_timeout_is_a_failed_step_in_the_saved_record_and_the_cleanup_still_runs(self) -> None:
        version = self.module.ObjectVersion("landing/k", "v1", 1, "2026-01-01T00:00:00Z", True, False)
        cleanup = mock.Mock(return_value=("removed", True))
        with (
            mock.patch.object(self.module, "read_sample", lambda scratch: ({"a/1.vital": b"x", "a/2.vital": b"y"}, {"a/3.vital": b"z"})),
            mock.patch.object(self.module, "put_version", lambda *arguments: version),
            mock.patch.object(self.module, "S3Store", mock.MagicMock()),
            mock.patch.object(self.module, "remove_test_bucket", cleanup),
        ):
            code = self.run_main()
        self.assertEqual(1, code)
        (failure,) = self.failed()
        self.assertIn(self.module.PUBLISH_COMMAND, failure)
        cleanup.assert_called_once()
        self.assertEqual(run_minimal.CLEAN, self.saved()["cleanup"])

    def test_a_timeout_of_the_read_of_the_sample_is_a_failed_step_and_no_bucket_is_touched(self) -> None:
        with mock.patch.object(self.module, "remove_test_bucket", mock.Mock(side_effect=AssertionError("no bucket was created"))):
            code = self.run_main()
        self.assertEqual(1, code)
        (failure,) = self.failed()
        self.assertIn(self.module.SAMPLE_COMMAND, failure)
        self.assertEqual(run_minimal.CLEAN, self.saved()["cleanup"])

    def test_no_case_key_or_case_number_of_the_sample_reaches_a_file_of_the_run_or_the_console(self) -> None:
        # Synthetic case numbers: no real case is read.
        paths = ("0007/0007.vital", "0011/0011.vital", "0013/0013.vital")
        version = self.module.ObjectVersion("landing/k", "version-4242", 1, "2026-01-01T00:00:00Z", True, False)
        named = "\n".join(f"{self.module.SOURCE_PREFIX}{path}: duplicate_pairing" for path in paths)

        def answer(program: str, args: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
            if "scripts.infra.state_bootstrap" in args:
                bucket = f"{CONFIGURATION['S3_BUCKET']}-test-abcdef"
                binding = {"bucket": bucket, "status": "verified", "bucket_mode": "short_lived", "bucket_creation": "created", "bucket_location": f"/{bucket}"}
                Path(args[args.index("--binding") + 1]).write_text(json.dumps(binding))
            return done(0, named)

        sample = ({paths[0]: b"x", paths[1]: b"y"}, {paths[2]: b"z"})
        with (
            mock.patch.object(self, "answer", answer),
            mock.patch.object(self.module, "read_sample", lambda scratch: sample),
            mock.patch.object(self.module, "put_version", lambda *arguments: version),
            mock.patch.object(self.module, "S3Store", mock.MagicMock()),
            mock.patch.object(self.module, "remove_test_bucket", mock.Mock(return_value=("removed", True))),
        ):
            self.assertEqual(1, self.run_main())
        written = [path for path in (self.root / "runs").rglob("*") if path.is_file() and path.suffix != ".txt"]
        written += list((self.root / "runs").rglob("log.txt"))
        self.assertTrue(any(path.name == "record.json" for path in written))
        texts = [self.output.getvalue(), *[path.read_text() for path in written]]
        for secret in (*paths, "0007", "0013", "duplicate_pairing: ", "version-4242", "-test-abcdef"):
            self.assertEqual([], [text[:200] for text in texts if secret in text], secret)
        # The registry names the run's own temporary folder and nothing of the sample.
        self.assertEqual(run_minimal.CLEAN, self.saved()["cleanup"])

    def test_a_sample_file_that_is_not_as_pinned_is_refused_with_no_case_number(self) -> None:
        with (
            mock.patch.object(self.module, "timed_command", lambda *arguments, **options: done(1)),
            tempfile.TemporaryDirectory(prefix="sample_") as scratch,
            self.assertRaises(self.module.SampleError) as raised,
        ):
            self.module.read_sample(Path(scratch))
        self.assertNotRegex(str(raised.exception), r"[0-9]")


class EnvironmentPlanRunnerTest(MinimalRunnerCase):
    name = "environment_plan"

    def answer(self, program: str, args: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        if "scripts.infra.state_bootstrap" in args:
            Path(args[args.index("--binding") + 1]).write_text(
                json.dumps({"bucket": "example-bucket-test-1", "status": "verified", "run_id": RUN_RECORD, "state_keys": ["a", "b"]})
            )
            # The create's whole reply, as the command ends it: no product and its success row (rule E9.9 b).
            return subprocess.CompletedProcess(["x"], 0, "", results.line("exited_0"))
        raise TimeoutExpired(program, options["timeout"])

    def test_a_plan_timeout_is_a_failed_step_that_keeps_the_binding_and_removes_no_bucket(self) -> None:
        cleanup = mock.Mock(return_value=("removed", True))
        with mock.patch.object(self.module, "EXPECTED_CREATES", []), mock.patch.object(self.module, "remove_test_bucket", cleanup):
            code = self.run_main()
        self.assertEqual(1, code)
        self.assertIn(f"the saved plan command: {TIMED_OUT}", self.failed())
        self.assertEqual(run_minimal.LEFT, self.saved()["cleanup"])
        cleanup.assert_not_called()
        self.assertEqual(1, len(list((self.root / "runs").glob("binding_environment_plan_*.json"))))
        self.assertGreater(self.launched[-1][2], INIT_TIMEOUT_SECONDS + 4 * PLAN_TIMEOUT_SECONDS)


if __name__ == "__main__":
    unittest.main()

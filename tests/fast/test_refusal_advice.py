"""Every refusal that an operator can act on shows its fixed advice or a closed refusal code, and no value of an input, a reply or a run reaches the screen.

Each case runs the real command entry with one planted marker in the input that the refusal is about, compares the whole error output and checks that the
marker is absent. ``UncodedRaiseTests`` holds each listed class to the rule raise by raise: a raise of a class whose text can hold a value carries a code, and
a raise whose text is fixed advice raises the class's fixed subclass, so a new raise of either kind shows in review.
"""

from __future__ import annotations

import ast
import contextlib
import functools
import importlib
import importlib.util
import io
import json
import sys
import tempfile
import types
import unittest
from collections.abc import Callable, Sequence
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from orchestration.surgical_risk import concurrency
from replay.events.identity import RESERVED_PREFIX, check_run_id, event_id_text, source_event_id
from replay.events.run import Replayer, RunSettings, RunState
from replay.events.schedule import FrozenSchedule, ensure_same_schedule
from replay.events.wire import frame
from replay.service.registry import ADDRESS_TEXT, RegistryClient
from scripts import results
from scripts.evidence import verify as evidence_verify
from scripts.evidence.receipt import receipt_problems
from scripts.infra import host, local_state, storage, teardown, terraform_wrapper
from scripts.infra.host import HostError
from scripts.infra.terraform_wrapper import binding_problems, plan_binding
from scripts.ingestion import record_catalog, record_job, record_load, record_run, table_checks
from scripts.ingestion.notice import FixedTextError, Problem, Refusal, RefusalCoded, describe_error
from scripts.process import CompletedProcess, run_command
from scripts.project_config import ROOT
from scripts.stack import admission, caddy, groups, spark_run
from scripts.stack.caddy import RoutesError
from scripts.stack.group_errors import GroupError
from scripts.stack.groups import ServiceState
from scripts.stack.groups_k3s import LAUNCHER, KubernetesConfig, KubernetesControl
from scripts.stack.limits import load_limits
from scripts.stack.nessie import NessieClient
from scripts.stack.spark_slot import SlotError
from spark import table_checks as table_rules
from tests.fast import test_group_resource as group_resource
from tests.fast.replay_support import FakeClock, MemorySink, MemoryStore, RecordingSource, boundary_plan, boundary_recordings, boundary_schedule, saved_state
from tests.fast.test_groups import GOOD
from tests.fast.test_groups_k3s import Cluster, control
from tests.fast.test_replay_input_topic import LIBRARIES as REPLAY_LIBRARIES
from tests.fast.test_replay_run import run_once
from tests.fast.test_storage_command import ADDRESS, CONFIGURATION, FIRST_VALUE, REAL_EXPECTED_USER, SECOND_VALUE, Gateway, Stand
from tests.fast.test_storage_command import RUN as STORAGE_RUN
from tests.fast.test_teardown_interruptions import RecordingAws
from tests.fast.test_terraform_wrapper import CODE, HEAVY_INPUTS, LIMITS, OTHER_AMI, PINNED_AMI, PLAN, RUN, host_plan, plan_with, write_pin
from tests.slow.test_replay_observe_command import LIBRARIES as SERVICE_LIBRARIES

PLANTED = "planted_marker"
PLANTED_FIGURE = 173
PROJECT_GROUP_NAMES = ("supporting", "ingestion", "batch_records", "batch_bronze", "batch_silver", "batch_gold", "batch_maintenance")
UNKNOWN_GROUP_ADVICE = f"unknown group: the groups of this project are {', '.join(PROJECT_GROUP_NAMES)}"


def group_command(
    arguments: list[str], *, limits: str = GOOD, docker: Callable[..., str] | None = None, deadline: str = "5", **patches: Any
) -> tuple[int, str]:
    """What ``python -m scripts.stack.groups`` exits with and writes to standard error, with ``limits`` as the limits file of its compose folder."""
    with tempfile.TemporaryDirectory(prefix="refusal_groups_") as scratch:
        folder = Path(scratch)
        (folder / "limits.yml").write_text(limits)
        given = [*arguments, "--compose-directory", str(folder), "--project", "stack_project", "--available-mib", "100000", "--deadline-seconds", deadline]
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch("scripts.stack.groups.docker", side_effect=docker or (lambda *_, **__: "")))
            stack.enter_context(mock.patch("scripts.stack.groups_k3s.control_from_environment", return_value=patches.pop("k3s", None)))
            for name, value in patches.items():
                stack.enter_context(mock.patch(f"scripts.stack.groups.{name}", value))
            err = stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            code = groups.main(given)
    return code, err.getvalue()


class GroupRefusalTest(unittest.TestCase):
    """``make group-up`` and ``make group-down``: the refusals that name what to do show it, the others show a code; no typed name is echoed."""

    def test_the_always_on_group_is_refused_with_fixed_advice_that_names_the_always_on_groups(self) -> None:
        self.assertEqual(
            (1, "a group that is always on is never stopped by a group command; the always-on groups are: supporting\n"),
            group_command(["down", "supporting"]),
        )

    def test_an_unknown_group_is_refused_with_the_fixed_project_groups_and_never_a_typed_or_configured_name(self) -> None:
        configured = GOOD.replace("group: batch", f"group: {PLANTED}_configured")
        code, text = group_command(["up", f"{PLANTED}_typed"], limits=configured)
        self.assertEqual(
            (
                1,
                results.line("unknown_group"),
            ),
            (code, text),
        )
        self.assertNotIn(PLANTED, text)

    def test_an_unknown_group_is_refused_by_the_admission_check_with_the_fixed_project_groups(self) -> None:
        with tempfile.TemporaryDirectory(prefix="refusal_admission_") as scratch:
            path = Path(scratch) / "limits.yml"
            path.write_text(GOOD.replace("group: batch", f"group: {PLANTED}_configured"))
            with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
                code = admission.main([f"{PLANTED}_typed", "--limits", str(path), "--available-mib", "100000", "--running", ""])
        self.assertEqual(
            (
                admission.EXIT_REFUSED,
                "",
                results.line("unknown_group"),
            ),
            (code, out.getvalue(), err.getvalue()),
        )

    def test_the_fixed_project_groups_are_the_groups_of_the_tracked_limits_file(self) -> None:
        tracked = {entry.group for entry in load_limits(ROOT / "compose" / "limits.yml").services.values()}
        self.assertEqual(set(PROJECT_GROUP_NAMES), tracked)
        self.assertEqual(PROJECT_GROUP_NAMES, admission.PROJECT_GROUPS)

    def test_a_group_with_k3s_workloads_and_no_control_names_no_configured_group(self) -> None:
        configured = GOOD.replace("group: ingestion", f"group: {PLANTED}")
        self.assertEqual((1, "the group holds k3s workloads and no k3s control is configured\n"), group_command(["up", PLANTED], limits=configured))

    def test_a_k3s_stop_that_no_check_showed_ended_names_no_namespace_and_no_deadline(self) -> None:
        config = KubernetesConfig("https://k3s_api:6443", PLANTED.replace("_", "-"), "airbyte", Path("unused-token"), Path("unused-ca"))
        transport = mock.Mock()
        kubernetes = KubernetesControl(config, transport, clock=mock.Mock(side_effect=[0.0, PLANTED_FIGURE + 1.0]))
        with self.assertRaises(GroupError) as raised:
            kubernetes.stop(["airbyte_cron"], PLANTED_FIGURE)
        shown = describe_error(raised.exception)
        self.assertEqual("no check within the deadline of the stop showed the group stopped", shown)
        transport.request.assert_not_called()

    def test_a_k3s_pod_sweep_that_no_listing_showed_ended_names_no_namespace_and_no_deadline(self) -> None:
        config = KubernetesConfig("https://k3s_api:6443", PLANTED.replace("_", "-"), "airbyte", Path("unused-token"), Path("unused-ca"))
        transport = mock.Mock()
        kubernetes = KubernetesControl(config, transport, clock=mock.Mock(side_effect=[0.0, PLANTED_FIGURE + 1.0]))
        with self.assertRaises(GroupError) as raised:
            kubernetes.remove_finished_job_pods([LAUNCHER], PLANTED_FIGURE)
        self.assertEqual("no listing within the deadline showed that none is left of the finished job pods", describe_error(raised.exception))
        transport.request.assert_not_called()

    def test_make_does_not_echo_the_typed_group(self) -> None:
        for target in ("group-up", "group-down"):
            with self.subTest(target=target):
                result = run_command("make", ["--no-print-directory", target, f"GROUP={PLANTED}", "PYTHON=true"], cwd=ROOT, timeout=60)
                self.assertEqual(0, result.returncode, result.stderr)
                self.assertNotIn(PLANTED, result.stdout + result.stderr)

    def test_a_name_that_is_not_a_group_name_is_refused_with_fixed_advice_and_never_the_typed_name(self) -> None:
        for typed in (f"{PLANTED}-Group", f"../{PLANTED}"):
            with self.subTest(typed=typed):
                code, text = group_command(["down", typed])
                self.assertEqual(
                    (1, "the group name is not valid: it must be lower case letters, digits and underscores, starting with a letter\n"),
                    (code, text),
                )

    def test_a_missing_docker_shows_fixed_advice(self) -> None:
        with mock.patch("scripts.stack.groups.run_command", side_effect=FileNotFoundError(2, PLANTED, PLANTED)):
            code, text = group_command(["up", "batch"], docker=groups.docker)
        self.assertEqual((1, "refused: group error\n"), (code, text))

    def test_a_service_that_stopped_shows_its_code_and_nothing_of_the_container_state(self) -> None:
        stopped = {
            "batch_helper": ServiceState("batch_helper", "exited", "none", 137, True, 4321),
            "batch_worker": ServiceState("batch_worker", "running", "healthy", 0, False, 0),
        }
        # The guard has its own tests; here it started the group's containers, and one of them stopped.
        with mock.patch("scripts.stack.groups.start") as started:
            code, text = group_command(["up", "batch"], read_states=lambda *_, **__: stopped)
        started.assert_called_once()
        self.assertEqual((1, "refused: group service stopped\n"), (code, text))
        self.assertNotIn("4321", text)

    def test_a_group_that_is_not_healthy_by_its_deadline_shows_its_code(self) -> None:
        starting = {name: ServiceState(name, "running", "starting", 0, False, 0) for name in ("batch_helper", "batch_worker")}
        with mock.patch("scripts.stack.groups.time.sleep"):
            code, text = group_command(["up", "batch"], read_states=lambda *_, **__: starting, deadline="0.2")
        self.assertEqual((1, "refused: group not healthy\n"), (code, text))

    def test_a_k3s_pod_that_stays_running_shows_its_code_and_never_the_pod_name(self) -> None:
        cluster = Cluster()
        cluster.job_pod(f"{PLANTED.replace('_', '-')}-pod", "Running")
        kubernetes, _ = control(cluster)
        code, text = group_command(["down", "ingestion"], limits=(ROOT / "compose" / "limits.yml").read_text(), k3s=kubernetes)
        self.assertEqual((1, "refused: k3s still running\n"), (code, text))
        self.assertNotIn(PLANTED.replace("_", "-"), text)

    def test_a_refused_k3s_request_shows_its_code_and_the_fixed_row_of_the_workload_and_never_the_status(self) -> None:
        cluster = Cluster()
        cluster.fail["airbyte-cron/scale"] = 403
        kubernetes, _ = control(cluster)
        code, text = group_command(["down", "ingestion"], limits=(ROOT / "compose" / "limits.yml").read_text(), k3s=kubernetes)
        self.assertEqual((1, "groups: this stop could not confirm the scale to zero of the workload airbyte_cron\nrefused: k3s scale failed\n"), (code, text))


class CodedAdviceExample(RefusalCoded, FixedTextError):
    pass


class DescribeCodedAdviceTest(unittest.TestCase):
    def test_fixed_advice_that_holds_codes_shows_its_text_and_then_its_codes(self) -> None:
        error = CodedAdviceExample("fixed advice").coded(Refusal.PLAN_CODE_DIFFERS, Refusal.PLAN_OTHER_LOCATION)
        self.assertEqual("fixed advice [plan_code_differs, plan_other_location]", describe_error(error))

    def test_fixed_advice_with_no_code_shows_its_text_alone_and_codes_set_by_hand_are_not_shown(self) -> None:
        self.assertEqual("fixed advice", describe_error(CodedAdviceExample("fixed advice")))
        error = CodedAdviceExample("fixed advice")
        error.refusal_codes = (PLANTED,)  # type: ignore[assignment]
        self.assertEqual("fixed advice", describe_error(error))

    def test_a_reason_is_named_only_by_a_member_of_the_closed_list(self) -> None:
        self.assertEqual(Refusal.RECEIPT_ABSENT, Problem(Refusal.RECEIPT_ABSENT, "fixed reason").code)
        for code in (PLANTED, "receipt_absent"):
            with self.subTest(code=code), self.assertRaises(TypeError):
                Problem(code, "fixed reason")  # type: ignore[arg-type]


def limits_command(text: str) -> tuple[int, str]:
    """What ``make group-up GROUP=batch`` shows for a limits file that holds ``text``."""
    return group_command(["up", "batch"], limits=text)


class LimitsRefusalTest(unittest.TestCase):
    """A limits file that the loader refuses: the refusal names the rule and never a key or a text that the file holds."""

    def test_an_entry_with_another_field_names_the_fields_it_must_hold_and_never_the_field_found(self) -> None:
        text = GOOD.replace("    memory_limit_mib: 512\n", f"    memory_limit_mib: 512\n    {PLANTED}_field: 1\n")
        code, shown = limits_command(text)
        self.assertEqual((1, "a service of the limits file: the entry must hold exactly group, memory_limit_mib, runtime\n"), (code, shown))

    def test_a_top_level_key_that_is_not_known_is_never_named(self) -> None:
        code, shown = limits_command(GOOD + f"{PLANTED}_top: 1\n")
        self.assertEqual((1, "the limits file must hold exactly host_reserve_mib, services\n"), (code, shown))

    def test_a_service_name_that_is_not_valid_is_never_named(self) -> None:
        code, shown = limits_command(GOOD.replace("  batch_helper:", f"  {PLANTED.upper()}:"))
        self.assertEqual((1, "a service name must be lower case letters, digits and underscores, starting with a letter\n"), (code, shown))

    def test_a_file_that_is_not_yaml_shows_its_code(self) -> None:
        code, shown = limits_command(f"host_reserve_mib: [{PLANTED}\n")
        self.assertEqual((1, "refused: limits not yaml\n"), (code, shown))


ENV = {"AWS_PROFILE": "example_project_dev", "AWS_REGION": "us-west-2", "ENVIRONMENT": "dev", "S3_BUCKET": "example-project"}


class LauncherFigureRefusalTest(unittest.TestCase):
    """``make host-up CONFIRM=<code>`` and the wrapper's ``plan``: a refusal that compares figures of a plan, the state or the limits shows fixed advice that
    names the run file, and the figures are in that file. A refusal of the saved plan's binding shows its fixed text and its closed code."""

    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(mock.patch.object(terraform_wrapper, "ROOT", self.root))
        self.enterContext(mock.patch.object(host, "ROOT", self.root))
        (self.root / "compose").mkdir()
        (self.root / "compose" / "limits.yml").write_text(LIMITS)
        self.plans = self.root / "runs" / RUN.run_id / "plans"
        self.plans.mkdir(parents=True)
        (self.plans / "apply.tfplan").write_bytes(PLAN)
        (self.plans / "apply_binding.json").write_text(json.dumps(plan_binding(RUN, PLAN, "apply")))
        (self.root / ".tools" / "terraform" / RUN.run_id / "config").mkdir(parents=True)
        self.calls: list[str] = []
        self.plan_text = json.dumps(plan_with(HEAVY_INPUTS, region=RUN.region))
        self.workspace = "default"

        def fake_terraform(run: object, arguments: list[str], timeout: float) -> str:
            self.calls.append(arguments[0])
            if arguments[0] == "workspace":
                return self.workspace
            return "Apply complete!" if arguments[0] == "apply" else self.plan_text

        self.enterContext(mock.patch.object(terraform_wrapper, "bucket_problem", return_value=None))
        self.enterContext(mock.patch.object(terraform_wrapper, "terraform", side_effect=fake_terraform))
        self.enterContext(mock.patch.object(terraform_wrapper, "write_intent"))
        self.enterContext(mock.patch.object(terraform_wrapper, "settle_record", return_value=({}, [])))

    def wrapper(self, *arguments: str, run: Any = RUN) -> tuple[int, str]:
        with (
            mock.patch.object(sys, "argv", ["terraform_wrapper", *arguments]),
            mock.patch.object(terraform_wrapper, "load_configuration", return_value=ENV | {"TAILSCALE_CLIENT_ID": "id", "TAILSCALE_AUDIENCE": "audience"}),
            mock.patch.object(terraform_wrapper, "load_run", return_value=run),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            code = terraform_wrapper.main()
        return code, err.getvalue()

    def kept(self, name: str) -> str:
        return (self.root / "runs" / RUN.run_id / "raw" / name).read_text()

    def assert_kept_refusal(self, shown: tuple[int, str], advice: str, name: str) -> None:
        # The screen shows the advice's row alone; where the figures are kept is no part of it (``held_output.describe``).
        self.assertEqual((1, results.line(results.BY_ADVICE[advice].code)), shown)
        self.assertNotIn(PLANTED, shown[1])
        self.assertIn(PLANTED, self.kept(name))
        self.assertNotIn("apply", self.calls)

    def test_a_plan_made_with_other_limits_names_the_file_of_its_figures(self) -> None:
        self.plan_text = json.dumps(plan_with(HEAVY_INPUTS | {"host_reserve_mib": PLANTED}, region=RUN.region))
        self.assert_kept_refusal(
            self.wrapper("apply", "--confirm", CODE),
            "refused before any change: the limits changed after this plan was saved; save a new plan",
            "stale_limits.txt",
        )

    def test_a_plan_made_for_another_region_names_the_file_of_its_figures(self) -> None:
        self.plan_text = json.dumps(plan_with(HEAVY_INPUTS, region=PLANTED))
        self.assert_kept_refusal(
            self.wrapper("apply", "--confirm", CODE),
            "refused before any change: the plan was made for another region than the run is bound to; save a new plan",
            "plan_region.txt",
        )

    def test_a_host_plan_made_before_the_pin_changed_names_the_file_of_its_figures(self) -> None:
        write_pin(self.root, {"us-west-2": PINNED_AMI})
        self.plan_text = json.dumps(host_plan(f"{OTHER_AMI}-{PLANTED}"))
        self.assert_kept_refusal(
            self.wrapper("apply", "--confirm", CODE),
            "refused before any change: the Ubuntu pin changed after this plan was saved; save a new plan",
            "stale_pin.txt",
        )

    def test_each_refusal_of_the_saved_plan_s_binding_shows_its_fixed_text_and_its_code(self) -> None:
        cases = {
            "wrong code": (("apply", "--confirm", "0" * 12), RUN, "plan_code_differs"),
            "other location": (("apply", "--confirm", CODE), replace(RUN, workspace="other"), "plan_other_location"),
        }
        for label, (arguments, run, code) in cases.items():
            with self.subTest(case=label):
                self.assertEqual((1, results.line(code)), self.wrapper(*arguments, run=run))
        (self.plans / "apply_binding.json").write_text(json.dumps(plan_binding(RUN, PLAN, PLANTED)))
        shown = self.wrapper("apply", "--confirm", CODE)
        self.assertEqual(
            (
                1,
                "refused: plan other action\n",
            ),
            shown,
        )
        self.assertNotIn("apply", self.calls)

    def initialised(self) -> None:
        folder = self.root / ".tools" / "terraform" / RUN.run_id / "config"
        (folder / ".terraform").mkdir(exist_ok=True)
        (folder / ".terraform" / "terraform.tfstate").write_text(json.dumps({"backend": {"type": "local", "config": {"path": RUN.state_keys[0]}}}))
        self.enterContext(mock.patch.object(terraform_wrapper, "prepare_configuration", return_value=folder))

    def test_a_workspace_that_is_not_the_binding_s_names_the_file_of_its_figures(self) -> None:
        self.initialised()
        self.workspace = PLANTED
        self.assert_kept_refusal(
            self.wrapper("plan"),
            "refused before any plan or change: Terraform's backend or workspace is not this run's binding; bind the run again",
            "terraform_location.txt",
        )

    def test_a_plan_that_a_variable_overrode_names_the_file_of_its_figures_and_gets_no_code(self) -> None:
        self.initialised()
        self.plan_text = json.dumps(plan_with(HEAVY_INPUTS | {"spark_limit_mib": PLANTED}, region=RUN.region))
        self.assert_kept_refusal(
            self.wrapper("plan"),
            "no confirmation code: a variable file, a TF_VAR variable or a -var overrode a heavy input; the plan is refused",
            "overridden_inputs.txt",
        )

    def test_a_limits_file_that_the_loader_refuses_shows_the_limits_refusal(self) -> None:
        (self.root / "compose" / "limits.yml").write_text(LIMITS.replace("host_reserve_mib: 4096", f"host_reserve_mib: {PLANTED}"))
        code, shown = self.wrapper("plan")
        self.assertEqual(
            (1, "refused: wrapper error\n"),
            (code, shown),
        )

    def test_a_plan_of_another_action_keeps_the_saved_action_in_the_run_file(self) -> None:
        (self.plans / "apply_binding.json").write_text(json.dumps(plan_binding(RUN, PLAN, PLANTED)))
        code, text = self.wrapper("apply", "--confirm", CODE)
        self.assertEqual((1, results.line("plan_other_action")), (code, text))
        self.assertIn(PLANTED, (self.root / "runs" / RUN.run_id / "raw" / "plan_action.txt").read_text())
        self.assertEqual([], self.calls)


class HostFigureRefusalTest(unittest.TestCase):
    """The deploy's checks of the heavy-job figure: fixed advice on screen, the figures in the run file."""

    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(mock.patch.object(terraform_wrapper, "ROOT", self.root))
        (self.root / "compose").mkdir()
        (self.root / "compose" / "limits.yml").write_text(LIMITS)

    def shown(self, raiser: Callable[[], object]) -> tuple[int, str]:
        with (
            mock.patch.object(sys, "argv", ["host", "stop"]),
            mock.patch.object(host, "load_configuration", return_value=ENV),
            mock.patch.object(host, "Aws"),
            mock.patch.object(host, "host_stop", side_effect=lambda *_: raiser()),
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            code = host.main()
        return code, err.getvalue()

    def kept(self, name: str) -> str:
        return (self.root / "runs" / RUN.run_id / "raw" / name).read_text()

    def test_a_state_figure_that_is_not_a_whole_number_names_the_file_of_the_figure(self) -> None:
        state = {"values": {"outputs": {"heavy_memory_mib": {"value": PLANTED}}}}
        code, text = self.shown(lambda: host.heavy_memory_variables(RUN.run_id, state, 1))
        self.assertEqual(
            (
                1,
                results.line("the_heavy_memory_mib_output_of"),
            ),
            (code, text),
        )
        self.assertIn(PLANTED, self.kept("heavy_memory.txt"))

    def test_a_state_figure_that_is_not_the_planned_one_names_the_file_of_both_figures(self) -> None:
        state = {"values": {"outputs": {"heavy_memory_mib": {"value": 7731}}}}
        code, text = self.shown(lambda: host.heavy_memory_variables(RUN.run_id, state, 1234))
        self.assertEqual(
            (
                1,
                results.line("the_heavy_memory_mib_of_the"),
            ),
            (code, text),
        )
        self.assertNotIn("7731", text)
        self.assertIn("7731", self.kept("heavy_memory.txt"))

    def test_a_deploy_whose_plan_was_made_with_other_limits_names_the_file_of_its_figures(self) -> None:
        plan = plan_with(HEAVY_INPUTS | {"host_reserve_mib": PLANTED})
        code, text = self.shown(lambda: host.require_current_inputs(RUN.run_id, plan))
        self.assertEqual(
            (1, "the limits changed after this plan was saved; save a new plan\n"),
            (code, text),
        )
        self.assertIn(PLANTED, self.kept("stale_limits.txt"))

    def test_a_deploy_whose_limits_file_is_refused_shows_the_limits_refusal(self) -> None:
        (self.root / "compose" / "limits.yml").write_text(LIMITS.replace("host_reserve_mib: 4096", f"host_reserve_mib: {PLANTED}"))
        code, text = self.shown(lambda: host.require_current_inputs(RUN.run_id, plan_with(HEAVY_INPUTS)))
        self.assertEqual(
            (1, "refused: host error\n"),
            (code, text),
        )


TEARDOWN_RUN = replace(RUN, bucket_creation="created", bucket_mode="short_lived", bucket_location="/example-project")
TEARDOWN_SETTINGS = {"S3_BUCKET": "example-project", "ENVIRONMENT": "dev", "AWS_ACCOUNT_ID": "example-account", "AWS_REGION": "us-west-2", "AWS_PROFILE": "p"}
GUARD_ADVICE = "refused before any deletion; its list of reasons is in the run's raw folder as teardown_refusal.txt"


def codes_of(problems: Sequence[Problem]) -> list[str]:
    return [problem.code.value for problem in problems]


class TeardownRefusalTest(unittest.TestCase):
    """``make host-destroy``: each guard's reason carries a closed code, the screen shows fixed advice and the codes, and the reasons with their keys and
    addresses are in the run file that the advice names. The cases of ``tests/e2e/teardown_fixtures.py`` meet these codes on a real bucket."""

    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(mock.patch.object(teardown, "ROOT", self.root))
        self.enterContext(mock.patch.object(terraform_wrapper, "ROOT", self.root))
        folder = self.root / "runs" / TEARDOWN_RUN.run_id
        (folder / "plans").mkdir(parents=True)
        (folder / "teardown").mkdir()
        (folder / "inventory.json").write_text(json.dumps({"created": []}))
        (folder / "plans" / "destroy_binding.json").write_text(json.dumps({"plan_sha256": "0" * 64}))
        (folder / "plans" / "destroy.tfplan").write_bytes(b"plan")
        (folder / "teardown" / "approved_inventory.json").write_text(json.dumps({"application": [], "state_sha256": "0" * 64}))

    def destroy(self, guards: Sequence[Problem]) -> tuple[int, str]:
        aws = RecordingAws([(("s3api", "head-bucket"), {})])
        with (
            mock.patch.object(sys, "argv", ["teardown", "destroy", "--confirm", "code"]),
            mock.patch.object(teardown, "load_configuration", return_value=TEARDOWN_SETTINGS),
            mock.patch.object(teardown, "Aws", return_value=aws),
            mock.patch.object(teardown, "load_run", return_value=TEARDOWN_RUN),
            mock.patch.object(teardown, "bucket_problem", return_value=None),
            mock.patch.object(teardown, "approved_plan_copy", return_value=self.root / "approved.tfplan"),
            mock.patch.object(teardown, "guard_problems", return_value=guards),
            mock.patch.object(teardown, "apply_destroy") as applied,
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            code = teardown.main()
        applied.assert_not_called()
        return code, err.getvalue()

    def test_a_guard_refusal_shows_the_row_of_its_first_code_and_keeps_only_its_codes_in_the_run_file(self) -> None:
        guards = [
            *teardown.bucket_entry_problems("example-project", [{"Key": f"landing/{PLANTED}.txt", "VersionId": "v9"}], []),
            *receipt_problems(None, False, TEARDOWN_RUN, "0" * 64),
        ]
        code, text = self.destroy(guards)
        self.assertEqual((1, "refused: entry not approved\n"), (code, text))
        kept = (self.root / "runs" / TEARDOWN_RUN.run_id / "raw" / "teardown_refusal.txt").read_text()
        self.assertEqual("entry_not_approved\nreceipt_absent\n", kept)

    def test_each_reason_that_the_fixture_runner_plants_has_its_own_code(self) -> None:
        run = TEARDOWN_RUN
        saved = plan_binding(run, PLAN, "destroy")
        signed = json.dumps({"run_id": run.run_id, "commit": run.commit, "manifest_sha256": "1" * 64}).encode()
        inventory = [
            {"address": "aws_iam_role.r", "type": "aws_iam_role", "service_id": "role"},
            {"address": "project bucket", "type": "bucket", "service_id": "example-project"},
        ]
        cases = {
            "absent receipt": (receipt_problems(None, False, run, "1" * 64), ["receipt_absent"]),
            "corrupt receipt": (receipt_problems(b"{not json", True, run, "1" * 64), ["receipt_corrupt"]),
            "receipt signed by another key": (receipt_problems(signed, False, run, "1" * 64), ["receipt_unsigned"]),
            "stale receipt": (receipt_problems(signed, True, run, "2" * 64), ["receipt_stale"]),
            "plan saved for another state location": (binding_problems(replace(run, workspace="other"), saved, PLAN, CODE, "destroy"), ["plan_other_location"]),
            "delete target outside the inventory": (
                teardown.target_problems([("aws_iam_role.x", "aws_iam_role", "other")], inventory, run, []),
                ["target_outside_inventory"],
            ),
            "host that existed before the run": (
                teardown.target_problems(
                    [("aws_instance.h", "aws_instance", "i-1")], [*inventory, {"address": "d", "type": "tailscale_device", "service_id": "x"}], run, ["i-1"]
                ),
                ["target_pre_provisioned"],
            ),
            "bucket this run did not create": (
                teardown.target_problems([], [{**inventory[1], "address": "project bucket", "service_id": "example-projectx"}], run, []),
                ["bucket_not_created"],
            ),
            "approved entry at another environment's state key": (
                teardown.approved_problems({"application": [["example-project", "state/other/terraform.tfstate", "v"]]}, run),
                ["approved_outside_data"],
            ),
            "approved entry in another bucket": (teardown.approved_problems({"application": [["other", "landing/a", "v"]]}, run), ["approved_other_bucket"]),
            "another environment's state in the bucket": (
                teardown.other_entry_problems([{"Key": "state/other/terraform.tfstate", "VersionId": "v"}], run),
                ["entry_outside_data"],
            ),
            "object outside the approved inventory": (
                teardown.bucket_entry_problems("example-project", [{"Key": "landing/fixture/unapproved.txt", "VersionId": "v"}], []),
                ["entry_not_approved"],
            ),
        }
        for label, (problems, wanted) in cases.items():
            with self.subTest(case=label):
                self.assertEqual(wanted, codes_of(problems))

    def test_a_refusal_that_is_fixed_advice_shows_it(self) -> None:
        (self.root / "runs" / TEARDOWN_RUN.run_id / "plans" / "destroy.tfplan").unlink()
        code, text = self.destroy([])
        self.assertEqual((1, "the saved destroy plan is missing: run make teardown-plan\n"), (code, text))


def uncoded_raises(source: str, names: frozenset[str]) -> list[int]:
    """The lines of each ``raise`` of a class in ``names`` that gives the class no code: ``raise Name(...)`` with no ``.coded(...)`` around the call."""
    return sorted(
        node.lineno
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Raise) and isinstance(node.exc, ast.Call) and isinstance(node.exc.func, ast.Name) and node.exc.func.id in names
    )


# Each class whose text can hold a value, with the files that raise it: every raise there carries a code or raises the class's fixed subclass instead.
FIGURES_CLAUSE = "its record of the figures is in the run's raw folder as "


class StorageRefusalTest(Stand):
    """The storage command's refusals: fixed advice on screen; a status, a bucket, a workspace or a path goes to the run file that the advice names."""

    def shown(self, raiser: Callable[[], object]) -> tuple[int, str]:
        with (
            mock.patch.object(sys, "argv", ["storage", "up"]),
            mock.patch.object(storage, "load_configuration", return_value=CONFIGURATION),
            mock.patch.object(storage, "storage_up", side_effect=lambda *_: raiser()),
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            code = storage.main()
        return code, err.getvalue()

    def kept(self, name: str) -> str:
        return (self.folder / "runs" / STORAGE_RUN.run_id / "raw" / name).read_text()

    def credentials(self) -> storage.Credentials:
        return storage.Credentials(FIRST_VALUE, SECOND_VALUE)

    def test_an_openbao_status_goes_to_the_run_file_and_the_advice_names_it(self) -> None:
        cases = {
            "/v1/auth/approle/login": "OpenBao refused the login of the aistor role: the deploy makes the role, so run make host-up first",
            "/v1/secret/data/services/aistor/aistor": (
                "OpenBao holds no project user sign-in for the aistor role: the deploy makes it, so run make host-up first"
            ),
        }
        for path, advice in cases.items():
            with self.subTest(path=path):
                Gateway.statuses = {path: 418}
                code, text = self.shown(lambda: storage.read_credentials(STORAGE_RUN.run_id, ADDRESS))
                self.assertEqual((1, results.line(results.BY_ADVICE[advice].code)), (code, text))
                self.assertIn("HTTP 418", self.kept("storage_openbao.txt"))

    def test_a_versioning_that_is_not_enabled_keeps_the_bucket_and_the_answer_in_the_run_file(self) -> None:
        self.versioning = PLANTED
        bucket = "planted-marker-bucket"
        code, text = self.shown(lambda: storage.check_versioning(STORAGE_RUN.run_id, ADDRESS, bucket, self.credentials()))
        self.assertEqual((1, "the run's bucket does not answer versioning Enabled\n"), (code, text))
        self.assertIn(PLANTED, self.kept("storage_versioning.txt"))
        self.assertIn(bucket, self.kept("storage_versioning.txt"))

    def test_a_failed_versioning_read_names_no_bucket(self) -> None:
        failed = CompletedProcess(["aws"], 255, b"", PLANTED.encode())
        with mock.patch.object(storage, "run_bytes", return_value=failed):
            code, text = self.shown(lambda: storage.check_versioning(STORAGE_RUN.run_id, ADDRESS, "planted-marker-bucket", self.credentials()))
        advice = "the AWS command line could not read the versioning of the run's bucket; are the licence and AIStor in place?\n"
        self.assertEqual((1, advice), (code, text))

    def test_another_workspace_goes_to_the_run_file(self) -> None:
        stand = self.run_command

        def other_workspace(program: str, arguments: list[str], **keywords: Any) -> CompletedProcess[bytes]:
            if "workspace" in arguments:
                return CompletedProcess([program], 0, f"{PLANTED}\n".encode(), b"")
            answer = stand(program, arguments, **keywords)
            return CompletedProcess([program], answer.returncode, answer.stdout.encode(), answer.stderr.encode())

        with mock.patch.object(storage, "run_bytes", side_effect=other_workspace):
            code, text = self.shown(lambda: storage.initialise(STORAGE_RUN, self.credentials()))
        self.assertEqual(
            (1, "refused before any plan or change: Terraform's backend or workspace is not this run's binding; bind the run again\n"), (code, text)
        )
        self.assertIn(PLANTED, self.kept("storage_terraform_location.txt"))

    def test_a_state_that_holds_a_credential_names_no_run_and_no_value(self) -> None:
        state = storage.state_file(STORAGE_RUN)
        state.parent.mkdir(parents=True)
        state.write_text(json.dumps({"password": SECOND_VALUE}))
        code, text = self.shown(lambda: storage.check_state(STORAGE_RUN, self.credentials()))
        self.assertEqual((1, "refused: storage error\n"), (code, text))

    def test_a_state_that_terraform_could_not_save_keeps_its_recovery_advice_in_the_run_file(self) -> None:
        work = storage.configuration_folder(STORAGE_RUN)
        work.mkdir(parents=True)
        (work / "errored.tfstate").write_text("newer state")
        code, text = self.shown(lambda: storage.prepare_configuration(STORAGE_RUN))
        self.assertEqual((1, results.line("refused_before_any_plan_or_change")), (code, text))
        self.assertIn(f"runs/{STORAGE_RUN.run_id}/storage/{local_state.RECOVERY_FOLDER}", self.kept("storage_errored_state.txt"))

    def test_a_host_or_route_error_shows_its_type_name_and_never_its_text(self) -> None:
        with (
            mock.patch.object(sys, "argv", ["storage", "up"]),
            mock.patch.object(storage, "load_configuration", return_value=CONFIGURATION),
            mock.patch.object(storage, "load_run", return_value=STORAGE_RUN),
            mock.patch.object(storage, "host_peer", side_effect=HostError(PLANTED)),
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            code, text = storage.main(), err.getvalue()
        self.assertEqual((1, "refused: storage error\n"), (code, text))
        with mock.patch.object(storage, "load_routes", side_effect=RoutesError(PLANTED)):
            code, text = self.shown(lambda: storage.endpoint(ADDRESS))
        self.assertEqual((1, "refused: storage error\n"), (code, text))

    def test_group_variables_that_cannot_be_read_show_fixed_advice(self) -> None:
        with mock.patch.object(storage, "GROUP_VARIABLES", self.folder / f"{PLANTED}.yml"), mock.patch.object(storage, "expected_user", REAL_EXPECTED_USER):
            code, text = self.shown(storage.expected_user)
        self.assertEqual((1, "the group variables of the playbooks cannot be read\n"), (code, text))


ROUTES_HEAD = "openbao 9441 127.0.0.1:8200 /v1/sys/health\n"


def caddy_render(text: str | None) -> tuple[int, str, str]:
    """What ``python -m scripts.stack.caddy render`` gives for a route list that holds ``text``, or for a path with no file when ``text`` is None."""
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / f"{PLANTED}.txt"
        if text is not None:
            path.write_text(text)
        with (
            mock.patch.object(sys, "argv", ["caddy", "render", str(path)]),
            contextlib.redirect_stdout(io.StringIO()) as out,
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            code = caddy.main()
    return code, out.getvalue(), err.getvalue()


class RoutesRefusalTest(unittest.TestCase):
    """A route list that the renderer refuses: the closed code of the fault on screen, and never a line number, a name, a port or an address of the list."""

    def test_each_fault_of_a_route_list_shows_its_closed_code_and_never_a_value(self) -> None:
        cases = {
            f"{PLANTED} 9442\n": "route_fields",
            "Planted_marker 9442 127.0.0.1:3000 /\n": "route_name",
            f"{PLANTED} 99999 127.0.0.1:3000 /\n": "route_port",
            f"{PLANTED} 9460 127.0.0.1:3000 /\n": "route_port_range",
            f"{PLANTED} 9442 10.0.0.5:3000 /\n": "route_upstream",
            f"{PLANTED} 9442 127.0.0.1:3000 {PLANTED}\n": "route_health_path",
            "openbao 9442 127.0.0.1:3000 /\n": "route_name_twice",
            f"{PLANTED} 9441 127.0.0.1:3000 /\n": "route_port_taken",
            f"{PLANTED} 9440 127.0.0.1:3000 /\n": "route_port_taken",
        }
        for line, code in cases.items():
            with self.subTest(code=code, line=line):
                self.assertEqual((1, "", results.line(code)), caddy_render(ROUTES_HEAD + line))

    def test_an_empty_or_unreadable_list_shows_fixed_advice(self) -> None:
        self.assertEqual((1, "", "the route list holds no route\n"), caddy_render(f"# {PLANTED}\n"))
        self.assertEqual((1, "", "cannot read the routes file\n"), caddy_render(None))


class KafkaRefusalTest(unittest.TestCase):
    """A refusal of the replay's Kafka edges: fixed advice, or a closed code where the text names a topic, and never a topic, a count or a Kafka error name."""

    def setUp(self) -> None:
        stand_ins = {name: mock.MagicMock() for name in REPLAY_LIBRARIES if importlib.util.find_spec(name.split(".")[0]) is None}
        patched = mock.patch.dict(sys.modules, stand_ins)
        patched.start()
        self.addCleanup(patched.stop)
        for name in ("replay.service.kafka_io", "replay.service.wire_codec"):
            sys.modules.pop(name, None)
            self.addCleanup(sys.modules.pop, name, None)
        self.kafka_io = importlib.import_module("replay.service.kafka_io")

    def shown(self, run: Callable[[], object]) -> str:
        try:
            run()
        except Exception as error:  # noqa: BLE001 - the test reads what any refusal shows
            text = describe_error(error)
            self.assertNotIn(PLANTED, text)
            return text
        self.fail("no refusal")

    def planted_error(self) -> SimpleNamespace:
        return SimpleNamespace(name=lambda: PLANTED)

    def sink(self, producer: mock.MagicMock) -> Any:
        with mock.patch.object(self.kafka_io, "Producer", return_value=producer):
            return self.kafka_io.KafkaSink("kafka:9092", mock.MagicMock(), 10)

    def consumer_with(self, listed: object, *, polled: object = None) -> mock.MagicMock:
        consumer = mock.MagicMock()
        consumer.list_topics.return_value.topics = {PLANTED: listed}
        consumer.get_watermark_offsets.return_value = (0, 5)
        consumer.poll.return_value = polled
        return consumer

    def read(self, consumer: mock.MagicMock, deadline_seconds: float = 60.0) -> str:
        with mock.patch.object(self.kafka_io, "Consumer", return_value=consumer):
            return self.shown(lambda: list(self.kafka_io.read_messages("kafka:9092", mock.MagicMock(), [PLANTED], deadline_seconds)))

    def test_a_broker_that_cannot_be_reached_or_a_missing_topic_is_fixed_advice(self) -> None:
        class Unreached(Exception):
            pass

        admin = mock.MagicMock()
        admin.return_value.list_topics.side_effect = Unreached(self.planted_error())
        with mock.patch.object(self.kafka_io, "AdminClient", admin), mock.patch.object(self.kafka_io, "KafkaException", Unreached):
            self.assertEqual("the Kafka broker cannot be reached", self.shown(lambda: self.kafka_io.partition_count("kafka:9092", PLANTED)))
        admin = mock.MagicMock()
        admin.return_value.list_topics.return_value.topics = {}
        with mock.patch.object(self.kafka_io, "AdminClient", admin):
            self.assertEqual("a topic of the replay does not exist on the broker", self.shown(lambda: self.kafka_io.partition_count("kafka:9092", PLANTED)))

    def test_an_input_topic_that_is_not_allowed_is_fixed_advice(self) -> None:
        with mock.patch.object(self.kafka_io, "Producer"):
            shown = self.shown(lambda: self.kafka_io.KafkaSink("kafka:9092", mock.MagicMock(), 10, input_topic=PLANTED))
        self.assertTrue(shown.startswith("the input topic is replay_events or a topic of one run named replay_events_"), shown)

    def test_a_send_or_flush_that_fails_is_fixed_advice_and_a_refused_message_is_a_closed_code(self) -> None:
        producer = mock.MagicMock()
        producer.produce.side_effect = BufferError
        event = SimpleNamespace(kind=next(iter(self.kafka_io.KIND_FORMAT)), room=1, payload={})
        sink = self.sink(producer)
        with mock.patch.object(self.kafka_io.time, "monotonic", side_effect=[0.0, 100.0]):
            self.assertEqual("the producer's queue stayed full for 30 seconds", self.shown(lambda: sink.send(event)))
        producer = mock.MagicMock()
        producer.flush.return_value = 3
        self.assertEqual("some messages were not acknowledged within the flush deadline", self.shown(self.sink(producer).flush))
        producer = mock.MagicMock()
        producer.flush.return_value = 0
        sink = self.sink(producer)
        sink.delivered(self.planted_error(), SimpleNamespace(topic=lambda: PLANTED))
        self.assertEqual("DeliveryError: kafka_refused_messages", self.shown(sink.flush))

    def test_each_failed_read_is_fixed_advice_or_a_closed_code_with_no_topic_and_no_error_name(self) -> None:
        good = SimpleNamespace(error=None, partitions={0: None})
        self.assertEqual(
            "DeliveryError: kafka_topic_metadata_error",
            self.read(self.consumer_with(SimpleNamespace(error=self.planted_error(), partitions={0: None}))),
        )
        self.assertEqual("DeliveryError: kafka_topic_no_partitions", self.read(self.consumer_with(SimpleNamespace(error=None, partitions={}))))
        self.assertEqual(
            "the read of the topics did not reach their end offsets within the read deadline", self.read(self.consumer_with(good), deadline_seconds=-1.0)
        )
        failed = mock.MagicMock()
        failed.error.return_value = self.planted_error()
        self.assertEqual("the read failed: the broker returned an error for a message", self.read(self.consumer_with(good, polled=failed)))
        empty = mock.MagicMock()
        empty.error.return_value = None
        empty.topic.return_value = None
        self.assertEqual("a message has no topic, partition, offset or value", self.read(self.consumer_with(good, polled=empty)))


class ReplayEventRefusalTest(unittest.TestCase):
    """A refusal of the replay's event model: fixed advice, or a closed code where the text holds a value of a saved file or a run, and never that value."""

    def shown(self, run: Callable[[], object]) -> str:
        try:
            run()
        except Exception as error:  # noqa: BLE001 - the test reads what any refusal shows
            text = describe_error(error)
            self.assertNotIn(PLANTED, text)
            return text
        self.fail("no refusal")

    def test_a_plan_or_a_saved_schedule_that_cannot_be_used_is_fixed_advice(self) -> None:
        self.assertEqual("a plan needs at least one room", self.shown(lambda: boundary_plan(rooms=0)))
        self.assertEqual("the window is longer than zero", self.shown(lambda: boundary_plan(window_us=0)))
        saved = json.loads(boundary_schedule().to_json())
        self.assertEqual("the saved schedule is not of this format", self.shown(lambda: FrozenSchedule.from_json(json.dumps({**saved, "format": PLANTED}))))
        edited = {**saved, "stagger_us": saved["stagger_us"] + 1}
        self.assertEqual("the saved schedule does not match its digest: it was edited", self.shown(lambda: FrozenSchedule.from_json(json.dumps(edited))))
        other = boundary_schedule(stagger_us=1)
        self.assertEqual("the schedule differs from the frozen one in: stagger", self.shown(lambda: ensure_same_schedule(boundary_schedule(), other)))

    def test_a_saved_schedule_or_state_of_another_event_list_shows_the_event_list_code_alone(self) -> None:
        saved = json.loads(boundary_schedule().to_json())
        planted = {**saved, "event_list": PLANTED}
        self.assertEqual("ScheduleError: replay_event_list_refused", self.shown(lambda: FrozenSchedule.from_json(json.dumps(planted))))
        _, store, _, replayer = run_once({"rooms": 2, "window_us": 40_000_000})
        replayer.run()
        state = json.loads(saved_state(store).to_json())
        self.assertEqual("ReplayError: replay_event_list_refused", self.shown(lambda: RunState.from_json(json.dumps({**state, "event_list": PLANTED}))))
        self.assertEqual(
            "the saved state file is not a state of this format", self.shown(lambda: RunState.from_json(json.dumps({**state, "finished": PLANTED})))
        )

    def test_a_setting_that_cannot_hold_is_fixed_advice(self) -> None:
        self.assertEqual("the speed must be a finite number from 0.01 to 1,000", self.shown(lambda: RunSettings(speed=float("nan"))))
        self.assertEqual(
            "the checkpoint interval is at least one event and the idle checkpoint is not negative",
            self.shown(lambda: RunSettings(speed=1.0, checkpoint_every=0)),
        )

    def test_a_state_of_another_input_topic_shows_its_closed_code_and_never_a_topic(self) -> None:
        planted_topic = f"replay_events_{PLANTED}"
        store = MemoryStore()
        flag = {"stop": False}
        sink = MemorySink()
        sink.on_send = lambda event: flag.update(stop=len(sink.sent) >= 8)
        options = {"rooms": 2, "window_us": 40_000_000}
        first = RunSettings(speed=1000.0, checkpoint_every=5, idle_checkpoint_us=10**12, input_topic=planted_topic)
        Replayer(boundary_schedule(**options), first, RecordingSource(boundary_recordings()), sink, store, FakeClock(), lambda: flag["stop"]).run()
        second = replace(first, input_topic=f"replay_events_{PLANTED}_other")
        again = Replayer(boundary_schedule(**options), second, RecordingSource(boundary_recordings()), MemorySink(), store, FakeClock())
        self.assertEqual("ReplayError: replay_state_other_topic", self.shown(again.run))

    def test_an_identity_that_is_not_allowed_is_fixed_advice(self) -> None:
        self.assertEqual(
            "a run ID is a name, an underscore and 8 hex digits, then optionally an underscore and an attempt number from 2",
            self.shown(lambda: check_run_id(PLANTED.upper())),
        )
        self.assertEqual(
            "the occurrence of an event ID must not be empty and must not hold the delimiter or a control character",
            self.shown(lambda: event_id_text("run_0123abcd", 0, f"{PLANTED}\n", "track", 0, 0)),
        )
        self.assertEqual(
            f"a source track must not start with {RESERVED_PREFIX!r}: that prefix belongs to the generated markers",
            self.shown(lambda: source_event_id("run_0123abcd", 0, "1.0", f"{RESERVED_PREFIX}{PLANTED}", 0, 0)),
        )


class Answering(RegistryClient):
    """A registry client whose calls take the planted answers in turn: a pair of status and body, or an exception to raise."""

    def __init__(self, *answers: tuple[int, bytes] | BaseException) -> None:
        super().__init__(f"http://{PLANTED}:8080/apis/registry/v3")
        self.answers = list(answers)

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        answer = self.answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return answer


class RegistryRefusalTest(unittest.TestCase):
    """A refusal of the schema registry: fixed advice, or a closed code where the text names a call, a status or a content ID, never a value of an answer."""

    def setUp(self) -> None:
        stand_ins = {name: mock.MagicMock() for name in SERVICE_LIBRARIES if importlib.util.find_spec(name.split(".")[0]) is None}
        patched = mock.patch.dict(sys.modules, stand_ins)
        patched.start()
        self.addCleanup(patched.stop)
        for name in ("replay.service.wire_codec", "replay.service.kafka_io", "replay.service.__main__"):
            sys.modules.pop(name, None)
            self.addCleanup(sys.modules.pop, name, None)
        self.wire_codec = importlib.import_module("replay.service.wire_codec")
        self.service = importlib.import_module("replay.service.__main__")

    def shown(self, run: Callable[[], object]) -> str:
        try:
            run()
        except Exception as error:  # noqa: BLE001 - the test reads what any refusal shows
            text = describe_error(error)
            self.assertNotIn(PLANTED, text)
            return text
        self.fail("no refusal")

    def test_an_address_that_is_not_a_plain_http_url_is_fixed_advice(self) -> None:
        for address in (f"ftp://{PLANTED}/apis/registry/v3", f"http://{PLANTED}:99999/apis/registry/v3"):
            with self.subTest(address=address):
                self.assertEqual(ADDRESS_TEXT, self.shown(functools.partial(RegistryClient, address)))

    def test_a_call_that_fails_shows_its_closed_code_and_never_the_call_the_status_or_the_answer(self) -> None:
        refusal = json.dumps({"name": PLANTED, "title": PLANTED}).encode()
        violation = json.dumps({"name": "RuleViolationException", "title": PLANTED}).encode()
        cases: list[tuple[str, tuple[int, bytes] | BaseException]] = [
            ("RegistryError: registry_no_answer", TimeoutError(PLANTED)),
            ("RegistryError: registry_no_answer", ConnectionRefusedError(PLANTED)),
            ("RegistryError: registry_refused", (500, refusal)),
            ("RegistryRefused: registry_refused", (409, violation)),
            ("RegistryError: registry_answer_unreadable", (200, PLANTED.encode())),
        ]
        for expected, answer in cases:
            with self.subTest(expected=expected, answer=answer):
                client = Answering(answer)
                self.assertEqual(expected, self.shown(functools.partial(client.register, PLANTED, PLANTED, "{}")))

    def test_an_answer_without_a_version_is_fixed_advice_and_a_rule_answer_without_text_is_a_closed_code(self) -> None:
        asked = {"groupId": PLANTED, "artifactId": PLANTED, "artifactType": "AVRO"}
        nameless = json.dumps({"artifact": asked, "version": asked}).encode()
        self.assertEqual("the registry's answer holds no version with a name", self.shown(lambda: Answering((200, nameless)).register(PLANTED, PLANTED, "{}")))
        no_ids = json.dumps({"artifact": asked, "version": asked | {"version": PLANTED}}).encode()
        self.assertEqual(
            "the registry's answer holds no version with a content ID and a global ID",
            self.shown(lambda: Answering((200, no_ids)).register(PLANTED, PLANTED, "{}")),
        )
        self.assertEqual("RegistryError: registry_answer_unreadable", self.shown(Answering((200, b'{"ruleType": "COMPATIBILITY", "config": 1}')).global_rule))

    def test_a_schema_that_cannot_be_fetched_or_read_shows_its_closed_code(self) -> None:
        self.assertEqual("RegistryError: registry_no_answer", self.shown(lambda: Answering(TimeoutError(PLANTED)).schema_by_content_id(7)))
        self.assertEqual("RegistryError: registry_refused", self.shown(lambda: Answering((404, PLANTED.encode())).schema_by_content_id(7)))
        message = frame(7, PLANTED.encode())
        reader = self.wire_codec.Reader(Answering((404, PLANTED.encode())))
        self.assertEqual("RegistryError: registry_schema_unreadable", self.shown(lambda: reader.decode(message)))
        avro = mock.MagicMock()
        avro.schemaless_reader.return_value = PLANTED
        with mock.patch.object(self.wire_codec, "fastavro", avro):
            reader = self.wire_codec.Reader(Answering((200, b"{}")))
            self.assertEqual("RegistryError: registry_message_not_record", self.shown(lambda: reader.decode(message)))

    def test_a_global_rule_other_than_the_required_one_is_fixed_advice_without_the_rule_it_holds(self) -> None:
        registry = mock.MagicMock()
        registry.return_value.global_rule.return_value = PLANTED
        with mock.patch.object(self.service, "RegistryClient", registry):
            shown = self.shown(lambda: self.service.command_formats(SimpleNamespace(registry_url="http://127.0.0.1:1/apis/registry/v3"), SimpleNamespace()))
        self.assertEqual(f"the registry's global compatibility rule is not {self.service.COMPATIBILITY_RULE}: the stack's registry step sets it first", shown)


def load_record_document(**changes: Any) -> dict[str, Any]:
    return {
        "format": table_checks.LOAD_RECORD_FORMAT,
        "branch": "load_run_one",
        "branch_hash": "a" * 64,
        "base_hash": "c" * 64,
        "manifest": {"bucket": "example-bucket", "key": "manifests/probe_set/" + "b" * 64 + ".json", "version_id": "v1", "sha256": "b" * 64},
        "tables": {"clinical_data": 111, "lab_data": 222, "track_list": 333},
        **changes,
    }


class TableChecksRefusalTest(unittest.TestCase):
    """A refusal of the table checks or of their rules: fixed advice that names a step, a field or a table of the fixed list, never a value of a file."""

    def shown(self, run: Callable[[], object]) -> str:
        try:
            run()
        except Exception as error:  # noqa: BLE001 - the test reads what any refusal shows
            text = describe_error(error)
            self.assertNotIn(PLANTED, text)
            return text
        self.fail("no refusal")

    def test_a_plan_that_the_rules_refuse_is_fixed_advice(self) -> None:
        self.assertEqual(
            "the plan must be an object with exactly the fields name, each of its type",
            self.shown(lambda: table_rules.closed(PLANTED, {"name": str}, "the plan")),
        )
        self.assertEqual("the plan is not JSON", self.shown(lambda: table_rules.parse_plan(PLANTED)))
        plan = {"format": table_rules.PLAN_FORMAT, "run_id": "0" * 32, "branch": PLANTED, "branch_hash": "0" * 64, "empty_form": "null", "tables": []}
        self.assertEqual(
            f"the plan must name exactly the {len(table_rules.TABLES)} tables of the list", self.shown(lambda: table_rules.parse_plan(json.dumps(plan)))
        )

    def test_a_job_that_cannot_start_shows_its_closed_code_and_never_the_slot_s_reason(self) -> None:
        with (
            mock.patch.object(table_checks, "run_in_slot", side_effect=SlotError(PLANTED)),
            mock.patch.object(table_checks, "load_limits"),
            mock.patch.object(table_checks, "rendered_environment"),
            mock.patch.object(table_checks, "compose_arguments"),
        ):
            runner = table_checks.compose_runner(mock.MagicMock(), volume=PLANTED, directory=PLANTED, deadline_seconds=1.0, running=lambda _timeout: [])
            self.assertEqual("TableChecksError: table_checks_not_started", self.shown(lambda: runner(Path(PLANTED) / PLANTED)))

    def test_a_load_record_that_cannot_be_used_is_fixed_advice(self) -> None:
        self.assertEqual("a plan object names one field twice", self.shown(lambda: table_checks.parse_load_record(f'{{"{PLANTED}": 1, "{PLANTED}": 2}}')))
        names = ", ".join(spec.name for spec in table_rules.TABLES)
        self.assertEqual(
            f"the load record must give an integer snapshot ID for exactly the tables {names}",
            self.shown(lambda: table_checks.parse_load_record(json.dumps(load_record_document(tables={PLANTED: 1})))),
        )
        with tempfile.TemporaryDirectory() as folder:
            missing = Path(folder) / PLANTED
            self.assertEqual(
                "the release file cannot be used for the track list's pin: FileNotFoundError", self.shown(lambda: table_checks.read_track_pin(missing))
            )

    def test_a_table_missing_from_the_load_branch_is_fixed_advice_with_its_name_from_the_list(self) -> None:
        record = table_checks.parse_load_record(json.dumps(load_record_document()))
        nessie = mock.MagicMock()
        nessie.reference.return_value = SimpleNamespace(kind="BRANCH", hash=record.branch_hash)
        with mock.patch.object(table_checks, "table_snapshot", return_value=None):
            shown = self.shown(lambda: table_checks.confirm_load(nessie, record))
        self.assertEqual(f"the table {next(iter(record.tables))} is not on the load branch at the recorded hash", shown)

    def test_an_empty_form_that_is_not_allowed_is_fixed_advice(self) -> None:
        record = table_checks.parse_load_record(json.dumps(load_record_document()))
        call = mock.MagicMock()
        shown = self.shown(
            lambda: table_checks.run_table_checks(
                store=call, nessie=call, record=record, track_pin=call, staging=Path(PLANTED), run_folder=Path(PLANTED), runner=call, empty_form=PLANTED
            )
        )
        self.assertEqual("the empty form must be one of null, empty", shown)
        call.assert_not_called()

    def test_a_job_that_printed_no_result_shows_fixed_advice_and_keeps_its_code_in_the_run_folder(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            run_folder = Path(folder)
            shown = self.shown(lambda: table_checks.read_result(table_checks.RunnerReply(PLANTED_FIGURE, ""), mock.Mock(), run_folder))
            kept = (run_folder / table_checks.JOB_OUTPUT_FILE).read_text()
        self.assertEqual(f"the table checks job printed no result; its refusal code is in {table_checks.JOB_OUTPUT_FILE} of the run folder", shown)
        self.assertNotIn(str(PLANTED_FIGURE), shown)
        self.assertEqual("job_no_result\n", kept)

    def test_a_moved_base_shows_the_fixed_advice_to_rerun_the_load(self) -> None:
        record = table_checks.parse_load_record(json.dumps(load_record_document()))
        self.assertEqual(STALE_BASE_ADVICE, self.shown(lambda: table_checks.require_base("d" * 64, record)))

    def test_a_pending_merge_record_of_another_load_shows_fixed_advice_and_never_the_branch_the_hashes_or_the_path(self) -> None:
        record = table_checks.parse_load_record(json.dumps(load_record_document()))
        other = table_checks.parse_load_record(json.dumps(load_record_document(branch=f"load_{PLANTED}", branch_hash="e" * 64)))
        with tempfile.TemporaryDirectory(prefix=f"{PLANTED}_state_") as folder:
            state = Path(folder)
            table_checks.write_pending(state, other, 1.0, "0" * 32)
            shown = self.shown(lambda: table_checks.read_pending(state, record))
        self.assertEqual(MERGE_OPEN_OTHER_ADVICE, shown)
        for value in ("e" * 64, record.manifest.sha256):
            self.assertNotIn(value, shown)


STALE_BASE_ADVICE = (
    "the default branch is not at the recorded base head that the load branch was made from, so a merge could carry another change: rerun the load"
)
MERGE_OPEN_ADVICE = (
    "merge_outcome_open: a merge request of this load was sent and the history of main does not hold its merge commit; this step never sends it again. "
    "Check the history of main for a commit whose last three lines name the load branch, its source hash and the manifest's SHA-256 (the load record names "
    "all three). If it is there, run the step again and it writes the receipt. If it is not there and you are sure that no request is still in flight, "
    "remove the pending merge record <manifest SHA-256>.pending.json in the state folder of the table checks: the next run then sends one new request"
)
MERGE_OPEN_OTHER_ADVICE = (
    "merge_outcome_open: the pending merge record of another load of this manifest is in the state folder of the table checks; this run leaves it as it is "
    "and sends nothing"
)


class OpFailure(Exception):
    """Dagster's ``Failure``: the description is what Dagster shows in its interface and its event log."""

    def __init__(self, description: str, **metadata: Any) -> None:
        super().__init__(description)


def table_checks_op() -> Any:
    """The module of the Dagster job of the table checks, built from its source with stand-ins for the parts of Dagster that it uses."""
    dagster = types.ModuleType("dagster")
    dagster.__dict__.update(
        Config=object,
        Definitions=mock.Mock(),
        Failure=OpFailure,
        OpExecutionContext=object,
        in_process_executor=object(),
        job=lambda **_: lambda value: value,
        op=lambda value: value,
    )
    path = ROOT / "orchestration" / "surgical_risk" / "table_checks.py"
    spec = importlib.util.spec_from_file_location("orchestration.surgical_risk.op_under_test", path)
    if spec is None or spec.loader is None:
        raise ImportError(path)
    module = importlib.util.module_from_spec(spec)
    # The job's tags read the limits file of the image at import, which is not on this computer; no tag is read here.
    with mock.patch.dict(sys.modules, {"dagster": dagster}), mock.patch.object(concurrency, "job_tags", return_value={}):
        spec.loader.exec_module(module)
    return module


class DagsterRefusalTest(unittest.TestCase):
    """What a Dagster job shows of a refusal: its failure description, its log and the exception that it raises hold fixed advice or a closed code."""

    def failure(self, checks: Callable[..., object], nessie: Any = None) -> str:
        op = table_checks_op()
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            config = SimpleNamespace(load_record=str(root / "load.json"), results_root=str(root), empty_form="null", deadline_seconds=1)
            context = SimpleNamespace(log=mock.Mock(), run_id="synthetic_run")
            with contextlib.ExitStack() as stack:
                stack.enter_context(mock.patch.dict(op.os.environ, {"NESSIE_URI": f"http://synthetic.invalid/{PLANTED}"}))
                stack.enter_context(mock.patch.object(op, "remove_leftover_staging", return_value=0))
                stack.enter_context(mock.patch.object(op, "current_load_record_text", return_value=json.dumps(load_record_document())))
                stack.enter_context(mock.patch.object(op, "project_store"))
                stack.enter_context(mock.patch.object(op, "settings_from_environment"))
                stack.enter_context(mock.patch.object(op.checks, "compose_runner"))
                stack.enter_context(mock.patch.object(op.checks, "read_track_pin", return_value=table_rules.TrackPin(1, "b" * 64)))
                stack.enter_context(mock.patch.object(op, "NessieClient", return_value=nessie) if nessie else mock.patch.object(op, "NessieClient"))
                stack.enter_context(mock.patch.object(op.checks, "run_table_checks", functools.partial(checks, state_directory=root / "state")))
                with self.assertRaises(OpFailure) as raised:
                    op.table_checks_step(context, config)
            for call in context.log.mock_calls:
                self.assertNotIn(PLANTED, str(call))
        shown = str(raised.exception)
        self.assertNotIn(PLANTED, shown)
        return shown

    def test_a_moved_base_fails_the_op_with_the_fixed_advice_to_rerun_the_load(self) -> None:
        def moved(**kwargs: Any) -> None:
            table_checks.require_base("d" * 64, kwargs["record"])

        self.assertEqual(
            "the default branch is not at the recorded base head that the load branch was made from, so a merge could carry another change: rerun the load",
            self.failure(moved),
        )

    def test_an_open_merge_fails_the_op_with_the_fixed_recovery_steps(self) -> None:
        def pending(**_: Any) -> None:
            raise table_checks.MergeOutcomeOpen(table_checks.MERGE_OPEN_ADVICE)

        self.assertEqual(
            results.line("merge_outcome_open_a_merge_request")[:-1],
            self.failure(pending),
        )

    def test_a_catalog_that_refuses_fails_the_op_with_no_endpoint_path_and_no_status(self) -> None:
        client = NessieClient(f"http://synthetic.invalid/{PLANTED}")
        with mock.patch.object(client, "send", return_value=(503, b"{}")) as transport:
            shown = self.failure(table_checks.run_table_checks, client)
        transport.assert_called_once()
        self.assertEqual("refused: nessie error", shown)

    def test_a_partial_selection_is_refused_with_fixed_advice_that_names_no_step(self) -> None:
        resource = group_resource.GroupResourceTest()
        resource.setUp()
        run = group_resource.Run()
        run.dagster_run.step_keys_to_execute = [PLANTED]
        with self.assertRaises(GroupError) as raised, resource.held(group_resource.cluster_that_is(0), run):
            pass
        self.assertEqual(PARTIAL_SELECTION_ADVICE, describe_error(raised.exception))
        self.assertNotIn(PLANTED, str(raised.exception))

    def test_a_failed_stop_keeps_the_pod_name_out_of_the_job_log_and_the_raised_error(self) -> None:
        resource = group_resource.GroupResourceTest()
        resource.setUp()
        run, cluster, pod = group_resource.Run(), group_resource.cluster_that_is(0), f"{PLANTED.replace('_', '-')}-pod"
        cluster.job_pod(pod, "Running")
        with resource.held(cluster, run) as held, self.assertRaises(group_resource.StopFailure) as raised:
            resource.module.stop_service_group(run, held)
        self.assertEqual("refused: k3s still running", str(raised.exception))
        self.assertNotIn(pod, str(raised.exception))
        self.assertEqual([], [message for message in run.messages if pod in message])
        self.assertEqual([group_resource.GROUP_RECORDED], run.records(), "the job's log holds fixed text; the tags hold the record")


PARTIAL_SELECTION_ADVICE = (
    "refused before the group is touched: this run selects only some steps of its job. A run of a job in a service group runs stop_service_group together "
    "with the job's other steps, because a run stops only what it started and only stop_service_group fails the run when the stop fails. Run the whole job. "
    "If an earlier run left the group up, first stop it with make group-down."
)


def spark_run_command(**patches: Any) -> tuple[int, str, str]:
    """What ``python -m scripts.stack.spark_run table_checks`` exits with and writes, with the stack's settings and limits stood in."""
    with contextlib.ExitStack() as stack:
        for name in ("settings_from_environment", "load_limits", "rendered_environment"):
            stack.enter_context(mock.patch.object(spark_run, name))
        for name, value in patches.items():
            stack.enter_context(mock.patch(name, value))
        out = stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
        err = stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
        code = spark_run.main(["table_checks"], running=lambda _timeout: set())
    return code, out.getvalue(), err.getvalue()


class SparkRunRefusalTest(unittest.TestCase):
    """``python -m scripts.stack.spark_run``: a refusal shows its closed code or fixed advice, never an exit value, a container ID or a service name."""

    def test_a_docker_that_fails_while_the_slot_is_read_shows_the_closed_code(self) -> None:
        failed = CompletedProcess(["docker"], PLANTED_FIGURE, "", "")
        code, out, err = spark_run_command(**{"scripts.stack.spark_slot.run_command": mock.Mock(return_value=failed)})
        self.assertEqual((1, "", "refused: docker failed\n"), (code, out, err))

    def test_a_group_error_shows_its_closed_code_and_never_the_exit_value(self) -> None:
        def refused(*_: Any, **options: Any) -> None:
            groups.docker(["ps"], timeout=2.0, label="listing the containers")

        failed = CompletedProcess(["docker"], PLANTED_FIGURE, "", "")
        code, out, err = spark_run_command(
            **{"scripts.stack.spark_run.run_in_slot": refused, "scripts.stack.groups.run_command": mock.Mock(return_value=failed)}
        )
        self.assertEqual((1, "", "refused: docker failed\n"), (code, out, err))

    def test_a_slot_held_by_a_container_shows_fixed_advice_and_never_its_id(self) -> None:
        held = "f" * 52 + "0123456789ab"
        listing = CompletedProcess(["docker"], 0, f"{held}|running|{PLANTED}\n", "")
        code, out, err = spark_run_command(**{"scripts.stack.spark_slot.run_command": mock.Mock(return_value=listing)})
        self.assertEqual((1, ""), (code, out))
        self.assertNotIn(held, err)
        self.assertNotIn(PLANTED, err)
        self.assertEqual("refused: spark slot busy\n", err)


class EvidenceVerifyRefusalTest(unittest.TestCase):
    """``make evidence-verify``: a refused export shows fixed text and the closed codes of its reasons; the reasons, which name paths, are in a run file."""

    def test_a_manifest_path_that_is_not_plain_is_kept_in_the_run_file_and_never_shown(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            export = root / "runs" / RUN.run_id / "export"
            export.mkdir(parents=True)
            files = [{"path": f"/{PLANTED}", "sha256": "0" * 64}]
            (export / "manifest.json").write_text(json.dumps({"run_id": RUN.run_id, "commit": RUN.commit, "files": files}))
            (export / "evidence.tar.gz").touch()
            key = root / "synthetic-signing-file"
            key.touch()
            with contextlib.ExitStack() as stack:
                stack.enter_context(mock.patch.object(sys, "argv", ["verify"]))
                stack.enter_context(mock.patch.object(evidence_verify, "ROOT", root))
                stack.enter_context(mock.patch.object(evidence_verify, "load_run", return_value=RUN))
                stack.enter_context(mock.patch.object(evidence_verify, "load_configuration", return_value={"EVIDENCE_VERIFIER_KEY": str(key)}))
                sign = stack.enter_context(mock.patch.object(evidence_verify, "run_command"))
                out = stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
                err = stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
                code = evidence_verify.main()
            kept = (root / "runs" / RUN.run_id / "verify_problems.txt").read_text()
        sign.assert_not_called()
        self.assertEqual(
            (1, "", "the export is not verified and no receipt was written; its list of reasons is in the run's folder as verify_problems.txt\n"),
            (code, out.getvalue(), err.getvalue()),
        )
        self.assertEqual("manifest_evidence_missing\nmanifest_path_form\n", kept)


VERIFY_ADVICE = "the export is not verified; its list of reasons is in the run's folder as verify_problems.txt"

PLANTED_BRANCH = f"load_{PLANTED}"
PLANTED_SCRATCH = f"scratch_{PLANTED}"


class LoadRefusalTest(unittest.TestCase):
    """A refusal of the record load: fixed advice that says which branch by its role, never by its name, and never a hash, an exit value or the text of an
    error that it wraps."""

    def shown(self, run: Callable[[], object]) -> str:
        with self.assertRaises(record_load.LoadError) as raised:
            run()
        text = describe_error(raised.exception)
        self.assertNotIn(PLANTED, text)
        self.assertNotIn(str(PLANTED_FIGURE), text)
        return text

    def test_a_leftover_reference_that_is_not_a_branch_is_refused_by_its_role(self) -> None:
        catalog = mock.Mock()
        catalog.reference.return_value = SimpleNamespace(kind="TAG", hash="1" * 64)
        self.assertEqual(
            "a reference of the name of a branch of this run exists and is not a branch: it is refused and not deleted",
            self.shown(lambda: record_load.owned_head(catalog, PLANTED_BRANCH, None)),
        )

    def test_a_leftover_branch_with_no_record_of_this_run_is_refused_by_its_role(self) -> None:
        catalog = mock.Mock()
        catalog.reference.return_value = SimpleNamespace(kind=record_load.BRANCH_KIND, hash="1" * 64)
        self.assertEqual(
            "a branch of the name of a branch of this run exists and this host has no record that this run created it: it is refused and not deleted",
            self.shown(lambda: record_load.owned_head(catalog, PLANTED_BRANCH, None)),
        )

    def test_a_load_branch_that_moved_while_the_job_ran_names_no_branch(self) -> None:
        catalog = mock.Mock()
        catalog.assign_branch.side_effect = record_load.BranchMoved(f"the branch {PLANTED_BRANCH} moved")
        self.assertEqual(
            "the load branch moved while the job ran: it is not assigned, and the job's tables stay on the scratch branch of this run",
            self.shown(lambda: record_load.publish(catalog, PLANTED_BRANCH, "1" * 64, PLANTED_SCRATCH, "2" * 64)),
        )

    def test_a_job_that_ended_with_an_unknown_exit_code_names_no_exit_value(self) -> None:
        job = mock.Mock()
        job.run.return_value = record_load.JobReply(PLANTED_FIGURE, "")
        self.assertEqual(
            "the record job ended with an exit code that names no known end: the load branch is left unmerged and nothing is recorded",
            self.shown(lambda: record_load.run_job(job, PLANTED_BRANCH, "{}")),
        )

    def test_a_head_that_did_not_move_names_no_branch(self) -> None:
        catalog = mock.Mock()
        catalog.head.return_value = "1" * 64
        self.assertEqual(
            "the head of the load branch did not move: the record job wrote nothing",
            self.shown(lambda: record_load.written_snapshots(catalog, PLANTED_BRANCH, "1" * 64, PLANTED, {})),
        )

    def test_a_history_that_cannot_be_read_whole_names_no_branch(self) -> None:
        catalog = record_catalog.NessieCatalog(mock.Mock())
        with mock.patch.object(record_catalog, "HISTORY_LIMIT", 0):
            shown = self.shown(lambda: catalog.written_only_by(PLANTED_BRANCH, "1" * 64, "2" * 64, PLANTED))
        self.assertEqual("cannot establish absence: the history of the branch is longer than the 0 commits that are scanned", shown)

    def test_a_busy_slot_shows_the_slot_s_closed_code_inside_the_load_refusal(self) -> None:
        job = record_job.ComposeRecordJob(mock.Mock(), 1.0, running=lambda _timeout: {"spark_silver", PLANTED})
        self.assertEqual("the record job cannot start: SlotBusy: spark_slot_busy", self.shown(job.require_idle))

    def test_the_record_command_shows_the_fixed_advice(self) -> None:
        catalog = mock.Mock()
        catalog.head.return_value = "1" * 64

        def load(*_: Any) -> None:
            record_load.written_snapshots(catalog, PLANTED_BRANCH, "1" * 64, PLANTED, {})

        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.object(record_run, "settings_from_environment"))
            stack.enter_context(mock.patch.object(record_run, "read_own_file", return_value=b"{}"))
            stack.enter_context(mock.patch.object(record_run, "ManifestRef"))
            stack.enter_context(mock.patch.object(record_run, "run_load", side_effect=load))
            out = stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            err = stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
            code = record_run.main(["load", "--run-id", "example", "--reference", "ignored"], {})
        self.assertEqual((1, "", "the head of the load branch did not move: the record job wrote nothing\n"), (code, out.getvalue(), err.getvalue()))


CODED = {
    "GroupError": ("scripts/stack/groups.py", "scripts/stack/groups_k3s.py", "orchestration/surgical_risk/groups.py"),
    "LimitsError": ("scripts/stack/limits.py",),
    "WrapperError": ("scripts/infra/terraform_wrapper.py",),
    "HostError": ("scripts/infra/host.py",),
    "TeardownRefused": ("scripts/infra/teardown.py",),
    "StorageError": ("scripts/infra/storage.py",),
    "LicenceError": ("scripts/infra/aistor_licence.py",),
    "AdmissionError": ("scripts/stack/admission.py",),
    "RoutesError": ("scripts/stack/caddy.py",),
    "KafkaStartError": ("replay/service/kafka_io.py",),
    "DeliveryError": ("replay/service/kafka_io.py",),
    "ScheduleError": ("replay/events/schedule.py", "replay/service/__main__.py"),
    "ReplayError": ("replay/events/run.py", "replay/service/check.py"),
    "IdentityError": ("replay/events/identity.py",),
    "TableChecksError": ("scripts/ingestion/table_checks.py",),
    "RulesError": ("spark/table_checks.py",),
    "RegistryError": ("replay/service/registry.py", "replay/service/wire_codec.py", "replay/service/__main__.py"),
    "LoadError": ("scripts/ingestion/record_load.py", "scripts/ingestion/record_catalog.py", "scripts/ingestion/record_job.py"),
    "SlotError": ("scripts/stack/spark_slot.py",),
    "SlotBusy": ("scripts/stack/spark_slot.py", "scripts/ingestion/record_job.py"),
}


class UncodedRaiseTests(unittest.TestCase):
    def test_the_scan_finds_a_raise_with_no_code_and_passes_a_coded_raise_and_a_fixed_one(self) -> None:
        source = (
            "def f(x):\n    raise GroupError(f'{x}')\n\n\ndef g(x):\n    raise GroupError(f'{x}').coded(Refusal.A)\n\n\n"
            "def h():\n    raise FixedGroupError('advice')\n"
        )
        self.assertEqual([2], uncoded_raises(source, frozenset({"GroupError"})))

    def test_every_raise_of_a_listed_class_carries_a_code_or_is_fixed_advice(self) -> None:
        found = {f"{name}:{line}" for cls, files in CODED.items() for name in files for line in uncoded_raises((ROOT / name).read_text(), frozenset({cls}))}
        self.assertEqual(set(), found)


if __name__ == "__main__":
    unittest.main()

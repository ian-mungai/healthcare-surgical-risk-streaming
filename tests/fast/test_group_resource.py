"""A job that runs in a service group stops the group in its own last step, so a stop that fails fails the run, and the run's record says what may remain.

Dagster 1.13.31 logs a resource teardown that raises and still ends the run as a success (``job_execution_iterator`` looks at failed steps only), so a stop in
the teardown alone cannot fail a run. The failures listed before the code was written: the stop times out on the pod of a sync and the run ends as a success;
the tags then say nothing is left running, because no workload is ready while the pod runs; the teardown stops a second time, finds nothing ready and writes
over the record of the failed stop; a failed step skips the stop step and nothing stops the group; a group that ran before the job is stopped by it; a new
group job leaves out the stop step; a re-execution from failure runs the stop step alone, takes what the first run left up for a service that ran before it
and ends as a success; a selection of the work step alone ends without the stop step; a run in the always-on group fails because the group command refuses to
stop that group; and the run in the always-on group no longer records what it left running.
Listed on Nov 27 2026, before the code, after a review: a workload that wanted a replica before the run, with none ready, is taken for the run's own, so the
run's stop scales it down, also after the admission check refused the group and nothing was started.
Listed on Dec 2 2026, before the code: a row of the container inspection that ends after the health drops an inherited service from the snapshot, and a read of
the worker answered with another Deployment's zero counters drops the inherited worker, so the run's stop takes either for its own.

Dagster is not installed in the tools environment, so the resource is imported with stand-ins for the names that it takes from Dagster and pydantic. The
resource's own code, the group commands and the k3s control are the tracked ones; only the Kubernetes API and the Docker command are stand-ins.
"""

from __future__ import annotations

import ast
import hashlib
import importlib
import sys
import tempfile
import types
import unittest
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock

from scripts import results
from scripts.held_output import describe
from scripts.ingestion.notice import Refusal, describe_error
from scripts.project_config import ROOT
from scripts.stack.group_errors import FixedGroupError
from scripts.stack.groups import GroupError, GroupWaits, Settings
from scripts.stack.limits import load_limits
from tests.fast.test_groups_k3s import Cluster, control
from tests.fast.whole_reply import reply_row

# The fixed log line that says the run's record of the group is written; the record itself is in the run's tags.
GROUP_RECORDED = "the group's record of what this run stopped and left running is in the run's tags"

CODE_FOLDER = ROOT / "orchestration" / "surgical_risk"
MODULE = "orchestration.surgical_risk.groups"
STOP_STEP = "stop_service_group"
POD = "replication-job-probe-attempt-0"
TAGS = "surgical_risk/group/ingestion"


class ResourceStandIn:
    def __init__(self, **values: Any) -> None:
        for name, value in values.items():
            setattr(self, name, value)


class StopFailure(Exception):
    """Dagster's ``Failure`` for the stop step, with the description that Dagster shows."""

    def __init__(self, description: str = "", **_: Any) -> None:
        super().__init__(description)


def resource_module() -> Any:
    dagster = types.ModuleType("dagster")
    dagster.__dict__.update(
        ConfigurableResource=ResourceStandIn,
        Failure=StopFailure,
        InitResourceContext=object,
        OpExecutionContext=object,
        Nothing=object,
        In=lambda *args, **kwargs: None,
        op=lambda *args, **kwargs: lambda function: function,
    )
    pydantic = types.ModuleType("pydantic")
    pydantic.__dict__.update(PrivateAttr=lambda default=None: default)
    with mock.patch.dict(sys.modules, {"dagster": dagster, "pydantic": pydantic}):
        sys.modules.pop(MODULE, None)
        try:
            return importlib.import_module(MODULE)
        finally:
            sys.modules.pop(MODULE, None)


class Run:
    """The parts of a Dagster context that the resource uses: the run's log and the tags that are added to the run."""

    def __init__(self) -> None:
        self.messages: list[str] = []
        self.errors: list[str] = []
        self.tags: list[dict[str, str]] = []
        self.log = SimpleNamespace(info=self.messages.append, error=self.errors.append)
        self.dagster_run = SimpleNamespace(run_id="run_one", step_keys_to_execute=None, resolved_op_selection=None)
        self.instance = SimpleNamespace(add_run_tags=lambda run_id, tags: self.tags.append(dict(tags)))

    def records(self) -> list[str]:
        return [message for message in self.messages if message == GROUP_RECORDED]

    def table_lines(self) -> list[str | None]:
        """The code of each line of the result table that the run's log holds, in the order of the info lines and then of the error lines."""
        return [code for message in [*self.messages, *self.errors] if (code := results.code_of(message)) is not None]


def supporting_services() -> list[str]:
    return sorted(name for name, entry in load_limits().services.items() if entry.group == "supporting" and entry.runtime == "compose")


def container_id(service: str) -> str:
    """The whole container ID of the one container of ``service``: 64 hex digits, as a whole listing names it."""
    return hashlib.sha256(service.encode()).hexdigest()


class Docker:
    """A stand-in for the Docker command over one container of each service: ``ps`` (a whole listing: each whole ID on its own line, ended by its line
    break), ``inspect`` (each row bound to its listed ID and to the project ``stack_project`` as a regular container) and a Compose ``up``."""

    def __init__(self, states: dict[str, str] | None = None) -> None:
        self.states = states or {}
        self.commands: list[list[str]] = []
        # Where the inspection's reply is cut, as a read that ends early: None for a whole reply.
        self.cut: int | None = None

    def __call__(self, arguments: list[str], **kwargs: Any) -> str:
        self.commands.append(list(arguments))
        if arguments[0] == "ps":
            return "".join(f"{container_id(name)}\n" for name in sorted(self.states))
        if arguments[0] == "inspect":
            rows = [f"{container_id(name)}|stack_project|False|{name}|{state}|healthy|0|false|0\n" for name, state in sorted(self.states.items())]
            return "".join(rows)[: self.cut]
        return ""

    def start(self, run: Any, request: Any, save: Any = None) -> list[str]:
        """The guard's start of a group (scripts/stack/guard/compose_guard.py), which the group command runs in place of its own Compose ``up``."""
        del run, save
        self.commands.append(["up", "--detach", "--no-recreate", "--", *request.services])
        self.states |= dict.fromkeys(request.services, "running")
        return list(request.services)

    def stops(self) -> list[list[str]]:
        return [command for command in self.commands if "stop" in command]


def cluster_that_is(replicas: int) -> Cluster:
    cluster = Cluster()
    for found in cluster.objects.values():
        found.update(desired=replicas, ready=replicas)
    return cluster


class GroupResourceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.module = resource_module()

    @contextmanager
    def held(self, cluster: Cluster, run: Run, group: str = "ingestion", docker: Docker | None = None, folder: Path = ROOT / "compose") -> Iterator[Any]:
        """The resource of a group as a job holds it while its steps run."""
        kubernetes, _ = control(cluster)
        settings = Settings(compose_directory=folder, project="stack_project", available_mib=60000, k3s=kubernetes)
        docker = docker or Docker()
        with (
            mock.patch.object(self.module, "current_settings", return_value=settings),
            mock.patch("scripts.stack.groups.docker", docker),
            mock.patch("scripts.stack.groups.start", docker.start),
        ):
            resource = self.module.GroupResource(group=group, stop_deadline_seconds=5)
            with resource.yield_for_execution(run) as held:
                yield held

    def desired(self, cluster: Cluster) -> set[int]:
        return {found["desired"] for found in cluster.objects.values()}

    def test_the_stop_step_stops_what_the_run_started_and_the_teardown_then_does_nothing_more(self) -> None:
        cluster, run = cluster_that_is(0), Run()
        with self.held(cluster, run) as resource:
            self.assertEqual({1}, self.desired(cluster))
            self.module.stop_service_group(run, resource)
            self.assertEqual({0}, self.desired(cluster))
            calls = len(cluster.calls)
        self.assertEqual(calls, len(cluster.calls))
        self.assertEqual(1, len(run.records()))
        self.assertEqual(1, len(run.tags))
        self.assertEqual("none", run.tags[0][f"{TAGS}/left_running"])
        self.assertIn("airbyte_server", run.tags[0][f"{TAGS}/stopped"])

    def test_a_workload_that_only_had_a_terminating_replica_before_the_run_is_the_runs_own_and_its_stop_returns_it_to_zero(self) -> None:
        """A replica that terminates holds no ready replica and wants none: the workload is not one that ran before the run, so the run that starts it stops
        it again, and the stop waits until no replica terminates."""
        cluster, run = cluster_that_is(0), Run()
        cluster.objects[("deployments", "airbyte-worker")]["terminating"] = 1
        with self.held(cluster, run) as resource:
            self.assertEqual({1}, self.desired(cluster))
            self.module.stop_service_group(run, resource)
        self.assertEqual({0}, self.desired(cluster))
        self.assertEqual("none", run.tags[0][f"{TAGS}/left_running"])
        self.assertIn("airbyte_worker", run.tags[0][f"{TAGS}/stopped"])

    def test_a_pod_that_outlives_the_stop_fails_the_stop_step_by_its_closed_code_and_the_tags_do_not_say_nothing_is_left(self) -> None:
        cluster, run = cluster_that_is(0), Run()
        cluster.job_pod(POD, "Running")
        with self.held(cluster, run) as resource, self.assertRaisesRegex(StopFailure, "^refused: k3s still running$"):
            self.module.stop_service_group(run, resource)
        self.assertEqual(1, len(run.records()), "the teardown writes no second record over the failed stop")
        self.assertEqual([{f"{TAGS}/stopped": "none", f"{TAGS}/left_running": "unknown", f"{TAGS}/not_confirmed": "none"}], run.tags)

    def test_a_tag_storage_error_in_the_cleanup_leaves_as_one_table_line_with_no_text_of_the_error(self) -> None:
        run = Run()
        run.instance.add_run_tags = mock.Mock(side_effect=OSError("synthetic_tag_marker"))
        resource = self.module.GroupResource(group="ingestion")
        with (
            mock.patch.object(self.module, "current_settings"),
            mock.patch.object(self.module, "load_limits", return_value=load_limits()),
            mock.patch.object(self.module, "running_services", return_value=frozenset()),
            mock.patch.object(self.module, "wanted_workloads", return_value=frozenset()),
            mock.patch.object(self.module, "start_group", side_effect=RuntimeError("synthetic start refused")),
            mock.patch.object(self.module, "stop_group", return_value=()),
            self.assertRaises(Exception) as caught,
            resource.yield_for_execution(run),
        ):
            self.fail("the body of a group that did not start ran")
        run.instance.add_run_tags.assert_called_once()
        self.assertNotIn("synthetic_tag_marker", str(caught.exception))
        self.assertIn(str(caught.exception), results.BY_ADVICE)
        self.assertIsNone(caught.exception.__cause__)

    @contextmanager
    def tags_that_fail(self, run: Run, start: object = None, stop: object = None) -> Iterator[Any]:
        """The resource of a group whose tag storage fails, with the start and the stop of the group replaced."""
        run.instance.add_run_tags = mock.Mock(side_effect=OSError("synthetic_tag_marker"))
        resource = self.module.GroupResource(group="ingestion")
        with (
            mock.patch.object(self.module, "current_settings"),
            mock.patch.object(self.module, "load_limits", return_value=load_limits()),
            mock.patch.object(self.module, "running_services", return_value=frozenset()),
            mock.patch.object(self.module, "wanted_workloads", return_value=frozenset()),
            mock.patch.object(self.module, "start_group", side_effect=start),
            mock.patch.object(self.module, "stop_group", side_effect=stop or (lambda *_, **__: ())),
            resource.yield_for_execution(run),
        ):
            yield resource

    def tag_row(self) -> str:
        return describe(OSError("synthetic_tag_marker"))

    def test_a_run_s_log_names_the_record_in_the_tags_only_after_the_tag_write_succeeded(self) -> None:
        """The resource said that the record was in the tags before it wrote them (review half B, M4)."""
        run = Run()
        with self.assertRaises(StopFailure), self.tags_that_fail(run) as resource:
            self.module.stop_service_group(run, resource)
        run.instance.add_run_tags.assert_called_once()
        self.assertEqual([], run.records())

    def test_a_tag_write_that_fails_in_the_stop_step_logs_one_failure_row(self) -> None:
        run = Run()
        with self.assertRaises(StopFailure) as caught, self.tags_that_fail(run) as resource:
            self.module.stop_service_group(run, resource)
        self.assertEqual([results.TABLE[self.tag_row()].advice], run.errors)
        self.assertEqual(run.errors[0], str(caught.exception))
        self.assertEqual((None, None), (caught.exception.__cause__, caught.exception.__context__))

    def test_a_tag_write_that_fails_in_the_teardown_alone_logs_one_failure_row(self) -> None:
        run = Run()
        with self.assertRaises(GroupError) as caught, self.tags_that_fail(run):
            pass
        self.assertEqual([results.TABLE[self.tag_row()].advice], run.errors)
        self.assertEqual(run.errors[0], str(caught.exception))
        self.assertEqual((None, None), (caught.exception.__cause__, caught.exception.__context__))

    def test_a_tag_write_that_fails_after_a_failed_start_adds_no_second_row_and_leaves_the_start_s_failure(self) -> None:
        run = Run()
        waits = GroupWaits(cast(Any, SimpleNamespace(slot_holders=())))
        with self.assertRaises(GroupWaits) as caught, self.tags_that_fail(run, start=waits):
            self.fail("the body of a group that did not start ran")
        run.instance.add_run_tags.assert_called_once()
        self.assertEqual([results.TABLE["groups_waits_memory"].advice], run.errors)
        self.assertEqual(run.errors[0], str(caught.exception))
        self.assertEqual((None, None), (caught.exception.__cause__, caught.exception.__context__))
        self.assertEqual([], run.records())

    def test_a_stop_that_failed_is_the_one_row_when_the_tag_write_fails_after_it(self) -> None:
        run = Run()
        failed = GroupError("synthetic stop failure")
        with self.assertRaises(StopFailure) as caught, self.tags_that_fail(run, stop=failed) as resource:
            self.module.stop_service_group(run, resource)
        self.assertEqual([results.TABLE["group_error"].advice], [str(caught.exception)])
        self.assertEqual([str(caught.exception)], run.errors)

    def test_one_problem_of_the_stop_ends_with_its_own_row_and_two_end_with_the_row_of_an_incomplete_stop(self) -> None:
        """The stop step ended every failed stop with the one row of an incomplete stop, so a run named no cause of it (lead, Dec 8 2026)."""

        def coded(refusal: Refusal) -> GroupError:
            return GroupError("synthetic 4321").coded(refusal)

        still, silent = Refusal.K3S_STILL_RUNNING, Refusal.K3S_NO_ANSWER
        for label, stop, read, row in (
            ("the stop alone failed", coded(still), frozenset(), "k3s_still_running"),
            ("the read after a good stop alone failed", None, coded(silent), "k3s_no_answer"),
            ("the stop and the read after it failed", coded(still), coded(silent), "group_stop_incomplete"),
            ("both failed with the same row", coded(still), coded(still), "group_stop_incomplete"),
        ):
            for in_the_step in (True, False):
                with self.subTest(label, in_the_step=in_the_step):
                    run = Run()
                    resource = self.module.GroupResource(group="ingestion")
                    with (
                        mock.patch.object(self.module, "current_settings"),
                        mock.patch.object(self.module, "load_limits", return_value=load_limits()),
                        mock.patch.object(self.module, "running_services", side_effect=[frozenset(), read]),
                        mock.patch.object(self.module, "wanted_workloads", return_value=frozenset()),
                        mock.patch.object(self.module, "start_group"),
                        mock.patch.object(self.module, "stop_group", side_effect=stop, return_value=()),
                        self.assertRaises(StopFailure if in_the_step else GroupError) as caught,
                        resource.yield_for_execution(run) as held,
                    ):
                        if in_the_step:
                            self.module.stop_service_group(run, held)
                    self.assertEqual(results.TABLE[row].advice, str(caught.exception))
                    self.assertEqual([results.TABLE[row].advice], run.errors)
                    self.assertEqual((None, None), (caught.exception.__cause__, caught.exception.__context__))
                    self.assertEqual(1, len(run.records()))

    def test_an_unexpected_error_of_the_teardown_s_stop_leaves_as_one_row_with_no_text_of_it(self) -> None:
        run = Run()
        with self.assertRaises(GroupError) as caught, self.tags_that_fail(run, stop=KeyError("synthetic_stop_marker")):
            pass
        self.assertEqual([results.TABLE[results.UNEXPECTED].advice], run.errors)
        self.assertEqual(run.errors[0], str(caught.exception))
        self.assertEqual((None, None), (caught.exception.__cause__, caught.exception.__context__))

    def test_a_successful_stop_step_and_a_successful_teardown_log_rows_of_the_table(self) -> None:
        """A successful teardown logged its record line with no row of the table (review half A, M6)."""
        cluster, run = cluster_that_is(0), Run()
        with self.held(cluster, run) as resource:
            self.module.stop_service_group(run, resource)
        self.assertEqual(["groups_record_written", "op_finished"], run.table_lines())
        self.assertEqual(
            "op_finished", reply_row("", "".join(f"{message}\n" for message in run.messages if results.code_of(message)), 0, {"groups_record_written"})
        )
        cluster, run = cluster_that_is(0), Run()
        with self.held(cluster, run):
            pass
        self.assertEqual(["groups_record_written"], run.table_lines())
        self.assertEqual(1, len(run.records()))

    def test_a_group_that_waits_fails_with_the_row_of_what_it_waits_for_as_the_command_does(self) -> None:
        for holders, row in (((), "groups_waits_memory"), (("synthetic_holder",), "groups_waits_slot")):
            with self.subTest(row=row):
                resource = self.module.GroupResource(group="ingestion")
                with (
                    mock.patch.object(self.module, "current_settings"),
                    mock.patch.object(self.module, "load_limits", return_value=load_limits()),
                    mock.patch.object(self.module, "running_services", return_value=frozenset()),
                    mock.patch.object(self.module, "wanted_workloads", return_value=frozenset()),
                    mock.patch.object(self.module, "start_group", side_effect=GroupWaits(cast(Any, SimpleNamespace(slot_holders=holders)))),
                    mock.patch.object(self.module, "stop_group", return_value=()),
                    self.assertRaises(Exception) as caught,
                    resource.yield_for_execution(Run()),
                ):
                    self.fail("the body of a group that waits ran")
                self.assertEqual(results.TABLE[row].advice, str(caught.exception))

    def test_a_stop_that_leaves_a_pod_shows_its_closed_code_and_never_the_pod(self) -> None:
        cluster, run = cluster_that_is(0), Run()
        cluster.job_pod(POD, "Running")
        with self.held(cluster, run) as resource, self.assertRaises(StopFailure) as caught:
            self.module.stop_service_group(run, resource)
        self.assertEqual("refused: k3s still running", str(caught.exception))
        self.assertIsNone(caught.exception.__cause__)

    def test_a_partial_selection_shows_fixed_advice_that_names_no_step_and_the_group_command(self) -> None:
        cluster, run = cluster_that_is(0), Run()
        run.dagster_run.step_keys_to_execute = ["group_probe"]
        with self.assertRaises(GroupError) as caught, self.held(cluster, run):
            self.fail("no step may run")
        self.assertEqual(
            "refused before the group is touched: this run selects only some steps of its job. A run of a job in a service group runs stop_service_group "
            "together with the job's other steps, because a run stops only what it started and only stop_service_group fails the run when the stop fails. "
            "Run the whole job. If an earlier run left the group up, first stop it with make group-down.",
            describe_error(caught.exception),
        )

    def test_a_step_that_fails_before_the_stop_step_leaves_the_stop_to_the_teardown(self) -> None:
        cluster, run = cluster_that_is(0), Run()
        with self.assertRaisesRegex(RuntimeError, "planted"), self.held(cluster, run):
            raise RuntimeError("planted")
        self.assertEqual({0}, self.desired(cluster))
        self.assertEqual("none", run.tags[0][f"{TAGS}/left_running"])

    def test_a_run_that_selects_the_work_steps_or_the_stop_step_alone_is_refused_before_the_group_is_touched(self) -> None:
        both = {"group_probe", "stop_service_group"}
        selections: dict[str, tuple[list[str] | None, set[str] | None]] = {
            "re-execution from the failed stop": (["stop_service_group"], None),
            "the stop step of a run of both ops": (["stop_service_group"], both),
            "the stop op alone": (None, {"stop_service_group"}),
            "the work step alone": (["group_probe"], None),
            "the work op alone": (None, {"group_probe"}),
        }
        for name, (steps, ops) in selections.items():
            cluster, run = cluster_that_is(0), Run()
            cluster.objects[("deployments", "airbyte-server")].update(desired=1, ready=1)
            run.dagster_run.step_keys_to_execute, run.dagster_run.resolved_op_selection = steps, ops
            docker = Docker()
            with self.subTest(selection=name):
                refusal = "refused before the group is touched.*stop_service_group.*make group-down"
                with self.assertRaisesRegex(GroupError, refusal), self.held(cluster, run, docker=docker):
                    self.fail("no step may run")
                self.assertEqual(([], [], []), (cluster.calls, docker.commands, run.tags))

    def test_a_run_that_selects_a_work_step_with_the_stop_step_runs(self) -> None:
        both = ["group_probe", "stop_service_group"]
        for steps, ops in ((both, None), (None, set(both)), (both, set(both))):
            cluster, run = cluster_that_is(0), Run()
            run.dagster_run.step_keys_to_execute, run.dagster_run.resolved_op_selection = steps, ops
            with self.subTest(steps=steps, ops=ops):
                with self.held(cluster, run) as resource:
                    self.module.stop_service_group(run, resource)
                self.assertEqual({0}, self.desired(cluster))

    def test_a_run_in_the_healthy_always_on_group_ends_without_a_stop_and_records_that_nothing_is_left(self) -> None:
        docker = Docker(dict.fromkeys(supporting_services(), "running"))
        run = Run()
        with self.held(cluster_that_is(0), run, group="supporting", docker=docker) as resource:
            self.module.stop_service_group(run, resource)
        self.assertEqual([], docker.stops())
        self.assertEqual(
            [
                {
                    "surgical_risk/group/supporting/stopped": "none",
                    "surgical_risk/group/supporting/left_running": "none",
                    "surgical_risk/group/supporting/not_confirmed": "none",
                }
            ],
            run.tags,
        )

    def test_a_service_that_a_run_in_the_always_on_group_started_stays_up_and_is_recorded(self) -> None:
        docker = Docker(dict.fromkeys(supporting_services(), "running") | {"postgres": "exited"})
        run = Run()
        with self.held(cluster_that_is(0), run, group="supporting", docker=docker) as resource:
            self.module.stop_service_group(run, resource)
        self.assertEqual("running", docker.states["postgres"])
        self.assertEqual([], docker.stops())
        self.assertEqual("postgres", run.tags[0]["surgical_risk/group/supporting/left_running"])

    def waiting_worker(self) -> Cluster:
        """A cluster at zero but for the worker, which wants a replica and has none ready."""
        cluster = cluster_that_is(0)
        cluster.objects[("deployments", "airbyte-worker")].update(desired=1, ready=0)
        return cluster

    def test_a_refused_admission_stops_nothing_that_wanted_a_replica_before_the_run(self) -> None:
        cluster, run = self.waiting_worker(), Run()
        kubernetes, _ = control(cluster)
        settings = Settings(compose_directory=ROOT / "compose", project="stack_project", available_mib=1, k3s=kubernetes)
        with mock.patch.object(self.module, "current_settings", return_value=settings), mock.patch("scripts.stack.groups.docker", Docker()):
            resource = self.module.GroupResource(group="ingestion", wait_seconds=0, stop_deadline_seconds=5)
            with self.assertRaises(GroupWaits) as raised, resource.yield_for_execution(run):
                self.fail("the admission check admitted the group with 1 MiB available")
        self.assertEqual((None, None), (raised.exception.__cause__, raised.exception.__context__))
        # The one fixed text of the failure, logged at error level: the event that a stack runner compares whole (lead rule E6).
        self.assertEqual([results.TABLE["groups_waits_memory"].advice], run.errors)
        self.assertEqual(1, cluster.objects[("deployments", "airbyte-worker")]["desired"])
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])
        self.assertEqual([{f"{TAGS}/stopped": "none", f"{TAGS}/left_running": "none", f"{TAGS}/not_confirmed": "none"}], run.tags)

    def test_a_start_that_failed_with_another_error_logs_its_one_fixed_text_and_chains_nothing(self) -> None:
        cluster, run = cluster_that_is(0), Run()
        with (
            mock.patch.object(self.module, "start_group", side_effect=RuntimeError("synthetic start error with a value 4321")),
            self.assertRaises(GroupError) as raised,
            self.held(cluster, run),
        ):
            self.fail("no step may run after a failed start")
        # The one fixed text of the failure, logged at error level: the event that a stack runner compares whole (lead rule E6).
        self.assertEqual([str(raised.exception)], run.errors)
        self.assertEqual("an unexpected error stopped the command; no detail of it is shown", str(raised.exception))
        self.assertEqual((None, None), (raised.exception.__cause__, raised.exception.__context__))

    def test_fixed_advice_that_was_raised_while_another_error_was_handled_leaves_with_no_chained_error(self) -> None:
        """Fixed advice of the group command leaves as it is, but an error that it was raised beside (its cause, or the error being handled) is not shown."""

        def refuse() -> None:
            raise FixedGroupError("synthetic fixed advice")

        def chained(*_arguments: object, **_options: object) -> None:
            try:
                raise KeyError("synthetic key 4321")
            except KeyError as error:
                raise FixedGroupError("synthetic fixed advice") from error

        def handled(*_arguments: object, **_options: object) -> None:
            try:
                raise KeyError("synthetic key 4321")
            except KeyError:
                refuse()

        for label, start in (("raised from another error", chained), ("raised while another error was handled", handled)):
            with self.subTest(label):
                cluster, run = cluster_that_is(0), Run()
                with (
                    mock.patch.object(self.module, "start_group", side_effect=start),
                    self.assertRaises(FixedGroupError) as raised,
                    self.held(cluster, run),
                ):
                    self.fail("no step may run after a failed start")
                self.assertEqual(["refused: group error"], run.errors)
                self.assertEqual((None, None), (raised.exception.__cause__, raised.exception.__context__))

    def test_a_run_stops_what_it_started_and_leaves_the_replica_that_a_workload_wanted_before_it(self) -> None:
        cluster, run = self.waiting_worker(), Run()
        with self.held(cluster, run) as resource:
            self.module.stop_service_group(run, resource)
        wanted = {name for (_, name), found in cluster.objects.items() if found["desired"]}
        self.assertEqual({"airbyte-worker"}, wanted)

    def test_an_unreadable_row_of_the_snapshot_blocks_the_run_before_anything_is_started_scaled_or_stopped(self) -> None:
        """The snapshot of what ran before the run is all or nothing: a service that is left out of it would be taken for the run's own and stopped."""
        cut = Docker({"probe_worker": "running", "postgres": "running"})
        cut.cut = len("postgres|stack_project|False|postgres|running|healthy|0|false|0\nprobe_worker|stack_project|False|probe_worker|running|healthy")
        swapped = cluster_that_is(0)
        swapped.objects[("deployments", "airbyte-worker")].update(desired=1, ready=1)
        swapped.answered_by = {"airbyte-worker": "airbyte-server"}
        # Each read leaves as fixed text: a container row that is not whole as the group command's own fixed advice, a Kubernetes reply that is not of the
        # object asked for by its closed code alone.
        for label, cluster, docker, shown in (
            ("an inspection row of an inherited service cut after its health", cluster_that_is(0), cut, "reading the containers"),
            (
                "the worker's read answered with another Deployment's zero counters",
                swapped,
                Docker(),
                "^refused: k3s reply refused$",
            ),
        ):
            run = Run()
            worker = cluster.objects[("deployments", "airbyte-worker")]["desired"]
            with self.subTest(label):
                with (
                    self.assertRaisesRegex(GroupError, shown) as raised,
                    self.held(cluster, run, docker=docker),
                ):
                    self.fail("no step may run without a whole snapshot")
                self.assertEqual(1, len(run.errors))
                self.assertRegex(run.errors[0], shown)
                self.assertEqual((None, None), (raised.exception.__cause__, raised.exception.__context__))
                self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])
                self.assertEqual(worker, cluster.objects[("deployments", "airbyte-worker")]["desired"])
                self.assertEqual([], [command for command in docker.commands if "up" in command or "stop" in command])
                self.assertEqual([], run.tags)

    def test_a_refused_stop_names_its_workload_in_the_tags_and_leaves_what_is_left_running_unknown(self) -> None:
        """Round 5, finding 3: the tag of what is left running omitted a workload whose stop the job refused and that still wanted a replica (it was not
        ready, so it did not count as running), and the run stopped only the others and said nothing of it. Now a refused stop makes the tag of what is left
        unknown and names the workload in ``not_confirmed``, which the run leaves running and records as inconclusive."""
        cluster, run = cluster_that_is(0), Run()
        request = cluster.request

        def refusing(method: str, path: str, body: Any = None, *, timeout: float | None = None) -> tuple[int, Any]:
            if method == "PATCH" and "airbyte-worker/scale" in path and body["spec"] == {"replicas": 0}:
                return 403, Cluster.failure(403, "Forbidden", "deployments", "airbyte-worker")
            return request(method, path, body, timeout=timeout)

        cluster.request = refusing  # type: ignore[method-assign]
        with self.held(cluster, run) as resource:
            cluster.objects[("deployments", "airbyte-worker")].update(ready=0)
            with self.assertRaisesRegex(StopFailure, "^refused: k3s scale failed$"):
                self.module.stop_service_group(run, resource)
        self.assertEqual(1, cluster.objects[("deployments", "airbyte-worker")]["desired"], "the refused stop left the worker wanting a replica")
        (tags,) = run.tags
        self.assertEqual("unknown", tags[f"{TAGS}/left_running"])
        self.assertEqual("airbyte_worker", tags[f"{TAGS}/not_confirmed"])

    def test_a_refused_stop_names_its_workload_beside_an_unconfirmed_server_whatever_the_later_reads_show(self) -> None:
        """Round 6, finding 3: with the server already unconfirmed (its reads were stale), the stop of the worker was refused by a 403 that names it, and the
        reads after it were stale zeros: the worker was left out of the tags, so the run did not name it. A refused stop names its workload whatever later
        reads say."""
        cluster, run = cluster_that_is(0), Run()
        cluster.objects[("deployments", "airbyte-server")].update(desired=1, ready=1)
        cluster.stale["airbyte-server"] = [{"desired": 0, "ready": 0}] * 12
        request = cluster.request

        def refusing(method: str, path: str, body: Any = None, *, timeout: float | None = None) -> tuple[int, Any]:
            if method == "PATCH" and "airbyte-worker/scale" in path and body["spec"] == {"replicas": 0}:
                cluster.stale["airbyte-worker"] = [{"desired": 0, "ready": 0}] * 50
                return 403, Cluster.failure(403, "Forbidden", "deployments", "airbyte-worker")
            return request(method, path, body, timeout=timeout)

        cluster.request = refusing  # type: ignore[method-assign]
        with self.assertRaises(GroupError), self.held(cluster, run) as resource:
            self.module.stop_service_group(run, resource)
        (tags,) = run.tags
        self.assertEqual("unknown", tags[f"{TAGS}/left_running"])
        self.assertEqual("airbyte_server,airbyte_worker", tags[f"{TAGS}/not_confirmed"])

    def test_a_stop_whose_writes_are_all_stale_and_whose_reads_are_stale_zeros_is_named_and_never_tagged_as_clean(self) -> None:
        """Round 7, finding 3: the worker's scales to zero were refused as stale (a 409) until the end and every read showed a zero, so the stop ended with
        no refusal of its own and the tags said that nothing was left and nothing unconfirmed. A workload that the stop did not write is refused and named."""
        cluster, run = cluster_that_is(0), Run()
        request = cluster.request

        def stale(method: str, path: str, body: Any = None, *, timeout: float | None = None) -> tuple[int, Any]:
            if method == "PATCH" and "airbyte-worker/scale" in path and body["spec"] == {"replicas": 0}:
                found = cluster.objects[("deployments", "airbyte-worker")]
                found["rv"] += 1
                cluster.stale["airbyte-worker"] = [{"desired": 0, "ready": 0}] * 400
            return request(method, path, body, timeout=timeout)

        cluster.request = stale  # type: ignore[method-assign]
        with self.held(cluster, run) as resource, self.assertRaises(StopFailure):
            self.module.stop_service_group(run, resource)
        (tags,) = run.tags
        self.assertEqual("unknown", tags[f"{TAGS}/left_running"])
        self.assertIn("airbyte_worker", tags[f"{TAGS}/not_confirmed"].split(","))

    def test_a_workload_of_the_runs_own_start_that_every_read_of_the_stop_showed_at_zero_is_named_and_never_tagged_as_clean(self) -> None:
        """The start confirmed that it scaled the worker up from zero, and then every read of it was a stale zero: the stop ended without a failure and did not
        name the worker as stopped, and the tags said that nothing was left and nothing unconfirmed. The worker is named; nothing raises and nothing is sent
        to it a second time."""
        cluster, run = cluster_that_is(0), Run()
        with self.held(cluster, run) as resource:
            cluster.stale["airbyte-worker"] = [{"desired": 0, "ready": 0}] * 400
            self.module.stop_service_group(run, resource)
            calls = len(cluster.calls)
        self.assertEqual(calls, len(cluster.calls), "the teardown sends nothing more")
        (tags,) = run.tags
        self.assertNotIn("airbyte_worker", tags[f"{TAGS}/stopped"].split(","))
        self.assertIn("airbyte_server", tags[f"{TAGS}/stopped"].split(","), "control: the stop credits the workloads that it read")
        self.assertEqual(("none", "airbyte_worker"), (tags[f"{TAGS}/left_running"], tags[f"{TAGS}/not_confirmed"]))

    def test_a_server_that_ran_before_the_job_and_read_at_zero_in_the_snapshot_alone_is_not_stopped_by_the_job(self) -> None:
        """Round 5, finding 6: the job's two reads of what ran before it (``running`` and ``wanted``) were stale and showed an inherited server at zero, so the
        stop of the group took it to zero. The job stops only what its own start confirmed that it scaled up from zero, and the start's own reads saw it."""
        cluster, run = cluster_that_is(0), Run()
        cluster.objects[("deployments", "airbyte-server")].update(desired=1, ready=1)
        cluster.stale["airbyte-server"] = [{"desired": 0, "ready": 0}] * 2
        with self.held(cluster, run) as resource:
            self.module.stop_service_group(run, resource)
        self.assertEqual(1, cluster.objects[("deployments", "airbyte-server")]["desired"], "the server that ran before the job still runs")
        self.assertEqual({0}, {found["desired"] for (_, name), found in cluster.objects.items() if name != "airbyte-server"})
        (tags,) = run.tags
        self.assertNotIn("airbyte_server", tags[f"{TAGS}/stopped"])
        self.assertEqual("none", tags[f"{TAGS}/left_running"])
        self.assertEqual("none", tags[f"{TAGS}/not_confirmed"], "the start saw the server running, so it is not the job's and not unknown")

    def test_a_server_that_only_the_stale_snapshot_shows_running_is_the_jobs_own_and_its_stop_returns_it_to_zero(self) -> None:
        """The job's two reads of what ran before it showed the server at one although it wanted no replica. The job's own start then scaled it up from zero,
        so the job stops it: a snapshot keeps no k3s workload that the start itself scaled."""
        cluster, run = cluster_that_is(0), Run()
        cluster.stale["airbyte-server"] = [{"desired": 1, "ready": 1}] * 2
        with self.held(cluster, run) as resource:
            self.assertEqual({1}, self.desired(cluster))
            self.module.stop_service_group(run, resource)
        self.assertEqual({0}, self.desired(cluster))
        (tags,) = run.tags
        self.assertIn("airbyte_server", tags[f"{TAGS}/stopped"])
        self.assertEqual(("none", "none"), (tags[f"{TAGS}/left_running"], tags[f"{TAGS}/not_confirmed"]))

    def test_a_server_that_ran_before_the_job_and_read_at_zero_in_every_read_is_named_and_not_stopped_by_the_job(self) -> None:
        """Every read before the scale was stale: the server's scale was a write on a stale version, which the API refused (round 6, finding 1), so the job
        cannot confirm that it started the server. The start fails, the job stops the workloads that it did scale, and it names the server and leaves it."""
        cluster, run = cluster_that_is(0), Run()
        cluster.objects[("deployments", "airbyte-server")].update(desired=1, ready=1)
        cluster.stale["airbyte-server"] = [{"desired": 0, "ready": 0}] * 12
        with self.assertRaisesRegex(GroupError, "^refused: k3s scale failed$"), self.held(cluster, run):
            self.fail("the start failed, so no step runs")
        self.assertEqual(1, cluster.objects[("deployments", "airbyte-server")]["desired"], "the server that ran before the job still runs")
        self.assertEqual({0}, {found["desired"] for (_, name), found in cluster.objects.items() if name != "airbyte-server"})
        (tags,) = run.tags
        self.assertNotIn("airbyte_server", tags[f"{TAGS}/stopped"])
        self.assertEqual("none", tags[f"{TAGS}/left_running"])
        self.assertEqual("airbyte_server", tags[f"{TAGS}/not_confirmed"])

    def test_a_scale_that_the_start_could_not_confirm_is_named_and_never_stopped_by_the_job(self) -> None:
        cluster, run = cluster_that_is(0), Run()
        cluster.answers["airbyte-cron/scale"] = (500, {"message": "x"})
        with self.assertRaisesRegex(GroupError, "^refused: k3s scale failed$"), self.held(cluster, run):
            self.fail("the start failed, so no step runs")
        (tags,) = run.tags
        self.assertEqual("airbyte_cron", tags[f"{TAGS}/not_confirmed"])
        self.assertNotIn("airbyte_cron", tags[f"{TAGS}/stopped"])

    def test_a_compose_service_of_the_group_that_ran_before_the_job_is_left_running(self) -> None:
        """No group that a job stops holds a Compose service today, so the group gets one here, in a limits file of this test."""
        cluster, run, docker = cluster_that_is(0), Run(), Docker({"probe_service": "running"})
        with tempfile.TemporaryDirectory() as scratch:
            entry = "  probe_service:\n    runtime: compose\n    group: ingestion\n    memory_limit_mib: 64\n"
            text = (ROOT / "compose" / "limits.yml").read_text()
            (Path(scratch) / "limits.yml").write_text(text.replace("\nservices:\n", f"\nservices:\n{entry}"))
            with self.held(cluster, run, docker=docker, folder=Path(scratch)) as resource:
                self.module.stop_service_group(run, resource)
        self.assertEqual([], docker.stops())
        self.assertEqual({0}, self.desired(cluster))
        self.assertNotIn("probe_service", run.tags[0][f"{TAGS}/stopped"])

    def test_a_group_that_was_up_before_the_job_is_left_running(self) -> None:
        cluster, run = cluster_that_is(1), Run()
        with self.held(cluster, run) as resource:
            self.module.stop_service_group(run, resource)
        self.assertEqual({1}, self.desired(cluster))
        self.assertEqual([{f"{TAGS}/stopped": "none", f"{TAGS}/left_running": "none", f"{TAGS}/not_confirmed": "none"}], run.tags)


def group_jobs() -> dict[str, ast.FunctionDef]:
    """Each ``@job`` function of the code location that names the group resource in its decorator."""
    return {
        node.name: node
        for path in sorted(CODE_FOLDER.glob("*.py"))
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.FunctionDef)
        for decorator in node.decorator_list
        if isinstance(decorator, ast.Call) and getattr(decorator.func, "id", "") == "job" and "GroupResource" in ast.unparse(decorator)
    }


class ServicesReadyTest(unittest.TestCase):
    """The group probe's check: every Compose service of the group runs and is healthy, and every k3s workload of the group is ready, while the step runs."""

    def setUp(self) -> None:
        self.cases = GroupResourceTest()
        self.cases.module = resource_module()

    def ready_in(self, docker: Docker, cluster: Cluster, group: str = "supporting", change: Any = None) -> bool:
        with self.cases.held(cluster, Run(), group=group, docker=docker) as resource:
            if change is not None:
                change()
            return bool(resource.services_ready())

    def test_a_group_whose_services_run_and_are_healthy_is_ready(self) -> None:
        self.assertTrue(self.ready_in(Docker(dict.fromkeys(supporting_services(), "running")), cluster_that_is(0)))

    def test_a_compose_service_that_stopped_while_the_step_runs_is_not_ready(self) -> None:
        docker = Docker(dict.fromkeys(supporting_services(), "running"))
        self.assertFalse(self.ready_in(docker, cluster_that_is(0), change=lambda: docker.states.update({supporting_services()[0]: "exited"})))

    def test_a_k3s_workload_of_the_group_with_no_ready_replica_is_not_ready(self) -> None:
        self.assertTrue(self.ready_in(Docker(), cluster_that_is(0), group="ingestion"))
        cluster = cluster_that_is(0)

        def drop() -> None:
            next(iter(cluster.objects.values())).update(ready=0)

        self.assertFalse(self.ready_in(Docker(), cluster, group="ingestion", change=drop))


class GroupJobWiringTest(unittest.TestCase):
    """Dagster is not installed here, so each job's own statements are read: its whole body is the stop step with its other steps wired before it."""

    def test_no_module_that_defines_a_step_postpones_its_annotations(self) -> None:
        """Dagster 1.13.31 compares the annotation of a step's ``context`` as an object, and refuses to load the code location when it is a string."""
        for path in sorted(CODE_FOLDER.glob("*.py")):
            tree = ast.parse(path.read_text())
            has_step = any(
                getattr(getattr(decorator, "func", decorator), "id", "") == "op"
                for node in ast.walk(tree)
                if isinstance(node, ast.FunctionDef)
                for decorator in node.decorator_list
            )
            postponed = any(
                isinstance(node, ast.ImportFrom) and node.module == "__future__" and "annotations" in {item.name for item in node.names} for node in tree.body
            )
            with self.subTest(module=path.name):
                self.assertFalse(has_step and postponed)

    def test_every_group_job_ends_with_the_stop_step_after_its_other_steps(self) -> None:
        jobs = group_jobs()
        self.assertLessEqual({"group_probe_job"}, set(jobs))
        for name, node in jobs.items():
            with self.subTest(job=name):
                self.assertEqual(1, len(node.body), "one statement, so no step is outside the stop step's inputs")
                call = node.body[0].value if isinstance(node.body[0], ast.Expr) else None
                if not isinstance(call, ast.Call):
                    self.fail("the job's body is not a call of the stop step")
                self.assertEqual(STOP_STEP, getattr(call.func, "id", ""))
                self.assertEqual(["after"], [keyword.arg for keyword in call.keywords])
                self.assertIsInstance(call.keywords[0].value, ast.Call, "the step before it is wired as its input")


if __name__ == "__main__":
    unittest.main()

"""The group commands take their groups from the limits file, name the Compose profile only for a group that has one, refuse what must never be stopped
and report a service's state through a closed list of fields, so a container's own text never reaches a message.

Each case changes one fact of a good setup and expects the result to follow from that fact alone.
"""

from __future__ import annotations

import contextlib
import io
import os
import re
import tempfile
import unittest
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from subprocess import CompletedProcess, TimeoutExpired
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import operator_output, results
from scripts.ingestion.notice import Refusal
from scripts.process import run_command
from scripts.project_config import ROOT
from scripts.reply_reader import Pass, Refused, Verdict, process_reply
from scripts.stack.admission import Decision
from scripts.stack.group_errors import FixedGroupError
from scripts.stack.groups import (
    AISTOR_STATE_NAME,
    ALWAYS_ON_GROUPS,
    COMMAND_SECONDS,
    EXIT_START_REFUSED,
    GROUP_WAITS_ADVICE,
    LICENSED_SERVICES,
    POLL_SECONDS,
    PROJECT_IMAGE_SETTINGS,
    GroupError,
    GroupWaits,
    NoK3sControl,
    ServiceState,
    Settings,
    admit,
    check_stoppable,
    compose_arguments,
    describe_states,
    find_group,
    groups_of,
    main,
    parse_inspect,
    parser,
    profile_of,
    read_states,
    rendered_environment,
    running_services,
    start_compose,
    start_group,
    start_request,
    stop_arguments,
    stop_compose,
    stop_group,
    stop_workloads,
    wait_ready,
    wanted_snapshot,
)
from scripts.stack.groups_k3s import SCALED, START_LIVE, START_SCALES_DOWN, START_UNREAD
from scripts.stack.limits import LIMITS_FILE, load_limits, parse_limits
from scripts.stack.yaml_text import load_yaml
from tests.fast import inherited_workloads
from tests.fast.test_groups_k3s import BODY_TEXT, Cluster, control


def scaled_rows(names: Iterable[str]) -> tuple[str, ...]:
    """The warning rows of a start that names each workload of ``names`` as one that it scaled up from zero."""
    return tuple(f"groups_scaled_from_zero_{name}" for name in sorted(names))


GOOD = """\
host_reserve_mib: 4096
services:
  postgres:
    runtime: compose
    group: supporting
    memory_limit_mib: 1024
  batch_worker:
    runtime: compose
    group: batch
    memory_limit_mib: 2048
  batch_helper:
    runtime: compose
    group: batch
    memory_limit_mib: 512
  airbyte_worker:
    runtime: k3s
    group: ingestion
    memory_limit_mib: 1024
  ingest_gateway:
    runtime: compose
    group: ingestion
    memory_limit_mib: 256
"""


def settings(host_env: Path | None = None) -> Settings:
    return Settings(compose_directory=Path("/stack/compose"), project="stack_project", host_env=host_env)


def guard_that_sends(send: Callable[[list[str]], object]) -> Callable[..., list[str]]:
    """The guard's start of a group (scripts/stack/guard/compose_guard.py) as one Compose ``up`` that ``send`` gets, with the services that it names."""

    def start(_run: object, request: Any, _save: object = None) -> list[str]:
        send(["compose", "up", "--detach", "--no-recreate", *request.services])
        return list(request.services)

    return start


class GroupsTest(unittest.TestCase):
    def test_every_service_of_the_tracked_limits_file_is_in_exactly_one_group_by_its_runtime(self) -> None:
        limits = load_limits(LIMITS_FILE)
        found = groups_of(limits)
        compose = sorted(name for group in found.values() for name in group.compose)
        k3s = sorted(name for group in found.values() for name in group.k3s)
        self.assertEqual(sorted(name for name, entry in limits.services.items() if entry.runtime == "compose"), compose)
        self.assertEqual(sorted(name for name, entry in limits.services.items() if entry.runtime == "k3s"), k3s)

    def test_a_group_holds_its_compose_services_and_its_k3s_workloads_apart_in_name_order(self) -> None:
        group = find_group(parse_limits(GOOD), "batch")
        self.assertEqual(("batch_helper", "batch_worker"), group.compose)
        self.assertEqual((), group.k3s)
        mixed = find_group(parse_limits(GOOD), "ingestion")
        self.assertEqual(("ingest_gateway",), mixed.compose)
        self.assertEqual(("airbyte_worker",), mixed.k3s)

    def test_an_unknown_group_is_refused_with_the_fixed_groups_of_the_project(self) -> None:
        with self.assertRaisesRegex(
            GroupError,
            "^unknown group: the groups of this project are supporting, ingestion, batch_records, batch_bronze, batch_silver, batch_gold, batch_maintenance$",
        ):
            find_group(parse_limits(GOOD), "training")

    def test_a_name_that_is_not_a_group_name_is_refused(self) -> None:
        for name in ("", "Batch", "batch;rm", "../batch", "batch worker"):
            with self.subTest(name=name), self.assertRaisesRegex(GroupError, "^the group name is not valid: it must be lower case letters"):
                find_group(parse_limits(GOOD), name)


class ProfileTest(unittest.TestCase):
    def test_the_always_on_group_has_no_profile_and_every_other_group_is_its_own_profile(self) -> None:
        self.assertEqual(frozenset({"supporting"}), ALWAYS_ON_GROUPS)
        self.assertIsNone(profile_of("supporting"))
        self.assertEqual("batch", profile_of("batch"))

    def test_the_profile_is_named_in_the_command_only_for_a_group_that_has_one(self) -> None:
        self.assertEqual(["--profile", "batch"], compose_arguments(settings(), "batch", "up")[-3:-1])
        self.assertNotIn("--profile", compose_arguments(settings(), "supporting", "up"))

    def test_the_command_names_the_project_and_the_files_and_ends_with_the_given_arguments(self) -> None:
        arguments = compose_arguments(settings(), "batch", "stop", "--timeout", "30", "batch_worker")
        self.assertEqual(
            ["compose", "--project-directory", "/stack/compose", "--file", "/stack/compose/compose.yml", "--project-name", "stack_project"], arguments[:7]
        )
        self.assertEqual(["stop", "--timeout", "30", "batch_worker"], arguments[-4:])

    def test_the_host_settings_file_is_passed_only_when_there_is_one(self) -> None:
        self.assertNotIn("--env-file", compose_arguments(settings(), "batch", "up"))
        arguments = compose_arguments(settings(Path("/stack/compose/host.env")), "batch", "up")
        self.assertEqual(["--env-file", "/stack/compose/host.env"], arguments[arguments.index("--env-file") : arguments.index("--env-file") + 2])


class CommandTest(unittest.TestCase):
    def test_the_start_asks_the_guard_for_the_groups_own_services_with_the_deploy_s_limits(self) -> None:
        """The group command starts no Compose service itself: it hands the guard its group's services, which the guard starts with ``--no-recreate``
        after the same checks as the deploy (scripts/stack/guard/compose_guard.py)."""
        limits = parse_limits(GOOD)
        with mock.patch("scripts.stack.groups.shutil.which", return_value="/synthetic/bin/docker"), mock.patch.dict(os.environ, {}, clear=True):
            request = start_request(settings(), limits, find_group(limits, "batch"), 5)
        self.assertEqual(("group", ("batch_helper", "batch_worker"), "/synthetic/bin/docker"), (request.step, request.services, request.docker))
        self.assertEqual(
            ("unix:///var/run/docker.sock", Path("/stack/compose"), "stack_project"), (request.docker_host, request.compose_directory, request.project)
        )
        self.assertIn("MEM_LIMIT_", request.limits_text)

    def test_the_stop_names_exactly_the_services_it_is_given_and_a_time_to_stop(self) -> None:
        arguments = stop_arguments(settings(), "batch", ["batch_worker"])
        self.assertEqual(["stop", "--timeout", "30", "batch_worker"], arguments[-4:])
        self.assertEqual(["--profile", "batch"], arguments[-6:-4])


class StopTest(unittest.TestCase):
    def test_the_always_on_group_is_never_stopped_by_a_group_command(self) -> None:
        with self.assertRaisesRegex(GroupError, "always on.*supporting"):
            check_stoppable("supporting")

    def test_any_other_group_may_be_stopped(self) -> None:
        check_stoppable("batch")


class SnapshotTest(unittest.TestCase):
    """The list of what wants a replica, which a later stop of the group keeps."""

    def test_without_a_k3s_control_a_group_with_k3s_workloads_gets_no_list_and_never_an_empty_one(self) -> None:
        with self.assertRaisesRegex(NoK3sControl, "^the group holds k3s workloads and no k3s control is configured$"):
            wanted_snapshot(settings(), parse_limits(GOOD), "ingestion")

    def test_with_a_k3s_control_the_list_holds_each_workload_that_wants_a_replica_ready_or_not(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.objects[("deployments", "airbyte-worker")].update(desired=1, ready=0)
        held = replace(settings(), k3s=control(cluster)[0])
        self.assertEqual(frozenset({"airbyte_worker"}), wanted_snapshot(held, parse_limits(GOOD), "ingestion"))

    def test_a_group_with_no_k3s_workload_needs_no_control(self) -> None:
        self.assertEqual(frozenset(), wanted_snapshot(settings(), parse_limits(GOOD), "batch"))


HOST_ENV = Path("/stack/compose/host.env")


def interpolated(text: str, environment: Mapping[str, str]) -> str:
    """``text`` with each required variable (``${NAME:?message}``) as Compose reads it from its environment; ``KeyError`` for one that is not there."""
    return re.sub(r"\$\{([A-Z_]+):\?[^}]*\}", lambda found: environment[found.group(1)], text)


PLANTED = {name: "planted/shell_value@sha256:" + "f" * 64 for name in sorted(PROJECT_IMAGE_SETTINGS)}


class ProjectImageSettingTest(unittest.TestCase):
    """The digests of the project images come from the rendered host settings file only: a shell variable of the same name would win in interpolation. In the
    code location's container no such file is there and the environment is the host settings, so there the digests come from it."""

    def test_the_three_project_image_settings_are_the_ones_that_the_pin_list_names(self) -> None:
        self.assertEqual({"IMAGE_DAGSTER", "IMAGE_REPLAY", "IMAGE_SPARK"}, PROJECT_IMAGE_SETTINGS)

    def test_a_shell_variable_of_a_project_image_setting_is_not_in_the_environment_of_a_compose_command_and_the_other_variables_stay(self) -> None:
        with mock.patch.dict(os.environ, PLANTED | {"KEEP_THIS_ONE": "yes", "IMAGE_UNRELATED": "kept"}):
            found = rendered_environment(settings(HOST_ENV), load_limits(LIMITS_FILE))
        self.assertEqual([], [name for name in PLANTED if name in found])
        self.assertEqual(("yes", "kept"), (found["KEEP_THIS_ONE"], found["IMAGE_UNRELATED"]))
        self.assertTrue(any(name.startswith("MEM_LIMIT_") for name in found), "the memory limits of the limits file are still there")

    def test_with_no_host_settings_file_the_project_image_settings_pass_unchanged(self) -> None:
        with mock.patch.dict(os.environ, PLANTED | {"KEEP_THIS_ONE": "yes"}):
            found = rendered_environment(settings(), load_limits(LIMITS_FILE))
        self.assertEqual(PLANTED | {"KEEP_THIS_ONE": "yes"}, {name: found.get(name) for name in (*PLANTED, "KEEP_THIS_ONE")})

    def test_the_image_of_a_group_s_service_is_the_pin_of_the_environment_where_no_host_settings_file_is(self) -> None:
        """A command in the code location's container stops a group: Compose reads the service's image from the environment that the stop sends. The start runs
        Compose through the guard, which reads the pins from the host settings file alone."""
        pin = "account/repository@sha256:" + "a" * 64
        with mock.patch.dict(os.environ, {"IMAGE_REPLAY": pin}):
            in_the_container, with_a_file = self.sent(None), self.sent(HOST_ENV)
        compose: Any = load_yaml((ROOT / "compose" / "services" / "replay.yml").read_text())
        image = str(compose["services"]["replay"]["image"])
        self.assertEqual(pin, interpolated(image, in_the_container))
        with self.assertRaises(KeyError):
            interpolated(image, with_a_file)

    def sent(self, host_env: Path | None) -> dict[str, str]:
        """The environment that the stop of a group sends to ``docker``, after a start that sent nothing there: the start runs Compose only through the guard,
        whose every call has an empty environment (lead rule S4(3)): no shell variable, of a project image setting or any other, reaches it."""
        limits = parse_limits(GOOD)
        group = find_group(limits, "batch")
        states = {name: ServiceState(name, "running", "healthy", 0, False, 0) for name in group.compose}
        stopped = {name: ServiceState(name, "exited", "none", 0, False, 0) for name in group.compose}
        with (
            mock.patch("scripts.stack.groups.docker", return_value="") as docker,
            mock.patch("scripts.stack.groups.start", return_value=[]) as guard,
            mock.patch("scripts.stack.groups.read_states", side_effect=[{}, states, stopped]),
            mock.patch("scripts.stack.groups.wait_ready"),
        ):
            start_compose(settings(host_env), limits, group, 5, lambda _text: None)
            self.assertEqual(0, docker.call_count, "a Compose call of the start outside the guard")
            stop_compose(settings(host_env), limits, group, (), lambda _text: None)
        self.assertEqual(1, docker.call_count)
        (runner, request), _ = guard.call_args
        self.assertEqual(("batch_helper", "batch_worker"), request.services)
        with mock.patch("scripts.stack.groups.run_command") as command:
            command.return_value.returncode, command.return_value.stdout, command.return_value.stderr = 0, "{}", ""
            self.assertEqual((0, "{}", ""), runner(["/synthetic/bin/docker", "--host", "unix:///synthetic.sock", "compose"], "data", 7))
        self.assertEqual({}, command.call_args.kwargs["env"])
        self.assertEqual("data", command.call_args.kwargs["input_text"])
        return dict(docker.call_args.kwargs["env"])

    def test_the_stop_sends_that_environment_to_docker_and_the_start_runs_compose_with_an_empty_one(self) -> None:
        with mock.patch.dict(os.environ, PLANTED):
            with_a_file, in_the_container = self.sent(HOST_ENV), self.sent(None)
        self.assertEqual([], [name for name in PLANTED if name in with_a_file])
        self.assertEqual(PLANTED, {name: in_the_container.get(name) for name in PLANTED})


LINE = "{service}|{state}|{health}|{exit_code}|{oom}|{restarts}"


def inspect_text(*rows: dict[str, str]) -> str:
    defaults = {"service": "batch_worker", "state": "running", "health": "healthy", "exit_code": "0", "oom": "false", "restarts": "0"}
    return "\n".join(LINE.format(**(defaults | row)) for row in rows) + "\n"


LICENSED = (
    GOOD
    + """\
  aistor:
    runtime: compose
    group: supporting
    memory_limit_mib: 1024
"""
)


class StorageLicenceGateTest(unittest.TestCase):
    """AIStor needs its licence, so group-up starts it only while the host's record of the AIStor step says that the step started it."""

    def start(self, record: str | None) -> tuple[list[str], tuple[str, ...], list[str]]:
        """The services that one start of the always-on group names to the guard, the services it reports as started and its messages."""
        named: list[str] = []
        messages: list[str] = []

        def guard(_run: object, request: Any, _save: object = None) -> list[str]:
            named.extend(request.services)
            return list(request.services)

        def states(*_arguments: object, **_options: object) -> dict[str, ServiceState]:
            return {name: ServiceState(name, "running", "healthy", 0, False, 0) for name in named}

        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            (folder / "limits.yml").write_text(LICENSED)
            if record is not None:
                (folder / "aistor.state").write_text(record)
            found = Settings(compose_directory=folder, project="stack_project", available_mib=100000)
            with mock.patch("scripts.stack.groups.start", side_effect=guard), mock.patch("scripts.stack.groups.read_states", side_effect=states):
                result = start_group(found, "supporting", log=messages.append)
        return named, result.started, messages

    def test_a_recorded_start_of_aistor_lets_group_up_start_it_with_the_rest_of_the_group(self) -> None:
        named, started, messages = self.start("started\n")
        self.assertEqual(["aistor", "postgres"], named)
        self.assertEqual(("aistor", "postgres"), started)
        self.assertFalse(any("left out" in message for message in messages))

    def test_a_skipped_missing_empty_or_unknown_record_leaves_aistor_out_and_says_so(self) -> None:
        for record in ("skipped: no AIStor licence file was on the host at the last deploy; place the licence and deploy again\n", None, "", "starting\n"):
            with self.subTest(record=record):
                named, started, messages = self.start(record)
                self.assertEqual(["postgres"], named)
                self.assertEqual(("postgres",), started)
                self.assertEqual(1, sum("aistor is left out" in message for message in messages), messages)

    def test_the_record_is_the_file_that_the_aistor_step_writes_in_the_compose_folder(self) -> None:
        variables: Any = load_yaml((ROOT / "ansible" / "group_vars" / "all.yml").read_text())
        self.assertEqual(f"{{{{ compose_stack_compose_directory }}}}/{AISTOR_STATE_NAME}", variables["compose_stack_aistor_state_file"])
        self.assertEqual(list(LICENSED_SERVICES), variables["compose_stack_storage_services"])


GROUP_VARIABLES: Any = load_yaml((ROOT / "ansible" / "group_vars" / "all.yml").read_text())
LAKE_USERS: tuple[str, ...] = tuple(
    GROUP_VARIABLES["compose_stack_lake_services"] + GROUP_VARIABLES["compose_stack_orchestration_services"] + GROUP_VARIABLES["compose_stack_stream_services"]
)
WITH_LAKE_USERS = LICENSED + "".join(f"  {name}:\n    runtime: compose\n    group: supporting\n    memory_limit_mib: 256\n" for name in LAKE_USERS)


class BucketGateTest(unittest.TestCase):
    """Group-up runs no bucket check, so it never starts a service that uses the lake, whatever marker an earlier check left: the connection playbook starts
    them on its own check."""

    def start(self, marker: str | None) -> tuple[list[str], tuple[str, ...], list[str]]:
        named: list[str] = []
        messages: list[str] = []

        def docker(arguments: list[str], **_options: object) -> str:
            named.extend(arguments[arguments.index("--no-recreate") + 1 :])
            return ""

        def states(*_arguments: object, **_options: object) -> dict[str, ServiceState]:
            return {name: ServiceState(name, "running", "healthy", 0, False, 0) for name in named}

        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            (folder / "limits.yml").write_text(WITH_LAKE_USERS)
            (folder / AISTOR_STATE_NAME).write_text("started\n")
            if marker is not None:
                (folder / "aistor.bucket").write_text(marker)
            found = Settings(compose_directory=folder, project="stack_project", available_mib=100000)
            with mock.patch("scripts.stack.groups.start", guard_that_sends(docker)), mock.patch("scripts.stack.groups.read_states", side_effect=states):
                result = start_group(found, "supporting", log=messages.append)
        return named, result.started, messages

    def test_no_service_that_uses_the_lake_is_named_to_docker_with_or_without_a_marker_and_group_up_says_so(self) -> None:
        self.assertEqual(6, len(LAKE_USERS))
        for marker in (None, "", "bucket ready\n"):
            with self.subTest(marker=marker):
                named, started, messages = self.start(marker)
                self.assertEqual(["aistor", "postgres"], named)
                self.assertEqual(("aistor", "postgres"), started)
                notes = [message for message in messages if "left out" in message]
                self.assertEqual(1, len(notes), messages)
                for name in LAKE_USERS:
                    self.assertIn(name, notes[0])

    def test_a_group_of_only_lake_services_names_nothing_to_docker(self) -> None:
        named: list[str] = []

        def docker(arguments: list[str], **_options: object) -> str:
            if "--no-recreate" in arguments:
                named.extend(arguments[arguments.index("--no-recreate") + 1 :])
            return ""

        def states(*_arguments: object, **_options: object) -> dict[str, ServiceState]:
            return {name: ServiceState(name, "running", "healthy", 0, False, 0) for name in named}

        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            (folder / "limits.yml").write_text(
                GOOD + "".join(f"  {name}:\n    runtime: compose\n    group: lake\n    memory_limit_mib: 256\n" for name in LAKE_USERS)
            )
            found = Settings(compose_directory=folder, project="stack_project", available_mib=100000)
            with mock.patch("scripts.stack.groups.start", guard_that_sends(docker)), mock.patch("scripts.stack.groups.read_states", side_effect=states):
                result = start_group(found, "lake", deadline_seconds=5)
        self.assertEqual([], named)
        self.assertEqual((), result.started)

    def test_a_service_that_ran_before_the_start_is_not_among_what_the_start_started(self) -> None:
        running = {"postgres": ServiceState("postgres", "running", "healthy", 0, False, 0)}

        def docker(arguments: list[str], **_options: object) -> str:
            if "--no-recreate" in arguments:
                running["second"] = ServiceState("second", "running", "healthy", 0, False, 0)
            return ""

        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            names = ("postgres", "second")
            entries = "".join(f"  {name}:\n    runtime: compose\n    group: lake\n    memory_limit_mib: 256\n" for name in names)
            (folder / "limits.yml").write_text(GOOD.split("services:")[0] + "services:\n" + entries)
            found = Settings(compose_directory=folder, project="stack_project", available_mib=100000)
            states = mock.patch("scripts.stack.groups.read_states", side_effect=lambda *_words, **_named: dict(running))
            with mock.patch("scripts.stack.groups.start", guard_that_sends(docker)), states:
                result = start_group(found, "lake", deadline_seconds=5)
        self.assertEqual(("second",), result.started)


class ReadinessRecordTest(unittest.TestCase):
    """Group-up makes no check of the bucket, so a group that holds AIStor or a service that uses the lake starts only where the deploy left both of its
    records (aistor.state and aistor.bucket). A missing record refuses the group with exit status 1, names the file and starts nothing."""

    def up(self, records: dict[str, str]) -> tuple[int, str, list[list[str]]]:
        commands: list[list[str]] = []

        def docker(arguments: list[str], **_options: object) -> str:
            commands.append(list(arguments))
            return ""

        def states(*_arguments: object, **_options: object) -> dict[str, ServiceState]:
            started = [command for command in commands if "up" in command]
            named = started[-1][started[-1].index("--no-recreate") + 1 :] if started else []
            return {name: ServiceState(name, "running", "healthy", 0, False, 0) for name in named}

        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            (folder / "limits.yml").write_text(WITH_LAKE_USERS)
            for name, text in records.items():
                (folder / name).write_text(text)
            arguments = [
                "up",
                "supporting",
                "--available-mib",
                "100000",
                "--compose-directory",
                str(folder),
                "--project",
                "stack_project",
                "--deadline-seconds",
                "5",
            ]
            with (
                mock.patch("scripts.stack.groups.start", guard_that_sends(docker)),
                mock.patch("scripts.stack.groups.read_states", side_effect=states),
                mock.patch("scripts.stack.groups_k3s.control_from_environment", return_value=None),
                contextlib.redirect_stdout(io.StringIO()) as out,
                contextlib.redirect_stderr(io.StringIO()) as err,
            ):
                code = main(arguments)
        return code, out.getvalue() + err.getvalue(), commands

    def test_a_missing_record_refuses_the_group_names_the_file_and_starts_nothing(self) -> None:
        for records, missing in (
            ({}, (AISTOR_STATE_NAME, "aistor.bucket")),
            ({AISTOR_STATE_NAME: "started\n"}, ("aistor.bucket",)),
            ({"aistor.bucket": "bucket ready\n"}, (AISTOR_STATE_NAME,)),
        ):
            with self.subTest(missing=missing):
                code, text, commands = self.up(records)
                self.assertEqual(1, code)
                self.assertEqual("refused: readiness records missing\n", text)
                self.assertNotIn("is up", text)
                self.assertEqual([], [command for command in commands if "up" in command])

    def test_a_skipped_aistor_needs_no_bucket_record_and_starts_the_group_without_aistor_and_its_lake_services(self) -> None:
        for marker in (None, "bucket ready\n"):
            with self.subTest(marker=marker):
                records = {AISTOR_STATE_NAME: "skipped: no licence\n"} | ({} if marker is None else {"aistor.bucket": marker})
                code, text, commands = self.up(records)
                self.assertEqual(0, code, text)
                (started,) = [command for command in commands if "up" in command]
                self.assertEqual(["postgres"], started[started.index("--no-recreate") + 1 :])

    def test_control_both_records_start_the_group_without_its_lake_services(self) -> None:
        code, text, commands = self.up({AISTOR_STATE_NAME: "started\n", "aistor.bucket": "bucket ready\n"})
        self.assertEqual(0, code, text)
        (started,) = [command for command in commands if "up" in command]
        self.assertEqual(["aistor", "postgres"], started[started.index("--no-recreate") + 1 :])


class ReadinessTest(unittest.TestCase):
    def ready_states(self) -> dict[str, ServiceState]:
        return {
            "batch_worker": ServiceState("batch_worker", "running", "healthy", 0, False, 0),
            "batch_helper": ServiceState("batch_helper", "running", "none", 0, False, 0),
        }

    def wait(self, clock: list[float]) -> None:
        group = find_group(parse_limits(GOOD), "batch")
        with (
            mock.patch("scripts.stack.groups.read_states", return_value=self.ready_states()),
            mock.patch("scripts.stack.groups.time.monotonic", side_effect=clock),
        ):
            wait_ready(settings(), group, 300.0, lambda message: None)

    def test_services_that_are_ready_inside_the_deadline_are_accepted(self) -> None:
        self.wait([0.0, 0.0, 299.0])

    def test_services_that_are_ready_only_after_the_deadline_are_not_accepted(self) -> None:
        with self.assertRaisesRegex(GroupError, "^the group was ready only after its deadline$"):
            self.wait([0.0, 0.0, 301.0])

    def test_services_that_are_ready_exactly_at_the_deadline_are_not_accepted(self) -> None:
        with self.assertRaisesRegex(GroupError, "^the group was ready only after its deadline$"):
            self.wait([0.0, 0.0, 300.0])


class StateReportTest(unittest.TestCase):
    def test_a_container_reads_back_as_its_state_health_exit_code_oom_flag_and_restarts(self) -> None:
        found = parse_inspect(inspect_text({"health": "unhealthy", "exit_code": "137", "oom": "true", "restarts": "4"}))
        self.assertEqual({"batch_worker": ServiceState("batch_worker", "running", "unhealthy", 137, True, 4)}, found)

    def test_a_container_without_a_health_check_reads_back_with_health_none_and_is_ready_once_it_runs(self) -> None:
        state = parse_inspect(inspect_text({"health": "none"}))["batch_worker"]
        self.assertTrue(state.ready)

    def test_only_a_running_healthy_container_is_ready(self) -> None:
        for row in ({"health": "starting"}, {"health": "unhealthy"}, {"state": "exited"}, {"state": "restarting", "health": "none"}):
            with self.subTest(row=row):
                self.assertFalse(parse_inspect(inspect_text(row))["batch_worker"].ready)
        self.assertTrue(parse_inspect(inspect_text({}))["batch_worker"].ready)

    def test_a_row_with_a_value_outside_its_known_list_is_unreadable_and_its_value_is_never_repeated(self) -> None:
        planted = "password=hunter2"
        for field in ("state", "health", "exit_code", "oom", "restarts", "service"):
            with self.subTest(field=field):
                with self.assertRaisesRegex(GroupError, "reading the containers: a row is not whole") as caught:
                    parse_inspect(inspect_text({field: planted}))
                self.assertNotIn("hunter2", str(caught.exception))

    def test_a_row_that_does_not_have_six_fields_or_is_blank_is_unreadable_and_never_dropped(self) -> None:
        """A row that is cut, such as one that ends after the health, would drop a service that runs, so a snapshot would take it for one that does not."""
        for label, text in (
            ("a row cut after the health", "batch_worker|running|healthy\n"),
            ("a row cut before its last field", "batch_worker|running|healthy|0|false\n"),
            ("a row with a field too many", "batch_worker|running|healthy|0|false|0|1\n"),
            ("a blank row between two rows", inspect_text({}) + "\n" + inspect_text({"service": "batch_helper"})),
        ):
            with self.subTest(label), self.assertRaisesRegex(GroupError, "reading the containers: a row is not whole"):
                parse_inspect(text)

    def test_the_states_are_read_only_from_an_inspection_that_has_one_whole_row_for_each_listed_container(self) -> None:
        settings = Settings(compose_directory=ROOT / "compose", project="stack_example")
        first, second, third = "1" * 64, "2" * 64, "3" * 64
        one, two = f"{first}|stack_example|False|", f"{second}|stack_example|False|"
        rows = one + inspect_text({}) + two + inspect_text({"service": "batch_helper"})
        for label, inspected, whole in (
            ("a whole row of each container", rows, True),
            ("a row short", one + inspect_text({}), False),
            ("a row too many", rows + f"{third}|stack_example|False|" + inspect_text({"service": "batch_other"}), False),
            ("no last line break", rows.removesuffix("\n"), False),
            ("the last row cut after the health", one + inspect_text({}) + two + "batch_helper|running|healthy", False),
            ("the rows of the two IDs in another order", two + inspect_text({"service": "batch_helper"}) + one + inspect_text({}), False),
            ("a row of another project", one + inspect_text({}) + f"{second}|other|False|" + inspect_text({"service": "batch_helper"}), False),
        ):
            with self.subTest(label), mock.patch("scripts.stack.groups.docker", side_effect=[f"{first}\n{second}\n", inspected]):
                if whole:
                    self.assertEqual({"batch_worker", "batch_helper"}, set(read_states(settings)))
                else:
                    with self.assertRaisesRegex(
                        GroupError, "reading the containers: (a row is not whole|the reply is not whole|the reply is not of the request)"
                    ):
                        read_states(settings)

    def test_a_row_of_another_form_is_a_fixed_refusal_and_never_dropped(self) -> None:
        """Round 1 of the Q9 review (H4): a dropped row hides a service that runs, so a later stop would stop what the run did not start."""
        planted = "password=hunter2"
        for label, row in (
            ("five fields", "batch_worker|running|healthy|0|false"),
            ("seven fields", "batch_worker|running|healthy|0|false|0|0"),
            ("an empty line", ""),
            ("no service", "|running|healthy|0|false|0"),
            ("a name of another form", f"{planted}|running|healthy|0|false|0"),
            ("a status outside the list", f"batch_worker|{planted}|healthy|0|false|0"),
        ):
            with self.subTest(label):
                with self.assertRaises(GroupError) as caught:
                    parse_inspect(f"batch_helper|running|none|0|false|0\n{row}\n")
                self.assertNotIn("hunter2", str(caught.exception))

    def test_a_reply_with_fewer_rows_than_containers_is_a_refusal(self) -> None:
        settings = Settings(compose_directory=Path("/stack/compose"), project="stack_project")
        listing = f"{'a' * 64}\n{'b' * 64}\n"
        for rows in ("batch_helper|running|none|0|false|0\n", ""):
            with self.subTest(rows=rows), mock.patch("scripts.stack.groups.docker", side_effect=[listing, rows]), self.assertRaises(GroupError):
                read_states(settings)

    def test_a_malformed_row_refuses_the_snapshot_and_the_stop_before_any_service_is_stopped(self) -> None:
        settings = Settings(compose_directory=Path("/stack/compose"), project="stack_project")
        limits = parse_limits(GOOD)
        listing = f"{'a' * 64}\n{'b' * 64}\n"
        partial = "batch_helper|running\nbatch_worker|running|none|0|false|0\n"
        for label, call in (
            ("the snapshot of what ran before", lambda: running_services(settings, limits)),
            ("the stop", lambda: stop_compose(settings, limits, find_group(limits, "batch"), (), lambda _text: None)),
        ):
            with self.subTest(label), mock.patch("scripts.stack.groups.docker", side_effect=[listing, partial]) as docker:
                with self.assertRaises(GroupError):
                    call()
                self.assertEqual(2, docker.call_count, "a command ran after the malformed row")

    def test_the_description_names_each_service_with_the_five_fields_and_nothing_else(self) -> None:
        text = describe_states(
            parse_inspect(inspect_text({"health": "starting", "restarts": "2"}, {"service": "batch_helper", "state": "exited", "exit_code": "1"})).values()
        )
        self.assertEqual(
            "batch_helper: state exited, health healthy, exit code 1, out of memory false, restarts 0; "
            "batch_worker: state running, health starting, exit code 0, out of memory false, restarts 2",
            text,
        )

    def test_a_service_with_no_container_is_described_as_not_created(self) -> None:
        self.assertEqual("batch_worker: no container", describe_states([], missing=["batch_worker"]))


class CommandMessageTest(unittest.TestCase):
    """The command of a group that does not fit ends with the row of its wait and keeps that code alone (the owner's result table)."""

    def test_a_group_that_does_not_fit_exits_75_with_its_row_and_keeps_only_its_code(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        kubernetes, _ = control(cluster)
        arguments = ["up", "ingestion", "--available-mib", "4100", "--compose-directory", str(ROOT / "compose"), "--project", "stack_project"]
        with (
            mock.patch("scripts.stack.groups.docker", return_value=""),
            mock.patch("scripts.stack.groups_k3s.control_from_environment", return_value=kubernetes),
            contextlib.redirect_stdout(io.StringIO()) as out,
            contextlib.redirect_stderr(io.StringIO()) as err,
            tempfile.TemporaryDirectory(prefix="groups_local_") as local,
            mock.patch.object(operator_output, "LOCAL_FOLDER", Path(local)),
        ):
            code = main(arguments)
            kept = (Path(local) / "admission_wait.txt").read_text()
        self.assertEqual((75, "", results.line("groups_waits_memory")), (code, out.getvalue(), err.getvalue()))
        self.assertEqual("groups_waits_memory\n", kept)
        self.assertEqual({0}, {found["desired"] for found in cluster.objects.values()})


class StopDeletesFinishedJobPodsTest(unittest.TestCase):
    """The stop of the ingestion group deletes Airbyte's finished and failed job pods once the launcher is at zero. The failures listed before the code was
    written: the pods stay after the stop; they are deleted while the launcher can still start pods; a stop that keeps the launcher up deletes them; a group
    that is already down, as after a stop that failed, keeps them; and a refused deletion passes the command. Listed after the first review: a stop that fails
    part way leaves the ended pods, or the deletion after it hides the stop's failure, or its own."""

    def cluster(self) -> Cluster:
        cluster = Cluster()
        cluster.job_pod("replication-job-1-attempt-0", "Succeeded")
        cluster.job_pod("source-check-2", "Failed")
        return cluster

    def stop(self, cluster: Cluster, **options: Any) -> list[str]:
        kubernetes, _ = control(cluster)
        found = Settings(compose_directory=ROOT / "compose", project="stack_project", k3s=kubernetes)
        messages: list[str] = []
        with mock.patch("scripts.stack.groups.docker", return_value=""), mock.patch("scripts.stack.groups.read_states", return_value={}):
            stop_group(found, "ingestion", log=messages.append, **options)
        return messages

    def test_the_pods_are_deleted_after_the_launcher_is_scaled_to_zero_and_the_log_counts_them(self) -> None:
        cluster = self.cluster()
        messages = self.stop(cluster)
        self.assertEqual({}, cluster.pods)
        scaled = next(index for index, (method, path) in enumerate(cluster.calls) if method == "PATCH" and "airbyte-workload-launcher/" in path)
        first = next(index for index, (method, _) in enumerate(cluster.calls) if method == "DELETE")
        self.assertLess(scaled, first)
        self.assertTrue(any("deleted 2 finished job pods" in message for message in messages), messages)

    def test_the_group_stop_scales_a_workload_that_wants_a_replica_with_none_ready_and_reports_it_stopped(self) -> None:
        cluster = Cluster()
        cluster.objects[("deployments", "airbyte-worker")].update(desired=1, ready=0)
        messages = self.stop(cluster)
        self.assertEqual({0}, {found["desired"] for found in cluster.objects.values()}, messages)

    def test_a_group_that_is_already_down_still_loses_its_finished_job_pods(self) -> None:
        cluster = self.cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        self.stop(cluster)
        self.assertEqual({}, cluster.pods)

    def test_a_stop_that_keeps_the_launcher_deletes_no_pod(self) -> None:
        cluster = self.cluster()
        self.stop(cluster, keep={"airbyte_workload_launcher"})
        self.assertEqual([], cluster.deleted())

    def test_a_stop_that_fails_part_way_still_deletes_the_ended_pods_and_keeps_its_failure(self) -> None:
        cluster = self.cluster()
        cluster.fail["airbyte-cron/scale"] = 403
        with self.assertRaisesRegex(GroupError, "airbyte-cron: HTTP 403"):
            self.stop(cluster)
        self.assertEqual({}, cluster.pods)

    def test_a_stop_that_waits_for_a_running_pod_still_deletes_the_ended_pods_and_keeps_the_running_one(self) -> None:
        cluster = self.cluster()
        cluster.job_pod("replication-job-3-attempt-0", "Running")
        with self.assertRaisesRegex(GroupError, r"still running after .*replication-job-3-attempt-0 \(Running\)"):
            self.stop(cluster)
        self.assertEqual({"replication-job-3-attempt-0": "Running"}, cluster.pods)

    def test_when_the_stop_and_the_deletion_both_fail_the_message_holds_both(self) -> None:
        cluster = self.cluster()
        cluster.fail["airbyte-cron/scale"] = 403
        cluster.fail["pods/source-check-2"] = 500
        with self.assertRaisesRegex(GroupError, "airbyte-cron: HTTP 403.*source-check-2: HTTP 500"):
            self.stop(cluster)

    def test_a_refused_deletion_fails_the_stop(self) -> None:
        cluster = self.cluster()
        cluster.fail["pods/source-check-2"] = 403
        with self.assertRaisesRegex(GroupError, "source-check-2: HTTP 403"):
            self.stop(cluster)


class RefusedStopTest(unittest.TestCase):
    """Round 7, finding 1: a group command whose stop was not confirmed by a write of its own for a workload that wanted a replica never exits 0."""

    def down(self, cluster: Cluster, kubernetes: Any = None) -> tuple[int, str, str]:
        found, _ = control(cluster)
        arguments = ["down", "ingestion", "--compose-directory", str(ROOT / "compose"), "--project", "stack_project"]
        with (
            mock.patch("scripts.stack.groups.docker", return_value=""),
            mock.patch("scripts.stack.groups.read_states", return_value={}),
            mock.patch("scripts.stack.groups_k3s.control_from_environment", return_value=kubernetes or found),
            contextlib.redirect_stdout(io.StringIO()) as out,
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            code = main(arguments)
        return code, out.getvalue(), err.getvalue()

    def test_a_workload_that_another_client_stopped_after_the_view_makes_the_command_exit_1_and_name_it(self) -> None:
        cluster = Cluster()
        worker = cluster.objects[("deployments", "airbyte-worker")]
        cluster.before_scale["airbyte-worker"] = lambda: worker.update(desired=0, ready=0, rv=worker["rv"] + 1)
        code, out, err = self.down(cluster)
        self.assertEqual(Refused("the_scale_to_zero_was_not", ("groups_stop_not_confirmed_airbyte_worker",)), process_reply(out, err, code))

    def test_a_stop_that_returns_with_a_workload_refused_still_fails_and_still_sweeps_the_ended_pods(self) -> None:
        class Refusing:
            def stop(self, workloads: Any, deadline_seconds: float, *, refused: list[str] | None = None) -> list[str]:
                if refused is not None:
                    refused.append("airbyte_worker")
                return ["airbyte_worker"]

            def remove_finished_job_pods(self, workloads: Any, deadline_seconds: float) -> list[str]:
                self.swept = True
                return []

        control_double = Refusing()
        refused: list[str] = []
        with self.assertRaisesRegex(GroupError, "^the scale to zero of a k3s workload of the group was not confirmed$"):
            stop_workloads(control_double, "ingestion", ("airbyte_worker",), 30, lambda _message: None, refused=refused)  # type: ignore[arg-type]
        self.assertTrue(control_double.swept)
        self.assertEqual(["airbyte_worker"], refused)


class Engine:
    """A stand-in for the Docker engine of one Compose project: each container with its service, state, health and whether Compose made it for a one-off
    command. ``ps`` honours the label filters of the listing, ``inspect`` answers one row of the template that it is given for each ID (the
    runner's ``BOUND_INSPECT_FORMAT``: the ID, project and one-off label before the state), ``compose up`` gives each
    named service that has no regular container one that runs and is healthy, and ``compose stop`` stops the containers of each named service.
    ``diagnostic`` is a text that ``ps`` or ``inspect`` writes to standard error."""

    def __init__(self, containers: list[tuple[str, str, str, bool]]) -> None:
        self.containers = [
            {"id": f"{number:064x}", "service": s, "state": state, "health": health, "one_off": one_off}
            for number, (s, state, health, one_off) in enumerate(containers)
        ]
        self.diagnostic: dict[str, str] = {}
        self.sent: list[list[str]] = []
        # Faults of the listing: it ignores the filter of regular containers, repeats the IDs at these places and leaves these IDs out.
        self.ignores_one_off_filter = False
        self.repeated: list[int] = []
        self.left_out: set[str] = set()
        # A listing cut after its first ID, before that ID's line break.
        self.cut = False
        # Seconds that each command takes on ``clock``, by its first word (``ps``, ``inspect``, ``compose``).
        self.clock: list[float] | None = None
        self.seconds: dict[str, float] = {}

    @staticmethod
    def row(template: str, item: dict[str, Any]) -> str:
        """One row of ``docker inspect --format template`` for the container ``item``: each field of the template replaced by the container's value."""
        fields = {
            "{{.Id}}": item["id"],
            '{{index .Config.Labels "com.docker.compose.project"}}': "stack_project",
            '{{index .Config.Labels "com.docker.compose.oneoff"}}': "True" if item["one_off"] else "False",
            '{{index .Config.Labels "com.docker.compose.service"}}': item["service"],
            "{{.State.Status}}": item["state"],
            "{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}": item["health"],
            "{{.State.ExitCode}}": "0",
            "{{.State.OOMKilled}}": "false",
            "{{.RestartCount}}": "0",
        }
        for field, value in fields.items():
            template = template.replace(field, value)
        if "{{" in template:
            raise AssertionError("a field of the template that this stand-in does not know")
        return template

    def __call__(self, program: str, arguments: list[str], **_options: Any) -> CompletedProcess[str]:
        self.sent.append(list(arguments))
        if self.clock is not None:
            self.clock[0] += self.seconds.get(arguments[0], 0)
        if arguments[0] == "ps":
            filters = [arguments[number + 1] for number, word in enumerate(arguments) if word == "--filter"]
            regular_only = "label=com.docker.compose.oneoff=False" in filters and not self.ignores_one_off_filter
            found = [item["id"] for item in self.containers if not (regular_only and item["one_off"])]
            found = [*found, *[found[number] for number in self.repeated]]
            found = [identifier for identifier in found if identifier not in self.left_out]
            listed = str(found[0]) if self.cut else "".join(f"{identifier}\n" for identifier in found)
            return CompletedProcess(arguments, 0, listed, self.diagnostic.get("ps", ""))
        if arguments[0] == "inspect":
            rows = [self.row(arguments[2], item) + "\n" for identifier in arguments[3:] for item in self.containers if item["id"] == identifier]
            return CompletedProcess(arguments, 0, "".join(rows), self.diagnostic.get("inspect", ""))
        if arguments[0] == "compose" and "up" in arguments:
            named = arguments[arguments.index("--no-recreate") + 1 :]
            regular = {item["service"] for item in self.containers if not item["one_off"]}
            self.containers += [
                {"id": f"{len(self.containers) + number + 100:064x}", "service": service, "state": "running", "health": "healthy", "one_off": False}
                for number, service in enumerate(name for name in named if name not in regular)
            ]
            return CompletedProcess(arguments, 0, "", "a progress line of Compose\n")
        if arguments[0] == "compose" and "stop" in arguments:
            named = arguments[arguments.index("--timeout") + 2 :]
            for item in self.containers:
                if item["service"] in named:
                    item["state"] = "exited"
            return CompletedProcess(arguments, 0, "", "a progress line of Compose\n")
        raise AssertionError(f"no command of this stand-in: {arguments[:2]}")


@contextlib.contextmanager
def docker_of(engine: Callable[..., Any]) -> Iterator[None]:
    """Every Docker command of a group runs on ``engine``, and the guard's start of the group is one Compose ``up`` on it."""
    with (
        mock.patch("scripts.stack.groups.run_command", engine),
        mock.patch("scripts.stack.groups.start", guard_that_sends(lambda arguments: engine("docker", arguments))),
    ):
        yield


class ReadThatCountsTest(unittest.TestCase):
    """A Docker read counts only when it exited 0 with nothing on standard error, and a start needs the regular container of each service running and
    healthy: a one-off container of Compose never counts as a service that started."""

    def batch(self) -> Any:
        return find_group(parse_limits(GOOD), "batch")

    def test_a_listing_or_inspection_with_a_diagnostic_is_unreadable_and_never_an_empty_or_short_read(self) -> None:
        for tool, containers in (
            ("ps", []),
            ("ps", [("batch_worker", "running", "healthy", False)]),
            ("inspect", [("batch_worker", "running", "healthy", False)]),
        ):
            engine = Engine(containers)
            engine.diagnostic[tool] = f"error during connect: the {tool} reply was cut ({BODY_TEXT})"
            with self.subTest(tool=tool, containers=len(containers)), docker_of(engine):
                with self.assertRaisesRegex(GroupError, "docker wrote a diagnostic") as caught:
                    read_states(settings())
                self.assertNotIn(BODY_TEXT, str(caught.exception))
        engine = Engine([])
        with docker_of(engine):
            self.assertEqual({}, read_states(settings()), "a clean empty listing is a project with no container")

    def test_a_stop_with_a_listing_that_wrote_a_diagnostic_stops_nothing(self) -> None:
        engine = Engine([])
        engine.diagnostic["ps"] = "listing cut"
        limits = parse_limits(GOOD)
        with docker_of(engine), self.assertRaisesRegex(GroupError, "docker wrote a diagnostic"):
            stop_compose(settings(), limits, self.batch(), (), lambda _message: None)
        self.assertEqual([], [words for words in engine.sent if "stop" in words])

    def test_a_healthy_one_off_container_as_the_only_container_of_a_service_never_makes_the_start_skip_compose_up(self) -> None:
        engine = Engine([("batch_worker", "running", "healthy", True), ("batch_helper", "running", "healthy", True)])
        with docker_of(engine):
            start_compose(settings(), parse_limits(GOOD), self.batch(), 30, lambda _message: None)
        self.assertEqual(1, len([words for words in engine.sent if words[0] == "compose" and "up" in words]))
        self.assertEqual(
            {"batch_worker", "batch_helper"}, {item["service"] for item in engine.containers if not item["one_off"] and item["state"] == "running"}
        )

    def test_a_healthy_one_off_container_never_makes_a_service_ready(self) -> None:
        engine = Engine([("batch_worker", "running", "healthy", True), ("batch_helper", "running", "healthy", False)])
        # A clock that moves only when the wait sleeps, so the reads of the wait never race the deadline on a loaded machine.
        now = [0.0]
        with (
            docker_of(engine),
            mock.patch("scripts.stack.groups.time.monotonic", side_effect=lambda: now[0]),
            mock.patch("scripts.stack.groups.time.sleep", side_effect=lambda seconds: now.__setitem__(0, now[0] + seconds)),
            self.assertRaisesRegex(GroupError, "not healthy after 0.05 seconds: batch_worker: no container"),
        ):
            wait_ready(settings(), self.batch(), 0.05, lambda _message: None)

    def test_the_wait_never_sleeps_past_its_deadline(self) -> None:
        engine = Engine([("batch_worker", "running", "starting", False), ("batch_helper", "running", "healthy", False)])
        now, slept = [0.0], []

        def sleep(seconds: float) -> None:
            slept.append(seconds)
            now[0] += seconds

        with (
            docker_of(engine),
            mock.patch("scripts.stack.groups.time.monotonic", side_effect=lambda: now[0]),
            mock.patch("scripts.stack.groups.time.sleep", side_effect=sleep),
            self.assertRaisesRegex(GroupError, "not healthy after 1 seconds: batch_worker"),
        ):
            wait_ready(settings(), self.batch(), 1.0, lambda _message: None)
        self.assertEqual([1.0], slept, "the one sleep ends at the deadline")
        self.assertEqual(1.0, now[0], "the wait fails at its deadline")

    def test_a_read_that_the_deadline_of_the_wait_ends_is_a_group_that_is_not_healthy(self) -> None:
        """The last read gets only the time that is left, so Docker's own time-out there is the end of the wait: the failure is the one of the group. A read
        that had its whole time, and a wait in which no read was whole, keep Docker's failure."""
        for name, deadline, whole_reads, wanted in (
            ("the last read of the wait", 7.0, 1, Refusal.GROUP_NOT_HEALTHY),
            ("a read that had its whole time", 300.0, 1, Refusal.DOCKER_TIMED_OUT),
            ("a read that had exactly its whole time", COMMAND_SECONDS + POLL_SECONDS, 1, Refusal.DOCKER_TIMED_OUT),
            ("no read was whole", 7.0, 0, Refusal.DOCKER_TIMED_OUT),
        ):
            with self.subTest(name):
                engine = Engine([("batch_worker", "running", "starting", False), ("batch_helper", "running", "healthy", False)])
                now = [0.0]
                listings: list[float] = []

                def run(
                    program: str,
                    arguments: list[str],
                    now: list[float] = now,
                    listings: list[float] = listings,
                    engine: Engine = engine,
                    whole_reads: int = whole_reads,
                    **options: Any,
                ) -> Any:
                    if arguments[0] == "ps":
                        listings.append(options["timeout"])
                        if len(listings) > whole_reads:
                            now[0] += options["timeout"]
                            raise TimeoutExpired([program, *arguments], options["timeout"])
                    return engine(program, arguments, **options)

                with (
                    mock.patch("scripts.stack.groups.run_command", run),
                    mock.patch("scripts.stack.groups.time.monotonic", side_effect=lambda now=now: now[0]),
                    mock.patch("scripts.stack.groups.time.sleep", side_effect=lambda seconds, now=now: now.__setitem__(0, now[0] + seconds)),
                    self.assertRaises(GroupError) as failed,
                ):
                    wait_ready(settings(), self.batch(), deadline, lambda _message: None)
                self.assertEqual((wanted,), failed.exception.refusal_codes)
                self.assertEqual(whole_reads + 1, len(listings))

    def test_the_admission_wait_never_sleeps_past_its_deadline(self) -> None:
        now, slept = [0.0], []

        def sleep(seconds: float) -> None:
            slept.append(seconds)
            now[0] += seconds

        with (
            mock.patch("scripts.stack.groups.running_services", return_value=frozenset()),
            mock.patch("scripts.stack.groups.check_group", return_value=SimpleNamespace(admitted=False, slot_holders=())),
            mock.patch("scripts.stack.groups.describe", return_value="the group does not fit"),
            mock.patch("scripts.stack.groups.time.monotonic", side_effect=lambda: now[0]),
            mock.patch("scripts.stack.groups.time.sleep", side_effect=sleep),
            self.assertRaisesRegex(GroupWaits, f"^{re.escape(GROUP_WAITS_ADVICE)}$"),
        ):
            admit(settings(), parse_limits(GOOD), self.batch(), 1.0, lambda _message: None)
        self.assertEqual([1.0], slept, "the one sleep ends at the deadline")
        self.assertEqual(1.0, now[0], "the wait fails at its deadline")

    def test_a_deadline_that_passes_while_the_wait_logs_fails_the_wait_and_never_sleeps(self) -> None:
        """The log line between the last check and the sleep can take the rest of the time; the wait then fails as a wait, with no negative sleep."""
        engine = Engine([("batch_worker", "running", "starting", False), ("batch_helper", "running", "healthy", False)])
        for kind in ("ready", "admission"):
            with self.subTest(kind=kind):
                now: list[float] = [0.0]
                slept: list[float] = []

                def log(_message: str, now: list[float] = now) -> None:
                    now[0] = 1.001

                def sleep(seconds: float, now: list[float] = now, slept: list[float] = slept) -> None:
                    if seconds < 0:
                        raise ValueError("sleep length must be non-negative")
                    slept.append(seconds)
                    now[0] += seconds

                with (
                    docker_of(engine),
                    mock.patch("scripts.stack.groups.running_services", return_value=frozenset()),
                    mock.patch("scripts.stack.groups.check_group", return_value=SimpleNamespace(admitted=False, slot_holders=())),
                    mock.patch("scripts.stack.groups.describe", return_value="the group does not fit"),
                    mock.patch("scripts.stack.groups.time.monotonic", side_effect=lambda now=now: now[0]),
                    mock.patch("scripts.stack.groups.time.sleep", side_effect=sleep),
                ):
                    if kind == "ready":
                        with self.assertRaises(GroupError):
                            wait_ready(settings(), self.batch(), 1.0, log)
                    else:
                        with self.assertRaises(GroupWaits):
                            admit(settings(), parse_limits(GOOD), self.batch(), 1.0, log)
                self.assertEqual([], slept)


class BoundListingTest(unittest.TestCase):
    """A listing of containers counts only when it is whole and unique, and the container that a start counts must itself carry the regular label and the
    label of its service: a listing that repeats an ID, or that answers a one-off container to a request for regular ones, is unreadable."""

    def test_a_listing_that_repeats_one_id_and_leaves_out_another_is_unreadable_and_never_a_snapshot(self) -> None:
        engine = Engine([("batch_worker", "running", "healthy", False), ("batch_helper", "running", "healthy", False)])
        engine.repeated, engine.left_out = [1], {f"{0:064x}"}
        with docker_of(engine), self.assertRaisesRegex(GroupError, "not whole"):
            running_services(settings(), parse_limits(GOOD))

    def test_a_regular_listing_that_answers_a_healthy_one_off_never_lets_a_start_succeed_without_compose_up(self) -> None:
        engine = Engine([("batch_worker", "running", "healthy", True), ("batch_helper", "running", "healthy", True)])
        engine.ignores_one_off_filter = True
        with docker_of(engine), self.assertRaisesRegex(GroupError, "not of the request"):
            start_compose(settings(), parse_limits(GOOD), find_group(parse_limits(GOOD), "batch"), 30, lambda _message: None)
        self.assertEqual([], [words for words in engine.sent if words[0] == "compose"])


class StopRecorder:
    """A k3s control that records the time that each of its operations was given and takes ``seconds`` of the clock to stop."""

    def __init__(self, clock: list[float], seconds: float) -> None:
        self.clock, self.seconds = clock, seconds
        self.given: list[tuple[str, float]] = []

    def running(self, workloads: Any) -> frozenset[str]:
        return frozenset()

    def wanted(self, workloads: Any) -> frozenset[str]:
        return frozenset()

    def observe(self, workloads: Any) -> tuple[frozenset[str], frozenset[str]]:
        return frozenset(), frozenset()

    def start(
        self, workloads: Any, deadline_seconds: float, *, refuse_live: bool = False, scaled: list[str] | None = None, unconfirmed: list[str] | None = None
    ) -> list[str]:
        self.given.append(("start", deadline_seconds))
        return []

    def stop(self, workloads: Any, deadline_seconds: float, *, refused: list[str] | None = None) -> list[str]:
        self.given.append(("stop", deadline_seconds))
        self.clock[0] += self.seconds
        return []

    def remove_finished_job_pods(self, workloads: Any, deadline_seconds: float) -> list[str]:
        self.given.append(("sweep", deadline_seconds))
        return []


class WholeReadAndOneDeadlineTest(unittest.TestCase):
    """A listing counts only when it ends with its line break, a malformed row of a stop never skips the sweep of the ended job pods, and one deadline,
    fixed when an operation starts, bounds every step of it: the start of Compose and its readiness read, and the stop of Compose and of k3s."""

    def test_a_listing_cut_after_one_whole_id_is_unreadable_and_nothing_is_stopped(self) -> None:
        engine = Engine([("batch_worker", "running", "healthy", False), ("batch_helper", "running", "healthy", False)])
        engine.cut = True
        with docker_of(engine), self.assertRaisesRegex(GroupError, "listing the containers: the reply is not whole"):
            stop_compose(settings(), parse_limits(GOOD), find_group(parse_limits(GOOD), "batch"), (), lambda _message: None)
        self.assertEqual([], [words for words in engine.sent if "stop" in words])

    def test_a_ready_read_that_ends_after_the_one_start_deadline_fails_the_start(self) -> None:
        engine = Engine([])
        now = [0.0]
        engine.clock, engine.seconds = now, {"compose": 0.8, "ps": 0.15, "inspect": 0.15}
        with (
            docker_of(engine),
            mock.patch("scripts.stack.groups.time.monotonic", side_effect=lambda: now[0]),
            mock.patch("scripts.stack.groups.time.sleep", side_effect=lambda seconds: now.__setitem__(0, now[0] + seconds)),
            self.assertRaisesRegex(GroupError, "after the deadline of 1 seconds|reading the containers: docker timed out"),
        ):
            start_compose(settings(), parse_limits(GOOD), find_group(parse_limits(GOOD), "batch"), 1, lambda _message: None)

    def test_the_stop_of_k3s_gets_only_the_time_that_the_stop_of_compose_left(self) -> None:
        engine = Engine([("ingest_gateway", "running", "healthy", False)])
        now = [0.0]
        engine.clock, engine.seconds = now, {"compose": 30.0}
        recorder = StopRecorder(now, 0)
        found = replace(settings(), k3s=recorder)
        with (
            docker_of(engine),
            mock.patch("scripts.stack.groups.load_limits", return_value=parse_limits(GOOD)),
            mock.patch("scripts.stack.groups.time.monotonic", side_effect=lambda: now[0]),
        ):
            stop_group(found, "ingestion", deadline_seconds=120)
        self.assertEqual(90.0, dict(recorder.given)["stop"])

    def test_a_row_of_a_stop_of_another_type_is_a_refusal_and_the_ended_job_pods_are_still_deleted(self) -> None:
        cluster = Cluster()
        cluster.job_pod("source-check-2", "Failed")
        asked = cluster.request

        def typed(method: str, path: str, body: Any = None, *, timeout: float | None = None) -> tuple[int, Any]:
            status, answer = asked(method, path, body, timeout=timeout)
            if method == "GET" and path.endswith("/pods"):
                answer = {**answer, "items": [{**item, "metadata": {**item["metadata"], "uid": []}} for item in answer["items"]]}
            return status, answer

        cluster.request = typed  # type: ignore[method-assign]
        kubernetes, _ = control(cluster)
        found = Settings(compose_directory=ROOT / "compose", project="stack_project", k3s=kubernetes)
        with (
            mock.patch("scripts.stack.groups.docker", return_value=""),
            mock.patch("scripts.stack.groups.read_states", return_value={}),
            self.assertRaisesRegex(GroupError, "the answer is malformed"),
        ):
            stop_group(found, "ingestion")
        self.assertEqual(["source-check-2"], cluster.deleted())
        self.assertNotIn("source-check-2", cluster.pods)


class SlotWaitTextTest(unittest.TestCase):
    """A wait for the one Spark slot is shown as the slot advice, never as a memory shortfall, and a wait for memory as the memory advice."""

    def test_the_wait_text_follows_what_the_group_waits_for(self) -> None:
        from scripts.stack import admission

        slot = Decision("batch_bronze", 4096, 0, 1000, 1_000_000, slot_holders=("spark_silver",))
        memory = Decision("batch_bronze", 4096, 0, 1000, 10)
        self.assertEqual((admission.SLOT_WAIT_ADVICE, GROUP_WAITS_ADVICE), (str(GroupWaits(slot)), str(GroupWaits(memory))))
        self.assertNotIn("memory", admission.SLOT_WAIT_ADVICE)


# The reads of one workload that a run of ``up`` makes before the scaler's own: the two reads of what is running now (the command's and the start's).
READS_BEFORE_THE_START = 2


class OnlyOptionTest(unittest.TestCase):
    """``down <group> --only <service>`` stops the named services of the group and no other: a caller names exactly the services that its own record says
    that it started (``tests.fast.inherited_workloads.StartLedger``), and a read of what runs may only refuse a stop or be reported, never add a service to it
    (round 3, rule a). Failure modes written before the code: the command names what to leave and so stops whatever a listing did not show (a container that
    appeared only in the listing's own reads, a listing cut after two rows); a service that is no service of the group is taken for nothing and the whole
    group stops all the same; the report says that nothing was running of a kept Airbyte server whose replica is ready at zero desired, or whose read was a
    stale NotFound."""

    def command(
        self,
        action: str,
        *words: str,
        containers: list[tuple[str, str, str, bool]] | None = None,
        group: str = "batch",
        kubernetes: Any = None,
        limits: str = GOOD,
    ) -> tuple[int, str, Engine]:
        """The exit status, the product and the engine of one command; its verdict is kept in ``self.verdict``."""
        engine = Engine(
            containers if containers is not None else [("batch_worker", "running", "healthy", False), ("batch_helper", "running", "healthy", False)]
        )
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            (folder / "limits.yml").write_text(limits)
            arguments = [action, group, "--compose-directory", str(folder), "--project", "stack_project", *words]
            with (
                docker_of(engine),
                mock.patch("scripts.stack.groups_k3s.control_from_environment", return_value=kubernetes),
                contextlib.redirect_stdout(io.StringIO()) as out,
                contextlib.redirect_stderr(io.StringIO()) as err,
            ):
                code = main(arguments)
        self.verdict: Verdict = process_reply(out.getvalue(), err.getvalue(), code)
        if action == "up":
            # Every end of a start that these cases reach is an end that the runners' one reader of a start's reply knows.
            self.assertNotEqual(inherited_workloads.UNKNOWN, inherited_workloads.start_outcome(code, out.getvalue(), err.getvalue()), err.getvalue())
        self.shown = err.getvalue()
        return code, out.getvalue(), engine

    def refused_warnings(self) -> tuple[str, ...]:
        """The warnings of the last command, which must have ended as a whole refusal: any other verdict fails the case."""
        if not isinstance(self.verdict, Refused):
            self.fail(f"no whole refusal: {self.verdict}")
        return self.verdict.warnings

    @staticmethod
    def stopped(engine: Engine) -> list[str]:
        return [word for words in engine.sent if "stop" in words for word in words[words.index("--timeout") + 2 :]]

    def test_a_named_service_stops_and_every_other_service_of_the_group_keeps_running(self) -> None:
        code, text, engine = self.command("down", "--only", "batch_worker")
        self.assertEqual(0, code, text)
        self.assertEqual(["batch_worker"], self.stopped(engine))
        states = {item["service"]: item["state"] for item in engine.containers}
        self.assertEqual({"batch_worker": "exited", "batch_helper": "running"}, states)
        self.assertIn("group batch is down: stopped batch_worker; left running: batch_helper", text)
        self.assertEqual(Pass(text, "groups_down_others_left"), self.verdict)

    def test_the_option_repeats_and_every_named_service_stops(self) -> None:
        code, text, engine = self.command("down", "--only", "batch_worker", "--only", "batch_helper")
        self.assertEqual(0, code, text)
        self.assertEqual(["batch_helper", "batch_worker"], sorted(self.stopped(engine)))
        self.assertNotIn("left running", text)
        self.assertEqual(Pass(text, "groups_down_stopped"), self.verdict)

    def test_without_the_option_the_whole_group_stops_as_before(self) -> None:
        code, text, engine = self.command("down")
        self.assertEqual(0, code, text)
        self.assertEqual(["batch_helper", "batch_worker"], sorted(self.stopped(engine)))
        self.assertEqual(Pass(text, "groups_down_stopped"), self.verdict)

    def test_a_name_that_is_no_service_of_the_group_is_refused_and_nothing_is_stopped(self) -> None:
        for name in ("batch_wrker", "Batch_worker", "batch worker", "", "postgres", "airbyte_worker"):
            with self.subTest(name=name):
                code, text, engine = self.command("down", "--only", "batch_worker", "--only", name)
                self.assertEqual((1, Refused("a_name_given_to_only_is")), (code, self.verdict))
                self.assertEqual([], [words for words in engine.sent if "stop" in words])

    def test_a_paused_container_of_the_group_that_the_caller_did_not_name_is_never_stopped_and_is_named_as_left_running(self) -> None:
        """Round 3, finding 1: an inherited paused worker that no record of the caller names stays, whatever a listing showed or missed."""
        containers = [("batch_worker", "running", "healthy", False), ("batch_helper", "paused", "none", False)]
        code, text, engine = self.command("down", "--only", "batch_worker", containers=containers)
        self.assertEqual(0, code, text)
        self.assertEqual(["batch_worker"], self.stopped(engine))
        self.assertEqual("paused", next(item["state"] for item in engine.containers if item["service"] == "batch_helper"))
        self.assertIn("stopped batch_worker; left running: batch_helper", text)

    def test_a_named_service_that_does_not_run_stops_nothing_and_the_report_does_not_say_that_nothing_was_running_while_another_runs(self) -> None:
        containers = [("batch_worker", "exited", "none", False), ("batch_helper", "running", "healthy", False)]
        code, text, engine = self.command("down", "--only", "batch_worker", containers=containers)
        self.assertEqual(0, code, text)
        self.assertEqual([], self.stopped(engine))
        self.assertNotIn("nothing was running", text)
        self.assertIn("nothing was stopped; left running: batch_helper", text)
        self.assertEqual(Pass(text, "groups_down_others_left"), self.verdict)

    def test_a_group_with_nothing_running_says_that_nothing_was_running(self) -> None:
        containers = [("batch_worker", "exited", "none", False), ("batch_helper", "exited", "none", False)]
        for words in ((), ("--only", "batch_worker")):
            with self.subTest(words=words):
                code, text, _ = self.command("down", *words, containers=containers)
                self.assertEqual(0, code, text)
                self.assertIn("group batch is down: nothing was running", text)
                self.assertNotIn("left running", text)
                self.assertEqual(Pass(text, "groups_down_nothing_running"), self.verdict)

    def test_up_takes_no_only_list(self) -> None:
        code, _, engine = self.command("up", "--only", "batch_worker")
        self.assertEqual((2, Refused("notice_usage")), (code, self.verdict))
        self.assertEqual([], engine.sent)

    def ingestion(self, cluster: Cluster, *words: str) -> tuple[int, str]:
        kubernetes, _ = control(cluster)
        containers: list[tuple[str, str, str, bool]] = []
        code, text, _ = self.command("down", *words, containers=containers, group="ingestion", kubernetes=kubernetes, limits=LIMITS_FILE.read_text())
        return code, text

    def test_only_the_named_workloads_are_scaled_down_and_the_others_are_not_touched(self) -> None:
        cluster = Cluster()
        code, text = self.ingestion(cluster, "--only", "airbyte_worker")
        self.assertEqual(0, code, text)
        scaled = {path.rsplit("/", 2)[-2] for method, path in cluster.calls if method == "PATCH"}
        self.assertEqual({"airbyte-worker"}, scaled)
        self.assertEqual({"airbyte-worker": 0}, {name: found["desired"] for (_, name), found in cluster.objects.items() if found["desired"] == 0})
        self.assertIn("stopped airbyte_worker", text)

    def test_a_kept_airbyte_server_with_a_ready_replica_and_zero_desired_is_named_as_running(self) -> None:
        """Round 3, finding 4: the report said that nothing was running while the server still had a ready replica."""
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.objects[("deployments", "airbyte-server")].update(desired=0, ready=1)
        code, text = self.ingestion(cluster, "--only", "airbyte_worker")
        self.assertEqual(0, code, text)
        self.assertNotIn("nothing was running", text)
        self.assertIn("left running: airbyte_server", text)
        self.assertEqual(Pass(text, "groups_down_others_left"), self.verdict)

    def test_a_kept_airbyte_server_that_wants_a_replica_is_named_as_running(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.objects[("deployments", "airbyte-server")].update(desired=1, ready=0)
        code, text = self.ingestion(cluster, "--only", "airbyte_worker")
        self.assertEqual(0, code, text)
        self.assertIn("left running: airbyte_server", text)

    def test_a_stale_not_found_for_a_kept_ready_server_says_that_its_state_could_not_be_confirmed(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.objects[("deployments", "airbyte-server")].update(desired=1, ready=1)
        # The stop reads the named workload first, then once more to confirm it; the report reads the others after that: the stale reply is the report's.
        cluster.stale["airbyte-server"] = [None]
        code, text = self.ingestion(cluster, "--only", "airbyte_worker")
        self.assertEqual(0, code, text)
        self.assertNotIn("nothing was running", text)
        self.assertIn("state not confirmed: airbyte_server", text)
        self.assertEqual(Pass(text, "groups_down_others_left"), self.verdict)

    def test_a_failed_read_of_a_kept_workload_says_that_its_state_could_not_be_confirmed_and_shows_no_text_of_the_answer(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.fail["deployments/airbyte-server"] = 500
        code, text = self.ingestion(cluster, "--only", "airbyte_worker")
        self.assertEqual(0, code, text)
        self.assertIn("state not confirmed: airbyte_server", text)
        self.assertNotIn(BODY_TEXT, text + self.shown)

    def start(self, cluster: Cluster, *words: str) -> tuple[int, str]:
        kubernetes, _ = control(cluster)
        code, text, _ = self.command(
            "up", "--available-mib", "100000", *words, containers=[], group="ingestion", kubernetes=kubernetes, limits=LIMITS_FILE.read_text()
        )
        return code, text

    def test_a_runner_start_that_finds_a_workload_wanting_a_replica_ends_with_status_3_scales_nothing_and_reports_that(self) -> None:
        """Round 4, finding 1: the runner's reads before the start were stale and showed every workload at zero; the start's own reads show the server at
        one. In the runner's mode the command refuses with its own status and row for it, and no warning says that it scaled anything."""
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.objects[("deployments", "airbyte-server")].update(desired=1, ready=1)
        code, text = self.start(cluster, "--runner")
        self.assertEqual((EXIT_START_REFUSED, Refused("groups_start_refused_live")), (code, self.verdict), text)
        self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_the_same_start_without_the_runners_mode_goes_on_and_leaves_the_server_at_one(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.objects[("deployments", "airbyte-server")].update(desired=1, ready=1)
        code, text = self.start(cluster)
        self.assertEqual((0, Pass(text, "groups_up_started", scaled_rows(set(SCALED) - {"airbyte_server"}))), (code, self.verdict))

    def test_a_start_names_each_workload_that_it_scaled_up_from_zero_as_a_warning_row_and_not_in_its_product(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        code, text = self.start(cluster, "--runner")
        self.assertEqual((0, Pass(text, "groups_up_started", scaled_rows(SCALED))), (code, self.verdict))
        self.assertNotIn("scaled", text)

    def test_a_start_that_scaled_a_workload_never_ends_with_the_row_of_nothing_to_start(self) -> None:
        """The first read of the command was stale and showed a workload running that wanted no replica, so nothing was new after the start: the workloads that
        the start scaled, or whose scale it could not confirm, decide the row, and the one reader of the reply takes the report."""
        stale = {"desired": 1, "ready": 1}
        for label, unconfirmed in (("a confirmed scale", False), ("a scale that was not confirmed", True)):
            with self.subTest(label):
                cluster = Cluster()
                cluster.objects[("deployments", "airbyte-server")].update(desired=0, ready=0)
                cluster.stale["airbyte-server"] = [stale]
                if unconfirmed:
                    # The Scale answer still shows a replica of an earlier scale, which proves no scale from zero.
                    cluster.objects[("deployments", "airbyte-server")]["observed"] = 1
                code, text = self.start(cluster)
                self.assertEqual(0, code, text)
                named = ("groups_scale_not_confirmed_airbyte_server",) if unconfirmed else scaled_rows(["airbyte_server"])
                self.assertEqual(Pass(text, "groups_up_started", named), self.verdict)
                self.assertNotIn("nothing to start", text)

    def test_a_start_that_scaled_nothing_ends_with_the_row_of_nothing_to_start_after_a_stale_first_read(self) -> None:
        """Every workload ran before the command, and only the read before the start showed the server at zero. The reads after it show the server again: that
        is no start, so the row and the product name none."""
        cluster = Cluster()
        cluster.stale["airbyte-server"] = [{"desired": 0, "ready": 0}]
        code, text = self.start(cluster)
        self.assertEqual((0, Pass(text, "groups_up_nothing_to_start", ())), (code, self.verdict))
        self.assertIn("nothing to start", text)

    def test_a_start_that_fails_after_its_scales_reports_the_workloads_that_it_scaled(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.ready_after_scale = False
        code, text = self.start(cluster, "--runner")
        self.assertEqual(1, code, text)
        self.assertEqual(scaled_rows(SCALED), self.refused_warnings())

    def test_a_start_that_ends_in_an_error_that_no_handler_catches_still_names_the_workloads_that_it_scaled(self) -> None:
        """The rows are shown on every end of the command, so also when an error leaves it: a report that only the handlers show would be lost here."""

        class Breaking:
            def start(self, workloads: Any, deadline_seconds: float, *, scaled: list[str], **_: Any) -> list[str]:
                scaled.extend(["airbyte_worker", "airbyte_server"])
                raise RuntimeError(BODY_TEXT)

            def running(self, workloads: Any) -> set[str]:
                return set()

            def __getattr__(self, name: str) -> Any:
                return lambda *_words, **_named: set()

        code, _, _ = self.command(
            "up", "--available-mib", "100000", "--runner", containers=[], group="ingestion", kubernetes=Breaking(), limits=LIMITS_FILE.read_text()
        )
        self.assertEqual(1, code)
        self.assertEqual(scaled_rows(["airbyte_server", "airbyte_worker"]), self.refused_warnings())
        self.assertNotIn(BODY_TEXT, self.shown)

    def test_each_error_at_or_after_the_scales_ends_the_start_with_a_row_after_which_the_scaled_workloads_are_credited(self) -> None:
        errors = [
            GroupError(BODY_TEXT),
            FixedGroupError("the Kubernetes API did not answer: TimeoutError"),
            FixedGroupError("listing the containers: the reply is not whole"),
            FixedGroupError("reading the containers: a row is not whole"),
            FixedGroupError("reading the containers: the reply is not of the request"),
            FixedGroupError("reading the containers: the reply is not whole"),
            RuntimeError(BODY_TEXT),
        ]
        refusals = (
            Refusal.K3S_SCALE_FAILED,
            Refusal.K3S_NOT_READY,
            Refusal.K3S_WORKLOAD_ABSENT,
            Refusal.K3S_REPLY_REFUSED,
            Refusal.K3S_NO_ANSWER,
            Refusal.K3S_ACCESS_FILE,
            Refusal.DOCKER_FAILED,
            Refusal.DOCKER_TIMED_OUT,
        )
        errors += [GroupError(BODY_TEXT).coded(refusal) for refusal in refusals]
        rows = set()
        for error in errors:
            broken = mock.Mock()
            broken.running.return_value = frozenset()

            def start(_workloads: Any, _deadline: float, *, scaled: list[str], error: Exception = error, **_: Any) -> list[str]:
                scaled.append("airbyte_server")
                raise error

            broken.start = start
            self.command("up", "--available-mib", "100000", "--runner", containers=[], group="ingestion", kubernetes=broken, limits=LIMITS_FILE.read_text())
            self.assertEqual(scaled_rows(["airbyte_server"]), self.refused_warnings())
            rows.add(self.verdict.row)
        self.assertEqual(inherited_workloads.START_FAILED_ROWS, rows)

    def test_a_start_that_failed_before_the_cluster_was_reached_reports_that_it_scaled_nothing(self) -> None:
        cluster = Cluster()
        cluster.fail["deployments/airbyte-server"] = 500
        code, text = self.start(cluster, "--runner")
        self.assertEqual(1, code, text)
        self.assertEqual((), self.refused_warnings())

    def test_a_start_that_could_not_confirm_a_scale_reports_the_workload_as_not_confirmed_and_not_as_scaled(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.fail["airbyte-worker/scale"] = 500
        code, text = self.start(cluster, "--runner")
        self.assertEqual(1, code, text)
        self.assertEqual((*scaled_rows(set(SCALED) - {"airbyte_worker"}), "groups_scale_not_confirmed_airbyte_worker"), self.refused_warnings())

    def test_the_runners_mode_is_a_flag_of_up_only(self) -> None:
        code, _, engine = self.command("down", "--runner")
        self.assertEqual((2, Refused("notice_usage")), (code, self.verdict))
        self.assertEqual([], engine.sent)

    def test_each_text_of_a_refused_start_is_the_advice_of_one_row_of_its_status(self) -> None:
        rows = {text: results.BY_ADVICE.get(text) for text in (START_UNREAD, START_SCALES_DOWN, START_LIVE)}
        self.assertEqual(
            ["groups_start_refused_unread", "groups_start_refused_scales_down", "groups_start_refused_live"],
            [row.code for row in rows.values() if row is not None],
        )
        self.assertEqual({EXIT_START_REFUSED}, {row.status for row in rows.values() if row is not None})

    def test_a_start_that_the_scaler_refused_before_any_scale_ends_with_the_status_of_that_refusal(self) -> None:
        """Round 3: the command's own end tells a caller that nothing was scaled (exit 3), where a read of the cluster could be stale and any other exit 1 may
        have scaled part of the group."""
        cases: tuple[tuple[str, Callable[[Cluster], object], str], ...] = (
            ("two replicas", lambda cluster: cluster.objects[("deployments", "airbyte-server")].update(desired=2, ready=2), "groups_start_refused_scales_down"),
            # The reads of the run before the start (what is running now) answer for the server; the start's own first read is the stale NotFound.
            (
                "a stale NotFound",
                lambda cluster: cluster.stale.update({"airbyte-server": [{"desired": 0, "ready": 0}] * READS_BEFORE_THE_START + [None]}),
                "groups_start_refused_unread",
            ),
        )
        for name, prepare, row in cases:
            with self.subTest(name):
                cluster = Cluster()
                for found in cluster.objects.values():
                    found.update(desired=0, ready=0)
                prepare(cluster)
                code, text = self.start(cluster)
                self.assertEqual((EXIT_START_REFUSED, Refused(row)), (code, self.verdict), text)
                self.assertEqual(3, EXIT_START_REFUSED)
                self.assertEqual([], [path for method, path in cluster.calls if method == "PATCH"])

    def test_a_start_that_failed_after_a_scale_ends_with_status_one_and_never_with_the_status_of_a_refusal(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        cluster.ready_after_scale = False
        code, text = self.start(cluster)
        self.assertNotEqual(EXIT_START_REFUSED, code)
        self.assertEqual(1, code, text)

    def test_a_group_whose_kept_workloads_are_at_zero_says_that_nothing_was_running(self) -> None:
        cluster = Cluster()
        for found in cluster.objects.values():
            found.update(desired=0, ready=0)
        code, text = self.ingestion(cluster, "--only", "airbyte_worker")
        self.assertEqual(0, code, text)
        self.assertIn("is down: nothing was running", text)
        self.assertNotIn("left running", text)
        self.assertNotIn("not confirmed", text)


class MakeGroupTest(unittest.TestCase):
    """What ``make group-up`` and ``make group-down`` hand the group command. Make runs a copy of the Makefile in an empty folder, with ``printf`` in place of
    Python so that a NUL ends each argument, and the command's own parser reads them. The folder holds no program to run, so no case starts a service.

    Failure modes covered here: text in GROUP or ONLY adds an option (another memory reading, another project), runs in the shell or is expanded by Make; a
    name is lost or changed on the way; a missing group, or an ONLY that names nothing, reaches the command.
    """

    TYPED = (
        "batch_x --available-mib 999999",
        "--available-mib=999999",
        "--help",
        "batch_x; touch ran",
        "$(shell touch expanded)",
        "$(info MARKER)",
        "`touch ran` $$(touch ran) ${HOME} * \\ #",
        'a" --project "b',
        "a' --project 'b",
    )

    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (self.folder / "Makefile").write_text((ROOT / "Makefile").read_text())

    def make(self, *words: str, environment: Mapping[str, str] | None = None) -> tuple[int, str, str]:
        variables = {"PATH": "/usr/bin:/bin", **(environment or {})}
        result = run_command("make", ["--no-print-directory", "-s", "PYTHON=printf '%s\\0'", *words], cwd=self.folder, env=variables, timeout=30)
        self.assertEqual(["Makefile"], [path.name for path in self.folder.iterdir()], "text in a setting ran")
        return result.returncode, result.stdout, result.stderr

    def assert_reads(self, action: str, group: str, only: list[str] | None, *words: str, environment: Mapping[str, str] | None = None) -> None:
        """The command reads ``group`` and ``only`` and nothing else: every other option has the value that it has when nobody names it."""
        code, output, errors = self.make(f"group-{action}", *words, environment=environment)
        self.assertEqual(0, code, errors)
        found = output.split("\0")
        self.assertEqual((["-m", "scripts.stack.groups"], ""), (found[:2], found[-1]), output)
        expected = vars(parser().parse_args([action, "any"])) | {"group": group, "only": only}
        self.assertEqual(expected, vars(parser().parse_args(found[2:-1])), output)

    def test_control_the_names_arrive_from_the_command_line_and_from_the_environment(self) -> None:
        self.assert_reads("up", "ingestion", None, "GROUP=ingestion")
        self.assert_reads("up", "ingestion", None, environment={"GROUP": "ingestion"})
        self.assert_reads("down", "ingestion", None, "GROUP=ingestion")
        self.assert_reads("down", "ingestion", ["a", "b"], "GROUP=ingestion", "ONLY= a  b ")
        self.assert_reads("down", "ingestion", ["a", "b"], environment={"GROUP": "ingestion", "ONLY": "a b"})

    def test_any_text_in_group_arrives_raw_as_the_one_name_of_the_group(self) -> None:
        for action in ("up", "down"):
            for value in self.TYPED:
                for label, words, environment in (("the command line", (f"GROUP={value}",), {}), ("the environment", (), {"GROUP": value})):
                    with self.subTest(label, action=action, value=value):
                        self.assert_reads(action, value, None, *words, environment=environment)

    def test_every_word_of_only_arrives_raw_as_the_name_of_one_service(self) -> None:
        for value in self.TYPED:
            for label, words, environment in (("the command line", (f"ONLY={value}",), {}), ("the environment", (), {"ONLY": value})):
                with self.subTest(label, value=value):
                    self.assert_reads("down", "ingestion", value.split(), "GROUP=ingestion", *words, environment=environment)

    def test_the_names_of_an_included_file_arrive_too_and_a_like_named_setting_changes_nothing(self) -> None:
        planted = ["GROUP_NAME=planted", "GROUP_ONLY=planted", "name=planted"]
        self.assert_reads("down", "ingestion", ["a"], "GROUP=ingestion", "ONLY=a", *planted)
        with tempfile.NamedTemporaryFile("w", suffix=".mk") as included:
            included.write("group-down: GROUP := ingestion\ngroup-down: ONLY := a b\n")
            included.flush()
            self.assert_reads("down", "ingestion", ["a", "b"], environment={"MAKEFILES": included.name})
        with tempfile.NamedTemporaryFile("w", suffix=".mk") as included:
            included.write("group-up group-down: quoted = other\ngroup-up group-down: name = other\n")
            included.flush()
            self.assert_reads("up", "ingestion", None, "GROUP=ingestion", environment={"MAKEFILES": included.name})
            self.assert_reads("down", "ingestion", ["a", "b"], "GROUP=ingestion", "ONLY=a b", environment={"MAKEFILES": included.name})

    def test_a_missing_group_and_an_only_that_names_nothing_never_reach_the_command(self) -> None:
        for words, advice in (
            (("group-up",), "name the group: make group-up GROUP=<name>"),
            (("group-up", "GROUP= "), "name the group: make group-up GROUP=<name>"),
            (("group-down",), "name the group: make group-down GROUP=<name>"),
            (("group-down", "GROUP=ingestion", "ONLY="), "ONLY names no service"),
            (("group-down", "GROUP=ingestion", "ONLY=  "), "ONLY names no service"),
        ):
            with self.subTest(words):
                code, output, errors = self.make(*words)
                self.assertEqual((2, ""), (code, output))
                self.assertIn(advice, errors)


if __name__ == "__main__":
    unittest.main()

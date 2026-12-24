"""The Dagster runner stops its schedule only on a fresh RUNNING read, searches only what a lookup really named, and starts nothing after a stop.

The runner stays untracked, so each test skips when it is not on this machine. The stand-in of ``tests/fast/dagster_state_support.py`` answers for the stack.

Failure modes covered here:

- The stop of the schedule case uses the ID that was read before the start. A first workspace read that fails, or that has no usable ID, then spends the one
  stop on nothing, and the clean-up leaves the schedule running.
- The stop of the schedule case is sent while no read says RUNNING with a usable ID.
- A stop whose reply comes after the stop's deadline counts, or is recorded as never sent.
- The wrong-password search passes while the lookup of the daemon's container failed, named no container or more than one, or printed more than one ID,
  such as a warning that holds the password.
- An earlier lookup of the wrong-password case, such as one health poll's, prints a password and the case passes because its last lookup is clean.
- A health read of the wrong-password window fails, so the daemon may have been healthy then, and the case passes as never healthy once the later
  diagnostics succeed.
- A search inspects a container that its lookup did not name, such as another one that happens to answer to a stand-in name.
- A stop that arrives while the runner prepares a command still lets it start: while the configuration or the run's binding loads before the host is looked
  up, while the arguments of an SSH command or the environment of a local one are built, or while the connection of a local request opens.
- After a stop, a local probe or request opens a TCP connection, or a probe whose connection opened as the stop arrived still sends its GET.
- After a stop, a command of the clean-up does not start.
- A warning that SSH adds on the error output becomes part of a password that the host's file holds, so the search looks for a text that is in no output and
  passes while the password is in one. A reply in another form than the one line of a generated password is taken as the password.
"""

from __future__ import annotations

import contextlib
import io
import json
import signal
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from tests.e2e import run_record
from tests.fast import docker_gate, host_target, run_registry, run_save
from tests.fast.dagster_state_support import RUN, SCHEDULE, UNVERIFIED, Clock, Dagster, RunnerCase, flags_of, launches_bytes
from tests.fast.gate_stand_in import RUN as GATE_RUN
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import ABSENT, present
from tests.fast.test_runner_dagster_environment import ContainersWithAnEnvironment


def observed(saved: list[dict[str, Any]], case: str) -> dict[str, Any]:
    return next(item for item in saved[0]["observations"] if item["case"] == case)


class StrictStops(Dagster):
    """A stop with no ID of a schedule is refused, as Dagster refuses it, and counted."""

    unknown_stops = 0

    def answer(self, query: str) -> dict[str, Any]:
        if "stopRunningSchedule" in query and 'id: "id-of-' not in query:
            self.unknown_stops += 1
            return {"stopRunningSchedule": {"__typename": "PythonError"}}
        return super().answer(query)

    def rewritten(self, text: str, change: Callable[[dict[str, Any]], None]) -> str:
        reply = json.loads(text)
        repository = reply["data"]["workspaceOrError"]["locationEntries"][0]["locationOrLoadError"]["repositories"][0]
        change(next(item for item in repository["schedules"] if item["name"] == SCHEDULE)["scheduleState"])
        return json.dumps(reply)


class FirstReadHasNoUsableID(StrictStops):
    """The first read of the workspace answers HTTP 503, or its state of the schedule has an empty ID or none."""

    shape = "HTTP 503"
    workspace_reads = 0

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        status, text = super().http(port, path, body, timeout)
        if "workspaceOrError" not in body:
            return status, text
        self.workspace_reads += 1
        if self.workspace_reads > 1:
            return status, text
        if self.shape == "HTTP 503":
            return 503, ""
        return status, self.rewritten(text, lambda state: state.update(id="" if self.shape == "empty ID" else None))


class NoUsableIDOnceStarted(StrictStops):
    """Once the schedule was started, no read gives a usable ID of its state."""

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        status, text = super().http(port, path, body, timeout)
        if "workspaceOrError" not in body or not self.starts:
            return status, text
        return status, self.rewritten(text, lambda state: state.update(id=""))


class LateReplyToTheFirstStop(Dagster):
    """The first stop takes effect, and its reply arrives after the stop's deadline."""

    def answer(self, query: str) -> dict[str, Any]:
        reply = super().answer(query)
        if "stopRunningSchedule" in query and self.stop_requests == 1:
            self.clock.now += 61
        return reply


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class OneStopForBothPaths(RunnerCase):
    def test_a_first_read_with_no_usable_id_leaves_the_stop_to_the_read_that_precedes_it(self) -> None:
        for shape in ("HTTP 503", "empty ID", "no ID"):
            with self.subTest(shape=shape):
                dagster = FirstReadHasNoUsableID(self.clock)
                dagster.shape = shape
                _, saved = self.main_run(dagster, "host", "schedule")
                # Two stops: the case's own, and the clean-up's for the second start.
                self.assertEqual((0, 2, "STOPPED"), (dagster.unknown_stops, dagster.stop_requests, dagster.status[SCHEDULE]))
                self.assertTrue(observed(saved, "schedule left stopped")["passed"])
                self.assertEqual([True, True], [observed(saved, case)["passed"] for case in ("schedule stopped", "schedule started again")])

    def test_neither_stop_is_sent_without_a_running_read_that_has_a_usable_id(self) -> None:
        dagster = NoUsableIDOnceStarted(self.clock)
        result, saved = self.main_run(dagster, "host", "schedule")
        self.assertEqual((0, 0, "RUNNING"), (dagster.stop_requests, dagster.unknown_stops, dagster.status[SCHEDULE]))
        self.assertTrue(flags_of(saved, "schedule stopped")["no stop was sent"])
        self.assertFalse(observed(saved, "schedule left stopped")["passed"])
        self.assertEqual(1, result)

    def test_a_stop_whose_reply_comes_after_its_deadline_is_recorded_as_sent_and_unanswered(self) -> None:
        dagster = LateReplyToTheFirstStop(self.clock)
        _, saved = self.main_run(dagster, "host", "schedule")
        stopped = observed(saved, "schedule stopped")
        self.assertTrue(flags_of(saved, "schedule stopped")["the stop was sent and not answered"])
        self.assertFalse(stopped["passed"])
        self.assertEqual((1, "STOPPED"), (dagster.stop_requests, dagster.status[SCHEDULE]))
        self.assertTrue(observed(saved, "schedule left stopped")["passed"])


NAMED = "0" * 64
ANOTHER = "1" * 64


class AnythingAnswersToNone(ContainersWithAnEnvironment):
    """The quiet lookup of a container answers as ``lookup`` says while ``broken`` holds. A stand-in name that is no container, such as ``none``, answers an
    inspection with another container's configuration, and every inspected name is kept."""

    lookup: tuple[int, str] = (0, f"{NAMED}\n")
    broken = False

    def __init__(self, clock: Clock, **settings: Any) -> None:
        super().__init__(clock, **settings)
        self.inspected: list[str] = []

    def answered(self) -> tuple[int, str]:
        code, output = self.lookup
        return code, output.replace("<password>", self.password)

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if args[:2] == ["docker", "inspect"]:
            self.inspected.append(args[-1])
        if self.broken and "--quiet" in args and "ps" in args:
            return self.answered()
        return super().run(args, **options)


class BrokenFromTheSearchOn(AnythingAnswersToNone):
    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        self.broken = self.broken or ("config" in args and "compose" in args)
        return super().run(args, **options)


class BrokenWithTheWrongPassword(AnythingAnswersToNone):
    """The daemon is never healthy while it runs with the wrong password. ``<wrong>`` in the lookup's answer stands for that password, which the stand-in reads
    from the folder that the recreation names."""

    wrong = ""

    def answered(self) -> tuple[int, str]:
        code, output = super().answered()
        return code, output.replace("<wrong>", self.wrong)

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if "up" in args:
            folder = (options.get("env") or {}).get("SECRETS_DIR")
            self.broken = folder is not None
            if folder is not None:
                self.wrong = (Path(folder) / "postgres" / "dagster.password").read_text()
        if self.broken and args[:2] == ["docker", "inspect"] and "Health" in args[-2]:
            self.inspected.append(args[-1])
            return 0, "unhealthy\n"
        return super().run(args, **options)


class UnhealthyBeforeTheCase(BrokenWithTheWrongPassword):
    """The daemon is unhealthy and its log holds the refusal already when the case begins: only the one-off's answer tells that nothing was tried."""

    broken = True


class RecreationFails(BrokenWithTheWrongPassword):
    """The recreation with the wrong password ends with an error, and all that is read afterwards looks like the wanted failure."""

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        code, output = super().run(args, **options)
        return (1 if "up" in args and (options.get("env") or {}).get("SECRETS_DIR") else code), output


class OneEarlyPollHoldsAPassword(BrokenWithTheWrongPassword):
    """The first read of one kind in the daemon's health polls prints a password, and every later read is clean. ``poll`` names the read: the quiet lookup
    of the container, or the inspection of its health. ``whose`` names the password: the wrong one or the right one."""

    poll, whose = "lookup", "wrong"
    planted = 0

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        code, output = super().run(args, **options)
        of_the_poll = "--quiet" in args and "ps" in args if self.poll == "lookup" else args[:2] == ["docker", "inspect"] and "Health" in args[-2]
        if self.broken and of_the_poll and not self.planted:
            self.planted += 1
            return code, f"{output}warning: {self.wrong if self.whose == 'wrong' else self.password}\n"
        return code, output


class HealthReadsFailInTheWindow(BrokenWithTheWrongPassword):
    """While the daemon runs with the wrong password, until the case reads its logs, health reads fail: the lookup of the container or the inspection of its
    health, every one of them or only the first. Every diagnostic after the window succeeds."""

    read, only_first = "lookup", False
    window = False
    failed_reads = 0

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        code, output = super().run(args, **options)
        if "up" in args:
            self.window = (options.get("env") or {}).get("SECRETS_DIR") is not None
        if "logs" in args:
            self.window = False
        of_the_read = "--quiet" in args and "ps" in args if self.read == "lookup" else args[:2] == ["docker", "inspect"] and "Health" in args[-2]
        if self.window and of_the_read and not (self.only_first and self.failed_reads):
            self.failed_reads += 1
            return 1, "Error response from daemon: no such object\n"
        return code, output


# Each lookup that names no one container: what it is, its exit code and its output.
NO_ONE_CONTAINER = (
    ("a warning after the ID", 0, f"{NAMED}\nwarning: <wrong><password>\n"),
    ("a failed lookup that printed an ID", 1, f"{NAMED}\n"),
    ("a failed lookup that printed nothing", 1, ""),
    ("two IDs", 0, f"{NAMED}\n{ANOTHER}\n"),
    ("no container", 0, ""),
)


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class LookupsThatFeedASearch(RunnerCase):
    def wrong_password_run(
        self, lookup: tuple[int, str], world: type[BrokenWithTheWrongPassword] = BrokenWithTheWrongPassword, given: tuple[int, list[str]] = (0, [])
    ) -> tuple[Any, Any]:
        with tempfile.TemporaryDirectory() as folder:
            scratch = Path(folder)
            (scratch / "secrets" / "postgres").mkdir(parents=True)
            (scratch / "secrets" / "postgres" / "postgres.password").write_text("synthetic-administrator")
            stack, dagster = self.stack(world)
            dagster.lookup, dagster.secrets_directory = lookup, str(scratch / "secrets")
            with mock.patch.object(self.runner, "WRONG_PASSWORD_LOG", "a log line"), self.recreated_in_place(given):
                self.runner.wrong_password(stack, scratch)
        return stack, dagster

    def test_the_wrong_password_case_passes_on_a_lookup_that_names_its_one_container(self) -> None:
        stack, _ = self.wrong_password_run((0, f"{NAMED}\n"))
        self.assertEqual([], self.failed(stack))

    def test_the_wrong_password_case_fails_when_the_recreation_with_the_wrong_file_failed(self) -> None:
        stack, _ = self.wrong_password_run((0, f"{NAMED}\n"), RecreationFails)
        self.assertEqual(["daemon with a wrong database password"], self.failed(stack))

    def test_the_wrong_password_file_belongs_to_the_daemon_s_user_or_the_case_fails(self) -> None:
        # On Linux a file of this computer's user gives the daemon "Permission denied", so PostgreSQL never sees the wrong password.
        stack, dagster = self.wrong_password_run((0, f"{NAMED}\n"))
        self.assertEqual([(f"{dagster.project}-wrong", [((0, 0), "postgres/postgres.password"), ((10001, 10001), "postgres/dagster.password")])], self.given)
        for given in ((1, []), (0, ["dagster"])):
            with self.subTest(given=given):
                stack, dagster = self.wrong_password_run((0, f"{NAMED}\n"), UnhealthyBeforeTheCase, given)
                self.assertEqual(["daemon with a wrong database password"], self.failed(stack))
                said = self.flags(stack, "daemon with a wrong database password")
                self.assertEqual({"the wrong file has the host's owner and mode": False}, {name: said[name] for name in said if "owner" in name})
                self.assertEqual("", dagster.wrong, "no service starts with a file of another owner")

    def test_the_owner_of_the_password_file_is_read_in_the_words_of_the_computer_s_own_stat(self) -> None:
        # The words of macOS fail on Linux, where the check of a local run then failed though the file was right.
        for platform, words in (("darwin", ("-f", "%Lp %u")), ("linux", ("-c", "%a %u"))):
            with self.subTest(platform=platform):
                stack, _ = self.stack(BrokenWithTheWrongPassword)
                sent: list[list[str]] = []

                def run(args: list[str], sent: list[list[str]] = sent, **_: Any) -> tuple[int, str]:
                    sent.append(args)
                    return 0, "400 10001\n"

                stack.run = run
                with mock.patch.object(self.runner, "sys", SimpleNamespace(platform=platform)):
                    self.runner.non_root_user(stack)
                self.assertIn(["stat", *words, "/opt/platform/secrets/postgres/dagster.password"], sent)
                self.assertNotIn("password file of the account", self.failed(stack))

    def test_the_wrong_password_case_fails_unless_the_lookup_names_its_one_container(self) -> None:
        for what, code, output in NO_ONE_CONTAINER:
            with self.subTest(lookup=what):
                stack, dagster = self.wrong_password_run((code, output))
                self.assertEqual(["daemon with a wrong database password"], self.failed(stack))
                said = self.flags(stack, "daemon with a wrong database password")
                self.assertEqual((False, False), (said["the container lookup named one container"], said["container inspect read"]))
                self.assertEqual((True, True), (said["compose logs read"], said["compose ps read"]))
                warned = "<wrong>" in output
                self.assertEqual((warned, warned), (said["the wrong password is in an output"], said["the right password is in an output"]))
                self.assertTrue(dagster.wrong)
                self.assertNotIn(dagster.wrong, "\n".join([self.text(stack, "daemon with a wrong database password"), *stack.log]))
                self.assertEqual([], [name for name in dagster.inspected if name != NAMED])

    def test_a_password_in_one_early_health_poll_fails_the_case_although_the_last_lookup_is_clean(self) -> None:
        for poll in ("lookup", "inspect"):
            for whose in ("wrong", "right"):
                with self.subTest(poll=poll, whose=whose):
                    world = type("Planted", (OneEarlyPollHoldsAPassword,), {"poll": poll, "whose": whose})
                    stack, dagster = self.wrong_password_run((0, f"{NAMED}\n"), world)
                    self.assertEqual(1, dagster.planted, "no early poll was reached")
                    self.assertEqual(["daemon with a wrong database password"], self.failed(stack))
                    said = self.flags(stack, "daemon with a wrong database password")
                    seen = (said["the wrong password is in an output"], said["the right password is in an output"])
                    self.assertEqual((whose == "wrong", whose == "right"), seen)
                    self.assertNotIn(dagster.wrong, "\n".join([self.text(stack, "daemon with a wrong database password"), *stack.log]))

    def test_a_health_read_that_fails_in_the_wrong_password_window_fails_the_case(self) -> None:
        for read in ("lookup", "inspect"):
            for only_first in (False, True):
                with self.subTest(read=read, only_first=only_first):
                    world = type("Failing", (HealthReadsFailInTheWindow,), {"read": read, "only_first": only_first})
                    stack, dagster = self.wrong_password_run((0, f"{NAMED}\n"), world)
                    self.assertTrue(dagster.failed_reads, "no health read of the window failed")
                    self.assertEqual(["daemon with a wrong database password"], self.failed(stack))
                    said = self.flags(stack, "daemon with a wrong database password")
                    self.assertEqual((False, True, True), (said["every health sample was read"], said["compose logs read"], said["container inspect read"]))

    def test_the_search_inspects_no_container_that_its_lookup_did_not_name(self) -> None:
        for what, code, output in NO_ONE_CONTAINER:
            with self.subTest(lookup=what):
                stack, dagster = self.stack(BrokenFromTheSearchOn)
                dagster.lookup = (code, output.replace("<wrong>", ""))
                self.runner.no_password_in_text(stack, [])
                self.assertEqual(["no password outside its file"], self.failed(stack))
                self.assertFalse(self.flags(stack, "no password outside its file")["each container configuration is read and valid"])
                self.assertEqual([], dagster.inspected)


def signal_while_built(*_: Any, **__: Any) -> dict[str, str]:
    """A command's environment, during whose building SIGTERM arrives."""
    signal.raise_signal(signal.SIGTERM)
    return {}


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class LaunchBoundary(RunnerCase):
    def setUp(self) -> None:
        super().setUp()
        self.launched: list[list[str]] = []

    def execute(self, program: str, arguments: list[str], **options: Any) -> SimpleNamespace:
        self.launched.append([program, *arguments])
        return SimpleNamespace(stdout="", stderr="", returncode=0)

    def remote(self) -> Any:
        """The runner's own host target, with no discovery."""
        remote = object.__new__(self.runner.Remote)
        remote.machine = host_target.Machine("host", "run")
        remote.compose_directory, remote.secrets_directory, remote.project = "/compose", "/secrets", ""
        return remote

    @contextlib.contextmanager
    def stack_under_stop(self, target: Any) -> Any:
        """A stack under the shared stop rule. A signal raised in the block is delivered where it lands, as the rule delivers it in a run's steps."""
        with tempfile.TemporaryDirectory() as folder, run_save.stop_rule(), mock.patch.object(self.runner, "run_bytes", launches_bytes(self.execute)):
            stack = self.runner.Stack(target, self.record(), [])
            stack.port, stack.registry = 3001, run_registry.Registry(Path(folder), RUN)
            yield stack

    def stop(self) -> None:
        with contextlib.suppress(run_save.Stopped):
            signal.raise_signal(signal.SIGTERM)

    def assert_nothing_started(self) -> None:
        self.assertEqual([], self.launched)

    def test_a_stop_while_ssh_arguments_are_prepared_starts_no_command(self) -> None:
        def prepare(*_: object) -> list[str]:
            signal.raise_signal(signal.SIGTERM)
            return []

        with mock.patch.object(host_target, "ssh_arguments", prepare), self.stack_under_stop(self.remote()) as stack:
            with contextlib.suppress(KeyboardInterrupt):
                stack.compose_change("restart of dagster_daemon", "restart", "dagster_daemon")
            self.assert_nothing_started()

    def test_a_stop_while_a_local_commands_environment_is_built_starts_no_command(self) -> None:
        record, project = gate_record(), f"dagster-{GATE_RUN}"
        # The one launch path registers the project before an ``up``: an unregistered one is refused before its environment is built.
        record.add("container", run_registry.generated_container(project, "dagster_daemon"), f"{run_registry.COMPOSE_LABEL}={project}")
        target = self.runner.Local(Path("/compose"), Path("/secrets"), project, record)
        # The local target's environment is the Docker step gate's own (``Gate.environment``, round 7; before: ``run_registry.docker_env``).
        with mock.patch.object(docker_gate.Gate, "environment", signal_while_built), self.stack_under_stop(target) as stack:
            with contextlib.suppress(KeyboardInterrupt):
                stack.compose_change("recreate of the daemon", "up", "--detach", "dagster_daemon", env={"SECRETS_DIR": "/other"})
            self.assert_nothing_started()

    def test_a_stop_while_a_local_request_connects_sends_no_start(self) -> None:
        connection = mock.MagicMock()
        connection.connect.side_effect = lambda: signal.raise_signal(signal.SIGTERM)
        connection.getresponse.return_value = SimpleNamespace(status=200, read=lambda: b"{}")
        target = self.runner.Local(Path("/compose"), Path("/secrets"), "project", gate_record())
        with mock.patch.object(self.runner.http.client, "HTTPConnection", return_value=connection), self.stack_under_stop(target) as stack:
            with contextlib.suppress(KeyboardInterrupt):
                self.runner.start_schedule(stack)
            self.assertEqual(0, connection.request.call_count)

    def local_requests(self) -> tuple[tuple[str, Callable[[Any], object]], ...]:
        return (
            ("the probe of an address", lambda stack: stack.probe("192.0.2.1", 3001, "/server_info")),
            ("the target's own probe", lambda stack: stack.target.probe("192.0.2.1", 3001, "/server_info")),
            ("the target's own request", lambda stack: stack.target.http(3001, "/server_info")),
        )

    def test_after_a_stop_no_local_probe_or_request_opens_a_connection(self) -> None:
        for path, action in self.local_requests():
            target = self.runner.Local(Path("/compose"), Path("/secrets"), "project", gate_record())
            with (
                self.subTest(path=path),
                mock.patch.object(self.runner.socket, "create_connection") as opened,
                mock.patch.object(self.runner.http.client, "HTTPConnection") as made,
                self.stack_under_stop(target) as stack,
            ):
                self.stop()
                with contextlib.suppress(KeyboardInterrupt):
                    action(stack)
                self.assertEqual((0, 0, 0), (opened.call_count, made.return_value.connect.call_count, made.return_value.request.call_count))

    def test_a_stop_while_a_probe_connects_sends_no_request_on_that_connection(self) -> None:
        link = mock.MagicMock()

        def connect(*_: Any, **__: Any) -> Any:
            signal.raise_signal(signal.SIGTERM)
            return link

        target = self.runner.Local(Path("/compose"), Path("/secrets"), "project", gate_record())
        opening = mock.patch.object(self.runner.socket, "create_connection", connect)
        with opening, self.stack_under_stop(target) as stack, contextlib.suppress(KeyboardInterrupt):
            stack.probe("192.0.2.1", 3001, "/server_info")
        self.assertEqual(0, link.__enter__.return_value.sendall.call_count)

    def test_no_other_path_starts_a_command_after_a_stop(self) -> None:
        def create(stack: Any) -> None:
            stack.build("build of the image", stack.registry.add("image", f"surgical-risk-test:{RUN}"), "/nonexistent")

        paths: tuple[tuple[str, Callable[[Any], object]], ...] = (
            ("a creation of the local mode", create),
            ("the preflight", lambda stack: self.runner.preflight(stack.record, gate_record())),
            ("the discovery of the host's addresses", lambda stack: stack.target.addresses()),
        )
        for path, action in paths:
            # The real argument builder makes the run's folder in the repository.
            with self.subTest(path=path), mock.patch.object(host_target, "ssh_arguments", return_value=[]), self.stack_under_stop(self.remote()) as stack:
                self.stop()
                with contextlib.suppress(KeyboardInterrupt):
                    action(stack)
                self.assert_nothing_started()
                self.assertEqual([], [entry for entry in stack.registry.entries() if stack.registry.cleared(entry) or stack.registry.owns(entry)])

    def test_a_command_of_the_cleanup_still_starts_after_a_stop(self) -> None:
        with mock.patch.object(host_target, "ssh_arguments", return_value=[]), self.stack_under_stop(self.remote()) as stack:
            self.stop()
            with run_save.cleanup(lambda: stack.compose_change("start of the code location", "start", "dagster_code_location")):
                pass
            self.assertEqual(1, len(self.launched))

    def looked_up_host_run(self, signalled: str) -> tuple[int, list[list[str]], str]:
        """The host mode with the runner's own host target: its exit code, each command that the discovery and the runner started, and the record's outcome.
        SIGTERM arrives while the step that ``signalled`` names runs."""
        self.launched = []

        def step(name: str, result: Any) -> Callable[..., Any]:
            def run(*args: Any) -> Any:
                if name == signalled:
                    signal.raise_signal(signal.SIGTERM)
                return result

            return run

        peer = {"HostName": "platform-dev", "Online": True, "Tags": ["tag:surgical-host"], "DNSName": "platform-dev.test.ts.net.", "ID": "n1"}

        def discover(program: str, arguments: list[str], **options: Any) -> SimpleNamespace:
            self.launched.append(["the discovery", *arguments])
            return SimpleNamespace(stdout=json.dumps({"Peer": {"one": peer}}).encode(), stderr=b"", returncode=0)

        with (
            tempfile.TemporaryDirectory() as folder,
            mock.patch.object(self.runner, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(self.runner, "ROOT", Path(folder)),
            mock.patch.object(host_target, "load_configuration", step("configuration", {"ENVIRONMENT": "dev"})),
            mock.patch.object(host_target, "load_run", step("binding", SimpleNamespace(run_id="run"))),
            mock.patch.object(host_target, "ssh_arguments", return_value=[]),
            mock.patch.object(self.runner, "run_bytes", launches_bytes(self.execute)),
            mock.patch("scripts.infra.host.run_bytes", discover),
            mock.patch.object(self.runner.sys, "argv", ["stack_dagster", "host", "memory"]),
            mock.patch.object(run_record, "ROOT", Path(folder)),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            code = self.runner.main()
            [saved] = [json.loads(path.read_text()) for path in Path(folder).glob("runs/*/record.json")]
        return code, [command for command in self.launched if command[0] != "git"], saved["outcome"]

    def test_a_stop_while_the_host_is_looked_up_starts_no_status_command(self) -> None:
        _, started, _ = self.looked_up_host_run("nothing")
        self.assertEqual(["the discovery", "status", "--json"], started[0])
        for signalled in ("configuration", "binding"):
            with self.subTest(signalled=signalled):
                self.assertEqual((1, [], UNVERIFIED), self.looked_up_host_run(signalled))


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class HostPasswordReference(RunnerCase):
    """The password that the search looks for is the standard output of the read of the host's file, in the one form of a generated password."""

    PASSWORD = "synthetic-" + "a1B2_c3D4-" * 3
    WARNING = "Warning: Permanently added 'host' (ED25519) to the list of known hosts.\n"

    def read_through_ssh(self, stdout: str, stderr: str = WARNING, code: int = 0) -> str:
        remote = object.__new__(self.runner.Remote)
        remote.machine = host_target.Machine("host", "run")
        remote.compose_directory, remote.secrets_directory, remote.project = "/compose", "/secrets", ""
        done = SimpleNamespace(returncode=code, stdout=stdout, stderr=stderr)
        with (
            mock.patch.object(host_target, "ssh_arguments", return_value=[]),
            mock.patch.object(self.runner, "run_bytes", launches_bytes(lambda *_, **__: done)),
        ):
            record = self.runner.Record(feature="fast test", slug="fast_test", rerun="none")
            return str(self.runner.Stack(remote, record, []).password("dagster"))

    def test_a_warning_on_the_error_output_is_no_part_of_the_password(self) -> None:
        for stdout in (self.PASSWORD, f"{self.PASSWORD}\n"):
            with self.subTest(newline=stdout.endswith("\n")):
                self.assertEqual(self.PASSWORD, self.read_through_ssh(stdout))

    def test_a_reply_in_another_form_than_one_generated_password_is_refused(self) -> None:
        shapes = (
            ("nothing", ""),
            ("a second line", f"{self.PASSWORD}\nmessage of the day\n"),
            ("a blank first line", f"\n{self.PASSWORD}\n"),
            ("a space", f"{self.PASSWORD} \n"),
            ("a short value", "abc\n"),
        )
        for what, stdout in shapes:
            with self.subTest(what):
                with self.assertRaises(RuntimeError) as refused:
                    self.read_through_ssh(stdout)
                self.assertNotIn(self.PASSWORD, str(refused.exception))
        with self.assertRaises(RuntimeError):
            self.read_through_ssh(f"{self.PASSWORD}\n", code=1)


if __name__ == "__main__":
    unittest.main()

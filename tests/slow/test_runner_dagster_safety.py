"""The Dagster runner saves no raw diagnostic, touches only its own local resources, sends each undo once and passes only after the final stop check.

The runner stays untracked, so each test skips when it is not on this machine. The stand-in of ``tests/fast/dagster_state_support.py`` answers for the stack.

Failure modes covered here:

- A container's log, a command's error output or a reply's raw text reaches log.txt, record.json or the console: through the logged call, an observation,
  the error that ended a run or a clean-up, or the build of the local image.
- Local mode removes a container, volume, network or image tag that an earlier run left, or sends a removal when this run created nothing.
- A change of the local mode is not listed before it is sent, so a stop in the middle of it says that nothing is pending.
- A listing that fails counts as "nothing left", and a resource that was not seen gone is recorded as removed.
- A stop arrives while an undo is on its way, and the clean-up sends the same undo again. A stop is sent for a start that was not read back, which uses up
  the one stop before there is anything to stop.
- The search for the password passes when the rendered Compose configuration or a container's configuration was not read, or is no valid answer.
- The record is written, or the result printed, as pass before the last reading of the stop request.
- Address discovery runs its second command after a stop.
- A password in an HTTP reply (the health path's, a GraphQL answer, the first line of another address's answer or a failed request of the host's helper) is
  not searched, so the search passes while a reply holds it.
- A command's label carries an argument, such as a path under the temporary folder, into the log or the record. A comparison that fails saves the value that it
  read. A case selector that names no case is saved with the record, and a run in which no case ran passes.
- Two local runs get one name, and the later one removes what the earlier one made. A name is taken as free on a listing that failed.
- The search for the password passes when the container logs or the container listing could not be read, or it never sees what the quiet lookup of a container
  printed.
- The search for the password passes on a log or a container listing that is empty or cut though its read exited 0, or on a password that a JSON text writes
  with an escape.
- A listing of the inbox that ends early, a GraphQL reply that is no answer or a probe of an address that did not run counts as "no file", "not loaded" or
  "no answer".
- After a lost start reply, a read with a state ID and no RUNNING status spends the one stop before the start takes effect.
"""

from __future__ import annotations

import contextlib
import errno
import http.client
import io
import json
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.process import run_command
from tests.e2e import run_record
from tests.fast import host_target, run_minimal, run_registry, run_save
from tests.fast.dagster_state_support import RUN, SCHEDULE, Clock, Dagster, RunnerCase, launches_bytes
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import ABSENT, present
from tests.fast.test_runner_dagster_environment import LISTING, ContainersWithAnEnvironment
from tests.fast.test_runner_dagster_stop import LostStartReply


class RunnerMain(RunnerCase):
    def run_main(self, arguments: list[str], patches: dict[str, Any], console: io.StringIO | None = None) -> tuple[int | str, dict[str, str]]:
        """The runner's ``main`` with ``patches``: its result and each text that it left, the console and every file of its run folder."""
        output = io.StringIO() if console is None else console
        with tempfile.TemporaryDirectory() as folder, contextlib.ExitStack() as held:
            held.enter_context(mock.patch.object(self.runner, "ROOT", Path(folder)))
            held.enter_context(mock.patch.object(self.runner, "recorded_state", lambda _: ("a" * 40, "b" * 64)))
            held.enter_context(mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN)))
            held.enter_context(mock.patch.object(run_record, "ROOT", Path(folder)))
            held.enter_context(mock.patch.object(self.runner.sys, "argv", ["stack_dagster", *arguments]))
            held.enter_context(contextlib.redirect_stdout(output))
            held.enter_context(mock.patch.object(host_target.HostTarget, "machine", return_value=None))
            for name, value in patches.items():
                held.enter_context(mock.patch.object(self.runner, name, value))
            result: int | str
            try:
                result = self.runner.main()
            except KeyboardInterrupt:
                result = "KeyboardInterrupt"
            # The copy of the runner's source holds the source's own text, never a value that the stack gave.
            texts = {path.name: path.read_text() for path in Path(folder).glob("runs/*/*") if not path.name.endswith(".py.txt")}
        return result, texts | {"console": output.getvalue()}

    def host(self, dagster: Dagster, cases: str, console: io.StringIO | None = None) -> tuple[int | str, dict[str, str], dict[str, Any]]:
        done = SimpleNamespace(stdout="", stderr="", returncode=0)
        result, texts = self.run_main(["host", cases], {"Remote": lambda *_: dagster, "run_bytes": launches_bytes(lambda *args, **options: done)}, console)
        return result, texts, json.loads(texts["record.json"])

    def observed(self, record: dict[str, Any], case: str) -> str:
        return str(next(item["observed"] for item in record["observations"] if item["case"] == case))

    def answers(self, record: dict[str, Any], case: str) -> dict[str, bool]:
        return dict(next(item for item in record["observations"] if item["case"] == case)["values"].get("flags", {}))

    def held(self, record: dict[str, Any], case: str) -> bool:
        return bool(next(item for item in record["observations"] if item["case"] == case)["passed"])

    def assert_nowhere(self, secret: str, texts: dict[str, str]) -> None:
        self.assertEqual([], [name for name, text in texts.items() if secret in text])


class Planted(ContainersWithAnEnvironment):
    """One kind of raw diagnostic carries a synthetic secret."""

    def noise(self) -> str:
        return f"loader: ignored environment setting: {self.secret}"


class ContainerLogsHoldIt(Planted):
    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if "logs" in args:
            return 0, f"SYNTHETIC_API_TOKEN={self.secret}\nSYNTHETIC_DAGSTER_PG={self.password}\n"
        return super().run(args, **options)


class MetadataCommandEchoesIt(Planted):
    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if "exec" in args and "/run/dagster/pgpass" in args[-1]:
            return 0, f"600 dagster\ntmpfs\n{self.noise()}\n"
        return super().run(args, **options)


class RestartAndStartEchoIt(Planted):
    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        code, output = (0, "") if "up" in args else super().run(args, **options)
        if "up" in args or "restart" in args or "stop" in args:
            return code, f"{output}{self.noise()}\n"
        return code, output


class HealthEchoesIt(Planted):
    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if args[:2] == ["docker", "inspect"] and "Health" in args[3]:
            return 0, f"{self.noise()}\n"
        return super().run(args, **options)


class ReplyNamesCarryIt(Planted):
    def answer(self, query: str) -> dict[str, Any]:
        reply = super().answer(query)
        if "startSchedule" in query:
            return {"startSchedule": {"__typename": self.noise()}}
        if "stopRunningSchedule" in query:
            return {"stopRunningSchedule": {"__typename": "ScheduleStateResult", "scheduleState": {"status": self.noise()}}}
        return reply


class AnErrorCarriesIt(Planted):
    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if "exec" in args and "pgpass" in args[-1]:
            raise RuntimeError(self.noise())
        return super().run(args, **options)


class AnUnexpectedErrorCarriesIt(Planted):
    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if "exec" in args and "pgpass" in args[-1]:
            raise TypeError(self.noise())
        return super().run(args, **options)


class ACleanupErrorCarriesIt(Planted):
    def remove_files(self, names: list[str]) -> tuple[int, str]:
        raise ValueError(self.noise())


class HealthPathBodyCarriesIt(Planted):
    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if args[:2] == ["docker", "inspect"] and "NetworkSettings" in args[3]:
            return 0, '[{"HostIp": "127.0.0.1"}]' if "3000/tcp" in args[3] else "{}"
        return super().run(args, **options)

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        if path != "/graphql":
            return 500, self.noise()
        return super().http(port, path, body, timeout)

    def addresses(self, admit: Any = None) -> list[str]:
        return ["10.0.0.1"]

    def probe(self, address: str, port: int, path: str) -> str:
        return "no answer"


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class NoRawDiagnostic(RunnerMain):
    def assert_not_saved(self, world: type[Planted], cases: str) -> None:
        dagster = world(self.clock)
        _, texts, _ = self.host(dagster, cases)
        self.assert_nowhere(dagster.secret, texts)

    def test_a_containers_log_is_searched_and_never_saved(self) -> None:
        dagster = ContainerLogsHoldIt(self.clock)
        _, texts, record = self.host(dagster, "no_password_in_text")
        self.assert_nowhere(dagster.secret, texts)
        self.assert_nowhere(dagster.password, texts)
        self.assertTrue(self.answers(record, "no password outside its file")["a password is in the text"])

    def test_the_error_output_of_a_metadata_command_is_never_saved(self) -> None:
        self.assert_not_saved(MetadataCommandEchoesIt, "password_handling")

    def test_the_output_of_a_command_that_changes_something_is_never_saved(self) -> None:
        stack, dagster = self.stack(RestartAndStartEchoIt)
        stack.registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory())), RUN)
        dagster.project = "p3_dagster_test"
        # The one launch path is stood in: this case is about what the commands print, not about their names.
        with mock.patch.object(self.runner.admitted_launch, "launch_up", lambda *arguments: arguments[-1]()):
            self.runner.second_start(stack)
            self.runner.restarts(stack)
        saved = "\n".join(item.observed for item in stack.record.observations)
        self.assertTrue(stack.record.observations)
        self.assertNotIn(dagster.secret, saved)

    def test_what_a_health_read_prints_is_recorded_only_as_a_known_state(self) -> None:
        self.assert_not_saved(HealthEchoesIt, "password_handling")

    def test_names_that_a_reply_carries_are_recorded_only_as_known_ones(self) -> None:
        self.assert_not_saved(ReplyNamesCarryIt, "schedule")

    def test_the_error_that_ends_a_run_is_recorded_by_its_class_alone(self) -> None:
        self.assert_not_saved(AnErrorCarriesIt, "password_handling")

    def test_an_error_of_no_expected_class_is_recorded_too_and_never_escapes_with_its_text(self) -> None:
        try:
            self.assert_not_saved(AnUnexpectedErrorCarriesIt, "password_handling")
        except TypeError:
            self.fail("an unexpected error left the run with its message, which the console would print")

    def test_the_error_of_a_cleanup_is_recorded_by_its_class_alone(self) -> None:
        self.assert_not_saved(ACleanupErrorCarriesIt, "sensor")

    def test_the_body_of_the_health_answer_is_never_saved(self) -> None:
        self.assert_not_saved(HealthPathBodyCarriesIt, "web_server")


class SignalDuringTheFirstLocationStart(Dagster):
    def __init__(self, clock: Clock) -> None:
        super().__init__(clock, old_schedule_runs=1)
        self.verbs: list[str] = []

    def service(self, verb: str, name: str) -> tuple[int, str]:
        self.verbs.append(verb)
        reply = super().service(verb, name)
        # As with the launcher, the command ends first and the stop is raised then.
        if verb == "start" and self.verbs.count("start") == 1:
            signal.raise_signal(signal.SIGTERM)
        return reply


class SignalDuringTheFirstRemoval(Dagster):
    removals = 0

    def remove_files(self, names: list[str]) -> tuple[int, str]:
        self.removals += 1
        reply = super().remove_files(names)
        if self.removals == 1:
            signal.raise_signal(signal.SIGHUP)
        return reply


class SignalDuringTheFirstScheduleStop(Dagster):
    def answer(self, query: str) -> dict[str, Any]:
        first = "stopRunningSchedule" in query and not self.stop_requests
        reply = super().answer(query)
        if first:
            signal.raise_signal(signal.SIGINT)
        return reply


class FirstStartReplyLost(LostStartReply):
    lost = 0


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class EachUndoOnce(RunnerMain):
    def test_a_stop_during_the_start_of_the_code_location_sends_no_second_start(self) -> None:
        dagster = SignalDuringTheFirstLocationStart(self.clock)
        stack = self.runner.Stack(dagster, self.record(), [])
        stack.port, stack.registry = 3001, run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory())), RUN)
        with run_save.stop_rule(), contextlib.suppress(KeyboardInterrupt):
            self.runner.restarts(stack)
        self.assertEqual(["restart", "restart", "restart", "stop", "start"], dagster.verbs)

    def test_a_stop_during_the_removal_of_the_marker_sends_no_second_removal(self) -> None:
        dagster = SignalDuringTheFirstRemoval(self.clock, removal_works=False)
        _, _, record = self.host(dagster, "sensor")
        self.assertEqual(1, dagster.removals)
        self.assertFalse(self.held(record, "sensor marker removed"))

    def test_a_stop_during_the_stop_of_the_schedule_sends_no_second_stop(self) -> None:
        dagster = SignalDuringTheFirstScheduleStop(self.clock, stops_that_work=0)
        _, _, record = self.host(dagster, "schedule")
        self.assertEqual((1, 1), (dagster.starts, dagster.stop_requests))
        self.assertFalse(self.held(record, "schedule left stopped"))

    def test_a_start_that_was_not_read_back_keeps_its_one_stop_until_it_is_seen(self) -> None:
        dagster = FirstStartReplyLost(self.clock)
        _, _, record = self.host(dagster, "schedule")
        self.assertEqual((1, "STOPPED"), (dagster.stop_requests, dagster.status[SCHEDULE]))
        self.assertTrue(self.held(record, "schedule left stopped"))


class UnreadConfiguration(ContainersWithAnEnvironment):
    """``source`` fails, or answers with exit 0 and ``answer``."""

    source = "compose config"
    answer_text: str | None = None

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        rendered = "config" in args and "compose" in args
        configuration = args[:2] == ["docker", "inspect"] and args[2:4] == ["--format", "{{json .Config}}"]
        if (rendered and self.source == "compose config") or (configuration and self.source == "container"):
            return (1, "") if self.answer_text is None else (0, self.answer_text)
        return super().run(args, **options)


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class LeakScanNeedsItsSources(RunnerMain):
    def test_the_search_fails_when_a_required_source_is_unread_or_no_valid_answer(self) -> None:
        for source, answer in (
            ("compose config", None),
            ("compose config", ""),
            ("compose config", "not a document"),
            ("compose config", '{"services": {}}'),
            ("container", None),
            ("container", "{}"),
            ("container", "unreadable: no such object"),
        ):
            with self.subTest(source=source, answer=answer):
                dagster = UnreadConfiguration(self.clock)
                dagster.source, dagster.answer_text = source, answer
                result, _, record = self.host(dagster, "no_password_in_text")
                self.assertEqual((1, "fail"), (result, record["outcome"]))
                named = "the rendered configuration is read and valid" if source == "compose config" else "each container configuration is read and valid"
                self.assertFalse(self.answers(record, "no password outside its file")[named])


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class AddressDiscovery(RunnerCase):
    def test_a_stop_during_the_first_command_sends_no_second_one(self) -> None:
        for path in ("the stack's method", "the target through the stack's bounded call"):
            with self.subTest(path=path):
                programs: list[str] = []

                def execute(program: str, arguments: list[str], seen: list[str] = programs, **options: Any) -> SimpleNamespace:
                    seen.append(program)
                    if program == "ip":
                        signal.raise_signal(signal.SIGTERM)
                        raise FileNotFoundError("no ip command here")
                    return SimpleNamespace(stdout="", stderr="", returncode=0)

                target = self.runner.Local(Path("."), Path("."), "project", gate_record())
                with run_save.stop_rule(), mock.patch.object(self.runner, "run_bytes", launches_bytes(execute)):
                    stack = self.runner.Stack(target, self.record(), [])
                    with contextlib.suppress(KeyboardInterrupt):
                        stack.addresses() if path == "the stack's method" else stack.bounded(60, lambda left, to=target: to.addresses())
                self.assertEqual(["ip"], programs)


def synthetic_number() -> str:
    return str(10**11 + secrets.randbelow(10**11))


class EveryComparisonReadsAnotherValue(Dagster):
    """Each value that a case compares is another one than expected, and has the form that the expected one has."""

    def __init__(self, clock: Clock) -> None:
        super().__init__(clock)
        self.markers = {
            name: synthetic_number() for name in ("configured user", "user", "group", "file mode owner", "memory limit", "status", "published port")
        }
        self.markers |= {"mount": "synthetic_mount_" + secrets.token_hex(12), "definition": "synthetic_name_" + secrets.token_hex(12)}
        self.markers |= {"address": f"10.{secrets.randbelow(200) + 20}.{secrets.randbelow(200) + 20}.77", "deployed port": str(40000 + secrets.randbelow(9999))}

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if args[:2] == ["docker", "inspect"]:
            answers = {
                "{{.Config.User}}": f"{self.markers['configured user'][:10]}:7",
                "{{.HostConfig.Memory}}": self.markers["memory limit"],
                "{{json .Mounts}}": json.dumps([{"Destination": f"/{self.markers['mount']}"}]),
                "{{json .NetworkSettings.Ports}}": json.dumps({f"{self.markers['published port'][:5]}/tcp": [{}]}),
            }
            if args[3] in answers:
                return 0, answers[args[3]]
            if "NetworkSettings" in args[3]:
                return 0, json.dumps([{"HostIp": self.markers["address"]}])
        if "port" in args:
            return 0, f"127.0.0.1:{self.markers['deployed port']}\n"
        if "exec" in args and args[-1] == "id -u; id -g":
            return 0, f"{self.markers['user']}\n{self.markers['group']}\n"
        if args[0] == "stat":
            return 0, f"777 {self.markers['file mode owner']}\n"
        return super().run(args, **options)

    def answer(self, query: str) -> dict[str, Any]:
        reply = super().answer(query)
        if "workspaceOrError" in query:
            repository = reply["workspaceOrError"]["locationEntries"][0]["locationOrLoadError"]["repositories"][0]
            repository["jobs"] = [{"name": self.markers["definition"]}]
        return reply

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        if path != "/graphql":
            return int(self.markers["status"]), ""
        return super().http(port, path, body, timeout)

    def addresses(self) -> list[str]:
        return [self.markers["address"]]

    def probe(self, address: str, port: int, path: str) -> str:
        return "no answer"


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class NoRawValue(RunnerMain):
    def test_a_comparison_that_fails_saves_match_or_no_match_and_never_the_value(self) -> None:
        dagster = EveryComparisonReadsAnotherValue(self.clock)
        done = SimpleNamespace(stdout="", stderr="", returncode=0)
        # A class that makes the stand-in: the case of the password file asks whether its target is an instance of it.
        deployed = type("Deployed", (), {"__new__": lambda cls, *_: dagster})
        cases = "location_loaded,memory,no_docker_socket,non_root_user,web_server"
        result, texts = self.run_main(["host", cases], {"Remote": deployed, "run_bytes": launches_bytes(lambda *args, **options: done)})
        record = json.loads(texts["record.json"])
        self.assertEqual([], [item for item in record["observations"] if item["case"] == run_minimal.STEPS_CASE])
        self.assertEqual((1, "fail"), (result, record["outcome"]))
        self.assertEqual([], [f"{what} in {name}" for what, value in dagster.markers.items() for name, text in texts.items() if value in text])
        self.assertFalse(self.answers(record, "user of dagster_daemon")["configured as the fixed user and group"])
        self.assertFalse(self.answers(record, "memory limit of dagster_daemon")["the limit equals the limits file's"])
        self.assertFalse(self.answers(record, "password file of the account")["mode 400"])

    def test_the_memory_that_docker_reports_is_not_saved(self) -> None:
        memory = str(2**50 + secrets.randbelow(2**40))
        record = self.record()
        with mock.patch.object(self.runner, "run_bytes", launches_bytes(lambda *_, **__: SimpleNamespace(stdout=memory + "\n", stderr="", returncode=0))):
            self.assertTrue(self.runner.preflight(record, gate_record()))
        saved = "\n".join(item.observed for item in record.observations)
        self.assertEqual([], [value for value in (memory, str(int(memory) // 2**20)) if value in saved])

    def test_a_number_that_is_cut_or_beside_standard_error_is_not_the_memory_of_docker(self) -> None:
        """The probe is read through ``probe_number`` (exit 0, one whole number line, empty standard error): enough memory in a cut reply or beside a warning
        does not pass the preflight."""
        memory = str(2**50 + secrets.randbelow(2**40))
        for stdout, stderr in (
            (memory, ""),
            (memory + "\n", "WARNING: a notice\n"),
            (f" {memory}\n", ""),
            (f"{memory}\r\n", ""),
            (f"{memory}\n{memory}\n", ""),
        ):
            with self.subTest(stdout=len(stdout), stderr=len(stderr)):
                record = self.record()
                with mock.patch.object(
                    self.runner,
                    "run_bytes",
                    launches_bytes(lambda *_, stdout=stdout, stderr=stderr, **__: SimpleNamespace(stdout=stdout, stderr=stderr, returncode=0)),
                ):
                    self.assertFalse(self.runner.preflight(record, gate_record()))
                self.assertEqual([], [item.observed for item in record.observations if memory in item.observed])

    def test_a_selector_that_names_no_case_is_refused_before_the_record_is_opened(self) -> None:
        marker = "synthetic_selector_" + secrets.token_hex(12)
        for mode, cases in (("host", marker), ("host", f"sensor,{marker}"), ("host", "sensor,"), ("host", "image_cases"), ("host", "wrong_password")):
            with self.subTest(mode=mode, cases=cases.replace(marker, "<marker>")):
                dagster = Dagster(self.clock)
                said = io.StringIO()
                with (
                    contextlib.redirect_stderr(said),
                    mock.patch.object(self.runner.run_minimal, "minimal_run", return_value=0) as opened,
                    mock.patch.object(self.runner.sys, "argv", ["stack_dagster", mode, cases]),
                ):
                    result = self.runner.main()
                self.assertEqual((2, 0, []), (result, opened.call_count, dagster.timeouts))
                self.assertNotIn(marker, said.getvalue())

    def test_the_local_mode_accepts_its_own_cases(self) -> None:
        for cases in ("image_cases", "wrong_password", "image_cases,sensor", "second_start,restarts"):
            with (
                self.subTest(cases=cases),
                mock.patch.object(self.runner.run_minimal, "minimal_run", return_value=0) as opened,
                mock.patch.object(self.runner.sys, "argv", ["stack_dagster", "local", cases]),
            ):
                self.assertEqual((0, 1), (self.runner.main(), opened.call_count))

    def test_a_run_in_which_no_case_ran_fails(self) -> None:
        stack, _ = self.stack()
        stack.only = frozenset({"no_such_case"})
        self.runner.cases(stack, Path("."), local=False)
        self.assertEqual(["selected cases"], self.failed(stack))


class AReadFails(ContainersWithAnEnvironment):
    """One of the reads that the search needs exits nonzero."""

    broken = "logs"

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        listing = args[-2:] == ["ps", "--all"]
        if (self.broken == "logs" and "logs" in args) or (self.broken == "ps" and listing):
            return 1, ""
        return super().run(args, **options)


class TheQuietLookupHoldsThePassword(ContainersWithAnEnvironment):
    """The quiet lookups of the search, which starts with the rendered configuration, print the password in a warning. The health reads before it do not."""

    searching = False

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        self.searching = self.searching or ("config" in args and "compose" in args)
        if self.searching and "--quiet" in args and "ps" in args:
            return 0, f"{'0' * 64}\nwarning: {self.password}\n"
        return super().run(args, **options)


class RepliesHoldThePassword(ContainersWithAnEnvironment):
    """One kind of HTTP reply holds the database password: the health path's answer, a GraphQL answer or the answer of another address."""

    reply = "health path"

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if args[:2] == ["docker", "inspect"] and "NetworkSettings" in args[3]:
            return 0, '[{"HostIp": "127.0.0.1"}]' if "3000/tcp" in args[3] else "{}"
        return super().run(args, **options)

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        if path != "/graphql":
            held = self.password if self.reply == "health path" else "none"
            return 200, json.dumps({"dagster_webserver_version": "1.13.31", "debug": held})
        status, text = super().http(port, path, body, timeout)
        return (status, json.dumps({**json.loads(text), "debug": self.password})) if self.reply == "GraphQL" else (status, text)

    def addresses(self) -> list[str]:
        return ["10.0.0.1"]

    def probe(self, address: str, port: int, path: str) -> str:
        return f"HTTP/1.1 200 {self.password}" if self.reply == "another address" else "no answer (ConnectionRefusedError)"


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class RepliesAreSearched(RunnerCase):
    def test_a_password_in_any_http_reply_fails_the_final_search_and_is_saved_nowhere(self) -> None:
        for reply in ("health path", "GraphQL", "another address"):
            with self.subTest(reply=reply):
                world = type("Holding", (RepliesHoldThePassword,), {"reply": reply})
                stack, dagster = self.stack(world)
                self.runner.web_server(stack)
                stack.location()
                self.runner.no_password_in_text(stack, [])
                self.assertFalse(self.passed(stack, "no password outside its file"))
                self.assertTrue(self.flags(stack, "no password outside its file")["a password is in the text"])
                saved = "\n".join([*(item.observed for item in stack.record.observations), *stack.log])
                self.assertNotIn(dagster.password, saved)

    def test_the_same_replies_without_a_password_pass_the_final_search(self) -> None:
        world = type("Clean", (RepliesHoldThePassword,), {"reply": "none"})
        stack, _ = self.stack(world)
        self.runner.web_server(stack)
        stack.location()
        self.runner.no_password_in_text(stack, [])
        self.assertTrue(self.passed(stack, "no password outside its file"))

    def test_the_whole_output_of_a_failed_request_of_the_hosts_helper_is_kept_for_the_search(self) -> None:
        remote = object.__new__(self.runner.Remote)
        kept: list[str] = []
        remote.keep = kept.append
        with mock.patch.object(remote, "completed", return_value=(1, "warning: first line\n", "second line\n")):
            self.assertEqual((0, "warning: first line\nsecond line\n"), remote.http(3001, "/server_info"))
        with mock.patch.object(remote, "completed", return_value=(0, "200\nbody\n", "a warning of the connection\n")):
            self.assertEqual((200, "body\n"), remote.http(3001, "/server_info"))
        self.assertIn("a warning of the connection", "".join(kept))


HELD = "synthetic-reference-password-0123456789"
# Each reply holds the stand-in password in one place outside the body that the runner reads.
HOLDING_REPLIES: tuple[tuple[str, bytes], ...] = (
    ("the status line", f"HTTP/1.1 200 {HELD}\r\nContent-Length: 2\r\n\r\n{{}}".encode()),
    ("a header", f"HTTP/1.1 200 OK\r\nX-Debug: {HELD}\r\nContent-Length: 2\r\n\r\n{{}}".encode()),
    (
        "a header after a line that is no header",
        f"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nnot a header line\r\nX-Debug: {HELD}\r\n\r\n{{}}".encode(),
    ),
    ("an interim reply's header", f"HTTP/1.1 100 Continue\r\nX-Debug: {HELD}\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{{}}".encode()),
    ("a trailer", f"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{{}}\r\n0\r\nX-Debug: {HELD}\r\n\r\n".encode()),
)
CUT_OFF_REPLY = f"HTTP/1.1 200 OK\r\nX-Debug: {HELD}\r\nContent-Length: 500\r\n\r\n{{".encode()
# The runner's deadline in the cut-off cases: only a cap, as the test times each cut from the event that the reply arrived or was written.
CAP_SECONDS = 20.0
# The time that the host's helper, a process of its own, has to read the reply after it was written, before the test sends the alarm of its timer.
HELPER_READ_SECONDS = 2.0
# How long the server waits before it writes, as a loaded machine can: longer than the deadlines that these cases once timed from the start of the exchange.
LATE_WRITE_SECONDS = 1.5
# How long the helper of the cleanup case runs when nothing kills it.
HELPER_LIFE_SECONDS = 15
# The exit code of the host's helper when the alarm of its timer ends it.
ALARM_EXIT = 3
# The runner's deadline in the case where only the helper's own timer ends the exchange. It is the case's subject, so it is real time; a loaded machine
# only makes the alarm later. The helper's socket timeout is the same number, but each of its reads gets a byte every TRICKLE_SECONDS, so only the alarm
# ends it.
HELPER_TIMER_SECONDS = 3.0
TRICKLE_SECONDS = 0.1
# Fewer than the 499 body bytes that CUT_OFF_REPLY still owes, so the trickled reply never becomes whole.
TRICKLE_BYTES = 400


def cut_on(arrived: threading.Event, intervals: list[float]) -> type[threading.Timer]:
    """The class of the runner's timer in the cut-off cases: it cuts as soon as ``arrived`` is set, or at its own interval at the latest, and adds that
    interval to ``intervals``."""

    class CutOnArrival(threading.Timer):
        def run(self) -> None:
            intervals.append(self.interval)
            arrived.wait(self.interval)
            if not self.finished.is_set():
                self.function(*self.args, **self.kwargs)
            self.finished.set()

    return CutOnArrival


def serve(
    case: unittest.TestCase, reply: bytes, *, held_open: float = 0.0, write_delay: float = 0.0, sent: threading.Event | None = None, trickle: float = 0.0
) -> int:
    """A loopback server that answers one connection with ``reply``, then waits ``held_open`` seconds before it closes it. Gives its port.

    It waits ``write_delay`` seconds after the request before it writes, as a loaded machine can, and sets ``sent`` once the reply is written. With
    ``trickle`` it then sends one more body byte every ``trickle`` seconds, at most ``TRICKLE_BYTES``, so a read never waits long and the reply never
    becomes whole."""
    listener = socket.create_server(("127.0.0.1", 0))
    listener.settimeout(20)
    release = threading.Event()

    def answer() -> None:
        with contextlib.suppress(OSError), listener:
            wire, _ = listener.accept()
            with wire:
                wire.settimeout(20)
                wire.recv(65536)
                release.wait(write_delay)
                wire.sendall(reply)
                if sent is not None:
                    sent.set()
                for _ in range(TRICKLE_BYTES if trickle else 0):
                    if release.wait(trickle):
                        return
                    wire.sendall(b" ")
                release.wait(held_open)

    thread = threading.Thread(target=answer, daemon=True)
    thread.start()
    case.addCleanup(thread.join, 30)
    case.addCleanup(release.set)
    return int(listener.getsockname()[1])


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class TheWholeReplyIsSearched(unittest.TestCase):
    """Real loopback connections and the real clock: what the runner keeps in memory for the password search."""

    def setUp(self) -> None:
        self.runner: Any = RunnerCase.runner_module()

    def local(self, port: int) -> Any:
        stack = self.runner.Stack(self.runner.Local(Path("."), Path("."), "offline", gate_record()), None, [])
        stack.port = port
        return stack

    def host(self, port: int, *, sent: threading.Event | None = None, codes: list[int] | None = None) -> Any:
        """The host's target with its helpers run here by this interpreter in place of SSH.

        With ``codes``, each helper's exit code is added to it, and with ``sent`` too the helper is also sent the alarm of its own timer
        ``HELPER_READ_SECONDS`` after the server wrote its reply."""
        remote = object.__new__(self.runner.Remote)
        remote.compose_directory, remote.secrets_directory, remote.project = "/opt/platform/compose", "/opt/platform/secrets", ""

        def completed(args: list[str], stdin: str | None, timeout: float) -> tuple[int, str, str]:
            if codes is not None:
                code, out, error = self.alarmed_after(sent, args, stdin)
                codes.append(code)
                return code, out, error
            done = run_command(sys.executable, ["-I", "-c", *args[2:]], input_text=stdin, timeout=60)
            return done.returncode, done.stdout, done.stderr

        remote.completed = completed
        stack = self.runner.Stack(remote, None, [])
        stack.port = port
        return stack

    def alarmed_after(self, sent: threading.Event | None, args: list[str], stdin: str | None) -> tuple[int, str, str]:
        """The host's helper run here, sent the alarm of its own timer once ``HELPER_READ_SECONDS`` have passed since ``sent`` (never without ``sent``). Its
        own timer, at the runner's ``HTTP_SECONDS``, still ends it at the latest."""
        ended = threading.Event()
        # The helper is reaped, with its pipes closed, on every way out of this block, also when the thread of the alarm cannot start.
        with (
            subprocess.Popen(  # noqa: S603 - this interpreter, list arguments, no shell
                [sys.executable, "-I", "-c", *args[2:]], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
            ) as process
        ):

            def alarm() -> None:
                if sent is not None and sent.wait(CAP_SECONDS) and not ended.wait(HELPER_READ_SECONDS):
                    process.send_signal(signal.SIGALRM)

            watcher: threading.Thread | None = None
            try:
                # Without ``sent`` no alarm can come, so no watcher is started: the helper's own timer alone ends it.
                if sent is not None:
                    watcher = threading.Thread(target=alarm, daemon=True)
                    watcher.start()
                out, error = process.communicate(stdin or "", timeout=2 * CAP_SECONDS)
            finally:
                ended.set()
                if process.poll() is None:
                    process.kill()
                    process.communicate()
                if watcher is not None and watcher.ident is not None:
                    watcher.join(CAP_SECONDS)
        return process.returncode, out, error

    def arrival(self, reply: bytes) -> threading.Event:
        """An event set once the local target has read every byte of ``reply`` from its connection."""
        arrived = threading.Event()
        read = self.runner.Received.readinto

        def readinto(stream: Any, buffer: Any) -> int:
            count = int(read(stream, buffer))
            if len(stream.kept) >= len(reply):
                arrived.set()
            return count

        self.enterContext(mock.patch.object(self.runner.Received, "readinto", readinto))
        self.addCleanup(arrived.set)
        return arrived

    def test_a_password_outside_the_body_of_a_reply_is_kept_for_the_search(self) -> None:
        for where, reply in HOLDING_REPLIES:
            for target in (self.local, self.host):
                with self.subTest(where=where, target=target.__name__):
                    stack = target(serve(self, reply))
                    self.assertEqual((200, "{}"), stack.exchange("/server_info"))
                    self.assertIn(HELD, "\n".join(stack.outputs))

    def test_a_status_line_outside_its_form_is_no_reply_of_status_200_for_either_target(self) -> None:
        """``http.client`` reads ``HTTP/1.1 200<CR>{}`` and the other lines here as status 200 (tool-reply module, part A, round 2): the capture holds the
        bytes as they arrived and the runner takes a status only from a whole status line in its exact form. The reply stays in the search either way."""
        for label, line in (
            ("a carriage return inside the line", b"HTTP/1.1 200\r{}"),
            ("a tab for the space", b"HTTP/1.1\t200 OK"),
            ("a control byte in the reason", b"HTTP/1.1 200 O\x00K"),
            ("a vertical tab", b"HTTP/1.1 200\x0b{}"),
        ):
            reply = line + b"\r\nX-Debug: " + HELD.encode() + b"\r\nContent-Length: 2\r\n\r\n{}"
            with self.subTest(label, target="local"):
                stack = self.local(serve(self, reply))
                with self.assertRaises(http.client.HTTPException):
                    stack.exchange("/server_info")
                self.assertIn(HELD, "\n".join(stack.outputs))
            with self.subTest(label, target="host"):
                stack = self.host(serve(self, reply))
                status, _ = stack.exchange("/server_info")
                self.assertEqual(0, status)
                self.assertIn(HELD, "\n".join(stack.outputs))
        line_feed_alone = b"HTTP/1.1 200 OK\nContent-Length: 2\r\n\r\n{}"
        with self.subTest("a line feed alone ends the status line", target="host"):
            self.assertEqual(0, self.host(serve(self, line_feed_alone)).exchange("/server_info")[0])

    def assert_cut_off_reply_kept(self, write_delay: float) -> None:
        """An exchange whose reply never becomes whole ends at its cut, and what arrived of it is kept. The cut is timed from the reply's arrival (local) or
        its write (host), never from the start of the exchange; the runner's own deadline, ``HTTP_SECONDS``, only caps it."""
        arrived = self.arrival(CUT_OFF_REPLY)
        intervals: list[float] = []
        stack = self.local(serve(self, CUT_OFF_REPLY, held_open=CAP_SECONDS, write_delay=write_delay))
        with (
            mock.patch.object(self.runner, "HTTP_SECONDS", CAP_SECONDS),
            mock.patch.object(self.runner.threading, "Timer", cut_on(arrived, intervals)),
            self.assertRaises(TimeoutError),
        ):
            stack.exchange("/server_info")
        self.assertTrue(arrived.is_set(), "the cut came before the reply arrived")
        self.assertEqual(1, len(intervals))
        self.assertTrue(0 < intervals[0] <= CAP_SECONDS, "the runner's cut is set to its own deadline")
        self.assertIn(HELD, "\n".join(stack.outputs))
        sent = threading.Event()
        codes: list[int] = []
        host = self.host(serve(self, CUT_OFF_REPLY, held_open=CAP_SECONDS, write_delay=write_delay, sent=sent), sent=sent, codes=codes)
        with mock.patch.object(self.runner, "HTTP_SECONDS", CAP_SECONDS):
            status, _ = host.exchange("/server_info")
        self.assertEqual(0, status)
        self.assertEqual([ALARM_EXIT], codes, "the helper ended by the alarm of its timer")
        self.assertIn(HELD, "\n".join(host.outputs))

    def test_a_helper_whose_alarm_cannot_be_made_or_started_is_killed_at_once_with_its_pipes_closed(self) -> None:
        # A helper that ignores the end of its standard input and would run for HELPER_LIFE_SECONDS: only a kill ends it at once.
        helper = ["python3", "-c", f"import sys, time; sys.stdin.close(); time.sleep({HELPER_LIFE_SECONDS})"]
        failures = {
            "the watcher cannot be made": mock.patch.object(threading, "Thread", side_effect=MemoryError()),
            "the watcher cannot start": mock.patch.object(threading.Thread, "start", side_effect=RuntimeError("can't start new thread")),
        }
        made: list[subprocess.Popen[str]] = []
        launch = subprocess.Popen

        def recorded(*arguments: Any, **options: Any) -> subprocess.Popen[str]:
            process: subprocess.Popen[str] = launch(*arguments, **options)
            made.append(process)
            self.addCleanup(stop, process)
            return process

        def stop(process: subprocess.Popen[str]) -> None:
            if process.poll() is None:
                process.kill()
                process.wait()

        for name, failure in failures.items():
            with self.subTest(name):
                made.clear()
                with mock.patch.object(subprocess, "Popen", recorded), failure, self.assertRaises((MemoryError, RuntimeError)):
                    self.alarmed_after(threading.Event(), helper, "")
                (process,) = made
                self.assertEqual(-signal.SIGKILL, process.poll(), "the helper was not killed")
                for name, pipe in (("standard input", process.stdin), ("standard output", process.stdout), ("standard error", process.stderr)):
                    self.assertTrue(pipe is not None and pipe.closed, f"the helper's {name} is still open")

    def test_the_helpers_own_timer_ends_an_exchange_whose_reply_never_becomes_whole(self) -> None:
        # No alarm from the test and no read that waits long: only the helper's timer, set to the runner's deadline, ends the helper (exit 3) before the
        # trickle ends and the server closes after CAP_SECONDS.
        codes: list[int] = []
        host = self.host(serve(self, CUT_OFF_REPLY, held_open=CAP_SECONDS, trickle=TRICKLE_SECONDS), codes=codes)
        made = threading.Thread
        watchers: list[threading.Thread] = []

        def recorded(*arguments: Any, **options: Any) -> threading.Thread:
            thread = made(*arguments, **options)
            if getattr(options.get("target"), "__name__", "") == "alarm":
                watchers.append(thread)
            return thread

        with mock.patch.object(self.runner, "HTTP_SECONDS", HELPER_TIMER_SECONDS), mock.patch.object(threading, "Thread", recorded):
            status, _ = host.exchange("/server_info")
        self.assertEqual(0, status)
        self.assertEqual([ALARM_EXIT], codes, "the helper was not ended by its own timer")
        self.assertEqual([], watchers, "a watcher was started although no alarm can come")

    def test_what_arrived_of_a_reply_that_never_became_whole_is_kept_for_the_search(self) -> None:
        self.assert_cut_off_reply_kept(write_delay=0.0)

    def test_a_partial_reply_that_is_written_late_is_still_kept_for_the_search(self) -> None:
        self.assert_cut_off_reply_kept(write_delay=LATE_WRITE_SECONDS)

    def test_what_an_ssh_call_wrote_before_its_deadline_is_kept_for_the_search(self) -> None:
        """An SSH call that passed its deadline raised ``TimeoutExpired`` and the search saw only the name of the error: the partial standard output and error
        output that the exception carries (bytes, as ``subprocess`` gives them) are kept, as they are for a call that ended."""
        for label, partial in (
            ("on the error output", {"stderr": f"warning: {HELD}\n".encode()}),
            ("on the standard output", {"output": f"{HELD}\n".encode()}),
            ("on both", {"output": b"partial", "stderr": HELD.encode()}),
        ):
            for how in ("run", "http"):
                with self.subTest(label, how=how):
                    remote = object.__new__(self.runner.Remote)
                    remote.machine = host_target.Machine("192.0.2.1", "synthetic")
                    remote.compose_directory, remote.secrets_directory, remote.project = "/opt/platform/compose", "/opt/platform/secrets", ""

                    def command(program: str, _arguments: list[str], *, partial: dict[str, bytes] = partial, **_: object) -> Any:
                        raise self.runner.TimeoutExpired(program, 5, **partial)

                    stack = self.runner.Stack(remote, SimpleNamespace(commands=[]), [])
                    with mock.patch.object(host_target, "ssh_arguments", lambda *_: []), mock.patch.object(self.runner, "run_bytes", launches_bytes(command)):
                        code, text = stack.run(["docker", "ps"]) if how == "run" else remote.http(3000, "/server_info")
                    self.assertNotEqual(200, code)
                    self.assertIn(HELD, "\n".join(stack.outputs))
                    self.assertIn("TimeoutExpired", text)

    def test_a_reply_that_trickles_past_the_deadline_ends_the_helper_at_the_deadline(self) -> None:
        """A server that sends one byte before each socket timeout keeps every read inside its own timeout, so only the time that is left to each read ends the
        exchange now that the alarm's handler only sets a flag: the helper ends at its deadline with status 3 and the bytes that arrived, once."""
        listener = socket.create_server(("127.0.0.1", 0))
        listener.settimeout(20)
        release = threading.Event()
        head = f"HTTP/1.1 200 OK\r\nX-Debug: {HELD}\r\nContent-Length: 500\r\n\r\n".encode()

        def answer() -> None:
            with contextlib.suppress(OSError), listener:
                wire, _ = listener.accept()
                with wire:
                    wire.settimeout(20)
                    wire.recv(65536)
                    wire.sendall(head)
                    for _ in range(40):
                        if release.wait(0.2):
                            return
                        wire.sendall(b"x")

        thread = threading.Thread(target=answer, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 30)
        self.addCleanup(release.set)
        started = time.monotonic()
        done = run_command(
            sys.executable,
            ["-I", "-c", self.runner.REMOTE_HTTP, str(listener.getsockname()[1]), "/server_info", "1.000"],
            input_text="",
            timeout=60,
            keep_newlines=True,
        )
        self.assertLess(time.monotonic() - started, 4.0)
        self.assertEqual(3, done.returncode, done.stderr)
        self.assertEqual(1, done.stderr.count(HELD))
        self.assertTrue(done.stderr.startswith(head.decode()), done.stderr)
        self.assertEqual("", done.stdout)

    def test_a_read_that_starts_late_is_given_only_the_time_that_is_left(self) -> None:
        """A server that sends a byte late and then says nothing: the read that waits for the next byte starts after the first second of two, so its own
        timeout, if it were the whole deadline, would end the helper a second after the deadline. Each read is given the time that is left."""
        listener = socket.create_server(("127.0.0.1", 0))
        listener.settimeout(20)
        release = threading.Event()
        head = f"HTTP/1.1 200 OK\r\nX-Debug: {HELD}\r\nContent-Length: 500\r\n\r\n".encode()

        def answer() -> None:
            with contextlib.suppress(OSError), listener:
                wire, _ = listener.accept()
                with wire:
                    wire.settimeout(20)
                    wire.recv(65536)
                    wire.sendall(head)
                    if not release.wait(1.2):
                        wire.sendall(b"x")
                        release.wait(10)

        thread = threading.Thread(target=answer, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 30)
        self.addCleanup(release.set)
        started = time.monotonic()
        done = run_command(
            sys.executable,
            ["-I", "-c", self.runner.REMOTE_HTTP, str(listener.getsockname()[1]), "/server_info", "2.000"],
            input_text="",
            timeout=60,
            keep_newlines=True,
        )
        self.assertLess(time.monotonic() - started, 2.8)
        self.assertEqual(3, done.returncode, done.stderr)
        self.assertEqual(1, done.stderr.count(HELD))

    def test_what_the_address_discovery_wrote_is_kept_for_the_search_also_before_its_deadline(self) -> None:
        """The discovery of the target's addresses (tool-reply module, part A, round 4) gave only the addresses, or none after a deadline, and never kept
        what the listing wrote: a password that the partial reply of an SSH call that passed its deadline held was not searched, as the HTTP path's is. Both
        targets keep the whole listing, and what it wrote before its deadline."""
        for label, partial in (
            ("on the error output", {"stderr": f"warning: {HELD}\n".encode()}),
            ("on the standard output", {"output": f"{HELD}\n".encode()}),
            ("on both", {"output": b"2: eth0 inet 192.0.2.1/24", "stderr": HELD.encode()}),
        ):
            with self.subTest(label, target="host"):
                remote = object.__new__(self.runner.Remote)
                remote.machine = host_target.Machine("192.0.2.1", "synthetic")
                remote.compose_directory, remote.secrets_directory, remote.project = "/opt/platform/compose", "/opt/platform/secrets", ""
                stack = self.runner.Stack(remote, SimpleNamespace(commands=[]), [])

                def command(program: str, _arguments: list[str], *, partial: dict[str, bytes] = partial, **_: object) -> Any:
                    raise self.runner.TimeoutExpired(program, 5, **partial)

                with mock.patch.object(host_target, "ssh_arguments", lambda *_: []), mock.patch.object(self.runner, "run_bytes", command):
                    self.assertEqual([], stack.addresses())
                self.assertIn(HELD, "\n".join(stack.outputs))
            with self.subTest(label, target="local"):
                stack = self.runner.Stack(self.runner.Local(Path("."), Path("."), "offline", gate_record()), SimpleNamespace(commands=[]), [])

                def local_command(program: str, _arguments: list[str], *, partial: dict[str, bytes] = partial, **_: object) -> Any:
                    raise self.runner.TimeoutExpired(program, 5, **partial)

                with mock.patch.object(self.runner, "run_bytes", local_command), self.assertRaises(self.runner.TimeoutExpired):
                    stack.addresses()
                self.assertIn(HELD, "\n".join(stack.outputs))
        listing = f"2: eth0    inet 192.0.2.7/24 brd 192.0.2.255 scope global eth0\n3: lo    inet 127.0.0.1/8 scope host lo # {HELD}\n".encode()
        for target in ("host", "local"):
            with self.subTest("a whole listing", target=target):
                if target == "host":
                    remote = object.__new__(self.runner.Remote)
                    remote.machine = host_target.Machine("192.0.2.1", "synthetic")
                    remote.compose_directory, remote.secrets_directory, remote.project = "/opt/platform/compose", "/opt/platform/secrets", ""
                    stack = self.runner.Stack(remote, SimpleNamespace(commands=[]), [])
                else:
                    stack = self.runner.Stack(self.runner.Local(Path("."), Path("."), "offline", gate_record()), SimpleNamespace(commands=[]), [])

                def whole(_program: str, _arguments: list[str], **_: object) -> Any:
                    return SimpleNamespace(args="ip", returncode=0, stdout=listing, stderr=b"")

                with mock.patch.object(host_target, "ssh_arguments", lambda *_: []), mock.patch.object(self.runner, "run_bytes", whole):
                    self.assertEqual(["192.0.2.7"], stack.addresses())
                self.assertIn(HELD, "\n".join(stack.outputs))

    def helper(self, prelude: str, *, held_open: float = 0.0, seconds: str = "20.000") -> Any:
        """The helper (``REMOTE_HTTP``) run here after ``prelude``, against a server that sends the cut-off reply and then waits ``held_open`` seconds."""
        port = serve(self, CUT_OFF_REPLY, held_open=held_open)
        return run_command(
            sys.executable, ["-I", "-c", prelude + self.runner.REMOTE_HTTP, str(port), "/server_info", seconds], input_text="", timeout=60, keep_newlines=True
        )

    def test_an_alarm_around_a_short_write_neither_repeats_nor_splits_the_received_bytes(self) -> None:
        """The alarm can land after a write that emitted part of the reply and before the helper noted how much it emitted (tool-reply module, part A, round 4):
        the handler wrote what arrived from the start of the unnoted part and the reply repeated, so a password that the first write cut in two had no whole
        copy in what was kept. The handler only sets a flag. The main path writes the bytes by ``os.write`` in a loop that completes a short write, so the reply
        is kept once and in order wherever the alarm lands: here the first write is short and ends inside the stand-in password, and the alarm lands before it
        emits, after it emitted, and on the next write."""
        expected = CUT_OFF_REPLY.decode("latin-1")
        inside = CUT_OFF_REPLY.index(HELD.encode()) + len(HELD) // 2
        for where in ("before the first write emits", "after the first write emitted", "on the next write"):
            prelude = (
                "import os, signal\n"
                "plain_write, writes = os.write, []\n"
                "def cut_write(descriptor, data):\n"
                "    if descriptor != 2:\n"
                "        return plain_write(descriptor, data)\n"
                "    writes.append(len(data))\n"
                "    if len(writes) == 1:\n"
                f"        if {where!r} == 'before the first write emits':\n"
                "            os.kill(os.getpid(), signal.SIGALRM)\n"
                f"        emitted = plain_write(descriptor, bytes(data)[:{inside}])\n"
                f"        if {where!r} == 'after the first write emitted':\n"
                "            os.kill(os.getpid(), signal.SIGALRM)\n"
                "        return emitted\n"
                f"    if len(writes) == 2 and {where!r} == 'on the next write':\n"
                "        os.kill(os.getpid(), signal.SIGALRM)\n"
                "    return plain_write(descriptor, data)\n"
                "os.write = cut_write\n"
            )
            with self.subTest(where):
                done = self.helper(prelude)
                self.assertEqual(expected, done.stderr[: len(expected)], done.stderr)
                self.assertEqual(1, done.stderr.count(HELD))
                self.assertEqual(1, done.stderr.count("HTTP/1.1 200 OK"))
                self.assertNotIn("RuntimeError", done.stderr)

    def test_the_deadline_ends_the_helper_with_exit_3_and_the_received_bytes_once_and_nothing_else(self) -> None:
        """The deadline of the exchange ends a reply that never becomes whole, the connection's own timeout and the alarm together: status 3, the bytes once on
        the error output and no error of the helper's own beside them."""
        started = time.monotonic()
        done = self.helper("", held_open=10.0, seconds="1.000")
        self.assertLess(time.monotonic() - started, 8.0)
        self.assertEqual(3, done.returncode, done.stderr)
        self.assertEqual(CUT_OFF_REPLY.decode("latin-1"), done.stderr)
        self.assertEqual("", done.stdout)

    def test_the_whole_answer_of_another_address_is_kept_and_its_first_line_alone_is_given(self) -> None:
        reply = f"HTTP/1.0 404 Not Found\r\nX-Debug: {'a' * 200}{HELD}\r\n\r\nnothing here".encode()
        for held_open in (0.0, 8.0):
            for target in (self.local, self.host):
                with self.subTest(held_open=held_open, target=target.__name__):
                    stack = target(serve(self, reply, held_open=held_open))
                    self.assertEqual("HTTP/1.0 404 Not Found", stack.probe("127.0.0.1", stack.port, "/server_info").strip())
                    self.assertIn(HELD, "\n".join(stack.outputs))

    def test_an_address_that_takes_the_connection_and_gives_nothing_is_not_closed(self) -> None:
        """A connection that was made and then timed out read as a connect that timed out, so an open port counted as closed (review 3, C4)."""
        for held_open in (0.0, 8.0):
            for target in (self.local, self.host):
                with self.subTest(held_open=held_open, target=target.__name__):
                    stack = target(serve(self, b"", held_open=held_open))
                    self.assertNotIn(stack.probe("127.0.0.1", stack.port, "/server_info"), self.runner.NO_CONNECTION)

    def test_an_address_that_takes_no_connection_is_closed(self) -> None:
        with socket.create_server(("127.0.0.1", 0)) as listener:
            port = int(listener.getsockname()[1])
        for target in (self.local, self.host):
            with self.subTest(target=target.__name__):
                self.assertIn(target(port).probe("127.0.0.1", port, "/server_info"), self.runner.NO_CONNECTION)
        for number, closed in ((errno.ENETUNREACH, True), (errno.EHOSTUNREACH, True), (errno.ETIMEDOUT, True), (errno.EACCES, False), (errno.EMFILE, False)):
            with self.subTest(error=errno.errorcode[number]), mock.patch.object(self.runner.socket, "create_connection", side_effect=OSError(number, "x")):
                self.assertEqual(closed, self.local(port).probe("192.0.2.1", port, "/server_info") in self.runner.NO_CONNECTION)


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class LeakScanNeedsItsEvidence(RunnerMain):
    def test_the_search_fails_when_the_logs_or_the_listing_cannot_be_read(self) -> None:
        for broken in ("logs", "ps"):
            with self.subTest(broken=broken):
                dagster = AReadFails(self.clock)
                dagster.broken = broken
                result, _, record = self.host(dagster, "no_password_in_text")
                self.assertEqual((1, "fail"), (result, record["outcome"]))
                self.assertFalse(self.answers(record, "no password outside its file")[f"compose {broken} read"])

    def test_the_wrong_password_case_fails_when_the_listing_cannot_be_read(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            scratch = Path(folder)
            (scratch / "secrets" / "postgres").mkdir(parents=True)
            (scratch / "secrets" / "postgres" / "postgres.password").write_text("synthetic-administrator")
            stack, dagster = self.stack(AReadFails)
            dagster.broken, dagster.secrets_directory = "ps", str(scratch / "secrets")
            with mock.patch.object(self.runner, "WRONG_PASSWORD_LOG", "a log line"), self.recreated_in_place():
                self.runner.wrong_password(stack, scratch)
            self.assertIn("daemon with a wrong database password", self.failed(stack))
            self.assertFalse(self.flags(stack, "daemon with a wrong database password")["compose ps read"])

    def test_what_the_quiet_lookup_of_a_container_prints_is_searched_and_never_saved(self) -> None:
        dagster = TheQuietLookupHoldsThePassword(self.clock)
        result, texts, record = self.host(dagster, "no_password_in_text")
        self.assertEqual((1, "fail"), (result, record["outcome"]))
        self.assertTrue(self.answers(record, "no password outside its file")["a password is in the text"])
        self.assert_nowhere(dagster.password, texts)


class EscapedPassword(ContainersWithAnEnvironment):
    """Each container's configuration holds the database password, whose first character the JSON text writes with an escape."""

    leaked = True

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        code, output = super().run(args, **options)
        return code, output.replace(self.password, f"\\u{ord(self.password[0]):04x}{self.password[1:]}")


class AReadIsNotWhole(ContainersWithAnEnvironment):
    """One of the reads that the search needs exits 0 and gives ``reply``."""

    broken, reply = "logs", ""

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        if (self.broken == "logs" and "logs" in args) or (self.broken == "ps" and args[-2:] == ["ps", "--all"]):
            return 0, self.reply
        return super().run(args, **options)


NOT_WHOLE = (
    ("logs", ""),
    ("logs", "a log line with nothing in it\na log li"),
    ("ps", ""),
    ("ps", LISTING.split("\n", 1)[0] + "\n"),
    ("ps", LISTING.rsplit("\n", 2)[0]),
    ("ps", "".join(line for line in LISTING.splitlines(keepends=True) if "dagster_daemon" not in line)),
)


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class TheSearchedTextIsWholeAndDecoded(RunnerMain):
    def wrong_password(self, world: type[ContainersWithAnEnvironment], **settings: Any) -> dict[str, bool]:
        with tempfile.TemporaryDirectory() as folder:
            scratch = Path(folder)
            (scratch / "secrets" / "postgres").mkdir(parents=True)
            (scratch / "secrets" / "postgres" / "postgres.password").write_text("synthetic-administrator")
            stack, dagster = self.stack(world)
            dagster.secrets_directory = str(scratch / "secrets")
            for name, value in settings.items():
                setattr(dagster, name, value)
            with mock.patch.object(self.runner, "WRONG_PASSWORD_LOG", "a log line"), self.recreated_in_place():
                self.runner.wrong_password(stack, scratch)
        return self.flags(stack, "daemon with a wrong database password")

    def test_a_password_that_json_writes_with_an_escape_is_found(self) -> None:
        dagster = EscapedPassword(self.clock)
        inspected = dagster.run(["docker", "inspect", "0" * 64])[1]
        self.assertEqual((False, True), (dagster.password in inspected, f"DAGSTER_PG={dagster.password}" in json.loads(inspected)[0]["Config"]["Env"]))
        result, texts, record = self.host(dagster, "no_password_in_text")
        self.assertEqual((1, True), (result, self.answers(record, "no password outside its file")["a password is in the text"]))
        self.assert_nowhere(dagster.password, texts)
        self.assertTrue(self.wrong_password(EscapedPassword)["the right password is in an output"])

    def test_a_log_or_a_listing_that_is_empty_or_cut_is_a_failed_read(self) -> None:
        for broken, reply in NOT_WHOLE:
            with self.subTest(broken=broken, characters=len(reply)):
                dagster = AReadIsNotWhole(self.clock)
                dagster.broken, dagster.reply = broken, reply
                result, _, record = self.host(dagster, "no_password_in_text")
                self.assertEqual((1, False), (result, self.answers(record, "no password outside its file")[f"compose {broken} read"]))
                self.assertFalse(self.wrong_password(AReadIsNotWhole, broken=broken, reply=reply)[f"compose {broken} read"])

    def test_the_whole_inspection_of_another_container_is_a_failed_read(self) -> None:
        class Another(ContainersWithAnEnvironment):
            def run(self, args: list[str], **options: Any) -> tuple[int, str]:
                code, output = super().run(args, **options)
                return code, output.replace("0" * 64, "a" * 64) if args[:2] == ["docker", "inspect"] and "--format" not in args else output

        self.assertTrue(self.wrong_password(ContainersWithAnEnvironment)["container inspect read"])
        self.assertFalse(self.wrong_password(Another)["container inspect read"])


class InboxListingEndsEarly(Dagster):
    """The listing of the inbox exits 0 and gives nothing, not even the line that ends it."""

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        code, output = super().run(args, **options)
        return (code, "") if "exec" in args and "ls -A" in args[-1] else (code, output)


class NoAnswerWhileTheLocationIsStopped(Dagster):
    """While the code location is stopped, every GraphQL request gets ``reply``."""

    reply: tuple[int, str] = (0, "")

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        answered = super().http(port, path, body, timeout)
        return self.reply if self.stopped_services else answered


class NamesTheLocationWhileItIsStopped(Dagster):
    """While the code location is stopped, the whole answer about the workspace lists ``entries``."""

    entries: tuple[dict[str, Any], ...] = ()

    def http(self, port: int, path: str, body: str = "", timeout: float | None = None) -> tuple[int, str]:
        answered = super().http(port, path, body, timeout)
        workspace = {"workspaceOrError": {"__typename": "Workspace", "locationEntries": list(self.entries)}}
        return (200, json.dumps({"data": workspace})) if self.stopped_services and "workspaceOrError" in body else answered


def location_entry(loaded: object, name: str = "surgical_risk", status: str = "LOADED") -> dict[str, Any]:
    return {"name": name, "loadStatus": status, "locationOrLoadError": loaded}


NO_REPOSITORY = {"__typename": "RepositoryLocation", "repositories": []}
ANOTHER_REPOSITORY = {"__typename": "RepositoryLocation", "repositories": [{"name": "another", "jobs": [], "schedules": [], "sensors": []}]}
LOAD_ERROR = {"__typename": "PythonError"}


class ProbesAnother(RepliesHoldThePassword):
    """The probe of the machine's other address gives ``said``."""

    said = ""

    def probe(self, address: str, port: int, path: str) -> str:
        return self.said


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class AnAbsenceNeedsAWholeRead(RunnerCase):
    def test_a_listing_of_the_inbox_that_ends_early_is_no_empty_inbox(self) -> None:
        stack, _ = self.stack(InboxListingEndsEarly)
        self.assertNotEqual(0, self.runner.inbox_listing(stack)[0])
        self.runner.sensor(stack)
        self.assertFalse(self.flags(stack, "sensor marker left by an earlier run")["the inbox was read"])
        self.assertIsNone(self.runner.Markers(stack).held("probe.marker"))
        self.assertEqual((0, ""), self.runner.inbox_listing(self.stack()[0]))

    def test_a_location_counts_as_not_loaded_only_on_a_whole_answer(self) -> None:
        for reply in ((0, ""), (200, '{"data": {"workspaceOrError"'), (200, '{"errors": [{"message": "x"}]}'), (502, "{}")):
            with self.subTest(status=reply[0], characters=len(reply[1])):
                stack, _ = self.stack(type("Unread", (NoAnswerWhileTheLocationIsStopped,), {"reply": reply}))
                self.runner.restarts(stack)
                self.assertFalse(self.passed(stack, "code location stopped"))
        stack, _ = self.stack()
        self.runner.restarts(stack)
        self.assertTrue(self.passed(stack, "code location stopped"))

    def test_a_loaded_location_is_loaded_whatever_repositories_it_lists(self) -> None:
        """A loaded entry of the location's name with no repository, or with another one, counted as not loaded (review 3, C4)."""
        for label, entries, passes in (
            ("loaded with no repository", (location_entry(NO_REPOSITORY),), False),
            ("loaded with another repository", (location_entry(ANOTHER_REPOSITORY),), False),
            ("a load error and a loaded entry", (location_entry(LOAD_ERROR), location_entry(NO_REPOSITORY)), False),
            ("its load error", (location_entry(LOAD_ERROR),), True),
            ("no entry", (), True),
            ("another location is loaded", (location_entry(NO_REPOSITORY, name="another"),), True),
        ):
            with self.subTest(label):
                stack, _ = self.stack(type("Named", (NamesTheLocationWhileItIsStopped,), {"entries": entries}))
                self.runner.restarts(stack)
                self.assertEqual(passes, self.passed(stack, "code location stopped"))

    def test_only_a_refused_or_dropped_connect_shows_that_another_address_does_not_answer(self) -> None:
        case = "health path on another address of the machine"
        said = (
            ("no answer (ConnectionRefusedError)", True),
            ("no answer (TimeoutError)", True),
            ("no answer (unreachable)", True),
            ("connected, and no answer", False),
            ("no answer", False),
            ("", False),
            ("no answer (OSError)", False),
        )
        for text, passes in said:
            with self.subTest(probe=text):
                stack, _ = self.stack(type("Probed", (ProbesAnother,), {"said": text}))
                self.runner.web_server(stack)
                self.assertEqual(passes, self.passed(stack, case))

    def test_the_hosts_probe_names_how_its_connect_ended_and_nothing_when_it_did_not_run(self) -> None:
        remote = object.__new__(self.runner.Remote)
        remote.keep = lambda _: None
        for code, output, said in (
            (1, "Traceback (most recent call last):\nConnectionRefusedError: [Errno 111] Connection refused\n", "no answer (ConnectionRefusedError)"),
            (1, "Traceback (most recent call last):\nTimeoutError: timed out\n", "no answer (TimeoutError)"),
            (1, "Traceback (most recent call last):\nOSError: [Errno 101] Network is unreachable\n", "no answer (unreachable)"),
            (1, "Traceback (most recent call last):\nOSError: [Errno 113] No route to host\n", "no answer (unreachable)"),
            (1, "Traceback (most recent call last):\nOSError: [Errno 1010] a synthetic error\n", "no answer"),
            (1, "Traceback (most recent call last):\nPermissionError: [Errno 13] Permission denied\n", "no answer"),
            (1, "connected, and no answer\n", "no answer"),
            (255, "", "no answer"),
            (0, "HTTP/1.0 404 Not Found\n", "HTTP/1.0 404 Not Found"),
        ):
            with self.subTest(exit=code, said=said), mock.patch.object(remote, "run", return_value=(code, output)):
                self.assertEqual(said, remote.probe("192.0.2.1", 3001, "/server_info"))


class NoUsableStateAtFirst(LostStartReply):
    """While the lost start has not taken effect, the schedule's state has an ID and no status, or says RUNNING with no usable ID for a while after it."""

    lost = 0
    shape = "no status"
    usable_after: float | None = None

    def answer(self, query: str) -> dict[str, Any]:
        reply = super().answer(query)
        if "workspaceOrError" not in query or not self.starts:
            return reply
        repository = reply["workspaceOrError"]["locationEntries"][0]["locationOrLoadError"]["repositories"][0]
        state = next(item for item in repository["schedules"] if item["name"] == SCHEDULE)["scheduleState"]
        if self.shape == "no status" and self.lands_at is not None:
            del state["status"]
        if self.shape != "no status" and state["status"] == "RUNNING":
            self.usable_after = self.clock.now + 6 if self.usable_after is None else self.usable_after
            if self.clock.now < self.usable_after:
                state["id"] = {"empty ID": "", "no ID": None}[self.shape]
        return reply


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class TheOneStopWaitsForRunning(RunnerMain):
    def test_the_stop_is_sent_only_after_a_read_that_says_running_with_a_usable_id(self) -> None:
        for shape in ("no status", "empty ID", "no ID"):
            with self.subTest(shape=shape):
                dagster = NoUsableStateAtFirst(self.clock)
                dagster.shape = shape
                _, _, record = self.host(dagster, "schedule")
                self.assertEqual((1, "STOPPED"), (dagster.stop_requests, dagster.status[SCHEDULE]))
                self.assertTrue(self.held(record, "schedule left stopped"))


if __name__ == "__main__":
    unittest.main()

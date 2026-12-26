"""The host mode of the Caddy runner checks its flags before it opens an SSH connection, and a Docker error in route discovery is a failed setup case.

The runner stays untracked, so each test skips when it is not on this machine. The Docker is the stand-in of the live host. No SSH, Docker or host runs here.

Failure modes covered here:

- ``--public-address`` is a name, a part of an address, an IPv6 address, an address with a prefix or an address with a space, and the run spends host calls
  and a record before it fails. Every such value is a fixed usage error with exit 2 before any SSH, and the error repeats no part of the value.
- ``docker ps`` on the host fails (the daemon is down, sudo is refused), the runner reads no service as running and expects the gateway error 502 from
  every route, so the failure shows as route cases and not as the Docker error.
- The runner reads for itself which interfaces run and takes the gateway error 502 from every other one, so a run after a restart passes with Dagster and
  Trino down. The caller names each route once, with ``--answering`` (it ran before and must answer) or with ``--stopped`` (502 is its answer). A route that
  no list names, that both name or that a list names twice, and a name that is no route are a fixed usage error before any SSH.
- A route that must answer and does not run is one failed port among others, and nothing says that a route of before is missing. The host mode compares the
  list with the interfaces that run and fails its own setup case, and it still reads each port.
- A route that is named as stopped and runs passes the comparison.
- The reach mode takes 502 from a route that its caller did not name.
"""

from __future__ import annotations

import contextlib
import io
import unittest
from collections.abc import Iterator, Sequence
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts.stack.caddy import load_routes
from tests.e2e.run_record import Record
from tests.fast import host_target
from tests.fast.docker_host_stand_in import DockerHost
from tests.fast.test_runner_host_state import host_at, runner

MACHINE = host_target.Machine("192.0.2.1", "synthetic")
# The routes of the tracked file, and the words of a caller who names each of them as one that must answer.
NAMES = tuple(route.name for route in load_routes())
LISTS = ("--answering", ",".join(NAMES))
BAD_ADDRESSES = (
    "",
    "host.example.com",
    "example",
    "192.0.2",
    "192.0.2.7.9",
    "999.0.2.7",
    "::1",
    "2001:db8::1",
    "192.0.2.7/32",
    " 192.0.2.7",
    "192.0.2.7 ",
    "192.0.2.07",
)


@contextlib.contextmanager
def entered(module: ModuleType, *arguments: str) -> Iterator[SimpleNamespace]:
    """``main`` with these arguments, with every call that leaves this process replaced and counted."""
    calls = SimpleNamespace(remote=mock.Mock(side_effect=AssertionError("SSH target made")), host=mock.Mock(), commands=[], errors=io.StringIO())
    with (
        mock.patch("sys.argv", ["stack_caddy", *arguments]),
        mock.patch.object(module, "Remote", calls.remote),
        mock.patch.object(module, "run_host", calls.host),
        mock.patch.object(host_target.HostTarget, "machine", return_value=None),
        mock.patch.object(module, "run_command", lambda *a, **k: calls.commands.append(a) or SimpleNamespace(returncode=0, stdout="", stderr="")),
        # The run's own end is not under test here: only whether the arguments let the steps of the mode start.
        mock.patch.object(module.run_minimal, "minimal_run", lambda run, steps, teardown, read_back: steps() or 0),
        mock.patch.object(module, "recorded_state", return_value=("a" * 40, "b" * 64)),
        mock.patch.object(module.run_data, "admit_no_case_tables"),
        mock.patch("sys.stderr", calls.errors),
    ):
        yield calls


def main_code(module: ModuleType) -> int:
    try:
        return int(module.main())
    except SystemExit as stopped:
        return int(stopped.code or 0)


class PublicAddress(unittest.TestCase):
    def test_a_value_that_is_not_a_literal_ipv4_address_stops_with_exit_2_before_any_call(self) -> None:
        module = runner("stack_caddy")
        for value in BAD_ADDRESSES:
            with self.subTest(value=value), entered(module, "host", "--public-address", value) as calls:
                self.assertEqual(main_code(module), 2)
                calls.host.assert_not_called()
                calls.remote.assert_not_called()
                self.assertEqual(calls.commands, [])

    def test_the_usage_error_is_fixed_and_repeats_no_part_of_the_value(self) -> None:
        module = runner("stack_caddy")
        texts = set()
        for value in ("host.example.com", "192.0.2.7/32"):
            with entered(module, "host", "--public-address", value) as calls:
                main_code(module)
            text = calls.errors.getvalue()
            texts.add(text.partition("error:")[2])
            self.assertNotIn(value, text)
            self.assertIn("--public-address", text)
        self.assertEqual(len(texts), 1)

    def test_a_literal_ipv4_address_goes_on_to_the_host_run(self) -> None:
        module = runner("stack_caddy")
        with entered(module, "host", "--public-address", "192.0.2.7", *LISTS) as calls:
            self.assertEqual(main_code(module), 0)
            calls.host.assert_called_once()

    def test_the_local_mode_does_not_need_the_address(self) -> None:
        module = runner("stack_caddy")
        with entered(module, "local") as calls, mock.patch.object(module, "run_local") as local:
            self.assertEqual(main_code(module), 0)
            local.assert_called_once()
            calls.host.assert_not_called()


class RouteLists(unittest.TestCase):
    """``--answering`` and ``--stopped`` together name each route once."""

    def words(self, answering: Sequence[str], stopped: Sequence[str] = ()) -> list[str]:
        return ["--answering", ",".join(answering), *(["--stopped", ",".join(stopped)] if stopped else [])]

    def test_lists_that_do_not_name_each_route_once_stop_with_a_fixed_usage_error_before_any_call(self) -> None:
        module = runner("stack_caddy")
        cases: dict[str, list[str]] = {
            "no list": [],
            "a route that no list names": self.words(NAMES[1:]),
            "only the stopped ones": ["--stopped", "trino"],
            "a route in both lists": self.words(NAMES, ["trino"]),
            "a route twice in a list": self.words([*NAMES, "trino"]),
            "a name that is no route": self.words([*NAMES, "no_such_route"]),
            "an empty name": self.words([*NAMES, ""]),
        }
        texts = set()
        for mode in (["host", "--public-address", "192.0.2.7"], ["reach", "--name", "n", "--address", "100.64.0.1"]):
            for label, words in cases.items():
                with self.subTest(mode=mode[0], label=label), entered(module, *mode, *words) as calls, mock.patch.object(module, "run_connection") as reach:
                    self.assertEqual(main_code(module), 2)
                    calls.host.assert_not_called()
                    calls.remote.assert_not_called()
                    reach.assert_not_called()
                    texts.add(calls.errors.getvalue().partition("error:")[2])
        self.assertEqual(len(texts), 1)
        self.assertIn("--answering", *texts)
        self.assertNotIn("no_such_route", *texts)

    def test_lists_that_name_each_route_once_go_on_to_the_host_run(self) -> None:
        module = runner("stack_caddy")
        for stopped in ([], ["trino"], ["dagster", "trino"], list(NAMES)):
            words = self.words([name for name in NAMES if name not in stopped], stopped)
            with self.subTest(stopped=stopped), entered(module, "host", "--public-address", "192.0.2.7", *words) as calls:
                self.assertEqual(main_code(module), 0)
                calls.host.assert_called_once()

    def test_a_connection_that_must_be_refused_takes_no_list(self) -> None:
        module = runner("stack_caddy")
        for words in (("reach", "--address", "100.64.0.1", "--name", "n", "--expect", "refused"), ("outsider", "--address", "100.64.0.1")):
            with self.subTest(mode=words[0]), entered(module, *words), mock.patch.object(module, "reach_checks") as reach:
                self.assertEqual(main_code(module), 0)
                reach.assert_called_once()

    def test_a_connection_mode_without_a_word_that_it_needs_stops_with_exit_2_before_the_run(self) -> None:
        module = runner("stack_caddy")
        for words in (
            ("reach", "--name", "n"),
            ("reach", "--name", "n", "--expect", "refused"),
            ("outsider",),
            ("outsider", "--address"),
            ("reach", "--address", "100.64.0.1"),
            ("reach", "--name=", "--address", "100.64.0.1", *LISTS),
        ):
            with self.subTest(words=words), entered(module, *words) as calls, mock.patch.object(module.run_minimal, "MinimalRun") as run:
                self.assertEqual(2, main_code(module))
                run.assert_not_called()
                self.assertNotEqual("", calls.errors.getvalue())
                self.assertNotIn("100.64.0.1", calls.errors.getvalue())

    def test_the_reach_mode_takes_an_answer_from_each_route_that_is_not_named_as_stopped(self) -> None:
        module = runner("stack_caddy")
        options = ("--name", "n", "--address", "100.64.0.1", *self.words([name for name in NAMES if name != "trino"], ["trino"]))
        for words in (("reach", *options), (*options, "reach")):
            with self.subTest(first=words[0]), entered(module, *words) as calls, mock.patch.object(module, "reach_checks") as reach:
                self.assertEqual(main_code(module), 0)
                reach.assert_called_once()
                self.assertEqual("100.64.0.1", reach.call_args.args[2])
                self.assertEqual(set(NAMES) - {"trino"}, reach.call_args.args[4])
                calls.host.assert_not_called()


def no_network(module: ModuleType) -> contextlib.AbstractContextManager[Any]:
    """A connection from the runner to the host's addresses fails the test at once and does not wait for a timeout."""
    refuse = mock.Mock(side_effect=AssertionError("a network call was made"))
    stack = contextlib.ExitStack()
    for name in ("try_get", "tcp_state"):
        stack.enter_context(mock.patch.object(module, name, refuse))
    return stack


class FailingPs(DockerHost):
    """The host's Docker when ``docker ps`` fails, as when the daemon is down or sudo is refused."""

    def answer(self, command: str) -> tuple[int, str]:
        if "docker ps" in command:
            self.commands.append(command)
            return 1, "Cannot connect to the Docker daemon at unix:///var/run/docker.sock\n"
        return super().answer(command)


class Discovery(unittest.TestCase):
    def stack(self, module: ModuleType, host: DockerHost) -> Any:
        return module.Stack(module.Remote(MACHINE), Record(feature="x", slug="x", rerun="x"), ["docker", "compose"])

    def test_a_docker_error_is_not_an_empty_list_of_running_interfaces(self) -> None:
        module = runner("stack_caddy")
        host = FailingPs()
        with host_at(module, host), self.assertRaises(module.DiscoveryError):
            module.running_interfaces(self.stack(module, host), load_routes(), set())

    def test_an_empty_project_is_still_an_empty_list(self) -> None:
        module = runner("stack_caddy")
        host = DockerHost({})
        with host_at(module, host):
            self.assertEqual(module.running_interfaces(self.stack(module, host), load_routes(), set()), set())

    def test_the_host_mode_fails_the_setup_case_and_stops_there(self) -> None:
        module = runner("stack_caddy")
        record = Record(feature="x", slug="x", rerun="x")
        arguments = SimpleNamespace(answering="grafana", public_address="192.0.2.7")
        with host_at(module, FailingPs()), mock.patch.object(module, "host_facts", return_value=("host-a.ts.net", "100.64.0.1")), no_network(module):
            module.run_host(record, arguments, MACHINE)
        self.assertEqual([(item.case, item.step, item.passed) for item in record.observations], [("interfaces that run", "setup", False)])

    def compared(self, answering: Sequence[str], services: Sequence[str]) -> Any:
        """The comparison of the host mode, on a host where ``services`` run, for a caller who named ``answering`` and every other route as stopped."""
        module = runner("stack_caddy")
        record = Record(feature="x", slug="x", rerun="x")
        arguments = SimpleNamespace(answering=",".join(answering), public_address="192.0.2.7")
        with (
            host_at(module, DockerHost(dict.fromkeys(services, "healthy"))),
            mock.patch.object(module, "host_facts", return_value=("host-a.ts.net", "100.64.0.1")),
            mock.patch.object(module.Stack, "health", return_value="unhealthy"),
            no_network(module),
        ):
            module.run_host(record, arguments, MACHINE)
        self.assertEqual(["interfaces that run", "deployed service"], [item.case for item in record.observations], "a missing route does not end the run")
        return record.observations[0]

    def test_the_host_mode_passes_when_the_interfaces_that_run_are_the_named_ones(self) -> None:
        for answering, services in (
            (["grafana", "dagster", "airbyte"], ["caddy", "grafana", "dagster_webserver"]),
            (["airbyte", "grafana"], ["caddy", "grafana"]),
            (["airbyte"], ["caddy"]),
        ):
            with self.subTest(answering=answering):
                self.assertTrue(self.compared(answering, services).passed)

    def test_the_host_mode_fails_when_an_interface_that_ran_before_does_not_run(self) -> None:
        found = self.compared(["grafana", "dagster", "trino"], ["caddy", "grafana"])
        self.assertFalse(found.passed)
        self.assertIn("each interface that must answer runs: False", found.observed)
        self.assertIn("no interface that is named as stopped runs: True", found.observed)

    def test_the_host_mode_fails_when_an_interface_that_is_named_as_stopped_runs(self) -> None:
        found = self.compared(["grafana"], ["caddy", "grafana", "trino"])
        self.assertFalse(found.passed)
        self.assertIn("each interface that must answer runs: True", found.observed)
        self.assertIn("no interface that is named as stopped runs: False", found.observed)


class AfterARestart(unittest.TestCase):
    """The whole host run after a restart that left Dagster and Trino down: their ports answer the gateway error."""

    def failed(self, stopped: Sequence[str]) -> list[str]:
        module = runner("stack_caddy")
        record = Record(feature="x", slug="x", rerun="x")
        services = [name for name in NAMES if name not in ("dagster", "trino", "airbyte")]
        running = {*services, "airbyte"}
        arguments = SimpleNamespace(answering=",".join(name for name in NAMES if name not in stopped), public_address="192.0.2.7")
        labels = {route.port: route.name for route in load_routes()}

        def answer(_address: str, port: int, _name: str, _path: str, *, verify: bool) -> Any:
            self.assertTrue(verify)
            label = labels.get(port, "gateway")
            down = label not in running and label != "gateway"
            if down:
                return module.Answer(502, f"Gateway error 502: the service behind {label} is not running or does not answer.", "c", True)
            return module.Answer(200, "gateway ok", "c", True)

        with (
            host_at(module, DockerHost(dict.fromkeys(["caddy", *services], "healthy"))),
            mock.patch.object(module, "host_facts", return_value=("host-a.ts.net", "100.64.0.1")),
            mock.patch.multiple(module, try_get=answer, memory_case=mock.Mock(), public_address_cases=mock.Mock()),
            mock.patch.object(module.Stack, "health", return_value="healthy"),
        ):
            module.run_host(record, arguments, MACHINE)
        cases = ("interfaces that run", *module.PORT_CASES.values())
        return [item.case for item in record.observations if not item.passed and item.case in cases]

    def test_two_interfaces_that_did_not_come_back_fail_the_run_by_name(self) -> None:
        self.assertEqual(["interfaces that run", "trino port", "dagster port"], self.failed([]))

    def test_the_same_two_pass_when_the_caller_names_them_as_stopped(self) -> None:
        self.assertEqual([], self.failed(["dagster", "trino"]))

    def test_naming_one_of_them_still_fails_for_the_other(self) -> None:
        self.assertEqual(["interfaces that run", "dagster port"], self.failed(["trino"]))


class ReplacedAtTheSockets(DockerHost):
    """The deployed Caddy, which becomes another container, or is started again, once the run has read the sockets."""

    def __init__(self, change: str) -> None:
        super().__init__({"caddy": "healthy"})
        self.change = change
        self.changed = False

    def identifier(self, service: str) -> str:
        return super().identifier(f"{service}_new" if self.changed and self.change == "another container" else service)

    def answer(self, command: str) -> tuple[int, str]:
        code, output = super().answer(command)
        if "State.StartedAt" in command and output == "unsupported format\n":
            return 0, f"2026-12-24T10:00:0{int(self.changed and self.change == 'started again')}.000000000Z\n"
        self.changed = self.changed or "ss -H" in command
        return code, output


class OneContainerThroughout(unittest.TestCase):
    """The host mode reads the health, the network mode, the limit and the sockets one after another: they count only for one start of one container."""

    def test_a_container_that_was_replaced_or_started_again_between_the_readings_fails_by_name(self) -> None:
        module = runner("stack_caddy")
        for change, held in (("nothing", True), ("another container", False), ("started again", False)):
            record = Record(feature="x", slug="x", rerun="x")
            host = ReplacedAtTheSockets(change)
            with (
                self.subTest(change=change),
                host_at(module, host),
                mock.patch.object(module, "host_facts", return_value=("host-a.ts.net", "100.64.0.1")),
                mock.patch.multiple(module, reach_checks=mock.Mock(return_value={"one"}), public_address_cases=mock.Mock(), memory_case=mock.Mock()),
            ):
                module.run_host(record, SimpleNamespace(answering="airbyte", public_address="192.0.2.7"), MACHINE)
                self.assertTrue(host.changed, "the control: the run read the sockets")
                self.assertEqual([held], [item.passed for item in record.observations if item.case == "deployed service through the checks"])


if __name__ == "__main__":
    unittest.main()

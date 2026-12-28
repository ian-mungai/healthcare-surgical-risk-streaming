"""The host runners accept a read only in its exact expected form: any other reply is an ``Unread`` and fails the case (fix round 4, recheck 3 of 5f85871).

The runners stay untracked, so each test skips when its runner is not on this machine. Docker, SSH, Prometheus, Loki and the connections are stand-ins:
no cloud, Docker or Spark runs here.

Failure modes covered here:

- A Prometheus or Loki answer whose status is not ``success``, or whose ``result`` is not a list of objects with the fields used (a mapping, a text, null,
  items of another shape), reads as "no series" or "no lines", so an absence is concluded from a reply that held no result.
- The wait for a metric that must stay missing ends at its deadline with a message although some poll was unread, so the absence was never read.
- A start time is any text, so two reads that differ only in their last fractional digit, or that are not timestamps, read as equal or as read. The monitoring
  snapshot takes any word as a container ID.
- A refusal on a port is decided from the TLS exchange or from any error of the connect: a timeout, an unreachable network or any error reads as "refused", and
  an open port whose TLS fails reads as closed (Caddy's public address and outsider cases, and the probes of the other addresses of this computer in Nessie,
  OpenBao and the catalog proof).
"""

from __future__ import annotations

import ast
import contextlib
import ipaddress
import json
import sys
import tempfile
import textwrap
import unittest
from collections import ChainMap
from collections.abc import Callable, Iterator, Mapping, MutableMapping
from pathlib import Path
from subprocess import CompletedProcess
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts import results
from scripts.project_config import ROOT
from tests.e2e.run_record import DROPPED, OPEN, REFUSED, Record, Unread
from tests.fast import run_minimal, run_registry, tool_reply
from tests.fast.test_runner_failed_reads import GOOD, ID, OTHER, UNREAD_CASES, added, failed, inspect_answers, only, record, shaped
from tests.fast.test_runner_stdout_alone import Noisy, own_stack, runner
from tests.fast.whole_reply import reply_row

OTHER_ID = "fedcba9876543210" * 4
NANOS = "2026-11-25T00:00:00.123456789Z"
NANOS_NEXT = "2026-11-25T00:00:00.123456788Z"
STARTED = ("stack_caddy", "stack_nessie", "stack_monitoring")


class Series(unittest.TestCase):
    """The parsers of Prometheus and Loki answers: a status of success and a list of objects with the fields used, or an ``Unread``."""

    def stack(self, status: int, text: str) -> Any:
        module = runner("stack_monitoring")
        target = SimpleNamespace(
            http=lambda port, method, path, **keywords: (status, text),
            ports={"prometheus": 9090, "loki": 3100},
            project="p",
            compose_directory="/c",
            secrets_directory="/s",
            env_files=(),
        )
        return module.Stack(target, record("stack_monitoring"), "0a1b2c3d")

    def instant(self, result: Any, status: Any = "success", kind: str = "vector") -> str:
        document: dict[str, Any] = {"data": {"resultType": kind, "result": result}}
        if status is not None:
            document["status"] = status
        return json.dumps(document)

    def streams(self, result: Any, status: Any = "success") -> str:
        document: dict[str, Any] = {"data": {"resultType": "streams", "result": result}}
        if status is not None:
            document["status"] = status
        return json.dumps(document)

    SERIES = {"metric": {"a": "b"}, "value": [1.0, "1"]}
    STREAM = {"stream": {"a": "b"}, "values": [["1", "line"]]}

    def test_a_prometheus_answer_in_the_exact_form_is_read(self) -> None:
        self.assertEqual(self.stack(200, self.instant([self.SERIES])).prometheus_read("x"), [self.SERIES])
        self.assertEqual(self.stack(200, self.instant([])).prometheus_read("x"), [])

    def test_a_prometheus_answer_in_another_form_is_unread(self) -> None:
        for label, text in {
            "an error status": self.instant([], "error"),
            "no status": self.instant([], None),
            "a status that is not text": self.instant([], True),
            "a result that is a mapping": self.instant({}),
            "a result that is a text": self.instant("[]"),
            "a result that is null": self.instant(None),
            "a result with a number": self.instant([1]),
            "a series that is a list": self.instant([[1, 2]]),
            "a series without a metric": self.instant([{"value": [1.0, "1"]}]),
            "a series without a value": self.instant([{"metric": {}}]),
            "a value that is not a pair": self.instant([{"metric": {}, "value": [1.0]}]),
            "a value that is a text": self.instant([{"metric": {}, "value": "1"}]),
            "a sample that is not text": self.instant([{"metric": {}, "value": [1.0, 1]}]),
            "a metric that is a list": self.instant([{"metric": [], "value": [1.0, "1"]}]),
            "data that is a list": json.dumps({"status": "success", "data": []}),
            "no data": json.dumps({"status": "success"}),
            "a document that is a list": "[]",
            "a document that is null": "null",
            "no document": "",
        }.items():
            with self.subTest(case=label):
                self.assertIsInstance(self.stack(200, text).prometheus_read("x"), Unread)
                self.assertFalse(self.stack(200, text).no_series("x"))
                self.assertEqual(self.stack(200, text).prometheus("x"), [])

    def test_a_prometheus_range_answer_needs_the_same_exact_form(self) -> None:
        series = {"metric": {}, "values": [[1.0, "1"], [2.0, "1"]]}
        self.assertEqual(self.stack(200, self.instant([series], kind="matrix")).prometheus_range("x", 1.0, 2.0), [series])
        for label, text in {
            "an error status": self.instant([series], "error", kind="matrix"),
            "a result that is a mapping": self.instant({"metric": {}, "values": []}, kind="matrix"),
            "a series without values": self.instant([{"metric": {}}], kind="matrix"),
            "values that are a text": self.instant([{"metric": {}, "values": "ab"}], kind="matrix"),
            "a pair of the wrong length": self.instant([{"metric": {}, "values": [[1.0]]}], kind="matrix"),
        }.items():
            with self.subTest(case=label):
                self.assertEqual(self.stack(200, text).prometheus_range("x", 1.0, 2.0), [])
                self.assertIsInstance(self.stack(200, text).prometheus_range_read("x", 1.0, 2.0), Unread)

    def test_a_loki_answer_in_the_exact_form_is_read(self) -> None:
        self.assertEqual(self.stack(200, self.streams([self.STREAM])).loki_read('{a="b"}', 1, 2), [(1, {"a": "b"}, "line")])
        self.assertEqual(self.stack(200, self.streams([])).loki_read('{a="b"}', 1, 2), [])

    def test_a_loki_answer_in_another_form_is_unread(self) -> None:
        for label, text in {
            "an error status": self.streams([], "error"),
            "no status": self.streams([], None),
            "a result that is a mapping": self.streams({}),
            "a result that is a text": self.streams("[]"),
            "a result that is null": self.streams(None),
            "a stream that is a list": self.streams([[1]]),
            "a stream without labels": self.streams([{"values": [["1", "line"]]}]),
            "a stream without values": self.streams([{"stream": {}}]),
            "values that are a mapping": self.streams([{"stream": {}, "values": {}}]),
            "a value that is a text": self.streams([{"stream": {}, "values": ["ab"]}]),
            "a value of three items": self.streams([{"stream": {}, "values": [["1", "line", "x"]]}]),
            "a stamp that is not digits": self.streams([{"stream": {}, "values": [["now", "line"]]}]),
            "a line that is not text": self.streams([{"stream": {}, "values": [["1", 2]]}]),
            "labels that are a list": self.streams([{"stream": [], "values": [["1", "line"]]}]),
            "a document that is null": "null",
        }.items():
            with self.subTest(case=label):
                self.assertIsInstance(self.stack(200, text).loki_read('{a="b"}', 1, 2), Unread)
                self.assertFalse(self.stack(200, text).no_lines('{a="b"}', 1, 2))
                self.assertEqual(self.stack(200, text).loki_lines('{a="b"}', 1, 2), [])


class Clock:
    """A clock that moves one second at each reading and never sleeps, so a bounded wait ends at once."""

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        self.now += 1.0
        return self.now

    def sleep(self, seconds: float) -> None:
        return None


class MissingMetric(unittest.TestCase):
    """The case of a metric that must stay missing until its deadline fails when any read of the wait is unread."""

    GOOD_EMPTY = (200, json.dumps({"status": "success", "data": {"resultType": "vector", "result": []}}))
    UNREAD = (200, json.dumps({"status": "error", "data": {"resultType": "vector", "result": []}}))
    PRESENT = (200, json.dumps({"status": "success", "data": {"resultType": "vector", "result": [{"metric": {}, "value": [1.0, "1"]}]}}))

    def case(self, *answers: tuple[int, str], message_costs: float = 0.0) -> tuple[Record, list[str]]:
        """The case with ``answers`` and a clock that every reading moves by one second. Formatting the wait's error as text moves it by ``message_costs``."""
        module = runner("stack_monitoring")
        queue: Iterator[tuple[int, str]] = iter(answers)
        last = {"answer": answers[-1]}
        paths: list[str] = []

        def http(port: int, method: str, path: str, **keywords: object) -> tuple[int, str]:
            paths.append(path)
            last["answer"] = next(queue, last["answer"])
            return last["answer"]

        target = SimpleNamespace(http=http, ports={"prometheus": 9090, "loki": 3100}, project="p", compose_directory="/c", secrets_directory="/s", env_files=())
        run = record("stack_monitoring")
        stack = module.Stack(target, run, "0a1b2c3d")
        clock = Clock()
        fake = SimpleNamespace(monotonic=clock.monotonic, sleep=clock.sleep)

        def formatted(error: Exception) -> str:
            clock.now += message_costs
            return "".join(error.args)

        with (
            mock.patch.object(module, "SHORT_DEADLINE_SECONDS", 4),
            mock.patch.object(module, "time", fake),
            mock.patch.object(tool_reply, "time", fake),
            mock.patch.object(module.WaitError, "__str__", formatted),
        ):
            module.missing_metric_case(stack)
        return run, paths

    NAME = "metric of a service that is not running"

    def test_the_seconds_waited_are_those_of_the_named_wait_alone(self) -> None:
        """Round 1 timed a function that also formatted the wait's error as text, so the seconds held the formatting too."""
        seconds = []
        for costs in (0.0, 1000.0):
            run, _ = self.case(self.GOOD_EMPTY, message_costs=costs)
            seconds.append(float(only(run, self.NAME).observed.rsplit("waited seconds: ", 1)[1]))
        self.assertEqual(seconds[0], seconds[1])
        self.assertGreater(seconds[0], 0.0)

    def test_every_read_in_the_exact_form_and_empty_to_the_deadline_passes(self) -> None:
        run, paths = self.case(self.GOOD_EMPTY)
        self.assertEqual(failed(run), [])
        self.assertGreaterEqual(len(paths), 3)

    def test_one_unread_poll_in_the_middle_of_the_wait_fails_the_case(self) -> None:
        run, paths = self.case(self.GOOD_EMPTY, self.GOOD_EMPTY, self.UNREAD, self.GOOD_EMPTY)
        self.assertEqual(failed(run), [self.NAME])
        self.assertIn("every read of the wait was exact: False", only(run, self.NAME).observed)

    def test_an_unread_first_poll_or_last_poll_fails_the_case(self) -> None:
        self.assertEqual(failed(self.case(self.GOOD_EMPTY, self.UNREAD, self.GOOD_EMPTY)[0]), [self.NAME])
        run, _ = self.case(self.GOOD_EMPTY, self.GOOD_EMPTY, self.GOOD_EMPTY, self.GOOD_EMPTY, self.UNREAD)
        self.assertEqual(failed(run), [self.NAME])

    def test_an_unread_read_before_the_wait_fails_the_case(self) -> None:
        run, _ = self.case(self.UNREAD, self.GOOD_EMPTY)
        self.assertEqual(failed(run), [self.NAME])

    def test_a_poll_that_answers_with_no_http_status_fails_the_case(self) -> None:
        self.assertEqual(failed(self.case(self.GOOD_EMPTY, self.GOOD_EMPTY, (0, "no answer"), self.GOOD_EMPTY)[0]), [self.NAME])

    def test_a_series_that_appears_during_the_wait_fails_the_case(self) -> None:
        run, _ = self.case(self.GOOD_EMPTY, self.GOOD_EMPTY, self.PRESENT)
        self.assertEqual(failed(run), [self.NAME])


class WholeNumberReads(unittest.TestCase):
    """The counts and limits that a command printed are read through ``tests.fast.tool_reply.probe_number`` (exit 0, one whole number line and no
    diagnostic)."""

    def test_the_file_count_is_one_whole_number_line_or_minus_one(self) -> None:
        module = runner("stack_monitoring")
        self.assertEqual((1, 0), (module.file_count(0, "1\n", ""), module.file_count(0, "0\n", "")))
        self.assertEqual(-1, module.file_count(0, "1\n", "find: /data: Permission denied\n"))
        for code, text in ((1, "1\n"), (0, "1"), (0, " 1\n"), (0, "a notice\n1\n"), (0, "1\n1\n"), (0, "01\n"), (0, "9" * 4500 + "\n")):
            with self.subTest(code=code, text=text[:12]):
                self.assertEqual(-1, module.file_count(code, text, ""))

    def memory(self, text: str) -> tuple[Record, Any]:
        module = runner("stack_monitoring")
        limit = module.load_limits().services
        run = record("stack_monitoring")
        stack = SimpleNamespace(
            record=run,
            container=lambda service: "abc",
            of_container_apart=lambda found, *words: (0, text.format(limit=limit["postgres"].memory_limit_mib * module.CONTAINER_LIMIT_MIB), ""),
            prometheus=lambda expression: [],
        )
        module.memory_case(stack)
        return run, module

    def test_a_limit_that_is_not_one_whole_number_line_makes_no_comparison(self) -> None:
        name = "a limit that is one MiB off"
        run, _ = self.memory("{limit}\n")
        self.assertNotIn(name, failed(run))
        for text in (" {limit}\n", "{limit}", "0{limit}\n", "a notice\n{limit}\n", "{limit}\n{limit}\n"):
            with self.subTest(text=text):
                run, _ = self.memory(text)
                self.assertIn(name, failed(run))


class ProbeLaunches(unittest.TestCase):
    """Each ``docker run`` of the monitoring runner's own containers starts from the image on this computer (``tests.fast.tool_reply.launch_words``)."""

    def launched(self) -> list[list[str]]:
        module = runner("stack_monitoring")
        sent: list[list[str]] = []

        def command(words: list[str], **_: object) -> tuple[int, str]:
            sent.append(list(words))
            return 0, ""

        def apart(words: list[str], **_: object) -> tuple[int, str, str]:
            return (*command(words), "")

        target = SimpleNamespace(
            run=command, read=command, read_apart=apart, ports={}, project="p", compose_directory="/c", secrets_directory="/s", env_files=()
        )
        stack = module.Stack(target, record("stack_monitoring"), "0a1b2c3d")
        registry = SimpleNamespace(
            run="0a1b2c3d",
            add=lambda *_: "entry",
            created=lambda *_: None,
            end_creation=lambda *_, **__: None,
            one_off_returned=lambda *_, **__: None,
            entries=lambda *_: [],
        )
        stack.registry = registry
        # The one launch path is tested by its own modules: here the send alone is looked at.
        with mock.patch.object(module, "launch", lambda _registry, _read, _entries, send: send()):
            stack.detached("p2m_marker_0a1b2c3d", "alpine:3.20", "sh", "-c", "true")
            stack.one_off("config", ["-v", "volume:/loki", "alpine:3.20", "sh", "-c", "true"])
        return sent

    def test_a_detached_container_and_a_one_off_never_pull_their_image(self) -> None:
        sent = self.launched()
        self.assertEqual(2, len(sent))
        for words in sent:
            with self.subTest(words[:3]):
                self.assertEqual(["docker", "run", "--pull", "never"], words[:4])
                self.assertEqual(1, sum(word.startswith("--pull") for word in words))
                self.assertLess(words.index("--pull"), words.index("alpine:3.20"))


class StartTimes(unittest.TestCase):
    """A start time is an RFC 3339 timestamp with every fractional digit, and the monitoring snapshot is a 64 digit container ID and a timestamp."""

    def caddy_local(self, module: Any) -> Any:
        """A local run of the Caddy runner with its own registry: a later start launches under the names that the run marked (design M4)."""
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="caddy_local_"))), "0a1b2c3d")
        local = module.LocalRun(SimpleNamespace(token=registry.run, registry=registry))
        local.register_project()
        for entry in local.compose_entries:
            registry.clear(entry)
        return local

    def second_start(self, name: str, first: tuple[int, str], second: tuple[int, str]) -> Record:
        module = runner(name)
        run = record("" if name == "stack_caddy" else name)
        listed = {"id_text": ID} if name == "stack_caddy" else {}
        target = Noisy(inspect_answers(shaped(name, first), shaped(name, second), **listed))
        if name == "stack_caddy":
            stack = module.Stack(target, run, ["docker", "compose"])
            module.second_start_case(stack, self.caddy_local(module), stack.container())
        elif name == "stack_nessie":
            with own_stack(module):
                module.idempotence(module.Stack(target, run))
        else:
            with own_stack(module):
                module.idempotence_case(module.Stack(target, run, "0a1b2c3d"))
        return run

    def case_name(self, name: str) -> str:
        return "second start" if name == "stack_caddy" else "second start of the stack"

    def test_the_three_runners_with_a_start_time_are_all_covered(self) -> None:
        self.assertEqual(STARTED, ("stack_caddy", "stack_nessie", "stack_monitoring"))

    def test_a_start_time_with_nanoseconds_that_is_the_same_passes(self) -> None:
        for name in STARTED:
            with self.subTest(runner=name):
                self.assertEqual(failed(self.second_start(name, (0, NANOS + "\n"), (0, NANOS + "\n"))), [])

    def test_a_start_time_that_differs_in_the_last_fractional_digit_fails(self) -> None:
        for name in STARTED:
            with self.subTest(runner=name):
                self.assertEqual(failed(self.second_start(name, (0, NANOS + "\n"), (0, NANOS_NEXT + "\n"))), [self.case_name(name)])

    def test_a_text_that_is_not_a_timestamp_is_unread_on_either_side(self) -> None:
        for name in STARTED:
            for text in (
                "started",
                "2026-11-25",
                "2026-11-25T00:00:00",
                "2026-13-45T00:00:00Z",
                "0001-01-01T00:00:00Z",
                "Warning: Permanently added to the list",
            ):
                with self.subTest(runner=name, text=text):
                    self.assertEqual(failed(self.second_start(name, (0, text + "\n"), (0, text + "\n"))), [self.case_name(name)])
                    self.assertEqual(failed(self.second_start(name, (0, text + "\n"), GOOD)), [self.case_name(name)])
                    self.assertEqual(failed(self.second_start(name, GOOD, (0, text + "\n"))), [self.case_name(name)])

    def test_the_failed_reads_of_the_earlier_rounds_stay_unread(self) -> None:
        for name in STARTED:
            for label, answer in UNREAD_CASES.items():
                with self.subTest(runner=name, answer=label):
                    self.assertEqual(failed(self.second_start(name, answer, answer)), [self.case_name(name)])
                    self.assertEqual(failed(self.second_start(name, answer, OTHER)), [self.case_name(name)])
        self.assertEqual(failed(self.second_start("stack_caddy", GOOD, GOOD)), [])

    def test_the_monitoring_snapshot_needs_a_full_container_id(self) -> None:
        for label, text in {
            "a short ID": f"abc123 {NANOS}",
            "an ID of 63 digits": f"{ID[:63]} {NANOS}",
            "an ID of 65 digits": f"{ID}0 {NANOS}",
            "an upper case ID": f"{ID.upper()} {NANOS}",
            "an ID that is not hexadecimal": f"{'z' * 64} {NANOS}",
            "no ID": NANOS,
            "an ID only": ID,
            "a third word": f"{ID} {NANOS} extra",
            "a warning in front": f"Warning: Permanently added {ID} {NANOS}",
        }.items():
            with self.subTest(case=label):
                run = self.monitoring_second_start((0, text + "\n"), (0, text + "\n"))
                self.assertEqual(failed(run), ["second start of the stack"])

    def monitoring_second_start(self, first: tuple[int, str], second: tuple[int, str]) -> Record:
        module = runner("stack_monitoring")
        run = record("stack_monitoring")
        with own_stack(module):
            module.idempotence_case(module.Stack(Noisy(inspect_answers(first, second)), run, "0a1b2c3d"))
        return run

    def test_the_monitoring_snapshot_that_is_the_same_passes_and_one_with_another_id_or_start_fails(self) -> None:
        same = (0, f"{ID} {NANOS}\n")
        self.assertEqual(failed(self.monitoring_second_start(same, same)), [])
        self.assertEqual(failed(self.monitoring_second_start(same, (0, f"{OTHER_ID} {NANOS}\n"))), ["second start of the stack"])
        self.assertEqual(failed(self.monitoring_second_start(same, (0, f"{ID} {NANOS_NEXT}\n"))), ["second start of the stack"])


def inventory(module: ModuleType, addresses: list[str] | None) -> Any:
    """``addresses`` in place of the runner's read of this computer's addresses, or, with ``None``, the runner's own read."""
    return mock.patch.object(module, "local_addresses", return_value=addresses) if addresses is not None else contextlib.nullcontext()


def always(state: str | Unread) -> Callable[[str, int, float], str | Unread]:
    """A ``tcp_state`` that gives ``state`` for every address and port."""
    return lambda address, port, timeout: state


def unread_first(error: str) -> Callable[[str, int, float], str | Unread]:
    """A ``tcp_state`` that is unread for the first of ``ADDRESSES`` and refused for the others."""
    return lambda address, port, timeout: Unread(error) if address == ADDRESSES[0] else REFUSED


class CaddyProbes(unittest.TestCase):
    """The public address and the outsider cases decide from the TCP connect alone and name the state each port gave."""

    def routes(self, module: ModuleType) -> list[Any]:
        return list(module.load_routes())

    def public(self, probe: Callable[[str, int, float], str | Unread], control: Callable[[str, int, float], str | Unread] | None = None) -> Record:
        module = runner("stack_caddy")
        run = record()

        def both(address: str, port: int, timeout: float) -> str | Unread:
            return (control or probe)(address, port, timeout) if address == "100.64.0.1" else probe(address, port, timeout)

        with mock.patch.object(module, "tcp_state", both):
            module.public_address_cases(run, "192.0.2.7", "100.64.0.1", self.routes(module))
        return run

    def test_a_public_address_that_refuses_or_drops_every_port_and_a_tailscale_address_that_is_open_pass(self) -> None:
        for state in (REFUSED, DROPPED):
            with self.subTest(state=state):
                run = self.public(always(state), always(OPEN))
                self.assertEqual(failed(run), [])
                self.assertTrue(all("refused or dropped: True" in item.observed for item in run.observations if item.step == "public address"))

    def test_a_port_that_is_open_on_the_public_address_fails_whatever_tls_does_after(self) -> None:
        run = self.public(lambda a, p, t: OPEN if p == 443 else REFUSED, lambda a, p, t: OPEN)
        self.assertEqual(failed(run), ["https port"])
        self.assertIn("refused or dropped: False", only(run, "https port").observed)

    def test_a_port_that_is_unread_on_the_public_address_fails(self) -> None:
        run = self.public(lambda a, p, t: Unread("ENETUNREACH") if p == 80 else REFUSED, lambda a, p, t: OPEN)
        self.assertEqual(failed(run), ["http port"])
        self.assertIn("refused or dropped: False", only(run, "http port").observed)

    def test_the_control_fails_when_the_tailscale_address_is_not_open_or_not_read(self) -> None:
        for state in (REFUSED, DROPPED, Unread("EHOSTUNREACH")):
            with self.subTest(state=str(state)):
                run = self.public(always(REFUSED), always(state))
                self.assertEqual(failed(run), ["public address control"])

    def test_the_control_is_read_once_and_names_its_state(self) -> None:
        reads: list[str] = []
        module = runner("stack_caddy")

        def probe(address: str, port: int, timeout: float) -> str | Unread:
            reads.append(address)
            return OPEN if address == "100.64.0.1" else REFUSED

        with mock.patch.object(module, "tcp_state", probe):
            module.public_address_cases(record(), "192.0.2.7", "100.64.0.1", self.routes(module))
        self.assertEqual(reads.count("100.64.0.1"), 1)

    def outsider(self, probe: Callable[[str, int, float], str | Unread], answer: object = "no answer (SSLError)") -> Record:
        module = runner("stack_caddy")
        run = record()
        with mock.patch.object(module, "tcp_state", probe), mock.patch.object(module, "try_get", return_value=answer):
            module.reach_checks(run, "n", "100.64.0.1", self.routes(module), set(), expect="refused", verify=False, where="outside")
        return run

    def test_an_outsider_that_is_refused_or_dropped_on_every_port_passes(self) -> None:
        for state in (REFUSED, DROPPED):
            with self.subTest(state=state):
                run = self.outsider(always(state))
                self.assertEqual(failed(run), [])
                self.assertTrue(all("refused or dropped: True" in item.observed for item in added(run)))

    def test_an_outsider_whose_connect_succeeds_fails_although_tls_fails_after_it(self) -> None:
        run = self.outsider(lambda a, p, t: OPEN if p == 9440 else DROPPED)
        self.assertEqual(len(failed(run)), 1)
        self.assertIn("refused or dropped: False", only(run, failed(run)[0]).observed)

    def test_an_outsider_whose_connect_is_unread_fails_although_the_tls_attempt_failed(self) -> None:
        run = self.outsider(lambda a, p, t: Unread("ENETUNREACH"))
        self.assertEqual(len(failed(run)), len(added(run)))
        self.assertTrue(all("refused or dropped: False" in item.observed for item in added(run)))

    def test_the_refusal_case_makes_no_tls_request(self) -> None:
        module = runner("stack_caddy")
        refuse = mock.Mock(side_effect=AssertionError("a TLS request was made"))
        with mock.patch.object(module, "tcp_state", lambda a, p, t: REFUSED), mock.patch.object(module, "try_get", refuse):
            module.reach_checks(record(), "n", "100.64.0.1", self.routes(module), set(), expect="refused", verify=False, where="outside")
        refuse.assert_not_called()


ADDRESSES = ["10.0.0.5", "192.168.1.9"]


def listings(
    first: list[str], second: list[str], first6: tuple[str, ...] = (), second6: tuple[str, ...] = ()
) -> Callable[[str, list[str]], CompletedProcess[str]]:
    """The answer of each program that reads this computer's addresses, each in the form that it prints: ``ip -o addr show`` and ``ifconfig`` list ``first``
    and ``first6``, the kernel's tables of local addresses on Linux list ``second`` and ``second6`` and ``netstat`` on macOS lists ``second``; each lists the
    loopback addresses too. Any other program is not there."""
    lifetimes = "\\       valid_lft forever preferred_lft forever"

    def answer(program: str, arguments: list[str]) -> CompletedProcess[str]:
        name = program.rsplit("/", 1)[-1]
        if name == "ip":
            text = f"1: lo    inet 127.0.0.1/8 scope host lo{lifetimes}\n1: lo    inet6 ::1/128 scope host {lifetimes}\n"
            text += "".join(f"{n + 2}: eth{n}    inet {a}/24 brd 192.0.2.255 scope global eth{n}{lifetimes}\n" for n, a in enumerate(first))
            text += "".join(f"{n + 2}: eth{n}    inet6 {a}/64 scope global {lifetimes}\n" for n, a in enumerate(first6))
        elif name == "ifconfig":
            text = "lo0: flags=8049<UP,LOOPBACK>\n\tinet 127.0.0.1 netmask 0xff000000\n\tinet6 ::1 prefixlen 128 \n" + "".join(
                f"en{n}: flags=8863<UP>\n\tinet {a} netmask 0xffffff00 broadcast 192.0.2.255\n" for n, a in enumerate(first)
            )
            text += "".join(f"en{n + 10}: flags=8863<UP>\n\tinet6 {a} prefixlen 64 autoconf secured \n" for n, a in enumerate(first6))
            text += "utun3: flags=8051<UP,POINTOPOINT,RUNNING,MULTICAST>\n\tinet 127.0.0.1 --> 127.0.0.1 netmask 0xffffffff\n"
        elif name == "cat" and arguments == ["/proc/net/fib_trie"]:
            text = "Local:\n  +-- 0.0.0.0/0 3 0 5\n     |-- 127.0.0.1\n        /32 host LOCAL\n     |-- 192.0.2.0\n        /24 link UNICAST\n" + "".join(
                f"     |-- {a}\n        /32 host LOCAL\n" for a in second
            )
        elif name == "cat" and arguments == ["/proc/net/if_inet6"]:
            rows = [("::1", "01", "80", "10", "lo"), *((a, f"{n + 2:02x}", "40", "00", f"eth{n}") for n, a in enumerate(second6))]
            text = "".join(
                f"{ipaddress.IPv6Address(a).exploded.replace(':', '')} {i} {length} {scope} 80 {device:>8}\n" for a, i, length, scope, device in rows
            )
        elif name == "netstat":
            text = "Name  Mtu   Network       Address            Ipkts Ierrs    Opkts Oerrs  Coll\n"
            text += "lo0   16384 <Link#1>                      9     0        9     0     0\n"
            text += "lo0   16384 127           127.0.0.1          9     -        9     -     -\n"
            text += "".join(f"en{n}   1500  192.0.2/24    {a}         9     -        9     -     -\n" for n, a in enumerate(second))
        else:
            raise FileNotFoundError(program)
        return CompletedProcess([program, *arguments], 0, text, "")

    return answer


def on_platform(platform: str) -> Any:
    """The runners' read of this computer's addresses as on ``platform`` (``linux`` or ``darwin``), whatever this computer is."""
    return mock.patch.object(sys, "platform", platform)


class OtherAddresses(unittest.TestCase):
    """No other address of this computer may accept a connection on the service's port: each is read from the TCP connect alone."""

    def nessie(self, probe: Callable[[str, int, float], str | Unread], addresses: list[str] | None) -> Record:
        """The case over ``addresses`` as the inventory of this computer, or, with ``None``, over the runner's own read of it."""
        module = runner("stack_nessie")
        run = record("stack_nessie")
        with inventory(module, addresses), mock.patch.object(module, "tcp_state", probe):
            module.other_address_case(run, 19120)
        return run

    def openbao(self, probe: Callable[[str, int, float], str | Unread], addresses: list[str]) -> Record:
        module = runner("stack_openbao")
        run = record("stack_openbao")
        stack = SimpleNamespace(record=run, seal_state=lambda: "sealed=false")
        with mock.patch.object(module, "local_addresses", return_value=addresses), mock.patch.object(module, "tcp_state", probe):
            module.other_addresses(stack, 8200)
        return run

    def catalog(self, probe: Callable[[str, int, float], str | Unread], addresses: list[str] | None) -> Record:
        module = runner("catalog_proof")

        def run_target(args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str, str]:
            if "ps" in args and "compose" in args:
                return 0, "abc123\n", ""
            return 0, json.dumps({"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8080"}]}) + "\n", ""

        target = SimpleNamespace(compose_directory="/c", secrets_directory="/s", project="p", run=run_target)
        minimal = run_minimal.MinimalRecord(feature="reads", slug="catalog_proof", rerun="none", sources=(Path(str(module.__file__)),))
        with inventory(module, addresses), mock.patch.object(module, "tcp_state", probe):
            module.ports_case(module.Stack(target, minimal), minimal, 8080)
        return minimal

    def read(
        self, kind: str, answer: Callable[[str, list[str]], CompletedProcess[str]], probe: Callable[[str, int, float], str | Unread] | None = None
    ) -> list[str]:
        """The failed cases of ``kind`` when its own read of the addresses gets ``answer`` for each program it runs."""
        module = runner("stack_nessie" if kind == "nessie" else "catalog_proof")

        def command(program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
            return answer(program, arguments)

        with mock.patch.object(module, "run_command", command):
            return failed(getattr(self, kind)(probe or always(REFUSED), None))

    INVENTORY_CASES = {"nessie": "API on another address of the machine", "catalog": "web interface address"}

    def test_an_address_inventory_whose_command_failed_or_that_does_not_list_the_loopback_address_fails_the_port_check(self) -> None:
        good = listings(["10.0.0.5"], ["10.0.0.5"])

        def missing(program: str, arguments: list[str]) -> CompletedProcess[str]:
            raise FileNotFoundError(program)

        def changed(code: int | None = None, drop_loopback: bool = False) -> Callable[[str, list[str]], CompletedProcess[str]]:
            def answer(program: str, arguments: list[str]) -> CompletedProcess[str]:
                result = good(program, arguments)
                text = "".join(line + "\n" for line in result.stdout.splitlines() if "127.0.0.1" not in line) if drop_loopback else result.stdout
                return CompletedProcess(result.args, result.returncode if code is None else code, text, "")

            return answer

        for kind, case in self.INVENTORY_CASES.items():
            with self.subTest(runner=kind, answer="control"):
                self.assertEqual([], self.read(kind, good))
            for label, answer in (
                ("exit 1 with a valid address", changed(code=1)),
                ("exit 0 without the loopback address", changed(drop_loopback=True)),
                ("no program to read with", missing),
            ):
                with self.subTest(runner=kind, answer=label):
                    self.assertEqual([case], self.read(kind, answer))

    def test_an_inventory_that_leaves_out_an_address_that_the_second_source_lists_fails_the_port_check(self) -> None:
        """Fix round 6 item 1: the first program's listing alone chose the addresses to try, so an address that it left out was never tried, also when it was
        the one that accepted the connection. The two inventories of each platform must list the same addresses."""
        for kind, case in self.INVENTORY_CASES.items():
            for label, first, second in (
                ("the first leaves one out", ["192.0.2.10"], ["192.0.2.10", "192.0.2.20"]),
                ("the second leaves one out", ["192.0.2.10", "192.0.2.20"], ["192.0.2.10"]),
            ):
                with self.subTest(runner=kind, inventories=label):
                    self.assertEqual([case], self.read(kind, listings(first, second), lambda a, p, t: OPEN if a == "192.0.2.20" else REFUSED))

    def test_an_ipv6_address_of_the_computer_is_tried_like_an_ipv4_address(self) -> None:
        """Fix round 7 item 4: the inventories read IPv4 addresses alone, so a listener on an IPv6 address of the computer was never tried."""
        both, six = ["192.0.2.10"], ("2001:db8::20",)
        for platform in ("linux", "darwin"):
            for kind, case in self.INVENTORY_CASES.items():
                tried: list[str] = []

                def refusing(address: str, port: int, timeout: float, tried: list[str] = tried) -> str:
                    tried.append(address)
                    return REFUSED

                with self.subTest(platform=platform, runner=kind, answer="every address refuses"), on_platform(platform):
                    self.assertEqual([], self.read(kind, listings(both, both, six, six), refusing))
                    self.assertEqual(sorted([*both, *six]), sorted(tried))
                with self.subTest(platform=platform, runner=kind, answer="the IPv6 address accepts"), on_platform(platform):
                    self.assertEqual([case], self.read(kind, listings(both, both, six, six), lambda a, p, t: OPEN if ":" in a else REFUSED))

    def test_linux_inventories_that_differ_in_an_ipv6_address_fail(self) -> None:
        for kind, case in self.INVENTORY_CASES.items():
            for label, first6, second6 in (("the first leaves one out", (), ("2001:db8::20",)), ("the second leaves one out", ("2001:db8::20",), ())):
                with self.subTest(runner=kind, inventories=label), on_platform("linux"):
                    self.assertEqual(
                        [case], self.read(kind, listings(["192.0.2.10"], ["192.0.2.10"], first6, second6), lambda a, p, t: OPEN if ":" in a else REFUSED)
                    )

    def test_an_inventory_whose_last_row_is_cut_fails(self) -> None:
        """Fix round 7 item 4 and rule S7: an inventory that ended in a cut address row was read as the rows before it, and passed when the other source
        left the same address out."""
        good = listings(["192.0.2.10"], ["192.0.2.10"], ("2001:db8::20",), ("2001:db8::20",))

        def cut(program: str, tail: str, *, drop: int = 0) -> Callable[[str, list[str]], CompletedProcess[str]]:
            def answer(name: str, arguments: list[str]) -> CompletedProcess[str]:
                result = good(name, arguments)
                if [name, *arguments][: len(program.split())] != program.split():
                    return result
                text = result.stdout[:-drop] if drop else result.stdout + tail
                return CompletedProcess(result.args, 0, text, "")

            return answer

        for platform, program, label, tail, drop in (
            ("linux", "ip", "an address row cut after its address", "3: eth1    inet 192.0.2.30", 0),
            ("linux", "ip", "an address row cut before its lifetimes", "3: eth1    inet 192.0.2.30/24 scope global eth1\n", 0),
            ("linux", "ip", "the last row without its newline", "", 1),
            ("linux", "cat /proc/net/fib_trie", "the kernel's table cut", "", 1),
            ("linux", "cat /proc/net/if_inet6", "the kernel's IPv6 table cut inside a row", "", 4),
            ("darwin", "ifconfig", "an address row cut after its address", "\tinet 192.0.2.", 0),
            ("darwin", "ifconfig", "an IPv6 row cut after its address", "en9: flags=8863<UP>\n\tinet6 2001:db8::30\n", 0),
            ("darwin", "netstat", "the listing cut inside a row", "", 4),
        ):
            for kind, case in self.INVENTORY_CASES.items():
                with self.subTest(platform=platform, runner=kind, inventory=label), on_platform(platform):
                    self.assertEqual([case], self.read(kind, cut(program, tail, drop=drop)))

    def test_inventories_that_agree_have_each_of_their_addresses_tried(self) -> None:
        both = ["192.0.2.10", "192.0.2.20"]
        for kind, case in self.INVENTORY_CASES.items():
            tried: list[str] = []

            def refusing(address: str, port: int, timeout: float, tried: list[str] = tried) -> str:
                tried.append(address)
                return REFUSED

            with self.subTest(runner=kind, answer="every address refuses"):
                self.assertEqual([], self.read(kind, listings(both, both), refusing))
                self.assertEqual(both, sorted(tried))
            with self.subTest(runner=kind, answer="the address that only the agreement holds accepts"):
                self.assertEqual([case], self.read(kind, listings(both, both), lambda a, p, t: OPEN if a == "192.0.2.20" else REFUSED))

    CASES = (("nessie", "API on another address of the machine"), ("openbao", "port on another address of the machine"))

    def test_the_catalog_proof_passes_only_when_each_other_address_refuses_or_drops(self) -> None:
        """The catalog proof's record is of the minimal form: it keeps flags and no count of the states."""
        probes = (
            (always(REFUSED), True),
            (always(DROPPED), True),
            (lambda a, p, t: OPEN if a == ADDRESSES[1] else REFUSED, False),
            (unread_first("EPERM"), False),
        )
        for number, (probe, held) in enumerate(probes):
            with self.subTest(number=number):
                self.assertEqual([] if held else ["web interface address"], failed(self.catalog(probe, ADDRESSES)))
        self.assertEqual(["web interface address"], failed(self.catalog(lambda a, p, t: REFUSED, [])))

    def test_the_runners_with_probes_of_other_addresses_are_all_covered(self) -> None:
        self.assertEqual([kind for kind, _ in self.CASES], ["nessie", "openbao"])

    def of(self, kind: str, probe: Callable[[str, int, float], str | Unread], addresses: list[str]) -> Record:
        run: Record = getattr(self, kind)(probe, addresses)
        return run

    def test_addresses_that_refuse_or_drop_pass(self) -> None:
        for kind, case in self.CASES:
            for state in (REFUSED, DROPPED):
                with self.subTest(runner=kind, state=state):
                    run = self.of(kind, always(state), ADDRESSES)
                    self.assertEqual(failed(run), [])
                    self.assertIn("every connect refused or dropped: True", only(run, case).observed)

    def test_an_address_that_accepts_the_connection_fails_whatever_it_answers_after(self) -> None:
        for kind, case in self.CASES:
            with self.subTest(runner=kind):
                run = self.of(kind, lambda a, p, t: OPEN if a == ADDRESSES[1] else REFUSED, ADDRESSES)
                self.assertEqual(failed(run), [case])
                self.assertIn("every connect refused or dropped: False", only(run, case).observed)

    def test_an_address_that_is_unread_fails(self) -> None:
        for kind, case in self.CASES:
            for error in ("ENETUNREACH", "EHOSTUNREACH", "EPERM"):
                with self.subTest(runner=kind, error=error):
                    run = self.of(kind, unread_first(error), ADDRESSES)
                    self.assertEqual(failed(run), [case])
                    self.assertIn("every connect refused or dropped: False", only(run, case).observed)

    def test_no_address_to_try_fails(self) -> None:
        for kind, case in self.CASES:
            with self.subTest(runner=kind):
                self.assertEqual(failed(self.of(kind, lambda a, p, t: REFUSED, [])), [case])


ONE_BINDING = {"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8080"}]}


class CatalogResult(unittest.TestCase):
    """Fix round 7, rule S7: the job's ``RESULT`` line is one document with each key once."""

    def test_a_result_with_a_key_twice_is_no_result(self) -> None:
        module = runner("catalog_proof")
        self.assertEqual({"rows": 25}, module.result_of('RESULT {"rows": 25}\n'))
        self.assertEqual({}, module.result_of('RESULT {"rows": 3, "rows": 25}\n'))
        self.assertEqual({}, module.result_of('RESULT {"rows": NaN}\n'))

    def test_a_result_that_is_not_the_one_whole_result_line_is_no_result(self) -> None:
        """Fix round 8 item 1 and rule S7: the last ``RESULT`` line was read, with or without its newline and whatever other ``RESULT`` line came before."""
        module = runner("catalog_proof")
        for label, output in (
            ("the line without its newline", 'RESULT {"rows": 25}'),
            ("two lines", 'RESULT {"rows": 3}\nRESULT {"rows": 25}\n'),
            ("a whole line and a cut one", 'RESULT {"rows": 25}\nRESULT {"rows": 3}'),
            ("no line", "done\n"),
        ):
            with self.subTest(output=label):
                self.assertEqual({}, module.result_of(output))
        self.assertEqual({"rows": 25}, module.result_of('log\nRESULT {"rows": 25}\n'))
        # Fix round 9, rule S8: a trailing message after the whole reply makes the read unproved.
        self.assertEqual({}, module.result_of('log\nRESULT {"rows": 25}\nend\n'))


class CatalogPorts(unittest.TestCase):
    """Fix round 6 item 1 and rule S5: the catalog proof compares Trino's published ports with their one expected binding, and its host mode tries each address
    of the host, from the host, after the host's two inventories agree."""

    CASE = "web interface address"

    def target(self, ports: object, answer: Callable[[list[str]], tuple[int, str, str]] | None = None, text: str | None = None) -> SimpleNamespace:
        def run(args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str, str]:
            if "ps" in args and "compose" in args:
                return 0, "abc123\n", ""
            if args[0] == "docker":
                return 0, json.dumps(ports) + "\n" if text is None else text, ""
            if answer is None:
                raise AssertionError("the local mode ran a command of the host")
            return answer(args)

        return SimpleNamespace(compose_directory="/c", secrets_directory="/s", project="p", run=run)

    def case(self, target: SimpleNamespace, port: int | None, probe: Callable[[str, int, float], str | Unread] | None = None) -> list[str]:
        module = runner("catalog_proof")
        minimal = run_minimal.MinimalRecord(feature="reads", slug="catalog_proof", rerun="none", sources=(Path(str(module.__file__)),))
        local_probe = probe or always(REFUSED)
        with inventory(module, ADDRESSES), mock.patch.object(module, "tcp_state", local_probe):
            module.ports_case(module.Stack(target, minimal), minimal, port)
        return failed(minimal)

    def test_the_one_expected_binding_passes_and_an_exposed_port_with_no_binding_is_no_binding(self) -> None:
        self.assertEqual([], self.case(self.target(ONE_BINDING), 8080))
        self.assertEqual([], self.case(self.target({**ONE_BINDING, "8443/tcp": None}), 8080))

    def test_a_binding_that_is_not_exactly_the_expected_one_fails(self) -> None:
        loopback = {"HostIp": "127.0.0.1", "HostPort": "8080"}
        for label, ports in (
            ("a second binding of the port", {"8080/tcp": [loopback, {"HostIp": "127.0.0.1", "HostPort": "8081"}]}),
            ("the same binding twice", {"8080/tcp": [loopback, loopback]}),
            ("another host port", {"8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8081"}]}),
            ("another address", {"8080/tcp": [{"HostIp": "192.0.2.10", "HostPort": "8080"}]}),
            ("another port published too", {**ONE_BINDING, "8443/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8443"}]}),
            ("no binding", {"8080/tcp": None}),
            ("no port", {}),
        ):
            with self.subTest(ports=label):
                self.assertEqual([self.CASE], self.case(self.target(ports), 8080))

    def test_a_port_document_with_a_key_twice_is_unread_whatever_its_last_value_is(self) -> None:
        """Fix round 7, rule S7: the ports were read with ``json.loads``, which keeps the last of two equal keys, so a document whose last binding was the
        expected one passed although its first was another."""
        exposed = json.dumps([{"HostIp": "192.0.2.10", "HostPort": "8080"}])
        expected = json.dumps(ONE_BINDING["8080/tcp"])
        self.assertEqual([self.CASE], self.case(self.target({}, text=f'{{"8080/tcp": {exposed}, "8080/tcp": {expected}}}\n'), 8080))
        self.assertEqual(
            [self.CASE], self.case(self.target({}, text='{"8080/tcp": [{"HostIp": "192.0.2.10", "HostIp": "127.0.0.1", "HostPort": "8080"}]}\n'), 8080)
        )

    def host(
        self, first: list[str], second: list[str], states: dict[str, str], printed: str | None = None, code: int = 0, six: tuple[str, ...] = ()
    ) -> tuple[list[str], list[list[str]]]:
        """The failed cases of the host mode and the probe commands that it ran, when the host's inventories list ``first`` and ``second`` (and ``six`` in
        both) and its probe prints ``states`` (each address it is given that ``states`` does not name is refused), or ``printed`` in place of its reply."""
        probes: list[list[str]] = []
        inventories = listings(first, second, six, six)

        def answer(args: list[str]) -> tuple[int, str, str]:
            if args[0] == "python3":
                probes.append(args)
                addresses = args[4:]
                reply = "".join(f"STATE {a} {states.get(a, REFUSED)}\n" for a in addresses) + f"PROBED {len(addresses)}\n"
                return code, reply if printed is None else printed, ""
            result = inventories(args[0], args[1:])
            return result.returncode, result.stdout, ""

        failures = self.case(self.target(ONE_BINDING, answer), None, lambda a, p, t: (_ for _ in ()).throw(AssertionError("a local probe in host mode")))
        return failures, probes

    def test_the_host_mode_tries_each_address_of_the_host_from_the_host(self) -> None:
        both = ["192.0.2.10", "192.0.2.20"]
        failures, probes = self.host(both, both, {})
        self.assertEqual([], failures)
        self.assertEqual(1, len(probes))
        self.assertEqual(["8080", *both], probes[0][3:])

    def test_the_host_mode_tries_each_ipv6_address_of_the_host_from_the_host(self) -> None:
        """Fix round 7 item 4: the host's IPv6 listener was never tried. The probe gets every address of each family and connects in that family."""
        both, six = ["192.0.2.10"], ("2001:db8::20",)
        failures, probes = self.host(both, both, {}, six=six)
        self.assertEqual(([], ["8080", *both, *six]), (failures, probes[0][3:] if probes else []))
        self.assertEqual([self.CASE], self.host(both, both, {"2001:db8::20": OPEN}, six=six)[0])
        self.assertIn("AF_INET6", probes[0][2])

    def test_the_host_mode_fails_when_an_address_of_the_host_accepts_the_connection(self) -> None:
        both = ["192.0.2.10", "192.0.2.20"]
        for state in (OPEN, "unread"):
            with self.subTest(state=state):
                self.assertEqual([self.CASE], self.host(both, both, {"192.0.2.20": state})[0])

    def test_the_host_mode_fails_when_its_inventories_differ_or_its_probe_reply_is_not_whole(self) -> None:
        both = ["192.0.2.10", "192.0.2.20"]
        cases = {
            "the second inventory lists another address": self.host(["192.0.2.10"], both, {}),
            "the reply has no count": self.host(both, both, {}, printed="STATE 192.0.2.10 refused\nSTATE 192.0.2.20 refused\n"),
            "the reply leaves an address out": self.host(both, both, {}, printed="STATE 192.0.2.10 refused\nPROBED 2\n"),
            "the reply names an address twice": self.host(both, both, {}, printed="STATE 192.0.2.10 refused\nSTATE 192.0.2.10 refused\nPROBED 2\n"),
            "the probe exited 1": self.host(both, both, {}, code=1),
        }
        for label, (failures, _) in cases.items():
            with self.subTest(reply=label):
                self.assertEqual([self.CASE], failures)


HELPERS = ("closed_reply", "run_registry", "container_reply", "local_secrets")
# The five runners of the lane and their shared helpers, whose every line read and JSON read is strict (fix round 8, class search).
STRICT_READERS = (
    *(ROOT / "tests" / "e2e" / f"{name}.py" for name in ("catalog_proof", "stack_nessie", "snapshot_retention", "bronze_clinical_lab", "bronze_decode")),
    *(ROOT / "tests" / folder / f"{name}.py" for folder, name in (("e2e", "run_record"), *(("fast", name) for name in HELPERS))),
)


class WholeLineReads(unittest.TestCase):
    """Fix round 8 class search and rule S7: each line read of the five runners and their shared helpers takes the output only whole, with its final
    newline, and each JSON read takes a key once: a cut last line was read as whole, and a key twice as its last value."""

    def test_a_listing_or_an_error_line_without_its_final_newline_is_not_read(self) -> None:
        nessie, decode = runner("stack_nessie"), runner("bronze_decode")
        refused = results.line("bronze_decode_catalog_error")
        for label, whole, cut in (
            (
                "numbers",
                lambda: nessie.own_lines(0, "1000\n1000\n", "", ["1000", "1000"]),
                lambda: nessie.own_lines(0, "1000\n1000", "", ["1000", "1000"]),
            ),
            ("one container", lambda: nessie.one_container(0, ID + "\n"), lambda: nessie.one_container(0, ID)),
            ("listed names", lambda: run_registry.listed_names("volume", 0, "a\nb\n"), lambda: run_registry.listed_names("volume", 0, "a\nb")),
            (
                "job refused, of the retention runner's jobs",
                lambda: reply_row("", results.line("table_maintenance_catalog_error"), 1),
                lambda: reply_row("", results.line("table_maintenance_catalog_error").removesuffix("\n"), 1),
            ),
            (
                "job refused",
                lambda: decode.job_refused("", refused, 1, "bronze_decode_catalog_error"),
                lambda: decode.job_refused("", refused.removesuffix("\n"), 1, "bronze_decode_catalog_error"),
            ),
        ):
            with self.subTest(read=label):
                self.assertTrue(whole())
                self.assertIn(cut(), (None, "", [], False))
        self.assertEqual([], run_registry.listed_names("volume", 0, ""))

    def test_no_line_or_json_read_bypasses_the_strict_reads(self) -> None:
        """``str.splitlines`` and ``split("\\n")`` take a cut last line as whole (``splitlines`` also ends lines at other breaks); ``json.loads`` takes a key
        twice as its last value. Each read goes through ``run_record.output_lines`` or a ``strict_document``, whose own ``split`` or ``json.loads`` is the one
        allowed. Fix round 9 item 5: a program that a runner holds as a string and runs (a ``python -c`` script) is searched the same way."""
        for path in STRICT_READERS:
            if not path.is_file():
                continue
            with self.subTest(source=path.name):
                self.assertEqual([], [f"{path.name}:{line}" for line in loose_reads(ast.parse(path.read_text()))])


def scopes(tree: ast.AST) -> dict[int, ast.AST]:
    """The scope of each statement of a source: the function or class whose body holds it, else the module."""
    owner: dict[int, ast.AST] = {}
    pending: list[tuple[ast.AST, ast.AST]] = [(tree, tree)]
    while pending:
        node, scope = pending.pop()
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.stmt):
                owner[id(child)] = scope
            pending.append((child, child if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) else scope))
    return owner


FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)


def programs(tree: ast.AST) -> list[tuple[int, ast.Module]]:
    """The Python programs that a source holds as string constants, each with the line before its string: each constant, or ``+`` sum of constants and
    names bound to text (at its top, inside a function or a class, by a plain or an annotated assignment), that parses as a module with a call in it, its
    lines indented or not. The statements of each scope, nested ones included, are read in the order of the source with the names as the statements
    before them bound them in their own scope: a program at the top of the module joins only names that the module binds, and one inside a function or a
    class joins its own names, then those of each function around it, as Python reads them (a class body around it is skipped), and then the module's. So
    a name bound again later, or bound inside a function, does not hide the program that the module's own text made.

    A function defined inside a function runs when it is called, so its body is read at each call of its name in the enclosing function, with the names
    of the enclosing function as bound at that call. One that leaves the enclosing function (its name given back, stored, passed or used in any way but a
    call), or that is never called there, can run after the enclosing function ends, so its body is read again with that function's last bindings; one
    that is only called there is not. A call of a nested function reads each sibling that its body names (called or given back) with the bindings of that
    call too, and such a sibling is read again with the last bindings, as is each sibling that a function read with the last bindings names. Each
    program is found once."""
    owner = scopes(tree)
    module: dict[str, str | None] = {}
    statements: dict[int, list[ast.stmt]] = {}
    for node in sorted((item for item in ast.walk(tree) if isinstance(item, ast.stmt)), key=lambda item: (item.lineno, item.col_offset)):
        statements.setdefault(id(owner.get(id(node), tree)), []).append(node)
    found: dict[tuple[int, str], ast.Module] = {}

    def read(statement: ast.stmt, names: Mapping[str, str | None]) -> None:
        nodes = list(own_nodes(statement))
        # A part of a sum is read only within its whole sum.
        parts = {id(part) for node in nodes if isinstance(node, ast.BinOp) and joined(node, names) is not None for part in (node.left, node.right)}
        for node in nodes:
            text = joined(node, names)
            if text is None or "(" not in text or id(node) in parts or isinstance(node, ast.Name):
                continue
            program = parsed(text)
            if program is not None and any(isinstance(item, ast.Call) for item in ast.walk(program)):
                found.setdefault((getattr(node, "lineno", 1) - 1, ast.dump(program)), program)

    def run(scope: ast.AST, outer: list[MutableMapping[str, str | None]]) -> None:
        own: dict[str, str | None] = {}
        names: MutableMapping[str, str | None] = module if scope is tree else ChainMap(own, *outer, module)
        inner: list[MutableMapping[str, str | None]] = [] if scope is tree else outer if isinstance(scope, ast.ClassDef) else [own, *outer]
        later: dict[str, ast.AST] = {}
        called: set[str] = set()
        escaped: set[str] = set()

        def reached(name: str) -> list[str]:
            """The nested functions that a call of ``name`` can run: itself and each sibling that its body names, called or given back, in turn (round 18)."""
            found: list[str] = []
            pending = [name]
            while pending:
                current = pending.pop()
                if current in found:
                    continue
                found.append(current)
                pending.extend(
                    node.id for node in ast.walk(later[current]) if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load) and node.id in later
                )
            return found

        for statement in statements.get(id(scope), []):
            if isinstance(statement, FUNCTIONS) and isinstance(scope, FUNCTIONS):
                later[statement.name] = statement
                continue
            if isinstance(statement, (*FUNCTIONS, ast.ClassDef)):
                run(statement, inner)
                continue
            read(statement, names)
            nodes = own_nodes(statement)
            callees = {id(node.func) for node in nodes if isinstance(node, ast.Call)}
            for node in nodes:
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in later:
                    for name in reached(node.func.id):
                        called.add(name)
                        run(later[name], [dict(own), *outer])
                        # A sibling that the called function names can be given back by it and run after the enclosing function ends.
                        if name != node.func.id:
                            escaped.add(name)
                if isinstance(node, ast.Name) and node.id in later and isinstance(node.ctx, ast.Load) and id(node) not in callees:
                    escaped.add(node.id)
            bind(statement, names)
        # A function that leaves the scope, or that no call read, is run with the last bindings too (round 17); one only called before is not read again
        # (round 15 Low). Each sibling that such a function reaches runs then too, with the same last bindings (round 19 Low 4).
        ending: list[str] = []
        for name in later:
            if name not in called or name in escaped:
                ending.extend(item for item in reached(name) if item not in ending)
        for name in ending:
            run(later[name], [dict(own), *outer])

    run(tree, [])
    return [(line, program) for (line, _), program in found.items()]


def own_nodes(statement: ast.AST) -> list[ast.AST]:
    """The nodes of one statement without those of the statements nested in it, which are read in their own turn."""
    found, pending = [], [statement]
    while pending:
        node = pending.pop()
        found.append(node)
        pending.extend(child for child in ast.iter_child_nodes(node) if not isinstance(child, (ast.stmt, ast.excepthandler, ast.match_case)))
    return found


def parsed(text: str) -> ast.Module | None:
    """The module of a program text, also of one whose lines are all indented (a part of a function that a sum joins), else ``None``."""
    for candidate in (text, textwrap.dedent(text)):
        try:
            return ast.parse(candidate)
        except SyntaxError:
            continue
    return None


def bind(statement: ast.stmt, names: MutableMapping[str, str | None]) -> None:
    """Bind the name that a statement assigns to text, by a plain or an annotated assignment, in the statement's own scope: a constant, or a ``+`` sum of
    constants and names bound before. Any other value binds the name to no text, which hides the module's text of that name in the scope."""
    if isinstance(statement, ast.Assign) and len(statement.targets) == 1 and isinstance(statement.targets[0], ast.Name):
        target, value = statement.targets[0], statement.value
    elif isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name) and statement.value is not None:
        target, value = statement.target, statement.value
    else:
        return
    names[target.id] = joined(value, names)


def joined(node: ast.AST, names: Mapping[str, str | None] | None = None) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name) and names is not None:
        return names.get(node.id)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = joined(node.left, names), joined(node.right, names)
        return None if left is None or right is None else left + right
    return None


def loose_reads(tree: ast.AST, offset: int = 0) -> list[int]:
    """The lines of each ``splitlines``, ``split("\\n")`` and ``json.load``/``json.loads`` call outside ``output_lines`` and ``strict_document``, in the source
    and in each program that it holds (by the line inside that program)."""
    allowed = {
        id(node)
        for function in ast.walk(tree)
        if isinstance(function, ast.FunctionDef) and function.name in ("strict_document", "output_lines")
        for node in ast.walk(function)
    }
    lines = [
        offset + node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and (
            node.func.attr == "splitlines"
            or node.func.attr == "split"
            and len(node.args) >= 1
            and isinstance(node.args[0], ast.Constant)
            and node.args[0].value == "\n"
            or node.func.attr in ("loads", "load")
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "json"
        )
        and id(node) not in allowed
    ]
    return lines + [line for start, program in programs(tree) for line in loose_reads(program, offset + start)]


class LooseReadSearch(unittest.TestCase):
    """The search itself finds each loose read: in the source, behind a ``split("\\n")`` and inside a program held as a string."""

    def test_the_search_reads_each_program_with_the_binding_that_it_used(self) -> None:
        source = """
HEAD = "import json\\nx = json.lo"
PROGRAM = HEAD + "ads(payload)\\n"
HEAD = "import json\\nx = other_"
"""
        # The program starts on line 2 of the source and its loose read is on its line 2.
        self.assertEqual([4], loose_reads(ast.parse(source)))

    def test_the_search_finds_each_kind_of_loose_read(self) -> None:
        source = """
import json
def strict_document(text):
    return json.loads(text)
def output_lines(text):
    return text.split("\\n")[:-1]
a = text.splitlines()
b = text.split("\\n")
c = json.loads(text)
PROGRAM = "import json, sys\\n" + "x = json.loads(sys.argv[1])\\n"
"""
        self.assertEqual([7, 8, 9, 11], loose_reads(ast.parse(source)))

    def test_the_search_finds_a_loose_read_in_an_indented_program_and_in_one_joined_from_a_named_part(self) -> None:
        # Fix round 10 item 7: a program whose lines are indented, or that a sum joins from a name bound to text, was not searched.
        source = """
HEAD = "import json\\ndef read(value):\\n"
PROGRAM = HEAD + "    return json.loads(value)\\n"
BODY = "    x = json.loads(value)\\n"
"""
        self.assertEqual([4, 5], sorted(loose_reads(ast.parse(source))))

    def test_the_search_reads_a_program_joined_from_a_local_or_an_annotated_binding(self) -> None:
        # Fix round 12 Low 5: a part bound inside a function, or by an annotated assignment, hid the program that it joins into.
        source = """
def build():
    head = "import json\\nx = json.lo"
    program = head + "ads(payload)\\n"
    return program
HEAD: str = "import json\\nx = json.lo"
PROGRAM = HEAD + "ads(payload)\\n"
"""
        self.assertEqual([5, 8], sorted(loose_reads(ast.parse(source))))

    def test_a_module_program_joins_only_names_that_the_module_binds(self) -> None:
        # Round 13 Low 6: a name bound inside a function or a class before the module's program hid the module's own text of that name.
        source = """
HEAD = "import json\\nx = json.lo"
def helper():
    HEAD = "import json\\nx = other_"
    return HEAD
PROGRAM = HEAD + "ads(payload)\\n"
class Holder:
    HEAD = 1
SECOND = HEAD + "ads(payload)\\n"
"""
        self.assertEqual([7, 10], sorted(loose_reads(ast.parse(source))))

    def test_a_program_in_a_nested_function_joins_the_names_of_its_enclosing_function(self) -> None:
        # Round 14 Low 4: a part bound in the enclosing function was unknown in the nested one, so the program that it joins into was not read.
        source = """
def outer():
    head = "import json\\nx = json.lo"
    def render():
        body = head + "ads(payload)\\n"
        return body
    return render()
class Holder:
    head = "import json\\nx = json.lo"
    def render(self):
        return head + "ads(payload)\\n"
"""
        # The class body's name is not seen from its method, as in Python, so only the nested function's program is read: it starts on line 5 of the
        # source and its loose read is on its line 2.
        self.assertEqual([6], loose_reads(ast.parse(source)))

    def test_a_closure_joins_the_names_of_its_enclosing_function_as_they_are_when_it_is_called(self) -> None:
        # Round 14 Low 3: the program was joined with the enclosing name as bound before the nested function, not as bound when it is called.
        later = """def outer():
    head = 'import json\\n# '
    def render():
        return head + 'ads(payload)\\n'
    head = 'import json\\nx = json.lo'
    return render()
"""
        earlier = (
            later.replace("'import json\\n# '", "'early'")
            .replace("'import json\\nx = json.lo'", "'import json\\n# '")
            .replace("'early'", "'import json\\nx = json.lo'")
        )
        # The program that the call joins starts on line 4 of the source and its loose read is on its line 2; the other order joins a comment.
        self.assertEqual([5], loose_reads(ast.parse(later)))
        self.assertEqual([], loose_reads(ast.parse(earlier)))
        returned = later.replace("    return render()\n", "    head = 'import json\\n# '\n    return render\n")
        # A closure that is given back, not called, is called after its function ends: it joins the last binding.
        self.assertEqual([], loose_reads(ast.parse(returned)))

    def test_a_closure_called_before_its_name_is_bound_again_is_not_read_again_with_the_last_binding(self) -> None:
        # Round 15 Low: a closure already called at its call site was run again at the end with the last binding, which joins another program.
        early = """def outer():
    head = 'import json\\n# '
    def render():
        return head + 'ads(payload)\\n'
    first = render()
    head = 'import json\\nx = json.lo'
    return first
"""
        self.assertEqual([], loose_reads(ast.parse(early)))
        # The same closure, never called, is read once at the end with the last binding.
        uncalled = early.replace("    first = render()\n", "").replace("    return first\n", "    return render\n")
        self.assertEqual([5], loose_reads(ast.parse(uncalled)))


if __name__ == "__main__":
    unittest.main()

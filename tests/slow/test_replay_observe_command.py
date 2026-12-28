"""The ``observe`` command's retained memory does not grow with the number of messages, whatever their event IDs, and its output stays the same.

The command runs as it is, with Kafka's reader replaced by generated messages. The service module imports the publisher's library and the Kafka client, which
this check's environment does not hold, so stand-ins take their place for the import.

Failure modes covered here:

- The command keeps something for each message (a digest, a list for each event ID, the output text), so a long topic fills the replay container's memory: one
  event ID that repeats grows one list, and distinct IDs grow the map.
- Memory outside Python's allocator (a database's, a C library's) grows with the messages while the traced memory stays flat.
- The output differs from the one JSON text of the format: key order, digest order of a repeated ID, separators, escapes or the final newline.
- A read that fails part way leaves a partial output file, or its staging file, behind.
"""

from __future__ import annotations

import argparse
import contextlib
import importlib
import importlib.util
import io
import json
import sys
import tempfile
import tracemalloc
import unittest
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from replay.events.payload import payload_digest
from replay.service.check import Received
from scripts.process import run_command

ROOT = Path(__file__).resolve().parents[2]
LIBRARIES = ("confluent_kafka", "confluent_kafka.admin", "fastavro", "fastavro.schema", "vitaldb")
RELOADED = ("replay.service.__main__", "replay.service.kafka_io", "replay.service.wire_codec", "replay.service.decode", "replay.service.inputs")
RUN = "replay_0a1b2c3d"
TOPIC = "replay_events_p8h_x"
COUNTS = (10_000, 40_000, 80_000)


def messages(count: int, *, one_id: bool) -> Iterator[Received]:
    """``count`` messages of two partitions in offset order, each made only when it is asked for. With ``one_id`` every message has the same event ID."""
    for number in range(count):
        event_id = f"{RUN}|0|9001.0|Solar8000/HR|{0 if one_id else number}|0"
        payload = {"run_id": RUN, "event_id": event_id, "room": number % 2, "replay_time_us": number, "value": float(number)}
        yield Received(TOPIC, number % 2, number // 2, 7, "NumericReading", payload, None)


def stand_ins() -> dict[str, Any]:
    return {name: mock.MagicMock() for name in LIBRARIES if importlib.util.find_spec(name.split(".")[0]) is None}


def service_module(case: unittest.TestCase) -> ModuleType:
    patched = mock.patch.dict(sys.modules, stand_ins())
    patched.start()
    case.addCleanup(patched.stop)
    for name in RELOADED:
        sys.modules.pop(name, None)
        case.addCleanup(sys.modules.pop, name, None)
    return importlib.import_module("replay.service.__main__")


def observe(service: ModuleType, made: Iterator[Received], out: Path) -> str:
    """Run the command on the generated messages and return what it printed."""
    record = SimpleNamespace(registry_url="http://registry", kafka_bootstrap="kafka:9092", input_topic=TOPIC, run_id=RUN)
    printed = io.StringIO()
    with (
        mock.patch.object(service, "read_messages", lambda *arguments: made),
        mock.patch.object(service, "RegistryClient"),
        mock.patch.object(service, "Reader"),
        contextlib.redirect_stdout(printed),
    ):
        code = service.command_observe(record, argparse.Namespace(out=str(out)))
    if code != 0:
        raise AssertionError(f"observe ended with {code}")
    return printed.getvalue()


class ObserveMemory(unittest.TestCase):
    def setUp(self) -> None:
        self.service = service_module(self)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def peak(self, count: int, *, one_id: bool) -> int:
        out = self.root / f"observed_{count}_{one_id}.json"
        tracemalloc.start()
        try:
            observe(self.service, messages(count, one_id=one_id), out)
            return tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()

    def test_the_peak_memory_of_the_command_does_not_grow_with_the_number_of_messages(self) -> None:
        self.peak(1_000, one_id=False)
        for one_id in (True, False):
            with self.subTest(one_event_id=one_id):
                peaks = [self.peak(count, one_id=one_id) for count in COUNTS]
                self.assertLess(max(peaks), 4 * 1024**2, peaks)
                self.assertLess(peaks[-1] - peaks[0], 1024**2, peaks)


class ObserveOutput(unittest.TestCase):
    def setUp(self) -> None:
        self.service = service_module(self)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def test_control_the_output_is_the_one_json_text_of_the_format(self) -> None:
        sent = list(messages(301, one_id=False)) + [
            Received(TOPIC, 0, 500 + index, 8, "StringEvent", {"run_id": RUN, "event_id": f'{RUN}|0|é"|{index % 2}', "room": 0, "replay_time_us": 3}, None)
            for index in range(5)
        ]
        out = self.root / "observed.json"
        printed = observe(self.service, iter(sent), out)
        events: dict[str, list[str]] = {}
        for item in sorted(sent, key=lambda item: (item.topic, item.partition, item.offset)):
            events.setdefault(item.payload["event_id"], []).append(payload_digest(item.payload))
        expected = {
            "format": "replay_observed_1",
            "run_id": RUN,
            "messages": 306,
            "topics": {TOPIC: 306},
            "content_ids": {"NumericReading": [7], "StringEvent": [8]},
            "room_partitions": {"0": [0], "1": [1]},
            "replay_time_regressions": 1,
            "events": events,
        }
        self.assertEqual(json.dumps(expected, sort_keys=True, separators=(",", ":")) + "\n", out.read_text())
        self.assertEqual({"messages_read": 306}, json.loads(printed))

    def test_a_topic_whose_metadata_lists_no_partitions_fails_the_command_and_leaves_no_file(self) -> None:
        kafka_io = sys.modules["replay.service.kafka_io"]
        consumer = mock.Mock()
        consumer.list_topics.return_value = SimpleNamespace(topics={TOPIC: SimpleNamespace(partitions={}, error=None)})
        record = SimpleNamespace(registry_url="http://registry", kafka_bootstrap="kafka:9092", input_topic=TOPIC, run_id=RUN)
        with (
            mock.patch.object(kafka_io, "Consumer", lambda settings: consumer),
            mock.patch.object(self.service, "RegistryClient"),
            mock.patch.object(self.service, "Reader"),
            contextlib.redirect_stdout(io.StringIO()) as printed,
            self.assertRaises(self.service.DeliveryError),
        ):
            self.service.command_observe(record, argparse.Namespace(out=str(self.root / "observed.json")))
        self.assertIn(self.service.DeliveryError, self.service.STOPPING_ERRORS)
        self.assertEqual(("", []), (printed.getvalue(), list(self.root.iterdir())))

    def test_control_a_read_that_fails_part_way_leaves_no_file(self) -> None:
        def failing() -> Iterator[Received]:
            yield from messages(2_000, one_id=False)
            raise RuntimeError("the read failed")

        with self.assertRaisesRegex(RuntimeError, "the read failed"):
            observe(self.service, failing(), self.root / "observed.json")
        self.assertEqual([], sorted(path.name for path in self.root.iterdir()))


# The command in a fresh process, which prints the most memory that the process ever held. The traced memory above cannot see what a C library holds.
PROCESS = """
import resource, sys
sys.path.insert(0, sys.argv[1])
from pathlib import Path
from tests.slow import test_replay_observe_command as test
case = test.unittest.TestCase()
service = test.service_module(case)
test.observe(service, test.messages(int(sys.argv[2]), one_id=sys.argv[3] == "one"), Path(sys.argv[4]))
print(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024))
"""


class ProcessMemory(unittest.TestCase):
    def resident_peak(self, count: int, ids: str, folder: Path) -> int:
        done = run_command(sys.executable, ["-B", "-c", PROCESS, str(ROOT), str(count), ids, str(folder / f"{count}_{ids}.json")], timeout=240, cwd=ROOT)
        self.assertEqual(0, done.returncode, done.stderr[-600:])
        return int(done.stdout.strip().splitlines()[-1])

    def test_the_most_memory_that_the_process_holds_does_not_grow_with_the_number_of_messages(self) -> None:
        with tempfile.TemporaryDirectory() as made:
            for ids in ("one", "distinct"):
                with self.subTest(event_ids=ids):
                    small, large = (self.resident_peak(count, ids, Path(made)) for count in (10_000, 160_000))
                    self.assertLess(large - small, 12 * 1024**2, (small, large))


if __name__ == "__main__":
    unittest.main()

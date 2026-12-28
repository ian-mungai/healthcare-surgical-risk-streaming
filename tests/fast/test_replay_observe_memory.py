"""The check of what Kafka holds reads a topic without keeping its messages, so its memory does not grow with their payloads.

The replay container has a fixed memory limit. The check of a topic ran out of it when the check kept every decoded message until the topic was read, waveform
payloads included. What it may keep is what its document holds: for each event ID the digests of its payloads, and the counts, content IDs, partitions and the
last replay time of each partition.

Failure modes covered here:

- The reader or the document keeps every decoded payload (a list of the messages, a sort of them, a first pass that reads them all), so the number of payloads
  alive grows with the number of messages.
- The bounds probe of the streaming runners reads the whole topic into a list before it counts.
- The document of messages read one at a time differs from the document of the same messages sorted by partition and offset: the order of the digests of a
  repeated ID, a count, a content ID, a room's partitions or the number of times that the replay time went backwards.
- The document depends on how the messages of two partitions interleave.
- A message comes out of the offset order of its partition, and the backwards count or the digest order is wrong with no word.
- A message of another run is counted.
"""

from __future__ import annotations

import contextlib
import importlib
import importlib.util
import io
import json
import sys
import unittest
import weakref
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

from replay.events.payload import payload_digest
from replay.service.check import Received, observed_document

LIBRARIES = ("confluent_kafka", "confluent_kafka.admin", "fastavro", "fastavro.schema")
BOUNDS = Path(__file__).resolve().parents[1] / "e2e" / "stream_stack" / "read_bounds.py"
RUN = "replay_0a1b2c3d"
TOPIC = "replay_events_p8h_x"
MESSAGES = 600
# The most payloads that may be alive at once: the one being made, the one being read and the one that a loop variable still names.
MOST_ALIVE = 3


class Payload(dict[str, Any]):
    """A decoded payload whose end can be seen."""


class Live:
    """Counts the payloads that are alive, and the most that ever were."""

    def __init__(self) -> None:
        self.alive = 0
        self.most = 0
        self.made = 0

    def payload(self, number: int, *, run_id: str = RUN, room: int = 0, replay_us: int | None = None) -> Payload:
        made = Payload(
            run_id=run_id,
            event_id=f"{run_id}|{room}|9001.0|SNUADC/ART|{number}|0",
            room=room,
            occurrence_id="9001.0",
            replay_time_us=number if replay_us is None else replay_us,
            samples=[float(number)] * 500,
        )
        self.alive += 1
        self.made += 1
        self.most = max(self.most, self.alive)
        weakref.finalize(made, self.drop)
        return made

    def drop(self) -> None:
        self.alive -= 1


def message(partition: int, offset: int, payload: dict[str, Any], content_id: int = 7, record: str = "WaveformSecond") -> Received:
    return Received(TOPIC, partition, offset, content_id, record, payload, 1_000)


class ObservedDocumentMemory(unittest.TestCase):
    def test_the_document_of_a_stream_of_messages_keeps_no_payload_whatever_their_number(self) -> None:
        live = Live()

        def stream() -> Iterator[Received]:
            for number in range(MESSAGES):
                yield message(number % 2, number // 2, live.payload(number, room=number % 2))

        document = json.loads(observed_document(stream(), RUN))
        self.assertEqual((MESSAGES, MESSAGES, MESSAGES), (live.made, document["messages"], len(document["events"])))
        self.assertLessEqual(live.most, MOST_ALIVE)


class ObservedDocumentContent(unittest.TestCase):
    def messages(self) -> list[Received]:
        """Two partitions. One ID is sent twice in partition 0 with two payloads, the replay time goes backwards once in partition 1, and one message is of
        another run."""
        live = Live()
        first = live.payload(1, replay_us=10)
        again = Payload(first)
        again["replay_time_us"] = 30
        return [
            message(0, 0, first, content_id=7),
            message(0, 1, live.payload(2, replay_us=20), content_id=8, record="NumericReading"),
            message(0, 2, again, content_id=7),
            message(1, 0, live.payload(3, room=1, replay_us=50), content_id=7),
            message(1, 1, live.payload(4, room=1, replay_us=40), content_id=7),
            message(1, 2, live.payload(5, room=1, replay_us=60, run_id="replay_ffffffff"), content_id=9),
        ]

    def test_the_document_holds_the_digests_of_a_repeated_id_in_offset_order_and_the_counts_of_this_run(self) -> None:
        sent = self.messages()
        document = json.loads(observed_document(iter(sent), RUN))
        repeated = sent[0].payload["event_id"]
        self.assertEqual([payload_digest(sent[0].payload), payload_digest(sent[2].payload)], document["events"][repeated])
        self.assertEqual(
            (5, {TOPIC: 5}, {"NumericReading": [8], "WaveformSecond": [7]}, {"0": [0], "1": [1]}, 1),
            (document["messages"], document["topics"], document["content_ids"], document["room_partitions"], document["replay_time_regressions"]),
        )

    def test_the_document_does_not_depend_on_how_the_partitions_interleave(self) -> None:
        sent = self.messages()
        interleaved = [sent[index] for index in (3, 0, 4, 1, 5, 2)]
        self.assertEqual(observed_document(iter(sent), RUN), observed_document(iter(interleaved), RUN))

    def test_an_id_in_two_partitions_keeps_the_order_of_the_partitions(self) -> None:
        live = Live()
        low = live.payload(1, replay_us=10)
        high = Payload(low)
        high["replay_time_us"] = 11
        for order in ((message(0, 0, low), message(1, 0, high)), (message(1, 0, high), message(0, 0, low))):
            found = json.loads(observed_document(iter(order), RUN))["events"][low["event_id"]]
            self.assertEqual([payload_digest(low), payload_digest(high)], found)

    def test_a_message_out_of_the_offset_order_of_its_partition_is_refused(self) -> None:
        live = Live()
        for offsets in ((1, 0), (1, 1)):
            with self.subTest(offsets=offsets), self.assertRaisesRegex(ValueError, "order of their offsets"):
                observed_document(iter([message(0, offset, live.payload(number)) for number, offset in enumerate(offsets)]), RUN)


class TopicMessage:
    def __init__(self, offset: int) -> None:
        self.at = offset

    def error(self) -> None:
        return None

    def topic(self) -> str:
        return TOPIC

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return self.at

    def value(self) -> bytes:
        return str(self.at).encode()

    def timestamp(self) -> tuple[int, int]:
        return 0, 0


class Topic:
    """A consumer over ``count`` messages of one partition, each made only when it is polled."""

    def __init__(self, count: int) -> None:
        self.count, self.polled, self.closed = count, 0, False

    def list_topics(self, topic: str, timeout: float) -> Any:
        return mock.Mock(topics={topic: mock.Mock(partitions={0: None}, error=None)})

    def get_watermark_offsets(self, partition: Any, timeout: float) -> tuple[int, int]:
        return 0, self.count

    def assign(self, partitions: Any) -> None:
        pass

    def poll(self, timeout: float) -> TopicMessage | None:
        if self.polled >= self.count:
            return None
        self.polled += 1
        return TopicMessage(self.polled - 1)

    def close(self) -> None:
        self.closed = True


class Decoder:
    def __init__(self, live: Live) -> None:
        self.live = live

    def decode(self, value: bytes) -> tuple[int, dict[str, Any]]:
        return 7, self.live.payload(int(value))

    def record_name(self, content_id: int) -> str:
        return "WaveformSecond"


class ReaderMemory(unittest.TestCase):
    def setUp(self) -> None:
        stand_ins = {name: mock.MagicMock() for name in LIBRARIES if importlib.util.find_spec(name.split(".")[0]) is None}
        patched = mock.patch.dict(sys.modules, stand_ins)
        patched.start()
        self.addCleanup(patched.stop)
        for name in ("replay.service.kafka_io", "replay.service.wire_codec"):
            sys.modules.pop(name, None)
            self.addCleanup(sys.modules.pop, name, None)
        self.kafka_io: ModuleType = importlib.import_module("replay.service.kafka_io")

    def test_the_reader_hands_over_each_message_before_it_decodes_the_next_and_keeps_none(self) -> None:
        live, topic = Live(), Topic(MESSAGES)
        seen = 0
        with mock.patch.object(self.kafka_io, "Consumer", lambda settings: topic):
            for item in self.kafka_io.read_messages("kafka:9092", Decoder(live), [TOPIC], 30.0):
                seen += 1
                self.assertEqual(seen, topic.polled)
                del item
        self.assertEqual((MESSAGES, True), (seen, topic.closed))
        self.assertLessEqual(live.most, MOST_ALIVE)

    def test_the_document_of_a_topic_keeps_no_payload_from_the_consumer_to_the_text(self) -> None:
        live, topic = Live(), Topic(MESSAGES)
        with mock.patch.object(self.kafka_io, "Consumer", lambda settings: topic):
            text = observed_document(self.kafka_io.read_messages("kafka:9092", Decoder(live), [TOPIC], 30.0), RUN)
        self.assertEqual(MESSAGES, json.loads(text)["messages"])
        self.assertLessEqual(live.most, MOST_ALIVE)


@unittest.skipUnless(BOUNDS.is_file(), "the temporary probe is not in this checkout")
class BoundsProbeMemory(unittest.TestCase):
    def test_the_bounds_probe_counts_the_topic_as_it_reads_it(self) -> None:
        live = Live()

        def read_messages(*arguments: Any) -> Iterator[Received]:
            for number in range(MESSAGES):
                payload = live.payload(number)
                # Each message of the replay names its case, which the probe checks before it counts the message.
                payload["case_id"] = 9001
                yield message(0, number, payload)

        kafka_io = ModuleType("replay.service.kafka_io")
        vars(kafka_io).update(read_messages=read_messages, read_all=mock.Mock(side_effect=AssertionError("the probe read the whole topic into a list")))
        registry, codec = ModuleType("replay.service.registry"), ModuleType("replay.service.wire_codec")
        vars(registry)["RegistryClient"] = mock.Mock()
        vars(codec)["Reader"] = mock.Mock()
        fakes = {"replay.service.kafka_io": kafka_io, "replay.service.registry": registry, "replay.service.wire_codec": codec}
        spec = importlib.util.spec_from_file_location("read_bounds_memory_probe", BOUNDS)
        if spec is None or spec.loader is None:
            self.fail("the probe cannot be loaded")
        probe = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(probe)
        printed = io.StringIO()
        arguments = ["read_bounds.py", "kafka:9092", "http://registry", TOPIC, "9001"]
        # A probe runs with its own folder first on the path, as ``python /probe/read_bounds.py`` puts it there.
        folder = mock.patch.object(sys, "path", [str(BOUNDS.parent), *sys.path])
        with mock.patch.dict(sys.modules, fakes), folder, mock.patch.object(sys, "argv", arguments), contextlib.redirect_stdout(printed):
            self.assertEqual(0, probe.main())
        rows = json.loads(printed.getvalue().removeprefix("RESULT "))
        self.assertEqual([MESSAGES], [row["messages"] for row in rows])
        self.assertLessEqual(live.most, MOST_ALIVE)


if __name__ == "__main__":
    unittest.main()

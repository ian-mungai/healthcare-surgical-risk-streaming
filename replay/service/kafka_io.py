"""The Kafka edges of the replay: the sink that writes the messages and the reader that fetches them back to check them.

**Sink.** One message for each event, keyed by room, so one room's events stay in order in one partition. The producer is idempotent and waits for all in-sync
replicas. ``flush`` returns only when every message given to ``send`` is acknowledged, within a deadline, and raises when one is not or when Kafka refused one.
A message is acknowledged before its position is written, so a stop between the two sends the same IDs again.

**Reader.** Every message of the topics from the start to the end offsets seen when it began, within a deadline, decoded through the registry. ``read_messages``
hands them over one at a time and keeps none, so a check of a long topic does not hold it in memory. ``read_all`` is for a short topic.
"""

from __future__ import annotations

import time
from collections.abc import Iterable, Iterator
from typing import Any

from confluent_kafka import (
    OFFSET_BEGINNING,
    TIMESTAMP_LOG_APPEND_TIME,
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient

from replay.events.formats import FORMATS, INPUT_TOPIC, KIND_FORMAT, is_input_topic
from replay.events.identity import partition_of
from replay.events.stream import OutgoingEvent
from replay.service.check import Received
from replay.service.wire_codec import Reader, Writer
from scripts.ingestion.notice import FixedTextError, Refusal, RefusalCoded

SEND_RETRY_SECONDS = 30.0
METADATA_TIMEOUT_SECONDS = 30.0


class KafkaStartError(RefusalCoded, RuntimeError):
    """Kafka cannot take the replay's messages: a topic is missing or the broker cannot be reached."""


class FixedKafkaStartError(KafkaStartError, FixedTextError):
    """A start refusal whose whole text is fixed advice: constants alone, never a topic or a Kafka error name. The service shows it."""


class DeliveryError(RefusalCoded, RuntimeError):
    """A message was not acknowledged within the deadline, or Kafka refused it. Its text can name a topic and a Kafka error, so the service shows only its
    type name and its closed code."""


class FixedDeliveryError(DeliveryError, FixedTextError):
    """A delivery or read failure whose whole text is fixed advice: constants alone, never a topic, a count or a Kafka error name. The service shows it."""


def producer_settings(bootstrap_servers: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": bootstrap_servers,
        "client.id": "replay",
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": "lz4",
        "linger.ms": 20,
        "allow.auto.create.topics": False,
        "message.timeout.ms": 60_000,
    }


def partition_count(bootstrap_servers: str, topic: str) -> int:
    """The number of partitions of a topic. Refuse to start when the topic does not exist."""
    try:
        listed = AdminClient({"bootstrap.servers": bootstrap_servers}).list_topics(timeout=METADATA_TIMEOUT_SECONDS).topics
    except KafkaException:
        raise FixedKafkaStartError("the Kafka broker cannot be reached") from None
    if topic not in listed or listed[topic].error is not None:
        raise FixedKafkaStartError("a topic of the replay does not exist on the broker")
    return len(listed[topic].partitions)


class KafkaSink:
    def __init__(self, bootstrap_servers: str, writer: Writer, partitions: int, flush_timeout_seconds: float = 60.0, *, input_topic: str = INPUT_TOPIC) -> None:
        if not is_input_topic(input_topic):
            raise FixedKafkaStartError(
                f"the input topic is {INPUT_TOPIC} or a topic of one run named {INPUT_TOPIC}_<lower case letters, digits and underscores>"
            )
        self.input_topic = input_topic
        self.producer = Producer(producer_settings(bootstrap_servers))
        self.partitions = partitions
        self.writer = writer
        self.flush_timeout_seconds = flush_timeout_seconds
        self.failures: list[str] = []

    def delivered(self, error: KafkaError | None, message: Message) -> None:
        if error is not None:
            self.failures.append(f"{message.topic()}: {error.name()}")

    def topic_of(self, format_key: str) -> str:
        """The topic of a format: the run's input topic for a format that the deployed list puts on ``replay_events``, else the format's own."""
        topic = FORMATS[format_key].topic
        return self.input_topic if topic == INPUT_TOPIC else topic

    def send(self, event: OutgoingEvent) -> None:
        format_key = KIND_FORMAT[event.kind]
        value = self.writer.message(format_key, event.payload)
        deadline = time.monotonic() + SEND_RETRY_SECONDS
        while True:
            try:
                self.producer.produce(
                    self.topic_of(format_key),
                    key=str(event.room).encode(),
                    value=value,
                    partition=partition_of(event.room, self.partitions),
                    on_delivery=self.delivered,
                )
                break
            except BufferError:
                if time.monotonic() > deadline:
                    raise FixedDeliveryError(f"the producer's queue stayed full for {SEND_RETRY_SECONDS:g} seconds") from None
                self.producer.poll(0.1)
        self.producer.poll(0)

    def flush(self) -> None:
        remaining = self.producer.flush(self.flush_timeout_seconds)
        if remaining:
            raise FixedDeliveryError("some messages were not acknowledged within the flush deadline")
        if self.failures:
            raise DeliveryError(f"Kafka refused {len(self.failures)} messages, for example {self.failures[0]}").coded(Refusal.KAFKA_REFUSED_MESSAGES)


def read_all(bootstrap_servers: str, reader: Reader, topics: Iterable[str], deadline_seconds: float) -> list[Received]:
    """Every message of ``read_messages`` as one list, for a short topic: the list holds every decoded payload."""
    return list(read_messages(bootstrap_servers, reader, topics, deadline_seconds))


def read_messages(bootstrap_servers: str, reader: Reader, topics: Iterable[str], deadline_seconds: float) -> Iterator[Received]:
    """Every message of the topics up to the end offsets at the start of the read, each as it is read: those of one partition in the order of their offsets,
    those of different partitions in the order that the broker hands them over. A deadline that passes before the end is an error. The deadline covers the
    time that the caller takes between two messages. A topic whose metadata carries an error or lists no partitions is an error, never an empty topic."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "replay_check_unused",
            "enable.auto.commit": False,
            "enable.partition.eof": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        ends: dict[tuple[str, int], int] = {}
        for topic in sorted(set(topics)):
            listed = consumer.list_topics(topic, timeout=METADATA_TIMEOUT_SECONDS).topics.get(topic)
            if listed is not None and listed.error is not None:
                raise DeliveryError(f"the read failed: the metadata of the topic {topic} carries the error {listed.error.name()}").coded(
                    Refusal.KAFKA_TOPIC_METADATA_ERROR
                )
            if listed is None or not listed.partitions:
                raise DeliveryError(f"the read failed: the metadata lists no partitions of the topic {topic}").coded(Refusal.KAFKA_TOPIC_NO_PARTITIONS)
            for partition in sorted(listed.partitions):
                _, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=METADATA_TIMEOUT_SECONDS)
                ends[(topic, partition)] = high
        consumer.assign([TopicPartition(topic, partition, OFFSET_BEGINNING) for (topic, partition), high in ends.items() if high > 0])
        pending = {key for key, high in ends.items() if high > 0}
        deadline = time.monotonic() + deadline_seconds
        while pending:
            if time.monotonic() > deadline:
                raise FixedDeliveryError("the read of the topics did not reach their end offsets within the read deadline")
            message = consumer.poll(1.0)
            if message is None:
                continue
            failure = message.error()
            if failure is not None:
                raise FixedDeliveryError("the read failed: the broker returned an error for a message")
            where, number, offset, value = message.topic(), message.partition(), message.offset(), message.value()
            if where is None or number is None or offset is None or value is None:
                raise FixedDeliveryError("a message has no topic, partition, offset or value")
            if offset < ends[(where, number)]:
                content_id, payload = reader.decode(value)
                kind, stamp = message.timestamp()
                appended = stamp if kind == TIMESTAMP_LOG_APPEND_TIME else None
                yield Received(where, number, offset, content_id, reader.record_name(content_id), payload, appended)
            if offset >= ends[(where, number)] - 1:
                pending.discard((where, number))
    finally:
        consumer.close()

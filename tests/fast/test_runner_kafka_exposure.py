"""The Kafka runner reads the exposure of its two ports on the other addresses of this computer from the TCP connect alone.

The runner stays untracked, so each test skips when it is not on this machine. The probes and the address list are stand-ins: no port is opened.

Failure modes covered here:

- A non-loopback address that accepts the connection on the registry port and answers an HTTP 403 (or any status but 200) reads as "no answer", so the exposed
  port passes the check. A Kafka port that accepts the connection and sends a reply of another form reads the same way.
- The exposure is judged from a Kafka exchange or an HTTP request, which a framing rule or an error of the exchange can change, and not from the connect.
"""

from __future__ import annotations

import unittest
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any
from unittest import mock

from tests.e2e.run_record import DROPPED, OPEN, REFUSED, Unread
from tests.fast.test_runner_failed_reads import failed, only, record
from tests.fast.test_runner_stdout_alone import runner

CASE = "ports on another address of the machine"
ADDRESSES = ["10.0.0.5", "192.168.1.9"]
LOOPBACK = "127.0.0.1"
PORTS = (19094, 18080)
Probe = Callable[[str, int, float], str | Unread]


def listener_case(probe: Probe, addresses: list[str]) -> tuple[Any, list[tuple[str, str]]]:
    """The record of the listener checks with ``probe`` as the TCP connect, and the exchanges that were made, each as the probe's name and the address."""
    module = runner("stack_kafka")
    run = record("stack_kafka")
    exchanges: list[tuple[str, str]] = []

    def kafka(port: int, address: str = LOOPBACK) -> str:
        exchanges.append(("kafka", address))
        return "answered" if address == LOOPBACK else "unexpected reply"

    def registry(address: str, port: int) -> str:
        exchanges.append(("registry", address))
        return "200" if address == LOOPBACK else "403"

    stack = SimpleNamespace(record=run)
    with (
        mock.patch.multiple(
            module,
            published=lambda _stack, name: {"9094/tcp": [LOOPBACK]} if name == "kafka" else {"8080/tcp": [LOOPBACK]},
            listening=lambda _stack, name: {9092: "any", 9094: "any", 9093: "loopback"},
            kafka_probe=kafka,
            http_status=registry,
            local_addresses=lambda: addresses,
        ),
        mock.patch.object(module, "tcp_state", probe, create=True),
    ):
        module.listeners(stack, PORTS)
    return run, exchanges


def by_port(kafka: str | Unread, registry: str | Unread) -> Probe:
    return lambda address, port, timeout: kafka if port == PORTS[0] else registry


class OtherAddresses(unittest.TestCase):
    def test_addresses_that_refuse_or_drop_pass(self) -> None:
        for state in (REFUSED, DROPPED):
            with self.subTest(state=state):
                run, _ = listener_case(by_port(state, state), ADDRESSES)
                self.assertEqual([], failed(run))
                self.assertIn("no other address answered: True", only(run, CASE).observed)

    def test_an_open_registry_port_fails_whatever_status_it_answers(self) -> None:
        run, _ = listener_case(by_port(REFUSED, OPEN), ADDRESSES)
        self.assertEqual([CASE], failed(run))

    def test_an_open_kafka_port_fails_whatever_it_answers(self) -> None:
        run, _ = listener_case(by_port(OPEN, REFUSED), ADDRESSES)
        self.assertEqual([CASE], failed(run))

    def test_an_address_that_is_unread_fails(self) -> None:
        for error in ("ENETUNREACH", "EPERM"):
            with self.subTest(error=error):
                run, _ = listener_case(by_port(REFUSED, Unread(error)), ADDRESSES)
                self.assertEqual([CASE], failed(run))

    def test_no_address_to_try_fails(self) -> None:
        run, _ = listener_case(by_port(REFUSED, REFUSED), [])
        self.assertEqual([CASE], failed(run))

    def test_no_kafka_or_http_exchange_is_made_with_another_address(self) -> None:
        _, exchanges = listener_case(by_port(REFUSED, REFUSED), ADDRESSES)
        self.assertEqual({LOOPBACK}, {address for _, address in exchanges})
        self.assertEqual({("kafka", LOOPBACK), ("registry", LOOPBACK)}, set(exchanges))


if __name__ == "__main__":
    unittest.main()

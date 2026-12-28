"""The exposure checks of the stack runners probe the addresses of this computer only from a whole listing, and PostgreSQL's exposure is read from the connect.

The runners stay untracked, so each test skips where it is absent. The listing, the sockets and the Docker commands are stand-ins: nothing is opened.

Failure modes covered here:

- ``ip`` fails with a non-zero exit and prints part of its listing, and the runner takes the addresses of that part as every address of the machine, so an
  address that the failed listing left out is never probed.
- A connect to PostgreSQL's port on another address that is followed by a byte other than the two of the protocol's reply counts as "closed", so an open
  port that speaks anything else, or nothing, passes.
"""

from __future__ import annotations

import unittest
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.process import CompletedProcess
from tests.e2e.run_record import DROPPED, OPEN, REFUSED, Unread
from tests.fast.test_runner_exact_reads import listings, on_platform
from tests.fast.test_runner_failed_reads import failed, only, record
from tests.fast.test_runner_stdout_alone import runner

RUNNERS = ("stack_kafka", "stack_openbao", "stack_postgres")
# The runners that read two inventories of the computer, which must agree: they never try a second program in place of one that failed.
INVENTORY_RUNNERS = ("stack_nessie", "catalog_proof")
LISTING = "2: en0    inet 10.0.0.5/24 brd 10.0.0.255 scope global en0\n1: lo    inet 127.0.0.1/8 scope host lo\n"
CASE = "port on another address of the machine"
# What a runner gives for a listing that failed: the PostgreSQL runner says that there is no list, and the others give no address.
NO_LIST: dict[str, None] = {"stack_postgres": None}


def listing_of(code: int, text: str = LISTING) -> Any:
    def run(program: str, arguments: list[str], **keywords: Any) -> CompletedProcess[str]:
        return CompletedProcess([program], code, text, "")

    return run


class AddressListing(unittest.TestCase):
    def test_a_listing_that_exited_zero_gives_the_addresses_that_are_not_loopback(self) -> None:
        for name in RUNNERS:
            module = runner(name)
            with self.subTest(runner=name), mock.patch.object(module, "run_command", listing_of(0)):
                self.assertEqual(["10.0.0.5"], module.local_addresses())

    def test_a_listing_that_failed_gives_no_address_whatever_it_printed(self) -> None:
        for name in RUNNERS:
            module = runner(name)
            for code in (1, 2, 255):
                with self.subTest(runner=name, exit=code), mock.patch.object(module, "run_command", listing_of(code)):
                    self.assertEqual(NO_LIST.get(name, []), module.local_addresses())

    def test_a_program_that_is_not_there_leaves_the_next_to_be_tried(self) -> None:
        calls: list[str] = []

        def run(program: str, arguments: list[str], **keywords: Any) -> CompletedProcess[str]:
            calls.append(program)
            if program == "ip":
                raise FileNotFoundError(program)
            return CompletedProcess([program], 0, "\tinet 127.0.0.1 netmask 0xff000000\n\tinet 192.168.1.9 netmask 0xffffff00\n", "")

        for name in RUNNERS:
            module = runner(name)
            calls.clear()
            with self.subTest(runner=name), mock.patch.object(module, "run_command", run):
                self.assertEqual(["192.168.1.9"], module.local_addresses())
                self.assertEqual("ip", calls[0])


class AddressInventories(unittest.TestCase):
    def read(self, name: str, platform: str, change: Callable[[str, CompletedProcess[str]], CompletedProcess[str]]) -> Any:
        """The addresses that ``name`` reads on ``platform``, with ``change`` applied to the answer of each program."""
        module, answer = runner(name), listings(["10.0.0.5"], ["10.0.0.5"])

        def run(program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
            return change(program, answer(program, arguments))

        with mock.patch.object(module, "run_command", run), on_platform(platform):
            return module.local_addresses()

    def test_two_whole_inventories_that_agree_give_the_addresses_that_are_not_loopback(self) -> None:
        for name in INVENTORY_RUNNERS:
            for platform in ("linux", "darwin"):
                with self.subTest(runner=name, platform=platform):
                    self.assertEqual(["10.0.0.5"], self.read(name, platform, lambda _, answer: answer))

    def test_an_inventory_that_failed_or_wrote_an_error_or_is_not_there_gives_no_list(self) -> None:
        def absent(program: str, _: CompletedProcess[str]) -> CompletedProcess[str]:
            raise FileNotFoundError(program)

        changes: dict[str, Callable[[str, CompletedProcess[str]], CompletedProcess[str]]] = {
            "exit 1": lambda _, answer: CompletedProcess(answer.args, 1, answer.stdout, ""),
            "exit 255": lambda _, answer: CompletedProcess(answer.args, 255, answer.stdout, ""),
            "an error text": lambda _, answer: CompletedProcess(answer.args, 0, answer.stdout, "synthetic warning\n"),
            "no program": absent,
        }
        for name in INVENTORY_RUNNERS:
            for platform, programs in (("linux", ("ip", "cat")), ("darwin", ("ifconfig", "netstat"))):
                for program in programs:
                    for label, change in changes.items():
                        with self.subTest(runner=name, program=program, change=label):

                            def one(
                                ran: str,
                                answer: CompletedProcess[str],
                                program: str = program,
                                change: Callable[[str, CompletedProcess[str]], CompletedProcess[str]] = change,
                            ) -> CompletedProcess[str]:
                                return change(ran, answer) if ran.rsplit("/", 1)[-1] == program else answer

                            self.assertIsNone(self.read(name, platform, one))


class PostgresExposure(unittest.TestCase):
    def check(self, state: str | Unread, addresses: list[str]) -> Any:
        module = runner("stack_postgres")
        run = record("stack_postgres")
        stack = SimpleNamespace(record=run)
        spoken: list[str] = []

        def connect(address: Any, timeout: float = 0) -> Any:
            spoken.append(address[0])
            return mock.MagicMock(**{"__enter__.return_value.recv.return_value": b"S" if address[0] == "127.0.0.1" else b"x"})

        with (
            mock.patch.object(module, "bindings_case", lambda _stack: None),
            mock.patch.object(module, "local_addresses", lambda: addresses),
            mock.patch.object(module.socket, "create_connection", connect),
            mock.patch.object(module, "tcp_state", lambda address, number, timeout: OPEN if address == "127.0.0.1" else state, create=True),
        ):
            module.port(stack, 5432)
        return run, spoken

    def test_an_open_port_on_another_address_fails_whatever_byte_follows_the_connect(self) -> None:
        run, _ = self.check(OPEN, ["10.0.0.5"])
        self.assertEqual([CASE], failed(run))

    def test_addresses_that_refuse_or_drop_pass_and_an_unread_one_fails(self) -> None:
        for state in (REFUSED, DROPPED):
            with self.subTest(state=state):
                run, _ = self.check(state, ["10.0.0.5", "192.168.1.9"])
                self.assertEqual([], failed(run))
                self.assertIn("no other address answered: True", only(run, CASE).observed)
        run, _ = self.check(Unread("EPERM"), ["10.0.0.5"])
        self.assertEqual([CASE], failed(run))

    def test_no_address_to_try_fails_and_no_protocol_request_goes_to_another_address(self) -> None:
        run, spoken = self.check(REFUSED, [])
        self.assertEqual([CASE], failed(run))
        _, spoken = self.check(REFUSED, ["10.0.0.5"])
        self.assertEqual(["127.0.0.1"], spoken)


if __name__ == "__main__":
    unittest.main()

"""The PostgreSQL runner probes the other addresses of this computer only from a whole list of them, read from a command that exited 0.

The runner stays untracked, so each test skips when it is not on this machine. The address commands and the sockets are stand-ins; the case runs through the
runner's own ``port``.

Failure modes listed before the code:

1. The output of ``ip`` or ``ifconfig`` is used whatever its exit code, so a command that failed after it wrote part of its list gives a list.
2. A row cut inside an address is dropped and the rows before it are kept, so an address that is not probed leaves the case passing.
3. ``ifconfig`` is asked only when ``ip`` is not there, so an ``ip`` that fails or answers with no whole list gives no addresses, or an empty list.
4. Neither command gives a whole list, and the case passes or probes something.
"""

from __future__ import annotations

import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from tests.e2e.run_record import REFUSED
from tests.fast import run_minimal
from tests.fast.runner_import import ABSENT, import_runner, present

IP_LOOPBACK = "1: lo    inet 127.0.0.1/8 scope host lo\\       valid_lft forever preferred_lft forever\n"
IP_FIRST = "2: en0    inet 10.0.0.5/24 brd 10.0.0.255 scope global en0\\       valid_lft forever preferred_lft forever\n"
IP_SECOND = "3: en1    inet 192.168.1.9/24 brd 192.168.1.255 scope global en1\\       valid_lft forever preferred_lft forever\n"
IFCONFIG = (
    "lo0: flags=8049<UP,LOOPBACK,RUNNING,MULTICAST> mtu 16384\n\tinet 127.0.0.1 netmask 0xff000000\n"
    "en0: flags=8863<UP,BROADCAST,SMART,RUNNING,SIMPLEX,MULTICAST> mtu 1500\n\tinet 10.0.0.5 netmask 0xffffff00 broadcast 10.0.0.255\n"
)
CASE = "port on another address of the machine"
Reply = tuple[int, str] | type[BaseException]


class Answering:
    """A connection to PostgreSQL on the loopback address: it answers the protocol request with ``S``."""

    def __enter__(self) -> Answering:
        return self

    def __exit__(self, *_details: object) -> None:
        return None

    def sendall(self, _data: bytes) -> None:
        return None

    def settimeout(self, _seconds: float) -> None:
        return None

    def recv(self, _size: int) -> bytes:
        return b"S"


@unittest.skipUnless(present("stack_postgres"), ABSENT)
class OtherAddresses(unittest.TestCase):
    def port_case(self, ip: Reply, ifconfig: Reply) -> tuple[bool, list[str]]:
        """The verdict of the case on the other addresses, and the addresses that it probed, with ``ip`` and ``ifconfig`` answering as given."""
        module: Any = import_runner("stack_postgres")
        record = run_minimal.MinimalRecord(feature="test", slug="stack_postgres", rerun="none", sources=(Path(str(module.__file__)), Path(__file__)))
        probed: list[str] = []

        def command(program: str, _arguments: list[str], **_options: Any) -> SimpleNamespace:
            reply = ip if program == "ip" else ifconfig
            if isinstance(reply, type):
                raise reply(program)
            return SimpleNamespace(returncode=reply[0], stdout=reply[1], stderr="")

        def connect(address: tuple[str, int], timeout: float = 0) -> Answering:
            probed.append(address[0])
            if address[0] != "127.0.0.1":
                raise ConnectionRefusedError(address[0])
            return Answering()

        def connect_state(address: str, _port: int, _timeout: float) -> str:
            probed.append(address)
            return REFUSED

        with (
            mock.patch.object(module, "run_command", command),
            mock.patch.object(module, "bindings_case", lambda _stack: None),
            mock.patch.object(module.socket, "create_connection", connect),
            mock.patch.object(module, "tcp_state", connect_state),
        ):
            module.port(SimpleNamespace(record=record), 58000)
        (found,) = [item for item in record.observations if item.case == CASE]
        return found.passed, [address for address in probed if address != "127.0.0.1"]

    def test_a_whole_list_from_a_command_that_exited_0_is_probed_address_by_address(self) -> None:
        self.assertEqual((True, ["10.0.0.5", "192.168.1.9"]), self.port_case((0, IP_LOOPBACK + IP_FIRST + IP_SECOND), (1, "")))
        self.assertEqual((True, ["10.0.0.5"]), self.port_case(FileNotFoundError, (0, IFCONFIG)))

    def test_a_list_with_a_cut_row_is_no_list_and_nothing_is_probed(self) -> None:
        for label, reply in (
            ("a third address cut inside", IP_LOOPBACK + IP_FIRST + IP_SECOND + "4: en2    inet 172.16.0."),
            ("a third row cut after inet", IP_LOOPBACK + IP_FIRST + IP_SECOND + "4: en2    inet"),
            ("no loopback address", IP_FIRST + IP_SECOND),
        ):
            with self.subTest(reply=label):
                self.assertEqual((False, []), self.port_case((0, reply), (1, "")))

    def test_a_list_from_a_command_that_did_not_exit_0_is_no_list(self) -> None:
        for code in (1, 2, 124, 255, -9):
            with self.subTest(code=code):
                self.assertEqual((False, []), self.port_case((code, IP_LOOPBACK + IP_FIRST + IP_SECOND), (1, IFCONFIG)))

    def test_ifconfig_answers_when_ip_fails_or_gives_no_whole_list(self) -> None:
        for label, ip in (
            ("ip is not there", FileNotFoundError),
            ("ip cannot be started", PermissionError),
            ("ip exits 1", (1, "")),
            ("ip answers words", (0, "Object addr is unknown\n")),
            ("ip answers a cut list", (0, IP_LOOPBACK + "2: en0    inet 10.0.0.")),
        ):
            with self.subTest(ip=label):
                self.assertEqual((True, ["10.0.0.5"]), self.port_case(ip, (0, IFCONFIG)))

    def test_neither_command_giving_a_whole_list_fails_the_case_and_probes_nothing(self) -> None:
        for label, ifconfig in (
            ("ifconfig is not there", FileNotFoundError),
            ("ifconfig exits 1", (1, IFCONFIG)),
            ("ifconfig answers a cut list", (0, IFCONFIG[: IFCONFIG.index("10.0.0.5") + 5])),
        ):
            with self.subTest(ifconfig=label):
                self.assertEqual((False, []), self.port_case((1, ""), ifconfig))


if __name__ == "__main__":
    unittest.main()

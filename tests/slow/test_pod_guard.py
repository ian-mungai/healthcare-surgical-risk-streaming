"""The pod guard: the host rules that keep the k3s pod network from the host's Tailscale address and from every port of the k3s bridge address but
PostgreSQL's, from boot.

k3s adds a new pod's network policy rules only after the pod can send, so the policy alone leaves a short gap in which a new pod reaches the gateway or a
listener on the bridge address. The loader runs here as a real process with a fake ``nft`` that records the ruleset it is given. The role's files and its
step after k3s run through the real ``ansible-playbook`` in a scratch folder, with a fake ``tailscale``, a flannel file and a fake ``nft`` that lists what
it was given, and the placed loader then reads the placed records. That the kernel loads the ruleset, lists it in this form and drops a pod's packets, that
the unit loads before k3s after a reboot and that pods' health checks, Tailscale, Docker and the host's own processes still work is proven on the live host.
"""

from __future__ import annotations

import ipaddress
import json
import os
import re
import stat
import tempfile
import unittest
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import jinja2

from scripts.process import run_command
from scripts.stack.yaml_text import load_yaml
from tests.fast.ansible_paths import GROUP_VARIABLES, group_variables
from tests.slow.ansible_support import ROLES, load_variable, role_order, run_playbook, run_task_file

ROLE = ROLES / "pod_guard"
SCRIPT = ROLE / "files" / "pod_guard.sh"
POD_NETWORK = "10.42.0.0/16"
ADDRESS = "100.101.0.7"
BRIDGE = "10.42.0.1"
POD = "10.42.0.9"
DROP = f"iif != lo ip saddr {POD_NETWORK} ip daddr {ADDRESS} drop"
# nft prints an interface name in quotes when it lists a table.
LISTED_DROP = f'iif != "lo" ip saddr {POD_NETWORK} ip daddr {ADDRESS} drop'
GUARD_RULE = re.compile(
    r"(?P<loopback>iif != lo )?ip saddr (?P<network>\S+) ip daddr (?P<address>\S+)(?P<reply> ct direction reply)?(?: tcp dport (?P<port>[0-9]+))?"
    r" (?P<verdict>accept|drop)"
)
HOOK = "type filter hook prerouting priority raw; policy accept;"
BRIDGE_HOOK = "type filter hook prerouting priority mangle; policy accept;"
# The standard priority names of the nftables manual. Connection tracking runs at -200 and destination address translation at -100.
PRIORITIES = {"raw": -300, "mangle": -150}
CONNECTION_TRACKING = -200
REFUSAL = "pod_guard: refusing the rule in "
BRIDGE_REFUSAL = "pod_guard: refusing the bridge record in "


def bridge_rules(
    network: str = POD_NETWORK, bridge: str = BRIDGE, port: int = 5432, loopback: str = "lo", storage_port: int | None = None, publisher_port: int | None = None
) -> list[str]:
    match = f"iif != {loopback} ip saddr {network} ip daddr {bridge}"
    ports = [number for number in (port, storage_port, publisher_port) if number is not None]
    return [f"{match} ct direction reply accept", *(f"{match} tcp dport {number} accept" for number in ports), f"{match} drop"]


def ruleset_lines(*, bridge: bool, storage_port: int | None = None, publisher_port: int | None = None) -> list[str]:
    """The whole ruleset that the loader gives nft, without and with the bridge chain."""
    lines = ["table inet pod_guard", "delete table inet pod_guard", "table inet pod_guard {", "\tchain prerouting {", f"\t\t{HOOK}", f"\t\t{DROP}", "\t}"]
    if bridge:
        lines += [
            "\tchain bridge_address {",
            f"\t\t{BRIDGE_HOOK}",
            *(f"\t\t{rule}" for rule in bridge_rules(storage_port=storage_port, publisher_port=publisher_port)),
            "\t}",
        ]
    return [*lines, "}"]


FAKE_NFT = '#!/bin/sh\ncat > "$FAKE_NFT_INPUT"\necho "$@" >> "$FAKE_NFT_CALLS"\nexit "${FAKE_NFT_EXIT:-0}"\n'


def run_loader(script: Path, files: list[Path], folder: Path, nft_exit: int = 0) -> tuple[int, str, str, str]:
    """Run a loader on its saved files with a fake nft in ``folder``. Return its exit code, the ruleset it gave nft, the arguments of nft and its stderr."""
    (folder / "nft").write_text(FAKE_NFT)
    (folder / "nft").chmod(stat.S_IRWXU)
    ruleset, calls = folder / "ruleset", folder / "calls"
    ruleset.unlink(missing_ok=True)
    calls.unlink(missing_ok=True)
    environment = {"PATH": f"{folder}:/usr/bin:/bin", "FAKE_NFT_INPUT": str(ruleset), "FAKE_NFT_CALLS": str(calls), "FAKE_NFT_EXIT": str(nft_exit)}
    result = run_command("bash", [str(script), *map(str, files)], env=environment, timeout=30)
    return result.returncode, ruleset.read_text() if ruleset.exists() else "", calls.read_text() if calls.exists() else "", result.stderr


def load_rule(text: str, bridge: str | None = None, nft_exit: int = 0) -> tuple[int, str, str, str]:
    """Load a rule file and, when ``bridge`` is given, a bridge record. With no ``bridge`` the loader is given the path of a record that does not exist."""
    with tempfile.TemporaryDirectory() as scratch:
        folder = Path(scratch)
        (folder / "rule").write_text(text)
        if bridge is not None:
            (folder / "bridge").write_text(bridge)
        return run_loader(SCRIPT, [folder / "rule", folder / "bridge"], folder, nft_exit)


@dataclass(frozen=True)
class Packet:
    interface: str
    source: str
    destination: str
    protocol: str = "tcp"
    port: int = 8001
    # "reply" is a packet in answer to a connection that the other side started.
    direction: str = "original"


def chains(ruleset: str) -> list[tuple[int, list[str]]]:
    """Each chain's priority and rules, in the order in which the kernel runs the chains."""
    found: list[tuple[int, list[str]]] = []
    for name, body in re.findall(r"\tchain (\w+) \{\n(.*?)\n\t\}", ruleset, flags=re.DOTALL):
        hook, *rules = [line.strip() for line in body.splitlines()]
        priority = re.fullmatch(r"type filter hook prerouting priority (\w+); policy accept;", hook)
        if priority is None or priority[1] not in PRIORITIES:
            raise AssertionError(f"the case cannot read the hook of the chain {name}: {hook!r}")
        found.append((PRIORITIES[priority[1]], rules))
    return sorted(found)


def dropped(ruleset: str, packet: Packet) -> bool:
    """Whether the ruleset drops a packet. An accept ends its own chain only. It reads the guard's matches only; any other word fails."""
    for priority, rules in chains(ruleset):
        for line in rules:
            found = GUARD_RULE.fullmatch(line)
            if found is None:
                raise AssertionError(f"the case cannot read the rule {line!r}")
            if found["reply"] and priority <= CONNECTION_TRACKING:
                raise AssertionError("a chain that runs before connection tracking cannot tell a reply")
            if (
                (found["loopback"] and packet.interface == "lo")
                or ipaddress.ip_address(packet.source) not in ipaddress.ip_network(found["network"])
                or packet.destination != found["address"]
                or (found["reply"] and packet.direction != "reply")
                or (found["port"] and (packet.protocol, packet.port) != ("tcp", int(found["port"])))
            ):
                continue
            if found["verdict"] == "drop":
                return True
            break
    return False


class LoaderTest(unittest.TestCase):
    def test_with_no_bridge_record_the_table_is_one_chain_that_drops_the_pod_network_to_the_tailscale_address_before_any_address_translation(self) -> None:
        """A new host before k3s has no bridge record. The prerouting hook at priority raw sees the address that the pod asked for."""
        code, ruleset, calls, stderr = load_rule(f"{POD_NETWORK} {ADDRESS}\n")
        self.assertEqual(0, code, stderr)
        self.assertEqual("-f -\n", calls, "one load, from standard input, so the old table is replaced in one transaction")
        self.assertEqual(ruleset_lines(bridge=False), ruleset.splitlines(), "only the project's own table is named: no flush, no other table, no output chain")

    def test_with_a_bridge_record_one_load_gives_both_chains_and_leaves_the_tailscale_chain_as_it_was(self) -> None:
        """The bridge chain runs at priority mangle: after connection tracking, which names a reply, and before destination address translation."""
        code, ruleset, calls, stderr = load_rule(f"{POD_NETWORK} {ADDRESS}\n", f"{BRIDGE} 5432\n")
        self.assertEqual(0, code, stderr)
        self.assertEqual("-f -\n", calls, "one transaction holds both chains, so no load leaves one of them out for a moment")
        self.assertEqual(ruleset_lines(bridge=True), ruleset.splitlines())

    def test_a_record_with_three_ports_lets_a_pod_reach_postgresql_the_object_store_and_the_publisher_route_and_nothing_else_of_the_bridge_address(
        self,
    ) -> None:
        """The second port is the one where the route to AIStor listens, so Airbyte's destination reaches it, and the third is the publisher route's, so its
        source does. A record of one port is the earliest form and one of two ports the form before the publisher route: each opens only its own ports."""
        code, ruleset, _, stderr = load_rule(f"{POD_NETWORK} {ADDRESS}\n", f"{BRIDGE} 5432 9000 9100\n")
        self.assertEqual(0, code, stderr)
        self.assertEqual(ruleset_lines(bridge=True, storage_port=9000, publisher_port=9100), ruleset.splitlines())
        for label, packet, expected in (
            ("a pod, to the publisher route", Packet("cni0", POD, BRIDGE, port=9100), False),
            ("a pod, over UDP to the publisher route's number", Packet("cni0", POD, BRIDGE, protocol="udp", port=9100), True),
            ("a pod, to the route to AIStor", Packet("cni0", POD, BRIDGE, port=9000), False),
            ("a pod, to PostgreSQL", Packet("cni0", POD, BRIDGE, port=5432), False),
            ("a pod, over UDP to the object store's number", Packet("cni0", POD, BRIDGE, protocol="udp", port=9000), True),
            ("a pod, to AIStor's console number", Packet("cni0", POD, BRIDGE, port=9001), True),
            ("a pod, to Airbyte's API forwarder", Packet("cni0", POD, BRIDGE, port=8001), True),
            ("a pod, to the Tailscale address on the object store's port", Packet("cni0", POD, ADDRESS, port=9000), True),
        ):
            with self.subTest(label):
                self.assertIs(expected, dropped(ruleset, packet))
        for record, closed in ((f"{BRIDGE} 5432\n", (9000, 9100)), (f"{BRIDGE} 5432 9000\n", (9100,))):
            code, ruleset, _, stderr = load_rule(f"{POD_NETWORK} {ADDRESS}\n", record)
            self.assertEqual(0, code, stderr)
            for number in closed:
                self.assertIs(True, dropped(ruleset, Packet("cni0", POD, BRIDGE, port=number)), f"the earlier form {record.split()[1:]} opens no port {number}")

    def test_a_second_or_third_port_that_is_not_one_port_stops_the_whole_load_before_nft_runs(self) -> None:
        good = f"{BRIDGE} 5432"
        for label, record in (
            ("a third port of 0", f"{good} 9000 0\n"),
            ("a third port of 65536", f"{good} 9000 65536\n"),
            ("a third port with a leading zero", f"{good} 9000 09100\n"),
            ("a third port that is a word", f"{good} 9000 accept\n"),
            ("a third port and no end of line", f"{good} 9000 9100"),
            ("a fourth port", f"{good} 9000 9100 8001\n"),
            ("port 0", f"{good} 0\n"),
            ("a port of 65536", f"{good} 65536\n"),
            ("a port with a leading zero", f"{good} 09000\n"),
            ("two spaces", f"{good}  9000\n"),
            ("a word", f"{good} accept\n"),
            ("a range", f"{good} 9000-9001\n"),
            ("a statement after it", f"{good} 9000;flush ruleset\n"),
            ("no end of line", f"{good} 9000"),
        ):
            with self.subTest(label):
                code, ruleset, calls, stderr = load_rule(f"{POD_NETWORK} {ADDRESS}\n", record)
                self.assertEqual(2, code, stderr)
                self.assertEqual(("", ""), (ruleset, calls), "nft never ran")
                self.assertIn(BRIDGE_REFUSAL, stderr)

    def test_every_chain_name_is_one_that_nftables_1_0_9_reads_as_a_name(self) -> None:
        """Ubuntu 24.04's nftables 1.0.9 reserves words such as bridge, and its parser then rejects the whole ruleset. In that release's src/scanner.l,
        prerouting is no keyword and no keyword has an underscore."""
        code, ruleset, _, stderr = load_rule(f"{POD_NETWORK} {ADDRESS}\n", f"{BRIDGE} 5432\n")
        self.assertEqual(0, code, stderr)
        names = re.findall(r"\tchain (\S+) \{", ruleset)
        self.assertEqual(2, len(names), names)
        for name in names:
            with self.subTest(name=name):
                self.assertTrue(name == "prerouting" or "_" in name, f"nftables 1.0.9 may reserve the chain name {name}")

    def test_the_bridge_rules_follow_the_pod_network_and_the_address_and_the_port_that_the_files_name(self) -> None:
        for network, bridge, port in (("10.52.0.0/16", "10.52.7.1", 6543), (POD_NETWORK, "192.168.255.254", 1), (POD_NETWORK, "10.0.0.1", 65535)):
            with self.subTest(bridge=bridge, port=port):
                code, ruleset, _, stderr = load_rule(f"{network} {ADDRESS}\n", f"{bridge} {port}\n")
                self.assertEqual(0, code, stderr)
                self.assertEqual(bridge_rules(network, bridge, port), chains(ruleset)[1][1])

    def test_control_a_pod_reaches_postgresql_and_answers_the_host_and_the_hosts_own_traffic_passes_while_every_other_start_of_a_pod_is_dropped(self) -> None:
        """A packet that the host sends to one of its own addresses arrives on the loopback interface. A pod's answer to a connection that the host started
        from its bridge address, as a health check does, arrives from the pod network for the bridge address on a port of the host's choice."""
        code, ruleset, _, stderr = load_rule(f"{POD_NETWORK} {ADDRESS}\n", f"{BRIDGE} 5432\n")
        self.assertEqual(0, code, stderr)
        for label, packet, expected in (
            ("a pod, to Airbyte's API forwarder", Packet("cni0", POD, BRIDGE, port=8001), True),
            ("a pod, to the SSH port of the bridge address", Packet("cni0", POD, BRIDGE, port=22), True),
            ("a pod, to PostgreSQL", Packet("cni0", POD, BRIDGE, port=5432), False),
            ("a pod, over UDP to PostgreSQL's number", Packet("cni0", POD, BRIDGE, protocol="udp", port=5432), True),
            ("a pod, over UDP", Packet("cni0", POD, BRIDGE, protocol="udp", port=53), True),
            ("a pod's ping", Packet("cni0", POD, BRIDGE, protocol="icmp", port=0), True),
            ("a pod's answer to a health check", Packet("cni0", POD, BRIDGE, port=41000, direction="reply"), False),
            ("a pod's UDP answer to the host", Packet("cni0", POD, BRIDGE, protocol="udp", port=41000, direction="reply"), False),
            ("the host itself, to the API forwarder", Packet("lo", BRIDGE, BRIDGE), False),
            ("the host itself, from its Tailscale address", Packet("lo", ADDRESS, BRIDGE), False),
            ("a container on a Docker network, to the API forwarder", Packet("docker0", "172.17.0.2", BRIDGE), False),
            ("a pod, to another pod", Packet("cni0", POD, "10.42.0.10"), False),
            ("a pod, to the Tailscale address", Packet("cni0", POD, ADDRESS, port=9445), True),
            ("a pod, to the Tailscale address on PostgreSQL's port", Packet("cni0", POD, ADDRESS, port=5432), True),
            ("a pod's answer to the Tailscale address", Packet("cni0", POD, ADDRESS, direction="reply"), True),
            ("the host itself, from its bridge address to its Tailscale address", Packet("lo", BRIDGE, ADDRESS), False),
            ("the host itself, from its Tailscale address to the same", Packet("lo", ADDRESS, ADDRESS), False),
            ("a container on a Docker network, to the Tailscale address", Packet("docker0", "172.17.0.2", ADDRESS), False),
            ("a device of the Tailscale network", Packet("tailscale0", "100.99.9.10", ADDRESS), False),
            ("a pod, to another address", Packet("cni0", POD, "100.99.9.10"), False),
        ):
            with self.subTest(label):
                self.assertIs(expected, dropped(ruleset, packet))

    def test_a_bridge_record_that_is_not_one_address_and_one_port_stops_the_whole_load_before_nft_runs(self) -> None:
        """k3s requires the unit, so at boot a refused record leaves k3s stopped."""
        good = f"{BRIDGE} 5432"
        for label, record in (
            ("empty", ""),
            ("an empty line", "\n"),
            ("no port", f"{BRIDGE}\n"),
            ("no address", "5432\n"),
            ("the two in the other order", f"5432 {BRIDGE}\n"),
            ("a third word", f"{good} accept\n"),
            ("a second line", f"{good}\n{good}\n"),
            ("a second line with no end", f"{good}\nflush ruleset"),
            ("an empty line after it", f"{good}\n\n"),
            ("no end of line", good),
            ("a carriage return", f"{good}\r\n"),
            ("a statement after the port", f"{good};flush ruleset\n"),
            ("a statement after the address", f"{BRIDGE};flush 5432\n"),
            ("two spaces", f"{BRIDGE}  5432\n"),
            ("a leading space", f" {good}\n"),
            ("a trailing space", f"{good} \n"),
            ("an octet of 256", "10.42.0.256 5432\n"),
            ("an octet with a leading zero", "10.42.0.01 5432\n"),
            ("a range in place of the address", f"{BRIDGE}/24 5432\n"),
            ("an IPv6 address", "fd00::1 5432\n"),
            ("a name in place of the address", "localhost 5432\n"),
            ("port 0", f"{BRIDGE} 0\n"),
            ("a port of 65536", f"{BRIDGE} 65536\n"),
            ("a port of 99999", f"{BRIDGE} 99999\n"),
            ("a port of six digits", f"{BRIDGE} 100000\n"),
            ("a port with a leading zero", f"{BRIDGE} 05432\n"),
            ("a negative port", f"{BRIDGE} -1\n"),
            ("a range of ports", f"{BRIDGE} 5432-8001\n"),
            ("a set of ports", f"{BRIDGE} {{5432,8001}}\n"),
            ("a service name", f"{BRIDGE} postgresql\n"),
        ):
            with self.subTest(label):
                code, ruleset, calls, stderr = load_rule(f"{POD_NETWORK} {ADDRESS}\n", record)
                self.assertEqual(2, code, stderr)
                self.assertEqual(("", ""), (ruleset, calls), "nft never ran")
                self.assertIn(BRIDGE_REFUSAL, stderr)
                self.assertNotIn(BRIDGE, stderr, "the refusal names the file and no value of it")
                self.assertNotIn(ADDRESS, stderr)

    def test_a_good_bridge_record_does_not_let_a_bad_rule_load(self) -> None:
        code, ruleset, calls, stderr = load_rule("", f"{BRIDGE} 5432\n")
        self.assertEqual(2, code, stderr)
        self.assertEqual(("", ""), (ruleset, calls))
        self.assertIn(REFUSAL, stderr)

    def test_a_bridge_record_that_is_there_but_cannot_be_read_stops_the_load(self) -> None:
        """Only a record that is not there at all is left out."""

        def directory(path: Path) -> None:
            path.mkdir()

        def dangling_link(path: Path) -> None:
            path.symlink_to(path.parent / "nothing")

        def unreadable(path: Path) -> None:
            path.write_text(f"{BRIDGE} 5432\n")
            path.chmod(0)

        for place in (directory, dangling_link, unreadable):
            with self.subTest(place.__name__), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                (folder / "rule").write_text(f"{POD_NETWORK} {ADDRESS}\n")
                place(folder / "bridge")
                code, ruleset, calls, _ = run_loader(SCRIPT, [folder / "rule", folder / "bridge"], folder)
                self.assertNotEqual(0, code)
                self.assertEqual(("", ""), (ruleset, calls))

    def test_a_loader_that_is_given_no_file_loads_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            code, ruleset, calls, stderr = run_loader(SCRIPT, [], Path(scratch))
        self.assertNotEqual(0, code, stderr)
        self.assertEqual(("", ""), (ruleset, calls))

    def test_a_loader_that_is_given_the_rule_file_only_reads_the_bridge_record_beside_it(self) -> None:
        """The boot unit from before the bridge record names the rule file only. A caller that leaves the record out never drops saved bridge rules."""
        for label, record, expected, lines in (
            ("no record yet", None, 0, ruleset_lines(bridge=False)),
            ("a saved record", f"{BRIDGE} 5432\n", 0, ruleset_lines(bridge=True)),
            ("a bad record", f"{BRIDGE}\n", 2, []),
        ):
            with self.subTest(label), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                (folder / "saved").mkdir()
                (folder / "saved" / "rule").write_text(f"{POD_NETWORK} {ADDRESS}\n")
                if record is not None:
                    (folder / "saved" / "bridge").write_text(record)
                code, ruleset, _, stderr = run_loader(SCRIPT, [folder / "saved" / "rule"], folder)
                self.assertEqual(expected, code, stderr)
                self.assertEqual(lines, ruleset.splitlines())

    def test_the_rule_follows_the_network_and_the_address_that_the_file_names(self) -> None:
        for network, address in (("10.52.0.0/16", "100.64.0.0"), ("10.42.7.0/24", "100.127.255.255"), ("192.168.0.0/8", "100.99.9.10")):
            with self.subTest(network=network, address=address):
                code, ruleset, _, stderr = load_rule(f"{network} {address}\n")
                self.assertEqual(0, code, stderr)
                self.assertIn(f"\t\tiif != lo ip saddr {network} ip daddr {address} drop\n", ruleset)

    def test_a_rule_that_is_not_one_network_and_one_address_of_tailscales_range_is_refused_before_nft_runs(self) -> None:
        good = f"{POD_NETWORK} {ADDRESS}"
        for label, text in (
            ("empty", ""),
            ("an empty line", "\n"),
            ("no address", f"{POD_NETWORK}\n"),
            ("no network", f"{ADDRESS}\n"),
            ("the two in the other order", f"{ADDRESS} {POD_NETWORK}\n"),
            ("a third word", f"{good} accept\n"),
            ("a second line", f"{good}\n{good}\n"),
            ("a second line with no end", f"{good}\nflush ruleset"),
            ("a statement after the address", f"{good};flush ruleset\n"),
            ("a statement after the network", f"{POD_NETWORK};flush {ADDRESS}\n"),
            ("two spaces", f"{POD_NETWORK}  {ADDRESS}\n"),
            ("a leading space", f" {good}\n"),
            ("a trailing space", f"{good} \n"),
            ("an address below the range", f"{POD_NETWORK} 100.63.0.1\n"),
            ("an address above the range", f"{POD_NETWORK} 100.128.0.1\n"),
            ("a private address", f"{POD_NETWORK} 10.0.0.1\n"),
            ("an octet of 256", f"{POD_NETWORK} 100.64.256.1\n"),
            ("an octet with a leading zero", f"{POD_NETWORK} 100.64.0.01\n"),
            ("a range in place of the address", f"{POD_NETWORK} {ADDRESS}/10\n"),
            ("an IPv6 address", f"{POD_NETWORK} fd7a:115c:a1e0::1\n"),
            ("a network with no length", f"10.42.0.0 {ADDRESS}\n"),
            ("a network of every address", f"0.0.0.0/0 {ADDRESS}\n"),
            ("a length of 7", f"10.0.0.0/7 {ADDRESS}\n"),
            ("a length of 33", f"10.42.0.0/33 {ADDRESS}\n"),
            ("a network octet of 999", f"10.999.0.0/16 {ADDRESS}\n"),
            ("two networks", f"{POD_NETWORK},10.43.0.0/16 {ADDRESS}\n"),
        ):
            with self.subTest(label):
                code, ruleset, calls, stderr = load_rule(text)
                self.assertEqual(2, code, stderr)
                self.assertEqual(("", ""), (ruleset, calls), "nft never ran")
                self.assertIn(REFUSAL, stderr)
                self.assertNotIn(ADDRESS, stderr, "the refusal names the file and no value of it")

    def test_a_missing_rule_file_and_a_failure_of_nft_are_failures_of_the_loader(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            code, ruleset, calls, _ = run_loader(SCRIPT, [Path(scratch) / "absent", Path(scratch) / "bridge"], Path(scratch))
        self.assertNotEqual(0, code)
        self.assertEqual(("", ""), (ruleset, calls))
        code, _, _, _ = load_rule(f"{POD_NETWORK} {ADDRESS}\n", f"{BRIDGE} 5432\n", nft_exit=1)
        self.assertNotEqual(0, code)


def role_variables(folder: Path) -> dict[str, object]:
    return {
        "pod_guard_directory": str(folder / "etc"),
        "pod_guard_loader": str(folder / "pod_guard"),
        "pod_guard_unit_directory": str(folder / "units"),
        "compose_stack_compose_directory": str(folder / "compose"),
        "compose_stack_owner": str(Path.home().owner()),
        "compose_stack_group": str(Path.home().group()),
        "k3s_cluster_cidr": group_variables()["k3s_cluster_cidr"],
    }


def render_rule(folder: Path, addresses: list[str], files: tuple[str, ...] = (), **changes: object) -> tuple[int, str]:
    """Run the host playbook's two users of the address in its order and in one run, the pod guard's ``rule.yml`` and then the Compose role's gateway
    settings, with a fake ``tailscale`` that reports the given addresses. ``files`` are further task files of the pod guard to run after them."""
    name = "platform-dev.example.ts.net"
    (folder / "bin").mkdir(exist_ok=True)
    (folder / "units").mkdir(exist_ok=True)
    (folder / "status.json").write_text(json.dumps({"Self": {"DNSName": f"{name}.", "TailscaleIPs": addresses}, "CertDomains": [name]}))
    (folder / "bin" / "tailscale").write_text(f'#!/bin/sh\nexec cat "{folder}/status.json"\n')
    (folder / "bin" / "tailscale").chmod(0o755)
    playbook = folder / "rule.yml"
    includes = ((ROLE, "rule.yml"), (ROLES / "compose_stack", "caddy_host.yml"), *((ROLE, name) for name in files))
    playbook.write_text(
        f'- hosts: localhost\n  connection: local\n  gather_facts: false\n  environment:\n    PATH: "{folder}/bin:/usr/bin:/bin"\n  tasks:\n'
        + "".join(f"    - ansible.builtin.include_role:\n        name: {role}\n        tasks_from: {file}\n" for role, file in includes)
    )
    result = run_playbook(folder, playbook, ["-v", "-i", "localhost,", "--extra-vars", json.dumps(role_variables(folder) | changes)])
    return result.returncode, result.stdout + result.stderr


def placed(folder: Path) -> list[Path]:
    """The two saved files that the role's unit and its loads name."""
    return [folder / "etc" / "rule", folder / "etc" / "bridge"]


UNIT = """[Unit]
Description=Keep the k3s pod network away from the host's Tailscale and k3s bridge addresses
DefaultDependencies=no
Wants=network-pre.target
Before=network-pre.target k3s.service shutdown.target
Conflicts=shutdown.target

[Service]
Type=oneshot
RemainAfterExit=yes
TimeoutStartSec=60
ExecStart={loader} {rule} {bridge}

[Install]
WantedBy=sysinit.target
"""
REQUIRED = "[Unit]\nRequires=pod-guard.service\nAfter=pod-guard.service\n"


class RenderTest(unittest.TestCase):
    def test_the_placed_loader_reads_the_placed_rule_which_holds_k3s_s_pod_network_and_the_address_that_the_gateway_is_told_to_bind(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            code, output = render_rule(folder, ["fd7a:115c:a1e0::1", ADDRESS])
            self.assertEqual(0, code, output)
            self.assertEqual(f"{POD_NETWORK} {ADDRESS}\n", (folder / "etc" / "rule").read_text())
            self.assertIn(f"TS_ADDRESS={ADDRESS}\n", (folder / "compose" / "caddy" / "host.env").read_text())
            self.assertEqual(SCRIPT.read_text(), (folder / "pod_guard").read_text())
            self.assertEqual(0o755, stat.S_IMODE((folder / "pod_guard").stat().st_mode))
            for part in (folder / "etc" / "rule", folder / "units" / "pod-guard.service", folder / "units" / "k3s.service.d" / "pod_guard_required.conf"):
                self.assertEqual(0o644, stat.S_IMODE(part.stat().st_mode), part.name)
            self.assertFalse((folder / "etc" / "bridge").exists(), "the step before k3s writes no bridge record")
            code, ruleset, _, stderr = run_loader(folder / "pod_guard", placed(folder), folder)
            self.assertEqual(0, code, stderr)
            self.assertEqual(ruleset_lines(bridge=False), ruleset.splitlines())

    def test_the_boot_unit_loads_the_rule_before_the_network_and_before_k3s_and_k3s_requires_it_while_docker_does_not(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            code, output = render_rule(folder, [ADDRESS])
            self.assertEqual(0, code, output)
            self.assertEqual(
                UNIT.format(loader=folder / "pod_guard", rule=folder / "etc" / "rule", bridge=folder / "etc" / "bridge"),
                (folder / "units" / "pod-guard.service").read_text(),
            )
            self.assertEqual(REQUIRED, (folder / "units" / "k3s.service.d" / "pod_guard_required.conf").read_text())
            self.assertEqual(["k3s.service.d", "pod-guard.service"], sorted(path.name for path in (folder / "units").iterdir()), "no other service waits")

    def test_the_earlier_boot_unit_still_loads_with_the_new_loader_when_a_deploy_stops_between_the_two(self) -> None:
        """The deploy replaces the loader and then the unit. A unit folder that cannot be written stops it between them; the next boot runs what is there."""
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            units = folder / "units"
            units.mkdir()
            command = f"ExecStart={folder / 'pod_guard'} {folder / 'etc' / 'rule'}"
            earlier = f"[Service]\nType=oneshot\n{command}\n"
            (units / "pod-guard.service").write_text(earlier)
            units.chmod(0o555)
            try:
                code, output = render_rule(folder, [ADDRESS])
            finally:
                units.chmod(0o755)
            self.assertNotEqual(0, code, output)
            self.assertEqual(earlier, (units / "pod-guard.service").read_text(), "the deploy stopped before the new unit")
            self.assertEqual(SCRIPT.read_text(), (folder / "pod_guard").read_text(), "the deploy stopped after the new loader")
            loader, *files = command.removeprefix("ExecStart=").split()
            code, ruleset, _, stderr = run_loader(Path(loader), [Path(name) for name in files], folder)
        self.assertEqual(0, code, stderr)
        self.assertEqual(ruleset_lines(bridge=False), ruleset.splitlines())

    def test_a_second_run_changes_nothing_and_a_new_tailscale_address_replaces_the_rule_that_the_next_load_reads(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            render_rule(folder, [ADDRESS])
            code, output = render_rule(folder, [ADDRESS])
            self.assertEqual(0, code, output)
            self.assertRegex(output, r"changed=0\s")
            code, output = render_rule(folder, ["100.99.9.10"])
            self.assertEqual(0, code, output)
            code, ruleset, _, _ = run_loader(folder / "pod_guard", placed(folder), folder)
        self.assertEqual(0, code)
        self.assertIn(f"ip saddr {POD_NETWORK} ip daddr 100.99.9.10 drop", ruleset)
        self.assertNotIn(ADDRESS, ruleset)

    def test_no_rule_is_written_when_the_reader_finds_no_address_of_tailscales_range(self) -> None:
        for addresses in ([], ["fd7a:115c:a1e0::1"], ["192.168.1.10"], ["100.64.0.999"]):
            with self.subTest(addresses=addresses), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                code, output = render_rule(folder, addresses)
                self.assertNotEqual(0, code, output)
                self.assertIn("no address in the Tailscale range", output)
                self.assertFalse((folder / "etc" / "rule").exists())
                self.assertEqual([], list((folder / "units").iterdir()))

    def test_the_rule_takes_the_pod_network_from_the_setting_that_k3s_is_configured_with(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            code, output = render_rule(folder, [ADDRESS], k3s_cluster_cidr="10.52.0.0/16")
            self.assertEqual(0, code, output)
            self.assertEqual(f"10.52.0.0/16 {ADDRESS}\n", (folder / "etc" / "rule").read_text())


# A fake nft that keeps the ruleset it is given and lists it as nft does: without the two lines that replace the table, with the interface's name in quotes.
# The file ``listing_edit`` holds a sed script that changes the listing, for a table that is not the one that was given. A ruleset that holds the text of the
# file ``nft_rejects`` is refused and, as in nft's one transaction, leaves the table as it was. Each call notes the bridge record that is saved at that time.
HOST_NFT = """#!/bin/sh
{{ cat "{folder}/etc/bridge" 2>/dev/null || echo none; }} >> "{folder}/records_seen"
if [ "$1" = list ]; then
  sed -e '1,2d' -e 's/iif != lo /iif != "lo" /' "{folder}/ruleset" | sed -f "{folder}/listing_edit"
else
  echo "$@" >> "{folder}/nft_calls"
  cat > "{folder}/offered"
  if [ -f "{folder}/nft_rejects" ] && grep -qF -f "{folder}/nft_rejects" "{folder}/offered"; then exit 1; fi
  mv "{folder}/offered" "{folder}/ruleset"
fi
"""


def host_programs(folder: Path, listing_edit: str = "") -> None:
    (folder / "bin").mkdir(exist_ok=True)
    (folder / "bin" / "nft").write_text(HOST_NFT.format(folder=folder))
    (folder / "bin" / "nft").chmod(0o755)
    (folder / "listing_edit").write_text(listing_edit)


def bridge_variables(folder: Path) -> dict[str, object]:
    """What the step after k3s reads besides the role's own. The database port is the tracked setting's own text, which follows PostgreSQL's port."""
    return {
        "airbyte_flannel_subnet_file": str(folder / "subnet.env"),
        "airbyte_bridge_deadline_seconds": 2,
        "airbyte_database_port": group_variables()["airbyte_database_port"],
        "compose_stack_postgres_port": 5432,
        "airbyte_aistor_port": group_variables()["airbyte_aistor_port"],
        "airbyte_publisher_proxy_port": group_variables()["airbyte_publisher_proxy_port"],
    }


def subnet(address: str) -> str:
    return f"FLANNEL_NETWORK=10.42.0.0/16\nFLANNEL_SUBNET={address}/24\nFLANNEL_MTU=8951\n"


def run_host_steps(folder: Path, flannel: str | None = None, listing_edit: str = "", settings: dict[str, object] | None = None) -> tuple[int, str]:
    """The host playbook's two pod guard steps in one run: ``rule.yml`` before k3s and ``bridge.yml`` after it, which includes the Airbyte role's reader of
    flannel's file."""
    host_programs(folder, listing_edit)
    if flannel is not None:
        (folder / "subnet.env").write_text(flannel)
    return render_rule(folder, [ADDRESS], files=("bridge.yml",), **(bridge_variables(folder) | (settings or {})))


class BridgeStepTest(unittest.TestCase):
    NOT_SAVED = "The pod guard cannot save the bridge address and the three ports"

    def test_the_step_saves_the_bridge_address_with_the_database_port_and_loads_and_checks_both_chains(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            code, output = run_host_steps(folder, subnet(BRIDGE))
            self.assertEqual(0, code, output)
            self.assertEqual(f"{BRIDGE} 5432 9000 9100\n", (folder / "etc" / "bridge").read_text())
            self.assertEqual(0o644, stat.S_IMODE((folder / "etc" / "bridge").stat().st_mode))
            self.assertEqual(ruleset_lines(bridge=True, storage_port=9000, publisher_port=9100), (folder / "ruleset").read_text().splitlines())
            self.assertEqual("-f -\n", (folder / "nft_calls").read_text())

    def test_the_record_follows_flannels_file_and_postgresqls_port_setting(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            code, output = run_host_steps(folder, subnet("10.42.7.1"), settings={"compose_stack_postgres_port": 6543})
            self.assertEqual(0, code, output)
            self.assertEqual("10.42.7.1 6543 9000 9100\n", (folder / "etc" / "bridge").read_text())
            self.assertEqual(
                bridge_rules(bridge="10.42.7.1", port=6543, storage_port=9000, publisher_port=9100), chains((folder / "ruleset").read_text())[1][1]
            )

    def test_at_a_boot_with_no_flannel_file_the_placed_loader_gives_both_chains_from_the_placed_records(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            code, output = run_host_steps(folder, subnet(BRIDGE))
            self.assertEqual(0, code, output)
            (folder / "subnet.env").unlink()
            code, ruleset, _, stderr = run_loader(folder / "pod_guard", placed(folder), folder)
        self.assertEqual(0, code, stderr)
        self.assertEqual(ruleset_lines(bridge=True, storage_port=9000, publisher_port=9100), ruleset.splitlines())

    def test_the_early_step_of_a_later_deploy_keeps_the_saved_bridge_record_so_its_load_keeps_the_bridge_rules(self) -> None:
        """Pods run while a later deploy reloads the table before the k3s role."""
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            code, output = run_host_steps(folder, subnet(BRIDGE))
            self.assertEqual(0, code, output)
            code, output = render_rule(folder, ["100.99.9.10"])
            self.assertEqual(0, code, output)
            self.assertEqual(f"{BRIDGE} 5432 9000 9100\n", (folder / "etc" / "bridge").read_text())
            code, ruleset, _, stderr = run_loader(folder / "pod_guard", placed(folder), folder)
        self.assertEqual(0, code, stderr)
        self.assertIn("ip daddr 100.99.9.10 drop", ruleset)
        self.assertEqual(bridge_rules(storage_port=9000, publisher_port=9100), chains(ruleset)[1][1])

    def test_a_second_run_changes_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            run_host_steps(folder, subnet(BRIDGE))
            code, output = run_host_steps(folder)
        self.assertEqual(0, code, output)
        self.assertRegex(output, r"changed=0\s")

    def test_the_saved_record_changes_only_after_the_table_with_the_new_one_loaded_and_was_listed(self) -> None:
        """A run that is killed during the load or the check leaves the earlier record for the next boot."""
        for label, earlier in (("a new host", None), ("an earlier record", "10.42.3.1 5432\n")):
            with self.subTest(label), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                (folder / "etc").mkdir()
                if earlier is not None:
                    (folder / "etc" / "bridge").write_text(earlier)
                code, output = run_host_steps(folder, subnet(BRIDGE))
                self.assertEqual(0, code, output)
                self.assertEqual((earlier or "none\n") * 2, (folder / "records_seen").read_text(), "at the load and at the listing")
                self.assertEqual(f"{BRIDGE} 5432 9000 9100\n", (folder / "etc" / "bridge").read_text())
                self.assertEqual(["bridge", "rule"], sorted(path.name for path in (folder / "etc").iterdir()))

    def test_a_table_that_nft_rejects_or_that_does_not_list_as_expected_leaves_the_earlier_record_and_table(self) -> None:
        """A saved record whose table nft rejects would fail the load at every later boot, and k3s with it."""
        earlier = "10.42.3.1 5432\n"
        for fault, rejects, listing_edit in (
            ("nft rejects the new table", f"ip daddr {BRIDGE} ", ""),
            ("the listing lacks a bridge rule", None, f"/daddr {BRIDGE} ct direction reply/d\n"),
        ):
            for label, record in (("a new host", None), ("an earlier record", earlier)):
                with self.subTest(fault=fault, host=label), tempfile.TemporaryDirectory() as scratch:
                    folder = Path(scratch)
                    (folder / "etc").mkdir()
                    if record is not None:
                        (folder / "etc" / "bridge").write_text(record)
                    if rejects is not None:
                        (folder / "nft_rejects").write_text(f"{rejects}\n")
                    code, output = run_host_steps(folder, subnet(BRIDGE), listing_edit=listing_edit)
                    self.assertNotEqual(0, code, output)
                    saved = folder / "etc" / "bridge"
                    self.assertEqual(record, saved.read_text() if saved.exists() else None)
                    self.assertIn("The pod guard's new bridge record was not saved", output)
                    self.assertEqual(["rule"] if record is None else ["bridge", "rule"], sorted(path.name for path in (folder / "etc").iterdir()))
                    chain = [] if record is None else bridge_rules(bridge="10.42.3.1")
                    self.assertEqual([chain] if chain else [], [rules for _, rules in chains((folder / "ruleset").read_text())][1:])
                    self.assertIn(DROP, (folder / "ruleset").read_text())

    def test_a_candidate_record_that_a_killed_run_left_does_not_stop_the_next_run_and_is_removed(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            (folder / "etc").mkdir()
            (folder / "etc" / "bridge.candidate").write_text("cut sh")
            code, output = run_host_steps(folder, subnet(BRIDGE))
            self.assertEqual(0, code, output)
            self.assertEqual(f"{BRIDGE} 5432 9000 9100\n", (folder / "etc" / "bridge").read_text())
            self.assertEqual(["bridge", "rule"], sorted(path.name for path in (folder / "etc").iterdir()))

    def test_a_missing_or_malformed_flannel_file_stops_the_step_at_its_deadline_names_both_and_saves_no_record(self) -> None:
        for label, flannel in (
            ("no file", None),
            ("no subnet line", "FLANNEL_NETWORK=10.42.0.0/16\n"),
            ("a subnet that is no address", "FLANNEL_SUBNET=not-an-address/24\n"),
            ("a subnet with no length", "FLANNEL_SUBNET=10.42.0.1\n"),
            ("a subnet line with a second word", "FLANNEL_SUBNET=10.42.0.1/24 extra\n"),
        ):
            with self.subTest(label), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                code, output = run_host_steps(folder, flannel)
                self.assertNotEqual(0, code, output)
                self.assertIn("subnet.env", output)
                self.assertIn("2 seconds", output)
                self.assertFalse((folder / "etc" / "bridge").exists())
                self.assertFalse((folder / "nft_calls").exists(), "nothing was loaded")

    def test_a_read_of_flannels_file_that_hangs_ends_by_itself_and_the_step_stops_and_names_the_file(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            os.mkfifo(folder / "subnet.env")
            code, output = run_host_steps(folder)
            self.assertNotEqual(0, code, output)
            self.assertIn("did not hold a FLANNEL_SUBNET line within 2 seconds", " ".join(output.split()))
            self.assertFalse((folder / "etc" / "bridge").exists())

    def test_a_value_that_the_loader_would_refuse_is_never_saved_and_an_earlier_record_stays(self) -> None:
        """A saved record that the loader refuses would leave k3s stopped at the next boot."""
        earlier = "10.42.3.1 5432\n"
        cases: tuple[tuple[str, str, dict[str, object]], ...] = (
            ("an octet of 999", "10.42.0.999", {}),
            ("an octet with a leading zero", "10.42.0.01", {}),
            ("port 0", BRIDGE, {"compose_stack_postgres_port": 0}),
            ("a port of 65536", BRIDGE, {"compose_stack_postgres_port": 65536}),
            ("a port with a second word", BRIDGE, {"compose_stack_postgres_port": "5432 accept"}),
            ("an empty port", BRIDGE, {"compose_stack_postgres_port": ""}),
            ("a port with an end of line", BRIDGE, {"compose_stack_postgres_port": "5432\n"}),
            ("the object store's port 0", BRIDGE, {"airbyte_aistor_port": 0}),
            ("the object store's port of 65536", BRIDGE, {"airbyte_aistor_port": 65536}),
            ("the object store's port with a second word", BRIDGE, {"airbyte_aistor_port": "9000 accept"}),
            ("an empty object store port", BRIDGE, {"airbyte_aistor_port": ""}),
            ("the object store's port with an end of line", BRIDGE, {"airbyte_aistor_port": "9000\n"}),
            ("the publisher route's port 0", BRIDGE, {"airbyte_publisher_proxy_port": 0}),
            ("the publisher route's port of 65536", BRIDGE, {"airbyte_publisher_proxy_port": 65536}),
            ("the publisher route's port with a second word", BRIDGE, {"airbyte_publisher_proxy_port": "9100 accept"}),
            ("an empty publisher route port", BRIDGE, {"airbyte_publisher_proxy_port": ""}),
            ("the publisher route's port with an end of line", BRIDGE, {"airbyte_publisher_proxy_port": "9100\n"}),
        )
        for label, address, changes in cases:
            with self.subTest(label), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                (folder / "etc").mkdir()
                (folder / "etc" / "bridge").write_text(earlier)
                code, output = run_host_steps(folder, subnet(address), settings=changes)
                self.assertNotEqual(0, code, output)
                self.assertIn(self.NOT_SAVED, output)
                self.assertEqual(earlier, (folder / "etc" / "bridge").read_text())
                self.assertFalse((folder / "nft_calls").exists(), "nothing was loaded")

    def test_the_step_fails_when_the_loaded_table_lacks_a_bridge_rule(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            code, output = run_host_steps(Path(scratch), subnet(BRIDGE), listing_edit="/ct direction reply/d\n")
        self.assertNotEqual(0, code, output)
        self.assertIn("The pod guard is not loaded", output)
        self.assertNotIn(ADDRESS, output.split("The pod guard is not loaded")[1])


def k3s_configuration(**variables: object) -> dict[str, Any]:
    """The k3s settings file that the k3s role writes, rendered from its task with the given variables."""
    tasks: Any = load_yaml((ROLES / "k3s" / "tasks" / "main.yml").read_text())
    (content,) = [
        task["ansible.builtin.copy"]["content"] for task in tasks if task.get("ansible.builtin.copy", {}).get("dest") == "/etc/rancher/k3s/config.yaml"
    ]
    rendering = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False, keep_trailing_newline=True)  # noqa: S701 (a settings file, not a page)
    found: Any = load_yaml(rendering.from_string(content).render(variables))
    return dict(found)


class PodNetworkSettingTest(unittest.TestCase):
    def test_k3s_is_configured_with_the_pod_network_of_the_setting(self) -> None:
        self.assertEqual("10.52.0.0/16", k3s_configuration(k3s_cluster_cidr="10.52.0.0/16")["cluster-cidr"])

    def test_the_pod_network_is_k3s_s_own_default_and_holds_no_docker_pool_and_no_tailscale_address(self) -> None:
        """The running cluster keeps the addresses it has, and the rule's source holds neither a Docker network nor a device of the owner."""
        network = ipaddress.ip_network(str(load_variable(GROUP_VARIABLES, "k3s_cluster_cidr")))
        self.assertEqual(ipaddress.ip_network("10.42.0.0/16"), network)
        for other in ("172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10"):
            with self.subTest(other=other):
                self.assertFalse(network.overlaps(ipaddress.ip_network(other)))


LOAD_ARGV = ["{{ pod_guard_loader }}", "{{ pod_guard_directory }}/rule", "{{ pod_guard_directory }}/bridge"]


class HostOrderTest(unittest.TestCase):
    def test_the_guard_is_installed_after_nftables_and_before_k3s_in_the_host_playbook(self) -> None:
        roles = role_order("host.yml")
        self.assertLess(roles.index("metadata_guard"), roles.index("pod_guard"), "the metadata guard installs nftables")
        self.assertLess(roles.index("pod_guard"), roles.index("k3s"))

    def test_the_role_reads_the_address_writes_the_rule_enables_the_unit_loads_it_on_every_deploy_and_checks_it(self) -> None:
        tasks: Any = load_yaml((ROLE / "tasks" / "main.yml").read_text())
        self.assertEqual(
            [
                "Write the pod guard's rule, loader and boot unit",
                "Enable the pod guard at boot",
                "Load the pod guard now",
                "List the loaded pod guard table",
                "Check the pod guard is loaded",
            ],
            [task["name"] for task in tasks],
        )
        written, enabled, load, listing, check = tasks
        self.assertEqual("rule.yml", written["ansible.builtin.include_tasks"])
        self.assertEqual({"name": "pod-guard.service", "enabled": True, "daemon_reload": True}, enabled["ansible.builtin.systemd_service"])
        self.assertEqual(LOAD_ARGV, load["ansible.builtin.command"]["argv"])
        self.assertNotIn("when", load, "every deploy loads the rule again, so a changed address is in force when the deploy ends")
        self.assertEqual(["nft", "list", "table", "inet", "pod_guard"], listing["ansible.builtin.command"]["argv"])
        self.assertTrue(listing["no_log"], "the listing holds the host's Tailscale address")
        self.assertEqual("verify_loaded.yml", check["ansible.builtin.include_tasks"])
        for task in (load, listing):
            with self.subTest(task=task["name"]):
                self.assertEqual(60, task["timeout"])
        reader: Any = load_yaml((ROLE / "tasks" / "rule.yml").read_text())
        self.assertEqual({"name": "compose_stack", "tasks_from": "tailscale_address.yml"}, reader[0]["ansible.builtin.include_role"])

    def test_the_k3s_role_deletes_the_ended_job_pods_then_runs_the_bridge_step_right_after_the_node_is_ready_on_every_deploy(self) -> None:
        tasks: Any = load_yaml((ROLES / "k3s" / "tasks" / "main.yml").read_text())
        ready = next(index for index, task in enumerate(tasks) if task.get("ansible.builtin.include_tasks") == "wait_ready.yml")
        steps = tasks[ready + 1 : ready + 3]
        self.assertEqual(
            [{"name": "airbyte", "tasks_from": "job_pods.yml"}, {"name": "pod_guard", "tasks_from": "bridge.yml"}],
            [step.get("ansible.builtin.include_role") for step in steps],
            "after the node is ready: the ended job pods are deleted first, then the bridge step runs, then the later checks",
        )
        for step in steps:
            with self.subTest(step=step["name"]):
                self.assertNotIn("when", step)

    def test_the_bridge_step_reads_flannel_once_loads_both_files_hides_the_listing_and_checks_the_whole_table(self) -> None:
        tasks: Any = load_yaml((ROLE / "tasks" / "bridge.yml").read_text())
        self.assertEqual({"name": "airbyte", "tasks_from": "bridge_address.yml"}, tasks[0]["ansible.builtin.include_role"])
        (guarded,) = [task for task in tasks if "block" in task]
        commands = [task for task in guarded["block"] if "ansible.builtin.command" in task]
        candidate = [*LOAD_ARGV[:2], f"{LOAD_ARGV[2]}.candidate"]
        self.assertEqual([candidate, ["nft", "list", "table", "inet", "pod_guard"]], [task["ansible.builtin.command"]["argv"] for task in commands])
        restored = [task for task in guarded["rescue"] if "ansible.builtin.command" in task]
        self.assertEqual([LOAD_ARGV], [task["ansible.builtin.command"]["argv"] for task in restored], "a failure loads the saved record again")
        for task in [*commands, *restored]:
            with self.subTest(task=task["name"]):
                self.assertEqual(60, task["timeout"])
                self.assertNotIn("when", task)
        self.assertTrue(commands[1]["no_log"], "the listing holds the host's Tailscale address")
        self.assertEqual("verify_bridge_loaded.yml", guarded["block"][-2]["ansible.builtin.include_tasks"], "the check comes just before the record is saved")

    def test_nothing_restarts_the_unit_because_k3s_requires_it_and_would_restart_with_it(self) -> None:
        for path in sorted((ROLE / "tasks").glob("*.yml")):
            with self.subTest(path.name):
                self.assertNotIn("state: restarted", path.read_text())


LOADED = f"""table inet pod_guard {{
\tchain prerouting {{
\t\t{HOOK}
\t\t{LISTED_DROP}
\t}}
}}
"""


def verdict(listing: str, *, rc: int = 0) -> tuple[int, str]:
    variables: dict[str, object] = {
        "pod_guard_listing": {"rc": rc, "stdout": listing},
        "k3s_cluster_cidr": POD_NETWORK,
        "compose_stack_tailscale_address": ADDRESS,
    }
    result = run_task_file("pod_guard", "verify_loaded.yml", variables, verbose=True)
    return result.returncode, result.stdout + result.stderr


class LoadedCheckTest(unittest.TestCase):
    MESSAGE = "The pod guard is not loaded"

    def test_control_a_table_with_the_drop_of_the_pod_network_and_the_address_passes(self) -> None:
        for label, listing in (("the name in quotes", LOADED), ("the name bare", LOADED.replace('"lo"', "lo"))):
            with self.subTest(label):
                code, output = verdict(listing)
                self.assertEqual(0, code, output)

    def test_a_table_that_does_not_drop_the_pod_network_to_the_address_is_refused_without_showing_the_address(self) -> None:
        for label, listing, rc in (
            ("no table", "", 1),
            ("a listing that failed", LOADED, 1),
            ("another address", LOADED.replace(ADDRESS, "100.101.0.70"), 0),
            ("another network", LOADED.replace(POD_NETWORK, "10.43.0.0/16"), 0),
            ("another verdict", LOADED.replace(" drop\n", " accept\n"), 0),
            ("an accept before the drop", LOADED.replace(f"\t\t{LISTED_DROP}\n", f"\t\tip saddr {POD_NETWORK} accept\n\t\t{LISTED_DROP}\n"), 0),
            ("a rule that drops only part of the traffic", LOADED.replace(f"{LISTED_DROP}\n", f"tcp dport 9445 {LISTED_DROP}\n"), 0),
            ("a rule with no exemption of the loopback interface", LOADED.replace('iif != "lo" ', ""), 0),
            ("an exemption of another interface", LOADED.replace('"lo"', '"cni0"'), 0),
            ("a drop of the loopback traffic only", LOADED.replace('iif != "lo" ', 'iif "lo" '), 0),
            ("another hook", LOADED.replace("hook prerouting", "hook forward"), 0),
            ("a chain with no hook", LOADED.replace(f"\t\t{HOOK}\n", ""), 0),
            ("a hook that runs after address translation", LOADED.replace("priority raw", "priority filter"), 0),
        ):
            with self.subTest(label):
                code, output = verdict(listing, rc=rc)
                self.assertNotEqual(0, code, output)
                self.assertIn(self.MESSAGE, output)
                self.assertNotIn(ADDRESS, output)


def listed(rules: list[str]) -> str:
    return "".join(f"\t\t{rule}\n" for rule in rules)


LISTED_RULES = bridge_rules(loopback='"lo"', storage_port=9000, publisher_port=9100)
LISTED_BRIDGE_CHAIN = f"\tchain bridge_address {{\n\t\t{BRIDGE_HOOK}\n{listed(LISTED_RULES)}\t}}\n"
# nft leaves an empty line between two chains.
FULL = LOADED.removesuffix("}\n") + "\n" + LISTED_BRIDGE_CHAIN + "}\n"


def table_verdict(listing: str, *, rc: int = 0) -> tuple[int, str]:
    variables: dict[str, object] = {
        "pod_guard_full_listing": {"rc": rc, "stdout": listing},
        "k3s_cluster_cidr": POD_NETWORK,
        "compose_stack_tailscale_address": ADDRESS,
        "airbyte_bridge_address": BRIDGE,
        "airbyte_database_port": 5432,
        "airbyte_aistor_port": 9000,
        "airbyte_publisher_proxy_port": 9100,
    }
    result = run_task_file("pod_guard", "verify_bridge_loaded.yml", variables, verbose=True)
    return result.returncode, result.stdout + result.stderr


class LoadedTableCheckTest(unittest.TestCase):
    """The check after k3s: the whole table is the two chains and nothing else."""

    MESSAGE = "The pod guard is not loaded"

    def test_control_the_two_chains_pass(self) -> None:
        for label, listing in (("the name in quotes", FULL), ("the name bare", FULL.replace('"lo"', "lo")), ("no end of line", FULL.rstrip("\n"))):
            with self.subTest(label):
                code, output = table_verdict(listing)
                self.assertEqual(0, code, output)

    def test_any_other_table_is_refused_without_showing_the_tailscale_address(self) -> None:
        reply, database, storage, publisher, drop = (f"\t\t{rule}\n" for rule in LISTED_RULES)
        extra = f"\tchain other {{\n\t\ttype filter hook prerouting priority -160; policy accept;\n\t\tip saddr {POD_NETWORK} drop\n\t}}\n"
        for label, listing, rc in (
            ("no table", "", 1),
            ("a listing that failed", FULL, 1),
            ("no bridge chain", LOADED, 0),
            ("no Tailscale chain", f"table inet pod_guard {{\n{LISTED_BRIDGE_CHAIN}}}\n", 0),
            ("no reply rule", FULL.replace(reply, ""), 0),
            ("no database rule", FULL.replace(database, ""), 0),
            ("no object store rule", FULL.replace(storage, ""), 0),
            ("no publisher route rule", FULL.replace(publisher, ""), 0),
            ("another publisher route port", FULL.replace("dport 9100 ", "dport 91000 "), 0),
            ("every TCP port accepted for the publisher route", FULL.replace("tcp dport 9100 ", "meta l4proto tcp "), 0),
            ("the publisher route rule before the object store rule", FULL.replace(storage + publisher, publisher + storage), 0),
            ("another object store port", FULL.replace("dport 9000 ", "dport 90000 "), 0),
            ("every TCP port accepted for the object store", FULL.replace("tcp dport 9000 ", "meta l4proto tcp "), 0),
            ("the object store rule before the database rule", FULL.replace(database + storage, storage + database), 0),
            ("no drop", FULL.replace(drop, ""), 0),
            ("the drop first", FULL.replace(reply + database + storage + publisher + drop, drop + reply + database + storage + publisher), 0),
            ("an accept of everything first", FULL.replace(reply, f"\t\tip saddr {POD_NETWORK} accept\n{reply}"), 0),
            ("a rule after the drop", FULL.replace(drop, f"{drop}\t\tip saddr {POD_NETWORK} accept\n"), 0),
            ("a rule after the Tailscale drop", FULL.replace(f"{LISTED_DROP}\n", f"{LISTED_DROP}\n\t\tip saddr {POD_NETWORK} accept\n"), 0),
            ("an accept before the Tailscale drop", FULL.replace(f"\t\t{LISTED_DROP}\n", f"\t\taccept\n\t\t{LISTED_DROP}\n"), 0),
            ("a third chain after the two", FULL.removesuffix("}\n") + extra + "}\n", 0),
            ("a third chain before the two", FULL.replace("table inet pod_guard {\n", f"table inet pod_guard {{\n{extra}"), 0),
            ("a second table after it", FULL + LOADED, 0),
            ("another Tailscale address", FULL.replace(ADDRESS, "100.101.0.70"), 0),
            ("another bridge address", FULL.replace(f"daddr {BRIDGE} ", "daddr 10.42.0.10 "), 0),
            ("another pod network", FULL.replace(POD_NETWORK, "10.43.0.0/16"), 0),
            ("another database port", FULL.replace("dport 5432 ", "dport 54321 "), 0),
            ("every TCP port accepted", FULL.replace("tcp dport 5432 ", "meta l4proto tcp "), 0),
            ("UDP in place of TCP", FULL.replace("tcp dport", "udp dport"), 0),
            ("the original direction accepted", FULL.replace("ct direction reply", "ct direction original"), 0),
            ("the drop turned into an accept", FULL.replace(drop, drop.replace(" drop\n", " accept\n")), 0),
            ("a drop with no exemption of loopback", FULL.replace(drop, drop.replace('iif != "lo" ', "")), 0),
            ("a drop of one port only", FULL.replace(drop, drop.replace(" drop\n", " tcp dport 8001 drop\n")), 0),
            ("the bridge chain before connection tracking", FULL.replace("priority mangle", "priority raw"), 0),
            ("the bridge chain after address translation", FULL.replace("priority mangle", "priority filter"), 0),
            ("the bridge chain on another hook", FULL.replace(BRIDGE_HOOK, BRIDGE_HOOK.replace("prerouting", "forward")), 0),
            ("a policy of drop", FULL.replace(BRIDGE_HOOK, BRIDGE_HOOK.replace("policy accept", "policy drop")), 0),
            ("a Tailscale chain after address translation", FULL.replace("priority raw", "priority filter"), 0),
        ):
            with self.subTest(label):
                if rc == 0:
                    self.assertNotEqual(FULL, listing, "the case changes the listing")
                code, output = table_verdict(listing, rc=rc)
                self.assertNotEqual(0, code, output)
                self.assertIn(self.MESSAGE, output)
                self.assertNotIn(ADDRESS, output)


if __name__ == "__main__":
    unittest.main()

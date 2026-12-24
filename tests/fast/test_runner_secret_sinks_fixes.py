"""The secret sink runner's verdict, credential renewal, container reads and OpenBao checks after the first review of its registry form.

The runner stays untracked, so each test skips when it is not on this machine. The host, Docker, Ansible and AWS are stand-ins; the whole run goes through the
runner's ``main``, so its teardown, read-back and one save are the real ones.

Failure modes listed before the code:

1. A marker that the runner's scan finds during the teardown's own reads (the cleanup) does not fail the run, because the verdict on the commands and the
   markers is taken before the teardown. A marker found at any time fails the run, and no marker enters the saved evidence.
2. A credential file whose key ID is whole and whose expiry is not, a file with a field that the helper's form refuses, or a reply that is partial but holds
   a changed key ID, is taken for credentials. The write that shortens the expiry truncates the file when it is lost, and a stop after that write leaves the
   workload with credentials that expire in two minutes.
3. A container listing with a good row and a cut row leads to a read of containers; a selection that is empty sends a check to a container named ``none``;
   a reply of this computer's addresses that is no list of addresses passes the bind check with nothing probed.
4. OpenBao: a login that answers 200 with no token, an own path that reads as nothing, a renewal answer that is a text, a request that goes out with no token
   and a host list that leaves out a configured workload pass the workload check.
5. Listed after the fourth review, before the code: an ``ifconfig`` row whose dotted netmask is cut (``255.255.``) is read as whole; a staging write
   whose exit code may mean that it was stopped (a negative code, 126, 128 or above) drops the staging file from the record although it may remain; and the
   identity of the staging file is read through a link, or given for a file that is not a regular file.
"""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.process import run_command as launch
from scripts.project_config import ROOT
from tests.e2e import commit_guards, run_record
from tests.fast import run_minimal
from tests.fast.runner_import import ABSENT, import_runner, present

RUN_HEX = "0a1b2c3d"
MARKER = "synthetic-marker-value-1f2e3d4c"
WORKLOADS = {"workloads": [{"name": "bronze", "gid": 10001}]}


class WorkloadHost:
    """The live host for a whole host workload run: it lists one workload, answers each command through ``reply`` and keeps what was sent."""

    name = "live host"
    compose_directory = "/opt/platform/compose"
    secrets_directory = "/opt/platform/secrets"
    project = "surgical_risk"
    ports: dict[str, int] = {}
    stack: Any

    def __init__(self, reply: Callable[[list[str], str | None], tuple[int, str, str] | None] = lambda _args, _stdin: None) -> None:
        self.configuration = {"AWS_PROFILE": "no-such-profile", "ENVIRONMENT": "dev", "S3_BUCKET": "example-bucket"}
        self.custom = reply
        self.sent: list[list[str]] = []
        self.shortened: list[str] = []
        self.temporaries: list[Any] = []

    def capture(self, args: list[str], *, stdin: str | None = None, **_options: Any) -> tuple[int, str, str]:
        self.sent.append(list(args))
        answered = self.custom(args, stdin)
        if answered is not None:
            return answered
        if args[:3] == ["docker", "image", "inspect"]:
            return 0, "sha256:" + "e" * 64 + "\n", ""
        if args[:2] == ["cat", "/etc/workload_access/workloads.json"]:
            return 0, json.dumps(WORKLOADS), ""
        return 0, "", ""

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 60, marker_source: bool = False) -> tuple[int, str]:
        code, out = self.stack.execute("live host: command", args, stdin=stdin, timeout=timeout, marker_source=marker_source)
        return int(code), str(out)

    def ask(self, args: list[str], asks: tuple[str, ...], **_options: Any) -> tuple[int, str, tuple[bool, ...]]:
        code, out = self.run(args)
        return code, out, tuple(False for _ in asks)

    def read_text(self, path: str) -> str:
        return str(self.stack.read_secret(path))


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class WholeRunSupport(unittest.TestCase):
    """``main`` in the host workload mode, with the cases of the workloads replaced by the stand-ins of one test."""

    def run_workload_mode(
        self,
        host: WorkloadHost,
        *,
        aws: Callable[..., None] = lambda *_arguments: None,
        openbao: Callable[..., None] = lambda *_arguments: None,
    ) -> tuple[int, dict[str, Any], str]:
        runner: Any = import_runner("secret_sinks")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="secret_sinks_test_"))).resolve()
        (folder / "compose").symlink_to(ROOT / "compose", target_is_directory=True)
        runs = folder / "runs"
        patches: list[Any] = [
            mock.patch.object(runner, "ROOT", folder),
            mock.patch.object(run_record, "ROOT", folder),
            mock.patch.object(runner, "Remote", lambda: host),
            mock.patch.object(runner, "workload_storage_cases", aws),
            mock.patch.object(runner, "workload_openbao_cases", openbao),
            mock.patch.object(runner, "workload_grants", lambda: {"bronze": {"landing": ["read"]}}),
            mock.patch.object(runner, "metadata_cases"),
            mock.patch.object(runner, "start_ingestion_group"),
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _size=4: RUN_HEX)),
        ]
        if hasattr(runner, "recorded_state"):
            patches.append(mock.patch.object(runner, "recorded_state", lambda _root: ("no commit", "")))
        else:
            patches.append(mock.patch.object(commit_guards, "recorded_state", lambda _root: ("no commit", "")))
        with contextlib.ExitStack() as stack, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            for patch in patches:
                stack.enter_context(patch)
            # The operator's flag that names the renewal unit (``RENEW_FLAG``); without it the renewal case refuses (test_runner_secret_renewal).
            with mock.patch("sys.argv", ["secret_sinks", "host", "workload", "--renew-service=workload-credentials.service"]):
                code = int(runner.main())
        (record_path,) = runs.glob("*/record.json")
        (log_path,) = runs.glob("*/log.txt")
        return code, json.loads(record_path.read_text()), log_path.read_text()

    def verdict(self, record: dict[str, Any]) -> bool:
        (found,) = [item for item in record["observations"] if item["case"] == "no command failed and no marker found"]
        return bool(found["passed"])


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class WholeRun(WholeRunSupport):
    def test_a_marker_that_the_teardown_s_own_reads_find_fails_the_run_and_stays_out_of_the_evidence(self) -> None:
        def reply(args: list[str], _stdin: str | None) -> tuple[int, str, str] | None:
            # The engine's refusal of the cleanup's own inspect holds the marker.
            return (1, "", f"Error response from daemon: {MARKER}") if args[:3] == ["docker", "container", "inspect"] else None

        def aws(run: Any, *_arguments: Any) -> None:
            entry = run.registry.add("container", f"secret_sinks_{run.token}_1")
            run.registry.created(entry)

        def openbao(stack: Any, *_arguments: Any) -> None:
            stack.remember("secret ID of a tool", MARKER)

        host = WorkloadHost(reply)
        code, record, log = self.run_workload_mode(host, aws=aws, openbao=openbao)
        self.assertTrue(any(args[:3] == ["docker", "container", "inspect"] for args in host.sent), "the teardown read the container")
        self.assertFalse(self.verdict(record))
        self.assertNotEqual(0, code)
        self.assertNotIn(MARKER, json.dumps(record) + log)

    def test_a_run_whose_every_command_and_cleanup_read_is_silent_passes_the_verdict_once(self) -> None:
        def aws(run: Any, *_arguments: Any) -> None:
            entry = run.registry.add("container", f"secret_sinks_{run.token}_1")
            run.registry.created(entry)

        _, record, _ = self.run_workload_mode(WorkloadHost(), aws=aws)
        self.assertTrue(self.verdict(record))
        self.assertEqual(1, len([item for item in record["observations"] if item["case"] == "no command failed and no marker found"]))

    def test_a_cleanup_that_cannot_run_still_gives_the_verdict(self) -> None:
        def aws(run: Any, *_arguments: Any) -> None:
            run.registry.created(run.registry.add("container", f"secret_sinks_{run.token}_1"))

        def reply(args: list[str], _stdin: str | None) -> tuple[int, str, str] | None:
            return (1, "", "") if args[:2] == ["docker", "ps"] and "--filter" in args else None

        _, record, _ = self.run_workload_mode(WorkloadHost(reply), aws=aws)
        self.assertEqual(1, len([item for item in record["observations"] if item["case"] == "no command failed and no marker found"]))


class Recording:
    """A target that keeps every command that it is sent and answers each through ``reply``: the compose listing with ``listing``, any other with ``other``."""

    name = "stand-in"
    compose_directory = "compose"
    secrets_directory = "secrets"
    project = "stand-in"
    ports: dict[str, int] = {}
    stack: Any

    def __init__(self, listing: str, listing_code: int = 0, other: tuple[int, str, str] = (0, "", "")) -> None:
        self.listing = listing
        self.listing_code = listing_code
        self.other = other
        self.sent: list[list[str]] = []

    def capture(self, args: list[str], **_options: Any) -> tuple[int, str, str]:
        self.sent.append(list(args))
        if "ps" in args and "--format" in args and args[args.index("--format") + 1].startswith("{{.Service}}"):
            return self.listing_code, self.listing, ""
        return self.other

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 60, marker_source: bool = False) -> tuple[int, str]:
        code, out = self.stack.execute("stand-in: command", args, stdin=stdin, timeout=timeout, marker_source=marker_source)
        return int(code), str(out)

    def read_text(self, path: str) -> str:
        return str(self.stack.read_secret(path))


ONE, TWO = "a" * 64, "b" * 64


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class ContainerListings(unittest.TestCase):
    """A listing of the project's containers is whole or it is no answer: no row of it reaches a read of a container."""

    def stack(self, target: Recording) -> Any:
        runner: Any = import_runner("secret_sinks")
        record = run_minimal.MinimalRecord(feature="test", slug="secret_sinks", rerun="none", sources=(Path(str(runner.__file__)), Path(__file__)))
        stack = runner.Stack(target, record, [])
        stack.local_capture = target.capture
        return stack

    def reads_of_containers(self, target: Recording) -> list[list[str]]:
        return [args for args in target.sent if "inspect" in args or "exec" in args or "top" in args]

    def test_a_listing_with_one_good_row_and_one_cut_row_gives_no_row_at_all(self) -> None:
        for label, text in (
            ("a row cut after the service", f"postgres {ONE} running\nopenbao\n"),
            ("a row cut inside the ID", f"postgres {ONE} running\nopenbao {TWO[:20]}\n"),
            ("a row cut inside the state", f"postgres {ONE} running\nopenbao {TWO} runni\n"),
            ("a row of four words", f"postgres {ONE} running\nopenbao {TWO} running more\n"),
            ("a service name of another form", f"postgres {ONE} running\nopen;bao {TWO} running\n"),
            ("an ID of capital letters", f"postgres {ONE} running\nopenbao {TWO.upper()} running\n"),
        ):
            with self.subTest(listing=label):
                stack = self.stack(Recording(text))
                code, rows = stack.container_list()
                self.assertNotEqual(0, code)
                self.assertEqual([], rows)
                self.assertEqual({}, stack.containers())

    def test_the_listing_is_asked_for_untruncated_IDs(self) -> None:
        target = Recording(f"postgres {ONE} running\n")
        stack = self.stack(target)
        stack.container_list()
        (asked,) = [args for args in target.sent if "ps" in args and "--format" in args]
        self.assertIn("--no-trunc", asked)

    def test_a_whole_listing_gives_its_rows(self) -> None:
        stack = self.stack(Recording(f"postgres {ONE} running\nopenbao {TWO} exited\n\n"))
        code, rows = stack.container_list()
        self.assertEqual((0, [("postgres", ONE, "running"), ("openbao", TWO, "exited")]), (code, [tuple(row) for row in rows]))

    def test_a_cut_listing_sends_no_inspect_and_no_read_of_a_container_in_the_local_and_the_host_sweep(self) -> None:
        runner: Any = import_runner("secret_sinks")
        text = f"postgres {ONE} running\nopenbao\n"
        for label, collect in (("local", runner.collect_local), ("host", runner.collect_host)):
            with self.subTest(sweep=label):
                target = Recording(text)
                stack = self.stack(target)
                with mock.patch.object(runner, "time", SimpleNamespace(sleep=lambda _seconds: None, monotonic=time.monotonic)):
                    _, failed = collect(stack)
                self.assertEqual([], self.reads_of_containers(target))
                self.assertTrue(failed)

    def test_a_service_with_no_container_is_not_read_as_a_container_named_none(self) -> None:
        target = Recording("")
        stack = self.stack(target)
        self.assertEqual("unreadable", stack.health("postgres"))
        self.assertEqual([], [args for args in target.sent if "inspect" in args])

    def test_the_bind_case_fails_with_no_container_and_sends_no_inspect(self) -> None:
        runner: Any = import_runner("secret_sinks")
        sent: list[tuple[str, ...]] = []
        record = run_minimal.MinimalRecord(feature="test", slug="secret_sinks", rerun="none", sources=(Path(str(runner.__file__)), Path(__file__)))

        def docker(*arguments: str) -> tuple[int, str]:
            sent.append(arguments)
            return 0, json.dumps({"5432/tcp": [{"HostIp": "127.0.0.1", "HostPort": "58000"}]})

        stack = SimpleNamespace(
            record=record,
            execute=lambda *_a, **_o: (0, "inet 127.0.0.1/8\n"),
            execute_streams=lambda *_a, **_o: (0, IP_LOOPBACK, ""),
            containers=lambda: {},
            docker=docker,
            log=[],
        )
        with mock.patch.object(runner, "probe_port", lambda address, _port: address == "127.0.0.1"):
            runner.binds_case(stack, {"postgres": 58000})
        self.assertEqual([], sent)
        self.assertEqual([False], [item.passed for item in record.observations])


IP_LOOPBACK = "1: lo    inet 127.0.0.1/8 scope host lo\\       valid_lft forever preferred_lft forever\n"
IP_ETHERNET = "2: en0    inet 10.0.0.5/24 brd 10.0.0.255 scope global en0\\       valid_lft forever preferred_lft forever\n"
IFCONFIG_LOOPBACK = "lo0: flags=8049<UP,LOOPBACK,RUNNING,MULTICAST> mtu 16384\n\tinet 127.0.0.1 netmask 0xff000000\n\tinet6 ::1 prefixlen 128\n"
IFCONFIG_ETHERNET = "en0: flags=8863<UP,BROADCAST,SMART,RUNNING,SIMPLEX,MULTICAST> mtu 1500\n\tinet 10.0.0.5 netmask 0xffffff00 broadcast 10.0.0.255\n"


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class AddressesOfThisComputer(unittest.TestCase):
    """The reply of this computer's address commands is a list of addresses, which holds at least the loopback one, or it is no answer."""

    def addresses(self, replies: list[tuple[int, str]]) -> list[str] | None:
        runner: Any = import_runner("secret_sinks")
        queue = list(replies)
        stack = SimpleNamespace(execute=lambda *_a, **_o: queue.pop(0), execute_streams=lambda *_a, **_o: (*queue.pop(0), ""))
        found: list[str] | None = runner.local_addresses(stack)
        return found

    def test_a_reply_with_no_address_or_with_a_row_that_is_not_whole_is_no_answer(self) -> None:
        for label, reply in (
            ("blank", ""),
            ("words", "an error of another form\n"),
            ("an address of five numbers", IP_LOOPBACK + "2: en0    inet 10.0.0.5.7/24 scope global en0\\\n"),
            ("an octet over 255", IP_LOOPBACK + "2: en0    inet 10.0.999.5/24 scope global en0\\\n"),
            ("an address cut short", IP_LOOPBACK + "2: en0    inet 10.0.\n"),
            ("a row cut inside the word inet", IP_LOOPBACK + "2: en0    ine"),
            ("a row cut right after inet", IP_LOOPBACK + "2: en0    inet"),
            ("a row cut right after inet and a space", IP_LOOPBACK + "2: en0    inet \n"),
            ("a row cut right after the slash", IP_LOOPBACK + "2: en0    inet 10.0.0.5/"),
            ("a row cut inside the prefix", IP_LOOPBACK + "2: en0    inet 10.0.0.5/2"),
            ("a row cut after the prefix", IP_LOOPBACK + "2: en0    inet 10.0.0.5/24"),
            ("a row cut before its scope", IP_LOOPBACK + "2: en0    inet 10.0.0.5/24 brd 10.0.0."),
            ("a prefix over 32", IP_LOOPBACK + "2: en0    inet 10.0.0.5/33 scope global en0\\\n"),
            ("a row that is no row", IP_LOOPBACK + "an error line\n"),
        ):
            with self.subTest(command="ip", reply=label):
                self.assertIsNone(self.addresses([(0, reply)] * 2))
        for label, reply in (
            ("a row cut after inet", IFCONFIG_LOOPBACK + "\tinet\n"),
            ("a row cut inside the word inet", IFCONFIG_LOOPBACK + "\tine"),
            ("a row cut inside the address", IFCONFIG_LOOPBACK + "\tinet 10.0.0.\n"),
            ("a row cut after the address", IFCONFIG_LOOPBACK + "\tinet 10.0.0.5\n"),
            ("a row cut after netmask", IFCONFIG_LOOPBACK + "\tinet 10.0.0.5 netmask\n"),
            ("a row cut inside the netmask", IFCONFIG_LOOPBACK + "\tinet 10.0.0.5 netmask 0xffffff\n"),
            ("a dotted netmask cut after two octets", IFCONFIG_LOOPBACK + "\tinet 10.0.0.5 netmask 255.255.\n"),
            ("a dotted netmask cut after three octets", IFCONFIG_LOOPBACK + "\tinet 10.0.0.5 netmask 255.255.255.\n"),
            ("a dotted netmask of three octets", IFCONFIG_LOOPBACK + "\tinet 10.0.0.5 netmask 255.255.255\n"),
            ("a dotted netmask of five octets", IFCONFIG_LOOPBACK + "\tinet 10.0.0.5 netmask 255.255.255.0.0\n"),
        ):
            with self.subTest(command="ifconfig", reply=label):
                self.assertIsNone(self.addresses([(1, ""), (0, reply)]))

    def test_the_next_command_answers_when_the_first_is_no_answer(self) -> None:
        self.assertEqual(["10.0.0.5"], self.addresses([(0, "garbage"), (0, IFCONFIG_LOOPBACK + IFCONFIG_ETHERNET)]))
        self.assertEqual(["10.0.0.5"], self.addresses([(0, IP_LOOPBACK + IP_ETHERNET)]))
        self.assertEqual([], self.addresses([(0, IP_LOOPBACK)]))
        self.assertEqual([], self.addresses([(1, ""), (0, IFCONFIG_LOOPBACK)]))
        dotted = "eth0: flags=4163<UP,BROADCAST,RUNNING,MULTICAST>  mtu 1500\n        inet 10.0.0.5  netmask 255.255.255.0  broadcast 10.0.0.255\n"
        self.assertEqual(["10.0.0.5"], self.addresses([(1, ""), (0, IFCONFIG_LOOPBACK + dotted)]))

    def test_no_other_address_is_probed_unless_the_listing_is_whole_and_a_failed_listing_fails_the_bind_case(self) -> None:
        runner: Any = import_runner("secret_sinks")
        for label, replies, passes, probed in (
            ("both commands fail", [(1, ""), (1, "")], False, ["127.0.0.1"]),
            ("the first fails and the second is cut", [(1, ""), (0, IFCONFIG_LOOPBACK + "\tinet 10.0.0.5 netmask 0xffffff\n")], False, ["127.0.0.1"]),
            ("the first is cut and the second fails", [(0, IP_LOOPBACK + "2: en0    inet 10.0.0."), (1, "")], False, ["127.0.0.1"]),
            ("a whole listing", [(0, IP_LOOPBACK + IP_ETHERNET)], True, ["127.0.0.1", "10.0.0.5"]),
        ):
            with self.subTest(listing=label):
                record = run_minimal.MinimalRecord(feature="test", slug="secret_sinks", rerun="none", sources=(Path(str(runner.__file__)), Path(__file__)))
                port = json.dumps({"5432/tcp": [{"HostIp": "127.0.0.1", "HostPort": "58000"}]})
                queue = list(replies)
                asked: list[str] = []
                stack = SimpleNamespace(
                    record=record,
                    execute=lambda *_a, replies_left=queue, **_o: replies_left.pop(0),
                    execute_streams=lambda *_a, replies_left=queue, **_o: (*replies_left.pop(0), ""),
                    containers=lambda: {"postgres": ONE},
                    docker=lambda *_a, answer=port: (0, answer),
                    log=[],
                )

                def probe(address: str, _port: int, seen: list[str] = asked) -> bool:
                    seen.append(address)
                    return address == "127.0.0.1"

                with mock.patch.object(runner, "probe_port", probe):
                    runner.binds_case(stack, {"postgres": 58000})
                self.assertEqual([passes], [item.passed for item in record.observations])
                self.assertEqual(probed, asked)

    def test_the_bind_case_fails_when_the_reply_holds_no_address(self) -> None:
        runner: Any = import_runner("secret_sinks")
        for reply, passes in (
            ((0, ""), False),
            ((0, "inet 999.0.0.1\n"), False),
            ((0, IP_LOOPBACK + "2: en0    inet 10.0.0.5/"), False),
            ((0, IP_LOOPBACK), True),
        ):
            with self.subTest(reply=reply):
                record = run_minimal.MinimalRecord(feature="test", slug="secret_sinks", rerun="none", sources=(Path(str(runner.__file__)), Path(__file__)))
                port = json.dumps({"5432/tcp": [{"HostIp": "127.0.0.1", "HostPort": "58000"}]})
                stack = SimpleNamespace(
                    record=record,
                    execute=lambda *_a, answer=reply, **_o: answer,
                    execute_streams=lambda *_a, answer=reply, **_o: (*answer, ""),
                    containers=lambda: {"postgres": ONE},
                    docker=lambda *_a, answer=port: (0, answer),
                    log=[],
                )
                with mock.patch.object(runner, "probe_port", lambda address, _port: address == "127.0.0.1"):
                    runner.binds_case(stack, {"postgres": 58000})
                self.assertEqual([passes], [item.passed for item in record.observations])


STORED = "synthetic-password-value"
ISSUED = "synthetic-secret-id-value"


def token_of(tool: str) -> str:
    return f"s.synthetic-{tool}-0123456789"


class OpenBaoTarget:
    """A target that serves OpenBao for two tools: ``replies`` answers a request by its method and path, and every request is kept with its headers."""

    name = "stand-in"
    compose_directory = "compose"
    secrets_directory = "secrets"
    project = "stand-in"
    ports: dict[str, int] = {}
    stack: Any

    def __init__(self, replies: dict[tuple[str, str], tuple[int, str]] | None = None) -> None:
        self.replies = replies or {}
        self.requests: list[tuple[str, str, dict[str, str]]] = []

    def capture(self, args: list[str], **_options: Any) -> tuple[int, str, str]:
        return 0, "", ""

    def read_text(self, path: str) -> str:
        return STORED + "\n" if path.endswith(".password") else ISSUED + "\n"

    def http(self, service: str, method: str, path: str, headers: dict[str, str], body: dict[str, Any] | None) -> tuple[int, str]:
        self.requests.append((method, path, dict(headers)))
        found = self.replies.get((method, path))
        if found is not None:
            return found
        if path == "/v1/auth/approle/login":
            return 200, json.dumps({"auth": {"client_token": token_of(str((body or {}).get("role_id")))}})
        if method == "GET" and path.endswith("/postgres"):
            owner = path.split("/")[-2]
            return (200, json.dumps({"data": {"data": {"password": STORED}}})) if f"-{owner}-" in headers.get("X-Vault-Token", "") else (403, "{}")
        if path == "/v1/auth/token/renew-self":
            return 200, json.dumps({"auth": {"renewable": True}})
        return 404, "{}"


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class OpenBaoOfAWorkload(unittest.TestCase):
    def checks(self, replies: dict[tuple[str, str], tuple[int, str]] | None = None) -> tuple[list[bool], OpenBaoTarget]:
        runner: Any = import_runner("secret_sinks")
        record = run_minimal.MinimalRecord(feature="test", slug="secret_sinks", rerun="none", sources=(Path(str(runner.__file__)), Path(__file__)))
        target = OpenBaoTarget(replies)
        stack = runner.Stack(target, record, [])
        runner.workload_openbao_cases(stack, record, ["a", "b"])
        return [item.passed for item in record.observations if item.case == "openbao access of a service"], target

    def test_the_expected_password_is_a_scan_marker_once_it_is_read_and_a_later_read_that_holds_it_fails_the_scan(self) -> None:
        runner: Any = import_runner("secret_sinks")
        record = run_minimal.MinimalRecord(feature="test", slug="secret_sinks", rerun="none", sources=(Path(str(runner.__file__)), Path(__file__)))
        target = OpenBaoTarget()
        stack = runner.Stack(target, record, [])
        runner.workload_openbao_cases(stack, record, ["a", "b"])
        self.assertIn(STORED, [marker.value for marker in stack.markers])
        self.assertEqual([], stack.leaks)
        with mock.patch.object(target, "capture", lambda *_args, **_options: (0, "", f"diagnostic of a cleanup read: {STORED}")):
            stack.execute("stand-in: cleanup read", ["docker", "ps"])
        self.assertTrue(stack.leaks)
        self.assertNotIn(STORED, json.dumps([item.observed for item in record.observations]) + "\n".join(stack.log))

    def test_a_password_on_standard_error_before_the_workload_learns_it_fails_the_final_check_and_stays_out_of_the_record(self) -> None:
        runner: Any = import_runner("secret_sinks")
        record = run_minimal.MinimalRecord(feature="test", slug="secret_sinks", rerun="none", sources=(Path(str(runner.__file__)), Path(__file__)))
        target = OpenBaoTarget()
        stack = runner.Stack(target, record, [])
        with mock.patch.object(target, "capture", lambda *_args, **_options: (0, "", f"diagnostic of an earlier read: {STORED}")):
            stack.execute("stand-in: early read", ["docker", "ps"])
        self.assertEqual([], stack.leaks, "the password was not known yet")
        runner.workload_openbao_cases(stack, record, ["a", "b"])
        runner.finish(stack)
        (verdict,) = [item for item in record.observations if item.case == "no command failed and no marker found"]
        self.assertFalse(verdict.passed)
        self.assertNotIn(STORED, json.dumps([item.observed for item in record.observations]) + "\n".join(stack.log) + "\n".join(stack.leaks))

    def test_a_whole_set_of_answers_passes_and_every_request_but_the_login_carries_a_token(self) -> None:
        passed, target = self.checks()
        self.assertEqual([True, True], passed)
        self.assertTrue(all(headers.get("X-Vault-Token") for _, path, headers in target.requests if path != "/v1/auth/approle/login"))

    def test_a_login_that_answers_200_with_no_token_fails_and_no_request_goes_out_without_one(self) -> None:
        for label, reply in (
            ("no auth", "{}"),
            ("no token", json.dumps({"auth": {}})),
            ("a blank token", json.dumps({"auth": {"client_token": ""}})),
            ("a token with spaces", json.dumps({"auth": {"client_token": "s. x y"}})),
            ("a token with a space that the service paths accept", json.dumps({"auth": {"client_token": "s.synthetic-a- 0123456789"}})),
            ("a token that is no text", json.dumps({"auth": {"client_token": 7}})),
        ):
            with self.subTest(login=label):
                passed, target = self.checks({("POST", "/v1/auth/approle/login"): (200, reply)})
                self.assertEqual([False, False], passed)
                self.assertEqual([], [path for _, path, headers in target.requests if path != "/v1/auth/approle/login" and not headers.get("X-Vault-Token")])

    def test_an_own_path_that_reads_as_nothing_or_as_another_secret_fails(self) -> None:
        for label, reply in (
            ("an empty body", "{}"),
            ("an empty data object", json.dumps({"data": {"data": {}}})),
            ("a blank password", json.dumps({"data": {"data": {"password": ""}}})),
            ("another password", json.dumps({"data": {"data": {"password": "another-password-value"}}})),
            ("a password that is no text", json.dumps({"data": {"data": {"password": 7}}})),
        ):
            with self.subTest(read=label):
                passed, _ = self.checks({("GET", "/v1/secret/data/services/a/postgres"): (200, reply)})
                self.assertFalse(passed[0])

    def test_a_renewal_that_does_not_say_true_as_a_boolean_fails(self) -> None:
        for label, reply in (
            ("a text false", json.dumps({"auth": {"renewable": "false"}})),
            ("a text true", json.dumps({"auth": {"renewable": "true"}})),
            ("false", json.dumps({"auth": {"renewable": False}})),
            ("a number", json.dumps({"auth": {"renewable": 1}})),
            ("nothing", json.dumps({"auth": {}})),
        ):
            with self.subTest(renewable=label):
                passed, _ = self.checks({("POST", "/v1/auth/token/renew-self"): (200, reply)})
                self.assertEqual([False, False], passed)


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class ConfiguredWorkloads(unittest.TestCase):
    GRANTS = {"bronze": {"landing": ["read"]}, "silver": {"warehouse": ["read"]}}

    def test_a_list_that_leaves_a_configured_workload_out_or_names_one_twice_is_no_list(self) -> None:
        runner: Any = import_runner("secret_sinks")
        bronze, silver = {"name": "bronze", "gid": 10001}, {"name": "silver", "gid": 10002}
        self.assertEqual([bronze, silver], runner.known_workloads([bronze, silver], self.GRANTS))
        for label, listed in (
            ("one left out", [bronze]),
            ("the other left out", [silver]),
            ("one twice", [bronze, bronze]),
            ("one twice and one left out", [bronze, bronze, silver]),
        ):
            with self.subTest(listed=label):
                self.assertEqual([], runner.known_workloads(listed, self.GRANTS))


ISSUER = "127.0.0.1:9000"


def credentials(key: str = "stand-in-old", expiration: str = "2000-01-01T00:00:00Z", **changes: Any) -> str:
    """A credential file as the helper writes it, with the changes of a test."""
    session = {"AccessKeyId": key, "SecretAccessKey": "stand-in-secret", "SessionToken": "stand-in-token", "Expiration": expiration}
    document = {"Version": 1, **session, "Issuer": ISSUER, "Workload": "bronze", **changes}
    return json.dumps({name: value for name, value in document.items() if value is not None})


RENEWED = credentials("stand-in-new", "2999-01-01T00:00:00Z")
REMOTE_CREDENTIALS = "/run/workload_access/bronze/credentials.json"


class CredentialHost(WorkloadHost):
    """The host with one credential file. The write of the renewal runs its own script in a real shell, on a file of this computer; the helper's start gives
    ``renewed`` as the new file, or raises on its first call when ``stop_at_start`` says that a stop arrived there."""

    def __init__(
        self,
        held: str,
        folder: Path,
        *,
        renewed: str = RENEWED,
        lose_write: bool = False,
        cut_write: bool = False,
        tamper_write: bool = False,
        cut_reply: bool = False,
        lose_reply: bool = False,
        stopped_code: int | None = None,
        plant_at_cut_name: bool = False,
        beside: str | None = None,
        beside_name: str = "credentials.json.renewal",
        stop_at_start: bool = False,
        restore_works: bool = True,
        restore_silent: bool = False,
    ) -> None:
        super().__init__()
        # The case runs as with the operator's flag that names the unit (``RENEW_FLAG``); its refusal without the flag is tested in
        # test_runner_secret_renewal.
        self.renew_service = "workload-credentials.service"
        self.file = folder / "credentials.json"
        self.file.write_text(held)
        self.renewed = renewed
        self.lose_write = lose_write
        self.cut_write = cut_write
        self.tamper_write = tamper_write
        self.cut_reply = cut_reply
        self.lose_reply = lose_reply
        # The exit code of a staging write that was stopped after the file was made: its reply is lost and the file stays.
        self.stopped_code = 255 if lose_reply else stopped_code
        self.plant_at_cut_name = plant_at_cut_name
        self.planted: Path | None = None
        self.at_start: str | None = None
        if beside is not None:
            self.file.with_name(beside_name).write_text(beside)
        self.stop_at_start = stop_at_start
        self.restore_works = restore_works
        self.restore_silent = restore_silent
        self.written: list[str] = []
        self.starts = 0

    def capture(self, args: list[str], *, stdin: str | None = None, **_options: Any) -> tuple[int, str, str]:
        shell = args[:2] == ["sh", "-c"] and len(args) >= 5 and args[3] == "sh"
        if shell or args[:2] == ["python3", "-c"]:
            self.sent.append(list(args))
            words = [word.replace(REMOTE_CREDENTIALS, str(self.file)) for word in args[4 if shell else 3 :]]
            sent = None
            if stdin is not None:
                self.written.append(stdin)
                sent = "" if self.lose_write else stdin[: len(stdin) // 2] if self.cut_write else stdin
                sent = sent.replace('"Version": 1', '"Version": true') if self.tamper_write else sent
            program, flags = ("sh", ["-c", args[2], "sh"]) if shell else ("python3", ["-c", args[2]])
            done = launch(program, [*flags, *words], input_text=sent, timeout=30)
            answer = done.stdout.replace(str(self.file), REMOTE_CREDENTIALS)
            if self.cut_reply and answer.strip():
                answer = answer.strip()[:-1]
            if self.plant_at_cut_name and shell and stdin is not None:
                # Another file of the host, named as the staging path with its last character cut off.
                self.planted = Path((answer.strip() if answer.strip().startswith("/") else args[4])[:-1].replace(REMOTE_CREDENTIALS, str(self.file)))
                self.planted.write_text("a file of someone else")
            if self.stopped_code is not None and shell and stdin is not None:
                return self.stopped_code, "", ""
            return done.returncode, answer, ""
        if args[:2] == ["systemctl", "start"]:
            self.sent.append(list(args))
            self.starts += 1
            self.at_start = self.at_start if self.starts > 1 else self.file.read_text()
            if self.stop_at_start and self.starts == 1:
                raise KeyboardInterrupt
            if self.starts == 1 or self.restore_works:
                self.file.write_text(self.renewed)
            return (0 if self.starts == 1 or self.restore_works or self.restore_silent else 1), "", ""
        return super().capture(args, stdin=stdin, **_options)

    def read_text(self, path: str) -> str:
        if path.startswith(REMOTE_CREDENTIALS):
            return Path(path.replace(REMOTE_CREDENTIALS, str(self.file))).read_text()
        return super().read_text(path)


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class CredentialRenewal(unittest.TestCase):
    """The renewal case against one credential file: the helper's form for both documents, one rename for the write, no write over what is not read."""

    def renewal(self, held: str, **options: Any) -> tuple[CredentialHost, bool]:
        runner: Any = import_runner("secret_sinks")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="secret_sinks_test_"))).resolve()
        host = CredentialHost(held, folder, **options)
        record = run_minimal.MinimalRecord(feature="test", slug="secret_sinks", rerun="none", sources=(Path(str(runner.__file__)), Path(__file__)))
        runner.Stack(host, record, [])
        runner.renewal_case(record, host, "bronze")
        (found,) = [item for item in record.observations if item.case == runner.RENEWAL_CASE]
        return host, found.passed

    def test_a_whole_file_is_renewed_by_one_rename_and_leaves_no_temporary_file(self) -> None:
        host, passed = self.renewal(credentials())
        self.assertTrue(passed)
        self.assertEqual(RENEWED, host.file.read_text())
        self.assertEqual([], [item.name for item in host.file.parent.iterdir() if item.name != "credentials.json"])
        self.assertEqual([], host.shortened)

    def test_a_file_that_is_no_whole_document_of_the_helpers_form_is_never_written_over(self) -> None:
        for label, held in (
            ("a key ID and an invalid expiry", credentials(Expiration="tomorrow")),
            ("an expiry that is no real day", credentials(Expiration="2026-13-45T00:00:00Z")),
            ("no session token", credentials(SessionToken=None)),
            ("no secret key", credentials(SecretAccessKey=None)),
            ("no version", credentials(Version=None)),
            ("another version", credentials(Version=2)),
            ("a version that is a text", credentials(Version="1")),
            ("a key ID of another form", credentials(key="a key ID with spaces")),
            ("a blank secret key", credentials(SecretAccessKey="")),
            ("a field that the helper does not write", credentials(Extra="x")),
            ("no issuer", credentials(Issuer=None)),
            ("no workload", credentials(Workload=None)),
            ("no binding, as the earlier AWS helper wrote it", credentials(Issuer=None, Workload=None)),
            ("the session of another issuer", credentials(Issuer="sts.amazonaws.com:443")),
            ("the session of another workload", credentials(Workload="silver")),
            ("an issuer that is no text", credentials(Issuer=9000)),
            ("not JSON", "cat: input/output error"),
            ("blank", ""),
        ):
            with self.subTest(file=label):
                host, passed = self.renewal(held)
                self.assertFalse(passed)
                self.assertEqual(([], held), (host.written, host.file.read_text()))
                self.assertEqual([], [args for args in host.sent if args[:2] == ["systemctl", "start"]])
                self.assertEqual([], host.shortened)

    def test_the_document_that_the_deployed_helper_writes_is_the_one_that_the_run_accepts(self) -> None:
        """The helper's own writer makes the document, with the address that the role's own configuration gives it."""
        runner: Any = import_runner("secret_sinks")
        helper = runner.credential_helper()
        session = {name: json.loads(credentials())[name] for name in ("Version", *helper.CREDENTIAL_FIELDS)}
        written: list[dict[str, Any]] = []
        with mock.patch.object(helper, "write_group_file", lambda *arguments: written.append(arguments[3])):
            helper.write_credentials("bronze", 10001, session, {"endpoint": runner.workload_issuer()})
        self.assertEqual([json.loads(credentials())], written)
        self.assertEqual((True, False), (runner.whole_credentials(written[0], "bronze"), runner.whole_credentials(written[0], "silver")))

    def test_a_document_that_is_cut_never_replaces_the_valid_file_and_the_helper_is_not_started(self) -> None:
        host, passed = self.renewal(credentials(), cut_write=True)
        self.assertFalse(passed)
        self.assertEqual(credentials(), host.file.read_text())
        self.assertEqual(0, host.starts)
        self.assertEqual([], [item.name for item in host.file.parent.iterdir() if item.name != "credentials.json"])

    def test_a_file_that_is_there_beside_the_credential_file_is_neither_overwritten_nor_removed(self) -> None:
        host, passed = self.renewal(credentials(), beside="a file of someone else")
        self.assertTrue(passed)
        self.assertEqual("a file of someone else", host.file.with_name("credentials.json.renewal").read_text())

    def test_the_staging_name_is_made_for_each_write_and_holds_nothing_that_was_there(self) -> None:
        names: list[str] = []
        for _ in range(2):
            host, _ = self.renewal(credentials(), stop_at_start=False)
            names += [word for args in host.sent for word in args if word.startswith("/run/") and ".renewal." in word]
        self.assertTrue(names)
        self.assertTrue(all(name.startswith(REMOTE_CREDENTIALS + ".renewal.") and len(name.rsplit(".", 1)[1]) == 16 for name in names))

    def test_a_reply_with_a_changed_key_and_only_five_minutes_left_fails_the_case_whatever_the_teardown_does(self) -> None:
        soon = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 300))
        host, passed = self.renewal(credentials(), renewed=credentials("stand-in-new", soon))
        self.assertFalse(passed)
        self.assertEqual(["bronze"], host.shortened)

    def test_the_teardown_removes_a_staging_file_that_a_stop_left_by_its_exact_path_and_identity(self) -> None:
        runner: Any = import_runner("secret_sinks")
        host, _ = self.renewal(credentials())
        left = host.file.with_name("credentials.json.renewal.0123456789abcdef")
        left.write_text(credentials())
        found = left.stat()
        host.temporaries.append(runner.Staging(REMOTE_CREDENTIALS + ".renewal.0123456789abcdef", f"{found.st_dev}:{found.st_ino}"))
        done = SimpleNamespace(check=lambda _step, action: action())
        runner.restore_credentials(done, host)
        self.assertFalse(left.exists())
        self.assertEqual([], host.temporaries)

    def test_a_staging_file_whose_identity_is_another_is_never_removed_and_the_step_fails(self) -> None:
        runner: Any = import_runner("secret_sinks")
        host, _ = self.renewal(credentials())
        theirs = host.file.with_name("credentials.json.renewal.0123456789abcdef")
        theirs.write_text("a file of someone else")
        host.temporaries.append(runner.Staging(REMOTE_CREDENTIALS + ".renewal.0123456789abcdef", "1:1"))
        results: list[object] = []
        runner.restore_credentials(SimpleNamespace(check=lambda _step, action: results.append(action())), host)
        self.assertEqual([False], results)
        self.assertEqual("a file of someone else", theirs.read_text())

    def test_a_reply_that_is_cut_never_names_a_file_for_the_run_to_remove(self) -> None:
        runner: Any = import_runner("secret_sinks")
        host, passed = self.renewal(credentials(), cut_reply=True, plant_at_cut_name=True)
        self.assertFalse(passed)
        planted = host.planted or Path("not planted")
        self.assertEqual("a file of someone else", planted.read_text())
        results: list[object] = []
        runner.restore_credentials(SimpleNamespace(check=lambda _step, action: results.append(action())), host)
        self.assertEqual("a file of someone else", planted.read_text())

    def test_a_document_whose_version_reads_true_is_not_the_document_that_was_sent_and_never_replaces_the_file(self) -> None:
        host, passed = self.renewal(credentials(), tamper_write=True)
        self.assertFalse(passed)
        self.assertEqual(credentials(), host.file.read_text())
        self.assertEqual(0, host.starts)
        self.assertEqual([], [item.name for item in host.file.parent.iterdir() if item.name != "credentials.json"])

    def test_a_staging_reply_that_is_lost_leaves_the_name_on_record_and_the_teardown_step_fails_without_removing_it(self) -> None:
        runner: Any = import_runner("secret_sinks")
        host, passed = self.renewal(credentials(), lose_reply=True)
        self.assertFalse(passed)
        (staging,) = host.temporaries
        self.assertIsNone(staging.identity)
        made = [item for item in host.file.parent.iterdir() if item.name != "credentials.json"]
        self.assertEqual(1, len(made))
        results: list[object] = []
        runner.restore_credentials(SimpleNamespace(check=lambda _step, action: results.append(action())), host)
        self.assertEqual([False], results)
        self.assertTrue(made[0].exists(), "a file that the run cannot prove its own is not removed")
        self.assertEqual([staging], host.temporaries)

    def test_a_staging_write_whose_exit_may_mean_a_stop_keeps_the_name_on_record_and_the_teardown_step_fails_without_removing_it(self) -> None:
        runner: Any = import_runner("secret_sinks")
        for code in (-15, -9, -2, 126, 128, 130, 137, 143, 254):
            with self.subTest(code=code):
                host, passed = self.renewal(credentials(), stopped_code=code)
                self.assertFalse(passed)
                (staging,) = host.temporaries
                self.assertIsNone(staging.identity)
                made = [item for item in host.file.parent.iterdir() if item.name != "credentials.json"]
                self.assertEqual(1, len(made))
                results: list[object] = []
                runner.restore_credentials(SimpleNamespace(check=lambda _step, action, seen=results: seen.append(action())), host)
                self.assertEqual([False], results)
                self.assertTrue(made[0].exists(), "a file that the run cannot prove its own is not removed")
                self.assertEqual([staging], host.temporaries)

    def test_a_staging_write_that_ended_by_its_own_failure_leaves_nothing_on_record(self) -> None:
        for code in (1, 2, 3):
            with self.subTest(code=code):
                host, passed = self.renewal(credentials(), stopped_code=code)
                self.assertFalse(passed)
                self.assertEqual([], host.temporaries)

    def test_the_identity_of_the_staging_file_is_its_own_and_only_a_regular_file_has_one(self) -> None:
        runner: Any = import_runner("secret_sinks")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="secret_sinks_test_"))).resolve()
        regular = folder / "credentials.json.renewal.0123456789abcdef"
        regular.write_text(credentials())
        found = regular.lstat()
        done = launch("python3", ["-c", runner.IDENTITY_PRINT, str(regular)], timeout=30)
        self.assertEqual((0, f"{found.st_dev}:{found.st_ino}"), (done.returncode, done.stdout.strip()), "control: a regular file")
        link = folder / "credentials.json.renewal.fedcba9876543210"
        link.symlink_to(regular)
        inner = folder / "a-folder"
        inner.mkdir()
        for label, path in (("a link to a regular file", link), ("a folder", inner)):
            with self.subTest(path=label):
                done = launch("python3", ["-c", runner.IDENTITY_PRINT, str(path)], timeout=30)
                self.assertNotEqual(0, done.returncode)
                self.assertEqual("", done.stdout)

    def test_a_name_that_is_taken_is_never_overwritten_and_nothing_is_recorded_for_it(self) -> None:
        runner: Any = import_runner("secret_sinks")
        taken = "0123456789abcdef"
        with mock.patch.object(runner.secrets, "token_hex", return_value=taken):
            host, passed = self.renewal(credentials(), beside="a file of someone else", beside_name=f"credentials.json.renewal.{taken}")
        self.assertFalse(passed)
        self.assertEqual("a file of someone else", host.file.with_name(f"credentials.json.renewal.{taken}").read_text())
        self.assertEqual(credentials(), host.file.read_text())
        self.assertEqual([], host.temporaries)

    def test_a_write_that_is_lost_leaves_the_credential_file_as_it_was_and_fails_the_case(self) -> None:
        host, passed = self.renewal(credentials(), lose_write=True)
        self.assertFalse(passed)
        self.assertEqual(credentials(), host.file.read_text())
        self.assertEqual([], [item.name for item in host.file.parent.iterdir() if item.name != "credentials.json"])

    def test_a_reply_that_is_partial_or_that_holds_the_same_key_fails_even_with_a_changed_key_id(self) -> None:
        for label, reply in (
            ("a key ID and an expiry only", json.dumps({"AccessKeyId": "stand-in-new", "Expiration": "2999-01-01T00:00:00Z"})),
            ("an invalid expiry", credentials("stand-in-new", "later")),
            ("no session token", credentials("stand-in-new", "2999-01-01T00:00:00Z", SessionToken=None)),
            ("the same key ID", credentials("stand-in-old", "2999-01-01T00:00:00Z")),
            ("an expiry that did not move", credentials("stand-in-new", "2000-01-01T00:00:00Z")),
            ("the session of another workload", credentials("stand-in-new", "2999-01-01T00:00:00Z", Workload="silver")),
            ("the session of another issuer", credentials("stand-in-new", "2999-01-01T00:00:00Z", Issuer="127.0.0.1:9001")),
        ):
            with self.subTest(reply=label):
                _, passed = self.renewal(credentials(), renewed=reply)
                self.assertFalse(passed)


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class StopAfterTheExpiryWasShortened(WholeRunSupport):
    """A stop after the write that makes the expiry short has the teardown run the helper again, as a journaled step that is part of the verdict."""

    def whole_run(self, **options: Any) -> tuple[CredentialHost, int, dict[str, Any]]:
        runner: Any = import_runner("secret_sinks")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="secret_sinks_test_"))).resolve()
        host = CredentialHost(credentials(), folder, **options)

        def aws(run: Any, target: Any, *_arguments: Any) -> None:
            runner.renewal_case(run.record, target, "bronze")

        code, record, _ = self.run_workload_mode(host, aws=aws)
        return host, code, record

    def restore(self, record: dict[str, Any]) -> list[bool]:
        runner: Any = import_runner("secret_sinks")
        return [item["passed"] for item in record["observations"] if item["case"] == runner.RENEWAL_RESTORE_STEP]

    def test_a_stop_at_the_helper_s_start_has_the_teardown_renew_the_file_and_the_step_holds(self) -> None:
        host, code, record = self.whole_run(stop_at_start=True)
        self.assertEqual(2, host.starts)
        self.assertEqual(RENEWED, host.file.read_text())
        self.assertEqual([True], self.restore(record))
        self.assertNotEqual(0, code)

    def test_a_teardown_whose_helper_does_not_renew_the_file_fails_the_run(self) -> None:
        host, code, record = self.whole_run(stop_at_start=True, restore_works=False)
        self.assertEqual([False], self.restore(record))
        self.assertNotEqual(0, code)
        self.assertNotEqual(RENEWED, host.file.read_text())

    def test_a_helper_that_exits_0_and_leaves_the_file_short_fails_the_run(self) -> None:
        host, code, record = self.whole_run(stop_at_start=True, restore_works=False, restore_silent=True)
        self.assertEqual([False], self.restore(record))
        self.assertNotEqual(0, code)
        self.assertNotEqual(RENEWED, host.file.read_text())

    def test_a_helper_that_leaves_the_session_of_another_workload_fails_the_teardown_step(self) -> None:
        _, code, record = self.whole_run(stop_at_start=True, renewed=credentials("stand-in-new", "2999-01-01T00:00:00Z", Workload="silver"))
        self.assertEqual([False], self.restore(record))
        self.assertNotEqual(0, code)

    def test_a_renewal_that_was_seen_to_work_adds_no_teardown_step(self) -> None:
        host, code, record = self.whole_run()
        self.assertEqual(1, host.starts)
        self.assertEqual([], self.restore(record))
        self.assertEqual(0, code)


if __name__ == "__main__":
    unittest.main()

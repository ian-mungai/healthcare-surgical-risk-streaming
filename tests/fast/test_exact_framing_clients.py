"""Every client of the project's own services takes a reply only when it is whole (``scripts/exact_framing.py``).

Each test gives one client a canned reply on a stand-in socket, or the standard output that curl would print for it, and no port is opened. A whole reply with a
length is the control: it must give the client's normal answer, so a refusal of the other replies comes from their form alone.

Failure modes covered here:

- A reply with no framing, such as a 409 or a 200 that a closed connection cuts, is read to the end of the stream and taken as the answer.
- A reply that is cut before the blank line that ends its headers is taken as the answer.
- Chunks that end before the blank line after the last one, or two ``Content-Length`` headers, are taken as the answer.
- A body over the client's cap is cut at the cap, or read whole, and taken as the answer.
- curl prints a header block that is cut, that holds two lengths or a length together with chunks, exits 0, and the client takes its output as the answer.
"""

from __future__ import annotations

import contextlib
import http.client
import importlib.util
import io
import json
import shutil
import sys
import tempfile
import time
import unittest
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from subprocess import CompletedProcess
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from replay.service import registry
from scripts import exact_framing
from scripts.infra import aistor_licence, external_intake, storage
from scripts.ingestion import airbyte_api
from scripts.project_config import ROOT
from scripts.stack import groups_k3s, nessie, tags, trino
from scripts.stack.groups import GroupError
from tests.fast import host_target, proven_gate
from tests.fast.ansible_paths import SHARED_MODULE_UTILS, shared_module
from tests.fast.framing_wire import (
    Wire,
    chunked,
    close_delimited,
    curl_asked,
    curl_like,
    curl_not_whole,
    curl_run_command,
    cut_headers,
    declared,
    head,
    not_whole,
    over_cap,
    over_cap_with_line_ends,
    stood_connections,
    with_trailer,
)
from tests.fast.gate_stand_in import bare
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import import_runner
from tests.fast.test_runner_failed_reads import only, record

ROLES = ROOT / "ansible" / "roles"
NESSIE_URL = "http://127.0.0.1:19120/api/v2"


def load_file(path: Path, name: str) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(name)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def load_ansible(path: Path, name: str) -> Any:
    """A module or a script of a role, with the shared module utilities importable as Ansible makes them."""
    for shared in ("exact_framing", "secret_files", "external_secrets", "openbao_client"):
        shared_module(shared)
    return load_file(path, name)


@dataclass(frozen=True)
class Outcome:
    value: Any = None
    error: Exception | None = None


def attempt(call: Callable[[], Any]) -> Outcome:
    try:
        return Outcome(value=call())
    except Exception as error:
        return Outcome(error=error)


def described(outcome: Outcome) -> str:
    """What came back, short: a reply of megabytes never enters a failure message."""
    return f"error {type(outcome.error).__name__}: {str(outcome.error)[:200]}" if outcome.error else f"value {repr(outcome.value)[:200]}"


def gives(expected: Any) -> Callable[[Outcome], bool]:
    """Whether a client gave ``expected`` with no error."""
    return lambda got: got.error is None and got.value == expected


class FramingCase(unittest.TestCase):
    def assert_framing(
        self,
        drive: Callable[[bytes], Outcome],
        status: int,
        body: bytes,
        answered: Callable[[Outcome], bool],
        refused: Callable[[Outcome], bool],
        *,
        cap: int | None = None,
        curl: bool = False,
        padding: bytes = b'{"a":"',
    ) -> None:
        control = drive(declared(status, body))
        self.assertTrue(answered(control), f"the control with a length did not give the client's answer: {described(control)}")
        if curl:
            for name, whole in (("chunks", chunked(status, body)), ("chunks and a trailer", with_trailer(status, body))):
                with self.subTest(status=status, control=name):
                    found = drive(whole)
                    self.assertTrue(answered(found), f"the control with {name} did not give the client's answer: {described(found)}")
        replies = curl_not_whole(status, body) if curl else not_whole(status, body)
        replies["over the cap"] = over_cap(status, exact_framing.DEFAULT_BODY_LIMIT_BYTES if cap is None else cap, padding)
        if curl and cap is None:
            replies["over the cap, made of line ends"] = over_cap_with_line_ends(status, exact_framing.DEFAULT_BODY_LIMIT_BYTES)
        for name, reply in replies.items():
            with self.subTest(status=status, reply=name):
                found = drive(reply)
                self.assertTrue(refused(found), f"the reply stood or failed for another reason: {described(found)}")


def stood(call: Callable[[], Any], *, also: tuple[type, ...] = ()) -> Callable[[bytes], Outcome]:
    def drive(reply: bytes) -> Outcome:
        with stood_connections(reply, also=also):
            return attempt(call)

    return drive


def error_says(outcome: Outcome, kind: type[Exception], *texts: str) -> bool:
    return isinstance(outcome.error, kind) and any(text in str(outcome.error) for text in texts)


class RegistryRules(FramingCase):
    def test_the_registry_step_of_the_stack_role(self) -> None:
        module = load_ansible(ROLES / "compose_stack" / "library" / "registry_rules.py", "registry_rules_framing")
        client = module.Registry("127.0.0.1", 8080)
        for status, found in ((200, (200, {"config": "BACKWARD"})), (409, (409, None))):
            self.assert_framing(
                stood(lambda: client.request("GET", "/apis/registry/v3/admin/rules/COMPATIBILITY", None)),
                status,
                b'{"config":"BACKWARD"}',
                gives(found),
                lambda got: error_says(got, module.RuleError, "gave no usable answer"),
            )


class RegistryRuleReads(unittest.TestCase):
    def test_a_rule_document_that_names_a_key_twice_is_no_answer(self) -> None:
        module = load_ansible(ROLES / "compose_stack" / "library" / "registry_rules.py", "registry_rules_repeats")
        client = module.Registry("127.0.0.1", 8080)
        with stood_connections(declared(200, b'{"config":"NONE","config":"BACKWARD"}')), self.assertRaises(module.RuleError):
            client.request("GET", "/apis/registry/v3/admin/rules/COMPATIBILITY", None)

    def test_a_status_that_is_no_200_is_no_rule_read_and_no_group_read(self) -> None:
        module = load_ansible(ROLES / "compose_stack" / "library" / "registry_rules.py", "registry_rules_statuses")
        client = module.Registry("127.0.0.1", 8080)
        rules = module.parse_rules("global COMPATIBILITY BACKWARD\ngroup e2e_format_group COMPATIBILITY BACKWARD\n")
        for status in (201, 202, 203, 205, 206, 301, 302, 307):
            with self.subTest(status=status, call="rule"), stood_connections(declared(status, b'{"config":"BACKWARD"}')), self.assertRaises(module.RuleError):
                client.setting("/apis/registry/v3/admin/rules/COMPATIBILITY")
            replies = (declared(200, b'{"config":"BACKWARD"}'), declared(status, b"{}"))
            with self.subTest(status=status, call="group"), stood_connections(*replies), self.assertRaises(module.RuleError):
                client.state(rules)


def nessie_answers(client: Any) -> Callable[[], Any]:
    return lambda: client.request("GET", "/trees")


def nessie_refused(got: Outcome) -> bool:
    """A reply that is no answer: an error of the client, never the conflict that a whole 409 gives. The client reads a reply's lines before its body by the
    exact-framing rule and its body by the shared wire reader (``scripts.stack.wire``), whose refusal names the reply as not whole."""
    texts = ("failed: AnswerNotWhole", "larger than", "gave a reply that is not whole")
    return error_says(got, nessie.NessieError, *texts) and not isinstance(got.error, nessie.NessieConflict)


def nessie_answered(status: int) -> Callable[[Outcome], bool]:
    if status == 200:
        return lambda got: got.value == {"a": 1}
    return lambda got: isinstance(got.error, nessie.NessieConflict) and got.error.status == status


class NessieClients(FramingCase):
    def test_the_nessie_client(self) -> None:
        for status in (200, 409):
            self.assert_framing(
                stood(nessie_answers(nessie.NessieClient(NESSIE_URL))),
                status,
                b'{"a":1}',
                nessie_answered(status),
                nessie_refused,
                cap=nessie.BODY_LIMIT_BYTES,
            )

    def test_a_read_stands_on_a_200_only_and_a_write_on_a_200_or_a_204(self) -> None:
        client = nessie.NessieClient(NESSIE_URL)
        for status in (201, 202, 203, 204, 205, 206, 207, 301, 302, 304, 307):
            with self.subTest(status=status, call="read"), stood_connections(declared(status, b'{"a":1}')), self.assertRaises(nessie.NessieError):
                client.request("GET", "/trees")
            if status != 204:
                with self.subTest(status=status, call="write"), stood_connections(declared(status, b'{"a":1}')), self.assertRaises(nessie.NessieError):
                    client.request("DELETE", "/trees/x")
        with stood_connections(declared(204, b"")):
            self.assertIsNone(client.request("DELETE", "/trees/x"))
        with stood_connections(declared(200, b'{"a":1}')):
            self.assertEqual({"a": 1}, client.request("GET", "/trees"))

    def test_an_answer_that_names_a_key_twice_is_no_answer(self) -> None:
        with stood_connections(declared(200, b'{"a":1,"a":2}')), self.assertRaises(nessie.NessieError):
            nessie.NessieClient(NESSIE_URL).request("GET", "/trees")

    def test_the_tag_client(self) -> None:
        for status in (200, 409):
            self.assert_framing(
                stood(nessie_answers(tags.TagClient(NESSIE_URL, 30))),
                status,
                b'{"a":1}',
                nessie_answered(status),
                nessie_refused,
                cap=nessie.BODY_LIMIT_BYTES,
            )

    def test_the_trino_client(self) -> None:
        client = trino.TrinoClient("http://127.0.0.1:8080")

        def call() -> Any:
            return client.call("GET", "/v1/statement/executing/q/1", None, time.monotonic() + 30)

        with mock.patch.object(trino, "BODY_LIMIT_BYTES", 64):
            self.assert_framing(
                stood(call), 200, b'{"a":1}', lambda got: got.value == {"a": 1}, lambda got: error_says(got, trino.TrinoError, "failed: AnswerNotWhole"), cap=64
            )
            self.assert_framing(
                stood(call),
                409,
                b'{"a":1}',
                lambda got: error_says(got, trino.TrinoError, "refused with status 409"),
                lambda got: error_says(got, trino.TrinoError, "failed: AnswerNotWhole"),
                cap=64,
            )


class NessieMainGuard(FramingCase):
    def test_the_cutover_guard_reads_a_reply_that_is_not_whole_as_unreachable(self) -> None:
        guard = load_ansible(ROLES / "airbyte" / "files" / "nessie_main_guard.py", "nessie_main_guard_framing")
        fetch = guard.http_fetch(NESSIE_URL, 0.0)
        self.assert_framing(
            stood(lambda: fetch("/trees/main")),
            200,
            b'{"a":1}',
            lambda got: got.value == {"a": 1},
            lambda got: error_says(got, guard.GuardError, "unreachable"),
        )


class NessieMainGuardRules(unittest.TestCase):
    """The cutover guard takes its authority only from a whole 200, in a document that names no key twice, within one total time."""

    def guard(self) -> Any:
        return load_ansible(ROLES / "airbyte" / "files" / "nessie_main_guard.py", "nessie_main_guard_rules")

    def test_a_status_that_is_no_200_gives_no_authority(self) -> None:
        guard = self.guard()
        fetch = guard.http_fetch(NESSIE_URL, 0.0)
        for status in (201, 202, 203, 205, 206, 301, 302, 307):
            with self.subTest(status=status), stood_connections(declared(status, b'{"a":1}')), self.assertRaises(guard.GuardError):
                fetch("/trees/main")

    def test_a_document_that_names_a_key_twice_gives_no_authority(self) -> None:
        guard = self.guard()
        fetch = guard.http_fetch(NESSIE_URL, 0.0)
        with stood_connections(declared(200, b'{"hash":"a","hash":"b"}')), self.assertRaises(guard.GuardError):
            fetch("/trees/main")


class AirbyteClients(FramingCase):
    def test_the_airbyte_api_client(self) -> None:
        client = airbyte_api.HttpAirbyteApi("http://10.42.0.1:8001", "client", "value")

        def call() -> Any:
            return client.send("GET", "/api/public/v1/workspaces", None, {}, 30.0)

        for status in (200, 409):
            self.assert_framing(
                stood(call),
                status,
                b'{"a":1}',
                gives((status, b'{"a":1}')),
                # The client reads a reply's lines before its body by the exact-framing rule and its body by the shared wire reader, which refuses with
                # ``WireRefused`` after it has read what came, for the job IDs that the gate keeps in doubt.
                lambda got: type(got.error).__name__ in ("AnswerNotWhole", "WireRefused"),
                cap=airbyte_api.BODY_LIMIT_BYTES,
            )
        with stood_connections(chunked(200, b'{"a":1}')):
            self.assertEqual((200, b'{"a":1}'), call())

    def test_the_health_operation_of_the_airbyte_connection_module_is_ready_only_for_a_whole_200_with_available_true(self) -> None:
        module = load_ansible(ROLES / "airbyte" / "library" / "airbyte_connection.py", "airbyte_connection_health")
        parameters = {
            "operation": "health",
            "base_url": "http://127.0.0.1:8000/api/v1",
            "timeout_seconds": 8,
            "run_seconds": 8,
            "document": None,
            "namespace": "airbyte",
            "kubectl": ["k3s", "kubectl"],
            "secrets_directory": None,
            "record_file": None,
            "jobs_file": None,
        }
        outcome: list[bool] = []

        class FakeModule:
            def __init__(self, **options: Any) -> None:
                self.params = parameters

            def exit_json(self, **fields: Any) -> None:
                outcome.append(True)
                raise SystemExit(0)

            def fail_json(self, **fields: Any) -> None:
                outcome.append(False)
                raise SystemExit(1)

        for name, reply, ready in (
            ("available true", declared(200, b'{"available": true}'), True),
            ("available true in chunks", chunked(200, b'{"available": true}'), True),
            ("available named twice, false then true", declared(200, b'{"available": false, "available": true}'), False),
            ("available named twice, true then false", declared(200, b'{"available": true, "available": false}'), False),
            ("available false", declared(200, b'{"available": false}'), False),
            ("no field", declared(200, b"{}"), False),
            ("available as text", declared(200, b'{"available": "true"}'), False),
            ("available as a number", declared(200, b'{"available": 1}'), False),
            ("a whole 503 that says true", declared(503, b'{"available": true}'), False),
            ("a 200 cut before its blank line", cut_headers(200), False),
            ("a 200 with no framing", close_delimited(200, b'{"available": true}'), False),
        ):
            outcome.clear()
            with self.subTest(name), mock.patch.object(module, "AnsibleModule", FakeModule), stood_connections(reply), self.assertRaises(SystemExit):
                module.main()
            self.assertEqual([ready], outcome, name)

    def test_the_airbyte_connection_module_of_the_role(self) -> None:
        module = load_ansible(ROLES / "airbyte" / "library" / "airbyte_connection.py", "airbyte_connection_framing")
        client = module.HttpApi("http://127.0.0.1:8000/api/public/v1", None, timeout_seconds=30)

        def call() -> Any:
            return client.request("GET", "/workspaces")

        for status, answered in (
            (200, lambda got: got.value == {"a": 1}),
            (409, lambda got: error_says(got, module.ApiError, "answered 409")),
        ):
            # A reply that breaks the shared rule of a whole reply, or one that ended the connection before its header block was whole.
            self.assert_framing(
                stood(call), status, b'{"a":1}', answered, lambda got: error_says(got, module.ApiError, "did not come whole", "could not reach Airbyte")
            )


class KubernetesClient(FramingCase):
    def test_the_kubernetes_transport_of_the_group_commands(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            token_file = Path(folder) / "token"
            token_file.write_bytes(b"synthetic.token\n")
            config = groups_k3s.KubernetesConfig("https://127.0.0.1:6443", "airbyte", "airbyte", token_file, Path(folder) / "ca.crt")
            transport = groups_k3s.HttpsTransport(config)
            with mock.patch.object(transport, "context", return_value=mock.Mock()):
                for status in (200, 409):
                    self.assert_framing(
                        stood(lambda: transport.request("GET", "/apis/apps/v1"), also=(groups_k3s.PinnedConnection,)),
                        status,
                        b'{"a":1}',
                        gives((status, {"a": 1})),
                        lambda got: error_says(got, GroupError, "did not answer"),
                    )


STORED = json.dumps({"data": {"data": {"value": "synthetic-licence-text"}}}).encode()


class SecretStoreClients(FramingCase):
    def test_the_read_of_the_aistor_licence(self) -> None:
        with mock.patch.object(aistor_licence, "keychain_token", return_value="synthetic-token"):
            for status, found in ((200, "synthetic-licence-text"), (404, None)):
                self.assert_framing(
                    stood(aistor_licence.read_licence),
                    status,
                    STORED,
                    gives(found),
                    lambda got: error_says(got, aistor_licence.LicenceError, "did not answer"),
                )

    def test_the_source_of_an_external_secret(self) -> None:
        source = external_intake.openbao_source(token=lambda: "synthetic-token")
        item = SimpleNamespace(name="synthetic")
        no_server = external_intake.MESSAGES["no_server"].format(name="synthetic")
        not_found = external_intake.MESSAGES["not_found"].format(name="synthetic")
        for status, answered in (
            (200, lambda got: got.value == "synthetic-licence-text"),
            (404, lambda got: error_says(got, external_intake.IntakeError, not_found)),
        ):
            self.assert_framing(stood(lambda: source(item)), status, STORED, answered, lambda got: error_says(got, external_intake.IntakeError, no_server))

    def test_the_storage_commands_openbao_call_through_the_gateway(self) -> None:
        for status in (200, 409):
            self.assert_framing(
                stood(lambda: storage.openbao_call("127.0.0.1", 8443, "GET", "/v1/sys/health")),
                status,
                b'{"a":1}',
                gives((status, {"a": 1})),
                lambda got: error_says(got, storage.StorageError, "gave no answer"),
            )

    def test_the_openbao_client_of_the_host_modules(self) -> None:
        module = shared_module("openbao_client")
        client = module.OpenBaoClient("http://127.0.0.1:8200")
        for status in (200, 409):
            self.assert_framing(
                stood(lambda: client.call("read", "GET", "sys/health")),
                status,
                b'{"a":1}',
                gives((status, b'{"a":1}')),
                lambda got: error_says(got, module.OpenBaoError, "gave no answer to the read"),
            )

    def test_the_hosts_external_secret_intake_script(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            for name in ("external_secrets.py", "exact_framing.py"):
                shutil.copy(SHARED_MODULE_UTILS / name, Path(folder) / name)
            script = Path(folder) / "external_secret_intake.py"
            shutil.copy(ROLES / "openbao" / "files" / "external_secret_intake.py", script)
            module = load_file(script, "external_secret_intake_framing")
        server = module.Server("http://127.0.0.1:8200")
        for status in (200, 409):
            self.assert_framing(
                stood(lambda: server.call("GET", "sys/health")),
                status,
                b'{"a":1}',
                gives((status, {"a": 1})),
                lambda got: isinstance(got.error, module.Refusal) and got.error.code == "no_answer",
            )

    def test_the_openbao_bootstrap_module(self) -> None:
        module = load_ansible(ROLES / "openbao" / "library" / "openbao_bootstrap.py", "openbao_bootstrap_framing")
        api = module.Api("http://127.0.0.1:8200")
        for status in (200, 409):
            self.assert_framing(
                stood(lambda: api.call("GET", "sys/health")),
                status,
                b'{"a":1}',
                gives((status, {"a": 1})),
                lambda got: error_says(got, module.BootstrapError, "no answer from"),
            )

    def test_the_audit_identitys_read_of_a_user_through_curl_in_the_aistor_container(self) -> None:
        module = load_ansible(ROLES / "compose_stack" / "library" / "aistor_project_user.py", "aistor_project_user_framing")

        def drive(reply: bytes) -> Outcome:
            def run_command(
                command: list[str], data: str | None = None, check_rc: bool = False, binary_data: bool = False, encoding: str | None = "utf-8"
            ) -> Any:
                printed = curl_like(reply, **curl_asked(command))
                return 0, printed if encoding is None else printed.decode("utf-8", "replace"), ""

            runner = module.module_runner(SimpleNamespace(run_command=run_command), ["docker", "compose"], "aistor")
            return attempt(lambda: module.audit_user_info(runner, "audit", "synthetic", "project"))

        unread = module.Result(1, "")
        for status, body, answered in (
            (200, b'{"status":"enabled","policyName":"p","updatedAt":"2026-11-25T00:00:00Z"}', lambda got: got.value is not None and got.value.status == 0),
            (
                404,
                b'{"Code":"XMinioAdminNoSuchUser","Message":"m","Resource":"/r","RequestId":"0","HostId":"0"}',
                lambda got: got.value is not None and "XMinioAdminNoSuchUser" in got.value.output,
            ),
        ):
            self.assert_framing(drive, status, body, answered, lambda got: got.error is None and got.value == unread, curl=True)


class RunnerOpenBao(FramingCase):
    def test_the_local_client_of_the_openbao_runner(self) -> None:
        module = import_runner("stack_openbao")
        target = module.Local(Path("compose"), Path("secrets"), "project", 8200, gate_record())
        for status in (200, 409):
            self.assert_framing(
                stood(lambda: target.http("GET", "sys/health", None, None)),
                status,
                b'{"a":1}',
                gives((status, {"a": 1})),
                lambda got: got.error is None and got.value[0] == 0,
            )

    def test_the_host_client_of_the_openbao_runner_through_curl_over_ssh(self) -> None:
        module = import_runner("stack_openbao")
        target = module.Remote.__new__(module.Remote)
        target.machine = host_target.Machine("100.64.0.9", "run")
        target.port, target.errors = 8200, []

        def drive(reply: bytes) -> Outcome:
            with mock.patch.object(host_target, "ssh_arguments", return_value=[]), mock.patch.object(module, "run_command", curl_run_command(reply)):
                return attempt(lambda: target.http("GET", "sys/health", None, None))

        for status in (200, 409):
            self.assert_framing(
                drive,
                status,
                b'{"a":1}',
                gives((status, {"a": 1})),
                lambda got: got.error is None and got.value[0] == 0,
                curl=True,
            )


class RenewalStack:
    """A stand-in for the OpenBao runner's stack whose API gives, for each path, the next of its answers in turn."""

    def __init__(self, answers: dict[str, list[tuple[int, dict[str, Any]]]]) -> None:
        self.answers = answers
        self.tools = ["tool"]
        self.checks: list[tuple[str, bool]] = []
        self.record = SimpleNamespace(check=self.check)
        self.seal: str = ""

    def check(self, case: str, kind: str, expected: str, held: bool, **keywords: object) -> bool:
        self.checks.append((case, held))
        return held

    def health(self) -> str:
        return "healthy"

    def seal_state(self) -> str:
        return self.seal

    def secret_id(self, tool: str) -> str:
        return "secret"

    def login(self, tool: str, secret_id: str) -> tuple[int, str, dict[str, Any]]:
        return 200, "token", {}

    def api(self, method: str, path: str, token: str | None = None, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
        return self.answers[path].pop(0)

    def held(self, case: str) -> bool:
        return dict(self.checks)[case]


class RunnerOpenBaoExactValues(unittest.TestCase):
    """The OpenBao runner's renewal checks stand on a 200 and on values of their exact JSON type: a TTL or a lease is an integer, renewable is true."""

    def renewal(
        self,
        before: tuple[int, dict[str, Any]],
        renewed: tuple[int, dict[str, Any]],
        after: tuple[int, dict[str, Any]],
        *,
        first: int = 200,
        case: str = "token renewal",
    ) -> bool:
        module = import_runner("stack_openbao")
        stack = RenewalStack(
            {
                "auth/token/lookup-self": [before, after],
                "auth/token/renew-self": [renewed],
                module.KV_PATH.format(service="tool"): [(first, {}), (403, {}), (200, {})],
            }
        )
        with mock.patch.object(module, "time", SimpleNamespace(sleep=lambda seconds: None, monotonic=time.monotonic)):
            module.renewal(stack)
        return stack.held(case)

    def test_a_token_is_expired_only_when_it_read_its_secret_before_its_lifetime_ended(self) -> None:
        # A token that never read anything is refused past the lifetime too, whatever its lifetime was.
        whole = ((200, {"data": {"ttl": 12}}), (200, {"auth": {"lease_duration": 20}}), (200, {"data": {"ttl": 20}}))
        for first, passed in ((200, True), (403, False), (0, False)):
            with self.subTest(first=first):
                self.assertIs(passed, self.renewal(*whole, first=first, case="token not renewed"))

    def test_a_ttl_or_a_lease_that_is_not_an_integer_or_a_lookup_that_is_not_a_200_fails_the_renewal_check(self) -> None:
        lease = (200, {"auth": {"lease_duration": 20}})
        for name, before, renewed, after in (
            ("a TTL as text", (200, {"data": {"ttl": "12"}}), lease, (200, {"data": {"ttl": 20}})),
            ("a TTL as a fraction", (200, {"data": {"ttl": 12}}), lease, (200, {"data": {"ttl": 20.0}})),
            ("a TTL as true", (200, {"data": {"ttl": True}}), lease, (200, {"data": {"ttl": 20}})),
            ("a lease as text", (200, {"data": {"ttl": 12}}), (200, {"auth": {"lease_duration": "20"}}), (200, {"data": {"ttl": 20}})),
            ("a lookup before that is not a 200", (403, {"data": {"ttl": 12}}), lease, (200, {"data": {"ttl": 20}})),
            ("a lookup after that is not a 200", (200, {"data": {"ttl": 12}}), lease, (206, {"data": {"ttl": 20}})),
        ):
            with self.subTest(name):
                self.assertFalse(self.renewal(before, renewed, after))

    def test_control_a_renewal_with_integer_values_and_200s_passes(self) -> None:
        self.assertTrue(self.renewal((200, {"data": {"ttl": 12}}), (200, {"auth": {"lease_duration": 20}}), (200, {"data": {"ttl": 20}})))

    def deployed_renewable(self, auth: dict[str, Any]) -> bool:
        module = import_runner("stack_openbao")
        stack = RenewalStack({"auth/token/renew-self": [(200, {"auth": auth})]})
        stack.seal = module.UNSEALED
        replaced: dict[str, Any] = dict.fromkeys(
            ("policy_cases", "private_files", "container_user", "memory", "published_port", "no_secret_outside_its_file"), lambda *arguments: None
        )
        replaced |= {"Stack": lambda *arguments: stack, "Remote": lambda machine: None, "listed_names": lambda path: ["tool"], "deployed_owners": dict}
        with mock.patch.multiple(module, **replaced):
            module.run_host(SimpleNamespace(record=stack.record), host_target.Machine("host", "run"))
        return stack.held("token renewal")

    def test_a_renewable_flag_that_is_not_exactly_true_fails_the_deployed_renewal_check(self) -> None:
        for value in ("true", 1, "false", None):
            with self.subTest(value=value):
                self.assertFalse(self.deployed_renewable({"renewable": value}))

    def test_control_a_renewable_flag_of_true_passes_the_deployed_renewal_check(self) -> None:
        self.assertTrue(self.deployed_renewable({"renewable": True}))


class RunnerRepeatedKeys(unittest.TestCase):
    """A JSON reply that a verdict reads is decoded with a key that is named twice refused."""

    TWICE = b'{"sealed": true, "sealed": false}'

    def test_the_openbao_runner_reads_no_document_that_names_a_key_twice(self) -> None:
        module = import_runner("stack_openbao")
        self.assertEqual({"a": 1}, module.parse_json('{"a": 1}'))
        for text in ('{"sealed": true, "sealed": false}', '{"a": {"b": 1, "b": 2}}'):
            with self.subTest(text):
                self.assertEqual({}, module.parse_json(text))
        target = module.Local(Path("compose"), Path("secrets"), "project", 8200, gate_record())
        with stood_connections(declared(200, self.TWICE)):
            self.assertEqual({}, target.http("GET", "sys/seal-status", None, None)[1])

    def test_the_joined_runner_reads_no_rule_or_openbao_document_that_names_a_key_twice(self) -> None:
        module = import_runner("stack_joined")
        run = SimpleNamespace(ports={"openbao": 8200})
        with stood_connections(declared(200, self.TWICE)):
            self.assertEqual((-1, {}), module.Run.api(run, "GET", "sys/seal-status"))
        checks: list[tuple[str, bool]] = []
        record = SimpleNamespace(check=lambda case, kind, expected, held, **keywords: checks.append((case, held)))
        run = SimpleNamespace(ports={"apicurio": 8080}, record=record, compose_run=lambda *args, **keywords: (0, "", ""))
        with stood_connections(declared(200, b'{"config":"BACKWARD","config":"BACKWARD"}')):
            module.streaming_cases(run)
        self.assertIs(False, dict(checks)["registry rule"])


class RunnerMonitoring(FramingCase):
    def test_the_local_client_of_the_monitoring_runner(self) -> None:
        module = import_runner("stack_monitoring")
        target = module.Local(Path("compose"), Path("secrets"), [], {}, "project", gate_record())
        for status in (200, 409):
            self.assert_framing(
                stood(lambda: target.http(9090, "GET", "/api/v1/query")),
                status,
                b'{"a":1}',
                gives((status, '{"a":1}')),
                lambda got: got.error is None and got.value[0] == 0,
            )

    def test_the_host_client_of_the_monitoring_runner_through_curl_over_ssh(self) -> None:
        module = import_runner("stack_monitoring")
        target = module.Remote.__new__(module.Remote)
        target.machine = host_target.Machine("100.64.0.9", "run")

        def drive(reply: bytes) -> Outcome:
            with mock.patch.object(host_target, "ssh_arguments", return_value=[]), mock.patch.object(module, "run_command", curl_run_command(reply)):
                return attempt(lambda: target.http(9090, "GET", "/api/v1/query"))

        for status in (200, 409):
            self.assert_framing(
                drive,
                status,
                b'{"a":1}',
                gives((status, '{"a":1}')),
                lambda got: got.error is None and got.value[0] == 0,
                curl=True,
            )


class RunnerJoined(FramingCase):
    def test_the_openbao_call_of_the_joined_runner(self) -> None:
        module = import_runner("stack_joined")
        run = SimpleNamespace(ports={"openbao": 8200})
        for status, found in ((200, (200, {"a": 1})), (409, (409, {}))):
            self.assert_framing(
                stood(lambda: module.Run.api(run, "GET", "sys/health")),
                status,
                b'{"a":1}',
                gives(found),
                lambda got: got.value == (-1, {}),
            )

    def test_the_registry_rule_read_of_the_joined_runner(self) -> None:
        module = import_runner("stack_joined")

        def rule_read() -> bool:
            checks: list[tuple[str, bool]] = []
            record = SimpleNamespace(check=lambda case, kind, expected, held, **keywords: checks.append((case, held)))
            run = SimpleNamespace(ports={"apicurio": 8080}, record=record, compose_run=lambda *args, **keywords: (0, "", ""))
            module.streaming_cases(run)
            return dict(checks)["registry rule"]

        self.assert_framing(
            stood(rule_read),
            200,
            b'{"config":"BACKWARD"}',
            lambda got: got.value is True,
            lambda got: got.value is False,
            padding=b'{"config":"BACKWARD","padding":"',
        )
        for status in (302, 404, 409, 500):
            with self.subTest(status=status):
                self.assertIs(False, stood(rule_read)(declared(status, b'{"config":"BACKWARD"}')).value, "the rule is read only from a 200")


class RunnerKafka(FramingCase):
    def test_the_registry_request_of_the_kafka_runner_through_curl_in_the_registry_container(self) -> None:
        module = import_runner("stack_kafka")

        def drive(reply: bytes) -> Outcome:
            held = SimpleNamespace(target=module.Local(Path("compose"), Path("secrets"), "project", gate_record()), outputs=[])
            stack = SimpleNamespace(
                compose=["docker", "compose"], reply=lambda args, stdin=None, **options: module.Stack.reply(held, args, stdin=stdin, **options)
            )
            with mock.patch.object(module, "run_command", curl_run_command(reply)):
                return attempt(lambda: module.Stack.registry(stack, "GET", "/apis/registry/v3/admin/rules/COMPATIBILITY"))

        for status in (200, 409):
            self.assert_framing(
                drive,
                status,
                b'{"config":"BACKWARD"}',
                gives((status, {"config": "BACKWARD"})),
                lambda got: got.error is None and got.value[0] == 0,
                curl=True,
            )


class RunnerKafkaRepeatedKeys(unittest.TestCase):
    def test_a_registry_reply_that_names_a_key_twice_is_no_object(self) -> None:
        module = import_runner("stack_kafka")
        held = SimpleNamespace(target=module.Local(Path("compose"), Path("secrets"), "project", gate_record()), outputs=[])
        stack = SimpleNamespace(compose=["docker", "compose"], reply=lambda args, stdin=None, **options: module.Stack.reply(held, args, stdin=stdin, **options))
        for body in (b'{"config":"BACKWARD","config":"BACKWARD"}', b'{"config":"NONE","config":"BACKWARD"}'):
            with self.subTest(body), mock.patch.object(module, "run_command", curl_run_command(declared(200, body))):
                status, parsed = module.Stack.registry(stack, "GET", "/apis/registry/v3/admin/rules/COMPATIBILITY")
            self.assertFalse(module.rule_is((status, parsed), "BACKWARD"))


class RunnerKafkaPositiveReads(unittest.TestCase):
    """A positive read of the registry needs a whole HTTP 200: a redirect with the expected JSON, or a 200 cut or unframed, is no proof."""

    def test_the_loopback_read_of_the_registry_is_a_200_only_when_the_reply_is_whole(self) -> None:
        module = import_runner("stack_kafka")
        info = b'{"version":"3"}'
        for name, reply, expected in (
            ("a whole 200", declared(200, info), "200"),
            ("a whole 200 in chunks", chunked(200, info), "200"),
            ("a whole 302", declared(302, info), "302"),
            ("a 200 cut before its blank line", cut_headers(200), "no answer (AnswerNotWhole)"),
            ("a 200 with no framing", close_delimited(200, info), "no answer (AnswerNotWhole)"),
            ("a 200 that ends before its length", head(200, "Content-Length: 40") + info, "no answer (AnswerNotWhole)"),
        ):
            with self.subTest(name), stood_connections(reply):
                self.assertEqual(expected, module.http_status("127.0.0.1", 8080))

    def drift_verdict(self, drifted: tuple[int, Any], repaired: tuple[int, Any]) -> bool:
        """Whether the check of the drifted global rule passes when the two reads of the rule give ``drifted`` and then ``repaired``."""
        module = import_runner("stack_kafka")
        run = record("stack_kafka")
        answers = iter([drifted, repaired])

        def registry(method: str, path: str, body: Any = None) -> tuple[int, Any]:
            if method == "GET" and path.endswith("/admin/rules/COMPATIBILITY"):
                return next(answers)
            return (500, None) if method == "POST" else (200, None)

        stack = SimpleNamespace(record=run, outputs=[], own=lambda: True, registry=registry, **{"token": "t"})
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(module, "run_task", lambda *arguments, **keywords: (0, "", (1, 0, 0))):
            module.registry_case(stack, Path(folder), {}, (1, 8080))
        return bool(only(run, "drifted global rule").passed)

    def test_the_verdict_on_a_drifted_rule_needs_a_whole_200_on_each_of_its_two_reads(self) -> None:
        none, backward = {"config": "NONE"}, {"config": "BACKWARD"}
        self.assertTrue(self.drift_verdict((200, none), (200, backward)), "the control")
        for name, drifted, repaired in (
            ("a redirect for the drift", (302, none), (200, backward)),
            ("a 206 for the drift", (206, none), (200, backward)),
            ("a redirect for the repair", (200, none), (302, backward)),
            ("a 206 for the repair", (200, none), (206, backward)),
            ("a 204 for the repair", (200, none), (204, backward)),
            ("a drift that is no object", (200, "NONE"), (200, backward)),
        ):
            with self.subTest(name):
                self.assertFalse(self.drift_verdict(drifted, repaired))

    def test_a_rule_is_read_only_from_a_200_that_holds_it(self) -> None:
        module = import_runner("stack_kafka")
        self.assertTrue(module.rule_is((200, {"config": "NONE"}), "NONE"))
        for name, answer in (
            ("a redirect", (302, {"config": "NONE"})),
            ("a 404", (404, {"config": "NONE"})),
            ("another rule", (200, {"config": "BACKWARD"})),
            ("no object", (200, "NONE")),
            ("no status", (0, {"config": "NONE"})),
        ):
            with self.subTest(name):
                self.assertFalse(module.rule_is(answer, "NONE"))


def helper_run_command(reply: bytes) -> Callable[..., CompletedProcess[str]]:
    """A stand-in for ``run_command`` that runs the Nessie host helper (``tests.fast.nessie_host``) as the host runs it, with only its HTTP socket stood in
    to give ``reply``. Any other command is not found."""

    def run(program: str, arguments: Sequence[str], *, input_text: str | None = None, **_keywords: Any) -> CompletedProcess[str]:
        if list(arguments[:1]) != ["-c"]:
            return CompletedProcess([program], 127, "", "")
        out, err = io.StringIO(), io.StringIO()
        code = 0
        with (
            stood_connections(reply),
            mock.patch.object(sys, "argv", ["-c", *arguments[2:]]),
            mock.patch.object(sys, "stdin", io.StringIO(input_text or "")),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            try:
                exec(compile(arguments[1], "<host helper>", "exec"), {"__name__": "__main__"})  # noqa: S102
            except SystemExit as stopped:
                code = int(stopped.code or 0)
        return CompletedProcess([program], code, out.getvalue(), err.getvalue())

    return run


class RunnerNessie(FramingCase):
    """The runners' clients of a host's Nessie send each call as the shared host helper, which reads the reply with the shared wire reader: the whole
    table of reply forms, those that curl printed included, reaches the helper as the raw reply."""

    def helper_nessie(self, client_of: Callable[[], Any], launching: ModuleType) -> None:
        """``launching`` is the module whose launcher starts the helper's command: the runner's own through the Docker step gate, else the proven gate's."""

        def drive(reply: bytes) -> Outcome:
            with mock.patch.object(launching, "run_command", bare(helper_run_command(reply))):
                return attempt(nessie_answers(client_of()))

        for status in (200, 409):
            self.assert_framing(
                drive,
                status,
                b'{"hasMore":false}',
                (lambda got: got.value == {"hasMore": False}) if status == 200 else nessie_answered(status),
                nessie_refused,
                curl=True,
            )

    def test_the_nessie_client_of_the_nessie_runner_through_the_host_helper(self) -> None:
        module = import_runner("stack_nessie")
        self.helper_nessie(
            lambda: module.ExecClient(
                SimpleNamespace(compose=["docker", "compose"], target=module.Local(Path("compose"), Path("secrets"), "project", gate_record()))
            ),
            module,
        )

    def test_the_nessie_client_of_the_catalog_proof_through_the_host_helper(self) -> None:
        module = import_runner("catalog_proof")
        self.helper_nessie(
            lambda: module.ExecNessie(SimpleNamespace(compose=["docker", "compose"], target=module.Local(Path("compose"), Path("secrets"), "project"))),
            proven_gate,
        )

    def test_the_trino_client_of_the_catalog_proof_through_curl_in_the_container(self) -> None:
        module = import_runner("catalog_proof")

        def drive(reply: bytes) -> Outcome:
            held = SimpleNamespace(target=module.Local(Path("compose"), Path("secrets"), "project"), compose=["docker", "compose"])
            stack = SimpleNamespace(trino_curl=lambda args, stdin: module.Stack.trino_curl(held, args, stdin))
            client = module.ExecTrino(stack)
            with mock.patch.object(proven_gate, "run_command", curl_run_command(reply)):
                return attempt(lambda: client.call("GET", "/v1/statement/executing/q/1", None, time.monotonic() + 30))

        for status, answered in (
            (200, lambda got: got.value == {"a": 1}),
            (409, lambda got: error_says(got, trino.TrinoError, "refused with status 409")),
        ):
            self.assert_framing(drive, status, b'{"a":1}', answered, lambda got: error_says(got, trino.TrinoError, "failed: AnswerNotWhole"), curl=True)


class Tls:
    """A TLS socket that holds one reply."""

    def __init__(self, reply: bytes) -> None:
        self.left = reply

    def __enter__(self) -> Tls:
        return self

    def __exit__(self, *arguments: object) -> None:
        return None

    def settimeout(self, seconds: float) -> None:
        return None

    def sendall(self, data: bytes) -> None:
        return None

    def recv(self, size: int) -> bytes:
        chunk, self.left = self.left[:size], self.left[size:]
        return chunk

    def makefile(self, *arguments: object, **options: object) -> io.BufferedReader:
        return io.BufferedReader(io.BytesIO(self.left))

    def getpeercert(self, binary_form: bool = False) -> bytes:
        return b"synthetic certificate"


def caddy_gives(module: ModuleType, status: int) -> Callable[[Outcome], bool]:
    return lambda got: isinstance(got.value, module.Answer) and (got.value.status, got.value.body) == (status, "gateway ok")


class RunnerCaddy(FramingCase):
    def get(self, module: ModuleType, reply: bytes) -> Outcome:
        context = SimpleNamespace(wrap_socket=lambda raw, server_hostname: Tls(reply), check_hostname=True, verify_mode=None)
        with (
            mock.patch.object(module.socket, "create_connection", lambda *args, **keywords: Tls(b"")),
            mock.patch.object(module.ssl, "create_default_context", lambda: context),
        ):
            return attempt(lambda: module.try_get("127.0.0.1", 8443, "caddy.test", "/", verify=False))

    def test_the_https_request_of_the_caddy_runner(self) -> None:
        module = import_runner("stack_caddy")
        for status in (200, 502):
            self.assert_framing(
                lambda reply: self.get(module, reply),
                status,
                b"gateway ok",
                caddy_gives(module, status),
                lambda got: got.error is None and isinstance(got.value, str) and got.value.startswith("no answer"),
            )
        chunks = self.get(module, chunked(200, b"gateway ok")).value
        self.assertEqual((200, "gateway ok"), (chunks.status, chunks.body))
        self.assertEqual(204, self.get(module, head(204)).value.status)


@contextlib.contextmanager
def read_budgets() -> Iterator[list[float | None]]:
    """The total time that the reader of each reply gets, as the connection that reads it was given it, in the order of the replies."""
    found: list[float | None] = []
    read = http.client.HTTPConnection.getresponse

    def getresponse(connection: http.client.HTTPConnection) -> http.client.HTTPResponse:
        # The host modules load their own copy of the rule, so its reader class is found by its attribute, not by its identity.
        # A reader that ends with its call (``ending``) has what is left of the call when the reply starts to be read.
        ends = getattr(connection.response_class, "deadline_ends", None)
        found.append(getattr(connection.response_class, "deadline_seconds", None) if ends is None else ends - time.monotonic())
        return read(connection)

    with mock.patch.object(http.client.HTTPConnection, "getresponse", getresponse):
        yield found


class CallerBudgets(unittest.TestCase):
    """The total deadline of a reply only shortens a wait: each client of this rule gives its reader its own budget, so a budget longer than the default is
    not cut to it and a shorter one is not stretched to it."""

    REPLY = declared(200, b'{"a":1}')

    def budget_of(self, call: Callable[[], object]) -> float | None:
        with read_budgets() as found, stood_connections(self.REPLY):
            call()
        self.assertEqual(1, len(found))
        return found[0]

    def test_the_airbyte_connection_module_gives_its_reader_a_budget_longer_than_the_default(self) -> None:
        module = load_ansible(ROLES / "airbyte" / "library" / "airbyte_connection.py", "airbyte_connection_budget")
        client = module.HttpApi("http://127.0.0.1:8000/api/public/v1", None, timeout_seconds=600)
        self.assertEqual(600, self.budget_of(lambda: client.request("GET", "/workspaces")))

    def test_the_nessie_client_gives_its_reader_its_call_budget(self) -> None:
        # Joined with the ingestion lane: the budget is what is left of the call's part of its deadline when the call is sent (``Deadline.within``), so it is
        # the call's own limit less the moment that passed since the part opened, never more.
        for limit in (600.0, 0.5):
            found = self.budget_of(nessie.NessieClient(NESSIE_URL, timeout_seconds=limit).config)
            self.assertTrue(found is not None and limit - 0.1 < found <= limit, (limit, found))

    def test_the_tag_client_gives_its_reader_no_more_than_its_call_budget(self) -> None:
        found = self.budget_of(lambda: tags.TagClient(NESSIE_URL, 600).request("GET", "/trees"))
        self.assertTrue(found is not None and tags.CALL_SECONDS - 0.1 < found <= tags.CALL_SECONDS, found)

    def test_the_trino_client_gives_its_reader_its_call_budget(self) -> None:
        client = trino.TrinoClient("http://127.0.0.1:8080")
        self.assertEqual(7.5, self.budget_of(lambda: client.send("GET", "/v1/info", None, {}, 7.5)))

    def test_the_replay_registry_client_gives_its_reader_no_more_than_the_time_left_of_its_call(self) -> None:
        with mock.patch.object(registry, "connected_socket", lambda host, port, ends: Wire(self.REPLY)):
            found = self.budget_of(
                lambda: registry.RegistryClient("http://127.0.0.1:1/apis/registry/v3", timeout_seconds=600).request("GET", "/admin/rules/COMPATIBILITY")
            )
        self.assertTrue(found is not None and 590 < found <= 600, found)

    def test_the_openbao_and_joined_runners_give_their_readers_their_own_budget(self) -> None:
        openbao = import_runner("stack_openbao")
        target = openbao.Local(Path("compose"), Path("secrets"), "project", 8200, gate_record())
        self.assertEqual(openbao.HTTP_SECONDS, self.budget_of(lambda: target.http("GET", "sys/health", None, None)))
        joined = import_runner("stack_joined")
        self.assertEqual(joined.HTTP_SECONDS, self.budget_of(lambda: joined.local_reply(8200, "GET", "/v1/sys/health", None, {})))

    def test_control_the_readers_that_named_their_budget_already_keep_it(self) -> None:
        rules = load_ansible(ROLES / "compose_stack" / "library" / "registry_rules.py", "registry_rules_budget")
        self.assertEqual(
            rules.TIMEOUT_SECONDS, self.budget_of(lambda: rules.Registry("127.0.0.1", 8080).request("GET", "/apis/registry/v3/admin/rules/COMPATIBILITY", None))
        )
        guard = load_ansible(ROLES / "airbyte" / "files" / "nessie_main_guard.py", "nessie_main_guard_budget")
        self.assertEqual(guard.REQUEST_SECONDS, self.budget_of(lambda: guard.http_fetch(NESSIE_URL, 0.0)("/trees/main")))
        kafka = import_runner("stack_kafka")
        self.assertEqual(kafka.CONNECT_SECONDS, self.budget_of(lambda: kafka.http_status("127.0.0.1", 8080)))


if __name__ == "__main__":
    unittest.main()

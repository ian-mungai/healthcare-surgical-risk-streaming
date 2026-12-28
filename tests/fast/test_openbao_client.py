"""The small OpenBao client of the AIStor step: it reads and writes the project user's sign-in with fixed diagnostics, a safe token form and no body echoed.

Every request of this client carries a secret (a secret ID, a token or the project user's password), so no failure may hold any part of the answer: an answer
can repeat what it was sent. The cases plant a marker in the answer's body and in the text of the transport error, and no raised text may hold it.
"""

from __future__ import annotations

import http.client
import io
import json
import unittest
from typing import Any
from unittest import mock

from tests.fast.ansible_paths import shared_module
from tests.fast.header_secret_support import raised_text
from tests.fast.reply_lenient import Lenient
from tests.fast.test_reply_declarations import mutations

client_module: Any = shared_module("openbao_client")
MARKER = "planted-marker-0123456789"
ISSUED = "hvs.CAESIJ-_x~y+z/w=="
VERSION = {"version": 1, "created_time": "2026-12-10T00:00:00Z", "deletion_time": "", "destroyed": False, "custom_metadata": None}


def response(data: Any = None, auth: Any = None, warnings: Any = None) -> dict[str, Any]:
    """A whole answer of OpenBao 2.7.3 (sdk/logical HTTPResponse): every field present, as OpenBao writes it."""
    return {
        "request_id": "00000000-0000-0000-0000-000000000001",
        "lease_id": "",
        "renewable": False,
        "lease_duration": 0,
        "data": data,
        "wrap_info": None,
        "warnings": warnings,
        "auth": auth,
    }


def login_reply(token: Any = ISSUED) -> dict[str, Any]:
    auth = {
        "client_token": token,
        "accessor": "synthetic-accessor",
        "policies": ["default", "synthetic"],
        "token_policies": ["default", "synthetic"],
        "metadata": {"role_name": "bootstrap"},
        "lease_duration": 600,
        "renewable": True,
        "entity_id": "00000000-0000-0000-0000-000000000002",
        "token_type": "service",
        "orphan": True,
        "mfa_requirement": None,
        "num_uses": 0,
    }
    return response(auth=auth)


def secret_reply(stored: Any = None) -> dict[str, Any]:
    return response(data={"data": stored if stored is not None else {"user": "project_user", "password": "x"}, "metadata": VERSION})


def written_reply() -> dict[str, Any]:
    return response(data=dict(VERSION))


class FakeConnection:
    """An HTTP connection that sends nothing: it keeps each request and answers each one with the status and body that the case set."""

    requests: list[tuple[str, str, str | None, dict[str, str]]] = []
    answers: list[tuple[int, bytes]] = []
    error: Exception | None = None

    def __init__(self, host: str, port: int, timeout: float) -> None:
        self.host, self.port, self.timeout = host, port, timeout

    def request(self, method: str, path: str, body: str | None, headers: dict[str, str]) -> None:
        self.requests.append((method, path, body, headers))
        if self.error is not None:
            raise self.error

    response_class: Any = http.client.HTTPResponse

    def getresponse(self) -> Any:
        """The reply as the client's own response class reads it from the bytes of a wire: framed by its length, as a server sends a body; an empty 204
        carries no framing."""
        status, body = self.answers.pop(0)
        framing = b"" if status == 204 and not body else f"Content-Length: {len(body)}\r\n".encode()
        wire = mock.Mock()
        wire.makefile.return_value = io.BufferedReader(io.BytesIO(f"HTTP/1.1 {status} Synthetic\r\n".encode() + framing + b"\r\n" + body))
        reply = self.response_class(wire)
        reply.begin()
        return reply

    def close(self) -> None:
        pass


class ClientCase(unittest.TestCase):
    """A client whose connection sends nothing."""

    def setUp(self) -> None:
        FakeConnection.requests, FakeConnection.answers, FakeConnection.error = [], [], None
        patcher = mock.patch.object(client_module.http.client, "HTTPConnection", FakeConnection)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.client = client_module.OpenBaoClient("http://127.0.0.1:8200")

    def answer(self, status: int, document: Any = None, raw: bytes | None = None) -> None:
        FakeConnection.answers.append((status, raw if raw is not None else json.dumps(document if document is not None else {}).encode()))

    def raised(self, call: Any) -> str:
        with self.assertRaises(client_module.OpenBaoError) as caught:
            call()
        return str(caught.exception)


class ClientTest(ClientCase):
    def test_the_address_must_be_plain_http(self) -> None:
        for address in ("https://127.0.0.1:8200", "127.0.0.1:8200", "http://", ""):
            with self.subTest(address=address), self.assertRaises(client_module.OpenBaoError):
                client_module.OpenBaoClient(address)

    def test_a_login_sends_the_role_and_the_secret_id_and_gives_the_token(self) -> None:
        self.answer(200, login_reply())
        self.assertEqual(ISSUED, self.client.login("bootstrap", "a-secret-id"))
        method, path, body, headers = FakeConnection.requests[0]
        self.assertEqual(
            ("POST", "/v1/auth/approle/login", {"role_id": "bootstrap", "secret_id": "a-secret-id"}, {}), (method, path, json.loads(body or ""), headers)
        )

    def test_a_refused_login_is_a_fixed_message_with_the_status_and_no_part_of_the_answer(self) -> None:
        self.answer(400, {"errors": [f"invalid secret id {MARKER}"]})
        text = self.raised(lambda: self.client.login("bootstrap", MARKER))
        self.assertEqual("OpenBao refused the login of the role bootstrap (HTTP 400)", text)

    def test_a_login_answer_without_a_usable_token_is_refused_and_no_error_holds_the_answer(self) -> None:
        for token in (None, "", 5, True, ["x"], f"bad token {MARKER}\nsecond line", f"{MARKER} space"):
            with self.subTest(token=token):
                FakeConnection.answers = []
                self.answer(200, login_reply(token))
                text = self.raised(lambda: self.client.login("bootstrap", "a-secret-id"))
                self.assertNotIn(MARKER, text)

    def test_a_read_gives_the_secrets_data_and_sends_the_token_in_the_header_only(self) -> None:
        self.answer(200, secret_reply())
        self.assertEqual({"user": "project_user", "password": "x"}, self.client.read(ISSUED, "secret/data/services/aistor/aistor"))
        method, path, body, headers = FakeConnection.requests[0]
        self.assertEqual(("GET", "/v1/secret/data/services/aistor/aistor", None, {"X-Vault-Token": ISSUED}), (method, path, body, headers))

    def test_only_a_404_is_an_absent_secret_and_every_other_status_fails_with_a_fixed_message(self) -> None:
        self.answer(404, {"errors": []})
        self.assertIsNone(self.client.read(ISSUED, "secret/data/services/aistor/aistor"))
        for status in (400, 403, 500, 503):
            with self.subTest(status=status):
                self.answer(status, {"errors": [f"permission denied {MARKER}"]})
                text = self.raised(lambda: self.client.read(ISSUED, "secret/data/services/aistor/aistor"))
                self.assertEqual(f"OpenBao refused the read of a secret (HTTP {status})", text)

    def test_an_answer_to_a_read_that_is_not_a_secret_is_refused_and_not_echoed(self) -> None:
        for raw in (b"", b"not json " + MARKER.encode(), b"[]", json.dumps({"data": {"data": MARKER}}).encode(), json.dumps({"data": MARKER}).encode()):
            with self.subTest(raw=raw[:12]):
                self.answer(200, raw=raw)
                text = self.raised(lambda: self.client.read(ISSUED, "secret/data/services/aistor/aistor"))
                self.assertNotIn(MARKER, text)

    def test_a_write_sends_the_data_in_the_body_and_a_refusal_is_a_fixed_message_with_no_part_of_the_answer(self) -> None:
        self.answer(200, written_reply())
        self.client.write(ISSUED, "secret/data/services/aistor/aistor", {"user": "project_user", "password": MARKER})
        method, path, body, headers = FakeConnection.requests[0]
        self.assertEqual(
            ("POST", "/v1/secret/data/services/aistor/aistor", {"data": {"user": "project_user", "password": MARKER}}), (method, path, json.loads(body or ""))
        )
        self.assertEqual({"X-Vault-Token": ISSUED}, headers)
        for status in (204,):
            self.answer(status, raw=b"")
            self.client.write(ISSUED, "secret/data/services/aistor/aistor", {"user": "u", "password": "p"})
        for status in (400, 403, 500):
            with self.subTest(status=status):
                self.answer(status, {"errors": [f"cannot store {MARKER}"]})
                text = self.raised(lambda: self.client.write(ISSUED, "secret/data/services/aistor/aistor", {"user": "u", "password": MARKER}))
                self.assertEqual(f"OpenBao refused the write of a secret (HTTP {status})", text)

    def test_a_login_answer_with_an_error_an_unknown_field_or_a_field_of_another_type_beside_the_token_is_refused(self) -> None:
        """Lead rule C11: a token beside ``errors`` (or any field that OpenBao's answer does not have) is no login."""
        whole = login_reply()
        for label, changed in (
            ("errors beside the token", whole | {"errors": [MARKER]}),
            ("an empty errors beside the token", whole | {"errors": []}),
            ("error beside the token", whole | {"error": MARKER}),
            ("errors inside auth", whole | {"auth": whole["auth"] | {"errors": [MARKER]}}),
            ("an unknown field", whole | {"synthetic": MARKER}),
            ("an unknown field inside auth", whole | {"auth": whole["auth"] | {"synthetic": 1}}),
            ("renewable of another type", whole | {"renewable": "false"}),
            ("lease_duration of another type", whole | {"lease_duration": True}),
            ("policies of another type", whole | {"auth": whole["auth"] | {"policies": MARKER}}),
            ("no request_id", {key: value for key, value in whole.items() if key != "request_id"}),
            ("an answer that is only the auth", {"auth": whole["auth"]}),
            ("a second factor that is still required", whole | {"auth": whole["auth"] | {"mfa_requirement": {"mfa_request_id": MARKER}}}),
        ):
            with self.subTest(label):
                FakeConnection.answers = []
                self.answer(200, changed)
                text = self.raised(lambda: self.client.login("bootstrap", "a-secret-id"))
                self.assertEqual("OpenBao refused the login of the role bootstrap (HTTP 200)", text)

    def test_a_read_answer_with_an_error_an_unknown_field_or_a_field_of_another_type_beside_the_secret_is_refused(self) -> None:
        whole = secret_reply()
        for label, changed in (
            ("errors beside the secret", whole | {"errors": [MARKER]}),
            ("error inside data", whole | {"data": whole["data"] | {"error": MARKER}}),
            ("an errors key in the secret's own data", secret_reply({"user": "project_user", "errors": MARKER})),
            ("an unknown field", whole | {"synthetic": 1}),
            ("an unknown field inside the version", whole | {"data": whole["data"] | {"metadata": VERSION | {"synthetic": 1}}}),
            ("a value of the secret of another type", secret_reply({"user": "project_user", "password": 5})),
            ("a version of another type", whole | {"data": whole["data"] | {"metadata": VERSION | {"version": "1"}}}),
            ("no metadata", whole | {"data": {"data": whole["data"]["data"]}}),
            ("an auth beside the secret", whole | {"auth": login_reply()["auth"]}),
        ):
            with self.subTest(label):
                FakeConnection.answers = []
                self.answer(200, changed)
                text = self.raised(lambda: self.client.read(ISSUED, "secret/data/services/aistor/aistor"))
                self.assertEqual("OpenBao answered the read of a secret in a form that is not a secret", text)

    def test_only_a_404_with_no_error_text_says_that_the_secret_does_not_exist(self) -> None:
        """OpenBao answers a read of no secret with ``{"errors": []}``; a 404 with an error text (a path that no mount serves) or another form proves no
        absence."""
        for label, raw in (
            ("an error text", json.dumps({"errors": [f"no handler for route {MARKER}"]}).encode()),
            ("an unknown field", json.dumps({"errors": [], "synthetic": 1}).encode()),
            ("a deleted version's metadata", json.dumps({"errors": [], "data": {"data": None, "metadata": VERSION}}).encode()),
            ("no body", b""),
            ("not json", MARKER.encode()),
        ):
            with self.subTest(label):
                FakeConnection.answers = []
                self.answer(404, raw=raw)
                text = self.raised(lambda: self.client.read(ISSUED, "secret/data/services/aistor/aistor"))
                self.assertNotIn(MARKER, text)

    def test_a_write_counts_only_when_its_whole_answer_is_the_new_version(self) -> None:
        whole = written_reply()
        for label, status, raw in (
            ("errors beside the version", 200, json.dumps(whole | {"errors": [MARKER]}).encode()),
            ("an unknown field", 200, json.dumps(whole | {"synthetic": 1}).encode()),
            ("a version of another type", 200, json.dumps(whole | {"data": VERSION | {"version": "2"}}).encode()),
            ("an empty object", 200, b"{}"),
            ("not json", 200, MARKER.encode()),
        ):
            with self.subTest(label):
                FakeConnection.answers = []
                self.answer(status, raw=raw)
                text = self.raised(lambda: self.client.write(ISSUED, "secret/data/services/aistor/aistor", {"user": "u", "password": "p"}))
                self.assertEqual("OpenBao answered the write of a secret in a form that is not a written secret", text)

    def test_a_transport_error_is_a_fixed_message_and_nothing_of_the_librarys_text_is_chained_to_it(self) -> None:
        for error in (OSError(f"connection to {MARKER} failed"), client_module.http.client.HTTPException(MARKER)):
            with self.subTest(error=type(error).__name__):
                FakeConnection.error = error
                for name, call in (
                    ("login", lambda: self.client.login("bootstrap", MARKER)),
                    ("read", lambda: self.client.read(ISSUED, "secret/data/x")),
                    ("write", lambda: self.client.write(ISSUED, "secret/data/x", {"password": MARKER})),
                ):
                    caught, text = raised_text(call, client_module.OpenBaoError, name)
                    self.assertNotIn(MARKER, text, "the whole traceback with its chained exceptions")
                    self.assertIn("gave no answer", str(caught))

    def test_a_token_of_a_form_that_a_header_cannot_hold_is_refused_before_any_request(self) -> None:
        for token in (f"{MARKER}\r\nX-Other: 1", f"{MARKER} x", "", "a\x00b"):
            with self.subTest(token=token[:8]):
                for call in (lambda t=token: self.client.read(t, "secret/data/x"), lambda t=token: self.client.write(t, "secret/data/x", {"a": "b"})):
                    text = self.raised(call)
                    self.assertNotIn(MARKER, text)
        self.assertEqual([], FakeConnection.requests)


class NoContentFramingTest(unittest.TestCase):
    """Round 2 (R3): a 204 carries no body, so one framed with a body (a length other than 0, or chunks) is no answer of a write, by the same rule as the
    connection step's HTTP boundary. The real HTTP library reads each reply from a socket that sends nothing."""

    def written(self, reply: bytes) -> str:
        wire = mock.Mock()
        wire.makefile.return_value = io.BufferedReader(io.BytesIO(reply))

        def connect(transport: http.client.HTTPConnection) -> None:
            transport.sock = wire

        client = client_module.OpenBaoClient("http://127.0.0.1:8200")
        with mock.patch.object(http.client.HTTPConnection, "connect", connect):
            try:
                client.write(ISSUED, "secret/data/services/aistor/aistor", {"user": "u", "password": "p"})
            except client_module.OpenBaoError as error:
                return str(error)
        return ""

    def test_the_body_of_a_refused_204_is_never_read(self) -> None:
        """Round 3: a reply refused for its framing is refused before its body is read, so a body that never ends holds nothing up."""
        reply = b"HTTP/1.1 204 No Content\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n"
        with mock.patch.object(http.client.HTTPResponse, "read", side_effect=TimeoutError) as read:
            self.assertIn("a 204 is framed with a body", self.written(reply))
        read.assert_not_called()

    def test_a_204_framed_with_a_body_is_no_written_secret(self) -> None:
        for label, reply in (
            ("a length and a body", b"HTTP/1.1 204 No Content\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"),
            ("a length and no body", b"HTTP/1.1 204 No Content\r\nContent-Length: 2\r\nConnection: close\r\n\r\n"),
            ("chunks", b"HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n2\r\n{}\r\n0\r\n\r\n"),
            ("chunks with no data", b"HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n0\r\n\r\n"),
        ):
            with self.subTest(label):
                self.assertNotEqual("", self.written(reply), "the write was taken")
        # Round 3 (S2): a line that is not a header ends the header block for the HTTP library, so the fields after it are hidden from it.
        written = json.dumps(written_reply()).encode()
        for label, reply in (
            ("a malformed line before a length", b"HTTP/1.1 204 No Content\r\nConnection: close\r\nmalformed header\r\nContent-Length: 2\r\n\r\n{}"),
            ("a malformed line before chunks", b"HTTP/1.1 204 No Content\r\nConnection: close\r\nmalformed header\r\nTransfer-Encoding: chunked\r\n\r\n"),
            ("a space before a colon", b"HTTP/1.1 204 No Content\r\nConnection: close\r\nContent-Length : 2\r\n\r\n{}"),
            ("a field name that is not a token", b"HTTP/1.1 204 No Content\r\nConnection: close\r\nBad(Name): synthetic\r\n\r\n"),
            (
                "a whole written version after a malformed line",
                b"HTTP/1.1 200 OK\r\nConnection: close\r\nmalformed header\r\nContent-Length: " + str(len(written)).encode() + b"\r\n\r\n" + written,
            ),
        ):
            with self.subTest(label):
                self.assertIn("the header block did not end or holds a line that is not a header", self.written(reply))
        # Round 4 (T1): a reply that ends before the empty line that closes its header block is cut, so it confirms no write.
        for label, reply in (
            ("a status line alone", b"HTTP/1.1 204 No Content\r\n"),
            ("a header and no empty line", b"HTTP/1.1 204 No Content\r\nConnection: close\r\n"),
            ("a length of 0 and no empty line", b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n"),
            ("a cut header line", b"HTTP/1.1 204 No Content\r\nConnec"),
        ):
            with self.subTest(cut=label):
                self.assertIn("the header block did not end or holds a line that is not a header", self.written(reply))
        for label, reply in (
            ("no framing", b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"),
            ("a length of 0", b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
        ):
            with self.subTest(control=label):
                self.assertEqual("", self.written(reply))


# What each answer may leave out or leave empty, written out apart from the declarations (as reply_lenient does for the setup step's replies).
OPENBAO_LENIENT = {
    "openbao.login": Lenient(
        optional=frozenset({"auth.token_policies", "auth.identity_policies"}),
        empty=frozenset(
            {"request_id", "lease_id", "auth.accessor", "auth.entity_id", "auth.token_type", "auth.policies[]", "auth.token_policies[]", "auth.metadata.*"}
        ),
    ),
    "openbao.secret": Lenient(empty=frozenset({"request_id", "lease_id", "data.data.*", "data.metadata.deletion_time"})),
    "openbao.written": Lenient(empty=frozenset({"request_id", "lease_id", "data.deletion_time"})),
    "openbao.absent": Lenient(),
}


class WholeAnswerTest(ClientCase):
    """Every mutation of each whole answer, made by the shared mutator of the setup step's declarations, is refused by the call that reads it."""

    def sweep(self, kind: str, status: int, whole: dict[str, Any], call: Any) -> None:
        self.answer(status, whole)
        call()
        count = 0
        for label, changed in mutations(client_module.REPLIES[kind], whole, OPENBAO_LENIENT[kind]):
            count += 1
            with self.subTest(kind=kind, mutation=label):
                FakeConnection.answers = []
                self.answer(status, changed)
                self.raised(call)
        self.assertGreater(count, 10)

    def test_every_mutation_of_a_login_answer_is_refused(self) -> None:
        self.sweep("openbao.login", 200, login_reply(), lambda: self.client.login("bootstrap", "a-secret-id"))

    def test_every_mutation_of_a_read_answer_is_refused(self) -> None:
        self.sweep("openbao.secret", 200, secret_reply(), lambda: self.client.read(ISSUED, "secret/data/x"))

    def test_every_mutation_of_a_write_answer_is_refused(self) -> None:
        self.sweep("openbao.written", 200, written_reply(), lambda: self.client.write(ISSUED, "secret/data/x", {"a": "b"}))

    def test_every_mutation_of_the_answer_that_no_secret_exists_is_refused(self) -> None:
        self.sweep("openbao.absent", 404, {"errors": []}, lambda: self.client.read(ISSUED, "secret/data/x"))


if __name__ == "__main__":
    unittest.main()

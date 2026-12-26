"""The host helper that renews each workload's short-lived AIStor credentials.

Each workload has its own AIStor user, whose key OpenBao keeps for the helper's own AppRole. The helper signs AIStor's STS ``AssumeRole`` with that key and
writes the session in the format of the ``credential_process`` setting. Its calls to the real OpenBao and the real AIStor are proven on the host. These cases
cover what a live run cannot readily force: a file that is missing, malformed or close to expiry, the request signature checked by a stand-in server that
derives it again from what it received, a value that a header must not carry, an answer that is not UTF-8 or not the form it should be, a workload whose key is
wrong or missing, a second run that must change nothing and the proof that the helper reaches no address but the two it is configured with.
"""

from __future__ import annotations

import hashlib
import hmac
import http.client
import http.server
import importlib.machinery
import importlib.util
import io
import json
import os
import shutil
import stat
import tempfile
import threading
import unittest
import urllib.parse
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

from tests.fast import sts_replies
from tests.fast.header_secret_support import raised_text, unsafe_values

ROLES = Path(__file__).resolve().parents[2] / "ansible" / "roles"
HELPER = ROLES / "workload_access" / "files" / "workload_credentials.py"
NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


SHARED = ROLES / "secret_files" / "module_utils" / "sts_session.py"


def load_helper() -> ModuleType:
    """The helper as the role installs it: in a folder that also holds the shared session check, which it loads by its path when it starts."""
    with tempfile.TemporaryDirectory() as folder:
        installed = Path(folder) / "workload_credentials"
        shutil.copyfile(HELPER, installed)
        shutil.copyfile(SHARED, Path(folder) / "sts_session.py")
        loader = importlib.machinery.SourceFileLoader("workload_credentials", str(installed))
        spec = importlib.util.spec_from_loader("workload_credentials", loader)
        if spec is None:
            raise ImportError(str(HELPER))
        module = importlib.util.module_from_spec(spec)
        module.__file__ = str(installed)
        loader.exec_module(module)
        return module


helper = load_helper()
KEY = {"user": "workload_bronze", "password": "example-secret-0123456789abcdef"}


def document(expires_in: timedelta) -> dict[str, object]:
    return {"Version": 1, "AccessKeyId": "A", "SecretAccessKey": "B", "SessionToken": "C", "Expiration": (NOW + expires_in).strftime("%Y-%m-%dT%H:%M:%SZ")}


class FolderTest(unittest.TestCase):
    def test_the_folder_of_a_workload_is_made_under_its_name_for_its_group_and_holds_the_credentials(self) -> None:
        """The compose service mounts ``/run/workload_access/orchestrator``, so the helper must make a folder of exactly the workload's name."""
        with (
            tempfile.TemporaryDirectory() as scratch,
            mock.patch.object(helper, "TARGET", Path(scratch)),
            mock.patch.object(helper.os, "chown") as chown,
            mock.patch.object(helper.os, "fchown") as fchown,
        ):
            helper.write_credentials("orchestrator", 20105, {"Version": 1}, CONFIGURATION)
            folder = Path(scratch) / "orchestrator"
            self.assertEqual(["credentials.json"], sorted(path.name for path in folder.iterdir()))
            self.assertEqual(0o750, folder.stat().st_mode & 0o777)
            self.assertEqual(20105, chown.call_args_list[0].args[2])
            self.assertEqual((0, 20105), fchown.call_args.args[1:])


class RenewalTest(unittest.TestCase):
    def test_fresh_credentials_are_kept(self) -> None:
        self.assertFalse(helper.needs_renewal(document(timedelta(minutes=45)), NOW))

    def test_credentials_within_the_renewal_window_are_renewed(self) -> None:
        self.assertTrue(helper.needs_renewal(document(timedelta(minutes=29)), NOW))

    def test_an_expiration_with_milliseconds_is_read_as_a_time_of_its_own(self) -> None:
        """AWS Query's time may hold milliseconds: ``.500Z`` is no malformed time, and it is not renewed at every run."""
        self.assertFalse(helper.needs_renewal({**document(timedelta(minutes=45)), "Expiration": "2026-01-01T12:45:00.500Z"}, NOW))
        self.assertTrue(helper.needs_renewal({**document(timedelta(minutes=29)), "Expiration": "2026-01-01T12:29:00.500Z"}, NOW))

    def test_an_expiration_that_is_no_date_is_renewed(self) -> None:
        for text in ("2026-02-31T13:00:00Z", "2026-01-01T25:00:00Z", "2026-01-01T13:00:00.Z", "2026-01-01T13:00:00+00:00", "2026-01-01 13:00:00Z"):
            with self.subTest(text=text):
                self.assertTrue(helper.needs_renewal({**document(timedelta(minutes=45)), "Expiration": text}, NOW))

    def test_expired_missing_and_malformed_credentials_are_renewed(self) -> None:
        self.assertTrue(helper.needs_renewal(document(timedelta(minutes=-1)), NOW))
        self.assertTrue(helper.needs_renewal(None, NOW))
        self.assertTrue(helper.needs_renewal({"Version": 1}, NOW))
        self.assertTrue(helper.needs_renewal({"Expiration": "soon"}, NOW))


class SignatureTest(unittest.TestCase):
    def test_signing_key_equals_the_documented_example(self) -> None:
        documented = "".join(["wJalrXUtnFEMI", "/K7MDENG+", "bPxRfiCY", "EXAMPLEKEY"])
        self.assertEqual(
            "f4780e2d9f65fa895f9c67b32ce1baf0b0d8a43505a000a1a9e090d414db404d", helper.signing_key(documented, "20120215", "us-east-1", "iam").hex()
        )

    def test_the_request_names_the_scope_the_host_with_its_port_and_no_session_token(self) -> None:
        headers = helper.signed_headers(KEY, "us-east-1", "127.0.0.1:9000", "Action=AssumeRole&Version=2011-06-15", NOW)
        self.assertEqual("20260101T120000Z", headers["X-Amz-Date"])
        self.assertEqual("127.0.0.1:9000", headers["Host"])
        self.assertEqual({"Content-Type", "Host", "X-Amz-Date", "Authorization"}, set(headers))
        scope = "Credential=workload_bronze/20260101/us-east-1/sts/aws4_request"
        signed = "SignedHeaders=content-type;host;x-amz-date"
        self.assertTrue(headers["Authorization"].startswith(f"AWS4-HMAC-SHA256 {scope}, {signed}, Signature="))
        self.assertNotIn(KEY["password"], json.dumps(headers))

    def test_another_key_or_body_or_time_or_host_gives_another_signature(self) -> None:
        base = helper.signed_headers(KEY, "us-east-1", "127.0.0.1:9000", "a=1", NOW)["Authorization"]
        others = [
            helper.signed_headers({**KEY, "password": "another-secret-0123456789abcdef"}, "us-east-1", "127.0.0.1:9000", "a=1", NOW),
            helper.signed_headers(KEY, "us-east-1", "127.0.0.1:9000", "a=2", NOW),
            helper.signed_headers(KEY, "us-east-1", "127.0.0.1:9000", "a=1", NOW + timedelta(seconds=1)),
            helper.signed_headers(KEY, "us-east-1", "127.0.0.1:9001", "a=1", NOW),
        ]
        for other in others:
            self.assertNotEqual(base, other["Authorization"])


class ExpirationTest(unittest.TestCase):
    """One parser reads the expiration for the response check and for the renewal, so the two cannot disagree on what a time is."""

    VALID = {
        "2026-01-01T13:00:00Z": datetime(2026, 1, 1, 13, 0, 0, tzinfo=UTC),
        "2026-01-01T13:00:00.500Z": datetime(2026, 1, 1, 13, 0, 0, 500000, tzinfo=UTC),
        "2026-01-01T13:00:00.5Z": datetime(2026, 1, 1, 13, 0, 0, 500000, tzinfo=UTC),
        "2026-01-01T13:00:00.123456789Z": datetime(2026, 1, 1, 13, 0, 0, 123456, tzinfo=UTC),
        "2028-02-29T00:00:00.000Z": datetime(2028, 2, 29, tzinfo=UTC),
    }
    INVALID = (
        "2026-02-31T13:00:00Z",
        "2026-02-29T13:00:00Z",
        "2026-04-31T13:00:00Z",
        "2026-13-01T13:00:00Z",
        "2026-01-01T24:00:00Z",
        "2026-01-01T13:60:00Z",
        "2026-01-01T13:00:00.Z",
        "2026-01-01T13:00:00.1234567890Z",
        "2026-01-01T13:00:00",
        "2026-01-01T13:00:00+00:00",
        "2026-01-01 13:00:00Z",
        "2026-01-01T13:00:00Z\n",
        "٢٠٢٦-01-01T13:00:00Z",
        "",
    )

    def test_a_time_with_or_without_milliseconds_is_read(self) -> None:
        for text, expected in self.VALID.items():
            with self.subTest(text=text):
                self.assertEqual(expected, helper.parse_expiration(text))

    def test_a_time_that_does_not_exist_or_has_another_form_is_refused(self) -> None:
        for text in self.INVALID:
            with self.subTest(text=text):
                self.assertIsNone(helper.parse_expiration(text))

    def test_the_response_check_and_the_renewal_agree_on_every_time(self) -> None:
        for text in [*self.VALID, *self.INVALID]:
            with self.subTest(text=text):
                body = sts_body(Expiration=text)
                if text in self.VALID:
                    self.assertEqual(text, helper.credential_document(body, NOW)["Expiration"])
                else:
                    self.assertRaises(helper.CredentialError, helper.credential_document, body, NOW)
                far = {"AccessKeyId": "A", "SecretAccessKey": "B", "SessionToken": "C", "Expiration": text}
                if text in self.VALID:
                    self.assertEqual(self.VALID[text] - NOW < helper.RENEW_BEFORE, helper.needs_renewal(far, NOW))
                else:
                    self.assertTrue(helper.needs_renewal(far, NOW))


class ResponseTest(unittest.TestCase):
    def test_credentials_are_read_from_the_response(self) -> None:
        fields = "<AccessKeyId>A</AccessKeyId><SecretAccessKey>B</SecretAccessKey><SessionToken>C</SessionToken><Expiration>2026-01-01T13:00:00Z</Expiration>"
        body = f"<AssumeRoleResponse><AssumeRoleResult><Credentials>{fields}</Credentials></AssumeRoleResult></AssumeRoleResponse>"
        self.assertEqual(
            {"Version": 1, "AccessKeyId": "A", "SecretAccessKey": "B", "SessionToken": "C", "Expiration": "2026-01-01T13:00:00Z"},
            helper.credential_document(body, NOW),
        )

    def test_response_without_credentials_is_refused(self) -> None:
        with self.assertRaisesRegex(helper.CredentialError, "no credentials"):
            helper.credential_document("<ErrorResponse><Error><Code>AccessDenied</Code></Error></ErrorResponse>", NOW)

    def test_a_whole_reply_of_the_documented_form_is_read_and_every_other_reply_is_refused_with_a_fixed_message(self) -> None:
        for label, body in sts_replies.WHOLE.items():
            with self.subTest(label=label), answering((200, body.encode())), mock.patch.object(helper, "received_time", return_value=sts_replies.NOW):
                self.assertEqual({"Version": 1, **sts_replies.FIELDS}, helper.assume_role(CONFIGURATION, KEY, sts_replies.NOW))
        fixed = {
            "the STS response holds no credentials",
            "the STS response's session has already ended",
            *(f"the STS response's {name} is not a valid credential value" for name in sts_replies.FIELDS),
        }
        for label, body in sts_replies.NOT_WHOLE.items():
            with self.subTest(label=label), answering((200, body.encode())), mock.patch.object(helper, "received_time", return_value=sts_replies.NOW):
                with self.assertRaises(helper.CredentialError) as caught:
                    helper.assume_role(CONFIGURATION, KEY, sts_replies.NOW)
                self.assertIn(str(caught.exception), fixed)


class ReceiptTest(unittest.TestCase):
    """A session counts as usable by the time its reply was read, never by the time its call was signed."""

    def test_a_session_that_ends_while_its_reply_is_read_is_refused_and_one_that_ends_after_is_taken(self) -> None:
        body = sts_replies.reply(sts_replies.FIELDS | {"Expiration": "2026-01-01T12:00:05Z"})
        for read_at, taken in ((sts_replies.NOW + timedelta(seconds=10), False), (sts_replies.NOW + timedelta(seconds=2), True)):
            with self.subTest(read_at=read_at), answering((200, body.encode())), mock.patch.object(helper, "received_time", return_value=read_at, create=True):
                if taken:
                    self.assertEqual("2026-01-01T12:00:05Z", helper.assume_role(CONFIGURATION, KEY, sts_replies.NOW)["Expiration"])
                else:
                    with self.assertRaises(helper.CredentialError) as caught:
                        helper.assume_role(CONFIGURATION, KEY, sts_replies.NOW)
                    self.assertEqual("the STS response's session has already ended", str(caught.exception))


class SharedSessionCheckTest(unittest.TestCase):
    """The helper and the deploy's sign-in check take a session through one check, so a session that one refuses the other never takes."""

    def test_the_helper_and_the_sign_in_check_both_use_the_one_shared_session_check(self) -> None:
        loaded, installed = Path(str(helper.sts_session.__file__)), Path(str(helper.__file__))
        self.assertEqual("sts_session.py", loaded.name)
        self.assertEqual(installed.resolve().parent, loaded.resolve().parent, "the helper loads the check that is installed beside it")
        self.assertIs(helper.sts_session.checked_session, helper.checked_session)
        module = (ROLES / "compose_stack" / "library" / "aistor_workload_users.py").read_text()
        self.assertIn("from ansible.module_utils.sts_session import", module)
        for source in (module, HELPER.read_text()):
            self.assertNotIn("EXPIRATION_FORM = ", source)
            self.assertNotIn("def parse_expiration", source)


PLANTED_MARKER = "planted-credential-value"
STS_FIELDS = {
    "AccessKeyId": "ASIAEXAMPLE",
    "SecretAccessKey": "".join(["wJalr", "/K7MDENG", "+bPxRfiCY"]),
    "SessionToken": "".join(["IQoJb3Jp", "/Z2luX2Vj", "+Ez=="]),
    "Expiration": "2026-01-01T13:00:00Z",
}


def signed_with(field: str, value: object) -> dict[str, str]:
    """The signed headers of the example key with ``field`` set to ``value``, which may not be text."""
    headers: dict[str, str] = helper.signed_headers({**KEY, field: value}, "us-east-1", "127.0.0.1:9000", "Action=AssumeRole", NOW)
    return headers


def sts_body(**changes: str) -> str:
    fields = "".join(f"<{name}>{value}</{name}>" for name, value in (STS_FIELDS | changes).items())
    return f"<AssumeRoleResponse><AssumeRoleResult><Credentials>{fields}</Credentials></AssumeRoleResult></AssumeRoleResponse>"


class HeaderValueTest(unittest.TestCase):
    """A key value goes into a header only when it is of the closed form, and no error holds a refused value."""

    def assert_refused(self, message: str, call: Callable[[], object], raiser: str) -> None:
        """The call raises the fixed ``message``, its traceback (read inside the handler) names ``raiser`` and nothing of it holds the planted value."""
        error, text = raised_text(call, helper.CredentialError, raiser)
        self.assertEqual(message, str(error))
        self.assertNotIn(PLANTED_MARKER, text)

    def test_the_user_and_the_password_of_a_key_are_refused_in_any_unsafe_form_before_a_header_is_made(self) -> None:
        for field in ("user", "password"):
            for name, value in unsafe_values(PLANTED_MARKER).items():
                with self.subTest(field=field, character=name):
                    self.assert_refused(f"the workload's AIStor {field} is not a valid credential value", partial(signed_with, field, value), "key_value")

    def test_a_key_value_that_is_not_text_or_is_empty_or_too_short_is_refused_the_same_way(self) -> None:
        for field, value in (("user", 5), ("user", None), ("user", ""), ("password", ["x"]), ("password", ""), ("password", "short"), ("user", "ab")):
            with self.subTest(field=field, value=value):
                self.assert_refused(f"the workload's AIStor {field} is not a valid credential value", partial(signed_with, field, value), "key_value")

    def test_a_key_of_the_closed_form_is_signed(self) -> None:
        headers = helper.signed_headers(KEY, "us-east-1", "127.0.0.1:9000", "Action=AssumeRole", NOW)
        self.assertIn("Credential=workload_bronze/", headers["Authorization"])

    def test_a_value_of_the_sts_response_with_a_character_a_header_cannot_hold_is_refused_and_no_error_holds_it(self) -> None:
        for field in ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration"):
            for name, value in unsafe_values(PLANTED_MARKER).items():
                # A character that XML does not allow there (``<``, ``&``, NUL) makes the reply no document, so it holds no credentials.
                with self.subTest(field=field, character=name):
                    error, text = raised_text(
                        partial(helper.credential_document, sts_body(**{field: value}), NOW), helper.CredentialError, "credential_document"
                    )
                    self.assertIn(str(error), {"the STS response holds no credentials", f"the STS response's {field} is not a valid credential value"})
                    self.assertNotIn(PLANTED_MARKER, text)

    def test_an_expiration_that_is_not_a_time_is_refused_and_a_credential_of_the_safe_form_is_kept(self) -> None:
        self.assert_refused(
            "the STS response's Expiration is not a valid credential value",
            partial(helper.credential_document, sts_body(Expiration="soon"), NOW),
            "credential_document",
        )
        self.assertEqual({"Version": 1, **STS_FIELDS}, helper.credential_document(sts_body(), NOW))


class FakeConnection:
    """An HTTP connection that sends nothing: each connection answers with the next ``(status, body bytes)`` of ``answers``."""

    answers: list[tuple[int, bytes]] = []
    sent: list[tuple[str, str, dict[str, str]]] = []

    def __init__(self, host: str, port: int | None = None, timeout: float | None = None) -> None:
        pass

    def request(self, method: str, path: str, body: str | None = None, headers: dict[str, str] | None = None) -> None:
        self.sent.append((method, path, headers or {}))

    def getresponse(self) -> Any:
        status, body = self.answers.pop(0)
        return mock.Mock(status=status, read=lambda: body)

    def close(self) -> None:
        pass


def answering(*answers: tuple[int, bytes]) -> mock._patch[Any]:
    FakeConnection.answers = list(answers)
    FakeConnection.sent = []
    return mock.patch.multiple(helper.http.client, HTTPConnection=FakeConnection)


NOT_UTF8 = PLANTED_MARKER.encode() + b"\xff\xfe"
CONFIGURATION = {
    "endpoint": "127.0.0.1:9000",
    "region": "us-east-1",
    "openbao_address": "http://127.0.0.1:8200",
    "openbao_role": "workload_access",
    "secret_id_file": "",
}
LOGIN = json.dumps({"auth": {"client_token": "tok-abc_123"}})
ENTRY = json.dumps({"data": {"data": KEY}})


class AnswerTextTest(unittest.TestCase):
    """An answer that is not UTF-8 or not the JSON that it should be raises a fixed error after the parser's handler, with no part of the answer."""

    def refused(self, message: str, call: Callable[[], object], raiser: str) -> None:
        error, text = raised_text(call, helper.CredentialError, raiser)
        self.assertEqual(message, str(error))
        self.assertNotIn(PLANTED_MARKER, text)
        self.assertIsNone(error.__cause__)
        self.assertIsNone(error.__context__, "the error was raised inside the handler of the parser's error, whose arguments hold the answer")

    def test_an_openbao_answer_that_is_not_utf_8_is_refused(self) -> None:
        for status in (200, 403):
            with self.subTest(status=status), answering((status, NOT_UTF8)):
                call = partial(helper.openbao_call, "http://127.0.0.1:8200", "GET", "secret/data/x", "tok-abc_123")
                if status == 200:
                    self.refused("OpenBao answered text that is not UTF-8", call, "decoded")
                else:
                    self.assertRaises(helper.CredentialError, call)

    def test_an_openbao_document_that_is_cut_short_or_is_no_object_is_refused(self) -> None:
        for what, text in {
            "cut short": ENTRY[:20],
            "empty": "",
            "a list": json.dumps([PLANTED_MARKER]),
            "a text": json.dumps(PLANTED_MARKER),
            "a number": "5",
            "null": "null",
        }.items():
            with self.subTest(document=what), answering((200, text.encode())):
                self.refused(
                    "OpenBao answered a document that is not a JSON object",
                    partial(helper.openbao_call, "http://127.0.0.1:8200", "GET", "secret/data/x"),
                    "json_object",
                )

    def test_a_cut_short_document_that_holds_the_planted_value_does_not_reach_the_error(self) -> None:
        cut = '{"data": {"user": "' + PLANTED_MARKER + '", "pass'
        with answering((200, cut.encode())):
            self.refused(
                "OpenBao answered a document that is not a JSON object",
                partial(helper.openbao_call, "http://127.0.0.1:8200", "GET", "secret/data/x"),
                "json_object",
            )

    def test_a_token_that_is_not_of_the_token_form_is_refused_before_it_is_sent(self) -> None:
        for name, value in unsafe_values(PLANTED_MARKER).items():
            with self.subTest(character=name), answering() as _:
                self.refused(
                    "OpenBao answered a token that is not a valid token",
                    partial(helper.openbao_call, "http://127.0.0.1:8200", "GET", "x", value),
                    "openbao_call",
                )
            self.assertEqual([], FakeConnection.sent)

    def test_an_openbao_address_that_is_not_plain_http_is_refused(self) -> None:
        for address in ("https://127.0.0.1:8200", "127.0.0.1:8200", "http://", ""):
            with self.subTest(address=address), self.assertRaises(helper.CredentialError):
                helper.openbao_call(address, "GET", "x")

    def test_an_sts_answer_that_is_not_utf_8_is_refused_whatever_its_status(self) -> None:
        for status in (200, 403):
            with self.subTest(status=status), answering((status, NOT_UTF8)):
                self.refused("STS answered text that is not UTF-8", partial(helper.assume_role, CONFIGURATION, KEY, NOW), "decoded")

    def test_an_sts_refusal_names_the_code_and_nothing_else(self) -> None:
        body = f"<ErrorResponse><Error><Code>SignatureDoesNotMatch</Code><Message>{PLANTED_MARKER}</Message></Error></ErrorResponse>"
        with answering((403, body.encode())):
            error, text = raised_text(partial(helper.assume_role, CONFIGURATION, KEY, NOW), helper.CredentialError, "assume_role")
        self.assertEqual("STS refused the session: SignatureDoesNotMatch", str(error))
        self.assertNotIn(PLANTED_MARKER, text)

    def test_an_sts_refusal_with_a_code_that_is_not_on_the_fixed_list_names_the_status_and_not_the_code(self) -> None:
        planted = "PlantedCredentialValue"
        for status in (400, 403, 500):
            body = f"<ErrorResponse><Error><Code>{planted}</Code></Error></ErrorResponse>"
            with self.subTest(status=status), answering((status, body.encode())):
                error, text = raised_text(partial(helper.assume_role, CONFIGURATION, KEY, NOW), helper.CredentialError, "assume_role")
            self.assertEqual(f"STS refused the session with HTTP status {status}", str(error))
            self.assertNotIn(planted, text)

    def test_an_sts_answer_of_credentials_is_read(self) -> None:
        with answering((200, sts_body().encode())), mock.patch.object(helper, "received_time", return_value=NOW):
            got = helper.assume_role(CONFIGURATION, KEY, NOW)
        self.assertEqual({"Version": 1, **STS_FIELDS}, got)
        ((method, path, headers),) = FakeConnection.sent
        self.assertEqual(("POST", "/"), (method, path))
        self.assertEqual("127.0.0.1:9000", headers["Host"])

    def test_an_endpoint_that_is_not_a_host_and_a_port_is_refused_before_any_request(self) -> None:
        for endpoint in ("https://127.0.0.1:9000", "127.0.0.1", "169.254.169.254:80/latest", "", "a b:9000"):
            with self.subTest(endpoint=endpoint), answering() as _, self.assertRaises(helper.CredentialError):
                helper.assume_role({**CONFIGURATION, "endpoint": endpoint}, KEY, NOW)
            self.assertEqual([], FakeConnection.sent)


class BrokenConnection:
    """A connection whose reply breaks the HTTP parser or the socket in one of the ways of the standard library, each with the planted marker in its text."""

    error: BaseException = http.client.BadStatusLine(PLANTED_MARKER)
    at = "getresponse"

    def __init__(self, host: str, port: int | None = None, timeout: float | None = None) -> None:
        pass

    def request(self, method: str, path: str, body: str | None = None, headers: dict[str, str] | None = None) -> None:
        if self.at == "request":
            raise self.error

    def getresponse(self) -> Any:
        raise self.error

    def close(self) -> None:
        pass


PARSER_FAILURES: dict[str, BaseException] = {
    "a status line": http.client.BadStatusLine(PLANTED_MARKER),
    "a short body": http.client.IncompleteRead(PLANTED_MARKER.encode()),
    "a closed connection": http.client.RemoteDisconnected(PLANTED_MARKER),
    "a header line that is too long": http.client.LineTooLong(PLANTED_MARKER),
    "a header count": http.client.HTTPException(PLANTED_MARKER),
    "a socket timeout": TimeoutError(PLANTED_MARKER),
    "a refused connection": ConnectionRefusedError(111, PLANTED_MARKER),
    "a reset": ConnectionResetError(104, PLANTED_MARKER),
}


class ParserFailureTest(unittest.TestCase):
    """A failure of the HTTP parser or of the socket at either endpoint is a fixed message that holds no text of the reply or of the library's error."""

    def failure(self, call: Callable[[], object], raiser: str) -> tuple[Any, str]:
        return raised_text(call, helper.CredentialError, raiser)

    def test_openbao_gives_a_fixed_message_for_every_parser_or_socket_failure(self) -> None:
        for label, error in PARSER_FAILURES.items():
            for at in ("request", "getresponse"):
                with (
                    self.subTest(label=label, at=at),
                    mock.patch.multiple(helper.http.client, HTTPConnection=BrokenConnection),
                    mock.patch.object(BrokenConnection, "error", error),
                    mock.patch.object(BrokenConnection, "at", at),
                ):
                    caught, text = self.failure(partial(helper.openbao_call, "http://127.0.0.1:8200", "GET", "secret/data/x", "tok-abc_123"), "openbao_call")
                    self.assertEqual("OpenBao gave no usable answer to GET secret", str(caught))
                    self.assertNotIn(PLANTED_MARKER, text)
                    self.assertIsNone(caught.__cause__)
                    self.assertIsNone(caught.__context__)

    def test_sts_gives_a_fixed_message_for_every_parser_or_socket_failure(self) -> None:
        for label, error in PARSER_FAILURES.items():
            for at in ("request", "getresponse"):
                with (
                    self.subTest(label=label, at=at),
                    mock.patch.multiple(helper.http.client, HTTPConnection=BrokenConnection),
                    mock.patch.object(BrokenConnection, "error", error),
                    mock.patch.object(BrokenConnection, "at", at),
                ):
                    caught, text = self.failure(partial(helper.assume_role, CONFIGURATION, KEY, NOW), "assume_role")
                    self.assertEqual("STS gave no usable answer", str(caught))
                    self.assertNotIn(PLANTED_MARKER, text)
                    self.assertIsNone(caught.__cause__)
                    self.assertIsNone(caught.__context__)

    def test_a_run_whose_endpoint_breaks_prints_no_text_of_the_failure_and_names_the_workload(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            configuration = Path(scratch) / "workloads.json"
            secret_file = Path(scratch) / "secret_id"
            secret_file.write_text("example-secret-id\n")
            configuration.write_text(json.dumps({**CONFIGURATION, "secret_id_file": str(secret_file), "workloads": [{"name": "bronze", "gid": 1}]}))
            for error in PARSER_FAILURES.values():
                with (
                    mock.patch.multiple(helper.http.client, HTTPConnection=BrokenConnection),
                    mock.patch.object(BrokenConnection, "error", error),
                    mock.patch.object(BrokenConnection, "at", "getresponse"),
                    mock.patch.object(helper, "CONFIGURATION", configuration),
                    mock.patch.object(helper, "TARGET", Path(scratch) / "run"),
                    mock.patch.object(helper.sys, "stderr", io.StringIO()) as stderr,
                ):
                    self.assertEqual(1, helper.main())
                    self.assertNotIn(PLANTED_MARKER, stderr.getvalue())
                    self.assertIn("cannot read the workload keys: OpenBao gave no usable answer", stderr.getvalue())


class WriteTest(unittest.TestCase):
    """The credentials go into a file that this run created, with its group and mode set on the open descriptor and never wider than that mode."""

    def written(self, scratch: str, name: str = "orchestrator") -> Path:
        return Path(scratch) / name

    def write(self, scratch: str, document: dict[str, Any] | None = None) -> None:
        with mock.patch.object(helper, "TARGET", Path(scratch)), mock.patch.object(helper.os, "chown"), mock.patch.object(helper.os, "fchown"):
            helper.write_group_file("orchestrator", os.getgid(), "credentials.json", document or {"Version": 1})

    def test_the_file_has_the_mode_of_the_group_whatever_the_umask(self) -> None:
        for umask in (0o000, 0o027, 0o077):
            with self.subTest(umask=oct(umask)), tempfile.TemporaryDirectory() as scratch:
                previous = os.umask(umask)
                self.addCleanup(os.umask, previous)
                self.write(scratch)
                os.umask(previous)
                self.assertEqual(0o640, stat.S_IMODE((self.written(scratch) / "credentials.json").stat().st_mode))

    def test_the_partial_file_is_created_exclusively_with_the_mode_and_its_group_is_set_on_the_descriptor(self) -> None:
        calls: list[tuple[str, int, int]] = []
        real_open = os.open

        def recording_open(path: Any, flags: int, mode: int = 0o777) -> int:
            calls.append((Path(path).name, flags, mode))
            return real_open(path, flags, mode)

        with (
            tempfile.TemporaryDirectory() as scratch,
            mock.patch.object(helper, "TARGET", Path(scratch)),
            mock.patch.object(helper.os, "chown") as chown,
            mock.patch.object(helper.os, "fchown") as fchown,
            mock.patch.object(helper.os, "open", recording_open),
        ):
            helper.write_credentials("orchestrator", 20105, {"Version": 1}, CONFIGURATION)
        ((name, flags, mode),) = calls
        self.assertEqual("credentials.json.partial", name)
        self.assertEqual(os.O_CREAT | os.O_EXCL | os.O_WRONLY, flags & (os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND))
        self.assertEqual(0o640, mode)
        self.assertEqual((0, 20105), fchown.call_args.args[1:])
        self.assertEqual(1, chown.call_count, "only the folder is given to the group by its path")

    def test_a_partial_file_that_is_a_link_is_replaced_and_the_file_that_it_points_to_is_not_written(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            elsewhere = Path(scratch) / "elsewhere"
            elsewhere.write_text("kept")
            folder = self.written(scratch)
            folder.mkdir(mode=0o750)
            (folder / "credentials.json.partial").symlink_to(elsewhere)
            self.write(scratch, {"Version": 1})
            self.assertEqual("kept", elsewhere.read_text())
            self.assertEqual({"Version": 1}, json.loads((folder / "credentials.json").read_text()))
            self.assertEqual(["credentials.json"], sorted(path.name for path in folder.iterdir()))
            self.assertFalse((folder / "credentials.json").is_symlink())

    def test_a_partial_file_that_an_earlier_run_left_is_replaced_and_no_old_text_is_kept(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = self.written(scratch)
            folder.mkdir(mode=0o750)
            (folder / "credentials.json.partial").write_text("old text that is longer than the document " * 5)
            self.write(scratch, {"Version": 1})
            self.assertEqual('{"Version": 1}', (folder / "credentials.json").read_text())

    def test_a_failed_write_leaves_no_partial_file_and_keeps_the_credentials_that_were_there(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = self.written(scratch)
            folder.mkdir(mode=0o750)
            (folder / "credentials.json").write_text('{"Version": 1}')
            with (
                mock.patch.object(helper, "TARGET", Path(scratch)),
                mock.patch.object(helper.os, "chown"),
                mock.patch.object(helper.os, "fchown", side_effect=PermissionError("not allowed")),
                self.assertRaises(PermissionError),
            ):
                helper.write_credentials("orchestrator", os.getgid(), {"Version": 2}, CONFIGURATION)
            self.assertEqual(["credentials.json"], sorted(path.name for path in folder.iterdir()))
            self.assertEqual('{"Version": 1}', (folder / "credentials.json").read_text())


LOGIN_ID = "example-secret-id-0123456789"


def derived_signature(secret: str, request: http.server.BaseHTTPRequestHandler, body: bytes, authorization: str) -> str:
    """What a server derives again from the request it received, with its own copy of the secret: the check that the helper signed what it sent."""
    fields = dict(part.strip().split("=", 1) for part in authorization.split(" ", 1)[1].split(","))
    date, region, service = fields["Credential"].split("/")[1:4]
    names = fields["SignedHeaders"].split(";")
    stamp = request.headers["X-Amz-Date"]
    lines = ["POST", "/", ""] + [f"{name}:{request.headers[name]}" for name in names] + ["", fields["SignedHeaders"], hashlib.sha256(body).hexdigest()]
    to_sign = "\n".join(["AWS4-HMAC-SHA256", stamp, f"{date}/{region}/{service}/aws4_request", hashlib.sha256("\n".join(lines).encode()).hexdigest()])
    key = ("AWS4" + secret).encode()
    for part in (date, region, service, "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    return hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()


class StandIn(http.server.ThreadingHTTPServer):
    """One local server for a test: AIStor's STS or OpenBao, with a log of what it was asked."""

    daemon_threads = True

    def __init__(self, handler: type[http.server.BaseHTTPRequestHandler]) -> None:
        super().__init__(("127.0.0.1", 0), handler)
        self.log: list[tuple[str, str]] = []
        self.secrets: dict[str, str] = {}
        self.entries: dict[str, Any] = {}
        self.session_name = "tok-abc_123"

    @property
    def port(self) -> int:
        return int(self.server_address[1])


class AistorHandler(http.server.BaseHTTPRequestHandler):
    server: StandIn

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers["Content-Length"]))
        authorization = self.headers.get("Authorization", "")
        user = authorization.split("Credential=", 1)[-1].split("/", 1)[0]
        form = urllib.parse.parse_qs(body.decode())
        secret = self.server.secrets.get(user)
        signature = authorization.rsplit("Signature=", 1)[-1]
        if secret is None or form.get("Action") != ["AssumeRole"] or derived_signature(secret, self, body, authorization) != signature:
            self.server.log.append(("refused", user))
            self.reply(403, "<ErrorResponse><Error><Code>SignatureDoesNotMatch</Code></Error></ErrorResponse>")
            return
        self.server.log.append(("session", user))
        expiry = (datetime.now(UTC) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        fields = {"AccessKeyId": f"sess-{user}", "SecretAccessKey": f"secret-of-{user}", "SessionToken": f"token-of-{user}", "Expiration": expiry}
        self.reply(
            200,
            "<AssumeRoleResponse><AssumeRoleResult><Credentials>"
            + "".join(f"<{k}>{v}</{k}>" for k, v in fields.items())
            + "</Credentials></AssumeRoleResult></AssumeRoleResponse>",
        )

    def reply(self, status: int, text: str) -> None:
        data = text.encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class OpenBaoHandler(http.server.BaseHTTPRequestHandler):
    server: StandIn

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def reply(self, status: int, document: dict[str, Any]) -> None:
        data = json.dumps(document).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self) -> None:
        sent = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.log.append(("login", self.path))
        if self.path == "/v1/auth/approle/login" and sent == {"role_id": "workload_access", "secret_id": LOGIN_ID}:
            self.reply(200, {"auth": {"client_token": self.server.session_name}})
        else:
            self.reply(403, {"errors": ["permission denied"]})

    def do_GET(self) -> None:
        self.server.log.append(("read", self.path))
        name = self.path.rsplit("/", 1)[-1]
        if self.headers.get("X-Vault-Token") != self.server.session_name or name not in self.server.entries:
            self.reply(404, {"errors": []})
        else:
            self.reply(200, {"data": {"data": self.server.entries[name]}})


class EndToEndTest(unittest.TestCase):
    """The helper's whole run against two local servers that speak OpenBao's login and read and AIStor's ``AssumeRole``."""

    def setUp(self) -> None:
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.aistor, self.openbao = StandIn(AistorHandler), StandIn(OpenBaoHandler)
        for server in (self.aistor, self.openbao):
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            self.addCleanup(thread.join, 5)
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
        root = Path(self.scratch.name)
        (root / "secret_id").write_text(LOGIN_ID + "\n")
        self.names = ["bronze", "silver"]
        for name in self.names:
            secret = f"example-secret-of-{name}-0123456789"
            self.aistor.secrets[f"workload_{name}"] = secret
            self.openbao.entries[name] = {"user": f"workload_{name}", "password": secret}
        self.write_configuration()
        self.stdout, self.stderr = io.StringIO(), io.StringIO()
        for patch in (
            mock.patch.object(helper, "CONFIGURATION", root / "workloads.json"),
            mock.patch.object(helper, "TARGET", root / "run"),
            mock.patch.object(helper.os, "chown"),
            mock.patch.object(helper.os, "fchown"),
            mock.patch.object(helper.sys, "stdout", self.stdout),
            mock.patch.object(helper.sys, "stderr", self.stderr),
        ):
            patch.start()
            self.addCleanup(patch.stop)
        previous = os.umask(0o027)
        self.addCleanup(os.umask, previous)

    def write_configuration(self) -> None:
        root = Path(self.scratch.name)
        document = {
            **CONFIGURATION,
            "endpoint": f"127.0.0.1:{self.aistor.port}",
            "openbao_address": f"http://127.0.0.1:{self.openbao.port}",
            "secret_id_file": str(root / "secret_id"),
            "workloads": [{"name": name, "gid": os.getgid()} for name in self.names],
        }
        (root / "workloads.json").write_text(json.dumps(document))

    def credentials(self, name: str) -> dict[str, Any]:
        document: dict[str, Any] = json.loads((Path(self.scratch.name) / "run" / name / "credentials.json").read_text())
        return document

    def test_each_workload_gets_a_session_of_its_own_user_that_the_server_checked_against_its_own_secret(self) -> None:
        self.assertEqual(0, helper.main())
        self.assertEqual([("session", "workload_bronze"), ("session", "workload_silver")], sorted(self.aistor.log))
        for name in self.names:
            document = self.credentials(name)
            self.assertEqual(f"sess-workload_{name}", document["AccessKeyId"])
            self.assertEqual(1, document["Version"])
            path = Path(self.scratch.name) / "run" / name / "credentials.json"
            self.assertEqual(0o640, stat.S_IMODE(path.stat().st_mode))
        self.assertEqual(1, [kind for kind, _ in self.openbao.log].count("login"))
        self.assertEqual(
            ["/v1/secret/data/services/workload_access/bronze", "/v1/secret/data/services/workload_access/silver"],
            sorted(path for kind, path in self.openbao.log if kind == "read"),
        )

    def test_the_key_of_the_user_is_in_no_file_and_no_output(self) -> None:
        self.assertEqual(0, helper.main())
        for name in self.names:
            secret = self.aistor.secrets[f"workload_{name}"]
            self.assertNotIn(secret, json.dumps(self.credentials(name)))
            self.assertNotIn(secret, self.stdout.getvalue() + self.stderr.getvalue())

    def test_a_second_run_with_fresh_credentials_asks_nobody(self) -> None:
        self.assertEqual(0, helper.main())
        before = (list(self.aistor.log), list(self.openbao.log))
        self.assertEqual(0, helper.main())
        self.assertEqual(before, (self.aistor.log, self.openbao.log))
        self.assertIn("no workload needs new credentials", self.stdout.getvalue())

    def test_only_the_workload_whose_credentials_are_due_is_renewed(self) -> None:
        self.assertEqual(0, helper.main())
        path = Path(self.scratch.name) / "run" / "silver" / "credentials.json"
        path.write_text(json.dumps({**self.credentials("silver"), "Expiration": (datetime.now(UTC) + timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")}))
        self.aistor.log.clear()
        self.assertEqual(0, helper.main())
        self.assertEqual([("session", "workload_silver")], self.aistor.log)

    def test_a_workload_whose_key_is_wrong_fails_alone_with_the_code_and_leaves_no_credentials(self) -> None:
        self.openbao.entries["silver"] = {"user": "workload_silver", "password": "example-wrong-secret-0123456789"}
        self.assertEqual(1, helper.main())
        self.assertIn("silver: STS refused the session: SignatureDoesNotMatch", self.stderr.getvalue())
        self.assertNotIn("example-wrong-secret", self.stderr.getvalue())
        self.assertEqual("sess-workload_bronze", self.credentials("bronze")["AccessKeyId"])
        self.assertFalse((Path(self.scratch.name) / "run" / "silver" / "credentials.json").exists())

    def test_a_workload_with_no_key_in_openbao_fails_alone(self) -> None:
        del self.openbao.entries["silver"]
        self.assertEqual(1, helper.main())
        self.assertIn("silver: OpenBao holds no key of this workload", self.stderr.getvalue())
        self.assertEqual([("session", "workload_bronze")], self.aistor.log)

    def test_a_key_that_is_not_of_the_closed_form_is_refused_before_any_request_for_it(self) -> None:
        self.openbao.entries["silver"] = {"user": "workload_silver", "password": f"{PLANTED_MARKER}\nX-Injected: 1"}
        self.assertEqual(1, helper.main())
        self.assertIn("silver: the workload's AIStor password is not a valid credential value", self.stderr.getvalue())
        self.assertNotIn(PLANTED_MARKER, self.stderr.getvalue())
        self.assertEqual([("session", "workload_bronze")], self.aistor.log)

    def test_a_wrong_secret_id_stops_the_run_before_any_session_is_asked_for(self) -> None:
        (Path(self.scratch.name) / "secret_id").write_text("example-other-secret-id\n")
        self.assertEqual(1, helper.main())
        self.assertIn("cannot read the workload keys", self.stderr.getvalue())
        self.assertEqual([], self.aistor.log)
        self.assertFalse((Path(self.scratch.name) / "run").exists())

    def test_a_login_answer_with_no_token_stops_the_run_before_any_read_or_session(self) -> None:
        self.openbao.session_name = None  # type: ignore[assignment]
        self.assertEqual(1, helper.main())
        self.assertIn("OpenBao answered a login with no token", self.stderr.getvalue())
        self.assertEqual([], self.aistor.log)
        self.assertEqual([("login", "/v1/auth/approle/login")], self.openbao.log)

    def cached(self, name: str, **binding: Any) -> None:
        """A session that is valid for an hour in the credential file of ``name``, with the binding fields that ``binding`` gives (none when it is empty)."""
        folder = Path(self.scratch.name) / "run" / name
        folder.mkdir(parents=True, exist_ok=True)
        expiry = (datetime.now(UTC) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        fields = {"Version": 1, "AccessKeyId": "ASIAOLDAWS", "SecretAccessKey": "old", "SessionToken": "old", "Expiration": expiry}
        (folder / "credentials.json").write_text(json.dumps(fields | binding))

    def test_a_valid_session_of_the_old_aws_form_with_no_binding_is_renewed_from_aistor(self) -> None:
        for name in self.names:
            self.cached(name)
        self.assertEqual(0, helper.main())
        self.assertEqual([("session", "workload_bronze"), ("session", "workload_silver")], sorted(self.aistor.log))
        self.assertEqual("sess-workload_bronze", self.credentials("bronze")["AccessKeyId"])

    def test_a_valid_session_that_another_issuer_or_another_workload_made_is_renewed(self) -> None:
        issuer = f"127.0.0.1:{self.aistor.port}"
        self.cached("bronze", Issuer="127.0.0.1:1", Workload="bronze")
        self.cached("silver", Issuer=issuer, Workload="bronze")
        self.assertEqual(0, helper.main())
        self.assertEqual([("session", "workload_bronze"), ("session", "workload_silver")], sorted(self.aistor.log))

    def test_a_valid_session_that_this_issuer_made_for_this_workload_is_kept(self) -> None:
        issuer = f"127.0.0.1:{self.aistor.port}"
        for name in self.names:
            self.cached(name, Issuer=issuer, Workload=name)
        self.assertEqual(0, helper.main())
        self.assertEqual([], self.aistor.log)
        self.assertEqual("ASIAOLDAWS", self.credentials("bronze")["AccessKeyId"])

    def test_the_binding_is_written_in_the_session_s_own_document_and_in_no_file_beside_it(self) -> None:
        self.assertEqual(0, helper.main())
        for name in self.names:
            document = self.credentials(name)
            self.assertEqual((f"127.0.0.1:{self.aistor.port}", name), (document["Issuer"], document["Workload"]))
            self.assertEqual(["credentials.json"], sorted(path.name for path in (Path(self.scratch.name) / "run" / name).iterdir()))

    def test_a_session_that_the_earlier_aws_helper_wrote_over_a_bound_one_on_a_rollback_is_renewed(self) -> None:
        self.assertEqual(0, helper.main())
        issuer = f"127.0.0.1:{self.aistor.port}"
        for name in self.names:
            # On a rollback the earlier AWS helper writes its own whole document over the file, with no binding fields.
            self.cached(name)
        self.aistor.log.clear()
        self.assertEqual(0, helper.main())
        self.assertEqual([("session", "workload_bronze"), ("session", "workload_silver")], sorted(self.aistor.log))
        for name in self.names:
            document = self.credentials(name)
            self.assertEqual((f"sess-workload_{name}", issuer, name), (document["AccessKeyId"], document["Issuer"], document["Workload"]))

    def test_a_failed_renewal_leaves_no_binding_so_an_old_session_is_never_taken_for_aistor_s_at_the_next_run(self) -> None:
        self.cached("bronze")
        self.openbao.entries["bronze"] = {"user": "workload_bronze", "password": "example-wrong-secret-0123456789"}
        self.assertEqual(1, helper.main())
        self.assertNotIn("Issuer", self.credentials("bronze"))
        self.openbao.entries["bronze"] = {"user": "workload_bronze", "password": self.aistor.secrets["workload_bronze"]}
        self.aistor.log.clear()
        self.assertEqual(0, helper.main())
        self.assertIn(("session", "workload_bronze"), self.aistor.log)

    def test_a_key_that_belongs_to_another_workload_is_refused_before_anything_is_signed_with_it(self) -> None:
        self.openbao.entries["bronze"] = dict(self.openbao.entries["silver"])
        self.assertEqual(1, helper.main())
        self.assertIn("bronze: the key that OpenBao holds for this workload belongs to another user", self.stderr.getvalue())
        self.assertEqual([("session", "workload_silver")], self.aistor.log)
        self.assertFalse((Path(self.scratch.name) / "run" / "bronze" / "credentials.json").exists())

    def test_a_missing_secret_id_file_stops_the_run_with_a_fixed_message(self) -> None:
        (Path(self.scratch.name) / "secret_id").unlink()
        self.assertEqual(1, helper.main())
        self.assertIn("the OpenBao secret ID file cannot be read", self.stderr.getvalue())

    def test_the_helper_reaches_no_address_but_the_two_of_its_configuration(self) -> None:
        reached: set[tuple[str, int | None]] = set()
        real = http.client.HTTPConnection

        class Recording(real):  # type: ignore[valid-type, misc]
            def __init__(self, host: str, port: int | None = None, *args: Any, **kwargs: Any) -> None:
                reached.add((host, port))
                super().__init__(host, port, *args, **kwargs)

        with (
            mock.patch.object(helper.http.client, "HTTPConnection", Recording),
            mock.patch.object(helper.http.client, "HTTPSConnection", side_effect=AssertionError("a TLS call")),
        ):
            self.assertEqual(0, helper.main())
        self.assertEqual({("127.0.0.1", self.aistor.port), ("127.0.0.1", self.openbao.port)}, reached)


if __name__ == "__main__":
    unittest.main()

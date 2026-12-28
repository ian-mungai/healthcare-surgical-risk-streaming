"""The launcher's intake gives the host's OpenBao each declared external secret that is still empty there, from the source that .env names.

The host's side is the real intake script run against the stand-in server, so a case covers the whole path from the source to the stored value.
Both source kinds are covered (the owner's local OpenBao and the answer of a prompt; the hidden prompt itself has its own tests in ``test_timed_prompt.py``).
The values are synthetic markers; each case looks for them in every output and every error text.
"""

from __future__ import annotations

import http.server
import io
import json
import tempfile
import threading
import time
from collections.abc import Callable
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.infra import external_intake
from scripts.infra.external_intake import IntakeError, Session, TimedSource
from scripts.process import Deadline
from tests.fast.ansible_paths import shared_module
from tests.fast.external_intake_constants import NAME, VALUE
from tests.slow.openbao_stand_in import Role, StandIn
from tests.slow.test_external_intake_script import ADMIN_MARKER, LIST, OTHER, Case

OWNER_MARKER = "owner-login-marker-that-must-not-leak"


def declared() -> list[Any]:
    return list(shared_module("external_secrets").parse_external(LIST.read_text()))


def answering(answer: str) -> TimedSource:
    """A source that gives the text of an answer, as a prompt does after the ready line."""
    return lambda item, deadline: answer.strip()


def replying(reply: tuple[int, str]) -> Session:
    return lambda name, document: reply


class IntakeCase(Case):
    def setUp(self) -> None:
        super().setUp()
        self.sent: list[str] = []

    def session(self, name: str, make: Callable[[Deadline], str]) -> tuple[int, str]:
        """One session with the real script: the document is made, as in the launcher, only when the session has started and the script is ready."""
        document = make(Deadline(time.monotonic() + 30))
        self.sent.append(document)
        code, out, _ = self.run_script(None, raw=document.encode())
        return code, out

    def intake(self, source: TimedSource) -> str:
        out, error = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(error):
            external_intake.run_intake(declared(), self.session, self.session, source, external_intake.write_line)
        return out.getvalue() + error.getvalue()


class PromptSourceTest(IntakeCase):
    def test_an_empty_host_gets_the_value_from_the_prompt_once_and_a_second_run_asks_for_nothing(self) -> None:
        prompt = mock.Mock(return_value=VALUE)

        def source(item: Any, deadline: Deadline) -> str:
            return str(prompt())

        printed = self.intake(source)
        self.assertEqual(VALUE, self.server.stored(f"external/{NAME}"))
        self.assertEqual(1, prompt.call_count)
        self.assertNotIn(VALUE, printed)
        again = self.intake(source)
        self.assertEqual(1, prompt.call_count)
        self.assertEqual(1, self.server.writes())
        self.assertNotIn(VALUE, again)
        self.assertIn(NAME, again)

    def test_the_value_goes_only_in_the_document_to_the_host_and_never_in_an_output(self) -> None:
        printed = self.intake(answering(f"  {VALUE}  "))
        self.assertEqual({"name": NAME, "value": VALUE}, json.loads(self.sent[1]))
        self.assertEqual({"name": NAME, "value": None}, json.loads(self.sent[0]))
        self.assertNotIn(VALUE, printed)

    def test_an_answer_in_the_wrong_form_is_refused_by_name_before_the_value_is_sent(self) -> None:
        for answer in ("not a token", VALUE[:-30]):
            with self.subTest(answer=answer[:6]):
                self.sent.clear()
                with self.assertRaises(IntakeError) as caught:
                    self.intake(answering(answer))
                self.assertIn(NAME, str(caught.exception))
                self.assertNotIn(answer.strip() or "x" * 40, str(caught.exception))
                self.assertEqual(1, len(self.sent), "only the question was sent")
        self.assertEqual(0, self.server.writes())


class LocalOpenBaoSourceTest(IntakeCase):
    def setUp(self) -> None:
        super().setUp()
        self.local = StandIn({"owner": Role("unused", OWNER_MARKER, ("secret/data/*",))})
        self.local.__enter__()
        self.addCleanup(self.local.__exit__)
        self.local.versions[NAME] = [VALUE]

    def source(self, keychain: Callable[[], str] | None = None, address: str | None = None) -> TimedSource:
        return external_intake.openbao_within(address or self.local.address, keychain or (lambda: OWNER_MARKER))

    def test_an_empty_host_gets_the_value_that_the_owners_local_openbao_holds_and_a_second_run_reads_nothing_there(self) -> None:
        printed = self.intake(self.source())
        self.assertEqual(VALUE, self.server.stored(f"external/{NAME}"))
        reads = len([call for call in self.local.calls if call[1] == f"/v1/secret/data/{NAME}"])
        self.assertEqual(1, reads)
        self.intake(self.source())
        self.assertEqual(reads, len([call for call in self.local.calls if call[1] == f"/v1/secret/data/{NAME}"]))
        self.assertEqual(1, self.server.writes())
        for marker in (VALUE, OWNER_MARKER, ADMIN_MARKER):
            self.assertNotIn(marker, printed)

    def test_a_missing_secret_a_refused_login_a_missing_server_and_a_missing_keychain_item_are_refusals_that_name_the_secret_and_no_value(self) -> None:
        del self.local.versions[NAME]
        cases = {
            "not found": self.source(),
            "denied": self.source(keychain=lambda: "wrong-login"),
            "keychain": self.source(keychain=mock.Mock(side_effect=IntakeError("the keychain item is missing"))),
        }
        with StandIn({}) as dead:
            cases["no server"] = self.source(address=dead.address)
        for label, source in cases.items():
            with self.subTest(case=label), self.assertRaises(IntakeError) as caught:
                self.intake(source)
            for marker in (VALUE, OWNER_MARKER):
                self.assertNotIn(marker, str(caught.exception))
        self.assertEqual(0, self.server.writes())

    def test_the_refusal_for_a_missing_secret_names_the_secret_and_the_source_kind(self) -> None:
        del self.local.versions[NAME]
        with self.assertRaises(IntakeError) as caught:
            self.intake(self.source())
        self.assertIn(NAME, str(caught.exception))
        self.assertIn("EXTERNAL_SECRETS_SOURCE", str(caught.exception))

    def test_only_a_loopback_http_address_is_used_so_the_login_never_leaves_the_computer(self) -> None:
        for address in ("http://example.com:8200", "https://127.0.0.1:8200", "http://10.0.0.5:8200", "127.0.0.1"):
            with self.subTest(address=address), self.assertRaises(IntakeError):
                external_intake.openbao_source(address, lambda: OWNER_MARKER)

    def test_a_stored_value_that_is_not_text_is_refused_by_name(self) -> None:
        self.local.versions[NAME] = [""]
        with self.assertRaises(IntakeError) as caught:
            self.intake(self.source())
        self.assertIn(NAME, str(caught.exception))


class RawReplyTest(IntakeCase):
    """The local OpenBao's reply is read only when its bytes are UTF-8 and its JSON has one reading: a value field given twice, a number that is not
    finite or a byte that is not UTF-8 refuses by name, and no value is taken from it."""

    GOOD = b'{"data": {"data": {"value": "first-synthetic-value"}, "metadata": {"version": 1}}}'

    def serve(self, body: bytes) -> str:
        class Reply(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_: Any) -> None:
                return

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Reply)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 10)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return f"http://127.0.0.1:{server.server_address[1]}"

    def read(self, body: bytes) -> str:
        return external_intake.openbao_source(self.serve(body), lambda: OWNER_MARKER)(SimpleNamespace(name=NAME))

    def test_a_reply_with_one_reading_gives_its_value(self) -> None:
        self.assertEqual("first-synthetic-value", self.read(self.GOOD))

    def test_a_reply_that_a_reader_could_read_in_two_ways_or_that_is_not_utf8_is_refused_by_name(self) -> None:
        for label, body in {
            "two value fields": b'{"data": {"data": {"value": "first-synthetic-value", "value": "second-synthetic-value"}}}',
            "two data objects": b'{"data": {"data": {"value": "first-synthetic-value"}}, "data": {"data": {"value": "second-synthetic-value"}}}',
            "NaN in the metadata": b'{"data": {"data": {"value": "first-synthetic-value"}, "metadata": {"version": NaN}}}',
            "Infinity in the metadata": b'{"data": {"data": {"value": "first-synthetic-value"}, "metadata": {"version": Infinity}}}',
            "a number too large for a float": b'{"data": {"data": {"value": "first-synthetic-value"}, "metadata": {"version": 1e999}}}',
            "a byte that is not UTF-8 in the value": b'{"data": {"data": {"value": "first-synthetic-\xffvalue"}}}',
            "a byte that is not UTF-8 in the metadata": b'{"data": {"data": {"value": "first-synthetic-value"}, "metadata": {"n\xff": 1}}}',
        }.items():
            with self.subTest(label=label):
                with self.assertRaises(IntakeError) as caught:
                    self.read(body)
                self.assertEqual(external_intake.MESSAGES["bad_stored"].format(name=NAME), str(caught.exception))


class InterruptionTest(IntakeCase):
    def test_a_write_that_never_arrived_is_completed_by_the_next_run(self) -> None:
        source = answering(VALUE)
        self.server.drop_next("POST", "/v1/secret/data/")
        with self.assertRaises(IntakeError) as caught:
            self.intake(source)
        self.assertIn(NAME, str(caught.exception))
        self.assertNotIn(VALUE, str(caught.exception))
        self.assertIsNone(self.server.stored(f"external/{NAME}"))
        self.intake(source)
        self.assertEqual(VALUE, self.server.stored(f"external/{NAME}"))

    def test_a_stored_text_that_differs_from_the_sent_one_is_removed_and_refused_and_the_next_run_stores_the_right_one(self) -> None:
        source = answering(VALUE)
        self.server.tamper_next_write(OTHER)
        with self.assertRaises(IntakeError) as caught:
            self.intake(source)
        self.assertIn(NAME, str(caught.exception))
        self.assertIsNone(self.server.stored(f"external/{NAME}"))
        self.intake(source)
        self.assertEqual(VALUE, self.server.stored(f"external/{NAME}"))


class HostCodeTest(IntakeCase):
    def test_every_code_of_the_host_script_has_a_fixed_message_that_holds_no_value(self) -> None:
        for code in (
            "oversized",
            "not_json",
            "bad_keys",
            "unknown_name",
            "bad_form",
            "stored_bad_form",
            "no_login",
            "not_allowed",
            "no_answer",
            "mismatch",
            "mismatch_kept",
            "stored_mismatch",
            "cannot_write",
        ):
            with self.subTest(code=code), self.assertRaises(IntakeError) as caught:
                external_intake.run_intake(declared(), replying((3, f"{code}\n")), replying((3, f"{code}\n")), answering(VALUE), external_intake.write_line)
            self.assertIn(NAME, str(caught.exception))
            self.assertNotIn(VALUE, str(caught.exception))
            self.assertNotEqual(external_intake.MESSAGES["script_unknown"].format(name=NAME), str(caught.exception), "the code has a message of its own")
            for advice in ("reset", "volume", "recreate"):
                self.assertNotIn(advice, str(caught.exception), "no message tells the owner to destroy the host's OpenBao or its data")

    def test_a_code_that_the_program_does_not_know_and_a_failed_ssh_are_refused(self) -> None:
        for reply in ((0, "surprise\n"), (255, ""), (1, "")):
            with self.subTest(reply=reply), self.assertRaises(IntakeError):
                external_intake.run_intake(declared(), replying(reply), replying(reply), answering(VALUE), external_intake.write_line)


class ListFileTest(IntakeCase):
    """A list file that cannot be read or decoded is one fixed refusal: no byte, offset or path of the file reaches the text."""

    def test_a_list_that_is_not_utf_8_is_the_fixed_cannot_be_read_refusal(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "external_secrets.yml"
            path.write_bytes(b"secrets:\n  - name: \xff\xfeodd\n")
            with self.assertRaises(IntakeError) as caught:
                external_intake.declared_secrets(path)
        self.assertEqual("the list of external secrets cannot be read", str(caught.exception))

    def test_a_list_that_cannot_be_opened_is_the_same_refusal_without_its_path(self) -> None:
        with tempfile.TemporaryDirectory() as folder, self.assertRaises(IntakeError) as caught:
            external_intake.declared_secrets(Path(folder) / "missing.yml")
        self.assertEqual("the list of external secrets cannot be read", str(caught.exception))

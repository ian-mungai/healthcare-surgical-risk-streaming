"""Readers of this lane take a reply's values only in their exact JSON form (rules R4 and R8) and a body only from a 200 (rule R1).

Failure modes covered here:
- Nessie's entry listing answers 200 with a list, or with an entry whose name is not text elements: it reads as no entries or raises ``AttributeError``
  instead of ``NessieError``.
- The OpenBao runner turns a token or a password of another JSON type into text ("123"), or raises ``AttributeError`` when ``auth`` or ``data`` is a list.
- The joined runner's OpenBao call gives a body for a status other than 200, or a body that is not a JSON object, and turns a password of another type
  into text.
- A value of another type, or a missing step, raises ``AttributeError``, ``TypeError`` or ``KeyError`` instead of the client's own error, reads as an
  absence, or is turned into text (rule R8): Nessie's namespace listing, a commit's receipt and the trunk's log, the registry's receipt, the OpenBao
  runner's error list and policy cases, and the Nessie runner's commit receipt and configuration.
- The OpenBao runner takes a token or a password from a status other than 200, and records the guard as restored after a failed login.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from replay.service import registry
from scripts.stack import nessie, tags
from tests.fast.runner_import import import_runner


class NessieEntries(unittest.TestCase):
    def entries(self, answer: Any) -> list[str]:
        client = nessie.NessieClient.__new__(nessie.NessieClient)
        head = nessie.Reference("BRANCH", "main", HASH)
        with mock.patch.object(nessie.NessieClient, "request", return_value=answer), mock.patch.object(nessie.NessieClient, "reference", return_value=head):
            return client.entries("main")

    @staticmethod
    def page(entries: Any) -> dict[str, Any]:
        """One whole last page of a listing of ``main`` at ``HASH`` that holds ``entries``."""
        return {"effectiveReference": {"type": "BRANCH", "name": "main", "hash": HASH}, "entries": entries, "hasMore": False}

    def test_entries_whose_names_are_text_elements_are_read_in_order(self) -> None:
        # Joined with the ingestion lane: a listing is whole only when each entry also names its type (``entry_of``), as Nessie's own listing does.
        answer = self.page([{"type": "ICEBERG_TABLE", "name": {"elements": ["b", "t"]}}, {"type": "NAMESPACE", "name": {"elements": ["a"]}}])
        self.assertEqual(["a", "b.t"], self.entries(answer))

    def test_a_listing_that_is_not_an_object_of_entries_with_text_names_is_a_nessie_error(self) -> None:
        answers: tuple[Any, ...] = (
            [],
            [1],
            None,
            self.page({}),
            self.page([1]),
            self.page([{"name": {"elements": ["a", 1]}}]),
            self.page([{"name": {}}]),
        )
        for answer in answers:
            with self.subTest(answer=answer), self.assertRaises(nessie.NessieError):
                self.entries(answer)


class OpenBaoRunnerValues(unittest.TestCase):
    def stack(self, answer: Any) -> Any:
        module = import_runner("stack_openbao")
        stack = module.Stack.__new__(module.Stack)
        stack.secret_values = {}
        stack.api = mock.Mock(return_value=(200, answer))
        return stack

    def test_a_token_or_a_password_of_another_type_reads_as_none(self) -> None:
        logins: tuple[Any, ...] = ({"auth": {"client_token": 123}}, {"auth": ["x"]}, {"auth": None})
        reads: tuple[Any, ...] = ({"data": {"data": {"password": 5}}}, {"data": ["x"]}, {"data": {"data": ["x"]}})
        for answer in logins:
            with self.subTest(answer=answer):
                self.assertEqual("", self.stack(answer).login("role", "secret")[1])
        for answer in reads:
            with self.subTest(answer=answer):
                self.assertEqual("", self.stack(answer).read_password("token", "tool")[1])

    def test_control_text_values_are_read(self) -> None:
        self.assertEqual("t-1", self.stack({"auth": {"client_token": "t-1"}}).login("role", "secret")[1])
        self.assertEqual("p-1", self.stack({"data": {"data": {"password": "p-1"}}}).read_password("token", "tool")[1])


class JoinedRunnerOpenBao(unittest.TestCase):
    def call(self, status: int, raw: bytes) -> tuple[int, Any]:
        module = import_runner("stack_joined")
        run = module.Run.__new__(module.Run)
        run.ports = {"openbao": 1}
        with mock.patch.object(module, "local_reply", return_value=(status, raw)):
            reply: tuple[int, Any] = run.api("GET", "path")
            return reply

    def test_a_body_counts_only_from_a_200_and_only_as_an_object(self) -> None:
        self.assertEqual((206, {}), self.call(206, b'{"data": {}}'))
        self.assertEqual((-1, {}), self.call(200, b"[]"))
        self.assertEqual((200, {"data": {}}), self.call(200, b'{"data": {}}'))

    def test_a_password_of_another_type_reads_as_none(self) -> None:
        module = import_runner("stack_joined")
        with tempfile.TemporaryDirectory() as folder:
            run = module.Run.__new__(module.Run)
            run.secrets = Path(folder)
            (Path(folder) / "openbao").mkdir()
            (Path(folder) / "openbao" / "tool.secret_id").write_text("id\n")
            token = "s." + "a" * 24
            replies = iter([(200, {"auth": {"client_token": token}}), (200, {"data": {"data": {"password": 5}}})])
            run.api = lambda *arguments, **keywords: next(replies)
            with mock.patch.object(module, "TOKEN", mock.Mock(fullmatch=lambda value: True)):
                self.assertEqual("", run.password_through_role("tool")[1])


HASH = "a" * 64
OTHER_HASH = "b" * 64
EMPTY_HISTORY = "c" * 64


class Checks:
    """A run record that keeps each check's verdict by case."""

    def __init__(self) -> None:
        self.passed: dict[str, bool] = {}

    def check(self, case: str, step: str, claim: str, passed: bool, **details: Any) -> None:
        self.passed[case] = passed


class EveryCheck(Checks):
    """A run record that keeps, for a case checked more than once, whether every check of it passed."""

    def check(self, case: str, step: str, claim: str, passed: bool, **details: Any) -> None:
        self.passed[case] = self.passed.get(case, True) and passed


def nessie_client(*answers: Any) -> nessie.NessieClient:
    client = nessie.NessieClient("http://127.0.0.1:1/api/v2")
    replies = iter(answers)
    client.request = lambda *arguments, **keywords: next(replies)  # type: ignore[method-assign]
    return client


class NessieNamespace(unittest.TestCase):
    def listing(self, entries: Any) -> dict[str, Any]:
        return {"effectiveReference": {"type": "BRANCH", "name": "main", "hash": HASH}, "entries": entries, "hasMore": False}

    def test_a_listing_with_no_list_of_entries_or_an_entry_out_of_form_is_a_nessie_error(self) -> None:
        answers: tuple[Any, ...] = (
            {"effectiveReference": {"hash": HASH}},
            self.listing(None),
            self.listing({}),
            self.listing([{"type": "NAMESPACE", "name": ["probe"]}]),
            self.listing([{"type": "NAMESPACE", "name": {"elements": "probe"}}]),
            self.listing([{"type": "NAMESPACE", "name": {"elements": [1]}}]),
            self.listing([["probe"]]),
            self.listing([{"type": 1, "name": {"elements": ["probe"]}}]),
        )
        for answer in answers:
            with self.subTest(answer=answer), self.assertRaises(nessie.NessieError):
                nessie_client(answer).has_namespace("main", HASH, "probe")

    def test_control_a_listing_in_its_form_says_whether_it_holds_the_namespace(self) -> None:
        held = [{"type": "ICEBERG_TABLE", "name": {"elements": ["probe", "t"]}}, {"type": "NAMESPACE", "name": {"elements": ["probe"]}}]
        self.assertTrue(nessie_client(self.listing(held)).has_namespace("main", HASH, "probe"))
        self.assertFalse(nessie_client(self.listing(held[:1])).has_namespace("main", HASH, "probe"))
        self.assertFalse(nessie_client(self.listing([])).has_namespace("main", HASH, "probe"))


class NessieCommitReceipt(unittest.TestCase):
    def test_a_receipt_that_is_not_an_object_is_a_nessie_error(self) -> None:
        answers: tuple[Any, ...] = ([], [{"targetBranch": {}}], "text", 1)
        for answer in answers:
            with self.subTest(answer=answer), self.assertRaises(nessie.NessieError):
                nessie_client(answer).commit("main", HASH, "write", [])

    def test_control_a_receipt_for_the_branch_gives_its_new_hash(self) -> None:
        answer = {"targetBranch": {"type": "BRANCH", "name": "main", "hash": OTHER_HASH}}
        self.assertEqual(nessie.Reference("BRANCH", "main", OTHER_HASH), nessie_client(answer).commit("main", HASH, "write", []))


class TrunkLog(unittest.TestCase):
    def on_trunk(self, entries: list[Any], wanted: str = HASH) -> None:
        client = nessie_client({"defaultBranch": "main", "noAncestorHash": EMPTY_HISTORY}, {"logEntries": entries, "hasMore": False})
        client.reference = lambda name: nessie.Reference("BRANCH", name, HASH)  # type: ignore[method-assign]
        tags.require_on_trunk(client, "main", wanted)

    def test_an_entry_out_of_form_is_a_nessie_error_and_no_finding_on_the_trunk(self) -> None:
        entries: tuple[Any, ...] = ({"commitMeta": ["x"]}, {"commitMeta": None}, {}, {"commitMeta": {"hash": 1}}, {"commitMeta": {}})
        for entry in entries:
            with self.subTest(entry=entry):
                with self.assertRaises(nessie.NessieError) as caught:
                    self.on_trunk([{**entry, "parentCommitHash": EMPTY_HISTORY}])
                self.assertNotIsInstance(caught.exception, tags.NotOnTrunk)

    def test_control_the_hash_in_the_log_passes_and_another_hash_is_not_on_the_trunk(self) -> None:
        first = [{"commitMeta": {"hash": HASH}, "parentCommitHash": EMPTY_HISTORY}]
        self.on_trunk(first)
        with self.assertRaises(tags.NotOnTrunk):
            self.on_trunk(first, OTHER_HASH)


class RegistryReceipt(unittest.TestCase):
    def register(self, answer: Any) -> registry.Registered:
        client = registry.RegistryClient.__new__(registry.RegistryClient)
        with mock.patch.object(registry.RegistryClient, "request", return_value=(200, answer)):
            return client.register("group", "artifact", "{}")

    NAMED = {"groupId": "group", "artifactId": "artifact"}
    ARTIFACT = {**NAMED, "artifactType": "AVRO"}

    def test_a_receipt_that_is_not_an_object_with_a_version_is_a_registry_error(self) -> None:
        answers: tuple[Any, ...] = (
            [],
            [{"version": {}}],
            "text",
            None,
            {"artifact": self.ARTIFACT, "version": []},
            {"artifact": self.ARTIFACT, "version": {**self.ARTIFACT, "version": "1", "contentId": True, "globalId": 2}},
        )
        for answer in answers:
            with self.subTest(answer=answer), self.assertRaises(registry.RegistryError):
                self.register(answer)

    def test_control_a_receipt_with_a_version_is_read(self) -> None:
        found = self.register({"artifact": self.ARTIFACT, "version": {**self.ARTIFACT, "version": "1", "contentId": 3, "globalId": 4}})
        self.assertEqual(("1", 3, 4), (found.version, found.content_id, found.global_id))


def openbao_stack(*replies: tuple[int, Any]) -> Any:
    """A Stack of the OpenBao runner whose calls get ``replies`` in order, with two tools and every secret file holding the same text."""
    module = import_runner("stack_openbao")
    stack = module.Stack.__new__(module.Stack)
    stack.secret_values, stack.outputs, stack.tools, stack.record = {}, [], ["first", "other"], Checks()
    answers = iter(replies)
    stack.target = mock.Mock(secrets_directory="/secrets", read_text=lambda path: "same\n", http=lambda *arguments: next(answers))
    return stack


class OpenBaoRunnerStatuses(unittest.TestCase):
    def test_a_token_or_a_password_counts_only_from_a_200(self) -> None:
        for status in (201, 206, 400, 403, 500):
            with self.subTest(status=status):
                self.assertEqual("", openbao_stack((status, {"auth": {"client_token": f"t-{status}"}})).login("role", "secret")[1])
                self.assertEqual("", openbao_stack((status, {"data": {"data": {"password": f"p-{status}"}}})).read_password("token", "tool")[1])

    def widened(self, last_login: tuple[int, Any]) -> bool:
        module = import_runner("stack_openbao")
        stack = openbao_stack(
            (200, {"auth": {"client_token": "admin"}}),
            (204, {}),
            (200, {"auth": {"client_token": "t-1"}}),
            (200, {"data": {"data": {"password": "same"}}}),
            last_login,
            (403, {"errors": ["permission denied"]}),
        )
        with mock.patch.object(module, "run_role", return_value=(0, "write policy service_first", (1, 0, 0))):
            module.widened_policy(stack, Path("/scratch"), {})
        restored: bool = stack.record.passed["guard restored"]
        return restored

    def test_the_guard_counts_as_restored_only_after_a_200_login_with_a_token(self) -> None:
        logins: tuple[tuple[int, Any], ...] = (
            (500, {"errors": ["internal"]}),
            (206, {"auth": {"client_token": "t-206"}}),
            (200, {"auth": {}}),
            (200, {"auth": []}),
        )
        for last_login in logins:
            with self.subTest(last_login=last_login):
                self.assertFalse(self.widened(last_login))

    def test_control_the_guard_counts_as_restored_after_a_200_login_and_a_403(self) -> None:
        self.assertTrue(self.widened((200, {"auth": {"client_token": "t-2"}})))


class OpenBaoRunnerErrors(unittest.TestCase):
    def test_an_error_list_is_read_only_as_a_list_of_text(self) -> None:
        module = import_runner("stack_openbao")
        for body in ({"errors": 123}, {"errors": "abc"}, {"errors": {"a": "b"}}, {"errors": None}, {}):
            with self.subTest(body=body):
                self.assertEqual("", module.error_text(body))
        self.assertEqual("permission denied", module.error_text({"errors": ["permission denied", 5, ["x"]]}))

    def test_control_the_text_items_of_an_error_list_are_joined(self) -> None:
        self.assertEqual("a b", import_runner("stack_openbao").error_text({"errors": ["a", "b"]}))

    def policy(self, first_login: tuple[int, Any], refusal: Any, wrong_login: Any) -> dict[str, bool]:
        """The verdicts of the policy cases when the first service logs in with ``first_login``, each read of another service's secret is refused with
        ``refusal`` and the wrong secret ID is refused with ``wrong_login``."""
        module = import_runner("stack_openbao")
        stack = openbao_stack(
            first_login,
            (200, {"data": {"data": {"password": "same"}}}),
            (200, {"auth": {"client_token": "t-2"}}),
            (200, {"data": {"data": {"password": "same"}}}),
            (403, {**refusal, "errors": ["permission denied"]}),
            (403, {**refusal, "errors": ["permission denied"]}),
            (400, {**wrong_login, "errors": ["invalid role or secret ID"]}),
        )
        stack.record = EveryCheck()
        module.policy_cases(stack)
        verdicts: dict[str, bool] = stack.record.passed
        return verdicts

    def test_a_refusal_that_carries_a_value_of_any_type_fails_and_does_not_crash(self) -> None:
        refusals: tuple[Any, ...] = (
            {"data": "secret-leak"},
            {"data": {"data": "secret-leak"}},
            {"data": ["x"]},
            {"data": {"data": ["x"]}},
            {"data": {"data": {}}},
        )
        for refusal in refusals:
            with self.subTest(refusal=refusal):
                self.assertFalse(self.policy((200, {"auth": {"client_token": "t-1"}}), refusal, {})["a service on another service's secret"])
        for wrong_login in ({"auth": {"client_token": 123}}, {"auth": ["x"]}, {"auth": "t-x"}, {"auth": {"client_token": "t-x"}}):
            with self.subTest(wrong_login=wrong_login):
                self.assertFalse(self.policy((200, {"auth": {"client_token": "t-1"}}), {}, wrong_login)["wrong secret ID"])

    def test_a_refusal_counts_only_after_the_service_s_own_200_login_with_a_token(self) -> None:
        logins: tuple[tuple[int, Any], ...] = ((500, {"errors": ["internal"]}), (206, {"auth": {"client_token": "t-206"}}), (200, {"auth": {}}))
        for first_login in logins:
            with self.subTest(first_login=first_login):
                self.assertFalse(self.policy(first_login, {}, {})["a service on another service's secret"])

    def test_control_a_refusal_with_no_value_or_a_null_one_passes(self) -> None:
        for refusal, wrong_login in (({}, {}), ({"data": None}, {"auth": None}), ({"data": {"data": None}}, {"auth": {"client_token": None}})):
            with self.subTest(refusal=refusal, wrong_login=wrong_login):
                verdicts = self.policy((200, {"auth": {"client_token": "t-1"}}), refusal, wrong_login)
                self.assertTrue(verdicts["a service on another service's secret"])
                self.assertTrue(verdicts["wrong secret ID"])


class NessieRunnerReceipts(unittest.TestCase):
    def commit(self, added: Any, content_id: str | None = None) -> tuple[nessie.Reference, str]:
        module = import_runner("stack_nessie")
        answer = {"targetBranch": {"type": "BRANCH", "name": "b", "hash": OTHER_HASH}, **({} if added is None else {"addedContents": added})}
        result: tuple[nessie.Reference, str] = module.commit_table(nessie_client(answer), "b", HASH, "t", 1, content_id)
        return result

    def test_a_content_id_that_is_not_text_or_missing_is_a_nessie_error(self) -> None:
        receipts: tuple[Any, ...] = ([1], [{"contentId": 123}], [{}], "x", {"contentId": "c"}, None)
        for added in receipts:
            with self.subTest(added=added), self.assertRaises(nessie.NessieError):
                self.commit(added)
        with self.assertRaises(nessie.NessieError):
            self.commit([{"contentId": 123}], "c-0")

    def test_an_update_whose_added_contents_are_present_and_no_list_is_a_nessie_error(self) -> None:
        receipts: tuple[Any, ...] = ("not-a-list", 123, {"contentId": "c-1"}, {}, True, "")
        for added in receipts:
            with self.subTest(added=added), self.assertRaises(nessie.NessieError):
                self.commit(added, "c-0")

    def test_control_the_content_id_is_the_receipt_s_text_or_the_known_one_of_an_update(self) -> None:
        self.assertEqual("c-1", self.commit([{"contentId": "c-1"}])[1])
        self.assertEqual("c-0", self.commit(None, "c-0")[1])
        self.assertEqual("c-0", self.commit([], "c-0")[1])
        module = import_runner("stack_nessie")
        answer = {"targetBranch": {"type": "BRANCH", "name": "b", "hash": OTHER_HASH}, "addedContents": None}
        self.assertEqual("c-0", module.commit_table(nessie_client(answer), "b", HASH, "t", 1, "c-0")[1])

    @staticmethod
    def known(name: str) -> nessie.Reference:
        """The trunk and the early branch of the cases at the empty history's hash; a branch of any other name is a value used where it was no text."""
        if name not in ("trunk", "early"):
            raise AssertionError("a value of another type was used as the configuration's")
        return nessie.Reference("BRANCH", name, HASH)

    def runner_client(self, configuration: dict[str, Any]) -> Any:
        client = mock.Mock()
        client.config.return_value = configuration
        client.reference.side_effect = lambda name: self.known(name)
        client.merge.side_effect = nessie.NessieError("No common ancestor", status=404, error_code="REFERENCE_NOT_FOUND")
        return client

    def test_a_configuration_value_of_another_type_is_a_nessie_error_before_it_is_used(self) -> None:
        module = import_runner("stack_nessie")
        for empty in (123, None, ["x"]):
            client = self.runner_client({"actualApiVersion": 2, "maxSupportedApiVersion": 2, **({} if empty is None else {"noAncestorHash": empty})})
            with self.subTest(empty=empty), self.assertRaises(nessie.NessieError):
                module.api_cases(mock.Mock(client=client), Checks(), "main")
        for default in (123, None, {"name": "main"}):
            client = self.runner_client({} if default is None else {"defaultBranch": default})
            references = mock.Mock(client=client)
            references.branch.return_value = nessie.Reference("BRANCH", "early", HASH)
            with self.subTest(default=default), self.assertRaises(nessie.NessieError):
                module.empty_trunk_cases(references, Checks(), "trunk", HASH, True)

    def test_an_api_version_that_is_not_the_integer_2_fails_the_check(self) -> None:
        module = import_runner("stack_nessie")
        for version in (2.0, "2", True):
            client = self.runner_client({"actualApiVersion": version, "maxSupportedApiVersion": 2, "noAncestorHash": 1})
            record = Checks()
            with self.subTest(version=version):
                with self.assertRaises(nessie.NessieError):
                    module.api_cases(mock.Mock(client=client), record, "main")
                self.assertFalse(record.passed["API version"])


if __name__ == "__main__":
    unittest.main()

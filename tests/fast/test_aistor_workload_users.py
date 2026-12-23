"""The AIStor workload users: one user and one policy for each workload, made with the root pair once per host and checked live without it afterwards.

A stand-in server answers the module's ``mc`` and ``curl`` calls and keeps what the calls changed, so a second run shows that nothing changes. The cases hold
what the step can get wrong: a policy that is not the one the grants file gives, a user that keeps another policy or a group, a disabled user, a drifted live
state that a redeploy accepts, a root call on a host that was already bootstrapped, a refused sign-in or ``AccessDenied`` that sends the deploy to root, a
password in a command line, a password file that was lost and made again and replaces a working key, and a write in a check run. The real ``mc`` calls are the
host run's job.
"""

from __future__ import annotations

import importlib
import importlib.util
import json
import os
import stat
import sys
import tempfile
import unittest
from datetime import datetime, tzinfo
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

from scripts.stack.yaml_text import load_yaml
from tests.fast import sts_replies
from tests.fast.ansible_paths import SHARED_MODULE_UTILS

ROOT = Path(__file__).resolve().parents[2]
ROLE = ROOT / "ansible" / "roles" / "compose_stack"
BUCKET = "example-project"
GRANTS = ROOT / "compose" / "workload_grants.json"


def load() -> tuple[ModuleType, ModuleType]:
    package = importlib.import_module("ansible.module_utils")
    for path in (SHARED_MODULE_UTILS, ROLE / "module_utils"):
        if str(path) not in package.__path__:
            package.__path__.append(str(path))
    grants = importlib.import_module("ansible.module_utils.aistor_workload_grants")
    spec = importlib.util.spec_from_file_location("aistor_workload_users", ROLE / "library" / "aistor_workload_users.py")
    if spec is None or spec.loader is None:
        raise ImportError("aistor_workload_users")
    module = importlib.util.module_from_spec(spec)
    sys.modules["aistor_workload_users"] = module
    spec.loader.exec_module(module)
    return module, grants


users, grants = load()
AUDIT_USER = "project_audit"
AUDIT_VALUE = "example-audit-password-0123456789abcdef"
NO_SUCH_USER = json.dumps({"status": "error", "error": {"cause": {"error": {"Code": "XMinioAdminNoSuchUser"}}}})
NO_SUCH_POLICY = json.dumps({"status": "error", "error": {"cause": {"error": {"Code": "XMinioAdminNoSuchPolicy"}}}})
NAMES = sorted(grants.load_grants(GRANTS.read_text()))
STS_FIELDS = ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration")
# The module reads the expiration against the clock, so the stand-in's session ends long after any run of these tests.
STS_REPLY = sts_replies.reply(sts_replies.FIELDS | {"Expiration": "2999-01-01T00:00:00Z"})


def file_value(name: str) -> str:
    return f"example-file-password-of-{name}-0123456789"


class FakeStore:
    """The OpenBao entry of one workload: ``read`` gives what is kept and ``write`` records the pair."""

    def __init__(self, kept: dict[str, Any] | None = None) -> None:
        self.kept = kept
        self.writes: list[tuple[str, str]] = []

    def read(self) -> dict[str, Any] | None:
        return self.kept

    def write(self, user: str, password: str) -> None:
        self.writes.append((user, password))
        self.kept = {"user": user, "password": password}


class FakeMarker:
    def __init__(self, present: bool = False) -> None:
        self.exists, self.written = present, 0

    def present(self) -> bool:
        return self.exists

    def write(self) -> None:
        self.exists = True
        self.written += 1

    def remove(self) -> None:
        self.exists = False


class FakeAistor:
    """The server: policies and users that the calls make, and a record of each call, split by whether root's pair made it."""

    def __init__(self) -> None:
        self.policies: dict[str, dict[str, Any]] = {}
        self.accounts: dict[str, dict[str, Any]] = {}
        self.calls: list[Any] = []
        self.root_calls: list[Any] = []
        self.access_denied = False
        self.dropped: set[str] = set()
        self.member_of: Any = "unset"
        self.sts_body = STS_REPLY
        self.sts_reply_line = "200"
        # A policy read that answers with another name and document than the policy holds: policy -> (the name answered, the document answered).
        self.answered: dict[str, tuple[str, dict[str, Any]]] = {}
        # Users whose root read of admin user info fails.
        self.unreadable: set[str] = set()

    def __call__(self, call: Any) -> Any:
        self.calls.append(call)
        if call.kind in ("read", "policy_create", "user_add"):
            self.root_calls.append(call)
        return getattr(self, f"do_{call.kind}")(call)

    def do_policy_create(self, call: Any) -> Any:
        if "policy_create" not in self.dropped:
            self.policies[call.arguments[0]] = json.loads(call.stdin or "{}")
        return users.Result(0, "")

    def do_user_add(self, call: Any) -> Any:
        if "user_add" in self.dropped:
            return users.Result(0, "")
        self.accounts[call.arguments[0]] = {"status": "enabled", "policies": [], "groups": [], "password": (call.stdin or "").rstrip("\n")}
        return users.Result(0, "")

    def info(self, user: str) -> Any:
        account = self.accounts.get(user)
        if account is None:
            return users.Result(1, NO_SUCH_USER)
        document = {
            "status": "success",
            "accessKey": user,
            "userStatus": account["status"],
            "policyName": ",".join(account["policies"]),
            "memberOf": [{"name": group} for group in account["groups"]],
        }
        return users.Result(0, json.dumps(document))

    def policy_info(self, policy: str) -> Any:
        if policy not in self.policies:
            return users.Result(1, NO_SUCH_POLICY)
        name, document = self.answered.get(policy, (policy, self.policies[policy]))
        return users.Result(0, json.dumps({"status": "success", "policy": name, "policyInfo": {"PolicyName": name, "Policy": document}}))

    def do_read(self, call: Any) -> Any:
        words = call.arguments
        if words[:3] == ("admin", "policy", "info"):
            return self.policy_info(words[4])
        if words[:3] == ("admin", "user", "info"):
            return users.Result(1, "mc: <ERROR> Unable to get user info") if words[4] in self.unreadable else self.info(words[4])
        if words[:3] == ("admin", "user", "disable") and "disable" in self.dropped:
            return users.Result(0, "")
        if words[:3] == ("admin", "policy", "attach") and "attach" in self.dropped:
            return users.Result(0, "")
        if words[:3] == ("admin", "user", "enable") and "enable" in self.dropped:
            return users.Result(0, "")
        if words[:3] in (("admin", "policy", "detach"), ("admin", "group", "remove")) and words[2] in self.dropped:
            return users.Result(0, "")
        if words[:3] == ("admin", "policy", "attach"):
            self.accounts[words[6]]["policies"].append(words[4])
        elif words[:3] == ("admin", "policy", "detach"):
            self.accounts[words[6]]["policies"].remove(words[4])
        elif words[:3] == ("admin", "group", "remove"):
            self.accounts[words[5]]["groups"].remove(words[4])
        elif words[:3] == ("admin", "user", "enable"):
            self.accounts[words[4]]["status"] = "enabled"
        elif words[:3] == ("admin", "user", "disable"):
            self.accounts[words[4]]["status"] = "disabled"
        else:
            raise AssertionError(f"a call the stand-in does not know: {words}")
        return users.Result(0, "")

    @staticmethod
    def check_audit(call: Any) -> None:
        if call.arguments[0] != AUDIT_USER or call.stdin != AUDIT_VALUE + "\n":
            raise AssertionError("a call as the audit identity with another user or another password")

    def do_audit(self, call: Any) -> Any:
        self.check_audit(call)
        return self.policy_info(call.arguments[5])

    def do_audit_user(self, call: Any) -> Any:
        self.check_audit(call)
        answer = self.info(call.arguments[1])
        if answer.status != 0:
            return users.Result(0, '{"Code": "XMinioAdminNoSuchUser"}\n404')
        document = json.loads(answer.output)
        body = {"policyName": document["policyName"], "status": document["userStatus"], "memberOf": [item["name"] for item in document["memberOf"]]}
        if self.member_of != "unset":
            body["memberOf"] = self.member_of
        return users.Result(0, json.dumps(body) + "\n200")

    def do_sts(self, call: Any) -> Any:
        if self.access_denied:
            return users.Result(0, "<ErrorResponse><Error><Code>AccessDenied</Code></Error></ErrorResponse>\n403")
        account = self.accounts.get(call.arguments[0])
        if account is None or account["status"] != "enabled" or account["password"] != (call.stdin or "").rstrip("\n") or not account["policies"]:
            return users.Result(0, "<ErrorResponse><Error><Code>SignatureDoesNotMatch</Code></Error></ErrorResponse>\n403")
        return users.Result(0, self.sts_body + "\n" + self.sts_reply_line)


class Host:
    """One host: the server, one store for each workload, the marker and the module's own build of the workloads from the grants file."""

    def __init__(self, marker: bool = False) -> None:
        self.server = FakeAistor()
        self.stores = {name: FakeStore() for name in NAMES}
        self.marker = FakeMarker(marker)
        self.pending = FakeMarker()
        self.audit = (AUDIT_USER, AUDIT_VALUE)

    def workloads(self) -> list[Any]:
        built: list[Any] = users.build_workloads(GRANTS.read_text(), BUCKET, "/unused", self.store_for, self.password)
        return built

    def store_for(self, name: str) -> FakeStore:
        return self.stores[name]

    @staticmethod
    def password(path: str, what: str) -> str:
        return file_value(path.rsplit("/", 1)[-1].removeprefix("workload_").removesuffix("_password"))

    def run(self, *, first: bool = False, repair: bool = False, check: bool = False) -> list[str]:
        """One deploy. ``first`` is the stack step's record of a first bootstrap, which storage.yml writes before the project user's step."""
        if first:
            self.pending.exists = True
        actions: list[str] = users.reconcile(self.server, self.marker, self.pending, self.workloads(), self.audit, repair=repair, check_only=check)
        return actions


class FirstBootstrapTest(unittest.TestCase):
    def test_a_new_host_gets_each_policy_user_attachment_and_sign_in_and_then_the_marker(self) -> None:
        host = Host()
        actions = host.run(first=True)
        self.assertTrue(actions)
        for name in NAMES:
            self.assertEqual(grants.policy_document(BUCKET, grants.load_grants(GRANTS.read_text())[name]), host.server.policies[f"workload_{name}"])
            self.assertEqual(
                {"status": "enabled", "policies": [f"workload_{name}"], "groups": [], "password": file_value(name)}, host.server.accounts[f"workload_{name}"]
            )
            self.assertEqual([(f"workload_{name}", file_value(name))], host.stores[name].writes)
        self.assertEqual(1, host.marker.written)

    def test_the_second_run_of_the_same_host_makes_no_root_call_and_changes_nothing(self) -> None:
        host = Host()
        host.run(first=True)
        before = len(host.server.root_calls)
        self.assertEqual([], host.run())
        self.assertEqual(before, len(host.server.root_calls))
        self.assertEqual(1, host.marker.written)
        for name in NAMES:
            self.assertEqual(1, len(host.stores[name].writes))

    def test_a_second_run_that_says_first_bootstrap_again_changes_nothing_after_the_marker(self) -> None:
        host = Host()
        host.run(first=True)
        before = len(host.server.root_calls)
        self.assertEqual([], host.run(first=True))
        self.assertEqual(before, len(host.server.root_calls))

    def test_a_check_run_writes_nothing(self) -> None:
        host = Host()
        host.run(first=True, check=True)
        self.assertEqual({}, host.server.accounts)
        self.assertEqual({}, host.server.policies)
        self.assertEqual(0, host.marker.written)
        self.assertTrue(all(not store.writes for store in host.stores.values()))


class BootstrappedHostTest(unittest.TestCase):
    """A host whose AIStor was bootstrapped before the workload users existed (marker absent, ``first_bootstrap`` false) uses root for nothing but a repair."""

    def test_missing_users_fail_the_deploy_with_the_approval_and_no_root_call(self) -> None:
        host = Host()
        with self.assertRaises(users.WorkloadError) as caught:
            host.run()
        text = str(caught.exception)
        self.assertIn("--aistor-workload-repair", text)
        self.assertNotIn(
            "--aistor-repair", text.replace("--aistor-workload-repair", ""), "the approval of the workloads is not the one of the project and audit accounts"
        )
        self.assertIn("its user is missing", text)
        self.assertEqual([], host.server.root_calls)
        self.assertEqual(0, host.marker.written)

    def test_an_approved_repair_makes_them_with_root_and_writes_the_marker(self) -> None:
        host = Host()
        host.run(repair=True)
        self.assertEqual(len(NAMES), len(host.server.accounts))
        self.assertTrue(host.server.root_calls)
        self.assertEqual(1, host.marker.written)

    def test_a_marker_without_an_approval_never_lets_a_new_host_flag_use_root(self) -> None:
        host = Host(marker=True)
        with self.assertRaises(users.WorkloadError):
            host.run(first=True)
        self.assertEqual([], host.server.root_calls)


class DriftTest(unittest.TestCase):
    """Each drift of a bootstrapped host fails the next deploy by name, with no call as root."""

    def bootstrapped(self) -> Host:
        host = Host()
        host.run(first=True)
        host.server.root_calls.clear()
        return host

    def assert_fails(self, host: Host, phrase: str) -> None:
        with self.assertRaises(users.WorkloadError) as caught:
            host.run()
        self.assertIn(phrase, str(caught.exception))
        self.assertIn("bronze", str(caught.exception))
        self.assertEqual([], host.server.root_calls)

    def test_a_policy_that_was_widened(self) -> None:
        host = self.bootstrapped()
        host.server.policies["workload_bronze"]["Statement"][0]["Action"].append("s3:*")
        self.assert_fails(host, "its policy differs from the grants file")

    def test_a_policy_that_is_gone(self) -> None:
        host = self.bootstrapped()
        del host.server.policies["workload_bronze"]
        self.assert_fails(host, "its policy is missing")

    def test_a_user_that_is_disabled(self) -> None:
        host = self.bootstrapped()
        host.server.accounts["workload_bronze"]["status"] = "disabled"
        self.assert_fails(host, "its user is not enabled")

    def test_a_user_that_holds_a_second_policy(self) -> None:
        host = self.bootstrapped()
        host.server.accounts["workload_bronze"]["policies"].append("readwrite")
        self.assert_fails(host, "does not hold exactly its own policy")

    def test_a_user_that_was_added_to_a_group(self) -> None:
        host = self.bootstrapped()
        host.server.accounts["workload_bronze"]["groups"].append("everyone")
        self.assert_fails(host, "is in a group")

    def test_a_user_that_was_removed(self) -> None:
        host = self.bootstrapped()
        del host.server.accounts["workload_bronze"]
        self.assert_fails(host, "its user is missing")

    def test_a_key_in_openbao_that_no_longer_signs_in(self) -> None:
        host = self.bootstrapped()
        host.stores["bronze"].kept = {"user": "workload_bronze", "password": "example-other-password-0123456789"}
        with self.assertRaises(users.WorkloadError) as caught:
            host.run()
        self.assertIn("bronze", str(caught.exception))
        self.assertEqual([], host.server.root_calls)

    def test_every_workload_is_named_when_several_differ(self) -> None:
        host = self.bootstrapped()
        del host.server.accounts["workload_bronze"]
        del host.server.policies["workload_silver"]
        with self.assertRaises(users.WorkloadError) as caught:
            host.run()
        self.assertIn("bronze: its user is missing", str(caught.exception))
        self.assertIn("silver: its policy is missing", str(caught.exception))

    def test_an_access_denied_answer_is_a_failure_and_never_a_reason_for_root(self) -> None:
        host = self.bootstrapped()
        host.server.access_denied = True
        with self.assertRaises(users.WorkloadError) as caught:
            host.run()
        self.assertIn("AccessDenied", str(caught.exception))
        self.assertEqual([], host.server.root_calls)


class RepairTest(unittest.TestCase):
    def test_a_repair_removes_what_does_not_belong_and_keeps_the_key_that_signs_in(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.accounts["workload_bronze"]["policies"].append("readwrite")
        host.server.accounts["workload_bronze"]["groups"].append("everyone")
        host.server.accounts["workload_bronze"]["status"] = "disabled"
        host.server.policies["workload_silver"]["Statement"].append({"Effect": "Allow", "Action": ["s3:*"], "Resource": "*"})
        host.run(repair=True)
        self.assertEqual(["workload_bronze"], host.server.accounts["workload_bronze"]["policies"])
        self.assertEqual([], host.server.accounts["workload_bronze"]["groups"])
        self.assertEqual("enabled", host.server.accounts["workload_bronze"]["status"])
        self.assertEqual(grants.policy_document(BUCKET, grants.load_grants(GRANTS.read_text())["silver"]), host.server.policies["workload_silver"])
        self.assertEqual([], host.run())

    def test_a_password_file_that_was_lost_and_made_again_never_replaces_the_key_in_openbao(self) -> None:
        host = Host()
        host.run(first=True)
        kept = dict(host.stores["bronze"].kept or {})
        host.password = staticmethod(lambda path, what: "example-new-file-password-0123456789")  # type: ignore[method-assign]
        host.run(repair=True)
        self.assertEqual(kept, host.stores["bronze"].kept)
        self.assertEqual(1, len(host.stores["bronze"].writes))
        self.assertEqual(file_value("bronze"), host.server.accounts["workload_bronze"]["password"])

    def test_a_user_that_exists_and_signs_in_with_neither_key_is_refused_and_no_password_is_set(self) -> None:
        host = Host()
        host.run(first=True)
        host.stores["bronze"].kept = None
        host.server.accounts["workload_bronze"]["password"] = f"example-unknown-{'password'}-0123456789"
        with self.assertRaises(users.WorkloadError) as caught:
            host.run(repair=True)
        self.assertIn("no password is changed", str(caught.exception))
        self.assertEqual(f"example-unknown-{'password'}-0123456789", host.server.accounts["workload_bronze"]["password"])
        self.assertEqual([("workload_bronze", file_value("bronze"))], host.stores["bronze"].writes)

    def test_openbao_is_written_with_a_pair_only_after_that_pair_signed_in(self) -> None:
        host = Host()
        host.run(first=True)
        host.stores["silver"].kept = None
        host.stores["silver"].writes.clear()
        host.run(repair=True)
        self.assertEqual([("workload_silver", file_value("silver"))], host.stores["silver"].writes)


class IncompleteBootstrapTest(unittest.TestCase):
    """A bootstrap that stopped before its marker is tracked, so the next plain deploy finishes it with no new approval, and nothing else is."""

    def interrupted(self) -> Host:
        host = Host()
        host.server.dropped = {"attach"}
        with self.assertRaises(users.WorkloadError):
            host.run(first=True)
        host.server.dropped = set()
        return host

    def test_a_first_bootstrap_that_stops_leaves_the_incomplete_mark_and_no_done_marker(self) -> None:
        host = self.interrupted()
        self.assertTrue(host.pending.exists)
        self.assertFalse(host.marker.exists)

    def test_the_module_never_writes_the_record_so_only_the_stack_step_gives_authority(self) -> None:
        host = Host()
        host.run(first=True)
        host.run(repair=True)
        self.assertEqual(0, host.pending.written)

    def test_a_host_that_stopped_after_the_project_user_and_before_the_workload_step_is_finished_with_no_approval(self) -> None:
        host = Host()
        host.pending.exists = True
        self.assertTrue(host.run())
        self.assertTrue(host.marker.exists)
        self.assertFalse(host.pending.exists)

    def test_an_interrupted_repair_leaves_no_authority_and_the_next_plain_deploy_uses_no_root(self) -> None:
        host = Host()
        host.server.dropped = {"attach"}
        with self.assertRaises(users.WorkloadError):
            host.run(repair=True)
        host.server.dropped = set()
        host.server.root_calls.clear()
        with self.assertRaises(users.WorkloadError) as caught:
            host.run()
        self.assertIn("--aistor-workload-repair", str(caught.exception))
        self.assertEqual([], host.server.root_calls)
        self.assertFalse(host.pending.exists)

    def test_the_next_plain_deploy_finishes_the_bootstrap_with_no_approval_and_clears_the_mark(self) -> None:
        host = self.interrupted()
        host.run()
        self.assertTrue(host.marker.exists)
        self.assertFalse(host.pending.exists)
        for name in NAMES:
            self.assertEqual("enabled", host.server.accounts[f"workload_{name}"]["status"])

    def test_after_the_bootstrap_is_done_a_leftover_mark_gives_no_root(self) -> None:
        host = Host()
        host.run(first=True)
        host.pending.exists = True
        del host.server.accounts["workload_bronze"]
        host.server.root_calls.clear()
        with self.assertRaises(users.WorkloadError) as caught:
            host.run()
        self.assertIn("--aistor-workload-repair", str(caught.exception))
        self.assertEqual([], host.server.root_calls)

    def test_no_mark_and_no_new_host_flag_is_no_root(self) -> None:
        host = Host(marker=False)
        with self.assertRaises(users.WorkloadError):
            host.run()
        self.assertEqual([], host.server.root_calls)
        self.assertFalse(host.pending.exists)

    def test_a_check_run_keeps_the_record(self) -> None:
        host = Host()
        host.run(first=True, check=True)
        self.assertTrue(host.pending.exists)
        self.assertEqual(0, host.marker.written)


class RepairScopeTest(unittest.TestCase):
    """The approved repair of the workloads touches the ten workload accounts and never the project user, the audit identity or any other account."""

    def test_every_root_call_names_a_workload_account_or_policy_and_nothing_else(self) -> None:
        host = Host()
        host.server.accounts["project_user"] = {"status": "enabled", "policies": ["project_bucket"], "groups": [], "password": "x" * 20}
        host.server.accounts["project_audit"] = {"status": "disabled", "policies": [], "groups": ["g"], "password": "y" * 20}
        host.server.policies["project_bucket"] = {"Statement": []}
        before = {name: json.dumps(value, sort_keys=True) for name, value in host.server.accounts.items() if not name.startswith("workload_")}
        host.run(first=True)
        host.run(repair=True)
        named = {word for call in host.server.root_calls for word in call.arguments if "project" in word}
        self.assertEqual(set(), named)
        self.assertEqual(before, {name: json.dumps(value, sort_keys=True) for name, value in host.server.accounts.items() if not name.startswith("workload_")})
        self.assertEqual({"project_bucket"}, set(host.server.policies) - {f"workload_{name}" for name in NAMES})

    def test_the_module_has_no_call_that_lists_or_changes_an_account_it_was_not_given(self) -> None:
        host = Host()
        host.run(first=True)
        for call in host.server.root_calls:
            if call.kind == "read":
                self.assertNotIn(("admin", "user", "list"), (tuple(call.arguments[:3]),))
                self.assertNotIn(("admin", "policy", "list"), (tuple(call.arguments[:3]),))


class DisableFirstTest(unittest.TestCase):
    """No policy of a workload's account is created, detached or attached before a read of its user shows it disabled."""

    WIDER = {"Effect": "Allow", "Action": ["s3:*"], "Resource": "*"}

    @staticmethod
    def writes(host: Host) -> list[tuple[str, ...]]:
        return [
            (call.kind,) if call.kind != "read" else tuple(call.arguments[:3])
            for call in host.server.root_calls
            if call.kind != "read" or tuple(call.arguments[:3]) not in (("admin", "policy", "info"), ("admin", "user", "info"))
        ]

    def test_an_enabled_account_with_a_drifted_policy_whose_user_read_fails_gets_no_write(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.policies["workload_bronze"]["Statement"].append(self.WIDER)
        host.server.unreadable = {"workload_bronze"}
        host.server.root_calls.clear()
        with self.assertRaises(users.WorkloadError):
            host.run(repair=True)
        self.assertEqual([], self.writes(host))
        self.assertIn(self.WIDER, host.server.policies["workload_bronze"]["Statement"])

    def test_an_enabled_account_whose_disable_is_acknowledged_and_not_applied_is_left_untouched(self) -> None:
        changes: tuple[dict[str, list[str]], ...] = ({"policies": []}, {"policies": ["consoleAdmin", "workload_bronze"]}, {"groups": ["admins"]})
        for change in changes:
            with self.subTest(change=change):
                host = Host()
                host.run(first=True)
                account = host.server.accounts["workload_bronze"]
                account.update(json.loads(json.dumps(change)))
                before = json.loads(json.dumps(account))
                host.server.dropped = {"disable"}
                host.server.root_calls.clear()
                with self.assertRaises(users.WorkloadError) as caught:
                    host.run(repair=True)
                self.assertIn("disabled", str(caught.exception))
                self.assertEqual([("admin", "user", "disable")], self.writes(host))
                self.assertEqual(before, account)

    def test_an_account_whose_status_is_neither_enabled_nor_disabled_is_disabled_before_its_drifted_policy_is_replaced(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.accounts["workload_bronze"]["status"] = "pending"
        host.server.policies["workload_bronze"]["Statement"].append(self.WIDER)
        host.server.root_calls.clear()
        host.run(repair=True)
        self.assertEqual([("admin", "user", "disable"), ("policy_create",), ("admin", "user", "enable")], self.writes(host))

    def test_a_drifted_policy_is_replaced_only_after_the_account_reads_back_disabled(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.policies["workload_bronze"]["Statement"].append(self.WIDER)
        host.server.root_calls.clear()
        host.run(repair=True)
        self.assertEqual([("admin", "user", "disable"), ("policy_create",), ("admin", "user", "enable")], self.writes(host))
        calls = host.server.root_calls
        disable = next(n for n, call in enumerate(calls) if tuple(call.arguments[:3]) == ("admin", "user", "disable"))
        create = next(n for n, call in enumerate(calls) if call.kind == "policy_create")
        self.assertEqual(1, sum(1 for call in calls[disable + 1 : create] if tuple(call.arguments[:3]) == ("admin", "user", "info")))

    def test_a_new_user_is_disabled_and_read_back_before_its_policy_is_created_or_attached(self) -> None:
        host = Host()
        host.run(first=True)
        del host.server.accounts["workload_bronze"]
        host.server.policies["workload_bronze"]["Statement"].append(self.WIDER)
        host.server.root_calls.clear()
        host.run(repair=True)
        self.assertEqual(
            [("user_add",), ("admin", "user", "disable"), ("policy_create",), ("admin", "policy", "attach"), ("admin", "user", "enable")], self.writes(host)
        )


class DriftAfterWritesTest(unittest.TestCase):
    """A write that the server acknowledged and did not apply, a reply of the wrong type and a sign-in with no session never pass."""

    def test_a_write_acknowledged_but_not_applied_fails_the_run_that_made_it_and_names_the_workload(self) -> None:
        for dropped, phrase in (
            ("policy_create", "its policy is missing"),
            ("attach", "does not hold exactly its own policy"),
        ):
            with self.subTest(dropped=dropped):
                host = Host()
                host.server.dropped = {dropped}
                with self.assertRaises(users.WorkloadError) as caught:
                    host.run(first=True)
                self.assertIn("acknowledged", str(caught.exception))
                self.assertIn(phrase, str(caught.exception))
                self.assertEqual(0, host.marker.written, "no marker ends a bootstrap whose state differs")
                self.assertTrue(all(not store.writes for store in host.stores.values()), "no sign-in is kept for an account that is not as written")

    def test_a_disabled_user_that_the_enable_did_not_apply_is_not_a_pass(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.accounts["workload_bronze"]["status"] = "disabled"
        host.server.dropped = {"enable"}
        with self.assertRaises(users.WorkloadError) as caught:
            host.run(repair=True)
        self.assertIn("its user is not enabled", str(caught.exception))

    def test_a_wider_policy_whose_replacement_is_acknowledged_but_not_applied_stops_before_a_disabled_user_is_enabled(self) -> None:
        host = Host()
        host.run(first=True)
        account = host.server.accounts["workload_bronze"]
        account["status"] = "disabled"
        host.server.policies["workload_bronze"]["Statement"].append({"Effect": "Allow", "Action": ["s3:*"], "Resource": "*"})
        host.server.dropped = {"policy_create"}
        host.server.calls.clear()
        with self.assertRaises(users.WorkloadError) as caught:
            host.run(repair=True)
        self.assertIn("acknowledged", str(caught.exception))
        self.assertIn("policy", str(caught.exception))
        self.assertNotIn(("admin", "user", "enable"), [call.arguments[:3] for call in host.server.calls if call.kind == "read"])
        self.assertEqual("disabled", account["status"])

    def test_a_removal_acknowledged_but_not_applied_stops_before_the_user_is_given_its_policy_or_enabled(self) -> None:
        for dropped, extra in (("detach", "policies"), ("remove", "groups")):
            with self.subTest(dropped=dropped):
                host = Host()
                host.run(first=True)
                account = host.server.accounts["workload_bronze"]
                account["status"], account["policies"] = "disabled", []
                account[extra].append("readwrite" if extra == "policies" else "everyone")
                host.server.dropped = {dropped}
                host.server.calls.clear()
                with self.assertRaises(users.WorkloadError) as caught:
                    host.run(repair=True)
                self.assertIn("removal", str(caught.exception))
                later = [call.arguments[:3] for call in host.server.calls if call.kind == "read"]
                self.assertNotIn(("admin", "user", "enable"), later)
                self.assertNotIn(("admin", "policy", "attach"), later)
                self.assertEqual("disabled", account["status"])

    def refused_and_disabled(self, host: Host) -> None:
        host.server.calls.clear()
        with self.assertRaises(users.WorkloadError):
            host.run(repair=True)
        self.assertEqual("disabled", host.server.accounts["workload_bronze"]["status"])
        self.assertNotIn(("admin", "user", "enable"), [call.arguments[:3] for call in host.server.calls if call.kind == "read"])

    def test_a_policy_read_that_answers_the_grants_document_under_another_name_never_enables_the_account(self) -> None:
        host = Host()
        host.run(first=True)
        wanted = json.loads(json.dumps(host.server.policies["workload_bronze"]))
        host.server.accounts["workload_bronze"]["status"] = "disabled"
        host.server.policies["workload_bronze"]["Statement"].append({"Effect": "Allow", "Action": ["s3:*"], "Resource": "*"})
        host.server.answered = {"workload_bronze": ("consoleAdmin", wanted)}
        host.server.dropped = {"policy_create"}
        self.refused_and_disabled(host)

    def test_a_missing_user_is_made_disabled_and_stays_disabled_when_its_wider_policy_was_not_replaced(self) -> None:
        host = Host()
        host.run(first=True)
        del host.server.accounts["workload_bronze"]
        host.server.policies["workload_bronze"]["Statement"].append({"Effect": "Allow", "Action": ["s3:*"], "Resource": "*"})
        host.server.dropped = {"policy_create"}
        self.refused_and_disabled(host)

    def test_an_enabled_account_whose_attach_is_dropped_is_left_disabled(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.accounts["workload_bronze"]["policies"] = []
        host.server.dropped = {"attach"}
        self.refused_and_disabled(host)

    def test_control_an_enabled_account_with_an_added_policy_is_disabled_repaired_read_back_and_enabled(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.accounts["workload_bronze"]["policies"].append("readwrite")
        actions = host.run(repair=True)
        self.assertEqual(
            ["disable the user of bronze", "detach a policy from the user of bronze", "enable the user of bronze"],
            [action for action in actions if action.endswith("of bronze")],
        )
        self.assertEqual(
            {"status": "enabled", "policies": ["workload_bronze"], "groups": []},
            {key: host.server.accounts["workload_bronze"][key] for key in ("status", "policies", "groups")},
        )

    def test_a_membership_that_is_not_a_list_is_refused_and_never_read_as_no_group(self) -> None:
        host = Host()
        host.run(first=True)
        for value in (False, 0, "", "g", {}, {"name": "g"}):
            with self.subTest(value=value):
                host.server.member_of = value
                with self.assertRaises(users.WorkloadError) as caught:
                    host.run()
                self.assertIn("not user information", str(caught.exception))

    def test_a_membership_of_null_or_none_given_is_no_group(self) -> None:
        host = Host()
        host.run(first=True)
        values: tuple[Any, ...] = (None, [])
        for value in values:
            host.server.member_of = value
            self.assertEqual([], host.run())

    def test_an_empty_or_partial_sts_reply_with_status_200_is_not_a_sign_in(self) -> None:
        bodies = ["", "<AssumeRoleResponse></AssumeRoleResponse>", "ok", STS_REPLY.split("</Credentials>")[0], STS_REPLY[:-1]]
        for body in bodies:
            with self.subTest(body=body[:40]):
                host = Host()
                host.run(first=True)
                host.server.sts_body = body
                with self.assertRaises(users.WorkloadError) as caught:
                    host.run()
                self.assertIn("session", str(caught.exception))

    def test_the_module_takes_a_session_only_from_a_whole_reply_of_the_documented_form_whose_expiration_is_ahead(self) -> None:
        class Clock(datetime):
            @classmethod
            def now(cls, tz: tzinfo | None = None) -> Clock:
                return cls.fromtimestamp(sts_replies.NOW.timestamp(), tz)

        host = Host()
        host.run(first=True)
        with mock.patch.object(users, "datetime", Clock, create=True):
            for label, body in sts_replies.WHOLE.items():
                with self.subTest(label=label):
                    host.server.sts_body = body
                    self.assertEqual([], host.run())
            for label, body in sts_replies.NOT_WHOLE.items():
                with self.subTest(label=label):
                    host.server.sts_body = body
                    with self.assertRaises(users.WorkloadError) as caught:
                        host.run()
                    self.assertIn("session", str(caught.exception))

    def test_a_sign_in_whose_last_line_is_no_http_status_is_a_failure_with_a_fixed_message(self) -> None:
        for tail in ("", "2OO", "Planted", "200 OK", "2000"):
            with self.subTest(tail=tail):
                host = Host()
                host.run(first=True)
                host.server.sts_reply_line = tail
                with self.assertRaises(users.WorkloadError) as caught:
                    host.run()
                self.assertEqual("the sign-in call gave no HTTP status", str(caught.exception))

    def test_a_full_sts_reply_is_a_sign_in(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.sts_body = STS_REPLY
        self.assertEqual([], host.run())


class CommandLineTest(unittest.TestCase):
    def test_no_password_is_in_a_command_line_and_each_one_travels_on_standard_input(self) -> None:
        host = Host()
        host.run(first=True)
        passwords = {file_value(name) for name in NAMES} | {AUDIT_VALUE}
        for call in host.server.calls:
            line = " ".join(users.command_line(["docker", "compose"], "aistor", call))
            for value in passwords:
                self.assertNotIn(value, line)
        added = [call for call in host.server.calls if call.kind == "user_add"]
        self.assertEqual(len(NAMES), len(added))
        for call in added:
            self.assertEqual(1, len(call.arguments))
            self.assertIn((call.stdin or "").rstrip("\n"), passwords)

    def test_the_script_that_adds_a_user_reads_the_user_name_only_and_the_password_comes_on_standard_input(self) -> None:
        self.assertIn('"$1"', users.SCRIPTS["user_add"])
        self.assertNotIn('"$2"', users.SCRIPTS["user_add"])
        self.assertNotIn("$secret_value", users.SCRIPTS["user_add"])

    def test_the_root_pair_is_read_inside_the_container_only(self) -> None:
        for kind in ("read", "user_add", "policy_create"):
            self.assertIn("/run/secrets/aistor_root_user", users.SCRIPTS[kind])
        for kind in ("audit", "audit_user", "sts"):
            self.assertNotIn("aistor_root", users.SCRIPTS[kind])

    def test_the_sign_in_script_signs_the_sts_call_and_names_no_aws_address(self) -> None:
        script = users.SCRIPTS["sts"]
        self.assertIn("aws:amz:us-east-1:sts", script)
        self.assertIn("http://127.0.0.1:9000/", script)
        for forbidden in ("amazonaws.com", "169.254.169.254"):
            self.assertNotIn(forbidden, script)


class DroppingStore(FakeStore):
    """An OpenBao entry whose writes are acknowledged and never kept."""

    def write(self, user: str, password: str) -> None:
        self.writes.append((user, password))


class OpenBaoReadBackTest(unittest.TestCase):
    def test_a_sign_in_write_that_openbao_acknowledged_and_did_not_keep_stops_the_run_before_the_marker(self) -> None:
        host = Host()
        host.stores["silver"] = DroppingStore()
        with self.assertRaises(users.WorkloadError) as caught:
            host.run(first=True)
        self.assertIn("silver", str(caught.exception))
        self.assertIn("OpenBao", str(caught.exception))
        self.assertFalse(host.marker.exists)
        self.assertEqual(0, host.marker.written)
        self.assertTrue(host.pending.exists, "the first bootstrap is not over, so its record stays")


class FirstBootstrapRecordTest(unittest.TestCase):
    """Only the record that the stack step writes in its own form, at its own path, is the authority of a first bootstrap. The earlier release wrote its
    pending marker for a repair as well, so that file gives no root and stops a plain deploy until an approved repair clears it."""

    def setUp(self) -> None:
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.folder = Path(scratch.name)
        self.record_path = self.folder / "aistor.workloads.first_bootstrap"
        self.legacy_path = self.folder / "aistor.workloads.pending"

    def place(self, path: Path, text: str) -> None:
        path.write_text(text)
        path.chmod(0o400)

    def host(self) -> Host:
        host = Host()
        host.pending = users.FirstBootstrapRecord(str(self.record_path), str(self.legacy_path))
        return host

    def test_the_stack_step_writes_the_record_in_its_own_form_at_a_path_that_no_earlier_release_wrote(self) -> None:
        variables: Any = load_yaml((ROOT / "ansible" / "group_vars" / "all.yml").read_text())
        record = variables["compose_stack_aistor_workloads_first_bootstrap_record"]
        self.assertEqual("{{ compose_stack_compose_directory }}/aistor.workloads.first_bootstrap", record)
        self.assertEqual("{{ compose_stack_compose_directory }}/aistor.workloads.pending", variables["compose_stack_aistor_workloads_legacy_pending_marker"])
        steps: Any = load_yaml((ROLE / "tasks" / "storage.yml").read_text())
        copies = [task["ansible.builtin.copy"] for task in flat_tasks(steps) if "ansible.builtin.copy" in task]
        (written,) = [copy for copy in copies if "aistor_workloads" in str(copy["dest"])]
        self.assertEqual("{{ compose_stack_aistor_workloads_first_bootstrap_record }}", written["dest"])
        self.assertEqual(users.FIRST_BOOTSTRAP_TEXT, written["content"])
        self.assertNotEqual(users.FIRST_BOOTSTRAP_TEXT, users.PENDING_TEXT)
        call: Any = load_yaml((ROLE / "tasks" / "aistor_workload_users.yml").read_text())
        arguments = next(task["aistor_workload_users"] for task in call if "aistor_workload_users" in task)
        self.assertEqual("{{ compose_stack_aistor_workloads_first_bootstrap_record }}", arguments["first_bootstrap_record_file"])
        self.assertEqual("{{ compose_stack_aistor_workloads_legacy_pending_marker }}", arguments["legacy_pending_marker_file"])
        self.assertNotIn("pending_marker_file", arguments)

    def test_the_record_of_the_stack_step_resumes_a_first_bootstrap_and_goes_at_its_end(self) -> None:
        self.place(self.record_path, users.FIRST_BOOTSTRAP_TEXT)
        host = self.host()
        self.assertTrue(host.run())
        self.assertTrue(host.marker.exists)
        self.assertFalse(self.record_path.exists())

    def test_an_earlier_release_s_pending_marker_from_a_repair_that_stopped_gives_no_root_and_stops_a_plain_deploy(self) -> None:
        self.place(self.legacy_path, users.PENDING_TEXT)
        for with_record, ended in ((False, False), (True, False), (False, True)):
            with self.subTest(with_record=with_record, ended=ended):
                if with_record:
                    self.place(self.record_path, users.FIRST_BOOTSTRAP_TEXT)
                host = self.host()
                host.marker.exists = ended
                with self.assertRaises(users.WorkloadError) as caught:
                    host.run()
                self.assertIn("--aistor-workload-repair", str(caught.exception))
                self.assertIn("earlier release", str(caught.exception))
                self.assertEqual([], host.server.root_calls)
                self.assertTrue(self.legacy_path.exists())

    def test_an_approved_repair_clears_the_earlier_marker_and_the_next_plain_deploy_uses_no_root(self) -> None:
        self.place(self.legacy_path, users.PENDING_TEXT)
        host = self.host()
        host.run(repair=True)
        self.assertFalse(self.legacy_path.exists())
        host.server.root_calls.clear()
        self.assertEqual([], host.run())
        self.assertEqual([], host.server.root_calls)

    def test_a_file_at_the_record_s_path_with_another_text_is_refused(self) -> None:
        for text in (users.PENDING_TEXT, "", "first_bootstrap\n", users.FIRST_BOOTSTRAP_TEXT + "x"):
            with self.subTest(text=text):
                self.record_path.unlink(missing_ok=True)
                self.place(self.record_path, text)
                host = self.host()
                with self.assertRaises(users.WorkloadError):
                    host.run()
                self.assertEqual([], host.server.root_calls)


def flat_tasks(tasks: Any) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    for task in tasks or []:
        found.append(task)
        for key in ("block", "rescue", "always"):
            found.extend(flat_tasks(task.get(key)))
    return found


class MarkerTest(unittest.TestCase):
    def test_a_marker_that_is_not_a_plain_root_only_file_is_not_trusted(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "marker"
            marker = users.Marker(str(path))
            self.assertFalse(marker.present())
            path.write_text("x")
            path.chmod(0o644)
            with self.assertRaises(users.WorkloadError):
                marker.present()
            path.chmod(0o400)
            self.assertTrue(marker.present())
            self.assertEqual(0o400, stat.S_IMODE(os.lstat(path).st_mode))
            path.unlink()
            path.symlink_to(Path(scratch) / "elsewhere")
            with self.assertRaises(users.WorkloadError):
                marker.present()


class ResultFormTest(unittest.TestCase):
    def test_an_answer_that_is_not_user_information_is_refused_and_holds_no_part_of_the_text(self) -> None:
        planted = "planted-answer-value"
        for text in ("not json", json.dumps([planted]), json.dumps({"status": "success", "accessKey": "other", "userStatus": "enabled"}), planted):
            with self.subTest(text=text), self.assertRaises(users.WorkloadError) as caught:
                users.parse_user_info(text, "workload_bronze")
            self.assertNotIn(planted, str(caught.exception))

    def test_an_answer_that_names_a_key_twice_is_refused_whichever_value_comes_last(self) -> None:
        for first, last in (("disabled", "enabled"), ("enabled", "disabled")):
            text = f'{{"status": "success", "accessKey": "workload_bronze", "userStatus": "{first}", "userStatus": "{last}"}}'
            with self.subTest(last=last), self.assertRaises(users.WorkloadError):
                users.parse_user_info(text, "workload_bronze")

    def test_a_group_name_of_another_form_is_refused(self) -> None:
        text = json.dumps({"status": "success", "accessKey": "workload_bronze", "userStatus": "enabled", "memberOf": [{"name": "bad name"}]})
        with self.assertRaises(users.WorkloadError):
            users.parse_user_info(text, "workload_bronze")


if __name__ == "__main__":
    unittest.main()

"""The AIStor workload users: one user and one policy for each workload, made with the root pair once per host and checked live without it afterwards.

A stand-in server answers the module's ``mc`` and ``curl`` calls and keeps what the calls changed, so a second run shows that nothing changes. The cases hold
what the step can get wrong: a policy that is not the one the grants file gives, a user that keeps another policy or a group, a disabled user, a drifted live
state that a redeploy accepts, a root call on a host that was already bootstrapped, a refused sign-in or ``AccessDenied`` that sends the deploy to root, a
password in a command line, a password file that was lost and made again and replaces a working key, and a write in a check run. The real ``mc`` calls are the
host run's job.
"""

from __future__ import annotations

import ast
import contextlib
import copy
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
from tests.fast.notice_claims import claims_a_write
from tests.fast.test_aistor_project_user import REAL, real_documents
from tests.fast.test_aistor_project_user import bootstrap as project_bootstrap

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
# The pinned server's refusal of a policy attach for a user that is disabled: the client's failure status and this whole answer.
DISABLED_REFUSAL = json.dumps(
    {
        "status": "error",
        "error": {
            "message": "Unable to make user/group policy association.",
            "cause": {
                "message": "The specified user does not exist.",
                "error": {
                    "Code": "XMinioAdminNoSuchUser",
                    "Message": "The specified user does not exist.",
                    "BucketName": "",
                    "Key": "",
                    "RequestID": "0",
                    "HostID": "0",
                    "Region": "",
                },
            },
            "type": "fatal",
        },
    }
)
NAMES = sorted(grants.load_grants(GRANTS.read_text()))
STS_FIELDS = ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration")
# The module reads the expiration against the clock, so the stand-in's session ends long after any run of these tests.
STS_REPLY = sts_replies.reply(sts_replies.FIELDS | {"Expiration": "2999-01-01T00:00:00Z"})

# What a licensed server of the pinned image answered to the sign-in call (AssumeRole) on Dec 26 2026, each whole, with the HTTP status that the call's
# script prints after it: a wrong password, a user that is not there, and a disabled user with the right and with a wrong password.
LICENSED = {
    "sts_wrong": (
        '<?xml version="1.0" encoding="UTF-8"?>\n<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><Error'
        "><Type></Type><Code>AccessDenied</Code><Message>The request signature we calculated does not match the signatu"
        "re you provided. Check your key and signing method.</Message></Error><RequestId>18F4AE21D544D4ED</RequestId></"
        "ErrorResponse>\n403"
    ),
    "sts_absent": (
        '<?xml version="1.0" encoding="UTF-8"?>\n<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><Error'
        "><Type></Type><Code>AccessDenied</Code><Message>The Access Key Id you provided does not exist in our records.<"
        "/Message></Error><RequestId>18F4AE219231DB76</RequestId></ErrorResponse>\n403"
    ),
    "sts_disabled": (
        '<?xml version="1.0" encoding="UTF-8"?>\n<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><Error'
        "><Type></Type><Code>AccessDenied</Code><Message>Your account is disabled; please contact your administrator.</"
        "Message></Error><RequestId>18F4AE21ABD46F66</RequestId></ErrorResponse>\n403"
    ),
    "sts_disabled_wrong": (
        '<?xml version="1.0" encoding="UTF-8"?>\n<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><Error'
        "><Type></Type><Code>AccessDenied</Code><Message>Your account is disabled; please contact your administrator.</"
        "Message></Error><RequestId>18F4AE21BBEC2BD4</RequestId></ErrorResponse>\n403"
    ),
}
OUTDATED = "example-outdated-password-0123456789"


def file_value(name: str) -> str:
    return f"example-file-password-of-{name}-0123456789"


def as_stored(document: Any) -> Any:
    """A policy as the pinned server gives it back: the one resource that a statement names as text comes back as a list of that one."""
    if not isinstance(document, dict) or not isinstance(document.get("Statement"), list):
        return document
    held = [
        dict(each) | {"Resource": [each["Resource"]]} if isinstance(each, dict) and isinstance(each.get("Resource"), str) else each
        for each in document["Statement"]
    ]
    return document | {"Statement": held}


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
        # An answer that every sign-in call gets, whatever the user and the password.
        self.forced_sts: str | None = None
        self.dropped: set[str] = set()
        self.member_of: Any = "unset"
        self.sts_body = STS_REPLY
        self.sts_reply_line = "200"
        # A policy read that answers with another name and document than the policy holds: policy -> (the name answered, the document answered).
        self.answered: dict[str, tuple[str, dict[str, Any]]] = {}
        # Users whose root read of admin user info fails.
        self.unreadable: set[str] = set()
        # The groups that name a user before it is made: a user that is created with that name is in them.
        self.joins: dict[str, list[str]] = {}
        # The policies that each group holds (a group that is not named here holds readwrite), and a forced answer of ``admin policy entities``.
        self.group_policies: dict[str, list[str]] = {}
        self.holders_answer: Any = None
        self.writes: list[tuple[str, ...]] = []

    def __call__(self, call: Any) -> Any:
        self.calls.append(call)
        if call.kind in ("read", "policy_create", "user_add"):
            self.root_calls.append(call)
        if self.is_write(call):
            self.writes.append((call.kind,) if call.kind != "read" else tuple(call.arguments[:3]))
        return getattr(self, f"do_{call.kind}")(call)

    @staticmethod
    def is_write(call: Any) -> bool:
        reads = (("admin", "policy", "info"), ("admin", "user", "info"), ("admin", "policy", "entities"))
        return call.kind in ("policy_create", "user_add") or (call.kind == "read" and tuple(call.arguments[:3]) not in reads)

    def holders(self, policy: str) -> Any:
        """The answer of ``mc --json admin policy entities --policy``: one mapping of the policy with its users and its groups, each a list or null, and
        no mapping at all when nobody holds it, as the pinned server answers."""
        if self.holders_answer is not None:
            return self.holders_answer
        held = sorted(name for name, account in self.accounts.items() if policy in account["policies"])
        groups = sorted(name for name, policies in self.group_policies.items() if policy in policies)
        result: dict[str, Any] = {"timestamp": "2026-11-25T00:00:00.000000000Z"}
        if held or groups:
            result["policyMappings"] = [{"policy": policy, "users": held or None, "groups": groups or None}]
        return users.Result(0, json.dumps({"status": "success", "result": result}) + "\n")

    def do_policy_create(self, call: Any) -> Any:
        if "policy_create" not in self.dropped:
            self.policies[call.arguments[0]] = json.loads(call.stdin or "{}")
        return users.Result(0, "")

    def do_user_add(self, call: Any) -> Any:
        if "user_add" in self.dropped:
            return users.Result(0, "")
        groups = list(self.joins.get(call.arguments[0], []))
        self.accounts[call.arguments[0]] = {"status": "enabled", "policies": [], "groups": groups, "password": (call.stdin or "").rstrip("\n")}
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
            "updatedAt": "2026-11-25T00:00:00.000000000Z",
        }
        return users.Result(0, json.dumps(document))

    def policy_info(self, policy: str) -> Any:
        if policy not in self.policies:
            return users.Result(1, NO_SUCH_POLICY)
        name, document = self.answered.get(policy, (policy, self.policies[policy]))
        return users.Result(0, json.dumps({"status": "success", "policy": name, "policyInfo": {"PolicyName": name, "Policy": as_stored(document)}}))

    def do_read(self, call: Any) -> Any:
        words = call.arguments
        if words[:3] == ("admin", "policy", "info"):
            return self.policy_info(words[4])
        if words[:3] == ("admin", "policy", "entities"):
            return self.holders(words[5])
        if words[:3] == ("admin", "user", "info"):
            return users.Result(1, "mc: <ERROR> Unable to get user info") if words[4] in self.unreadable else self.info(words[4])
        if words[:3] == ("admin", "policy", "attach") and self.accounts[words[6]]["status"] == "disabled":
            return users.Result(1, DISABLED_REFUSAL + "\n")
        if words[:3] == ("admin", "policy", "attach") and "attach" in self.dropped:
            return users.Result(0, "")
        if words[:3] == ("admin", "user", "enable") and "enable" in self.dropped:
            return users.Result(0, "")
        if words[:3] == ("admin", "policy", "attach"):
            self.accounts[words[6]]["policies"].append(words[4])
        elif words[:3] == ("admin", "user", "enable"):
            self.accounts[words[4]]["status"] = "enabled"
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
        account = self.accounts.get(call.arguments[1])
        if account is None:
            return users.Result(0, '{"Code": "XMinioAdminNoSuchUser"}\n404')
        body = {"policyName": ",".join(account["policies"]), "status": account["status"], "memberOf": list(account["groups"])}
        if self.member_of != "unset":
            body["memberOf"] = self.member_of
        return users.Result(0, json.dumps(body) + "\n200")

    def do_sts(self, call: Any) -> Any:
        """The answers of a licensed server of the pinned image (``LICENSED``). Not read there: a user that holds no policy, which keeps the stand-in's
        earlier answer, a refusal of the key."""
        if self.forced_sts is not None:
            return users.Result(0, self.forced_sts)
        if self.access_denied:
            return users.Result(0, "<ErrorResponse><Error><Code>AccessDenied</Code></Error></ErrorResponse>\n403")
        account = self.accounts.get(call.arguments[0])
        if account is None:
            return users.Result(0, LICENSED["sts_absent"])
        if account["status"] != "enabled":
            return users.Result(0, LICENSED["sts_disabled"])
        if account["password"] != (call.stdin or "").rstrip("\n") or not account["policies"]:
            return users.Result(0, LICENSED["sts_wrong"])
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
    def test_a_repair_writes_what_is_missing_and_keeps_the_key_that_signs_in(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.accounts["workload_bronze"]["policies"].clear()
        host.server.accounts["workload_gold"]["policies"].clear()
        host.server.accounts["workload_gold"]["status"] = "disabled"
        host.server.policies["workload_silver"]["Statement"].append({"Effect": "Allow", "Action": ["s3:*"], "Resource": "*"})
        kept = {name: dict(store.kept or {}) for name, store in host.stores.items()}
        host.run(repair=True)
        for name in ("bronze", "gold", "silver"):
            account = host.server.accounts[f"workload_{name}"]
            self.assertEqual(("enabled", [f"workload_{name}"], []), (account["status"], account["policies"], account["groups"]))
        self.assertEqual(grants.policy_document(BUCKET, grants.load_grants(GRANTS.read_text())["silver"]), host.server.policies["workload_silver"])
        self.assertEqual(kept, {name: store.kept for name, store in host.stores.items()})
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
        self.assertIn("No run changes the password", str(caught.exception))
        # A repair gives no password to a user that is there, so the advice is to remove the user first.
        self.assertIn("removes that user in AIStor by hand", str(caught.exception))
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


class WriteOrderTest(unittest.TestCase):
    """The policy is written and read back before the user is created or enabled, the attach is the last write, and no write disables a user: the pinned
    server answers a policy attach for a disabled user as for a user that does not exist (the stand-in answers so too)."""

    WIDER = {"Effect": "Allow", "Action": ["s3:*"], "Resource": "*"}

    @staticmethod
    def writes(host: Host) -> list[tuple[str, ...]]:
        return [(call.kind,) if call.kind != "read" else tuple(call.arguments[:3]) for call in host.server.root_calls if FakeAistor.is_write(call)]

    @staticmethod
    def state(host: Host) -> dict[str, Any]:
        return {key: host.server.accounts["workload_bronze"][key] for key in ("status", "policies", "groups")}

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

    def test_a_new_host_gets_each_policy_then_its_user_and_the_attach_last(self) -> None:
        host = Host()
        host.run(first=True)
        self.assertEqual([("policy_create",), ("user_add",), ("admin", "policy", "attach")] * len(NAMES), self.writes(host))

    def test_a_user_that_holds_another_policy_and_is_in_a_group_stops_the_step_before_any_write(self) -> None:
        for own, status in (([], "disabled"), (["workload_bronze"], "disabled"), (["workload_bronze"], "enabled")):
            with self.subTest(own=own, status=status):
                host = Host()
                host.run(first=True)
                account = host.server.accounts["workload_bronze"]
                account.update({"status": status, "policies": [*own, "readwrite"], "groups": ["everyone"]})
                host.server.policies["workload_bronze"]["Statement"].append(self.WIDER)
                before = json.loads(json.dumps(account))
                host.server.root_calls.clear()
                with self.assertRaises(users.WorkloadError) as caught:
                    host.run(repair=True)
                self.assertEqual(users.FOREIGN.format(name="bronze"), str(caught.exception))
                for words in ("removes that user in AIStor by hand", "--aistor-workload-repair", "makes it again from its password file"):
                    self.assertIn(words, str(caught.exception))
                for name in ("readwrite", "everyone"):
                    self.assertNotIn(name, str(caught.exception))
                self.assertEqual([], self.writes(host))
                self.assertEqual(before, account)
                self.assertIn(self.WIDER, host.server.policies["workload_bronze"]["Statement"])

    def test_a_disabled_account_is_enabled_only_after_its_policy_reads_back_and_gets_the_policy_last(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.accounts["workload_bronze"].update({"status": "disabled", "policies": []})
        host.server.policies["workload_bronze"]["Statement"].append(self.WIDER)
        host.server.root_calls.clear()
        host.run(repair=True)
        self.assertEqual([("policy_create",), ("admin", "user", "enable"), ("admin", "policy", "attach")], self.writes(host))
        calls = host.server.root_calls
        create = next(n for n, call in enumerate(calls) if call.kind == "policy_create")
        enable = next(n for n, call in enumerate(calls) if tuple(call.arguments[:3]) == ("admin", "user", "enable"))
        # The read back of the written policy, then the enable's own read of it.
        self.assertEqual(2, sum(1 for call in calls[create + 1 : enable] if tuple(call.arguments[:3]) == ("admin", "policy", "info")))
        self.assertEqual({"status": "enabled", "policies": ["workload_bronze"], "groups": []}, self.state(host))

    def test_an_account_whose_status_is_neither_enabled_nor_disabled_stops_the_repair_before_any_write(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.accounts["workload_bronze"]["status"] = "pending"
        host.server.policies["workload_bronze"]["Statement"].append(self.WIDER)
        host.server.root_calls.clear()
        with self.assertRaises(users.WorkloadError):
            host.run(repair=True)
        self.assertEqual([], self.writes(host))
        self.assertIn(self.WIDER, host.server.policies["workload_bronze"]["Statement"])

    def test_a_drifted_policy_of_an_enabled_account_is_replaced_and_nothing_else_is_written(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.policies["workload_bronze"]["Statement"].append(self.WIDER)
        host.server.root_calls.clear()
        host.run(repair=True)
        self.assertEqual([("policy_create",)], self.writes(host))
        self.assertNotIn(self.WIDER, host.server.policies["workload_bronze"]["Statement"])

    def test_a_user_that_is_gone_is_created_after_its_policy_reads_back_and_gets_the_policy_last(self) -> None:
        host = Host()
        host.run(first=True)
        del host.server.accounts["workload_bronze"]
        host.server.policies["workload_bronze"]["Statement"].append(self.WIDER)
        host.server.root_calls.clear()
        host.run(repair=True)
        self.assertEqual([("policy_create",), ("user_add",), ("admin", "policy", "attach")], self.writes(host))
        calls = host.server.root_calls
        add = next(n for n, call in enumerate(calls) if call.kind == "user_add")
        self.assertEqual(("admin", "user", "info"), tuple(calls[add + 1].arguments[:3]), "the created user is read back before its policy is attached")

    def test_a_created_user_that_reads_back_in_a_group_is_not_given_its_policy(self) -> None:
        host = Host()
        host.run(first=True)
        del host.server.accounts["workload_bronze"]
        host.server.joins = {"workload_bronze": ["everyone"]}
        host.server.root_calls.clear()
        with self.assertRaises(users.WorkloadError) as caught:
            host.run(repair=True)
        self.assertIn("does not read back enabled with no policy and no group", str(caught.exception))
        self.assertEqual([("user_add",)], self.writes(host))
        self.assertEqual([], host.server.accounts["workload_bronze"]["policies"])


DENY_ALL = {"Version": "2012-10-17", "Statement": [{"Effect": "Deny", "Action": ["s3:*"], "Resource": ["arn:aws:s3:::*"]}]}
SECOND = "synthetic-second"
BRONZE = "workload_bronze"


class Stopped(BaseException):
    """The run ended at a call, as a deploy that is cut off does."""


def stopping(host: Host, after: int) -> Any:
    """The host's server for a run that is cut off at the write that follows ``after`` writes of this run."""
    host.server.writes.clear()

    def run(call: Any) -> Any:
        if FakeAistor.is_write(call) and len(host.server.writes) >= after:
            raise Stopped
        return host.server(call)

    return run


def rights(server: FakeAistor, name: str) -> frozenset[str]:
    """What a user may do, as the set of the documents that reach it through its policies and its groups: nothing unless it is there and enabled."""
    account = server.accounts.get(name)
    if account is None or account["status"] != "enabled":
        return frozenset()
    names = [*account["policies"], *(policy for group in account["groups"] for policy in server.group_policies.get(group, ["readwrite"]))]
    held = {users.normalised(server.policies[policy]) for policy in names if policy in server.policies}
    return frozenset(held | {f"built-in {policy}" for policy in names if policy in ("readwrite", "readonly", "consoleAdmin") and policy not in server.policies})


def kept_state(host: Host) -> Any:
    return json.loads(json.dumps([host.server.accounts, host.server.policies, host.server.group_policies]))


def run_with(host: Host, runner: Any, *, repair: bool = True, first: bool = False) -> list[str]:
    """One deploy of the host through ``runner``, which stands before its server."""
    if first:
        host.pending.exists = True
    actions: list[str] = users.reconcile(runner, host.marker, host.pending, host.workloads(), host.audit, repair=repair, check_only=False)
    return actions


class NoRemovalTest(unittest.TestCase):
    """No run of the step takes a policy or a group away from an account, and none writes a policy's document while another user or a group holds that
    policy: a root step that finds either stops before its first write to any workload account with a fixed message.

    Failure modes: a repair takes a deny off and stops with readwrite left; it rewrites a policy that a second user or a group holds; it takes a holders
    answer that leaves out the account's own user, or one of another policy, as nobody holding it; it removes a group that the server confirms and does
    not make, and enables the user when the next answer leaves the groups out; a workload that comes later in the grants file is found after the first
    workload was written."""

    def assert_stopped(self, host: Host, phrase: str, *, first: bool = False) -> None:
        before = kept_state(host)
        host.server.writes.clear()
        with self.assertRaises(users.WorkloadError) as caught:
            host.run(repair=not first, first=first)
        self.assertEqual([], host.server.writes, "the step stopped before its first write")
        self.assertEqual(before, kept_state(host))
        self.assertIn(phrase, str(caught.exception))
        self.assertIn("--aistor-workload-repair", str(caught.exception))

    def test_a_deny_and_readwrite_beside_the_own_policy_stay_when_a_repair_is_cut_off_and_stop_it_before_any_write(self) -> None:
        for status in ("enabled", "disabled"):
            with self.subTest(status=status):
                host = Host()
                host.run(first=True)
                host.server.policies["deny_all"] = json.loads(json.dumps(DENY_ALL))
                host.server.accounts[BRONZE].update(status=status, policies=["deny_all", "readwrite", BRONZE])
                with self.assertRaises((Stopped, users.WorkloadError)):
                    run_with(host, stopping(host, 1))
                self.assertEqual(["deny_all", "readwrite", BRONZE], host.server.accounts[BRONZE]["policies"], "a run that is cut off took the deny off")
                self.assert_stopped(host, users.FOREIGN.format(name="bronze"))

    def test_a_policy_that_a_second_user_or_a_group_holds_is_not_written_again(self) -> None:
        for holder in ("user", "group", "disabled user"):
            with self.subTest(holder=holder):
                host = Host()
                host.run(first=True)
                host.server.policies[BRONZE]["Statement"].append(WriteOrderTest.WIDER)
                if holder == "group":
                    host.server.group_policies["analysts"] = [BRONZE]
                else:
                    status = "disabled" if holder == "disabled user" else "enabled"
                    host.server.accounts[SECOND] = {"status": status, "policies": ["readonly", BRONZE], "groups": [], "password": "x" * 20}
                before = json.loads(json.dumps(host.server.policies[BRONZE]))
                with self.assertRaises(users.WorkloadError):
                    host.run(repair=True)
                self.assertEqual(before, host.server.policies[BRONZE], "the document that the other holder uses was written again")
                self.assert_stopped(host, users.SHARED.format(name="bronze"))

    def test_a_group_is_never_removed_so_a_later_answer_that_leaves_the_groups_out_enables_nothing(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.accounts[BRONZE].update(status="disabled", groups=["everyone"])
        host.server.writes.clear()
        with self.assertRaises(users.WorkloadError):
            host.run(repair=True)
        self.assertEqual([], host.server.writes, "a removal from a group was sent")
        self.assertEqual(("disabled", ["everyone"]), (host.server.accounts[BRONZE]["status"], host.server.accounts[BRONZE]["groups"]))
        self.assert_stopped(host, users.FOREIGN.format(name="bronze"))

    def test_a_workload_that_comes_last_in_the_grants_file_stops_the_step_before_the_first_workload_is_written(self) -> None:
        last = f"workload_{NAMES[-1]}"
        for first in (False, True):
            with self.subTest(first=first):
                host = Host()
                host.run(first=True)
                host.marker.exists = not first
                host.server.accounts[f"workload_{NAMES[0]}"]["policies"] = []
                host.server.accounts[last]["policies"].append("readwrite")
                self.assert_stopped(host, users.FOREIGN.format(name=NAMES[-1]), first=first)

    def test_a_holders_answer_that_is_not_whole_or_is_of_another_policy_stops_the_step_before_any_write(self) -> None:
        def holders(result: dict[str, Any]) -> Any:
            return users.Result(0, json.dumps({"status": "success", "result": {"timestamp": "2026-11-25T00:00:00Z"} | result}) + "\n")

        answers = {
            "the mapping left out while the account's user holds the policy": holders({}),
            "a mapping without the account's own user": holders({"policyMappings": [{"policy": BRONZE, "users": [SECOND], "groups": None}]}),
            "a mapping of another policy": holders({"policyMappings": [{"policy": "readonly", "users": [BRONZE], "groups": None}]}),
            "two mappings": holders({"policyMappings": [{"policy": BRONZE, "users": [BRONZE], "groups": None}] * 2}),
            "a mapping that names nobody": holders({"policyMappings": [{"policy": BRONZE, "users": None, "groups": None}]}),
            "a mapping without its groups": holders({"policyMappings": [{"policy": BRONZE, "users": [BRONZE]}]}),
            "a user named twice": holders({"policyMappings": [{"policy": BRONZE, "users": [BRONZE, BRONZE], "groups": None}]}),
            "an added field": holders({"more": 1}),
            "a failed call": users.Result(1, "mc: <ERROR> Unable to list policy entities"),
            "an error of the client": users.Result(1, NO_SUCH_POLICY),
            "an empty answer": users.Result(0, ""),
        }
        # Each answer is given once while the workload's user holds the policy and once while it holds nothing, where only the answer's own form can stop
        # the step. The mapping left out is then the real answer for a policy that nobody holds.
        for name, answer in answers.items():
            for held in ([BRONZE], list[str]()):
                if not held and name.startswith("the mapping left out"):
                    continue
                with self.subTest(name, held=held):
                    host = Host()
                    host.run(first=True)
                    host.server.policies[BRONZE]["Statement"].append(WriteOrderTest.WIDER)
                    host.server.accounts[BRONZE]["policies"] = held
                    host.server.holders_answer = answer
                    before = kept_state(host)
                    host.server.writes.clear()
                    with self.assertRaises(users.WorkloadError):
                        host.run(repair=True)
                    self.assertEqual(([], before), (host.server.writes, kept_state(host)))

    def test_the_declared_form_of_the_holders_answer_is_the_one_of_the_project_users_module(self) -> None:
        self.assertEqual(project_bootstrap.REPLIES["aistor.policy_holders"], users.HOLDERS)
        for name in ("holders of a policy that nobody holds", "holders one user", "holders two users", "holders two users and a group"):
            for document in real_documents(name):
                with self.subTest(name):
                    self.assertIsInstance(users.accepted_json(users.HOLDERS, document), dict)
        self.assertEqual((["user_one", "user_two"], ["group_one"]), users.parse_holders(REAL["holders two users and a group"][2], "p_one"))
        self.assertEqual(([], []), users.parse_holders(REAL["holders of a policy that nobody holds"][2], "p_one"))


START_STATUS = ("absent", "enabled", "disabled")
START_POLICY = ("absent", "other", "other held", "right", "right held")
START_FOREIGN: tuple[tuple[str, ...], ...] = ((), ("readwrite",), ("deny_all", "readwrite"))
START_GROUP = ("none", "shown")
# Who else holds the account's own policy by its name: nobody, a second user, or a group that has a member of its own.
START_SECOND = ("nobody", "user", "group")
THIRD = "synthetic-third"
MODES = ("first bootstrap", "repair")
State = tuple[str, str, tuple[str, ...], str, str]


def start_states() -> list[State]:
    """Every start state of one workload account: its user's status, its own policy (absent, with another document or the right one, held by the user or
    not), the foreign policies that the user holds, its group and who else holds the account's own policy by its name, also while that policy is
    missing. A user that is absent holds nothing. The module keeps no record of groups, so a group that no answer shows is no state of this table."""
    return [
        (status, policy, foreign, group, second)
        for status in START_STATUS
        for policy in START_POLICY
        if not (status == "absent" and policy.endswith("held"))
        for foreign in (START_FOREIGN if status != "absent" else START_FOREIGN[:1])
        for group in (START_GROUP if status != "absent" else START_GROUP[:1])
        for second in START_SECOND
    ]


def host_of(mode: str) -> Host:
    """The host that a run of ``mode`` starts on: a new one with the stack step's record for a first bootstrap, one whose first bootstrap ended for a
    repair."""
    host = Host()
    if mode == "first bootstrap":
        host.pending.exists = True
    else:
        host.run(first=True)
    return host


def started(base: Host, state: State) -> Host:
    """A copy of ``base`` whose account of bronze is in the start state."""
    status, own, foreign, group, second = state
    host = copy.deepcopy(base)
    server = host.server
    bronze = next(workload for workload in host.workloads() if workload.user == BRONZE)
    server.policies["deny_all"] = json.loads(json.dumps(DENY_ALL))
    server.policies.pop(BRONZE, None)
    if own != "absent":
        server.policies[BRONZE] = json.loads(json.dumps(bronze.document))
        if own.startswith("other"):
            server.policies[BRONZE]["Statement"].append(WriteOrderTest.WIDER)
    server.accounts.pop(BRONZE, None)
    if status != "absent":
        held = [*foreign, *([BRONZE] if own.endswith("held") else [])]
        server.accounts[BRONZE] = {"status": status, "policies": held, "groups": [] if group == "none" else ["everyone"], "password": bronze.password}
    if second == "user":
        server.accounts[SECOND] = {"status": "enabled", "policies": [BRONZE], "groups": [], "password": "x" * 20}
    elif second == "group":
        server.group_policies["analysts"] = [BRONZE]
        server.accounts[THIRD] = {"status": "enabled", "policies": [], "groups": ["analysts"], "password": "x" * 20}
    return host


def deploy(host: Host, mode: str, runner: Any = None) -> list[str]:
    actions: list[str] = users.reconcile(
        runner or host.server, host.marker, host.pending, host.workloads(), host.audit, repair=mode == "repair", check_only=False
    )
    return actions


class EveryStartStateTest(unittest.TestCase):
    """The rule over every start state of the stand-in server, in a first bootstrap and in an approved repair, for a run that ends and for one that is cut
    off after each of its writes: no user loses a policy or a group, no policy that is not the account's own changes, and what each user of the server
    may do afterwards is what it could do before or exactly the account's own policy.

    Failure modes: a write takes a policy or a group away; a run that stops between two writes leaves an account with more than before; a write of a
    policy's document, also of one that was missing, changes what a second user or a group's member may do; an enable makes a foreign policy or a
    group's policy usable."""

    def judge(self, mode: str) -> int:
        base = host_of(mode)
        wanted = {workload.user: frozenset({users.normalised(workload.document)}) for workload in base.workloads()}
        runs = 0
        for state in start_states():
            whole = started(base, state)
            whole.server.writes.clear()
            with contextlib.suppress(users.WorkloadError):
                deploy(whole, mode)
            for cut in (None, *range(len(whole.server.writes))):
                host, before = (whole if cut is None else started(base, state)), started(base, state)
                if cut is not None:
                    with self.assertRaises(Stopped):
                        deploy(host, mode, stopping(host, cut))
                runs += 1
                with self.subTest(mode=mode, state=state, cut=cut):
                    for name, found in before.server.accounts.items():
                        after = host.server.accounts.get(name)
                        if after is None:
                            self.fail("a user was removed")
                        self.assertLessEqual(set(found["policies"]), set(after["policies"]), "a policy was taken away")
                        self.assertLessEqual(set(found["groups"]), set(after["groups"]), "a group was taken away")
                    for name in {*before.server.accounts, *host.server.accounts}:
                        allowed = {rights(before.server, name)} | ({wanted[name]} if name in wanted else set())
                        self.assertIn(rights(host.server, name), allowed, f"{name} may do more than before and not exactly its own policy")
                    for name, document in before.server.policies.items():
                        if name != BRONZE:
                            self.assertEqual(document, host.server.policies.get(name), "a policy that is not the account's own changed")
        return runs

    def test_no_first_bootstrap_leaves_any_user_with_more_than_before_or_than_exactly_its_own_policy(self) -> None:
        self.assertGreater(self.judge("first bootstrap"), 200)

    def test_no_repair_leaves_any_user_with_more_than_before_or_than_exactly_its_own_policy(self) -> None:
        self.assertGreater(self.judge("repair"), 200)

    def test_a_missing_policy_name_that_a_second_user_or_a_group_holds_stops_every_run_before_any_write_with_the_notice(self) -> None:
        for mode in MODES:
            for second in START_SECOND[1:]:
                with self.subTest(mode=mode, second=second):
                    host = started(host_of(mode), ("absent", "absent", (), "none", second))
                    before = kept_state(host)
                    host.server.writes.clear()
                    with self.assertRaises(users.WorkloadError) as caught:
                        deploy(host, mode)
                    self.assertEqual(([], before), (host.server.writes, kept_state(host)), "the step wrote while another holds the name")
                    self.assertEqual(users.SHARED.format(name="bronze"), caught.exception.notice)

    def test_a_later_account_whose_missing_policy_name_another_holds_stops_the_run_before_any_write_to_an_earlier_account(self) -> None:
        last = NAMES[-1]
        for mode in MODES:
            for second in START_SECOND[1:]:
                with self.subTest(mode=mode, second=second):
                    host = started(host_of(mode), ("absent", "absent", (), "none", "nobody"))
                    host.server.policies.pop(f"workload_{last}", None)
                    host.server.accounts.pop(f"workload_{last}", None)
                    if second == "user":
                        host.server.accounts[SECOND] = {"status": "disabled", "policies": [f"workload_{last}"], "groups": [], "password": "x" * 20}
                    else:
                        host.server.group_policies["analysts"] = [f"workload_{last}"]
                    before = kept_state(host)
                    host.server.writes.clear()
                    with self.assertRaises(users.WorkloadError) as caught:
                        deploy(host, mode)
                    self.assertEqual(([], before), (host.server.writes, kept_state(host)), "the account of bronze was written before the stop")
                    self.assertEqual(users.SHARED.format(name=last), caught.exception.notice)

    def test_a_found_user_whose_status_is_not_one_of_the_servers_two_words_stops_every_run_before_any_write(self) -> None:
        for mode in MODES:
            for word in ("absent", "pending", "", "Enabled", "DISABLED"):
                for own in ("right held", "other held", "absent"):
                    with self.subTest(mode=mode, word=word, own=own):
                        host = started(host_of(mode), ("enabled", own, (), "none", "nobody"))
                        host.server.accounts[BRONZE]["status"] = word
                        before = kept_state(host)
                        host.server.writes.clear()
                        with self.assertRaises(users.WorkloadError) as caught:
                            deploy(host, mode)
                        self.assertEqual(([], before), (host.server.writes, kept_state(host)))
                        self.assertIsNone(caught.exception.notice, "an answer that is not in its documented form gives no notice")

    def test_the_live_check_refuses_a_status_that_is_not_one_of_the_servers_two_words(self) -> None:
        for word in ("absent", "pending", ""):
            with self.subTest(word=word):
                host = host_of("repair")
                host.server.accounts[BRONZE]["status"] = word
                with self.assertRaises(users.WorkloadError) as caught:
                    host.run()
                self.assertNotIn("its user is not enabled", str(caught.exception), "the word was read as a status")
        host = host_of("repair")
        host.server.accounts[BRONZE]["status"] = "disabled"
        with self.assertRaises(users.WorkloadError) as caught:
            host.run()
        self.assertIn("bronze: its user is not enabled", str(caught.exception))


class WriteProofTest(unittest.TestCase):
    """Each kind of write (a policy's document, a user's create, an enable, an attach) has one function that makes the call, and that function makes it
    only after its own fresh reads: of who holds the policy's name, of the server's answer that the user does not exist, of a user that holds nothing
    foreign beside a policy that reads back. The search for a call outside its function is ``WriteProofTest`` of the project user's tests, which reads
    this module too.

    Failure modes: a path writes a policy while another user or a group holds its name, creates over a user that is there, or enables or attaches for
    a user that holds a foreign policy or that a group names."""

    def setUp(self) -> None:
        self.host = host_of("repair")
        self.bronze = next(workload for workload in self.host.workloads() if workload.user == BRONZE)
        self.server = self.host.server

    def refused(self, call: Any, notice: str | None = None) -> None:
        before = kept_state(self.host)
        self.server.writes.clear()
        with self.assertRaises(users.WorkloadError) as caught:
            call()
        self.assertEqual(([], before), (self.server.writes, kept_state(self.host)), "the function wrote without its proof")
        self.assertEqual(None if notice is None else notice.format(name="bronze"), caught.exception.notice)

    def test_a_policys_document_is_not_written_while_another_user_or_a_group_holds_its_name_whether_the_policy_exists_or_not(self) -> None:
        for there in (True, False):
            for second in ("user", "group", "an answer that is not whole"):
                with self.subTest(there=there, second=second):
                    self.setUp()
                    if there:
                        self.server.policies[BRONZE]["Statement"].append(WriteOrderTest.WIDER)
                    else:
                        del self.server.policies[BRONZE]
                    self.server.accounts[BRONZE]["policies"] = []
                    if second == "user":
                        self.server.accounts[SECOND] = {"status": "disabled", "policies": [BRONZE], "groups": [], "password": "x" * 20}
                    elif second == "group":
                        self.server.group_policies["analysts"] = [BRONZE]
                    else:
                        self.server.holders_answer = users.Result(1, "mc: <ERROR> Unable to list policy entities")
                    self.refused(lambda: users.write_policy(self.server, self.bronze, []), None if second.startswith("an answer") else users.SHARED)

    def test_a_policys_document_that_nobody_else_holds_is_written_and_read_back(self) -> None:
        self.server.policies[BRONZE]["Statement"].append(WriteOrderTest.WIDER)
        self.server.writes.clear()
        users.write_policy(self.server, self.bronze, [BRONZE])
        self.assertEqual([("policy_create",)], self.server.writes)
        self.assertEqual(users.normalised(self.bronze.document), users.normalised(self.server.policies[BRONZE]))

    def test_a_user_is_created_only_after_the_servers_own_answer_that_it_does_not_exist(self) -> None:
        self.refused(lambda: users.add_user(self.server, self.bronze))
        self.server.accounts[BRONZE].update(status="disabled", policies=["readwrite"])
        self.refused(lambda: users.add_user(self.server, self.bronze))
        del self.server.accounts[BRONZE]
        self.server.unreadable.add(BRONZE)
        self.refused(lambda: users.add_user(self.server, self.bronze))
        self.server.unreadable.clear()
        self.server.writes.clear()
        users.add_user(self.server, self.bronze)
        self.assertEqual([("user_add",)], self.server.writes)
        self.assertEqual(("enabled", [], []), tuple(self.server.accounts[BRONZE][key] for key in ("status", "policies", "groups")))

    def unclean(self) -> Any:
        """Each state in which neither an enable nor an attach may be sent for the workload's user, with its notice."""
        account = self.server.accounts[BRONZE]
        yield "a foreign policy beside its own", users.FOREIGN
        account["policies"] = ["readwrite"]
        yield "a foreign policy", users.FOREIGN
        account.update(policies=[], groups=["everyone"])
        yield "a group", users.FOREIGN
        account["groups"] = []
        self.server.policies[BRONZE]["Statement"].append(WriteOrderTest.WIDER)
        yield "a document that differs", None
        del self.server.policies[BRONZE]
        yield "a policy that is missing", None
        self.server.policies[BRONZE] = json.loads(json.dumps(self.bronze.document))
        del self.server.accounts[BRONZE]
        yield "a user that is not there", None

    def test_a_user_is_enabled_only_when_it_holds_nothing_foreign_and_its_policy_reads_back(self) -> None:
        self.server.accounts[BRONZE].update(status="disabled", policies=["readwrite", BRONZE])
        for name, notice in self.unclean():
            with self.subTest(name):
                self.refused(lambda: users.enable_user(self.server, self.bronze), notice)
        self.setUp()
        self.server.accounts[BRONZE].update(status="disabled", policies=[])
        self.server.writes.clear()
        users.enable_user(self.server, self.bronze)
        self.assertEqual(([("admin", "user", "enable")], "enabled"), (self.server.writes, self.server.accounts[BRONZE]["status"]))

    def test_a_policy_is_attached_only_to_an_enabled_user_that_holds_nothing_foreign_and_only_when_it_reads_back(self) -> None:
        self.server.accounts[BRONZE]["policies"] = ["readwrite", BRONZE]
        for name, notice in self.unclean():
            with self.subTest(name):
                self.refused(lambda: users.attach_policy(self.server, self.bronze), notice)
        self.setUp()
        self.server.accounts[BRONZE].update(status="disabled", policies=[])
        self.refused(lambda: users.attach_policy(self.server, self.bronze))
        self.server.accounts[BRONZE]["status"] = "enabled"
        self.server.writes.clear()
        users.attach_policy(self.server, self.bronze)
        self.assertEqual(([("admin", "policy", "attach")], [BRONZE]), (self.server.writes, self.server.accounts[BRONZE]["policies"]))


class LicensedSignInTest(unittest.TestCase):
    """The sign-in call tells the answers of a licensed server apart by the whole known answer: the status, the document's form, its code and its
    message. A wrong password and a user that is not there do not sign in; a disabled user is a case of its own, since no password can be judged
    there; the answer of a server without a licence and every unknown refusal stop the step, and none of them leads to a call as root.

    Failure modes: an outdated password of OpenBao stops the step, so the password file is never tried; a disabled or missing user stops a deploy
    with the reason of an offline server; an unknown refusal counts as a wrong password and sends the step on; a refused sign-in sets a password."""

    def answered(self, output: str) -> bool:
        signed: bool = users.signed_in(lambda call: users.Result(0, output), BRONZE, OUTDATED)
        return signed

    def test_a_wrong_password_does_not_sign_in(self) -> None:
        self.assertIs(False, self.answered(LICENSED["sts_wrong"]))

    def test_a_user_that_is_not_there_is_a_case_of_its_own(self) -> None:
        with self.assertRaises(users.AbsentUser):
            self.answered(LICENSED["sts_absent"])

    def test_a_disabled_user_is_a_case_of_its_own_whatever_the_password(self) -> None:
        for name in ("sts_disabled", "sts_disabled_wrong"):
            with self.subTest(name), self.assertRaises(users.DisabledUser):
                self.answered(LICENSED[name])

    def test_the_answer_without_a_licence_and_every_unknown_refusal_stop_the_step(self) -> None:
        known, message = LICENSED["sts_wrong"], "The request signature we calculated does not match the signature you provided."
        bare = (
            '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>AccessDenied</Code><Message>{}</Message><RequestId>18F4AE21D544D4ED</RequestId></Error>\n403'
        )
        cases = {
            "the bare form of a server without a licence": bare.format("No license is installed"),
            "a known message in the bare form": bare.format(message + " Check your key and signing method."),
            "an unknown message": known.replace(message, "Another reason."),
            "a known message after other words": known.replace("<Message>", "<Message>No license is installed. "),
            "a known answer at another status": known[:-3] + "400",
            "a known message under another code": known.replace("AccessDenied", "SignatureDoesNotMatch"),
            "a field beside the known ones": known.replace("</Error>", "</Error><Extra>x</Extra>"),
            "the known answer after other text": "x" + known,
            "the known answer twice": known[:-4] + known,
            "another namespace": known.replace("https://sts.amazonaws.com", "https://example.invalid"),
            "the disabled message inside a comment of the absent answer": LICENSED["sts_absent"].replace(
                "<Error>", "<!-- Your account is disabled; please contact your administrator. --><Error>"
            ),
            "a code alone": "<ErrorResponse><Error><Code>SignatureDoesNotMatch</Code></Error></ErrorResponse>\n403",
            "access denied alone": "<ErrorResponse><Error><Code>AccessDenied</Code></Error></ErrorResponse>\n403",
        }
        for name, output in cases.items():
            with self.subTest(name):
                with self.assertRaises(users.WorkloadError) as caught:
                    self.answered(output)
                self.assertNotIsInstance(caught.exception, (users.DisabledUser, users.AbsentUser))
                self.assertIsNone(caught.exception.notice)
                host = host_of("repair")
                host.server.forced_sts = output
                for repair in (False, True):
                    host.server.root_calls.clear()
                    host.server.writes.clear()
                    with self.assertRaises(users.WorkloadError) as stopped:
                        host.run(repair=repair)
                    self.assertIsNone(stopped.exception.notice)
                    self.assertEqual([], host.server.writes, "an unknown refusal led to a write")
                    self.assertEqual([], [] if repair else host.server.root_calls, "an unknown refusal led to root")

    def test_an_outdated_sign_in_of_openbao_is_followed_by_the_password_file_in_a_first_bootstrap_and_in_a_repair(self) -> None:
        for mode in MODES:
            with self.subTest(mode):
                host = host_of(mode)
                host.stores["bronze"].kept = {"user": BRONZE, "password": OUTDATED}
                host.server.writes.clear()
                self.assertIn("write the sign-in of bronze to OpenBao", deploy(host, mode))
                self.assertEqual({"user": BRONZE, "password": file_value("bronze")}, host.stores["bronze"].kept)
                self.assertEqual(file_value("bronze"), host.server.accounts[BRONZE]["password"])
                self.assertEqual(0 if mode == "repair" else len(NAMES), sum(1 for write in host.server.writes if write[0] == "user_add"))

    def test_a_plain_deploy_gives_each_refusal_its_own_true_notice_and_makes_no_call_as_root(self) -> None:
        for name, notice in (("sts_wrong", users.KEPT_REFUSED), ("sts_absent", users.ABSENT), ("sts_disabled", users.DISABLED)):
            with self.subTest(name):
                host = host_of("repair")
                host.server.forced_sts = LICENSED[name]
                host.server.root_calls.clear()
                with self.assertRaises(users.WorkloadError) as caught:
                    host.run()
                self.assertEqual(notice.format(name="bronze"), caught.exception.notice)
                self.assertEqual([], host.server.root_calls)

    def test_a_refused_sign_in_after_the_root_step_stops_with_its_notice_and_sets_no_password(self) -> None:
        for mode in MODES:
            for name, notice in (("sts_wrong", users.NO_SIGN_IN), ("sts_absent", users.ABSENT), ("sts_disabled", users.DISABLED)):
                with self.subTest(mode=mode, name=name):
                    host = host_of(mode)
                    host.server.forced_sts = LICENSED[name]
                    host.server.writes.clear()
                    with self.assertRaises(users.WorkloadError) as caught:
                        deploy(host, mode)
                    self.assertEqual(notice.format(name="bronze"), caught.exception.notice)
                    self.assertIn("--aistor-workload-repair", caught.exception.notice)
                    self.assertEqual(0 if mode == "repair" else len(NAMES), sum(1 for write in host.server.writes if write[0] == "user_add"))
                    self.assertIsNone(host.stores["bronze"].kept if mode == "first bootstrap" else None)
                    self.assertFalse(host.marker.exists if mode == "first bootstrap" else False)


class NoticeTest(unittest.TestCase):
    """The task hides the step's messages and shows only its notice. A notice is one of the module's fixed texts, filled with nothing but the name of a
    workload of the grants file; every other refusal has none, so the task shows its one fixed line.

    Failure modes: a refusal that tells the owner what to do reaches nobody; a password, a key, a part of an answer or a name that the server gave
    reaches the notice; ``main`` gives the task the hidden message in the notice's place."""

    PLANTED = "planted-answer-0123456789abcdef"

    def notices(self) -> set[str]:
        return {text.format(name=name) for text in users.NOTICES for name in NAMES}

    def test_each_refusal_that_tells_the_owner_what_to_do_has_its_fixed_notice(self) -> None:
        def foreign(host: Host) -> None:
            host.server.accounts[BRONZE]["policies"].append(self.PLANTED)

        def shared(host: Host) -> None:
            host.server.policies[BRONZE]["Statement"].append(WriteOrderTest.WIDER)
            host.server.accounts[self.PLANTED] = {"status": "enabled", "policies": [BRONZE], "groups": [], "password": self.PLANTED}

        def no_sign_in(host: Host) -> None:
            host.server.accounts[BRONZE]["password"] = self.PLANTED
            host.stores["bronze"].kept = None

        def legacy(host: Host) -> None:
            host.pending = mock.Mock(present=mock.Mock(side_effect=users.Refusal(users.LEGACY_RECORD)))

        cases: tuple[tuple[str, Any, bool, str], ...] = (
            ("a foreign policy", foreign, True, users.FOREIGN),
            ("a shared policy", shared, True, users.SHARED),
            ("no password signs in", no_sign_in, True, users.NO_SIGN_IN),
            ("the live state differs", foreign, False, users.DIFFERS),
            ("the kept sign-in is refused", no_sign_in, False, users.KEPT_REFUSED),
            ("the earlier release's record", legacy, False, users.LEGACY_RECORD),
        )
        for name, change, repair, notice in cases:
            with self.subTest(name):
                host = host_of("repair")
                change(host)
                with self.assertRaises(users.WorkloadError) as caught:
                    host.run(repair=repair)
                self.assertEqual(notice.format(name="bronze"), caught.exception.notice)
                self.assertIn(caught.exception.notice, self.notices())
                self.assertNotIn(self.PLANTED, caught.exception.notice)
                self.assertIn("--aistor-workload-repair", caught.exception.notice)

    def test_no_notice_says_what_the_run_wrote(self) -> None:
        for text in users.NOTICES:
            with self.subTest(text[:60]):
                self.assertFalse(claims_a_write(text))

    def test_a_sign_in_that_is_refused_after_the_accounts_were_made_gives_only_what_the_server_answered(self) -> None:
        """Finding 1 of round 3: the first bootstrap had made the account, and the notice said that nothing was changed or that the user exists."""
        for name, said, unsaid in (
            ("sts_disabled", "the user of bronze is disabled in AIStor", ("is not there", "exists", "removes")),
            ("sts_absent", "the user of bronze is not there", ("disabled", "exists", "removes")),
            ("sts_wrong", "neither the sign-in that OpenBao keeps nor the password file signs in", ("disabled", "is not there")),
        ):
            for mode in MODES:
                with self.subTest(name=name, mode=mode):
                    host = host_of(mode)
                    host.server.forced_sts = LICENSED[name]
                    with self.assertRaises(users.WorkloadError) as caught:
                        deploy(host, mode)
                    self.assertIn(said, caught.exception.notice)
                    self.assertEqual([], [word for word in unsaid if word in caught.exception.notice])
                    self.assertFalse(claims_a_write(caught.exception.notice))

    def test_a_notice_is_only_a_fixed_text_of_the_module_with_the_name_of_a_workload_of_the_grants_file(self) -> None:
        self.assertEqual(users.FOREIGN.format(name="bronze"), users.Refusal(users.FOREIGN, "bronze", f": {self.PLANTED}").notice)
        for text, name in (
            (f"the step stopped at {self.PLANTED}", None),
            (users.FOREIGN, self.PLANTED.upper()),
            (users.FOREIGN, "x; rm"),
            ("{name}", "bronze"),
        ):
            with self.subTest(text=text, name=name):
                with self.assertRaises(users.WorkloadError) as caught:
                    raise users.Refusal(text, name)
                self.assertIsNone(caught.exception.notice)
                self.assertNotIn(self.PLANTED, str(caught.exception))
        tree = ast.parse((ROLE / "library" / "aistor_workload_users.py").read_text())
        owners = {
            owner.name
            for owner in ast.walk(tree)
            if isinstance(owner, (ast.FunctionDef, ast.ClassDef))
            for node in ast.walk(owner)
            if isinstance(node, ast.Attribute) and node.attr == "notice" and isinstance(node.ctx, ast.Store)
        }
        self.assertEqual({"Refusal", "__init__"}, owners, "the notice is set in one place")

    def test_no_refusal_of_any_start_state_gives_a_notice_that_is_not_a_fixed_text(self) -> None:
        seen: set[str | None] = set()
        for mode in MODES:
            base = host_of(mode)
            for state in start_states():
                for repair in (True, False):
                    host = started(base, state)
                    host.server.accounts[self.PLANTED] = {"status": "enabled", "policies": [self.PLANTED], "groups": [self.PLANTED], "password": self.PLANTED}
                    try:
                        host.run(repair=repair)
                    except users.WorkloadError as error:
                        seen.add(error.notice)
        self.assertLessEqual(seen - {None}, self.notices())
        self.assertLessEqual({text.format(name="bronze") for text in (users.FOREIGN, users.SHARED, users.DIFFERS)}, seen)

    def main_fails_with(self, raised: Exception) -> dict[str, Any]:
        seen: dict[str, Any] = {}
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (folder / "grants.json").write_text(GRANTS.read_text())
        names = ("compose_command", "service", "bucket", "password_directory", "audit_user", "audit_openbao_path", "workload_openbao_path", "marker_file")
        params = dict.fromkeys((*names, "first_bootstrap_record_file", "legacy_pending_marker_file", "openbao_address", "openbao_secret_id_file"), "unused")

        class FakeModule:
            def __init__(self, **_: Any) -> None:
                self.params, self.check_mode = params | {"grants_file": str(folder / "grants.json"), "repair": False, "openbao_role": "bootstrap"}, False

            def exit_json(self, **fields: Any) -> None:
                seen["exit"] = fields

            def fail_json(self, **fields: Any) -> None:
                seen["fail"] = fields

        patches: dict[str, Any] = {"AnsibleModule": FakeModule, "OpenBaoClient": mock.Mock(), "build_workloads": mock.Mock(return_value=[])}
        patches |= {"read_audit": mock.Mock(return_value=(AUDIT_USER, AUDIT_VALUE)), "reconcile": mock.Mock(side_effect=raised)}
        with mock.patch.multiple(users, **patches):
            users.main()
        failed: dict[str, Any] = seen["fail"]
        return failed

    def test_main_gives_the_task_the_notice_beside_the_message_and_nothing_for_any_other_refusal(self) -> None:
        shown = users.FOREIGN.format(name="bronze")
        self.assertEqual({"msg": shown + ": hidden detail", "notice": shown}, self.main_fails_with(users.Refusal(users.FOREIGN, "bronze", ": hidden detail")))
        self.assertEqual({"msg": f"the answer held {self.PLANTED}"}, self.main_fails_with(users.WorkloadError(f"the answer held {self.PLANTED}")))


class DriftAfterWritesTest(unittest.TestCase):
    """A write that the server acknowledged and did not apply, a reply of the wrong type and a sign-in with no session never pass."""

    def test_a_write_acknowledged_but_not_applied_fails_the_run_that_made_it_and_names_the_workload(self) -> None:
        for dropped, phrase in (
            ("policy_create", "does not give back the grants file's document"),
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

    def test_a_missing_user_is_not_created_when_its_wider_policy_was_not_replaced(self) -> None:
        host = Host()
        host.run(first=True)
        del host.server.accounts["workload_bronze"]
        host.server.policies["workload_bronze"]["Statement"].append({"Effect": "Allow", "Action": ["s3:*"], "Resource": "*"})
        host.server.dropped = {"policy_create"}
        host.server.calls.clear()
        with self.assertRaises(users.WorkloadError) as caught:
            host.run(repair=True)
        self.assertIn("does not give back the grants file's document", str(caught.exception))
        self.assertNotIn("workload_bronze", host.server.accounts)
        self.assertNotIn("user_add", [call.kind for call in host.server.calls])

    def test_an_enabled_account_whose_attach_is_dropped_is_no_pass_and_holds_no_policy(self) -> None:
        host = Host()
        host.run(first=True)
        host.server.accounts["workload_bronze"]["policies"] = []
        host.server.dropped = {"attach"}
        host.marker.written = 0
        with self.assertRaises(users.WorkloadError) as caught:
            host.run(repair=True)
        self.assertIn("bronze: its user does not hold exactly its own policy", str(caught.exception))
        self.assertEqual([], host.server.accounts["workload_bronze"]["policies"])
        self.assertEqual(0, host.marker.written)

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
        arguments = next(task["aistor_workload_users"] for task in flat_tasks(call) if "aistor_workload_users" in task)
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


class RealAnswerTest(unittest.TestCase):
    """The step reads the answers that the pinned server and client gave (``REAL`` of the project user's tests) as what the server said."""

    def test_the_real_reads_of_a_user_give_its_status_policies_and_groups(self) -> None:
        expected = {
            "user new": ("enabled", [], []),
            "user disabled with policies and a group": ("disabled", ["project_bucket", "readonly"], ["example_group"]),
            "user in a group": ("enabled", [], ["example_group"]),
            "user with its policy": ("enabled", ["project_bucket"], []),
        }
        for name, found in expected.items():
            with self.subTest(name):
                self.assertEqual(found, users.parse_user_info(REAL[name][2], "project_user"))

    def test_the_real_refusals_give_their_codes_and_the_real_policy_matches_its_own_document_alone(self) -> None:
        codes = {
            "no such user": users.NO_SUCH_USER,
            "no such policy": users.NO_SUCH_POLICY,
            "attach refused for a disabled user": users.NO_SUCH_USER,
        }
        self.assertEqual(codes, {name: users.error_code(users.Result(REAL[name][1], REAL[name][2])) for name in codes})
        answer = users.Result(0, REAL["policy"][2])
        document = json.loads(REAL["policy"][2])["policyInfo"]["Policy"]
        self.assertIs(True, users.policy_matches(answer, document, "project_bucket"))
        self.assertIs(False, users.policy_matches(answer, document | {"Statement": []}, "project_bucket"))
        self.assertIsNone(users.policy_matches(users.Result(1, REAL["no such policy"][2]), document, "project_bucket"))

    def test_the_one_resource_that_a_document_names_as_text_matches_the_list_of_that_one_that_the_server_gives_back_and_no_other(self) -> None:
        document = users.build_workloads(GRANTS.read_text(), BUCKET, "/unused", lambda name: FakeStore(), Host.password)[0].document
        named = [statement for statement in document["Statement"] if isinstance(statement["Resource"], str)]
        self.assertTrue(named, "no statement of the grants file's document names its one resource as text")

        def answer(stored: Any) -> Any:
            return users.Result(0, json.dumps({"status": "success", "policy": "p", "policyInfo": {"PolicyName": "p", "Policy": stored}}))

        self.assertIs(True, users.policy_matches(answer(as_stored(document)), document, "p"))
        other = as_stored(document)
        position = document["Statement"].index(named[0])
        for resources in ([], [named[0]["Resource"] + "/*"], [named[0]["Resource"], "arn:aws:s3:::another-bucket"]):
            with self.subTest(resources):
                changed = other | {"Statement": [each | {"Resource": resources} if at == position else each for at, each in enumerate(other["Statement"])]}
                self.assertIs(False, users.policy_matches(answer(changed), document, "p"))

    def test_the_real_raw_answers_of_the_audit_identity_read_as_the_user_or_as_a_refusal(self) -> None:
        def as_audit(name: str, status: int) -> Any:
            return users.audit_user_info(lambda call: users.Result(0, f"{real_documents(name)[0]}\n{status}\n"), AUDIT_USER, AUDIT_VALUE, "project_user")

        self.assertEqual(("enabled", [], []), users.parse_user_info(as_audit("raw user", 200).output, "project_user"))
        self.assertEqual(("enabled", ["project_bucket"], []), users.parse_user_info(as_audit("raw user with its policy", 200).output, "project_user"))
        for name, code in (("raw access denied", "AccessDenied"), ("raw wrong password", "SignatureDoesNotMatch")):
            with self.subTest(name):
                self.assertEqual(code, users.error_code(as_audit(name, 403)))


if __name__ == "__main__":
    unittest.main()

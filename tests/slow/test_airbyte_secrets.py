"""The step that gives Airbyte its secrets: generated password files and the Kubernetes secrets made from them, with no value in a command line or a message.

The files step runs through the real ``ansible-playbook``. The cluster step needs k3s, which the acceptance test provides, so isolated cases here cover what a
fresh cluster never shows: a drifted secret, a secret with keys that Airbyte added itself, a failed call and the form of every call that carries a value.
"""

from __future__ import annotations

import base64
import grp
import importlib.util
import json
import os
import pwd
import re
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from typing import Any

from tests.slow.ansible_support import ROLES, run_playbook, shared_module

ROLE = ROLES / "airbyte"
MODULE = ROLE / "library" / "airbyte_secrets.py"
OWNER = pwd.getpwuid(os.getuid()).pw_name
GROUP = grp.getgrgid(os.getgid()).gr_name
CHANGED_NONE = re.compile(r"changed=0\s")
DATABASE_VALUE = "database-value-that-must-not-leak"
KUBECTL = ["k3s", "kubectl"]
# The root owner of the run: this computer's user and a group of it other than its primary group, so a file left with the primary group is found.
ROOT_GID = next((group for group in os.getgroups() if group != os.getgid()), os.getgid())


def load_module() -> ModuleType:
    shared_module("secret_files")
    spec = importlib.util.spec_from_file_location("airbyte_secrets", MODULE)
    if spec is None or spec.loader is None:
        raise ImportError(str(MODULE))
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


secrets = load_module()


def run_files_step(folder: Path) -> tuple[int, str]:
    variables = {
        "airbyte_secrets_directory": str(folder / "secrets"),
        "airbyte_owner": OWNER,
        "airbyte_group": GROUP,
        "secret_files_root_owner": f"{os.getuid()}:{ROOT_GID}",
    }
    with tempfile.TemporaryDirectory() as scratch:
        playbook = Path(scratch) / "check.yml"
        include = f"    - ansible.builtin.include_role:\n        name: {ROLE}\n        tasks_from: secret_files.yml\n"
        playbook.write_text(f"- hosts: localhost\n  connection: local\n  gather_facts: false\n  tasks:\n{include}")
        result = run_playbook(Path(scratch), playbook, ["-v", "-i", "localhost,", "--extra-vars", json.dumps(variables)])
    return result.returncode, result.stdout + result.stderr


def database_password(folder: Path, text: str = DATABASE_VALUE) -> None:
    target = folder / "secrets" / "postgres" / "airbyte.password"
    target.parent.mkdir(parents=True)
    target.parent.parent.chmod(0o700)
    target.parent.chmod(0o700)
    target.write_text(text)
    target.chmod(0o600)


class FilesStepTest(unittest.TestCase):
    def test_the_missing_files_are_created_for_the_owner_only_and_a_second_run_keeps_them_and_changes_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            database_password(folder)
            code, output = run_files_step(folder)
            directory = folder / "secrets" / "airbyte"
            first = {path.name: path.read_text() for path in directory.iterdir()}
            modes = {(stat.S_IMODE(path.stat().st_mode), path.stat().st_uid, path.stat().st_gid) for path in directory.iterdir()}
            folder_mode = stat.S_IMODE(directory.stat().st_mode)
            again_code, again = run_files_step(folder)
            second = {path.name: path.read_text() for path in directory.iterdir()}
        self.assertEqual(0, code, output)
        self.assertEqual(["admin.password", "storage_access_key_id", "storage_secret_access_key"], sorted(first))
        self.assertEqual(({(0o400, os.getuid(), ROOT_GID)}, 0o700), (modes, folder_mode))
        self.assertGreaterEqual(min(len(text) for text in first.values()), 16)
        for text in first.values():
            self.assertNotIn(text, output)
        self.assertEqual(0, again_code, again)
        self.assertEqual(first, second)
        self.assertRegex(again, CHANGED_NONE)

    def test_a_file_that_an_earlier_deploy_left_readable_is_given_mode_0400_and_the_root_owner_with_its_value_kept(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            database_password(folder)
            run_files_step(folder)
            target = folder / "secrets" / "airbyte" / "admin.password"
            value = target.read_text()
            target.chmod(0o644)
            os.chown(target, os.getuid(), os.getgid())
            code, output = run_files_step(folder)
            status = target.stat()
            kept = target.read_text() == value
            again_code, again = run_files_step(folder)
        self.assertEqual(0, code, output)
        self.assertNotRegex(output, CHANGED_NONE)
        self.assertEqual((0o400, os.getuid(), ROOT_GID, True), (stat.S_IMODE(status.st_mode), status.st_uid, status.st_gid, kept))
        self.assertNotIn(value, output)
        self.assertEqual(0, again_code, again)
        self.assertRegex(again, CHANGED_NONE)

    def test_a_missing_database_password_file_stops_the_step_and_names_the_file(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            code, output = run_files_step(Path(scratch))
        self.assertNotEqual(0, code)
        self.assertIn("airbyte.password", output)


def secret_reply(name: str, data: dict[str, str], namespace: str = "airbyte") -> dict[str, Any]:
    """kubectl's whole JSON reply of a Secret, as ``kubectl get secret --output json`` prints it (no managedFields)."""
    return {
        "apiVersion": "v1",
        "kind": "Secret",
        "type": "Opaque",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "uid": "00000000-0000-0000-0000-000000000001",
            "resourceVersion": "1",
            "creationTimestamp": "2026-12-10T00:00:00Z",
        },
        "data": {key: base64.b64encode(value.encode()).decode() for key, value in data.items()},
    }


class FakeCluster:
    """A cluster that keeps secrets and records each call, with the argument list and the data on standard input. A read with ``--ignore-not-found`` of a
    secret that is not there prints nothing and exits 0, as kubectl does (kubectl/pkg/cmd/get/get.go, printGeneric); ``reply`` changes a whole reply."""

    def __init__(self, existing: dict[str, dict[str, str]] | None = None, fail_apply: bool = False) -> None:
        self.stored: dict[str, dict[str, str]] = {name: dict(data) for name, data in (existing or {}).items()}
        self.calls: list[tuple[list[str], str | None]] = []
        self.fail_apply = fail_apply
        self.reply: Any = None

    def __call__(self, args: list[str], data: str | None) -> tuple[int, str, str]:
        self.calls.append((args, data))
        if args[len(KUBECTL)] == "get":
            name = args[len(KUBECTL) + 2]
            if name not in self.stored:
                return (0, "", "") if "--ignore-not-found" in args else (1, "", f'Error from server (NotFound): secrets "{name}" not found')
            whole = secret_reply(name, self.stored[name])
            return 0, json.dumps(self.reply(whole) if self.reply is not None else whole), ""
        if self.fail_apply:
            return 1, "", f"error applying {data}"
        document = json.loads(data or "{}")
        self.stored.setdefault(document["metadata"]["name"], {}).update({key: base64.b64decode(value).decode() for key, value in document["data"].items()})
        return 0, "", ""


def store_with_files(folder: Path) -> Any:
    database_password(folder)
    store = secrets.SecretFiles(folder / "secrets")
    store.ensure_generated((os.getuid(), os.getgid()))
    return store


class ClusterStepTest(unittest.TestCase):
    def apply(self, cluster: FakeCluster, folder: Path) -> list[str]:
        result: list[str] = secrets.apply_secrets(cluster, KUBECTL, "airbyte", secrets.SecretFiles(folder / "secrets"), "airbyte")
        return result

    def test_the_three_secrets_are_created_from_the_files_and_the_database_secret_holds_its_user_and_password(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            store_with_files(folder)
            cluster = FakeCluster()
            changed = self.apply(cluster, folder)
            admin = (folder / "secrets" / "airbyte" / "admin.password").read_text()
        self.assertEqual(["airbyte-auth-secrets", "airbyte-database", "airbyte-storage"], sorted(changed))
        self.assertEqual({"database-user": "airbyte", "database-password": DATABASE_VALUE}, cluster.stored["airbyte-database"])
        self.assertEqual({"instance-admin-password": admin}, cluster.stored["airbyte-auth-secrets"])
        self.assertEqual({"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"}, set(cluster.stored["airbyte-storage"]))

    def test_no_call_carries_a_value_on_its_command_line_and_each_apply_is_server_side_so_no_copy_is_annotated(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            store_with_files(folder)
            cluster = FakeCluster()
            self.apply(cluster, folder)
            values = {value for data in cluster.stored.values() for value in data.values()} - {"airbyte"}
        applies = [(args, data) for args, data in cluster.calls if "apply" in args]
        self.assertEqual(3, len(applies))
        for args, _data in cluster.calls:
            for value in values:
                self.assertNotIn(value, " ".join(args))
        for args, data in applies:
            self.assertIn("--server-side", args)
            self.assertIn("--namespace", args)
            self.assertEqual("-", args[args.index("--filename") + 1])
            self.assertIsNotNone(data)

    def test_a_second_pass_over_a_matching_cluster_applies_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            store_with_files(folder)
            cluster = FakeCluster()
            self.apply(cluster, folder)
            before = len(cluster.calls)
            changed = self.apply(cluster, folder)
            applies = [call for call in cluster.calls[before:] if "apply" in call[0]]
        self.assertEqual([], changed)
        self.assertEqual([], applies)

    def test_a_secret_whose_value_drifted_is_repaired_and_the_keys_that_airbyte_added_are_left_and_ignored(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            store_with_files(folder)
            cluster = FakeCluster()
            self.apply(cluster, folder)
            cluster.stored["airbyte-auth-secrets"]["instance-admin-client-id"] = "added-by-airbyte"
            self.assertEqual([], self.apply(cluster, folder))
            cluster.stored["airbyte-database"]["database-password"] = "drifted"
            changed = self.apply(cluster, folder)
        self.assertEqual(["airbyte-database"], changed)
        self.assertEqual(DATABASE_VALUE, cluster.stored["airbyte-database"]["database-password"])
        self.assertEqual("added-by-airbyte", cluster.stored["airbyte-auth-secrets"]["instance-admin-client-id"])

    def test_a_failed_call_stops_the_step_and_its_message_holds_no_value_of_any_secret(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            store_with_files(folder)
            values = [
                store.read(name)
                for store in (secrets.SecretFiles(folder / "secrets"),)
                for name in ("postgres/airbyte.password", *(f"airbyte/{n}" for n in secrets.GENERATED))
            ]
            with self.assertRaises(secrets.SecretError) as caught:
                self.apply(FakeCluster(fail_apply=True), folder)
        message = str(caught.exception)
        for value in values:
            self.assertNotIn(value, message)
            self.assertNotIn(base64.b64encode(value.encode()).decode(), message)
        self.assertIn("airbyte-", message)

    def test_a_failed_call_on_the_database_secret_hides_its_value_too(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            store_with_files(folder)
            cluster = FakeCluster(existing={name: {} for name in ("airbyte-auth-secrets", "airbyte-storage")})
            for name, data in secrets.wanted_secrets(secrets.SecretFiles(folder / "secrets"), "airbyte").items():
                if name != "airbyte-database":
                    cluster.stored[name] = dict(data)
            cluster.fail_apply = True
            with self.assertRaises(secrets.SecretError) as caught:
                self.apply(cluster, folder)
        self.assertNotIn(DATABASE_VALUE, str(caught.exception))
        self.assertNotIn(base64.b64encode(DATABASE_VALUE.encode()).decode(), str(caught.exception))
        self.assertIn("airbyte-database", str(caught.exception))

    def test_a_cluster_that_cannot_be_read_stops_the_step_instead_of_being_taken_for_an_empty_one(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            store_with_files(folder)

            def unreachable(args: list[str], data: str | None) -> tuple[int, str, str]:
                return 1, "", "The connection to the server was refused"

            with self.assertRaises(secrets.SecretError) as caught:
                secrets.apply_secrets(unreachable, KUBECTL, "airbyte", secrets.SecretFiles(folder / "secrets"), "airbyte")
        self.assertIn("unreachable", str(caught.exception))

    def test_a_failed_call_shows_a_fixed_reason_and_none_of_kubectls_text_that_the_known_values_do_not_cover(self) -> None:
        """kubectl prints the path and the token of a malformed kubeconfig. Neither is a secret file's value, so hiding known values is not enough."""
        leaked_path, leaked_token = "/srv/example.invalid/kube/leaked-config", "eyJleaked-token-value-7"
        texts = {
            "failed": f'error: error loading config file "{leaked_path}": yaml: line 9: bad token: {leaked_token}',
            "refused": 'Error from server (Forbidden): secrets "airbyte-auth-secrets" is forbidden: User "nobody" cannot get resource',
            "unreachable": f"Unable to connect to the server: dial tcp: lookup {leaked_path}: no such host",
            "not found": f'Error from server (NotFound): namespaces "{leaked_path}" not found',
        }
        for reason, text in texts.items():
            for step in ("apply",) if reason == "not found" else ("read", "apply"):
                with self.subTest(reason=reason, step=step), tempfile.TemporaryDirectory() as scratch:
                    folder = Path(scratch)
                    store_with_files(folder)
                    cluster = FakeCluster()

                    def call(args: list[str], data: str | None, cluster: FakeCluster = cluster, step: str = step, text: str = text) -> tuple[int, str, str]:
                        if args[len(KUBECTL)] == ("get" if step == "read" else "apply"):
                            return 1, "", text
                        return cluster(args, data)

                    with self.assertRaises(secrets.SecretError) as caught:
                        secrets.apply_secrets(call, KUBECTL, "airbyte", secrets.SecretFiles(folder / "secrets"), "airbyte")
                message = str(caught.exception)
                self.assertRegex(message, rf"^cannot {step} the secret airbyte-[a-z-]+ \(reason: {reason}\)$")
                for leaked in (leaked_path, leaked_token, "nobody", "yaml", "bad token", text):
                    self.assertNotIn(leaked, message)


class StoredReplyTest(unittest.TestCase):
    """Lead rule C11: the read of a stored secret is taken only when kubectl's whole reply fits its one declaration; absence is only the empty output of a
    read with ``--ignore-not-found``, never a NotFound text on standard error."""

    def run_with(self, change: Any) -> tuple[FakeCluster, Any]:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            store_with_files(folder)
            cluster = FakeCluster()
            secrets.apply_secrets(cluster, KUBECTL, "airbyte", secrets.SecretFiles(folder / "secrets"), "airbyte")
            before = len(cluster.calls)
            cluster.reply = change
            try:
                secrets.apply_secrets(cluster, KUBECTL, "airbyte", secrets.SecretFiles(folder / "secrets"), "airbyte")
            except secrets.SecretError as error:
                return cluster, error
            finally:
                cluster.calls = cluster.calls[before:]
        return cluster, None

    def test_a_reply_with_an_error_an_unknown_field_or_a_field_of_another_type_is_refused_and_nothing_is_applied(self) -> None:
        for label, change in (
            ("errors beside the secret", lambda reply: reply | {"errors": ["synthetic"]}),
            ("error beside the secret", lambda reply: reply | {"error": "synthetic"}),
            ("an error key in the data", lambda reply: reply | {"data": reply["data"] | {"error": "c3ludGhldGlj"}}),
            ("an error inside the metadata", lambda reply: reply | {"metadata": reply["metadata"] | {"errors": []}}),
            ("an unknown field", lambda reply: reply | {"synthetic": 1}),
            ("an unknown field in the metadata", lambda reply: reply | {"metadata": reply["metadata"] | {"synthetic": 1}}),
            ("a data value of another type", lambda reply: reply | {"data": {key: 5 for key in reply["data"]}}),
            ("data of another type", lambda reply: reply | {"data": list(reply["data"])}),
            ("a reply of another kind", lambda reply: reply | {"kind": "ConfigMap"}),
            ("a reply without its kind", lambda reply: {key: value for key, value in reply.items() if key != "kind"}),
            ("a reply of another name", lambda reply: reply | {"metadata": reply["metadata"] | {"name": "synthetic-other"}}),
            ("a reply of another namespace", lambda reply: reply | {"metadata": reply["metadata"] | {"namespace": "default"}}),
            ("a list in place of the secret", lambda reply: {"apiVersion": "v1", "kind": "List", "items": [reply], "metadata": {}}),
            # Round 2 (R4): a data value that is not base64 is no value of a Secret, so it may not authorize a write.
            ("a data value that is not base64", lambda reply: reply | {"data": {key: "not-base64!" for key in reply["data"]}}),
            ("a data value of base64 with a line break", lambda reply: reply | {"data": {key: value + "\n" for key, value in reply["data"].items()}}),
            (
                "a data value of base64 without its padding",
                lambda reply: reply | {"data": {key: value.rstrip("=") + "A" for key, value in reply["data"].items()}},
            ),
            # Round 3 (S3): padded base64 whose unused bits are set decodes to the same bytes as the API's own text (YR== and YQ== are b"a"), so it is not
            # the text that the API prints for any value.
            ("a padded base64 value that is not canonical", lambda reply: reply | {"data": dict.fromkeys(reply["data"], "YR==")}),
            ("a two-byte base64 value that is not canonical", lambda reply: reply | {"data": dict.fromkeys(reply["data"], "YWJ=")}),
            ("a reply with no object", lambda reply: None),
        ):
            with self.subTest(label):
                cluster, error = self.run_with(change)
                self.assertIsNotNone(error, "the reply was taken")
                self.assertEqual("the cluster answered with a secret that cannot be read", str(error))
                self.assertEqual([], [args for args, _ in cluster.calls if "apply" in args])

    def test_the_whole_reply_is_taken_and_a_matching_secret_is_left_alone(self) -> None:
        cluster, error = self.run_with(lambda reply: reply)
        self.assertIsNone(error)
        self.assertEqual(3, len(cluster.calls))
        self.assertEqual([], [args for args, _ in cluster.calls if "apply" in args])

    def test_each_read_asks_for_no_error_when_the_secret_is_absent_and_a_not_found_text_is_no_absence(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            store_with_files(folder)
            cluster = FakeCluster()
            secrets.apply_secrets(cluster, KUBECTL, "airbyte", secrets.SecretFiles(folder / "secrets"), "airbyte")
            reads = [args for args, _ in cluster.calls if args[len(KUBECTL)] == "get"]

            def not_found(args: list[str], data: str | None) -> tuple[int, str, str]:
                return 1, "", f'Error from server (NotFound): secrets "{args[len(KUBECTL) + 2]}" not found'

            with self.assertRaises(secrets.SecretError) as caught:
                secrets.apply_secrets(not_found, KUBECTL, "airbyte", secrets.SecretFiles(folder / "secrets"), "airbyte")
        self.assertEqual(3, len(reads))
        for args in reads:
            self.assertIn("--ignore-not-found", args)
        self.assertRegex(str(caught.exception), r"^cannot read the secret airbyte-[a-z-]+ \(reason: not found\)$")


if __name__ == "__main__":
    unittest.main()

"""Every JSON reply or record that a host command reads (``scripts/infra``) is strict UTF-8 JSON of its form, or it is refused.

A reply is refused when its bytes are not UTF-8, when an object names a key twice (the second value would replace the first), when it holds a number that is
not finite or when it is not the one JSON type that the reader needs. The refusal is the command's own fixed-text error, which names no byte and no value of
the reply. The cases name each reader's real entry point and give it a reply that the loose ``json.loads`` accepted. A source scan fails on any new loose
reader in ``scripts/infra``.
"""

from __future__ import annotations

import ast
import contextlib
import http.client
import io
import json
import os
import sys
import tempfile
import unittest
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import process
from scripts.infra import aistor_licence, external_intake, host, inventory, local_state, runner_place, state_bootstrap, storage, teardown, terraform_wrapper
from scripts.infra.local_state import LocalStateError
from scripts.infra.teardown import TeardownRefused
from scripts.project_config import ROOT
from tests.fast.framing_wire import declared, response_of

MARKER = "marker-value-that-must-not-leak-0123456789"
NOT_UTF8 = b"\xff\xfe\x80"
INFRA = ROOT / "scripts" / "infra"
COMMIT = "0123456789abcdef0123456789abcdef01234567"
DIGEST = "a" * 64


BINDING: dict[str, Any] = {
    "run_id": "20260101t0000-abcdef",
    "commit": "c0ffee",
    "backend": "s3",
    "region": "us-west-2",
    "bucket": "example-project",
    "workspace": "default",
    "state_keys": ["/srv/run/terraform.tfstate"],
    "status": "verified",
}


def binding_text(*, twice: str | None = None, tail: bytes = b"") -> bytes:
    """A whole run binding that an unfixed reader accepts, with one key named twice or with bytes after its last key."""
    text = json.dumps(BINDING)
    if twice is not None:
        text = text.replace(f'"{twice}": ', f'"{twice}": "first", "{twice}": ', 1)
    return text.encode() if not tail else text[:-1].encode() + b', "note": "' + tail + b'"}'


def repeated(name: str, first: str, second: str) -> str:
    """An object that names ``name`` twice, as text that ``json.dumps`` cannot make."""
    return f'{{"{name}": "{first}", "{name}": "{second}"}}'


class Folder(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(self.folder, ignore_errors=True))

    def write(self, name: str, content: bytes | str) -> Path:
        path = self.folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content if isinstance(content, bytes) else content.encode())
        return path


class FakeConnection:
    """A connection that sends nothing and answers with the bytes that the case set."""

    answer: tuple[int, bytes] = (200, b"{}")

    def __init__(self, host: str, port: int, timeout: float) -> None:
        self.host = host

    def request(self, method: str, path: str, body: str | None = None, headers: dict[str, str] | None = None) -> None:
        return None

    def getresponse(self) -> Any:
        return response_of(declared(*self.answer))

    def close(self) -> None:
        return None


class RunnerPlacedRecordTest(unittest.TestCase):
    def test_a_host_record_that_names_a_key_twice_is_refused(self) -> None:
        text = f'{{"commit": "{COMMIT}", "commit": "{COMMIT}", "files": {{}}}}'
        with self.assertRaises(host.FixedHostError) as caught:
            runner_place.placed_before(text, COMMIT)
        self.assertNotIn(COMMIT, str(caught.exception))

    def test_a_host_record_with_a_number_that_is_not_finite_is_refused(self) -> None:
        text = f'{{"commit": "{COMMIT}", "files": {{"tests/e2e/a.py": NaN}}}}'
        with self.assertRaises(host.FixedHostError):
            runner_place.placed_before(text, COMMIT)


class LicenceReplyTest(unittest.TestCase):
    def setUp(self) -> None:
        for patcher in (
            mock.patch.object(http.client, "HTTPConnection", FakeConnection),
            mock.patch.object(aistor_licence, "keychain_token", return_value="hvs.example-token"),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def refused(self, body: bytes) -> str:
        FakeConnection.answer = (200, body)
        with self.assertRaises(aistor_licence.LicenceError) as caught:
            aistor_licence.read_licence()
        self.assertNotIn(MARKER, str(caught.exception))
        return str(caught.exception)

    def test_a_reply_with_bytes_that_are_not_utf8_anywhere_is_refused_not_repaired(self) -> None:
        self.refused(b'{"data": {"data": {"value": "' + MARKER.encode() + b'"}, "note": "' + NOT_UTF8 + b'"}}')

    def test_a_reply_that_names_the_value_twice_is_refused(self) -> None:
        self.refused(b'{"data": {"data": {"value": "' + MARKER.encode() + b'", "value": "other"}}}')

    def test_a_reply_that_is_utf8_json_of_its_form_is_read(self) -> None:
        FakeConnection.answer = (200, json.dumps({"data": {"data": {"value": MARKER}}}).encode())
        self.assertEqual(MARKER, aistor_licence.read_licence())


class StorageReplyTest(unittest.TestCase):
    def setUp(self) -> None:
        patcher = mock.patch.object(http.client, "HTTPSConnection", FakeConnection)
        patcher.start()
        self.addCleanup(patcher.stop)

    def call(self, body: bytes) -> tuple[int, dict[str, Any]]:
        FakeConnection.answer = (200, body)
        return storage.openbao_call("127.0.0.1", 8443, "GET", "/v1/sys/health")

    def test_a_reply_with_bytes_that_are_not_utf8_is_refused_not_repaired(self) -> None:
        with self.assertRaises(storage.StorageError):
            self.call(b'{"auth": {"client_token": "x"}, "note": "' + NOT_UTF8 + b'"}')

    def test_a_reply_that_names_a_key_twice_is_refused(self) -> None:
        with self.assertRaises(storage.StorageError):
            self.call(repeated("client_token", MARKER, "other").encode())

    def test_a_reply_that_is_not_an_object_is_refused(self) -> None:
        with self.assertRaises(storage.StorageError):
            self.call(b'["a"]')

    def test_an_empty_reply_and_an_object_are_read(self) -> None:
        self.assertEqual((200, {}), self.call(b""))
        self.assertEqual((200, {"a": 1}), self.call(b'{"a": 1}'))


class AwsOutputTest(Folder):
    """The two replies of the AWS command line that this package reads: the exported key and the bucket's versioning. A real program on PATH gives the bytes."""

    def aws_giving(self, body: bytes) -> dict[str, str]:
        script = self.write("bin/aws", b'#!/bin/sh\ncat "$0.out"\n')
        script.chmod(0o700)
        self.write("bin/aws.out", body)
        return {"PATH": f"{script.parent}:/usr/bin:/bin"}

    def versioning(self, body: bytes) -> None:
        credentials = storage.Credentials("example-user", "example-value")
        with (
            mock.patch.dict(os.environ, self.aws_giving(body)),
            mock.patch.object(storage, "endpoint", return_value="example.test:9000"),
        ):
            storage.check_versioning("run1", "example.test", "example-bucket", credentials)

    def test_a_versioning_reply_that_names_a_key_twice_is_refused(self) -> None:
        with self.assertRaises(storage.StorageError):
            self.versioning(b'{"Status": "Suspended", "Status": "Enabled"}')

    def test_a_versioning_reply_that_is_not_utf8_is_refused_with_the_commands_error(self) -> None:
        with self.assertRaises(storage.StorageError):
            self.versioning(b'{"Status": "Enabled", "note": "' + NOT_UTF8 + b'"}')


class TeardownRecordTest(Folder):
    def test_a_record_that_names_a_key_twice_is_refused(self) -> None:
        path = self.write("inventory.json", repeated("created", "a", "b"))
        with mock.patch.object(teardown, "ROOT", self.folder), self.assertRaises(TeardownRefused) as caught:
            teardown.read_json(path, "the run's inventory")
        self.assertNotIn(MARKER, str(caught.exception))

    def test_a_record_that_is_not_utf8_is_refused(self) -> None:
        path = self.write("inventory.json", b'{"created": "' + NOT_UTF8 + b'"}')
        with mock.patch.object(teardown, "ROOT", self.folder), self.assertRaises(TeardownRefused):
            teardown.read_json(path, "the run's inventory")

    def test_a_progress_record_that_names_a_key_twice_is_refused(self) -> None:
        removal = self.folder / "removal"
        self.write("removal/progress.json", repeated("finished", "a", "b"))
        with self.assertRaises(TeardownRefused):
            teardown.read_progress(removal)

    def test_a_progress_record_that_is_not_utf8_is_refused(self) -> None:
        removal = self.folder / "removal"
        self.write("removal/progress.json", b'{"finished": "' + NOT_UTF8 + b'"}')
        with self.assertRaises(TeardownRefused):
            teardown.read_progress(removal)


class TeardownApprovalTest(Folder):
    NAMES = ("inventory.json", "teardown/approved_inventory.json", "plans/destroy_binding.json")

    def test_an_approval_file_that_names_a_key_twice_or_is_not_utf8_or_not_an_object_is_refused_with_fixed_text_before_any_check(self) -> None:
        for name in self.NAMES:
            for bad in (b'{"created": [], "created": []}', b'{"created": "' + NOT_UTF8 + b'"}', b"[]"):
                files = {other: b'{"created": []}' for other in self.NAMES}
                files[name] = bad
                with self.subTest(name=name, bad=bad[:12]), self.assertRaises(TeardownRefused) as caught:
                    teardown.guard_problems(mock.Mock(), mock.Mock(), self.folder, "code", b"", self.folder / "plan", files, None)
                self.assertEqual("an approval file is not strict UTF-8 JSON of an object", str(caught.exception))


class LocalStateRecordTest(Folder):
    STATE = '{"serial": 1, "lineage": "a", "resources": []}'

    def test_a_state_file_that_names_a_key_twice_is_refused(self) -> None:
        path = self.write("terraform.tfstate", self.STATE.replace('"serial": 1,', '"serial": 1, "serial": 2,'))
        with self.assertRaises(LocalStateError):
            local_state.identity(path)

    def test_a_state_file_that_is_not_utf8_is_refused(self) -> None:
        path = self.write("terraform.tfstate", self.STATE.encode()[:-1] + b', "x": "' + NOT_UTF8 + b'"}')
        with self.assertRaises(LocalStateError):
            local_state.identity(path)

    def test_a_seal_that_names_a_key_twice_or_is_not_utf8_is_refused(self) -> None:
        seal = '{"serial": 1, "lineage": "a", "sha256": "b"}'
        for content in (seal.replace('"serial": 1,', '"serial": 1, "serial": 2,').encode(), seal.encode()[:-1] + b', "x": "' + NOT_UTF8 + b'"}'):
            with self.subTest(content=content[:30]):
                self.write(local_state.SEAL_NAME, content)
                with self.assertRaises(LocalStateError):
                    local_state.read_seal(self.folder)

    def test_a_lock_record_that_names_a_key_twice_does_not_name_a_holder(self) -> None:
        path = self.write("lock", '{"holder": "a", "holder": "b", "pid": 1, "since": "now"}')
        descriptor = os.open(path, os.O_RDONLY)
        self.addCleanup(os.close, descriptor)
        self.assertEqual("its holder has not written its name yet", local_state.held_by(descriptor))


class WrapperRecordTest(Folder):
    def test_a_run_binding_that_names_a_key_twice_is_refused(self) -> None:
        path = self.write("run_binding.json", binding_text(twice="status"))
        with self.assertRaises(terraform_wrapper.FixedWrapperError):
            terraform_wrapper.load_run(path)

    def test_a_run_binding_that_is_not_utf8_is_refused(self) -> None:
        path = self.write("run_binding.json", binding_text(tail=NOT_UTF8))
        with self.assertRaises(terraform_wrapper.FixedWrapperError):
            terraform_wrapper.load_run(path)

    def test_an_image_pin_file_that_names_a_region_twice_names_no_image(self) -> None:
        self.write(f"infra/{terraform_wrapper.UBUNTU_BUILD_FILE}", '{"amis": {"us-west-2": "ami-first", "us-west-2": "ami-second"}}')
        with mock.patch.object(terraform_wrapper, "ROOT", self.folder):
            self.assertIsNone(terraform_wrapper.pinned_ami("us-west-2"))


class WrapperTerraformReplyTest(Folder):
    """The JSON that the Terraform wrapper reads from Terraform and from its run folder. Terraform and the state lock are stand-ins."""

    BAD = ('{"a": 1, "a": 2}', '{"a": NaN}', "[1]", "not json", "")
    RUN = state_bootstrap.RunBinding(**BINDING)
    CONFIGURATION = {"ENVIRONMENT": "dev", "AWS_PROFILE": "example_project_dev", "TAILSCALE_CLIENT_ID": "example", "TAILSCALE_AUDIENCE": "example"}

    def setUp(self) -> None:
        super().setUp()
        self.reply = ""
        for patcher in (
            mock.patch.object(terraform_wrapper, "ROOT", self.folder),
            mock.patch.object(terraform_wrapper, "preflight"),
            mock.patch.object(terraform_wrapper, "state_session", lambda run, holder: contextlib.nullcontext()),
            mock.patch.object(terraform_wrapper, "initialise"),
            mock.patch.object(terraform_wrapper, "terraform", side_effect=self.terraform),
            mock.patch.object(terraform_wrapper, "heavy_inputs", return_value="{}"),
            mock.patch.object(terraform_wrapper, "environment_override_problems", return_value=[]),
            mock.patch.object(terraform_wrapper, "run_variables", return_value={}),
            mock.patch.object(terraform_wrapper, "bucket_problem", return_value=None),
            mock.patch.object(terraform_wrapper, "region_problem", return_value=None),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def terraform(self, run: Any, arguments: list[str], timeout: float) -> str:
        return self.reply if arguments[0] == "show" and "-json" in arguments else ""

    def test_a_state_that_terraform_shows_as_anything_but_strict_json_of_an_object_is_refused(self) -> None:
        for reply in self.BAD:
            with self.subTest(reply=reply[:12]):
                self.reply = reply
                with self.assertRaises(terraform_wrapper.FixedWrapperError):
                    terraform_wrapper.state_json(self.RUN, self.CONFIGURATION)

    def test_a_plan_that_terraform_shows_as_anything_but_strict_json_of_an_object_is_refused_and_no_plan_is_saved(self) -> None:
        for reply in self.BAD:
            with self.subTest(reply=reply[:12]), mock.patch.object(terraform_wrapper, "settle_record", return_value=({}, [])):
                self.reply = reply
                with self.assertRaisesRegex(terraform_wrapper.FixedWrapperError, "^no confirmation code: .*does not show the whole plan"):
                    terraform_wrapper.save_plan(self.RUN, self.CONFIGURATION, "apply")
        self.assertEqual([], sorted((self.folder / "runs" / self.RUN.run_id / "plans").glob("apply*.json")))

    def test_a_saved_binding_that_names_a_key_twice_or_is_not_utf8_is_refused_before_any_change(self) -> None:
        plans = f"runs/{self.RUN.run_id}/plans"
        self.write(f"{plans}/apply.tfplan", b"plan")
        for content in (b'{"plan_sha256": "a", "plan_sha256": "b"}', b'{"plan_sha256": "' + NOT_UTF8 + b'"}', b"[]"):
            with self.subTest(content=content[:20]):
                self.write(f"{plans}/apply_binding.json", content)
                with self.assertRaises(terraform_wrapper.FixedWrapperError):
                    terraform_wrapper.apply_plan(self.RUN, "abcdef012345", self.CONFIGURATION)

    def test_a_plan_to_apply_that_terraform_shows_as_anything_but_strict_json_of_an_object_is_refused_before_any_change(self) -> None:
        plans = f"runs/{self.RUN.run_id}/plans"
        self.write(f"{plans}/apply.tfplan", b"plan")
        self.write(f"{plans}/apply_binding.json", json.dumps({"plan_sha256": "a" * 64}))
        for reply in self.BAD:
            with (
                self.subTest(reply=reply[:12]),
                mock.patch.object(terraform_wrapper, "binding_problems", return_value=[]),
                mock.patch.object(terraform_wrapper, "state_moved_problem", return_value=None),
                mock.patch.object(terraform_wrapper, "approved_plan_copy", return_value=self.folder / "approved.tfplan"),
                mock.patch.object(terraform_wrapper, "seal_applied_state") as sealed,
                mock.patch.object(terraform_wrapper, "settle_record", return_value=({}, [])),
            ):
                self.reply = reply
                with self.assertRaisesRegex(terraform_wrapper.FixedWrapperError, "^refused before any change: .*does not show the whole plan"):
                    terraform_wrapper.apply_plan(self.RUN, "abcdef012345", self.CONFIGURATION)
                sealed.assert_not_called()

    def test_a_creation_record_or_a_state_that_is_not_strict_json_is_refused_after_an_apply(self) -> None:
        run = replace(self.RUN, state_keys=[str(self.folder / "terraform.tfstate")])
        for content in (repeated("created", "a", "b").encode(), b'{"created": [], "intent": null, "x": "' + NOT_UTF8 + b'"}', b"[]"):
            self.write("creation_record.json", content)
            with self.subTest(content=content[:20]), self.assertRaisesRegex(terraform_wrapper.FixedWrapperError, "restore creation_record.json"):
                terraform_wrapper.settle_record(run)
        for reply in self.BAD:
            with self.subTest(reply=reply[:12]):
                self.reply = reply
                with self.assertRaises(terraform_wrapper.FixedWrapperError):
                    terraform_wrapper.shown_state(run)

    def test_inputs_that_the_limits_loader_gives_as_anything_but_strict_json_of_an_object_are_refused(self) -> None:
        for reply in self.BAD:
            with (
                self.subTest(reply=reply[:12]),
                mock.patch.object(terraform_wrapper, "heavy_inputs", return_value=reply),
                self.assertRaises(terraform_wrapper.FixedWrapperError),
            ):
                terraform_wrapper.inputs_difference({})


class HostRecordTest(Folder):
    def test_a_grants_file_that_names_a_workload_twice_is_refused(self) -> None:
        path = self.write("workload_grants.json", '{"workloads": {"bronze": 1, "bronze": 2}}')
        with mock.patch.object(host, "WORKLOAD_GRANTS", path), self.assertRaises(host.FixedHostError):
            host.workload_variables({}, "us-west-2")

    def test_a_saved_plan_that_names_a_key_twice_or_is_not_utf8_is_refused(self) -> None:
        for content in (repeated("format_version", "1", "2").encode(), b'{"x": "' + NOT_UTF8 + b'"}'):
            with self.subTest(content=content[:20]):
                self.write("runs/run-one/plans/apply.json", content)
                with mock.patch.object(host, "ROOT", self.folder), self.assertRaises(host.FixedHostError):
                    host.saved_plan("run-one", applied=True)


class InventoryRecordTest(Folder):
    def write_inventory(self, name: str, content: bytes) -> None:
        binding = mock.Mock(run_id="run-one", commit="c0ffee")
        self.write(f"runs/run-one/{name}", content)
        with (
            mock.patch.object(inventory, "ROOT", self.folder),
            mock.patch.object(inventory, "load_configuration", return_value={}),
            mock.patch.object(inventory, "load_run", return_value=binding),
            mock.patch.object(inventory, "settled_state", return_value=({}, [])),
            mock.patch.object(inventory, "run_inventory", return_value=([], [], [])),
        ):
            inventory.write_inventory(Path("binding"))

    def test_a_record_of_the_run_that_names_a_key_twice_or_is_not_utf8_is_refused(self) -> None:
        for name in ("retained.json", "device.json"):
            for content in (b'[{"a": 1, "a": 2}]', b'["' + NOT_UTF8 + b'"]'):
                with self.subTest(name=name, content=content[:10]), self.assertRaises(terraform_wrapper.WrapperError):
                    if name == "device.json":
                        with mock.patch.object(inventory, "DEVICE_FILE", name):
                            self.write_inventory(name, content)
                    else:
                        self.write_inventory(name, content)


class BindingRecordTest(Folder):
    CONFIGURATION = {"S3_BUCKET": "example-project", "ENVIRONMENT": "dev", "AWS_ACCOUNT_ID": "example-account", "AWS_REGION": "us-west-2"}

    def test_a_binding_that_names_a_key_twice_or_is_not_utf8_is_refused_before_any_cloud_call(self) -> None:
        for content in (binding_text(twice="status"), binding_text(tail=NOT_UTF8)):
            with self.subTest(content=content[-30:]):
                path = self.write("run_binding.json", content)
                aws = mock.Mock()
                shown = io.StringIO()
                with contextlib.redirect_stderr(shown):
                    status = state_bootstrap.verify(aws, self.CONFIGURATION, path)
                self.assertEqual(1, status)
                aws.call.assert_not_called()
                self.assertEqual(f"{state_bootstrap.BINDING_UNREADABLE}\n", shown.getvalue())

    def test_a_binding_to_move_that_names_a_key_twice_is_refused(self) -> None:
        path = self.write("runs/run_binding.json", binding_text(twice="status"))
        shown = io.StringIO()
        with (
            mock.patch.object(state_bootstrap, "ROOT", self.folder),
            mock.patch.object(state_bootstrap, "RUNS", self.folder / "runs"),
            contextlib.redirect_stderr(shown),
        ):
            status = state_bootstrap.migrate_binding(path, self.CONFIGURATION)
        self.assertEqual(1, status)
        self.assertEqual(f"{state_bootstrap.BINDING_UNREADABLE}\n", shown.getvalue())


LOOSE_NAMES = ("loads", "load", "JSONDecoder")
REPAIRS = ("replace", "ignore", "backslashreplace", "surrogateescape")
# A repairing mode given by position is flagged in every call (bytes.decode, str, bytes, bytearray, open, codecs readers, a decoder that a call returns),
# except the calls named here, whose word is no error mode.
NOT_DECODERS = ("simplefilter", "filterwarnings")


def loose_readers(path: Path) -> Iterator[str]:
    """The place of each use of ``json.loads``, ``json.load`` or ``json.JSONDecoder`` under any name that the module gives ``json``, each import of them
    by name, each dynamic import of ``json`` and each repairing error mode, by keyword or by position, in one file."""
    tree = ast.parse(path.read_text(), filename=str(path))
    modules = {"json"} | {
        (alias.asname or alias.name) for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names if alias.name == "json"
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in LOOSE_NAMES and isinstance(node.value, ast.Name) and node.value.id in modules:
            yield f"{path.name}:{node.lineno} json.{node.attr}"
        if isinstance(node, ast.ImportFrom) and node.module == "json" and any(alias.name in LOOSE_NAMES for alias in node.names):
            yield f"{path.name}:{node.lineno} from json import"
        if isinstance(node, ast.Call):
            function = node.func
            name = function.id if isinstance(function, ast.Name) else function.attr if isinstance(function, ast.Attribute) else ""
            if name in ("__import__", "import_module") and node.args and isinstance(node.args[0], ast.Constant) and node.args[0].value == "json":
                yield f"{path.name}:{node.lineno} dynamic import of json"
            for keyword in node.keywords:
                if keyword.arg == "errors" and isinstance(keyword.value, ast.Constant) and keyword.value.value in REPAIRS:
                    yield f"{path.name}:{node.lineno} errors={keyword.value.value}"
            # The error mode given by position: bytes.decode(encoding, errors), str(data, encoding, errors), codecs and open's later places.
            for argument in node.args if name not in NOT_DECODERS else ():
                if isinstance(argument, ast.Constant) and argument.value in REPAIRS:
                    yield f"{path.name}:{node.lineno} errors={argument.value}"


class SourceScanTest(unittest.TestCase):
    def test_no_module_of_the_host_commands_reads_json_loosely(self) -> None:
        found = [site for path in sorted(INFRA.glob("*.py")) for site in loose_readers(path)]
        self.assertEqual(
            [],
            found,
            "read it with scripts.infra.strict_reply (strict UTF-8, no repeated key, no number that is not finite) and refuse it with the command's error",
        )

    def test_the_scan_sees_a_planted_loose_reader_and_a_planted_repair(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            planted = Path(folder) / "planted.py"
            planted.write_text(
                "import json\nimport json as _json\nvalue = json.loads('{}')\ntext = data.decode(errors='replace')\nfrom json import loads\n"
                "other = _json.load(handle)\nthird = __import__('json').loads\nreader = json.JSONDecoder()\n"
                "fourth = data.decode('utf-8', 'replace')\nfifth = str(data, 'utf-8', 'ignore')\n"
                "sixth = codecs.getreader('utf-8')(stream, 'replace')\nseventh = codecs.getincrementaldecoder('utf-8')('replace')\n"
                "eighth = bytes(text, 'ascii', 'replace')\nninth = bytearray(text, 'ascii', 'ignore')\n"
                "tenth = codecs.EncodedFile(handle, 'utf-8', 'utf-8', 'replace')\neleventh = codecs.utf_8_decode(data, 'replace')\n"
                "warnings.simplefilter('ignore')\n"
            )
            self.assertEqual(
                [
                    "planted.py:10 errors=ignore",
                    "planted.py:11 errors=replace",
                    "planted.py:12 errors=replace",
                    "planted.py:13 errors=replace",
                    "planted.py:14 errors=ignore",
                    "planted.py:15 errors=replace",
                    "planted.py:16 errors=replace",
                    "planted.py:3 json.loads",
                    "planted.py:4 errors=replace",
                    "planted.py:5 from json import",
                    "planted.py:6 json.load",
                    "planted.py:7 dynamic import of json",
                    "planted.py:8 json.JSONDecoder",
                    "planted.py:9 errors=replace",
                ],
                sorted(loose_readers(planted)),
            )

    def test_the_one_shared_reader_is_the_project_strict_reader_and_no_third_exists(self) -> None:
        source = (INFRA / "strict_reply.py").read_text()
        self.assertIn("from scripts.ingestion.closed import strict_json", source)
        tree = ast.parse(source)
        self.assertEqual([], [node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == "strict_json"])


NOT_UTF8_REPLY = b'{"format_version": "1.0", "values": "\xff\xfe"}'


class TerraformBytesTest(unittest.TestCase):
    """Terraform's JSON output reaches the strict reader as the bytes Terraform wrote, whatever the locale: a reply that is not UTF-8 is the command's own
    refusal, never a traceback and never a text that a locale decoder made."""

    def stand_in(self, folder: Path) -> Path:
        program = folder / "terraform"
        program.write_text(f"#!{os.path.realpath(sys.executable)}\nimport sys\nsys.stdout.buffer.write({NOT_UTF8_REPLY!r})\n")
        program.chmod(0o755)
        return program

    def test_the_wrapper_refuses_terraform_output_that_is_not_utf8_in_any_locale(self) -> None:
        for locale in ("en_US.UTF-8", "en_US.ISO8859-1"):
            with self.subTest(locale=locale), tempfile.TemporaryDirectory() as name:
                folder = Path(name)
                run = mock.Mock(run_id="run")
                with (
                    mock.patch.dict(os.environ, {"LC_ALL": locale}),
                    mock.patch.object(terraform_wrapper, "pinned_terraform", return_value=self.stand_in(folder)),
                    mock.patch.object(terraform_wrapper, "configuration_folder", return_value=folder),
                    mock.patch.object(terraform_wrapper, "state_folder_of", return_value=folder),
                    mock.patch.object(local_state, "held_descriptors", return_value=()),
                    mock.patch.object(terraform_wrapper, "clean_environment", return_value={"PATH": "/usr/bin:/bin", "LC_ALL": locale}),
                    self.assertRaises(terraform_wrapper.FixedWrapperError),
                ):
                    terraform_wrapper.terraform(run, ["show", "-json"], 30)

    def test_the_storage_step_refuses_terraform_output_that_is_not_utf8_in_any_locale(self) -> None:
        for locale in ("en_US.UTF-8", "en_US.ISO8859-1"):
            with self.subTest(locale=locale), tempfile.TemporaryDirectory() as name:
                folder = Path(name)
                run = mock.Mock(run_id="run")
                with (
                    mock.patch.object(storage, "pinned_terraform", return_value=self.stand_in(folder)),
                    mock.patch.object(storage, "configuration_folder", return_value=folder),
                    mock.patch.object(storage, "environment_for", return_value={"PATH": "/usr/bin:/bin", "LC_ALL": locale}),
                    self.assertRaises(storage.StorageError),
                ):
                    storage.terraform(run, ["show", "-json"], 30, mock.Mock())


class SessionTimeoutWinsTest(unittest.TestCase):
    """A session that ran out of time says so, also when its answer's program was stopped by the end of that time and failed for it."""

    @staticmethod
    def timed_out(run_id: str, address: str, command: list[str], ready: str, answer: Any, seconds: float, connection: object = None) -> host.Session:
        answer(process.Deadline(0.0))
        return host.Session(False, external_intake.TIMED_OUT, "")

    def test_a_licence_session_that_ran_out_of_time_says_so_and_not_that_the_licence_could_not_be_read(self) -> None:
        with (
            mock.patch.object(host, "sudo_policy_problem", return_value=None),
            mock.patch.object(aistor_licence, "read_licence", side_effect=aistor_licence.LicenceError("unreadable")),
            mock.patch.object(host, "secret_session", side_effect=self.timed_out),
            self.assertRaises(host.FixedHostError) as caught,
        ):
            host.place_aistor_licence("run", "100.64.0.1")
        self.assertEqual(host.LICENCE_MESSAGES["ssh_timeout"].format(seconds=host.LICENCE_SEND_SECONDS), str(caught.exception))


class SharedReaderTest(unittest.TestCase):
    def test_the_reader_refuses_what_the_command_refuses_and_reads_what_is_strict(self) -> None:
        from scripts.infra import strict_reply

        class Refused(Exception):
            pass

        def refuse() -> Exception:
            return Refused("fixed")

        self.assertEqual({"a": [1, "é"]}, strict_reply.decode_json('{"a": [1, "é"]}'.encode(), refuse, dict))
        for bad in (
            b"\xef\xbb\xbf{}",
            b"\xff",
            b'{"a": 1, "a": 2}',
            b'{"a": NaN}',
            b"[]",
            b"",
            b"[" * 100000 + b"]" * 100000,
            "é\udcff".encode("utf-8", "surrogatepass"),
        ):
            with self.subTest(bad=bad[:12]), self.assertRaises(Refused):
                strict_reply.decode_json(bad, refuse, dict)
        with self.assertRaises(Refused):
            strict_reply.decode_json("[1]\udcff", refuse)

    def test_a_missing_file_is_the_callers_error_and_a_present_file_is_read_from_its_bytes(self) -> None:
        from scripts.infra import strict_reply

        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "record.json"
            path.write_bytes(b'{"a": 1}')
            self.assertEqual({"a": 1}, strict_reply.read_json(path, lambda: ValueError("fixed"), dict))
            with self.assertRaises(FileNotFoundError):
                strict_reply.read_json(Path(folder) / "none.json", lambda: ValueError("fixed"))


if __name__ == "__main__":
    unittest.main()

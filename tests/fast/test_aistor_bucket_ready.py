"""The marker that says the project's bucket is ready (it exists and its versioning is Enabled), which the connection playbook reads before it starts
anything that uses the lake.

``make storage-up`` makes the bucket after the deploy and then turns its versioning on, so the deploy of a new host finds none, and a storage step that stopped
between the two leaves a bucket without versioning. The stand-in answers the AIStor client's listing in its two forms, a bucket that exists (exit status 0)
and a bucket that does not (exit status 1 with the client's whole answer), and the S3 API's ``GetBucketVersioning`` as ``curl`` gives it (the body, then the
HTTP status on its own line); each other answer is a failure. The marker is written when the bucket exists with versioning Enabled and removed otherwise, and
a check run changes nothing.
"""

from __future__ import annotations

import base64
import contextlib
import importlib
import importlib.util
import json
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

import jinja2

from scripts.stack.yaml_text import load_yaml
from tests.fast.ansible_paths import SHARED_MODULE_UTILS

ROOT = Path(__file__).resolve().parents[2]
ROLE = ROOT / "ansible" / "roles" / "compose_stack"
MODULE = ROLE / "library" / "aistor_bucket_ready.py"
BUCKET = "example-project"
USER = "project_user"
VALUE = "example-project-password-0123456789abcdef"


def load() -> ModuleType:
    package = importlib.import_module("ansible.module_utils")
    for path in (SHARED_MODULE_UTILS, ROLE / "module_utils"):
        if str(path) not in package.__path__:
            package.__path__.append(str(path))
    spec = importlib.util.spec_from_file_location("aistor_bucket_ready", MODULE)
    if spec is None or spec.loader is None:
        raise ImportError("aistor_bucket_ready")
    module = importlib.util.module_from_spec(spec)
    sys.modules["aistor_bucket_ready"] = module
    spec.loader.exec_module(module)
    return module


ready = load()


def no_bucket(bucket: str = BUCKET) -> str:
    cause = {"message": f"Bucket `{bucket}` does not exist.", "error": {"Bucket": bucket}}
    return json.dumps({"status": "error", "error": {"message": "Unable to list bucket.", "cause": cause, "type": "error"}})


def error_code(code: str) -> str:
    return json.dumps({"status": "error", "error": {"cause": {"error": {"Code": code}}}})


def versioning(status: str | None, *, http: str = "200") -> str:
    """A ``GetBucketVersioning`` reply as ``curl`` gives it: the body, then the HTTP status on its own line. ``None`` is a configuration with no status."""
    inner = "" if status is None else f"<Status>{status}</Status>"
    return (
        f'<?xml version="1.0" encoding="UTF-8"?>\n<VersioningConfiguration xmlns="http://s3.example/doc/2006-03-01/">{inner}</VersioningConfiguration>\n{http}'
    )


ENABLED = versioning("Enabled")
NOT_WHOLE = {
    "cut before its end": ENABLED.replace("</VersioningConfiguration>", ""),
    "the status twice": versioning("Enabled</Status><Status>Enabled"),
    "a status of another form": versioning("enabled"),
    "a status that holds an element": versioning("<Part>Enabled</Part>"),
    "another root": ENABLED.replace("VersioningConfiguration", "LifecycleConfiguration"),
    "a document type": '<!DOCTYPE VersioningConfiguration [<!ENTITY e "Enabled">]>\n' + versioning("&e;"),
    "text after the document": ENABLED.replace("</VersioningConfiguration>", "</VersioningConfiguration>tail"),
    "no HTTP status": ENABLED.rsplit("\n", 1)[0] + "\nOK",
    "a status line of four digits": ENABLED.rsplit("\n", 1)[0] + "\n2000",
    "HTTP status 403": versioning("Enabled", http="403"),
    "HTTP status 404": versioning("Enabled", http="404"),
}


class Answers:
    """The runner: the next answer for each call, and a record of the calls."""

    def __init__(self, status: int, output: str) -> None:
        self.answer = ready.Result(status, output)
        self.calls: list[Any] = []

    def __call__(self, call: Any) -> Any:
        self.calls.append(call)
        return self.answer


class Server:
    """The runner for both calls: the listing's answer and the versioning's answer, and a record of the calls."""

    def __init__(self, listing: tuple[int, str], versioning_answer: tuple[int, str]) -> None:
        self.answers = {"list": ready.Result(*listing), "versioning": ready.Result(*versioning_answer)}
        self.calls: list[Any] = []

    def __call__(self, call: Any) -> Any:
        self.calls.append(call)
        return self.answers[call.kind]


class VersioningTest(unittest.TestCase):
    def test_only_a_whole_reply_whose_one_status_is_enabled_is_a_bucket_with_versioning(self) -> None:
        self.assertTrue(ready.versioning_enabled(Server((0, ""), (0, ENABLED)), USER, BUCKET, VALUE))
        for label, answer in (("suspended", versioning("Suspended")), ("never turned on", versioning(None))):
            with self.subTest(label=label):
                self.assertFalse(ready.versioning_enabled(Server((0, ""), (0, answer)), USER, BUCKET, VALUE))

    def test_every_other_reply_is_a_failure_with_a_fixed_message_that_holds_no_part_of_it(self) -> None:
        for label, answer in [*NOT_WHOLE.items(), ("a failed call", f"leaked {VALUE}")]:
            status = 7 if label == "a failed call" else 0
            with self.subTest(label=label), self.assertRaises(ready.ReadyError) as caught:
                ready.versioning_enabled(Server((0, ""), (status, answer)), USER, BUCKET, VALUE)
            self.assertNotIn(VALUE, str(caught.exception))
            self.assertNotIn("Enabled", str(caught.exception))

    def test_the_versioning_call_signs_with_the_project_user_and_takes_the_password_on_standard_input(self) -> None:
        server = Server((0, ""), (0, ENABLED))
        ready.bucket_ready(server, USER, BUCKET, VALUE)
        self.assertEqual(
            [("list", (USER, BUCKET), VALUE + "\n"), ("versioning", (USER, BUCKET), VALUE + "\n")], [(c.kind, c.arguments, c.stdin) for c in server.calls]
        )
        self.assertIn("--aws-sigv4 aws:amz:us-east-1:s3", ready.SCRIPTS["versioning"])
        self.assertIn('"http://127.0.0.1:9000/$2?versioning"', ready.SCRIPTS["versioning"])

    def test_a_bucket_that_does_not_exist_is_not_read_for_versioning(self) -> None:
        server = Server((1, no_bucket()), (0, ENABLED))
        self.assertFalse(ready.bucket_ready(server, USER, BUCKET, VALUE))
        self.assertEqual(["list"], [call.kind for call in server.calls])


class FakeModule:
    """The Ansible module of one run: its parameters, the answers of the two calls by their script and what the run ended with."""

    def __init__(self, marker: Path, listing: tuple[int, str], versioning_answer: tuple[int, str]) -> None:
        self.params = {
            "compose_command": ["docker", "compose"],
            "service": "aistor",
            "user": USER,
            "bucket": BUCKET,
            "marker_file": str(marker),
            "openbao_address": "http://127.0.0.1:8200",
            "openbao_role": "bootstrap",
            "openbao_secret_id_file": str(marker.with_name("secret_id")),
            "openbao_path": "secret/services/aistor_project_user",
        }
        self.check_mode = False
        self.listing, self.versioning_answer = listing, versioning_answer
        self.ended: dict[str, Any] = {}

    def __call__(self, **_arguments: Any) -> FakeModule:
        return self

    def run_command(self, command: list[str], **_arguments: Any) -> tuple[int, str, str]:
        script = command[command.index("-c") + 1]
        status, output = self.versioning_answer if "?versioning" in script else self.listing
        return status, output, ""

    def exit_json(self, **result: Any) -> None:
        self.ended = {"exit": result}

    def fail_json(self, **result: Any) -> None:
        self.ended = {"fail": result}


class FakeOpenBao:
    def __init__(self, _address: str) -> None:
        pass

    def login(self, _role: str, _secret_id: str) -> str:
        return "example-token"

    def read(self, _token: str, _path: str) -> dict[str, Any]:
        return {"user": USER, "password": VALUE}


class ModuleRunTest(unittest.TestCase):
    """The module's whole run: the marker says ready only for a bucket that exists with versioning Enabled."""

    def run_module(
        self, listing: tuple[int, str], versioning_answer: tuple[int, str], *, marker_before: bool, marker_text: str | None = None, openbao: Any = None
    ) -> tuple[FakeModule, Path]:
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        marker = Path(scratch.name) / "aistor.bucket"
        marker.with_name("secret_id").write_text("example-secret-id\n")
        if marker_before:
            marker.write_text(ready.MARKER_TEXT if marker_text is None else marker_text)
        module = FakeModule(marker, listing, versioning_answer)
        with mock.patch.object(ready, "AnsibleModule", module), mock.patch.object(ready, "OpenBaoClient", openbao or FakeOpenBao):
            ready.main()
        return module, marker

    def test_an_earlier_marker_of_any_text_is_removed_when_the_bucket_is_not_ready(self) -> None:
        # The marker of the earlier release said only that the bucket existed; it is no evidence of versioning.
        earlier = ("the bucket of the project exists on AIStor\n", "", "something else\n")
        answers = {
            "suspended": ((0, ""), (0, versioning("Suspended"))),
            "never turned on": ((0, ""), (0, versioning(None))),
            "no bucket": ((1, no_bucket()), (0, ENABLED)),
        }
        for text in earlier:
            for label, (listing, answer) in answers.items():
                with self.subTest(text=text, label=label):
                    module, marker = self.run_module(listing, answer, marker_before=True, marker_text=text)
                    self.assertEqual(False, module.ended["exit"]["bucket_ready"])
                    self.assertFalse(marker.exists())

    def test_a_read_that_fails_removes_the_marker_before_the_step_fails(self) -> None:
        class OpenBaoDown(FakeOpenBao):
            def read(self, _token: str, _path: str) -> dict[str, Any]:
                raise ready.OpenBaoError("unreachable")

        cases: dict[str, tuple[tuple[int, str], tuple[int, str], Any]] = {
            "a versioning reply that is not whole": ((0, ""), (0, NOT_WHOLE["cut before its end"]), None),
            "a versioning read that fails": ((0, ""), (7, ""), None),
            "a listing that fails": ((2, "something went wrong"), (0, ENABLED), None),
            "OpenBao gives no sign-in": ((0, ""), (0, ENABLED), OpenBaoDown),
        }
        for label, (listing, answer, openbao) in cases.items():
            with self.subTest(label=label):
                module, marker = self.run_module(listing, answer, marker_before=True, openbao=openbao)
                self.assertIn("fail", module.ended)
                self.assertFalse(marker.exists())

    def test_a_compose_command_that_cannot_be_started_removes_the_marker_before_the_step_fails(self) -> None:
        class NoCompose(FakeModule):
            """Ansible's own answer to a program that is not there: unless the call asks for the exception, it fails the step and exits at once."""

            def run_command(self, command: list[str], **arguments: Any) -> tuple[int, str, str]:
                if arguments.get("handle_exceptions", True):
                    self.fail_json(msg="Error executing command.")
                    raise SystemExit(1)
                raise FileNotFoundError(2, "No such file or directory")

        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        marker = Path(scratch.name) / "aistor.bucket"
        marker.with_name("secret_id").write_text("example-secret-id\n")
        marker.write_text(ready.MARKER_TEXT)
        module = NoCompose(marker, (0, ""), (0, ENABLED))
        with mock.patch.object(ready, "AnsibleModule", module), mock.patch.object(ready, "OpenBaoClient", FakeOpenBao), contextlib.suppress(SystemExit):
            ready.main()
        self.assertIn("fail", module.ended)
        self.assertFalse(marker.exists(), "a step that could not run its check leaves no marker of a ready bucket")

    def test_a_compose_argument_with_a_nul_removes_the_marker_and_fails_with_the_fixed_message(self) -> None:
        class NulRefused(FakeModule):
            """The process launcher's answer to an argument that holds a NUL: Python refuses it before any program starts."""

            def run_command(self, command: list[str], **arguments: Any) -> tuple[int, str, str]:
                if any("\x00" in word for word in command):
                    raise ValueError("embedded null byte")
                return super().run_command(command, **arguments)

        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        marker = Path(scratch.name) / "aistor.bucket"
        marker.with_name("secret_id").write_text("example-secret-id\n")
        marker.write_text(ready.MARKER_TEXT)
        module = NulRefused(marker, (0, ""), (0, ENABLED))
        module.params["compose_command"] = ["docker", "compose", "--project-name", "stack\x00project"]
        raised: BaseException | None = None
        with mock.patch.object(ready, "AnsibleModule", module), mock.patch.object(ready, "OpenBaoClient", FakeOpenBao), contextlib.suppress(SystemExit):
            try:
                ready.main()
            except ValueError as error:
                raised = error
        self.assertIsNone(raised, "the refusal of the argument is the module's fixed failure, not an exception")
        self.assertFalse(marker.exists(), "a step that could not run its check leaves no marker of a ready bucket")
        self.assertIn("fail", module.ended)
        self.assertNotIn("null", str(module.ended["fail"]))

    def test_a_bucket_that_was_made_and_whose_versioning_was_not_turned_on_gets_no_marker_and_loses_an_earlier_one(self) -> None:
        for label, answer in (("never turned on", versioning(None)), ("suspended", versioning("Suspended"))):
            for before in (False, True):
                with self.subTest(label=label, marker_before=before):
                    module, marker = self.run_module((0, ""), (0, answer), marker_before=before)
                    self.assertIn("exit", module.ended)
                    self.assertFalse(marker.exists())

    def test_a_bucket_with_versioning_enabled_gets_the_marker(self) -> None:
        module, marker = self.run_module((0, ""), (0, ENABLED), marker_before=False)
        self.assertEqual({"exit": {"changed": True, "bucket_ready": True}}, module.ended)
        self.assertEqual(ready.MARKER_TEXT, marker.read_text())

    def test_a_versioning_reply_that_is_not_whole_fails_the_step_and_writes_no_marker(self) -> None:
        module, marker = self.run_module((0, ""), (0, NOT_WHOLE["cut before its end"]), marker_before=False)
        self.assertIn("fail", module.ended)
        self.assertFalse(marker.exists())


class ExistsTest(unittest.TestCase):
    def test_a_listing_that_succeeds_is_a_bucket_that_exists_empty_or_not(self) -> None:
        for output in ("", json.dumps({"status": "success", "type": "folder", "key": "landing/"})):
            with self.subTest(output=output):
                self.assertTrue(ready.bucket_exists(Answers(0, output), USER, BUCKET, VALUE))

    def test_the_clients_whole_answer_for_a_bucket_that_does_not_exist_is_a_bucket_that_is_not_made_yet(self) -> None:
        self.assertFalse(ready.bucket_exists(Answers(1, no_bucket()), USER, BUCKET, VALUE))

    def test_every_other_answer_is_a_failure_that_names_the_exit_status_and_holds_no_output_or_password(self) -> None:
        planted = f"leaked {VALUE}"
        for status, output in (
            (1, error_code("AccessDenied")),
            (1, error_code("SignatureDoesNotMatch")),
            (1, no_bucket("another-bucket")),
            (1, no_bucket().replace("Unable to list bucket.", "other")),
            (1, json.dumps({**json.loads(no_bucket()), "extra": 1})),
            (1, "not json"),
            (1, ""),
            (2, no_bucket()),
            (255, planted),
        ):
            with self.subTest(status=status, output=output[:30]), self.assertRaises(ready.ReadyError) as caught:
                ready.bucket_exists(Answers(status, output), USER, BUCKET, VALUE)
            self.assertIn(f"exit status {status}", str(caught.exception))
            self.assertNotIn(VALUE, str(caught.exception))

    def test_the_password_is_on_standard_input_and_the_user_and_the_bucket_are_the_arguments(self) -> None:
        runner = Answers(0, "")
        ready.bucket_exists(runner, USER, BUCKET, VALUE)
        ((call,),) = [runner.calls]
        self.assertEqual(("list", (USER, BUCKET), VALUE + "\n"), (call.kind, call.arguments, call.stdin))
        self.assertNotIn("secret_value", "".join(call.arguments))
        self.assertNotIn("aistor_root", "".join(ready.SCRIPTS.values()))

    def test_a_name_or_a_sign_in_of_another_form_is_refused_before_any_call(self) -> None:
        for user, bucket, password in (
            ("a", BUCKET, VALUE),
            (USER, "Bad Bucket", VALUE),
            (USER, BUCKET, "short"),
            (USER, BUCKET, f"{VALUE}\nx"),
            (USER, "../x", VALUE),
        ):
            runner = Answers(0, "")
            with self.subTest(user=user, bucket=bucket), self.assertRaises(ready.ReadyError):
                ready.bucket_exists(runner, user, bucket, password)
            self.assertEqual([], runner.calls)


class ConnectionGateTest(unittest.TestCase):
    """The connection playbook starts what uses the lake only on the bucket check that it runs itself, never on a marker file that an earlier run left."""

    def tasks(self) -> list[dict[str, Any]]:
        document: Any = load_yaml((ROOT / "ansible" / "connection.yml").read_text())
        (play,) = document
        listed: list[dict[str, Any]] = [*play.get("pre_tasks", []), *play["tasks"], *play.get("post_tasks", [])]
        return [inner for task in listed for inner in task.get("block", [task])]

    def start(self) -> dict[str, Any]:
        return next(task for task in self.tasks() if task.get("ansible.builtin.include_role", {}).get("tasks_from") == "start_orchestration.yml")

    def check(self) -> dict[str, Any]:
        return next(task for task in self.tasks() if task.get("ansible.builtin.include_role", {}).get("tasks_from") == "aistor_bucket_ready.yml")

    @staticmethod
    def holds(condition: str, **facts: Any) -> bool:
        environment = jinja2.Environment(autoescape=True)
        environment.filters["b64decode"] = lambda text: base64.b64decode(text).decode()
        return bool(environment.compile_expression(condition)(**facts))

    def test_no_task_reads_the_marker_file_and_the_bucket_check_runs_in_this_playbook_before_the_start(self) -> None:
        tasks = self.tasks()
        self.assertEqual([], [task["name"] for task in tasks if "ansible.builtin.stat" in task])
        self.assertLess(tasks.index(self.check()), tasks.index(self.start()))
        steps: Any = load_yaml((ROLE / "tasks" / "aistor_bucket_ready.yml").read_text())
        self.assertEqual("compose_stack_aistor_bucket_check", steps[0]["register"])

    def test_the_start_runs_only_for_a_check_of_this_run_that_found_the_bucket_ready(self) -> None:
        condition = str(self.start()["when"])
        self.assertTrue(self.holds(condition, compose_stack_aistor_bucket_check={"bucket_ready": True, "changed": False}))
        refused: dict[str, dict[str, Any]] = {
            "not ready": {"compose_stack_aistor_bucket_check": {"bucket_ready": False, "changed": True}},
            "check skipped": {"compose_stack_aistor_bucket_check": {"skipped": True, "changed": False}},
            "no check": {},
            "a text that is not true": {"compose_stack_aistor_bucket_check": {"bucket_ready": "yes"}},
        }
        for label, facts in refused.items():
            with self.subTest(label=label):
                self.assertFalse(self.holds(condition, **facts))

    def test_the_check_runs_only_where_the_aistor_step_started_aistor_and_the_marker_goes_where_it_did_not(self) -> None:
        def state(text: str | None) -> dict[str, Any]:
            return {"compose_stack_aistor_state": {} if text is None else {"content": base64.b64encode(text.encode()).decode()}}

        condition = str(self.check()["when"])
        self.assertTrue(self.holds(condition, **state("started\n")))
        removal = next(task for task in self.tasks() if task.get("ansible.builtin.file", {}).get("state") == "absent")
        self.assertEqual("{{ compose_stack_aistor_bucket_marker }}", removal["ansible.builtin.file"]["path"])
        for text in ("skipped: no AIStor licence file was on the host at the last deploy; place the licence and deploy again\n", "", None, "started later\n"):
            with self.subTest(text=text):
                self.assertFalse(self.holds(condition, **state(text)))
                self.assertTrue(self.holds(str(removal["when"]), **state(text)))
        self.assertFalse(self.holds(str(removal["when"]), **state("started\n")))


class MarkerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.path = Path(self.scratch.name) / "aistor.bucket"

    def test_the_marker_is_written_once_for_a_bucket_that_exists_and_removed_when_it_does_not(self) -> None:
        self.assertTrue(ready.settle_marker(self.path, True, check_only=False))
        self.assertEqual(ready.MARKER_TEXT, self.path.read_text())
        self.assertEqual(0o644, stat.S_IMODE(self.path.stat().st_mode))
        self.assertFalse(ready.settle_marker(self.path, True, check_only=False))
        self.assertTrue(ready.settle_marker(self.path, False, check_only=False))
        self.assertFalse(self.path.exists())
        self.assertFalse(ready.settle_marker(self.path, False, check_only=False))

    def test_a_check_run_changes_nothing_and_says_what_would_change(self) -> None:
        self.assertTrue(ready.settle_marker(self.path, True, check_only=True))
        self.assertFalse(self.path.exists())
        self.path.write_text(ready.MARKER_TEXT)
        self.assertTrue(ready.settle_marker(self.path, False, check_only=True))
        self.assertTrue(self.path.exists())

    def test_a_marker_with_other_text_is_no_marker_and_is_replaced_for_a_bucket_that_exists(self) -> None:
        self.path.write_text("something else\n")
        self.assertTrue(ready.settle_marker(self.path, True, check_only=False))
        self.assertEqual(ready.MARKER_TEXT, self.path.read_text())

    def test_a_link_in_the_place_of_the_marker_is_refused_and_never_followed(self) -> None:
        target = Path(self.scratch.name) / "elsewhere"
        target.write_text("kept")
        self.path.symlink_to(target)
        for value in (True, False):
            with self.subTest(ready=value), self.assertRaises(ready.ReadyError):
                ready.settle_marker(self.path, value, check_only=False)
        self.assertEqual("kept", target.read_text())


class SignInTest(unittest.TestCase):
    def test_only_the_project_users_own_sign_in_of_the_right_form_is_used(self) -> None:
        self.assertEqual(VALUE, ready.kept_password({"user": USER, "password": VALUE}, USER))
        for stored in (
            None,
            {},
            {"user": "another_user", "password": VALUE},
            {"user": USER, "password": "short"},
            {"user": USER, "password": 5},
            {"user": USER},
        ):
            with self.subTest(stored=stored), self.assertRaises(ready.ReadyError):
                ready.kept_password(stored, USER)


if __name__ == "__main__":
    unittest.main()

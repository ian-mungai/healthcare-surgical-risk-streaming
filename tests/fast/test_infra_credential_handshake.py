"""A credential reaches the host only after the host's script said it is ready, and is read only after the privileged step is proven to run.

The host commands place two kinds of credential: AIStor's licence and the external secrets of the host's OpenBao. Each goes to a root script over one SSH
session. These cases run the real launcher (``scripts/process.run_after_ready``) and the real host scripts of the roles. Only the
transport is a stand-in: a program named ``ssh`` that is first on PATH, runs the script the way the host would (or does not, for a case) and keeps a log. The
log shows what standard input held at the session's start, when each session began and what each script wrote. The credential source is a recording stand-in,
so a case sees whether it was read at all, and when.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import stat
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.infra import aistor_licence, external_intake, host, terraform_wrapper
from scripts.infra.host import FixedHostError, HostError
from scripts.process import run_command
from tests.fast.ansible_paths import ROLES, SHARED_MODULE_UTILS

LICENCE = "marker.licence.text-that-must-not-leak-0123456789"
INTAKE_VALUE = "dckr_pat_" + "A" * 24
ADDRESS = "platform-dev.example.ts.net"
LICENCE_READY = "ready_for_licence\n"
INTAKE_READY = "ready_for_intake\n"
OWNER = f"{os.getuid()}:{os.getgid()}"
SCRIPTS = {
    "aistor_licence_install": ROLES / "compose_stack" / "files" / "aistor_licence_install.py",
}
SUDOERS = {
    "/etc/sudoers.d/aistor_licence_install": ROLES / "compose_stack" / "files" / "aistor_licence_install.sudoers",
    "/etc/sudoers.d/external_secret_intake": ROLES / "openbao" / "files" / "external_secret_intake.sudoers",
}

FAKE_SSH = textwrap.dedent(
    """\
    #!{python}
    import json, os, select, subprocess, sys, time

    config = json.load(open(os.environ["FAKE_SSH_CONFIG"]))
    words = sys.argv[1:]


    def log(event, **fields):
        with open(config["log"], "a") as handle:
            handle.write(json.dumps({{"event": event, "at": time.time_ns(), **fields}}) + "\\n")


    if "/usr/bin/sha256sum" in words:
        target = words[-1]
        mode = config["policy"].get(target, "ok")
        log("policy_check", target=target, mode=mode)
        if mode == "missing":
            sys.exit(1)
        import hashlib
        data = open(config["sudoers"][target], "rb").read() if mode == "ok" else b"another file"
        sys.stdout.write(hashlib.sha256(data).hexdigest() + "  " + target + "\\n")
        sys.exit(0)

    name = os.path.basename(words[-1])
    mode = config["sessions"].get(name, "run")
    log("session", script=name, mode=mode)
    if mode == "sudo_refused":
        sys.stderr.write("sudo: a password is required\\n")
        sys.exit(1)
    if config.get("early_reader"):
        # A login startup file that reads standard input before the command runs.
        ready, _, _ = select.select([sys.stdin], [], [], config["early_reader"])
        early = os.read(0, 65536) if ready else b""
        log("early_read", length=len(early))
    if mode == "banner":
        sys.stdout.write("Welcome to the host\\n")
        sys.stdout.flush()
    if mode == "slow":
        time.sleep(config["slow_seconds"])
    if mode == "intake_standin":
        sys.stdout.write(config["ready"])
        sys.stdout.flush()
        document = json.loads(sys.stdin.read())
        log("intake_document", has_value=document["value"] is not None)
        sys.stdout.write("empty\\n" if document["value"] is None else "written\\n")
        sys.exit(0)
    script = config["scripts"][name]
    command = [sys.executable, "-I", script, "--directory", config["directory"], "--owner", config["owner"]]
    child = subprocess.run(command, stdin=sys.stdin, stdout=sys.stdout)
    log("script_exit", status=child.returncode)
    sys.exit(child.returncode)
    """
)


class Transport(unittest.TestCase):
    """A stand-in ``ssh`` on PATH in front of the real launcher and the real host scripts."""

    def setUp(self) -> None:
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.folder = Path(self.scratch.name)
        # A failure keeps its note under the run's folder: here, never the checkout's own ``runs``, which another test watches at the same time.
        for module in (terraform_wrapper, host):
            self.enterContext(mock.patch.object(module, "ROOT", self.folder / "checkout"))
        bin_folder = self.folder / "bin"
        bin_folder.mkdir()
        installed = self.folder / "installed"
        installed.mkdir()
        (installed / "secret_files.py").write_text((SHARED_MODULE_UTILS / "secret_files.py").read_text())
        scripts = {}
        for name, source in SCRIPTS.items():
            scripts[name] = installed / name
            scripts[name].write_text(source.read_text())
            scripts[name].chmod(0o700)
        self.secrets = self.folder / "secrets"
        self.log = self.folder / "log.jsonl"
        self.config = {
            "log": str(self.log),
            "policy": {},
            "sessions": {},
            "sudoers": {target: str(path) for target, path in SUDOERS.items()},
            "scripts": {name: str(path) for name, path in scripts.items()},
            "directory": str(self.secrets),
            "owner": OWNER,
            "ready": INTAKE_READY,
            "slow_seconds": 1.0,
        }
        fake = bin_folder / "ssh"
        fake.write_text(FAKE_SSH.format(python=sys.executable))
        fake.chmod(stat.S_IRWXU)
        self.config_path = self.folder / "config.json"
        self.output = io.StringIO()
        self.enterContext(contextlib.redirect_stdout(self.output))
        self.enterContext(mock.patch.dict(os.environ, {"PATH": f"{bin_folder}:/usr/bin:/bin", "FAKE_SSH_CONFIG": str(self.config_path)}))
        self.enterContext(mock.patch.object(host, "ssh_arguments", return_value=[]))
        # A script that never says it is ready (a case where the ready line is missing) is waited for only this long.
        self.enterContext(mock.patch.object(host, "READY_SECONDS", 5))
        self.reads: list[int] = []
        self.save()

    def save(self) -> None:
        self.config_path.write_text(json.dumps(self.config))

    def events(self, name: str | None = None) -> list[dict[str, Any]]:
        lines = self.log.read_text().splitlines() if self.log.is_file() else []
        found = [json.loads(line) for line in lines]
        return [event for event in found if name is None or event["event"] == name]

    def read(self, value: Any) -> Any:
        """A source of a credential that notes the time of each read."""
        self.reads.append(time.time_ns())
        if isinstance(value, Exception):
            raise value
        return value


class LicenceHandshakeTest(Transport):
    def place(self, licence: Any = LICENCE) -> str:
        with mock.patch.object(aistor_licence, "read_licence", side_effect=lambda **_: self.read(licence)):
            return host.place_aistor_licence("run-one", ADDRESS)

    def test_the_licence_is_read_and_sent_after_the_script_is_ready_and_the_script_places_it(self) -> None:
        self.assertEqual("placed", self.place())
        self.assertEqual(LICENCE, (self.secrets / "aistor" / "licence").read_text())
        self.assertEqual(1, len(self.reads))
        self.assertNotIn(LICENCE, self.output.getvalue())

    def test_a_script_that_is_slow_to_be_ready_is_waited_for_and_the_licence_is_not_read_meanwhile(self) -> None:
        self.config["sessions"] = {"aistor_licence_install": "slow"}
        self.save()
        self.assertEqual("placed", self.place())
        started = self.events("session")[0]["at"]
        self.assertGreaterEqual(self.reads[0] - started, 0.9e9, "the source was read before the script could have been ready")

    def test_nothing_is_on_standard_input_when_the_session_starts_so_a_startup_file_that_reads_it_gets_nothing(self) -> None:
        self.config["early_reader"] = 1.0
        self.save()
        self.assertEqual("placed", self.place())
        self.assertEqual([0], [event["length"] for event in self.events("early_read")])

    def test_a_login_that_prints_before_the_command_gets_no_licence_and_the_source_is_never_read(self) -> None:
        self.config["sessions"] = {"aistor_licence_install": "banner"}
        self.config["early_reader"] = 0.5
        self.save()
        with self.assertRaises(FixedHostError) as caught:
            self.place()
        self.assertIn("ready", str(caught.exception))
        self.assertEqual([], self.reads)
        self.assertEqual([0], [event["length"] for event in self.events("early_read")])
        self.assertFalse((self.secrets / "aistor" / "licence").exists())

    def test_a_sudo_policy_that_refuses_the_placing_step_stops_the_run_before_the_licence_source_is_read(self) -> None:
        self.config["sessions"] = {"aistor_licence_install": "sudo_refused"}
        self.save()
        with self.assertRaises(FixedHostError) as caught:
            self.place()
        self.assertEqual([], self.reads)
        self.assertNotIn(LICENCE, str(caught.exception))
        self.assertIn("sudo", str(caught.exception))
        self.assertFalse((self.secrets / "aistor").exists())

    def test_a_sudo_policy_that_refuses_the_placing_step_stops_the_run_even_when_the_computer_holds_no_licence(self) -> None:
        self.config["sessions"] = {"aistor_licence_install": "sudo_refused"}
        self.save()
        with self.assertRaises(FixedHostError):
            self.place(None)
        self.assertEqual([], self.reads)

    def test_a_policy_file_that_is_missing_or_differs_stops_the_run_before_any_session_and_any_read(self) -> None:
        for mode in ("missing", "differs"):
            with self.subTest(mode=mode):
                self.config["policy"] = {host.LICENCE_SUDOERS_FILE: mode}
                self.save()
                with self.assertRaises(FixedHostError) as caught:
                    self.place()
                self.assertIn("sudo policy", str(caught.exception))
        self.assertEqual([], self.reads)
        self.assertEqual([], self.events("session"))

    def test_a_computer_with_no_licence_places_nothing_and_the_script_ends_cleanly_on_empty_input(self) -> None:
        self.assertEqual("absent", self.place(None))
        self.assertEqual("no_source", self.place(aistor_licence.NoLicenceSource(aistor_licence.SETUP_MESSAGE)))
        self.assertFalse((self.secrets / "aistor").exists())
        self.assertEqual([3, 3], [event["status"] for event in self.events("script_exit")])

    def test_a_failed_read_of_the_licence_is_the_fixed_refusal_and_the_script_gets_nothing(self) -> None:
        with self.assertRaises(host.LicenceRefusal) as caught:
            self.place(
                aistor_licence.FixedLicenceError(
                    "this computer's OpenBao refused the read of the AIStor licence: "
                    "renew the licence token with the setup step in README.md (AIStor's licence)"
                )
            )
        self.assertIn("renew the licence token", str(caught.exception))
        self.assertFalse((self.secrets / "aistor").exists())

    def test_the_licence_is_never_in_an_argument_an_environment_or_the_log(self) -> None:
        self.place()
        self.assertNotIn(LICENCE, self.log.read_text())
        self.assertNotIn(LICENCE, json.dumps(self.config))


class IntakeHandshakeTest(Transport):
    def setUp(self) -> None:
        super().setUp()
        self.config["sessions"] = {"external_secret_intake": "intake_standin"}
        self.save()
        self.enterContext(mock.patch.object(external_intake, "openbao_source", return_value=lambda item: self.read(INTAKE_VALUE)))

    def place(self) -> None:
        host.place_external_secrets("run-one", ADDRESS, {"EXTERNAL_SECRETS_SOURCE": "openbao"})

    def test_the_value_is_read_and_sent_only_in_a_session_after_the_ready_line_and_each_status_query_carries_none(self) -> None:
        self.place()
        documents = [event["has_value"] for event in self.events("intake_document")]
        self.assertIn(True, documents)
        self.assertIn(False, documents)
        self.assertEqual(documents.count(True), len(self.reads))

    def test_nothing_is_on_standard_input_when_a_session_starts(self) -> None:
        self.config["early_reader"] = 1.0
        self.save()
        self.place()
        self.assertEqual({0}, {event["length"] for event in self.events("early_read")})

    def test_a_sudo_policy_that_refuses_the_intake_stops_the_run_before_the_source_is_read(self) -> None:
        self.config["sessions"] = {"external_secret_intake": "sudo_refused"}
        self.save()
        with self.assertRaises(HostError):
            self.place()
        self.assertEqual([], self.reads)

    def test_a_login_that_prints_before_the_command_gets_no_value_and_the_source_is_never_read(self) -> None:
        self.config["sessions"] = {"external_secret_intake": "banner"}
        self.config["early_reader"] = 0.5
        self.save()
        with self.assertRaises(HostError):
            self.place()
        self.assertEqual([], self.reads)
        self.assertEqual({0}, {event["length"] for event in self.events("early_read")})

    def test_the_value_is_never_in_the_log_or_the_output(self) -> None:
        self.place()
        self.assertNotIn(INTAKE_VALUE, self.log.read_text())
        self.assertNotIn(INTAKE_VALUE, self.output.getvalue())


class ScriptReadyLineTest(unittest.TestCase):
    """Each real host script prints its ready line before it reads standard input, and a refusal that needs no input comes before the line."""

    def run_script(self, name: str, *arguments: str, text: str = "") -> tuple[int, str]:
        with tempfile.TemporaryDirectory() as folder:
            installed = Path(folder) / "installed"
            installed.mkdir()
            for helper in ("secret_files", "external_secrets", "exact_framing"):
                (installed / f"{helper}.py").write_text((SHARED_MODULE_UTILS / f"{helper}.py").read_text())
            script = installed / name
            script.write_text((SCRIPTS | {"external_secret_intake": ROLES / "openbao" / "files" / "external_secret_intake.py"})[name].read_text())
            script.chmod(0o700)
            done = run_command(sys.executable, ["-I", str(script), "--directory", str(Path(folder) / "secrets"), *arguments], input_text=text, timeout=30)
            return done.returncode, done.stdout

    def test_each_script_says_it_is_ready_and_then_answers_one_code(self) -> None:
        for name, ready, code in (
            ("aistor_licence_install", LICENCE_READY, "empty\n"),
            ("external_secret_intake", INTAKE_READY, "not_json\n"),
        ):
            with self.subTest(script=name):
                status, output = self.run_script(name, "--owner", OWNER, text="") if name != "external_secret_intake" else self.run_script(name, text="")
                self.assertEqual((3, ready + code), (status, output))

    def test_a_bad_owner_is_refused_before_the_ready_line_so_the_launcher_sends_nothing(self) -> None:
        self.assertEqual((3, "bad_owner\n"), self.run_script("aistor_licence_install", "--owner", "root:wheel", text=LICENCE))

    def test_the_launcher_and_the_scripts_name_the_same_ready_lines(self) -> None:
        self.assertEqual((LICENCE_READY, INTAKE_READY), (host.LICENCE_READY, host.INTAKE_READY))
        self.assertIn(f'READY = "{LICENCE_READY.strip()}"', SCRIPTS["aistor_licence_install"].read_text())
        self.assertIn(f'READY = "{INTAKE_READY.strip()}"', (ROLES / "openbao" / "files" / "external_secret_intake.py").read_text())


if __name__ == "__main__":
    unittest.main()

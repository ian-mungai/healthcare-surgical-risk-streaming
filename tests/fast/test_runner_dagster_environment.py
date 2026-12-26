"""The Dagster runner never writes a container's environment, or anything of it, into its log, its record or its output.

A container's environment can hold a secret that should not be there: that is what the runner looks for. The check of the processes' environments runs inside
the container and answers one word. The reads that show a container's configuration are searched in memory and never logged. The runner stays untracked, so
each test skips when it is not on this machine. The stand-in of ``tests/fast/dagster_state_support.py`` answers for the stack, with a synthetic secret in
every container's environment.

Failure modes covered here:

- A read of the processes' environments sends their text back to the runner, whose log keeps the end of each output.
- A read of a container's configuration or of the rendered Compose configuration, which holds each service's environment, is logged.
- A search that finds the password where it must not be writes the password, or the line that holds it, into the log, the record or the console.
- The length of a text that holds an environment is recorded.
- The check in the container prints anything but yes, no or unreadable, or answers no when it could not read what it needs.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
import secrets
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.process import run_command
from tests.e2e import run_record
from tests.fast import host_target
from tests.fast.dagster_state_support import Clock, Dagster, RunnerCase, launches_bytes
from tests.fast.runner_import import ABSENT, present

HOME = "DAGSTER_HOME=/opt/dagster/instance"
MOUNTED = "/run/secrets/dagster_postgres_password"
PROCESSES = "/proc/[0-9]*/environ"
SERVICES = ("dagster_code_location", "dagster_daemon", "dagster_webserver", "postgres")
# The container table of ``docker compose ps --all``: its header and one row for each service.
LISTING = "NAME   IMAGE   COMMAND   SERVICE   CREATED   STATUS   PORTS\n" + "".join(
    f'p3-{name}-1   synthetic-image   "run"   {name}   2 minutes ago   Up 2 minutes (healthy)\n' for name in SERVICES
)


class ContainersWithAnEnvironment(Dagster):
    """Every container's processes and configuration hold a synthetic secret. ``leaked`` also puts the database password there."""

    leaked = False

    def __init__(self, clock: Clock, **settings: Any) -> None:
        super().__init__(clock, **settings)
        self.password = "synthetic-database-" + secrets.token_hex(12)
        self.secret = "synthetic-token-" + secrets.token_hex(12)
        self.reads: list[str] = []

    def environment(self) -> list[str]:
        leak = [f"DAGSTER_PG={self.password}"] if self.leaked else []
        return [HOME, f"SYNTHETIC_API_TOKEN={self.secret}", *leak]

    def read_text(self, path: str) -> str:
        return f"{self.password}\n"

    def check_inside(self, script: str, password_file: str, processes: str) -> tuple[int, str]:
        """The runner's own check, run for real on a folder that stands for the container's password file and process table."""
        if (password_file, processes) != (MOUNTED, PROCESSES):
            raise AssertionError(f"the check was sent to read {password_file} and {processes}")
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder)
            (base / "password").write_text(f"{self.password}\n")
            for number, entries in (("1", self.environment()), ("23", ["PATH=/usr/bin"])):
                (base / number).mkdir()
                (base / number / "environ").write_bytes("".join(f"{entry}\0" for entry in entries).encode())
            done = run_command(sys.executable, ["-I", "-c", script, str(base / "password"), str(base / "[0-9]*" / "environ")], timeout=30)
        return done.returncode, done.stdout + done.stderr

    def run(self, args: list[str], **options: Any) -> tuple[int, str]:
        command = args[args.index("exec") + 3 :] if "exec" in args else []
        if command[:2] == ["python", "-c"] and command[-1] == PROCESSES:
            self.reads.append("check inside the container")
            return self.check_inside(command[2], command[3], command[4])
        if command[:2] == ["sh", "-c"] and "environ" in command[2]:
            self.reads.append("processes' environments")
            return 0, "".join(f"{entry}\n" for entry in self.environment())
        if command[:2] == ["sh", "-c"] and "pgpass" in command[2]:
            return 0, "600 dagster\ntmpfs\n"
        configuration = {"User": "10001:10001", "Env": self.environment()}
        if args[:2] == ["docker", "inspect"]:
            if "--format" not in args:
                self.reads.append("whole inspect")
                return 0, json.dumps([{"Id": args[-1], "Config": configuration}])
            if args[3] == "{{json .Config}}":
                self.reads.append("configuration")
                return 0, json.dumps(configuration)
        if "config" in args and "compose" in args:
            self.reads.append("rendered Compose configuration")
            return 0, json.dumps({"services": {name: {"environment": self.environment(), "labels": ["padding"] * 40} for name in SERVICES}})
        if args[-2:] == ["ps", "--all"]:
            return 0, LISTING
        if "logs" in args:
            return 0, "a log line with nothing in it\n" * 60
        if "up" in args:
            return 0, ""
        return super().run(args, **options)


class ContainersThatHoldThePassword(ContainersWithAnEnvironment):
    leaked = True


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class EnvironmentStaysInside(RunnerCase):
    def host_texts(self, dagster: ContainersWithAnEnvironment) -> tuple[int, dict[str, Any], dict[str, str]]:
        """The host run of the two cases that read environments: its exit code, its record, and each text that it left."""
        console = io.StringIO()
        with (
            tempfile.TemporaryDirectory() as folder,
            mock.patch.object(self.runner, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(self.runner, "ROOT", Path(folder)),
            mock.patch.object(host_target.HostTarget, "machine", return_value=None),
            mock.patch.object(self.runner, "Remote", return_value=dagster),
            mock.patch.object(self.runner, "run_bytes", launches_bytes(lambda *_, **__: SimpleNamespace(stdout="", stderr="", returncode=0))),
            mock.patch.object(self.runner.sys, "argv", ["stack_dagster", "host", "password_handling,no_password_in_text"]),
            mock.patch.object(run_record, "ROOT", Path(folder)),
            contextlib.redirect_stdout(console),
        ):
            code = self.runner.main()
            # The runner's own source copy is a file of the run folder too; it holds the checks' text, never a value that a container gave.
            texts = {path.name: path.read_text() for path in Path(folder).glob("runs/*/*") if not path.name.endswith(".py.txt")}
        return code, json.loads(texts["record.json"]), texts | {"console": console.getvalue()}

    def assert_holds_none_of(self, texts: dict[str, str], forbidden: dict[str, str]) -> None:
        found = [f"{what} in {name}" for name, text in texts.items() for what, value in forbidden.items() if value in text]
        self.assertEqual([], found)

    def test_nothing_of_a_containers_environment_reaches_the_log_the_record_or_the_console(self) -> None:
        dagster = ContainersWithAnEnvironment(self.clock)
        code, record, texts = self.host_texts(dagster)
        self.assert_holds_none_of(texts, {"the secret": dagster.secret, "an entry": HOME, "another entry": "SYNTHETIC_API_TOKEN=", "a value": "PATH=/usr/bin"})
        self.assertEqual((0, "pass"), (code, record["outcome"]), [item for item in record["observations"] if not item["passed"]])
        self.assertIn("rendered Compose configuration", dagster.reads)
        self.assertIn("configuration", dagster.reads)
        self.assertEqual([], [item["observed"] for item in record["observations"] if re.search(r"[0-9]+ characters", item["observed"])])

    def test_a_password_in_an_environment_fails_both_cases_and_is_written_nowhere(self) -> None:
        dagster = ContainersThatHoldThePassword(self.clock)
        code, record, texts = self.host_texts(dagster)
        self.assert_holds_none_of(texts, {"the password": dagster.password, "the secret": dagster.secret, "an entry": "DAGSTER_PG="})
        failed = [item["case"] for item in record["observations"] if not item["passed"]]
        self.assertEqual(1, code)
        self.assertEqual([f"environment of {name}" for name in ("dagster_code_location", "dagster_daemon", "dagster_webserver")], failed[:3])
        self.assertEqual("no password outside its file", failed[-1])

    def test_the_whole_inspect_of_the_wrong_password_case_is_searched_and_not_logged(self) -> None:
        for world in (ContainersWithAnEnvironment, ContainersThatHoldThePassword):
            with self.subTest(world=world.__name__), tempfile.TemporaryDirectory() as folder:
                scratch = Path(folder)
                (scratch / "secrets" / "postgres").mkdir(parents=True)
                (scratch / "secrets" / "postgres" / "postgres.password").write_text("synthetic-administrator")
                stack, dagster = self.stack(world)
                dagster.secrets_directory = str(scratch / "secrets")
                with self.recreated_in_place():
                    self.runner.wrong_password(stack, scratch)
                self.assertIn("whole inspect", dagster.reads)
                texts = {"log": "\n".join(stack.log), "record": json.dumps([vars(item) for item in stack.record.observations])}
                self.assert_holds_none_of(texts, {"the password": dagster.password, "the secret": dagster.secret, "an entry": HOME})
                seen = self.flags(stack, "daemon with a wrong database password")["the right password is in an output"]
                self.assertEqual(world is ContainersThatHoldThePassword, seen, "the search no longer sees the inspect")


@unittest.skipUnless(present("stack_dagster"), ABSENT)
class CheckInTheContainer(unittest.TestCase):
    def test_it_prints_yes_no_or_unreadable_and_nothing_else(self) -> None:
        check = getattr(RunnerCase.runner_module(), "ENVIRONMENT_CHECK", None)
        self.assertIsNotNone(check, "the runner has no check of the environments that runs inside the container")
        password = "synthetic-database-" + secrets.token_hex(12)
        clean = [HOME, "PATH=/usr/bin"]
        cases: dict[str, tuple[str | None, list[list[str]], str]] = {
            "clean": (password, [clean], "no"),
            "the password as a value": (password, [clean, [f"X={password}"]], "yes"),
            "a password variable": (password, [[*clean, "PGPASSWORD=other"]], "yes"),
            "a password variable in lower case": (password, [[*clean, "db_password=other"]], "yes"),
            "the password without the control": (password, [[f"X={password}"]], "yes"),
            "without the control": (password, [["PATH=/usr/bin"]], "unreadable"),
            "no process": (password, [], "unreadable"),
            "no password file": (None, [clean], "unreadable"),
            "an empty password file": ("", [clean], "unreadable"),
        }
        if os.geteuid() != 0:
            cases["an environment that cannot be read"] = (password, [clean, ["CLOSED=1"]], "unreadable")
        for name, (held, processes, word) in cases.items():
            with self.subTest(name=name), tempfile.TemporaryDirectory() as folder:
                base = Path(folder)
                if held is not None:
                    (base / "password").write_text(f"{held}\n" if held else "")
                for number, entries in enumerate(processes, start=1):
                    (base / str(number)).mkdir()
                    (base / str(number) / "environ").write_bytes("".join(f"{entry}\0" for entry in entries).encode())
                if name == "an environment that cannot be read":
                    (base / "2" / "environ").chmod(0)
                done = run_command(sys.executable, ["-I", "-c", str(check), str(base / "password"), str(base / "[0-9]*" / "environ")], timeout=30)
                self.assertEqual((0, f"{word}\n", ""), (done.returncode, done.stdout, done.stderr))


if __name__ == "__main__":
    unittest.main()

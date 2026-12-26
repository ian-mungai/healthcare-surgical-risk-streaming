"""The shell wrapper and the memory admission of the Silver reconciliation's SQL smoke (``tests/e2e/silver_reconcile_sql_smoke.py``). The smoke is Git-ignored,
so each case skips when it is not on this machine. The wrapper runs in bash and zsh with stand-ins for Docker, openssl and the project's Python, so no engine
is reached.

Failure modes covered here:

- The smoke built its image and started Spark on a Docker daemon that does not hold ``spark_silver``'s memory limit plus the host reserve, or on one whose
  ``docker info`` failed, did not end in time or printed anything but a whole number in ASCII digits.
- The program in the container printed the overall verdict before the wrapper had read back that the image tag is gone, so a run that left its tag had already
  said that it passed.
"""

from __future__ import annotations

import contextlib
import io
import os
import re
import runpy
import stat
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import process
from scripts.process import TimeoutExpired, run_command
from scripts.stack import limits as limits_module
from scripts.stack.limits import load_limits
from tests.e2e.run_record import ROOT
from tests.fast.runner_import import import_runner, present

SMOKE = "silver_reconcile_sql_smoke"
SKIPPED = "the runners are Git-ignored and not in this checkout"
VERDICT = f"{SMOKE}: "
SUFFIX = "abc123"


@unittest.skipUnless(present(SMOKE), SKIPPED)
class Wrapper(unittest.TestCase):
    def command(self) -> str:
        found = re.search(r"``(suffix=.*?)``", import_runner(SMOKE).__doc__ or "", re.DOTALL)
        self.assertIsNotNone(found, "the smoke's shell command is not in its docstring")
        return str(found[1]) if found else ""

    def run_wrapper(self, shell: str, *, admit: int = 0, checks: int = 0, left: str = "", left_exit: int = 0) -> tuple[int, list[str], str]:
        """The wrapper with stand-ins: its exit code, each Docker command and the admission in the order sent, and its output."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="smoke_wrapper_")))
        log = folder / "calls.log"
        (folder / ".venv" / "bin").mkdir(parents=True)
        stand_ins = {
            "docker": (
                f'#!/bin/sh\necho "docker $1 $2" >> "{log}"\n'
                'case "$1" in build) exit 0;; run) exit "$CHECKS_EXIT";; '
                'image) if [ "$2" = ls ]; then if [ -f "$HOME/removed" ]; then printf "%s" "$LEFT"; exit "$LEFT_EXIT"; fi; exit 0; fi; '
                ': > "$HOME/removed"; exit 0;; esac\nexit 99\n'
            ),
            "openssl": f'#!/bin/sh\nprintf "%s" "{SUFFIX}"\n',
            ".venv/bin/python": f'#!/bin/sh\necho "python $*" >> "{log}"\nexit "$ADMIT_EXIT"\n',
        }
        for name, text in stand_ins.items():
            path = folder / name
            path.write_text(text)
            path.chmod(path.stat().st_mode | stat.S_IXUSR)
        environment = {
            "PATH": f"{folder}:/usr/bin:/bin",
            "HOME": str(folder),
            "ADMIT_EXIT": str(admit),
            "CHECKS_EXIT": str(checks),
            "LEFT": left,
            "LEFT_EXIT": str(left_exit),
        }
        done = run_command(shell, ["-c", self.command()], timeout=30, cwd=folder, env=environment)
        return done.returncode, log.read_text().splitlines() if log.exists() else [], done.stdout

    def shells(self) -> list[str]:
        found = [path for path in ("/bin/bash", "/bin/zsh") if os.path.exists(path)]
        self.assertTrue(found)
        return found

    def test_a_refused_admission_builds_and_runs_nothing(self) -> None:
        for shell in self.shells():
            with self.subTest(shell=shell):
                code, calls, printed = self.run_wrapper(shell, admit=1)
                self.assertNotEqual(0, code)
                self.assertEqual(["docker image ls", f"python -m tests.e2e.{SMOKE} admit"], calls)
                self.assertNotIn(f"{VERDICT}pass", printed)

    def test_the_admission_comes_before_the_build(self) -> None:
        for shell in self.shells():
            with self.subTest(shell=shell):
                _, calls, _ = self.run_wrapper(shell)
                self.assertLess(calls.index(f"python -m tests.e2e.{SMOKE} admit"), calls.index("docker build --platform"))

    def test_the_verdict_is_printed_only_after_the_tag_read_back_and_says_pass_only_for_a_gone_tag_and_held_checks(self) -> None:
        for shell in self.shells():
            for label, options, code, verdict in (
                ("held and removed", {}, 0, "pass"),
                ("the tag stays", {"left": "abc"}, 1, "fail"),
                ("the read back fails", {"left_exit": 1}, 1, "fail"),
                ("a check failed", {"checks": 3}, 3, "fail"),
            ):
                with self.subTest(shell=shell, case=label):
                    found, calls, printed = self.run_wrapper(shell, **options)
                    lines = [line for line in printed.splitlines() if line.startswith(VERDICT)]
                    self.assertEqual((code, 1), (found, len(lines)), printed)
                    self.assertTrue(lines[0].startswith(f"{VERDICT}{verdict}"), lines)
                    self.assertEqual(lines[0], printed.splitlines()[-1])
                    self.assertEqual("docker image ls", calls[-1])


@unittest.skipUnless(present(SMOKE), SKIPPED)
class ReadmeLimit(unittest.TestCase):
    """The smoke keeps no run registry, so the README says how an operator finds what a killed command leaves: by the label that the command sets, with the
    names that the command gives."""

    def test_the_readme_names_the_recorded_exception_and_how_to_find_a_killed_command_s_leftovers(self) -> None:
        command = str(import_runner(SMOKE).__doc__)
        for part in ('--label "surgical-risk.run=$suffix"', '--name "p6-smoke-$suffix"', "TAG=surgical-risk-spark:p6-smoke-$suffix"):
            self.assertIn(part, command, "the README's limit describes these")
        paragraphs = (ROOT / "README.md").read_text().split("\n")
        (said,) = [line for line in paragraphs if "A SQL smoke command that is killed" in line]
        for part in (
            "docker ps --all --filter label=surgical-risk.run",
            "docker image ls --filter label=surgical-risk.run",
            "`p6-smoke-<suffix>`",
            "`surgical-risk-spark:p6-smoke-<suffix>`",
            "`--rm` removes a container only when it exits",
        ):
            self.assertIn(part, said)
        self.assertEqual(1, len([line for line in paragraphs if "keeps no run registry and writes no run record" in line]))


@unittest.skipUnless(present(SMOKE), SKIPPED)
class InContainer(unittest.TestCase):
    def test_the_program_prints_its_check_lines_and_no_overall_verdict(self) -> None:
        smoke: Any = import_runner(SMOKE)
        held = mock.MagicMock()
        out = io.StringIO()
        with (
            mock.patch.object(smoke, "session", lambda: held),
            mock.patch.object(smoke, "build", lambda _: None),
            mock.patch.object(smoke, "check", lambda *_: smoke.sys.stdout.write("PASS a check: as expected\n")),
            mock.patch.object(smoke, "keys", lambda *_: mock.MagicMock()),
            mock.patch.object(smoke, "flags", lambda *_: mock.MagicMock()),
            mock.patch.object(smoke, "joins", lambda *_: dict.fromkeys(("numeric_track", "waveform_track", "lab_case", "case_split"), (2, 1, 0, 0))),
            mock.patch.object(smoke, "lake", lambda *_: mock.MagicMock()),
            mock.patch.object(smoke, "split_row", lambda *_: None),
            mock.patch.object(smoke, "narrow", lambda counts: counts),
            contextlib.redirect_stdout(out),
        ):
            code = smoke.main()
        self.assertEqual(0, code)
        self.assertTrue(out.getvalue())
        self.assertEqual([], [line for line in out.getvalue().splitlines() if not line.startswith(("PASS ", "FAIL "))])


@unittest.skipUnless(present(SMOKE), SKIPPED)
class Admission(unittest.TestCase):
    def needed(self) -> int:
        limits = load_limits()
        return (limits.services["spark_silver"].memory_limit_mib + limits.host_reserve_mib) * 1024 * 1024

    def admit(self, answer: Any) -> tuple[int, list[tuple[str, list[str], float]]]:
        smoke = import_runner(SMOKE)
        asked: list[tuple[str, list[str], float]] = []

        def command(program: str, arguments: list[str], *, timeout: float, **_: Any) -> Any:
            asked.append((program, arguments, timeout))
            if isinstance(answer, BaseException):
                raise answer
            return SimpleNamespace(returncode=answer[0], stdout=answer[1], stderr="")

        with mock.patch.object(process, "run_command", command), contextlib.redirect_stdout(io.StringIO()):
            return smoke.admit(), asked

    def test_the_service_limit_plus_the_host_reserve_is_admitted_and_one_byte_less_is_not(self) -> None:
        # A reserve that differs from the service's limit, so that no other sum of the two figures gives the same number of bytes.
        today = load_limits()
        other = replace(today, host_reserve_mib=today.services["spark_silver"].memory_limit_mib + 512)
        for held in (today, other):
            needed = (held.services["spark_silver"].memory_limit_mib + held.host_reserve_mib) * 1024 * 1024
            for total, code in ((needed, 0), (needed - 1, 1)):
                with self.subTest(reserve=held.host_reserve_mib, code=code), mock.patch.object(limits_module, "load_limits", lambda held=held: held):
                    found, asked = self.admit((0, f"{total}\n"))
                    self.assertEqual(code, found)
                    self.assertEqual([("docker", ["info", "--format", "{{.MemTotal}}"])], [item[:2] for item in asked])
                    self.assertGreater(asked[0][2], 0)

    def test_the_admit_argument_of_the_module_runs_the_admission_and_nothing_else(self) -> None:
        smoke = import_runner(SMOKE)
        asked: list[list[str]] = []

        def command(_: str, arguments: list[str], **__: Any) -> Any:
            asked.append(arguments)
            return SimpleNamespace(returncode=0, stdout=f"{self.needed()}\n", stderr="")

        with (
            mock.patch.object(process, "run_command", command),
            mock.patch("sys.argv", ["smoke", "admit"]),
            contextlib.redirect_stdout(io.StringIO()),
            self.assertRaises(SystemExit) as ended,
        ):
            runpy.run_path(str(smoke.__file__), run_name="__main__")
        self.assertEqual((0, [["info", "--format", "{{.MemTotal}}"]]), (ended.exception.code, asked))

    def test_a_failed_late_or_unreadable_docker_info_refuses(self) -> None:
        for label, answer in (
            ("a failed exit", (1, str(10**15))),
            ("empty", (0, "")),
            ("words", (0, "much\n")),
            ("a sign", (0, "+99999999999999\n")),
            ("an exponent", (0, "1e15\n")),
            ("digits that are not ASCII", (0, "\u0661" * 15)),
            ("two numbers", (0, "99999999999999 1\n")),
            ("too many digits", (0, "9" * 20)),
            ("past its deadline", TimeoutExpired(["docker"], 60)),
            ("no docker", FileNotFoundError("docker")),
        ):
            with self.subTest(label):
                self.assertEqual(1, self.admit(answer)[0])


if __name__ == "__main__":
    unittest.main()

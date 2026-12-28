"""The host mode of the admission runner runs on the build and test host, from the runner folder that the deploy made, as the other native host runners do.

The runner stays untracked, so each test skips when it is not on this machine. The admission command and the memory reading are stand-ins. The runner
folder is a copy of every tracked file and of the two placed files with no Git history, with the records that the deploy and the placement write, and the
runner's own record checks read it. No SSH, Docker or host runs here.

Failure modes covered here:

- Run on the owner's computer, the runner only says that it needs a Linux host, and not how to run it on the host.
- On the host the revision is asked of Git, which exits 128 in the runner folder (it holds no Git history).
- A runner folder whose files differ from its records runs anyway: a placed runner, or any tracked file, such as the admission command that runs as root,
  is changed, missing or replaced by a link, and the record names the clean commit.
- A blocked run saves its record before its clean-up, so the record says that the clean-up is pending.
- The record, its log or the console holds a figure, a message or an error text that the command printed, or the name of a file that differs.
- A run whose every case holds saves anything but a pass, or leaves its scratch folder behind.
- A case passes on a command that exits as expected and prints another group, the other verdict or other figures, such as the third stated control, which
  passed on exit 0 with a message that said waits.
- A case passes on a reply whose first line holds the expected group and verdict while the figures are those of another group's line, or on any reply that is
  not the command's one whole line: text before or after it, or a total, margin or ending that does not follow from its own figures.
- On the host the admission command lists the running services with Docker as the SSH user, who may not reach the Docker daemon, or root writes bytecode
  into the SSH user's runner folder.
- The mode with stated figures starts to need root or the host's records.
- A wait passes while the command prints its decision and figures, or while its error output is not the one fixed wait line; in the stated mode a wait
  passes whose kept wait code is missing or wrong, or the command keeps it in the repository's own runs/local and not in the run's scratch folder. The host
  mode judges a wait by its exit, its fixed line and its kept wait code, which root keeps in the local folder of the run's scratch folder and the run
  reads through sudo.
- The placement refuses the runner because a module that it imports is not named with it, or a module that it executes is not checked against its record.
"""

from __future__ import annotations

import ast
import contextlib
import hashlib
import io
import json
import re
import shutil
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from scripts import results
from scripts.infra import runner_place
from scripts.infra.host import FixedHostError
from scripts.process import run_command
from scripts.stack.admission import EXIT_ADMITTED, EXIT_WAIT, WAIT_FILE, decide, describe
from scripts.stack.limits import load_limits
from tests.e2e import run_record
from tests.fast import docker_gate, run_minimal, run_registry
from tests.fast.runner_import import import_runner
from tests.fast.test_host_mode import tree_under_test

ROOT = Path(__file__).resolve().parents[2]
PLACED = ("tests/e2e/stack_admission.py", "tests/e2e/host_checkout.py")
COMMIT = "c" * 40
TRACKED_CHANGES = ("scripts/stack/admission.py", "scripts/stack/limits.py", "scripts/process.py", "tests/e2e/run_record.py")
BLOCKED = "blocked: a required step could not run"
PLANTED = "planted-reply-text"
REAL_FITS = "probe_fits on the real host"
REAL_EXCEEDS = "probe_exceeds on the real host"
WAIT_LINE = results.line("admission_waits_memory")


def digests(folder: Path, names: list[str]) -> dict[str, str]:
    return {name: hashlib.sha256((folder / name).read_bytes()).hexdigest() for name in names}


def replacing(old: str, new: str) -> Callable[[str], str]:
    """A change of a message: ``old`` becomes ``new``."""

    def change(message: str) -> str:
        return message.replace(old, new)

    return change


def replacing_available(figure: str) -> Callable[[str], str]:
    def change(message: str) -> str:
        return re.sub(r"available \d+ MiB", f"available {figure} MiB", message)

    return change


def replacing_all(text: str) -> Callable[[str], str]:
    def change(message: str) -> str:
        return text

    return change


def executed_modules(root: Path, start: str) -> set[str]:
    """The files of ``tests`` under ``root`` that the module ``start`` executes: itself, each module or package that it imports from ``tests`` (by ``import``
    or ``from ... import``) and theirs, and the package files on their paths."""
    found: set[str] = set()
    waiting = [start]
    while waiting:
        name = waiting.pop()
        if name in found:
            continue
        found.add(name)
        parts = Path(name).parts[:-1]
        found.update("/".join((*parts[:end], "__init__.py")) for end in range(1, len(parts) + 1))
        for node in ast.walk(ast.parse((root / name).read_text())):
            modules: list[str] = []
            if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("tests"):
                modules = [node.module, *(f"{node.module}.{alias.name}" for alias in node.names)]
            elif isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names if alias.name.startswith("tests")]
            for module in modules:
                # A module is its own file, or a package's ``__init__.py``, which runs when the package is imported.
                path = module.replace(".", "/")
                waiting.extend(candidate for candidate in (f"{path}.py", f"{path}/__init__.py") if (root / candidate).is_file())
    return found


class HostMode(unittest.TestCase):
    folder: Path
    tracked: dict[str, str]

    @classmethod
    def setUpClass(cls) -> None:
        import_runner("stack_admission")
        scratch = tempfile.TemporaryDirectory(prefix="admission_runner_folder_")
        cls.addClassCleanup(scratch.cleanup)
        cls.folder = Path(scratch.name).resolve()
        listed = run_command("git", ["ls-files", "-z"], cwd=ROOT, timeout=60, check=True).stdout
        names = [name for name in listed.split("\0") if name]
        for name in (*names, *PLACED):
            (cls.folder / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / name, cls.folder / name)
        cls.tracked = digests(cls.folder, names)
        (cls.folder / "runner_manifest.json").write_text(json.dumps({"commit": COMMIT, "files": cls.tracked}))
        (cls.folder / "placed_runners.json").write_text(json.dumps({"commit": COMMIT, "files": digests(cls.folder, list(PLACED))}))

    def setUp(self) -> None:
        self.module: ModuleType = import_runner("stack_admission")
        self.saved: list[SimpleNamespace] = []
        self.commands: list[tuple[str, list[str]]] = []
        self.git = mock.Mock(return_value=("a" * 40, "b" * 64))
        self.local: Path | None = None
        self.locals: list[str | None] = []
        self.reads: list[str] = []

    def keep_original(self, name: str) -> Path:
        """The file ``name`` of the runner folder, put back as it was after the test."""
        target = self.folder / name
        original = target.read_bytes()

        def restore() -> None:
            target.unlink(missing_ok=True)
            target.write_bytes(original)

        self.addCleanup(restore)
        return target

    def run_main(self, *arguments: str, on_host: bool, reply: Any = None, reading: Callable[[], int] = lambda: 20000) -> SimpleNamespace:
        """``main`` in the runner folder (or, with no argument, in an empty folder), and what its saved record, its log and its console hold. ``reply`` gives
        each command's exit code, standard output and error output; else each command exits 0 and prints nothing. ``reading`` gives each reading of the host's
        available memory."""
        if arguments:
            root = self.folder
            self.addCleanup(shutil.rmtree, root / "runs", True)
        else:
            scratch = tempfile.TemporaryDirectory(prefix="admission_local_")
            self.addCleanup(scratch.cleanup)
            root = Path(scratch.name)
        shutil.rmtree(root / "runs", ignore_errors=True)

        def command(program: str, args: list[str], **options: Any) -> SimpleNamespace:
            if program == "sudo" and args[:2] == ["-n", docker_gate.HOST_READERS["cat"]]:
                # The Docker step gate's one read of a host's file (``Gate.host_read``).
                [name] = args[2:]
                kept = Path(name)
                self.reads.append(name)
                return (
                    SimpleNamespace(returncode=0, stdout=kept.read_text(), stderr="") if kept.is_file() else SimpleNamespace(returncode=1, stdout="", stderr="")
                )
            self.commands.append((program, list(args)))
            named = (options.get("env") or {}).get("OPERATOR_LOCAL_FOLDER")
            if program == "sudo" and args[2].startswith("OPERATOR_LOCAL_FOLDER="):
                # sudo's own assignment, after the endpoint of the run record.
                named = args[2].removeprefix("OPERATOR_LOCAL_FOLDER=")
            self.locals.append(named)
            self.local = None if named is None else Path(named)
            code, out, err = (0, "", "") if reply is None else reply(args)
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)

        printed, errors = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(self.module, "ROOT", root),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(self.module, "run_command", command),
            mock.patch.object(self.module, "on_a_host", return_value=on_host),
            mock.patch.object(self.module, "read_meminfo_available_mib", side_effect=reading),
            mock.patch.object(self.module, "recorded_state", self.git),
            contextlib.redirect_stdout(printed),
            contextlib.redirect_stderr(errors),
        ):
            code = self.module.main(list(arguments))
        [folder] = [path for path in (root / "runs").iterdir() if path.name != "local"]
        record = json.loads((folder / "record.json").read_text())
        listed = folder / "registry.jsonl"
        registry = [json.loads(line) for line in listed.read_text().splitlines()] if listed.is_file() else []
        return SimpleNamespace(
            code=code,
            outcome=record["outcome"],
            revision=record["revision"],
            digest=record["tree_sha256"],
            cleanup=record["cleanup"],
            cases={item["case"]: item["passed"] for item in record["observations"]},
            saved="\n".join([json.dumps(record), *(path.read_text() for path in [folder / "log.txt"] if path.is_file()), printed.getvalue()]),
            errors=errors.getvalue(),
            folders=[line["name"] for line in registry if line.get("kind") == "folder"],
        )

    def assert_blocked_and_cleaned(self, saved: SimpleNamespace, line: str) -> None:
        self.assertEqual((1, BLOCKED, run_minimal.CLEAN), (saved.code, saved.outcome, saved.cleanup))
        self.assertEqual(line, saved.errors)
        self.assertEqual((self.commands, saved.folders), ([], []))

    def test_on_another_computer_the_blocked_run_prints_how_to_run_it_on_the_host(self) -> None:
        saved = self.run_main("--host", on_host=False)
        self.assert_blocked_and_cleaned(saved, self.module.NOT_ON_HOST)
        self.assertIn(f'make host-runners-place RUNNERS="{" ".join(PLACED)}"', saved.errors)
        self.assertIn("cd /opt/platform/runner/<commit> && .venv/bin/python -m tests.e2e.stack_admission --host", saved.errors)

    def test_on_the_host_the_revision_comes_from_the_checked_records_and_not_from_git(self) -> None:
        saved = self.run_main("--host", on_host=True)
        self.git.assert_not_called()
        self.assertEqual(saved.errors, "")
        self.assertEqual((saved.revision, saved.digest), (COMMIT, hashlib.sha256(json.dumps(self.tracked, sort_keys=True).encode()).hexdigest()))
        self.assertEqual(len(self.commands), 2)

    def test_a_changed_tracked_file_is_blocked_before_any_command_and_no_record_names_the_commit(self) -> None:
        for name in TRACKED_CHANGES:
            with self.subTest(name=name):
                target = self.keep_original(name)
                original = target.read_bytes()
                target.write_bytes(original + b"\n# changed on the host\n")
                saved = self.run_main("--host", on_host=True)
                self.assert_blocked_and_cleaned(saved, self.module.CHECKOUT_DIFFERS)
                self.assertEqual((saved.revision, saved.digest), ("no commit", ""))
                self.assertNotIn(name, saved.saved)
                target.write_bytes(original)

    def test_a_tracked_file_that_no_module_of_the_runner_imports_is_checked_too(self) -> None:
        self.keep_original("compose/limits.yml").write_text("host_reserve_mib: 1\n")
        self.assert_blocked_and_cleaned(self.run_main("--host", on_host=True), self.module.CHECKOUT_DIFFERS)

    def test_a_tracked_file_that_the_runner_does_not_execute_has_its_bytes_checked_and_not_its_imports(self) -> None:
        """The run walked the imports of every tracked file: over a minute for each host run, and one tracked file whose import is no placed file blocked it."""
        name = "scripts/unexecuted_example.py"
        target = self.folder / name
        self.addCleanup(target.unlink)
        target.write_text("from tests.e2e import runner_that_is_not_placed\n")
        files = {**self.tracked, name: hashlib.sha256(target.read_bytes()).hexdigest()}
        self.keep_original("runner_manifest.json").write_text(json.dumps({"commit": COMMIT, "files": files}))
        saved = self.run_main("--host", on_host=True)
        self.assertEqual((COMMIT, "", 2), (saved.revision, saved.errors, len(self.commands)))
        target.write_text("# changed on the host\n")
        self.commands.clear()
        self.assert_blocked_and_cleaned(self.run_main("--host", on_host=True), self.module.CHECKOUT_DIFFERS)

    def test_a_tracked_file_that_is_missing_or_a_link_is_blocked(self) -> None:
        target = self.keep_original("scripts/stack/admission.py")
        elsewhere = self.keep_original("scripts/stack/limits.py")
        target.unlink()
        self.assert_blocked_and_cleaned(self.run_main("--host", on_host=True), self.module.CHECKOUT_DIFFERS)
        target.symlink_to(elsewhere)
        self.assert_blocked_and_cleaned(self.run_main("--host", on_host=True), self.module.CHECKOUT_DIFFERS)

    def test_a_changed_placed_runner_is_blocked(self) -> None:
        for name in PLACED:
            with self.subTest(name=name):
                target = self.keep_original(name)
                original = target.read_bytes()
                target.write_bytes(original + b"\n# changed on the host\n")
                self.assert_blocked_and_cleaned(self.run_main("--host", on_host=True), self.module.CHECKOUT_DIFFERS)
                target.write_bytes(original)

    def test_a_runner_folder_with_no_source_manifest_is_blocked(self) -> None:
        self.keep_original("runner_manifest.json").unlink()
        self.assert_blocked_and_cleaned(self.run_main("--host", on_host=True), self.module.CHECKOUT_DIFFERS)

    def test_on_the_host_the_admission_command_runs_as_root_writes_no_bytecode_and_keeps_its_decision_in_the_scratch_folder(self) -> None:
        saved = self.run_main("--host", on_host=True)
        folder, _staging = saved.folders
        self.assertEqual(len(self.commands), 2)
        for program, arguments in self.commands:
            self.assertEqual(program, "sudo")
            # The gate's starter form (round 7): the endpoint and the run's local folder are sudo's own assignments, no ``env`` wrapper, and the program is the
            # starter's own path.
            daemon, local = f"DOCKER_HOST={run_registry.CONTEXT.endpoint()}", f"OPERATOR_LOCAL_FOLDER={Path(folder) / 'local'}"
            python = str(docker_gate.STARTERS["python"])
            self.assertEqual(arguments[:7], ["-n", daemon, local, python, "-B", "-m", "scripts.stack.admission"])
            self.assertNotIn("env", arguments)
            self.assertNotIn("--running", arguments)
            self.assertNotIn("--available-mib", arguments)

    def test_the_stated_figures_mode_needs_no_root_and_no_host_record(self) -> None:
        saved = self.run_main(on_host=False)
        self.git.assert_called_once()
        self.assertEqual((saved.revision, saved.cleanup), ("a" * 40, run_minimal.CLEAN))
        self.assertEqual({program for program, _ in self.commands}, {str(docker_gate.STARTERS["python"])})

    def admission(self, args: list[str], *, planted: str = "", change: Callable[[str], str] = str) -> tuple[int, str, str]:
        """The reply that the admission command gives when it works, from its own decision and message code on the limits file that the run wrote and the
        stated figures (in the host mode, an available figure of 20000 MiB and no running service), with ``planted`` added and ``change`` applied to what
        the run reads: an admitted group's message on the output, before its row on the error output, or a wait's kept code. A wait prints the fixed wait
        line and keeps that one code in the local folder that the run named, in both modes."""
        words = args[args.index("scripts.stack.admission") + 1 :]
        available = int(words[words.index("--available-mib") + 1]) if "--available-mib" in words else 20000
        decision = decide(load_limits(Path(words[words.index("--limits") + 1])), words[0], (), available)
        if decision.admitted:
            message = change(f"admission: {describe(decision)}{f' {planted}' if planted else ''}\n")
            return EXIT_ADMITTED, message, results.line("admission_admitted")
        if self.local is not None:
            self.local.mkdir(parents=True, exist_ok=True)
            kept = change(f"{self.module.WAIT_CODE}{f' {planted}' if planted else ''}\n")
            (self.local / WAIT_FILE).write_text(kept)
        return EXIT_WAIT, "", WAIT_LINE

    def changed_at(self, call: int, change: Callable[[str], str]) -> Callable[[list[str]], tuple[int, str, str]]:
        """The working command, whose ``call``th message (from 1) is changed by ``change``, at its same exit."""
        calls: list[list[str]] = []

        def reply(args: list[str]) -> tuple[int, str, str]:
            calls.append(args)
            return self.admission(args, change=change if len(calls) == call else str)

        return reply

    def replied_at(self, call: int, change: Callable[[tuple[int, str, str]], tuple[int, str, str]]) -> Callable[[list[str]], tuple[int, str, str]]:
        """The working command, whose ``call``th whole reply (from 1), its exit, output and error output, is changed by ``change``."""
        calls: list[list[str]] = []

        def reply(args: list[str]) -> tuple[int, str, str]:
            calls.append(args)
            answer = self.admission(args)
            return change(answer) if len(calls) == call else answer

        return reply

    def test_each_mode_keeps_each_wait_decision_in_its_own_scratch_folder(self) -> None:
        stated = self.run_main(on_host=False, reply=self.admission)
        folder, _staging = stated.folders
        self.assertEqual([str(Path(folder) / "local")] * 3, self.locals)
        self.locals.clear()
        host = self.run_main("--host", on_host=True, reply=self.admission)
        folder, _staging = host.folders
        self.assertEqual([str(Path(folder) / "local")] * 2, self.locals)
        self.assertEqual((0, "pass"), (host.code, host.outcome))

    def test_a_host_wait_passes_only_with_its_one_whole_kept_decision(self) -> None:
        for label, change in (
            ("planted text in place of the decision", lambda _: f"admission: {PLANTED}\n"),
            ("a line after the decision", lambda text: f"{text}{PLANTED}\n"),
            ("text after the decision on its line", lambda text: f"{text[:-1]} {PLANTED}\n"),
            ("another kept code", lambda _: "admission_waits_slot\n"),
            ("an indented code", lambda text: f"  {text}"),
            ("the code without its line end", lambda text: text.rstrip("\n")),
        ):
            with self.subTest(change=label):
                saved = self.run_main("--host", on_host=True, reply=self.changed_at(2, change))
                self.assertEqual((1, "fail", False, True), (saved.code, saved.outcome, saved.cases[REAL_EXCEEDS], saved.cases[REAL_FITS]))
                self.assertEqual(len(self.reads), 1)
                self.reads.clear()

    def test_a_memory_read_that_fails_after_a_correct_host_wait_still_records_the_wait_verdict(self) -> None:
        """A wait is judged by its exit, its fixed line and its kept code, so it needs no reading of the memory: the only two are those around the control."""
        waited: list[bool] = []
        readings: list[bool] = []

        def reply(args: list[str]) -> tuple[int, str, str]:
            answer = self.admission(args)
            waited.append(answer[0] == EXIT_WAIT)
            return answer

        def reading() -> int:
            readings.append(any(waited))
            if any(waited):
                raise OSError("no MemAvailable line")
            return 20000

        saved = self.run_main("--host", on_host=True, reply=reply, reading=reading)
        self.assertEqual([False, True], waited)
        self.assertEqual((0, "pass", True), (saved.code, saved.outcome, saved.cases.get(REAL_EXCEEDS)))
        self.assertEqual(1, len(self.reads))
        self.assertEqual([False, False], readings)

    def test_on_the_host_the_kept_decision_is_read_through_the_same_sudo_env(self) -> None:
        saved = self.run_main("--host", on_host=True, reply=self.admission)
        folder, _staging = saved.folders
        self.assertEqual(([str(Path(folder) / "local" / WAIT_FILE)], 0), (self.reads, saved.code))

    def test_a_host_wait_that_writes_the_runner_folder_s_local_note_fails(self) -> None:
        note = self.folder / "runs" / "local" / WAIT_FILE

        def reply(args: list[str]) -> tuple[int, str, str]:
            answer = self.admission(args)
            if answer[0] == EXIT_WAIT:
                note.parent.mkdir(parents=True, exist_ok=True)
                note.write_text("group probe_exceeds waits: the note of root in the runner folder\n")
            return answer

        saved = self.run_main("--host", on_host=True, reply=reply)
        self.assertEqual((1, "fail", False), (saved.code, saved.outcome, saved.cases["probe_exceeds on the real host"]))

    def test_a_wait_passes_only_with_no_output_and_the_one_fixed_line(self) -> None:
        changes: tuple[tuple[str, Callable[[tuple[int, str, str]], tuple[int, str, str]]], ...] = (
            ("the decision on the output", lambda reply: (reply[0], "admission: group probe_exceeds waits: reserve 1 MiB\n", reply[2])),
            ("the decision on the error output", lambda reply: (reply[0], "", "admission: group probe_exceeds waits: reserve 1 MiB\n")),
            ("no error output", lambda reply: (reply[0], "", "")),
            ("the wait line twice", lambda reply: (reply[0], "", reply[2] * 2)),
            ("exit 0", lambda reply: (0, *reply[1:])),
        )
        for host, case in ((False, "a group that exceeds the available memory"), (True, "probe_exceeds on the real host")):
            for what, change in changes:
                with self.subTest(case=case, change=what):
                    saved = self.run_main(*(("--host",) if host else ()), on_host=host, reply=self.replied_at(2, change))
                    self.assertEqual((1, "fail", False), (saved.code, saved.outcome, saved.cases[case]))

    def test_each_stated_case_needs_its_group_its_verdict_and_its_figures(self) -> None:
        cases = {1: "a group that fits", 3: "the group that exceeded the memory, on a host that has it"}
        group = {1: "probe_fits", 3: "probe_exceeds"}
        for call, case in cases.items():
            changes: tuple[tuple[str, Callable[[str], str]], ...] = (
                ("the other verdict", replacing(" admitted:", " waits:")),
                ("another group", replacing(f"group {group[call]} ", "group probe_other ")),
                ("another available figure", replacing_available("1")),
                ("no message", replacing_all("")),
            )
            for what, change in changes:
                with self.subTest(case=case, change=what):
                    saved = self.run_main(on_host=False, reply=self.changed_at(call, change))
                    self.assertEqual((1, "fail", False), (saved.code, saved.outcome, saved.cases[case]))

    def test_the_stated_wait_needs_its_one_kept_code(self) -> None:
        """A wait keeps no figure (the owner's result table), so what its case reads is the kept code."""
        for what, change in (("another kept code", replacing_all("admission_waits_slot\n")), ("no kept code", replacing_all(""))):
            with self.subTest(change=what):
                saved = self.run_main(on_host=False, reply=self.changed_at(2, change))
                case = "a group that exceeds the available memory"
                self.assertEqual((1, "fail", False), (saved.code, saved.outcome, saved.cases[case]))

    def test_each_host_case_needs_its_group_and_its_verdict(self) -> None:
        passing = self.run_main("--host", on_host=True, reply=self.admission)
        self.assertEqual((0, "pass"), (passing.code, passing.outcome))
        saved = self.run_main("--host", on_host=True, reply=self.changed_at(1, replacing("group probe_fits ", "group x ")))
        self.assertEqual((1, "fail", False), (saved.code, saved.outcome, saved.cases["probe_fits on the real host"]))

    def test_each_case_needs_its_group_verdict_and_figures_in_one_whole_reply_line(self) -> None:
        def split(message: str) -> str:
            """The expected group and verdict alone on a first line, then the same figures on a line of another group."""
            start = message.index(": reserve ") + 2
            return f"{message[:start]}\n{re.sub(r'group probe_[a-z]+ ', 'group probe_other ', message[:start])}{message[start:]}"

        def total(message: str) -> str:
            return re.sub(r"\([0-9]+ MiB needed in all", "(1 MiB needed in all", message)

        def margin(message: str) -> str:
            return re.sub(r"[0-9]+ MiB (spare|short)\)", r"1 MiB \1)", message)

        def ending(message: str) -> str:
            return message.replace(" MiB spare)", " MiB over)").replace(" MiB short)", " MiB spare)").replace(" MiB over)", " MiB short)")

        changes: tuple[tuple[str, Callable[[str], str]], ...] = (
            ("the group and the figures on two lines", split),
            ("a line before it", lambda message: f"admission: group probe_other waits: \n{message}"),
            ("a line after it", lambda message: f"{message}admission: group probe_other waits: \n"),
            ("text after it on its line", lambda message: message.replace("\n", " and more\n")),
            ("a total that its figures do not give", total),
            ("a margin that its figures do not give", margin),
            ("the other ending", ending),
        )
        cases: tuple[tuple[bool, int, str], ...] = (
            (False, 1, "a group that fits"),
            (False, 3, "the group that exceeded the memory, on a host that has it"),
            (True, 1, "probe_fits on the real host"),
        )
        for host, call, case in cases:
            for what, change in changes:
                with self.subTest(case=case, change=what):
                    arguments = ("--host",) if host else ()
                    saved = self.run_main(*arguments, on_host=host, reply=self.changed_at(call, change))
                    self.assertEqual((1, "fail", False), (saved.code, saved.outcome, saved.cases[case]))

    def test_each_case_needs_an_empty_error_output_beside_its_one_whole_reply_line(self) -> None:
        """A valid line on the output and a contradictory line on the error output (a refusal) is no pass, in the stated and in the host mode."""

        def refused_at(call: int) -> Callable[[list[str]], tuple[int, str, str]]:
            calls: list[list[str]] = []

            def reply(args: list[str]) -> tuple[int, str, str]:
                calls.append(args)
                code, out, err = self.admission(args)
                return code, out, "admission: refused\n" if len(calls) == call else err

            return reply

        cases: tuple[tuple[bool, int, str], ...] = (
            (False, 1, "a group that fits"),
            (False, 2, "a group that exceeds the available memory"),
            (False, 3, "the group that exceeded the memory, on a host that has it"),
            (True, 1, "probe_fits on the real host"),
            (True, 2, "probe_exceeds on the real host"),
        )
        for host, call, case in cases:
            with self.subTest(case=case):
                arguments = ("--host",) if host else ()
                saved = self.run_main(*arguments, on_host=host, reply=refused_at(call))
                self.assertEqual((1, "fail", False), (saved.code, saved.outcome, saved.cases[case]))

    def test_a_run_whose_cases_hold_passes_and_removes_its_scratch_folder(self) -> None:
        saved = self.run_main(on_host=False, reply=self.admission)
        self.assertEqual((0, "pass", run_minimal.CLEAN), (saved.code, saved.outcome, saved.cleanup))
        named = ("a group that fits", "a group that exceeds the available memory", "the group that exceeded the memory, on a host that has it")
        self.assertEqual([True, True, True], [saved.cases.get(case) for case in named])
        # The scratch folder and the staging folder that its removal moved it into (``run_registry.STAGING``), both removed.
        folder, staging = saved.folders
        self.assertEqual(Path(folder).parent / f"{run_registry.STAGING}{Path(folder).name.rsplit('_', 1)[-1]}", Path(staging))
        self.assertEqual([False, False], [Path(name).exists() for name in (folder, staging)])

    def test_nothing_that_the_command_prints_and_no_figure_of_it_is_saved(self) -> None:
        passed = self.run_main(on_host=False, reply=self.admission)
        planted = self.run_main(on_host=False, reply=lambda args: self.admission(args, planted=PLANTED))
        self.assertEqual(("pass", "fail"), (passed.outcome, planted.outcome))
        available = str(self.module.STATED_AVAILABLE_FITS_MIB)
        for value in (PLANTED, available, str(self.module.EXCEEDS_MIB), "MiB short"):
            with self.subTest(value=value):
                self.assertNotIn(value, passed.saved + planted.saved + planted.errors)

        def broken(args: list[str]) -> tuple[int, str, str]:
            return 1, f"{PLANTED} out", f"{PLANTED} error"

        failed = self.run_main(on_host=False, reply=broken)
        self.assertEqual((1, "fail"), (failed.code, failed.outcome))
        self.assertNotIn(PLANTED, failed.saved + failed.errors)

    def test_no_record_of_the_runner_can_hold_a_value(self) -> None:
        self.assertEqual([], run_minimal.source_problems((ROOT / PLACED[0]).read_text()))

    def test_the_placement_takes_the_two_named_files_and_refuses_the_runner_alone(self) -> None:
        """The commit that the placement reads is the one under test: in a commit hook the tree that is about to be committed, which HEAD does not hold yet."""
        texts, tree = {name: (ROOT / name).read_text() for name in PLACED}, tree_under_test()
        with contextlib.redirect_stdout(io.StringIO()):
            runner_place.check_imports(texts, tree, ROOT)
            with self.assertRaises(FixedHostError):
                runner_place.check_imports({PLACED[0]: texts[PLACED[0]]}, tree, ROOT)

    def test_every_module_of_tests_that_the_runner_executes_is_checked_against_its_record(self) -> None:
        found = executed_modules(ROOT, PLACED[0])
        self.assertEqual(found, set(self.module.RUNNER_FILES), "the runner's file list names exactly the modules of tests that it executes")

    def test_the_walk_follows_every_import_form_of_a_module_of_tests(self) -> None:
        """Fix round 2, Low: a plain ``import tests...`` (also with an alias) is followed as a ``from`` import is."""
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="admission_walk_")))
        sources = {
            "tests/__init__.py": "",
            "tests/e2e/__init__.py": "",
            "tests/e2e/runner.py": "import tests.fast.plain\nimport tests.fast.aliased as other\nfrom tests.fast import named\nimport json\n",
            "tests/fast/__init__.py": "",
            "tests/fast/plain.py": "",
            "tests/fast/aliased.py": "import tests.fast.deeper\n",
            "tests/fast/deeper.py": "",
            "tests/fast/named.py": "",
            "tests/fast/unused.py": "",
        }
        for name, source in sources.items():
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_text(source)
        self.assertEqual(set(sources) - {"tests/fast/unused.py"}, executed_modules(root, "tests/e2e/runner.py"))

    def test_the_walk_follows_a_plain_import_of_a_package_to_its_init_and_what_that_imports(self) -> None:
        """Round 2 recheck, Low: ``import tests.fast.synthetic_package as package`` executes the package's ``__init__.py`` and each module that it imports."""
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="admission_walk_")))
        sources = {
            "tests/__init__.py": "",
            "tests/e2e/__init__.py": "",
            "tests/fast/__init__.py": "",
            "tests/e2e/runner.py": "import tests.fast.synthetic_package as package\n",
            "tests/fast/synthetic_package/__init__.py": "import tests.fast.synthetic_dependency\n",
            "tests/fast/synthetic_dependency.py": "",
        }
        for name, source in sources.items():
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_text(source)
        self.assertEqual(set(sources), executed_modules(root, "tests/e2e/runner.py"))


if __name__ == "__main__":
    unittest.main()

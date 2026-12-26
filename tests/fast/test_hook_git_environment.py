"""The test commands that a Git hook starts cannot change the config that every checkout of the repository reads, and they check the files that the hook's
commit holds.

In a linked worktree, Git gives a hook ``GIT_DIR``, the worktree's own folder under the shared Git folder. A ``git init`` that inherits it, also one that names
another folder, writes ``core.bare = true`` into the shared config, and the main checkout loses its work tree. A ``GIT_DIR`` that ends in ``/.git`` writes
``false`` there, so a decoy of that form shows nothing. Each hook case here makes a temporary repository with a linked worktree, starts a test command in a
real commit hook of the worktree and compares the whole shared config. The tests that the command runs are a probe that calls Git without an environment of
its own, as a new test could by mistake.

In a partial commit (``git commit --only``) the hook's ``GIT_INDEX_FILE`` names a temporary index that holds what the commit holds. The default index holds
something else: every other staged file, and not always every committed one. So the test package keeps that variable for the checks that list the project's
files, and each Git command for a scratch repository gets an environment without any Git variable.

Failure modes covered here:

- A test runs ``git init``, for a named folder or for its own, with the hook's environment, and the shared config changes.
- The same with ``GIT_WORK_TREE`` set too.
- A ``git config`` that inherits ``GIT_DIR`` writes its key to the shared config.
- The hook's test command, read from ``.pre-commit-config.yaml``, is protected and the form that names modules, which the push gate runs, is not.
- The test package keeps a variable that the installed Git ties to one repository, or drops the hook's index or a Git variable that names no repository.
- In a partial commit a check of the staged files reads the default index: a file that the commit holds is not checked, or a file that stays staged and is not
  committed blocks the commit.
- A check that lists the project's files with a cleaned environment reads the default index, or a listing of a scratch repository reads the hook's index.
- A scratch repository that a test makes through a shared helper writes the hook's index, so the commit holds another tree.
- A test module that is loaded as a top-level module, which never imports the test package, changes the shared config through a shared helper.
- A test launches Git itself and names no environment, or gives it the caller's: it inherits the hook's index, and without the test package every variable.
- The hook sets no ``GIT_DIR`` or the probe runs no Git command, so an unchanged config proves nothing.
"""

from __future__ import annotations

import ast
import json
import os
import shlex
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

from scripts.process import CompletedProcess, run_command
from tests.fast import test_first_party_imports, test_ubuntu_build
from tests.fast.git_fixture import ROOT, TIMEOUT_SECONDS, TemporaryRepository, clean_git_env, git_in
from tests.slow import test_runner_host_records

HOOK_PYTHON = ".venv/bin/python"
PROBE_MODULE = "tests.fast.test_probe"
PROBE = """import os
import unittest
from pathlib import Path

from scripts.process import run_command


class ProbeTest(unittest.TestCase):
    def test_git_commands_for_another_folder(self) -> None:
        other = Path(os.environ["PROBE_FOLDER"])
        for arguments in (["init", "--quiet", str(other / "named")], ["init", "--quiet"], ["config", "probe.key", "value"]):
            run_command("git", arguments, cwd=other, timeout=60, check=True)
"""


def hook_test_command() -> list[str]:
    """The arguments that the hooks' test entry gives to the project's Python. Hosted CI runs that entry; a commit hook is the harder place for it."""
    config = yaml.safe_load((ROOT / ".pre-commit-config.yaml").read_text(encoding="utf-8"))
    (entry,) = [hook["entry"] for repository in config["repos"] for hook in repository["hooks"] if hook["id"] == "fast-tests"]
    program, *arguments = shlex.split(entry)
    if program != HOOK_PYTHON:
        raise AssertionError(f"the fast-tests hook no longer starts {HOOK_PYTHON}: {entry}")
    return arguments


class LinkedWorktreeHook(TemporaryRepository):
    """A temporary repository that holds ``files`` and has a linked worktree, whose commit hook runs one test command."""

    def make_worktree(self, files: dict[str, str]) -> None:
        for name, text in files.items():
            path = self.repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
        self.git("add", "--", *files)
        self.git("commit", "--quiet", "-m", "chore: add the probe")
        self.linked = self.repo.parent / "linked"
        self.git("worktree", "add", "--quiet", "-b", "fix/probe", str(self.linked))
        self.other = self.repo.parent / "probe_folder"
        self.other.mkdir()

    def run_hook(self, arguments: list[str], commit: list[str], export: str = "") -> CompletedProcess[str]:
        """Run ``git commit`` with ``commit`` in the linked worktree, whose hook runs the project's Python with ``arguments``. Git gave the hook the worktree's
        Git folder, and the shared config is the same afterwards."""
        hook = self.repo / ".git" / "hooks" / "pre-commit"
        command = shlex.join([sys.executable, *arguments])
        hook.write_text(f'#!/bin/sh\nprintf %s "$GIT_DIR" > "$PROBE_FOLDER/hook_git_dir"\n{export}\nexec {command}\n', encoding="utf-8")
        hook.chmod(0o755)
        shared = self.repo / ".git" / "config"
        before = shared.read_text(encoding="utf-8")
        env = {**self.env, "PROBE_FOLDER": str(self.other), "PYTHONDONTWRITEBYTECODE": "1"}
        result = run_command("git", ["commit", "--quiet", *commit], cwd=self.linked, env=env, timeout=TIMEOUT_SECONDS)
        given = Path((self.other / "hook_git_dir").read_text(encoding="utf-8"))
        self.assertEqual((self.repo / ".git" / "worktrees" / "linked").resolve(), given.resolve(), "Git gave the hook the worktree's Git folder")
        self.assertEqual(before, shared.read_text(encoding="utf-8"), "the shared config is the same after the hook")
        return result


def tracked_source(name: str) -> str:
    return (ROOT / name).read_text(encoding="utf-8")


PACKAGES = ("tests/__init__.py", "tests/fast/__init__.py")


class HookTestRunTest(LinkedWorktreeHook):
    def setUp(self) -> None:
        super().setUp()
        self.make_worktree({**{name: tracked_source(name) for name in PACKAGES}, "tests/fast/test_probe.py": PROBE})

    def commit_through_hook(self, arguments: list[str], export: str = "") -> None:
        result = self.run_hook(arguments, ["--allow-empty", "-m", "chore: x"], export)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertRegex(result.stderr, "Ran 1 test|1 of 1 tests ran")
        self.assertTrue((self.other / "named" / ".git").is_dir(), "the named folder became a repository of its own")
        self.assertEqual("value", git_in(self.other, "config", "--local", "probe.key").stdout.strip())

    def test_the_commit_hooks_test_command_leaves_the_shared_config_unchanged(self) -> None:
        self.commit_through_hook(hook_test_command())

    def test_the_commit_hooks_test_command_with_a_work_tree_variable_leaves_the_shared_config_unchanged(self) -> None:
        self.commit_through_hook(hook_test_command(), export=f"export GIT_WORK_TREE={shlex.quote(str(self.linked))}")

    def test_a_command_that_names_its_test_modules_leaves_the_shared_config_unchanged(self) -> None:
        self.commit_through_hook(["-m", "unittest", PROBE_MODULE])


# A test that makes its scratch repositories through the shared helpers. ``{source}`` is the name that it imports the helpers by.
HELPER_PROBE = """import os
import unittest
from pathlib import Path

from {source} import TemporaryRepository, git_in


class ProbeTest(TemporaryRepository):
    def test_scratch_repositories_through_the_shared_helpers(self) -> None:
        self.assertIn("GIT_INDEX_FILE", os.environ, "the run still names the hook's index")
        self.assertEqual({tied}, "GIT_DIR" in os.environ, "only the test package drops the hook's Git folder")
        named = Path(os.environ["PROBE_FOLDER"]) / "named"
        git_in(named.parent, "init", "--quiet", str(named))
        git_in(named, "config", "probe.key", "value")
        (named / "scratch.txt").write_text("x\\n")
        git_in(named, "add", "--", "scratch.txt")
        (self.repo / "mine.txt").write_text("x\\n")
        self.git("add", "--", "mine.txt")
        self.other_repository()
        self.assertEqual(["scratch.txt"], git_in(named, "ls-files").stdout.split())
        self.assertEqual(["mine.txt"], self.git("ls-files").stdout.split())
"""
SCANNED = "app/checked.py"
UNRELATED = "app/unrelated.py"
PLAIN_PARSER = "import argparse\n\nargparse.ArgumentParser()\n"
# The one check of ``test_quiet_parsers.py`` that the partial commits need, as the only test of its module: the hook's command runs a whole group.
QUIET_CHECK = """import unittest

from tests.fast import quiet_parsers


class OneCheckTest(unittest.TestCase):
    test_it = quiet_parsers.QuietParserTests.test_no_plain_argument_parser_outside_the_quiet_parsers_module
"""


class PartialCommitTest(LinkedWorktreeHook):
    """``git commit --only`` in a linked worktree, whose made-up hook runs the quick group's command on a group of one test. The project's
    own commit hook runs no test; the push gate and any test started from a hook meet the same Git variables."""

    def setUp(self) -> None:
        super().setUp()
        files = {name: tracked_source(name) for name in (*PACKAGES, "tests/fast/git_fixture.py")}
        files["tests/fast/quiet_parsers.py"] = tracked_source("tests/fast/test_quiet_parsers.py")
        self.make_worktree({**files, "tests/fast/test_one_check.py": QUIET_CHECK, "README.md": "one\n", SCANNED: "VALUE = 1\n"})

    def stage(self, name: str, text: str) -> None:
        (self.linked / name).parent.mkdir(parents=True, exist_ok=True)
        (self.linked / name).write_text(text, encoding="utf-8")
        git_in(self.linked, "add", "--", name)

    def committed_and_staged(self) -> tuple[list[str], list[str]]:
        committed = git_in(self.linked, "diff", "--name-only", "HEAD~1", "HEAD").stdout.split()
        return committed, git_in(self.linked, "diff", "--cached", "--name-only").stdout.split()

    def test_a_file_that_the_commit_holds_is_checked_though_the_default_index_lacks_it(self) -> None:
        (self.linked / SCANNED).write_text(PLAIN_PARSER, encoding="utf-8")
        git_in(self.linked, "rm", "--cached", "--quiet", "--", SCANNED)
        head = git_in(self.linked, "rev-parse", "HEAD").stdout
        result = self.run_hook(hook_test_command(), ["--only", "-m", "fix: x", "--", SCANNED])
        self.assertIn("1 of 1 tests ran", result.stderr)
        self.assertIn(SCANNED, result.stderr)
        self.assertNotEqual(0, result.returncode, result.stderr)
        self.assertEqual(head, git_in(self.linked, "rev-parse", "HEAD").stdout, "nothing was committed")

    def test_a_staged_file_that_the_commit_leaves_out_does_not_block_it(self) -> None:
        self.stage(UNRELATED, PLAIN_PARSER)
        (self.linked / "README.md").write_text("two\n", encoding="utf-8")
        result = self.run_hook(hook_test_command(), ["--only", "-m", "docs: x", "--", "README.md"])
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertIn("1 of 1 tests ran", result.stderr)
        self.assertEqual((["README.md"], [UNRELATED]), self.committed_and_staged())

    def probe_a_partial_commit(self, source: str, tied: bool, command: list[str]) -> None:
        probe = self.linked / "tests" / "fast" / "test_probe.py"
        probe.write_text(HELPER_PROBE.format(source=source, tied=tied), encoding="utf-8")
        self.stage(UNRELATED, "VALUE = 2\n")
        (self.linked / "README.md").write_text("two\n", encoding="utf-8")
        result = self.run_hook(command, ["--only", "-m", "docs: x", "--", "README.md"])
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertRegex(result.stderr, "Ran 1 test|2 of 2 tests ran")
        self.assertEqual("value", git_in(self.other / "named", "config", "--local", "probe.key").stdout.strip())
        self.assertEqual((["README.md"], [UNRELATED]), self.committed_and_staged(), "no scratch command wrote the hook's index or the default index")

    def test_scratch_repositories_of_the_shared_helpers_leave_the_hooks_index_unchanged(self) -> None:
        self.probe_a_partial_commit("tests.fast.git_fixture", False, hook_test_command())

    def test_the_shared_helpers_protect_a_test_module_that_never_imports_the_test_package(self) -> None:
        self.probe_a_partial_commit("git_fixture", True, ["-m", "unittest", "discover", "--start-directory", "tests/fast", "--pattern", "test_probe.py"])


class TestPackageEnvironmentTest(unittest.TestCase):
    def test_importing_the_tests_drops_each_variable_that_ties_git_to_one_repository_and_keeps_the_index_and_the_others(self) -> None:
        tied = git_in(ROOT, "rev-parse", "--local-env-vars").stdout.split()
        self.assertIn("GIT_DIR", tied)
        self.assertIn("GIT_INDEX_FILE", tied)
        kept = {"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", "GIT_AUTHOR_NAME": "Fixture", "GIT_INDEX_FILE": "set"}
        env = {**clean_git_env(), **{name: "set" for name in tied}, **kept}
        program = "import json, os, tests; print(json.dumps(sorted(name for name in os.environ if name.startswith('GIT_'))))"
        result = run_command(sys.executable, ["-c", program], cwd=ROOT, env=env, timeout=TIMEOUT_SECONDS, check=True)
        self.assertEqual(sorted(kept), json.loads(result.stdout))


# An ignored file that every set-up checkout has, and the empty blob: an index entry for it is listed as tracked only by a reader of that index.
IGNORED_FILE = ".venv/pyvenv.cfg"
EMPTY_BLOB = "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"


class ProjectIndexReadersTest(unittest.TestCase):
    """The checks that list the project's files read the index that the caller names, as a commit hook does."""

    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="named_index_")))

    def test_a_listing_of_the_projects_tracked_files_reads_the_named_index(self) -> None:
        with mock.patch.dict(os.environ, {"GIT_INDEX_FILE": str(self.folder / "absent_index")}):
            self.assertEqual(set(), test_first_party_imports.tracked_python(ROOT))
            self.assertEqual([], test_runner_host_records.tracked_files())

    def test_the_scan_of_the_repositorys_files_reads_the_named_index(self) -> None:
        index = str(self.folder / "index")
        entry = ["update-index", "--add", "--cacheinfo", f"100644,{EMPTY_BLOB},{IGNORED_FILE}"]
        run_command("git", entry, cwd=ROOT, env={**clean_git_env(), "GIT_INDEX_FILE": index}, timeout=TIMEOUT_SECONDS, check=True)
        with mock.patch.dict(os.environ, {"GIT_INDEX_FILE": index}):
            self.assertIn(IGNORED_FILE, test_ubuntu_build.scanned_files(ROOT))

    def test_a_listing_of_a_scratch_repository_does_not_read_the_named_index(self) -> None:
        (self.folder / "kept.py").write_text("name = 1\n", encoding="utf-8")
        git_in(self.folder, "init", "--quiet")
        git_in(self.folder, "add", "--", "kept.py")
        with mock.patch.dict(os.environ, {"GIT_INDEX_FILE": str(self.folder / "absent_index")}):
            self.assertEqual({self.folder / "kept.py"}, test_first_party_imports.tracked_python(self.folder))
            self.assertIn("kept.py", test_ubuntu_build.scanned_files(self.folder))


def reads_the_checkout(arguments: ast.expr) -> bool:
    """Whether the arguments are written as a read of this checkout, which has to see the caller's index: ``ls-files``, ``archive`` or ``-C str(ROOT)``."""
    if not isinstance(arguments, ast.List) or not arguments.elts:
        return False
    first = [ast.unparse(item) for item in arguments.elts[:2]]
    return first[0] in ("'ls-files'", "'archive'") or first == ["'-C'", "str(ROOT)"]


def git_launches_without_an_environment(source: str) -> list[int]:
    """Lines where a test starts Git itself with no environment of its own: none, ``None`` or one built from ``os.environ`` in the call."""
    lines = []
    for node in ast.walk(ast.parse(source)):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "run_command" and len(node.args) >= 2):
            continue
        if not (isinstance(node.args[0], ast.Constant) and node.args[0].value == "git") or reads_the_checkout(node.args[1]):
            continue
        env = next((ast.unparse(item.value) for item in node.keywords if item.arg == "env"), "None")
        if env == "None" or "os.environ" in env:
            lines.append(node.lineno)
    return sorted(lines)


class DirectGitLaunchTest(unittest.TestCase):
    def test_every_git_command_that_a_test_starts_itself_names_its_environment(self) -> None:
        listed = run_command("git", ["ls-files", "-z", "--", "tests"], cwd=ROOT, timeout=TIMEOUT_SECONDS, check=True).stdout
        names = [name for name in listed.split("\0") if name.endswith(".py") and (ROOT / name).is_file()]
        self.assertIn("tests/fast/git_fixture.py", names)
        found = {name: git_launches_without_an_environment(tracked_source(name)) for name in names}
        self.assertEqual({}, {name: lines for name, lines in found.items() if lines})

    def test_the_scan_finds_each_form_that_it_is_written_for(self) -> None:
        refused = (
            "run_command('git', ['init'], cwd=other, timeout=60)",
            "run_command('git', ['config', '--global', 'core.hooksPath'], timeout=60)",
            "run_command('git', arguments, cwd=other, timeout=60)",
            "run_command('git', ['add', '--all'], env=None, timeout=60)",
            "run_command('git', ['init'], env=dict(os.environ), timeout=60)",
            "run_command('git', ['-C', str(folder), 'init'], timeout=60)",
        )
        allowed = (
            "run_command('git', ['init'], env=self.env, timeout=60)",
            "run_command('git', ['ls-files', '-z'], cwd=ROOT, timeout=60)",
            "run_command('git', ['-C', str(ROOT), *arguments], timeout=60)",
            "run_command(sys.executable, ['-c', program], timeout=60)",
            "fixture.must('git', 'init')",
        )
        for call in refused:
            with self.subTest(call=call):
                self.assertEqual([1], git_launches_without_an_environment(call))
        for call in allowed:
            with self.subTest(call=call):
                self.assertEqual([], git_launches_without_an_environment(call))


if __name__ == "__main__":
    unittest.main()

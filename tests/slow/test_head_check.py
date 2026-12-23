"""The head check to run before a commit and a push, in temporary repositories with a local bare remote.

A commit on an old base runs old hooks, and a commit on the wrong head reaches the wrong branch. Failure modes covered here:

- A commit or push passes on ``main`` or ``master``, or on a detached head.
- A rebase, a merge or a cherry-pick in progress passes.
- A branch behind the remote's ``main`` passes, or the check compares with a ``main`` it did not fetch.
- A remote that cannot be fetched passes, so the check names no problem and a stale ``main`` is trusted.
- A branch ahead of ``main``, or a linked worktree on a branch that contains ``main``, is refused.
- A Git environment variable that a hook inherits points the check at another repository.
"""

from __future__ import annotations

import sys
from pathlib import Path

from scripts.process import CompletedProcess, run_command
from tests.fast.git_fixture import TIMEOUT_SECONDS, TemporaryRepository


class HeadRepository(TemporaryRepository):
    def setUp(self) -> None:
        super().setUp()
        self.origin = self.repo.parent / "origin.git"
        self.run_git(self.repo.parent, "init", "--quiet", "--bare", "--initial-branch", "main", str(self.origin))
        (self.repo / "file.txt").write_text("one\n")
        self.git("add", "file.txt")
        self.git("commit", "--quiet", "-m", "chore: start")
        self.git("remote", "add", "origin", str(self.origin))
        self.git("push", "--quiet", "origin", "main")
        self.git("switch", "--quiet", "-c", "fix/x")

    def run_git(self, folder: Path, *args: str) -> CompletedProcess[str]:
        return run_command("git", args, cwd=folder, env=self.env, timeout=TIMEOUT_SECONDS, check=True)

    def head(self, folder: Path | None = None, extra_env: dict[str, str] | None = None) -> CompletedProcess[str]:
        env = {**self.env, **(extra_env or {})}
        return run_command(sys.executable, ["-m", "scripts.quality.worktree", "head"], cwd=folder or self.repo, env=env, timeout=TIMEOUT_SECONDS)

    def advance_origin(self) -> None:
        other = self.repo.parent / "other"
        self.run_git(self.repo.parent, "clone", "--quiet", str(self.origin), str(other))
        (other / "file.txt").write_text("two\n")
        self.run_git(other, "commit", "--quiet", "-am", "chore: advance main")
        self.run_git(other, "push", "--quiet", "origin", "main")


class HeadTest(HeadRepository):
    def test_a_named_branch_that_contains_the_remote_main_passes(self) -> None:
        result = self.head()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("verified   fix/x is a named branch that contains the current origin/main", result.stdout)

    def test_a_branch_ahead_of_main_passes(self) -> None:
        (self.repo / "file.txt").write_text("three\n")
        self.git("commit", "--quiet", "-am", "feat: ahead")
        self.assertEqual(0, self.head().returncode)

    def test_main_is_refused(self) -> None:
        self.git("switch", "--quiet", "main")
        result = self.head()
        self.assertEqual(1, result.returncode)
        self.assertIn("the head is on main", result.stderr)

    def test_master_is_refused(self) -> None:
        self.git("switch", "--quiet", "-c", "master")
        result = self.head()
        self.assertEqual(1, result.returncode)
        self.assertIn("the head is on master", result.stderr)

    def test_a_detached_head_is_refused(self) -> None:
        self.git("switch", "--quiet", "--detach")
        result = self.head()
        self.assertEqual(1, result.returncode)
        self.assertIn("the head is detached", result.stderr)

    def test_a_rebase_a_merge_and_a_cherry_pick_in_progress_are_refused(self) -> None:
        for marker, name in (("rebase-merge", "rebase"), ("rebase-apply", "rebase"), ("MERGE_HEAD", "merge"), ("CHERRY_PICK_HEAD", "cherry-pick")):
            with self.subTest(marker=marker):
                path = self.repo / ".git" / marker
                if marker.startswith("rebase"):
                    path.mkdir()
                else:
                    path.write_text("0" * 40 + "\n")
                result = self.head()
                self.assertEqual(1, result.returncode)
                self.assertIn(f"a {name} in progress", result.stderr)
                if path.is_dir():
                    path.rmdir()
                else:
                    path.unlink()

    def test_a_branch_behind_the_remote_main_is_refused(self) -> None:
        self.advance_origin()
        result = self.head()
        self.assertEqual(1, result.returncode)
        self.assertIn("1 commits behind origin/main", result.stderr)
        self.assertIn("rebase it onto origin/main", result.stderr)

    def test_a_remote_that_cannot_be_fetched_is_named(self) -> None:
        self.git("remote", "set-url", "origin", str(self.repo.parent / "no_such_remote.git"))
        result = self.head()
        self.assertEqual(1, result.returncode)
        self.assertIn("git fetch origin main failed", result.stderr)

    def test_a_repository_without_a_remote_is_named(self) -> None:
        self.git("remote", "remove", "origin")
        result = self.head()
        self.assertEqual(1, result.returncode)
        self.assertIn("git fetch origin main failed", result.stderr)

    def test_a_linked_worktree_on_a_branch_that_contains_main_passes(self) -> None:
        tree = self.repo / ".worktrees" / "fix-y"
        self.git("worktree", "add", "--quiet", "-b", "fix/y", str(tree))
        result = self.head(tree)
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("fix/y", result.stdout)

    def test_a_git_directory_from_the_callers_environment_does_not_redirect_the_check(self) -> None:
        self.git("switch", "--quiet", "main")
        elsewhere = self.other_repository()
        result = self.head(extra_env={"GIT_DIR": str(elsewhere)})
        self.assertEqual(1, result.returncode)
        self.assertIn("the head is on main", result.stderr)


if __name__ == "__main__":
    import unittest

    unittest.main()

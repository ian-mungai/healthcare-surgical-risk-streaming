"""The repository checks through their command-line entry, in a temporary Git repository.

Each case runs ``python -m scripts.quality.repo_checks`` the way a hook or CI runs it. Failure modes covered here, none of
which the planted-fault run in ``tests/e2e/commit_guards.py`` reaches cheaply:

- A path that Git quotes in its default listing (a non-ASCII name or a control character) is skipped by the privacy scan.
- A path with a carriage return is read as another name, so the privacy scan skips it, or the report of a finding breaks its own line.
- The ``Generated-with`` trailer is accepted in the commit-msg entry or in the commit-range entry that CI uses.
- A factual tool mention in the same trailer form is refused (too wide a rule).
"""

from __future__ import annotations

import unittest

from scripts.process import CompletedProcess
from tests.fast.git_fixture import TemporaryRepository

EMAIL = "person@" + "mail.io"
CREDIT = "assistant credit in commit message"
QUOTED_NAMES = ["café.txt", "tab\tname.txt"]
CARRIAGE_NAME = "carriage\rreturn.txt"
ACCOUNT_LINE = "role: arn:aws:iam::" + "1" * 12 + ":role/example\n"


class PrivacyScanPathTest(TemporaryRepository):
    def test_a_path_that_git_quotes_is_scanned(self) -> None:
        for name in QUOTED_NAMES:
            (self.repo / f"tracked_{name}").write_text(f"contact: {EMAIL}\n")
            (self.repo / f"untracked_{name}").write_text(f"contact: {EMAIL}\n")
            self.git("add", "--", f"tracked_{name}")
        result = self.check("privacy-scan", "--all")
        self.assertEqual(1, result.returncode, result.stderr)
        for name in QUOTED_NAMES:
            for prefix in ("tracked_", "untracked_"):
                with self.subTest(path=f"{prefix}{name}"):
                    self.assertIn(f"{prefix}{name}:1: email address", result.stderr)

    def test_clean_quoted_paths_pass(self) -> None:
        for name in QUOTED_NAMES:
            (self.repo / name).write_text("contact: person@example.com\n")
        self.git("add", "--all")
        result = self.check("privacy-scan", "--all")
        self.assertEqual(0, result.returncode, result.stderr)


class CarriageReturnPathTest(TemporaryRepository):
    def test_a_file_whose_name_holds_a_carriage_return_is_scanned_under_its_own_name(self) -> None:
        (self.repo / f"untracked_{CARRIAGE_NAME}").write_text(ACCOUNT_LINE)
        (self.repo / f"tracked_{CARRIAGE_NAME}").write_text(ACCOUNT_LINE)
        self.git("add", "--", f"tracked_{CARRIAGE_NAME}")
        result = self.check("privacy-scan", "--all")
        self.assertEqual(1, result.returncode, result.stderr)
        for prefix in ("tracked_", "untracked_"):
            with self.subTest(prefix=prefix):
                self.assertIn(f"{prefix}carriage\\rreturn.txt:1: AWS account ID", result.stderr)
        self.assertNotIn("\r", result.stderr)

    def test_a_file_whose_name_holds_a_line_feed_is_reported_on_one_line(self) -> None:
        (self.repo / "line\nfeed.txt").write_text(ACCOUNT_LINE)
        result = self.check("privacy-scan", "--all")
        self.assertEqual(1, result.returncode, result.stderr)
        self.assertIn("line\\nfeed.txt:1: AWS account ID", result.stderr)

    def test_a_file_that_cannot_be_read_as_text_is_listed_under_its_name_on_one_line(self) -> None:
        (self.repo / "binary\rname\nfile.bin").write_bytes(b"\0\1\2")
        (self.repo / "latin\rname\nfile.txt").write_bytes(b"\xff\xfe")
        result = self.check("privacy-scan", "--all")
        for name in ("binary", "latin"):
            with self.subTest(name=name):
                self.assertRegex(result.stderr, rf"(?m)^{name}\\rname\\nfile\.\w+: unreviewed: cannot be read as text")
        self.assertNotIn("\r", result.stderr)

    def test_a_clean_file_with_that_name_passes(self) -> None:
        (self.repo / CARRIAGE_NAME).write_text("role: arn:aws:iam::<ACCOUNT_ID>:role/example\n")
        self.git("add", "--all")
        result = self.check("privacy-scan", "--all")
        self.assertEqual(0, result.returncode, result.stderr)


class GeneratedWithTrailerTest(TemporaryRepository):
    CREDITED = ["Generated-with: Claude Code", "generated-with: Codex", "Generated-With: ChatGPT"]
    FACTUAL = ["Generated-with: ruff", "Generated-by: a person"]

    def message_check(self, trailer: str) -> CompletedProcess[str]:
        message = self.repo / "message.txt"
        message.write_text(f"docs: add a note\n\n{trailer}\n")
        return self.check("commit-msg", str(message))

    def range_check(self, trailer: str) -> CompletedProcess[str]:
        self.git("commit", "--quiet", "--allow-empty", "-m", "docs: add a note", "-m", trailer)
        return self.check("commit-range", "HEAD")

    def test_credited_trailer_is_refused_in_both_entries(self) -> None:
        for trailer in self.CREDITED:
            with self.subTest(trailer=trailer, entry="commit-msg"):
                result = self.message_check(trailer)
                self.assertEqual(1, result.returncode, result.stderr)
                self.assertIn(CREDIT, result.stderr)
            with self.subTest(trailer=trailer, entry="commit-range"):
                result = self.range_check(trailer)
                self.assertEqual(1, result.returncode, result.stderr)
                self.assertIn(CREDIT, result.stderr)

    def test_factual_tool_mention_is_accepted_in_both_entries(self) -> None:
        for trailer in self.FACTUAL:
            with self.subTest(trailer=trailer, entry="commit-msg"):
                result = self.message_check(trailer)
                self.assertEqual(0, result.returncode, result.stderr)
            with self.subTest(trailer=trailer, entry="commit-range"):
                result = self.range_check(trailer)
                self.assertEqual(0, result.returncode, result.stderr)


class SingleRevisionRangeTest(TemporaryRepository):
    """A revision with no base names the whole history behind it, which is what CI's fallback for a missing base commit checks and now says."""

    def test_one_revision_checks_every_commit_reachable_from_it_and_not_only_itself(self) -> None:
        self.git("commit", "--quiet", "--allow-empty", "-m", "oops: an old subject that is not conventional")
        self.git("commit", "--quiet", "--allow-empty", "-m", "docs: add a note")
        result = self.check("commit-range", "HEAD")
        self.assertEqual(1, result.returncode, result.stderr)
        self.assertIn("not a Conventional Commit", result.stderr)
        self.assertEqual(0, self.check("commit-range", "HEAD~1..HEAD").returncode)


class GeneratedMergeTest(TemporaryRepository):
    """GitHub checks a pull request out at its own merge commit, ``Merge <head> into <base>``, which no author wrote or can reword."""

    def merged(self, message: str) -> CompletedProcess[str]:
        """The check of the history of a two-parent commit with this message, in which ``{head}`` and ``{base}`` name its parents."""
        self.git("commit", "--quiet", "--allow-empty", "-m", "docs: add the base note")
        base = self.git("rev-parse", "HEAD").stdout.strip()
        self.git("commit", "--quiet", "--allow-empty", "-m", "docs: add the head note")
        head = self.git("rev-parse", "HEAD").stdout.strip()
        self.merge = self.git("commit-tree", "HEAD^{tree}", "-p", base, "-p", head, "-m", message.format(head=head, base=base)).stdout.strip()
        return self.check("commit-range", self.merge)

    def test_the_merge_that_github_makes_of_a_pull_request_is_no_finding(self) -> None:
        result = self.merged("Merge {head} into {base}")
        self.assertEqual(0, result.returncode, result.stderr)

    def test_another_merge_message_is_still_checked(self) -> None:
        for message in (
            "Merge {base} into {head}",
            "Merge {head} into main",
            "Merge branch 'work' into main",
            "Merge {head} into {base}\n\nanother line",
            " Merge {head} into {base}",
            "\n\nMerge {head} into {base}",
        ):
            with self.subTest(message):
                result = self.merged(message)
                self.assertEqual(1, result.returncode, result.stderr)
                self.assertIn("not a Conventional Commit", result.stderr)

    def test_that_merge_below_another_commit_is_still_checked(self) -> None:
        """GitHub's merge is the commit that the run checked out, so nothing stands on it."""
        self.merged("Merge {head} into {base}")
        above = self.git("commit-tree", "HEAD^{tree}", "-p", self.merge, "-m", "docs: add a note above").stdout.strip()
        result = self.check("commit-range", above)
        self.assertEqual(1, result.returncode, result.stderr)
        self.assertIn(f"commit {self.merge[:12]}", result.stderr)

    def test_a_commit_with_one_parent_and_that_message_is_still_checked(self) -> None:
        self.git("commit", "--quiet", "--allow-empty", "-m", "docs: add a note")
        parent = self.git("rev-parse", "HEAD").stdout.strip()
        single = self.git("commit-tree", "HEAD^{tree}", "-p", parent, "-m", f"Merge {parent} into {parent}").stdout.strip()
        self.assertEqual(1, self.check("commit-range", single).returncode)


if __name__ == "__main__":
    unittest.main()

"""The README review record, through its command-line entry, in temporary Git repositories.

Before the first release tag only ``README.md`` is reviewed on each commit. The record is ``.documentation_review.json``: local, ignored and
untracked. It is bound to the whole staged snapshot, so a change to any staged file asks for a fresh review. Failure modes covered here:

- A commit passes with no record, with a record that no one resolved or with notes that say nothing.
- A record passes after a staged file other than the README changed, or after the README itself changed.
- A record that is tracked, staged or not ignored passes, so the review reaches the remote.
- A case variant of the root record's name in the index (``.DOCUMENTATION_REVIEW.JSON``) passes, although a case-insensitive disk, the macOS
  default, makes it the same file as the record. A file of such a name below the root is no record and stays allowed.
- A staged root file whose name only begins with the record's name, such as a temporary file that an earlier ``prepare`` left, passes either
  hook, in this or another letter case, or ``git add --all`` stages ``.documentation_review.json.tmp`` or
  ``.documentation_review.json.<random>.tmp``.
- A record with a duplicate key, an unknown field, a path other than the README or a time that is not UTC passes.
- ``prepare`` overwrites evidence for the same snapshot, drafts over stale evidence without ``--refresh`` or attests a review by itself.
- ``prepare --refresh`` drops the outcome of an unchanged README after a change to Markdown documents only, or carries it after any other
  staged change: a change to ``README.md``, a non-Markdown file (``Makefile``, code), a mixed change, a record that ``check`` refuses at the
  commit it names, or a record that names no commit. Each refusal states its cause, and the tests assert that cause.
- A review is carried across a change of a link or a submodule entry with a Markdown name (a deletion, or a swap with a regular file), or a
  change of the record itself that the head commit tracks.
- After ``git rm --cached`` of a record that the head commit tracks, the kept local file is that committed record, and ``prepare --refresh``
  keeps it as evidence instead of drafting the record again for the staged files. A review made after that draft is lost on the next call.
- A record that Python cannot parse or convert (a number with more digits than it converts, or nesting deeper than it reads), in the head
  commit or on disk, ends a command with a traceback. Such a head record is no match for the local one, and such a local record is refused.
- After ``git rm --cached`` as the only staged change, ``check`` passes on the kept copy of the head commit's record, or a plain ``prepare``
  keeps it or only asks for ``--refresh``, so the commit hook passes without a fresh review.
- A head commit that records the record's name as something other than a regular file, such as a submodule entry, blocks ``check`` and
  ``prepare`` after that entry's removal is staged and a new review is made.
- A local record that is not valid UTF-8 is refused without saying how to repair it, or following the refusal's instruction does not repair it.
- A pending entry sticks: ``prepare`` keeps it, or ``check`` passes on it, or its failure does not say that the review is pending. A legacy
  outcome for the same snapshot survives ``prepare``, which reports success while ``check`` refuses it.
- A write that fails leaves a temporary file that Git shows, or one that Git cannot ignore.
- Two ``prepare`` calls at once share one temporary file, so one publishes the other's draft and the other fails.
- A new worktree needs a hand-made record when the main checkout has one for the same README.
- A README that is a link, or is missing, passes.
- The project's hook configuration runs the full check outside the commit stage, where hosted CI has no record, or drops it from the commit stage.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any, cast

from scripts.process import CompletedProcess, run_command
from scripts.stack.yaml_text import load_yaml
from tests.fast.git_fixture import ROOT, TIMEOUT_SECONDS, TemporaryRepository

RECORD = ".documentation_review.json"
REVIEWED_AT = "2026-11-21T12:00:00Z"
WRITE_FAULT = """import os
import pathlib

mode = os.environ.get("PLANTED_WRITE_FAULT", "")
if mode in ("rename", "no_cleanup"):

    def refuse(source, target):
        raise OSError(28, "planted: the final rename failed")

    os.replace = refuse
if mode == "no_cleanup":

    def keep(*arguments, **keywords):
        return None

    os.unlink = keep
    os.remove = keep
if mode == "pause":
    import time

    original = os.replace
    folder = pathlib.Path(os.environ["PLANTED_PAUSE_DIR"])

    def paused(source, target):
        (folder / "ready").write_text("")
        deadline = time.monotonic() + 60
        while not (folder / "go").exists():
            if time.monotonic() > deadline:
                raise OSError("planted: no go within 60 seconds")
            time.sleep(0.05)
        return original(source, target)

    os.replace = paused
"""
PAUSE_SECONDS = 60
# The temporary name of the project's owned-file write.
STAGING = re.compile(r"\.[0-9a-f]{8}\.part")
README = "# Title\n\nOne line.\n"
CHANGED_README = README + "A second line.\n"
# Records that Python's JSON reader refuses with another error than a syntax error: too many digits to convert, and nesting too deep to read.
UNREADABLE_RECORDS = {"5,000 digits": '{"schema_version": ' + "8" * 5000 + "}\n", "deep nesting": "[" * 200_000 + "]" * 200_000 + "\n"}


class ReviewRepository(TemporaryRepository):
    def setUp(self) -> None:
        super().setUp()
        (self.repo / ".gitignore").write_text(f"/{RECORD}\n/.worktrees/\n")
        (self.repo / "README.md").write_text(README)
        (self.repo / "scripts_note.txt").write_text("a source file\n")
        (self.repo / "Makefile").write_text("check:\n\techo check\n")
        self.git("add", "--all")

    def review(self, *args: str, cwd: Path | None = None, env: dict[str, str] | None = None) -> CompletedProcess[str]:
        env = {**self.env, "PYTHONPATH": str(ROOT), **(env or {})}
        return run_command(sys.executable, ["-m", "scripts.quality.documentation_review", *args], cwd=cwd or self.repo, env=env, timeout=TIMEOUT_SECONDS)

    def prepare(self, *extra: str, cwd: Path | None = None, env: dict[str, str] | None = None) -> CompletedProcess[str]:
        return self.review("prepare", "--reviewer", "a reviewer", "--reviewed-at", REVIEWED_AT, *extra, cwd=cwd, env=env)

    def write_fault(self, mode: str) -> dict[str, str]:
        """An environment that makes the final rename of the record fail in the command. ``no_cleanup`` also stops the command from deleting files."""
        scratch = tempfile.TemporaryDirectory(prefix="write_fault_")
        self.addCleanup(scratch.cleanup)
        folder = Path(scratch.name)
        (folder / "sitecustomize.py").write_text(WRITE_FAULT)
        return {"PYTHONPATH": f"{folder}{os.pathsep}{ROOT}", "PLANTED_WRITE_FAULT": mode}

    def leftovers(self) -> list[str]:
        return sorted(name for name in os.listdir(self.repo) if STAGING.fullmatch(name) or (name.startswith(".documentation_review") and name != RECORD))

    def shown_by_git(self) -> list[str]:
        shown = self.git("status", "--porcelain", "--untracked-files=all").stdout.splitlines()
        return [line for line in shown if ".documentation_review" in line or STAGING.search(line)]

    def record(self, cwd: Path | None = None) -> dict[str, object]:
        loaded: dict[str, object] = json.loads(((cwd or self.repo) / RECORD).read_text())
        return loaded

    def entries(self, cwd: Path | None = None) -> list[dict[str, str]]:
        return cast(list[dict[str, str]], self.record(cwd)["documents"])

    def resolve(self, notes: str = "Read in full against the staged files: correct.", cwd: Path | None = None) -> None:
        record = self.record(cwd)
        for document in cast(list[dict[str, str]], record["documents"]):
            if document["outcome"] == "pending":
                document["outcome"] = "current"
                document["notes"] = notes
        ((cwd or self.repo) / RECORD).write_text(json.dumps(record))

    def reviewed(self) -> None:
        self.assertEqual(0, self.prepare().returncode)
        self.resolve()
        self.assertEqual(0, self.review("check").returncode)


class CheckTest(ReviewRepository):
    def test_a_resolved_review_of_the_staged_snapshot_passes(self) -> None:
        self.prepare()
        self.resolve()
        result = self.review("check")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("documentation review: PASS (README.md; staged snapshot matches)", result.stdout)

    def test_no_record_is_refused(self) -> None:
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("no local review record", result.stderr)

    def test_a_draft_that_no_one_resolved_is_refused(self) -> None:
        self.prepare()
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("README.md: the review is pending", result.stderr)

    def test_an_outcome_that_is_not_a_resolution_is_refused(self) -> None:
        self.prepare()
        record = self.record()
        cast(list[dict[str, str]], record["documents"])[0].update(outcome="maybe", notes="Read in full.")
        (self.repo / RECORD).write_text(json.dumps(record))
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("review unresolved", result.stderr)

    def test_notes_that_say_nothing_are_refused(self) -> None:
        self.prepare()
        self.resolve(notes="   ")
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("describe what was checked", result.stderr)

    def test_a_changed_staged_source_file_makes_the_record_stale(self) -> None:
        self.reviewed()
        (self.repo / "scripts_note.txt").write_text("a changed source file\n")
        self.git("add", "scripts_note.txt")
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("staged files changed since review", result.stderr)

    def test_a_changed_staged_readme_makes_the_record_stale(self) -> None:
        self.reviewed()
        (self.repo / "README.md").write_text(CHANGED_README)
        self.git("add", "README.md")
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("staged files changed since review", result.stderr)

    def test_an_unstaged_edit_of_the_readme_changes_nothing_for_the_check(self) -> None:
        self.reviewed()
        (self.repo / "README.md").write_text(CHANGED_README)
        result = self.review("check")
        self.assertEqual(0, result.returncode, "the check reads the index, so an unstaged edit changes nothing")

    def test_a_tracked_record_is_refused(self) -> None:
        self.reviewed()
        self.git("add", "--force", RECORD)
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("must stay local", result.stderr)

    def test_a_record_that_git_does_not_ignore_is_refused(self) -> None:
        (self.repo / ".gitignore").write_text("/.worktrees/\n")
        self.git("add", ".gitignore")
        self.prepare()
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("must be ignored", result.stderr)

    def test_a_duplicate_key_is_refused(self) -> None:
        self.reviewed()
        text = (self.repo / RECORD).read_text().replace('"reviewer"', '"reviewer": "x", "reviewer"', 1)
        (self.repo / RECORD).write_text(text)
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("duplicate JSON key", result.stderr)

    def test_an_unknown_field_is_refused(self) -> None:
        self.reviewed()
        record = self.record()
        record["extra"] = 1
        (self.repo / RECORD).write_text(json.dumps(record))
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("schema_version must be 1", result.stderr)

    def test_a_time_that_is_not_utc_is_refused(self) -> None:
        self.reviewed()
        record = self.record()
        record["reviewed_at_utc"] = "2026-11-21 12:00"
        (self.repo / RECORD).write_text(json.dumps(record))
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("reviewed_at_utc", result.stderr)

    def test_a_document_other_than_the_readme_is_refused(self) -> None:
        self.reviewed()
        record = self.record()
        documents = cast(list[dict[str, str]], record["documents"])
        documents.append({**documents[0], "path": "docs/guide.md"})
        (self.repo / RECORD).write_text(json.dumps(record))
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("extra, invalid or duplicate path", result.stderr)

    def test_a_record_that_names_another_blob_is_refused(self) -> None:
        self.reviewed()
        record = self.record()
        cast(list[dict[str, str]], record["documents"])[0]["blob"] = "0" * 40
        (self.repo / RECORD).write_text(json.dumps(record))
        result = self.review("check")
        self.assertEqual(1, result.returncode)
        self.assertIn("reviewed blob differs", result.stderr)

    def test_a_missing_readme_is_refused(self) -> None:
        self.git("rm", "--quiet", "--force", "README.md")
        result = self.review("prepare", "--reviewer", "a reviewer", "--reviewed-at", REVIEWED_AT)
        self.assertEqual(1, result.returncode)
        self.assertIn("README.md is not in the index", result.stderr)

    def test_a_readme_that_is_a_link_is_refused(self) -> None:
        self.git("rm", "--quiet", "--force", "README.md")
        (self.repo / "README.md").symlink_to("scripts_note.txt")
        self.git("add", "README.md")
        result = self.prepare()
        self.assertEqual(1, result.returncode)
        self.assertIn("regular file", result.stderr)

    def test_a_check_from_a_subfolder_is_refused(self) -> None:
        self.reviewed()
        (self.repo / "sub").mkdir()
        result = self.review("check", cwd=self.repo / "sub")
        self.assertEqual(1, result.returncode)
        self.assertIn("run from the repository root", result.stderr)

    def test_the_failure_names_the_file_the_rule_and_the_fix(self) -> None:
        result = self.review("check")
        self.assertIn(f"{RECORD}:1: ", result.stderr)
        self.assertIn("rule: ", result.stderr)
        self.assertIn("fix: ", result.stderr)

    def test_the_hosted_check_needs_no_record_but_an_ignored_untracked_one(self) -> None:
        passed = self.review("check-untracked")
        self.assertEqual(0, passed.returncode, passed.stderr)
        self.reviewed()
        self.git("add", "--force", RECORD)
        refused = self.review("check-untracked")
        self.assertEqual(1, refused.returncode)
        self.assertIn("must stay local", refused.stderr)


# Names that a case-insensitive disk takes for the record: other letter cases, a long s that case folding turns into s and a folder of such a name.
VARIANTS = (".DOCUMENTATION_REVIEW.JSON", ".Documentation_Review.Json", ".documentation_review.j\u017fon", ".DOCUMENTATION_REVIEW.json/inner.txt")


# Root names that begin with the record's name, among them the temporary files that an earlier version of ``prepare`` could leave.
NAMED_AFTER_THE_RECORD = (
    ".documentation_review.json.tmp",
    ".documentation_review.json.a1b2c3.tmp",
    ".DOCUMENTATION_REVIEW.JSON.TMP",
    ".Documentation_Review.Json.A1B2C3.tmp",
    ".documentation_review.json.example",
    ".documentation_review.json~",
)


class CaseVariantTest(ReviewRepository):
    def stage_entry(self, name: str) -> None:
        """Put ``name`` into the index alone, which does the same on a disk that folds case and on one that does not."""
        blob = self.git("hash-object", "-w", "--", "scripts_note.txt").stdout.strip()
        self.git("update-index", "--add", "--cacheinfo", f"100644,{blob},{name}")

    def test_the_hosted_check_refuses_a_case_variant_of_the_record_in_the_index(self) -> None:
        for variant in VARIANTS:
            with self.subTest(variant=variant):
                self.stage_entry(variant)
                try:
                    result = self.review("check-untracked")
                    self.assertEqual(1, result.returncode, result.stdout)
                    self.assertIn("must stay local", result.stderr)
                    self.assertIn("git rm --cached", result.stderr)
                finally:
                    self.git("update-index", "--force-remove", "--", variant)

    def test_the_commit_check_refuses_a_staged_case_variant_although_a_review_of_that_snapshot_was_made(self) -> None:
        self.stage_entry(".DOCUMENTATION_REVIEW.JSON")
        prepared = self.prepare()
        if prepared.returncode == 0:
            self.resolve()
        result = self.review("check")
        self.assertEqual(1, result.returncode, result.stdout)
        self.assertIn("must stay local", result.stderr)
        self.assertEqual(1, prepared.returncode, prepared.stdout)

    def test_the_hosted_check_refuses_a_staged_root_file_whose_name_begins_with_the_records_name(self) -> None:
        for name in NAMED_AFTER_THE_RECORD:
            with self.subTest(name=name):
                self.stage_entry(name)
                try:
                    result = self.review("check-untracked")
                    self.assertEqual(1, result.returncode, result.stdout)
                    self.assertIn("must stay local", result.stderr)
                    self.assertIn(f"git rm --cached -- {shlex.quote(name)}", result.stderr)
                finally:
                    self.git("update-index", "--force-remove", "--", name)

    def test_the_commit_check_refuses_a_force_added_temporary_file_although_a_review_of_that_snapshot_was_made(self) -> None:
        for name in NAMED_AFTER_THE_RECORD[:2]:
            with self.subTest(name=name):
                (self.repo / name).write_text("{}\n")
                self.git("add", "--force", "--", name)
                try:
                    prepared = self.prepare("--refresh")
                    if prepared.returncode == 0:
                        self.resolve()
                    result = self.review("check")
                    self.assertEqual(1, result.returncode, result.stdout)
                    self.assertIn("must stay local", result.stderr)
                    self.assertEqual(1, prepared.returncode, prepared.stdout)
                finally:
                    self.git("update-index", "--force-remove", "--", name)
                    (self.repo / name).unlink()
                    (self.repo / RECORD).unlink(missing_ok=True)

    def test_a_file_named_after_the_record_below_the_root_or_a_root_file_with_another_name_is_no_record(self) -> None:
        for name in ("docs/.DOCUMENTATION_REVIEW.JSON", "docs/.documentation_review.json.tmp", ".documentation_review.jsn", "documentation_review.json"):
            self.stage_entry(name)
        result = self.review("check-untracked")
        self.assertEqual(0, result.returncode, result.stderr)


class PrepareTest(ReviewRepository):
    def test_prepare_drafts_a_pending_review_and_attests_nothing(self) -> None:
        result = self.prepare()
        self.assertEqual(0, result.returncode, result.stderr)
        documents = self.entries()
        self.assertEqual([("README.md", "pending", "")], [(d["path"], d["outcome"], d["notes"]) for d in documents])

    def test_a_second_prepare_for_the_same_snapshot_keeps_the_evidence(self) -> None:
        self.prepare()
        self.resolve()
        before = (self.repo / RECORD).read_text()
        result = self.prepare()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(before, (self.repo / RECORD).read_text())
        self.assertIn("preserved", result.stdout)

    def test_stale_evidence_needs_refresh(self) -> None:
        self.reviewed()
        (self.repo / "scripts_note.txt").write_text("changed\n")
        self.git("add", "scripts_note.txt")
        before = (self.repo / RECORD).read_text()
        result = self.prepare()
        self.assertEqual(1, result.returncode)
        self.assertIn("--refresh", result.stderr)
        self.assertEqual(before, (self.repo / RECORD).read_text())

    def commit(self) -> None:
        self.git("add", "--all")
        self.git("commit", "--quiet", "-m", "chore: reviewed")

    def reviewed_and_committed(self) -> None:
        self.reviewed()
        self.commit()

    def stage_files(self, files: dict[str, str]) -> None:
        for name, text in files.items():
            path = self.repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        self.git("add", "--all")

    def assert_carried(self, files: dict[str, str]) -> None:
        self.reviewed_and_committed()
        self.stage_files(files)
        result = self.prepare("--refresh")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("carried forward the unchanged outcome", result.stdout)
        self.assertEqual("current", self.entries()[0]["outcome"])
        checked = self.review("check")
        self.assertEqual(0, checked.returncode, checked.stderr)
        self.assertIn("carried: README.md", checked.stdout)
        self.assertTrue(self.entries()[0]["notes"].startswith(f"Carried forward from the review at {REVIEWED_AT} (blob unchanged): "))

    def assert_pending_with(self, cause: str) -> None:
        """``prepare --refresh`` on the staged change drafts a pending outcome and names ``cause``, and ``check`` refuses the draft."""
        result = self.prepare("--refresh")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("drafted a pending outcome", result.stdout)
        self.assertIn(cause, result.stdout)
        self.assertEqual(("pending", ""), (self.entries()[0]["outcome"], self.entries()[0]["notes"]))
        failed = self.review("check")
        self.assertEqual(1, failed.returncode)
        self.assertIn("pending", failed.stderr)

    def assert_not_carried(self, files: dict[str, str], cause: str) -> None:
        self.reviewed_and_committed()
        self.stage_files(files)
        self.assert_pending_with(cause)

    def commit_staged(self) -> None:
        """Commit the index as it is. ``git add --all`` would drop a staged submodule entry whose folder is missing."""
        self.git("commit", "--quiet", "-m", "chore: reviewed")

    def link_in_docs(self, name: str) -> None:
        (self.repo / "docs").mkdir(exist_ok=True)
        (self.repo / "docs" / name).symlink_to("../scripts_note.txt")
        self.git("add", "--all")

    def test_a_change_to_markdown_documents_other_than_the_readme_carries_the_outcome(self) -> None:
        self.assert_carried({"docs/guide.md": "A guide.\n", "docs/README.md": "A folder note.\n"})

    def test_the_removal_of_a_markdown_document_carries_the_outcome(self) -> None:
        self.stage_files({"docs/guide.md": "A guide.\n"})
        self.reviewed_and_committed()
        self.git("rm", "--quiet", "docs/guide.md")
        result = self.prepare("--refresh")
        self.assertIn("carried forward the unchanged outcome", result.stdout)

    def test_a_change_to_the_readme_does_not_carry_the_outcome(self) -> None:
        self.assert_not_carried({"README.md": CHANGED_README}, "README.md is staged")

    def test_a_change_to_the_makefile_does_not_carry_the_outcome(self) -> None:
        self.assert_not_carried({"Makefile": "check:\n\techo changed\n"}, "Makefile is staged and is not a Markdown document")

    def test_a_change_to_code_does_not_carry_the_outcome(self) -> None:
        self.assert_not_carried({"scripts/tool.py": "print('x')\n"}, "scripts/tool.py is staged and is not a Markdown document")

    def test_a_mixed_change_does_not_carry_the_outcome(self) -> None:
        self.assert_not_carried({"docs/guide.md": "A guide.\n", "scripts_note.txt": "changed\n"}, "scripts_note.txt is staged and is not a Markdown document")

    def assert_name_not_markdown(self, name: str) -> None:
        self.assert_not_carried({name: "text\n"}, f"{name} is staged and is not a Markdown document")

    def test_a_name_with_an_extra_letter_after_md_does_not_carry_the_outcome(self) -> None:
        self.assert_name_not_markdown("docs/guide.mdx")

    def test_a_name_that_ends_in_md_without_the_dot_does_not_carry_the_outcome(self) -> None:
        self.assert_name_not_markdown("docs/readmemd")

    def test_a_name_with_md_in_the_middle_does_not_carry_the_outcome(self) -> None:
        self.assert_name_not_markdown("docs/notes.md.txt")

    def test_an_earlier_review_whose_notes_say_only_that_it_was_carried_is_not_carried_again(self) -> None:
        self.reviewed_and_committed()
        record = self.record()
        cast(list[dict[str, str]], record["documents"])[0]["notes"] = f"Carried forward from the review at {REVIEWED_AT} (blob unchanged): "
        (self.repo / RECORD).write_text(json.dumps(record))
        self.stage_files({"docs/one.md": "One.\n"})
        result = self.prepare("--refresh")
        self.assertIn("has no notes", result.stdout)
        self.assertEqual("pending", self.entries()[0]["outcome"])

    LINK_CAUSE = "docs/guide.md is, or was, a link or a submodule, not a regular Markdown file"

    def test_a_mode_change_between_regular_files_carries_the_outcome(self) -> None:
        self.stage_files({"docs/guide.md": "A guide.\n"})
        self.reviewed_and_committed()
        (self.repo / "docs/guide.md").chmod(0o755)
        self.git("add", "--all")
        self.assertEqual("100755", self.git("ls-files", "--stage", "docs/guide.md").stdout.split()[0])
        result = self.prepare("--refresh")
        self.assertIn("carried forward the unchanged outcome", result.stdout)

    def test_replacing_a_regular_markdown_document_by_a_link_does_not_carry_the_outcome(self) -> None:
        self.stage_files({"docs/guide.md": "A guide.\n"})
        self.reviewed_and_committed()
        (self.repo / "docs/guide.md").unlink()
        self.link_in_docs("guide.md")
        self.git("add", "--all")
        self.assert_pending_with(self.LINK_CAUSE)

    def test_replacing_a_link_with_a_markdown_name_by_a_regular_file_does_not_carry_the_outcome(self) -> None:
        self.link_in_docs("guide.md")
        self.reviewed_and_committed()
        (self.repo / "docs/guide.md").unlink()
        self.stage_files({"docs/guide.md": "A guide.\n"})
        self.assert_pending_with(self.LINK_CAUSE)

    def test_deleting_a_link_with_a_markdown_name_does_not_carry_the_outcome(self) -> None:
        self.link_in_docs("guide.md")
        self.reviewed_and_committed()
        self.git("rm", "--quiet", "docs/guide.md")
        self.assert_pending_with(self.LINK_CAUSE)

    def test_deleting_a_submodule_entry_with_a_markdown_name_does_not_carry_the_outcome(self) -> None:
        self.git("update-index", "--add", "--cacheinfo", f"160000,{'1' * 40},docs/guide.md")
        self.assertEqual(0, self.prepare().returncode)
        self.resolve()
        self.assertEqual(0, self.review("check").returncode)
        self.commit_staged()
        self.git("update-index", "--force-remove", "docs/guide.md")
        self.assert_pending_with(self.LINK_CAUSE)

    def test_an_outcome_is_carried_only_from_a_record_that_names_the_head_commit(self) -> None:
        self.reviewed_and_committed()
        self.stage_files({"docs/one.md": "One.\n"})
        self.assertEqual(0, self.prepare("--refresh").returncode)
        self.assertEqual("current", self.entries()[0]["outcome"])
        self.stage_files({"docs/two.md": "Two.\n"})
        result = self.prepare("--refresh")
        self.assertIn("drafted a pending outcome", result.stdout)
        self.assertIn("names no commit", result.stdout)
        self.assertEqual("pending", self.entries()[0]["outcome"])

    def test_an_outcome_is_not_carried_when_there_is_no_commit(self) -> None:
        self.reviewed()
        self.stage_files({"docs/one.md": "One.\n"})
        result = self.prepare("--refresh")
        self.assertIn("names no commit", result.stdout)
        self.assertEqual("pending", self.entries()[0]["outcome"])

    def test_an_outcome_is_not_carried_from_a_record_that_check_refuses(self) -> None:
        self.reviewed_and_committed()
        record = self.record()
        documents = cast(list[dict[str, str]], record["documents"])
        documents.append(dict(documents[0]))
        (self.repo / RECORD).write_text(json.dumps(record))
        self.assertEqual(1, self.review("check").returncode, "the duplicate entry is refused")
        self.stage_files({"docs/one.md": "One.\n"})
        result = self.prepare("--refresh")
        self.assertIn("does not pass check at the commit it names", result.stdout)
        self.assertIn("extra, invalid or duplicate path", result.stdout)
        self.assertEqual([("README.md", "pending")], [(d["path"], d["outcome"]) for d in self.entries()])

    def test_an_outcome_is_not_carried_from_a_pending_record(self) -> None:
        self.assertEqual(0, self.prepare().returncode)
        self.commit()
        self.stage_files({"docs/one.md": "One.\n"})
        result = self.prepare("--refresh")
        self.assertIn("does not pass check at the commit it names", result.stdout)
        self.assertIn("pending", result.stdout)
        self.assertEqual("pending", self.entries()[0]["outcome"])

    def test_a_pending_entry_is_replaced_by_prepare_and_refused_by_check_with_its_reason(self) -> None:
        self.assertEqual(0, self.prepare().returncode)
        record = self.record()
        record["reviewer"] = "an earlier reviewer"
        (self.repo / RECORD).write_text(json.dumps(record))
        failed = self.review("check")
        self.assertEqual(1, failed.returncode)
        self.assertIn("README.md: the review is pending", failed.stderr)
        self.assertEqual(0, self.prepare().returncode)
        self.assertEqual("a reviewer", self.record()["reviewer"], "prepare drafts the pending entry again instead of keeping it")

    def test_a_legacy_outcome_for_the_same_snapshot_is_replaced_and_not_preserved(self) -> None:
        self.assertEqual(0, self.prepare().returncode)
        record = self.record()
        cast(list[dict[str, str]], record["documents"])[0].update(outcome="documented", notes="Read in full.")
        (self.repo / RECORD).write_text(json.dumps(record))
        self.assertEqual(1, self.review("check").returncode, "check refuses the legacy outcome")
        for extra in (("--refresh",), ()):
            with self.subTest(extra=extra):
                result = self.prepare(*extra)
                self.assertEqual(0, result.returncode, result.stderr)
                self.assertNotIn("preserved", result.stdout)
                self.assertEqual(("pending", ""), (self.entries()[0]["outcome"], self.entries()[0]["notes"]))
                (self.repo / RECORD).write_text(json.dumps(record))

    def test_a_pending_draft_of_an_older_snapshot_is_replaced_by_a_plain_prepare(self) -> None:
        self.assertEqual(0, self.prepare().returncode)
        (self.repo / "scripts_note.txt").write_text("changed\n")
        self.git("add", "scripts_note.txt")
        result = self.prepare()
        self.assertEqual(0, result.returncode, result.stderr)
        failed = self.review("check")
        self.assertIn("the review is pending", failed.stderr, "the new draft names the new snapshot and is pending")
        self.assertNotIn("staged files changed since review", failed.stderr)

    def test_a_worktree_does_not_carry_the_main_outcome_across_the_deletion_of_a_record_that_the_head_commit_tracks(self) -> None:
        self.git("commit", "--quiet", "-m", "chore: start")
        self.reviewed()
        self.git("add", "--force", RECORD)
        self.commit_staged()
        tree = self.repo / ".worktrees" / "fix-x"
        self.git("worktree", "add", "--quiet", "-b", "fix/x", str(tree))
        run_command("git", ["rm", "--quiet", "--", RECORD], cwd=tree, env=self.env, timeout=TIMEOUT_SECONDS, check=True)
        self.assertFalse((tree / RECORD).exists())
        result = self.prepare(cwd=tree)
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn(f"{RECORD} is staged and is not a Markdown document", result.stdout)
        self.assertEqual("pending", self.entries(tree)[0]["outcome"])

    def assert_the_untracked_copy_is_drafted_again(self, folder: Path, *flags: str) -> None:
        """``folder``'s head commit tracks the record. Untrack it as the bundle says, which keeps the local file, and prepare the review again."""
        run_command("git", ["rm", "--cached", "--quiet", "--", RECORD], cwd=folder, env=self.env, timeout=TIMEOUT_SECONDS, check=True)
        self.assertTrue((folder / RECORD).is_file(), "git rm --cached keeps the local file")
        result = self.review("prepare", "--reviewer", "a second reviewer", "--reviewed-at", REVIEWED_AT, *flags, cwd=folder)
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertNotIn("preserved", result.stdout)
        self.assertIn(f"drafted a pending outcome ({RECORD} is staged and is not a Markdown document", result.stdout)
        self.assertEqual("a second reviewer", self.record(folder)["reviewer"])
        self.assertEqual([("pending", "")], [(entry["outcome"], entry["notes"]) for entry in self.entries(folder)])
        self.assertIn("the review is pending", self.review("check", cwd=folder).stderr)
        self.resolve(notes="Read again after the record was untracked.", cwd=folder)
        for again in (self.prepare(*flags, cwd=folder), self.prepare("--refresh", cwd=folder)):
            self.assertIn("preserved", again.stdout, "a review of the drafted record is this checkout's own and is kept")
            self.assertEqual("Read again after the record was untracked.", self.entries(folder)[0]["notes"])
        self.assertEqual(0, self.review("check", cwd=folder).returncode)

    def commit_a_tracked_record(self) -> None:
        self.git("commit", "--quiet", "-m", "chore: start")
        self.reviewed()
        self.git("add", "--force", RECORD)
        self.commit_staged()

    def test_refresh_drafts_again_the_record_that_untracking_kept_in_the_checkout(self) -> None:
        self.commit_a_tracked_record()
        self.assert_the_untracked_copy_is_drafted_again(self.repo, "--refresh")

    def test_refresh_drafts_again_the_record_that_untracking_kept_in_a_worktree(self) -> None:
        self.assert_the_untracked_copy_is_drafted_again(self.worktree_of_a_tracked_record(), "--refresh")

    def test_a_plain_prepare_drafts_again_the_record_that_untracking_kept_in_the_checkout(self) -> None:
        self.commit_a_tracked_record()
        self.assert_the_untracked_copy_is_drafted_again(self.repo)

    def test_a_plain_prepare_drafts_again_the_record_that_untracking_kept_in_a_worktree(self) -> None:
        self.assert_the_untracked_copy_is_drafted_again(self.worktree_of_a_tracked_record())

    def worktree_of_a_tracked_record(self) -> Path:
        self.commit_a_tracked_record()
        tree = self.repo / ".worktrees" / "fix-x"
        self.git("worktree", "add", "--quiet", "-b", "fix/x", str(tree))
        return tree

    def test_check_refuses_the_untracked_copy_when_untracking_is_the_only_staged_change(self) -> None:
        self.commit_a_tracked_record()
        tree = self.repo / ".worktrees" / "fix-x"
        self.git("worktree", "add", "--quiet", "-b", "fix/x", str(tree))
        for place, folder in (("checkout", self.repo), ("worktree", tree)):
            with self.subTest(place=place):
                run_command("git", ["rm", "--cached", "--quiet", "--", RECORD], cwd=folder, env=self.env, timeout=TIMEOUT_SECONDS, check=True)
                staged = run_command("git", ["diff", "--cached", "--name-status"], cwd=folder, env=self.env, timeout=TIMEOUT_SECONDS, check=True).stdout
                self.assertEqual(f"D\t{RECORD}\n", staged)
                refused = self.review("check", cwd=folder)
                self.assertEqual(1, refused.returncode, refused.stdout)
                self.assertIn("is the copy that the last commit tracks", refused.stderr)

    def test_a_plain_prepare_redrafts_the_untracked_copy_when_another_file_is_staged_too(self) -> None:
        self.commit_a_tracked_record()
        self.git("rm", "--cached", "--quiet", "--", RECORD)
        self.stage_files({"docs/one.md": "One.\n"})
        result = self.prepare()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("drafted a pending outcome", result.stdout)
        self.assertEqual("pending", self.entries()[0]["outcome"])

    def test_a_head_record_that_cannot_be_parsed_matches_no_local_record_and_ends_no_command(self) -> None:
        self.git("commit", "--quiet", "-m", "chore: start")
        for name, content in UNREADABLE_RECORDS.items():
            with self.subTest(record=name):
                (self.repo / RECORD).write_text(content)
                self.git("add", "--force", RECORD)
                self.commit_staged()
                self.git("rm", "--cached", "--quiet", "--", RECORD)
                (self.repo / RECORD).unlink()
                self.assertEqual(0, self.prepare().returncode)
                self.resolve(notes="A new review after the unreadable record was untracked.")
                for arguments in (("check",), ("prepare",), ("prepare", "--refresh")):
                    result = self.review(*arguments) if arguments == ("check",) else self.prepare(*arguments[1:])
                    self.assertNotIn("Traceback", result.stderr, arguments)
                    self.assertEqual(0, result.returncode, f"{arguments}: {result.stderr}")
                self.assertEqual("A new review after the unreadable record was untracked.", self.entries()[0]["notes"])
                self.git("commit", "--quiet", "--allow-empty", "-m", "chore: untrack the record")

    def test_a_local_record_that_cannot_be_parsed_is_refused_without_a_traceback(self) -> None:
        for name, content in UNREADABLE_RECORDS.items():
            with self.subTest(record=name):
                (self.repo / RECORD).write_text(content)
                for result in (self.review("check"), self.prepare(), self.prepare("--refresh")):
                    self.assertNotIn("Traceback", result.stderr)
                    self.assertEqual(1, result.returncode, result.stdout)
                    self.assertIn("repair the record", result.stderr)

    def test_a_head_that_records_the_name_as_a_submodule_entry_blocks_nothing_after_its_removal_and_a_new_review(self) -> None:
        self.git("commit", "--quiet", "-m", "chore: start")
        commit = self.git("rev-parse", "HEAD").stdout.strip()
        self.git("update-index", "--add", "--cacheinfo", f"160000,{commit},{RECORD}")
        self.commit_staged()
        self.assertEqual("160000", self.git("ls-tree", "HEAD", "--", RECORD).stdout.split()[0])
        self.git("update-index", "--force-remove", "--", RECORD)
        self.assertEqual(0, self.prepare().returncode)
        self.resolve(notes="A new review after the submodule entry was removed.")
        for name, arguments in (("check", ()), ("prepare", ()), ("prepare --refresh", ("--refresh",))):
            with self.subTest(command=name):
                result = self.review("check") if name == "check" else self.prepare(*arguments)
                self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual("A new review after the submodule entry was removed.", self.entries()[0]["notes"])

    def test_a_local_record_that_is_not_utf_8_is_refused_with_the_repair_and_either_repair_works(self) -> None:
        self.reviewed()
        good = (self.repo / RECORD).read_bytes()
        bad = good.replace(b"Read in full", b"Read \xff in full")
        self.assertNotEqual(good, bad)
        for name, arguments in (("check", ()), ("prepare", ()), ("prepare --refresh", ("--refresh",))):
            with self.subTest(command=name):
                (self.repo / RECORD).write_bytes(bad)
                result = self.review("check") if name == "check" else self.prepare(*arguments)
                self.assertEqual(1, result.returncode, result.stdout)
                self.assertIn("the local record is not valid UTF-8; save it as UTF-8, or delete it and regenerate it with prepare", result.stderr)
                self.assertNotIn("Traceback", result.stderr)
                self.assertEqual(bad, (self.repo / RECORD).read_bytes(), "the unreadable record is left for the owner to repair")
        (self.repo / RECORD).write_bytes(good)
        self.assertEqual(0, self.review("check").returncode, "saved as UTF-8 again")
        (self.repo / RECORD).write_bytes(bad)
        (self.repo / RECORD).unlink()
        regenerated = self.prepare()
        self.assertEqual(0, regenerated.returncode, "deleted and regenerated with prepare: " + regenerated.stderr)
        self.resolve(notes="Reviewed again after the record was regenerated.")
        self.assertEqual(0, self.review("check").returncode)

    def test_the_carry_does_not_run_make_or_read_the_makefile(self) -> None:
        marker = self.repo / "make_ran"
        (self.repo / "README.md").write_text(README + "Run `make check` and `make -n check` to test.\n")
        (self.repo / "Makefile").write_text(f"check:\n\ttouch {marker}\n$(shell touch {marker})\n")
        self.git("add", "Makefile", "README.md")
        self.assert_carried({"docs/guide.md": "A guide.\n"})
        self.assertFalse(marker.exists())

    def test_two_prepares_at_once_each_publish_their_own_whole_record(self) -> None:
        env = self.write_fault("pause")
        folder = Path(env["PYTHONPATH"].split(os.pathsep)[0])
        env["PLANTED_PAUSE_DIR"] = str(folder)
        results: dict[str, CompletedProcess[str]] = {}

        def first() -> None:
            results["first"] = self.review("prepare", "--reviewer", "first", "--reviewed-at", REVIEWED_AT, env=env)

        thread = threading.Thread(target=first)
        thread.start()
        deadline = time.monotonic() + PAUSE_SECONDS
        while not (folder / "ready").exists() and thread.is_alive():
            self.assertLess(time.monotonic(), deadline, f"the first prepare did not reach its rename within {PAUSE_SECONDS} seconds")
            time.sleep(0.05)
        second = self.review("prepare", "--reviewer", "second", "--reviewed-at", REVIEWED_AT)
        (folder / "go").write_text("")
        thread.join(timeout=TIMEOUT_SECONDS)
        self.assertFalse(thread.is_alive(), f"the first prepare did not end within {TIMEOUT_SECONDS} seconds")
        self.assertEqual(0, second.returncode, second.stderr)
        self.assertEqual(0, results["first"].returncode, results["first"].stderr)
        self.assertEqual("first", self.record()["reviewer"], "the last rename publishes the first call's own draft")
        self.assertEqual([], self.leftovers())

    def test_a_worktree_without_a_record_carries_the_main_checkouts_outcome(self) -> None:
        self.git("add", "--all")
        self.git("commit", "--quiet", "-m", "chore: start")
        self.reviewed()
        tree = self.repo / ".worktrees" / "fix-x"
        self.git("worktree", "add", "--quiet", "-b", "fix/x", str(tree))
        self.assertFalse((tree / RECORD).exists())
        self.assertEqual(0, self.prepare(cwd=tree).returncode)
        self.assertEqual(0, self.review("check", cwd=tree).returncode)
        self.assertIn("carried: README.md", self.review("check", cwd=tree).stdout)

    def test_a_worktree_does_not_carry_the_outcome_of_a_changed_readme(self) -> None:
        self.git("add", "--all")
        self.git("commit", "--quiet", "-m", "chore: start")
        self.reviewed()
        tree = self.repo / ".worktrees" / "fix-x"
        self.git("worktree", "add", "--quiet", "-b", "fix/x", str(tree))
        (tree / "README.md").write_text(CHANGED_README)
        run_command("git", ["add", "README.md"], cwd=tree, env=self.env, timeout=TIMEOUT_SECONDS, check=True)
        self.assertEqual(0, self.prepare(cwd=tree).returncode)
        documents = self.entries(tree)
        self.assertEqual("pending", documents[0]["outcome"])

    def test_prepare_refuses_a_reviewer_or_a_time_that_says_nothing(self) -> None:
        for reviewer, reviewed_at in (("  ", REVIEWED_AT), ("a reviewer", "yesterday")):
            with self.subTest(reviewer=reviewer, reviewed_at=reviewed_at):
                result = self.review("prepare", "--reviewer", reviewer, "--reviewed-at", reviewed_at)
                self.assertEqual(1, result.returncode)
                self.assertFalse((self.repo / RECORD).exists())

    def test_the_record_is_written_whole_or_not_at_all(self) -> None:
        self.prepare()
        self.assertEqual([], self.leftovers())

    def test_a_failed_final_rename_leaves_no_temporary_file(self) -> None:
        result = self.prepare(env=self.write_fault("rename"))
        self.assertEqual(1, result.returncode)
        self.assertIn("inaccessible", result.stderr)
        self.assertFalse((self.repo / RECORD).exists())
        self.assertEqual([], self.leftovers())

    def test_a_temporary_file_that_an_earlier_version_left_is_not_staged(self) -> None:
        (self.repo / ".gitignore").write_text((ROOT / ".gitignore").read_text())
        for name in (f"{RECORD}.tmp", f"{RECORD}.a1b2c3.tmp"):
            with self.subTest(name=name):
                (self.repo / name).write_text("{}\n")
                self.git("add", "--all")
                self.assertEqual([], self.shown_by_git())

    def test_a_temporary_file_that_a_killed_command_left_is_ignored_by_the_projects_gitignore(self) -> None:
        (self.repo / ".gitignore").write_text((ROOT / ".gitignore").read_text())
        result = self.prepare(env=self.write_fault("no_cleanup"))
        self.assertEqual(1, result.returncode)
        self.assertNotEqual([], self.leftovers(), "the planted fault must leave the temporary file, or this case proves nothing")
        self.assertEqual([], self.shown_by_git())


class HookStageTest(unittest.TestCase):
    """Hosted CI runs the manual stage on a checkout with no record, so the full check belongs to the commit stage alone."""

    def test_the_commit_stage_runs_the_full_check_and_the_manual_stage_only_the_untracked_check(self) -> None:
        config: Any = load_yaml((ROOT / ".pre-commit-config.yaml").read_text())
        hooks = {hook["id"]: hook for repo in config["repos"] for hook in repo["hooks"]}
        command = ".venv/bin/python -m scripts.quality.documentation_review"
        for name, mode, stages in (("documentation-review", "check", ["pre-commit"]), ("documentation-review-untracked", "check-untracked", ["manual"])):
            with self.subTest(name=name):
                self.assertEqual((f"{command} {mode}", stages, True), (hooks[name]["entry"], hooks[name]["stages"], hooks[name]["always_run"]))


if __name__ == "__main__":
    unittest.main()

"""The worktree setup and the pinned-tools check, run as the command and as a hook run them, in temporary repositories.

Each case makes a main repository, with ignored ``.venv`` and ``.tools`` folders, and a linked worktree, and runs
``python -m scripts.quality.worktree`` inside it. Failure modes covered here:

- A new worktree is not linked, or is linked to a folder other than the main checkout's.
- A rerun rewrites a link that is already right.
- A link to another folder, or a real folder, is replaced, and the owner's files are lost.
- A source folder that is missing is skipped without a message, or stops the other input from being linked.
- A worktree outside the repository's ``.worktrees`` folder is set up.
- The main checkout is linked to itself.
- A pinned executable that is missing, or not executable, passes the tools check.
- A link that points to another folder, or a real folder, passes the tools check in a worktree.
- A pre-commit or commit-msg hook that pre-commit did not install passes the tools check, a pre-push hook that is not the one of ``make setup`` (also
  one that pre-commit wrote) passes the strict check, or a missing pre-push hook fails the check that is not strict.
- ``setup`` runs the computer's Terraform, from ``PATH``, in place of the pinned one in ``.tools``.
- A pin of ``requirements.txt`` that the environment does not match passes the pin check.
- ``setup`` passes with ``ansible-playbook`` missing, without the pinned Terraform, with a Terraform outside the version that the folders of ``infra``
  require or with an unreadable requirement, or it skips the pin check or the archive check without failing.
- ``setup`` passes when an executable it checks is a directory, which has execute permission too.
- ``setup`` reports a match when the archive check exits non-zero with no message, or crashes on a pin check that prints no readable list.
- ``setup`` takes a text that holds ``required_version`` anywhere but the one pin line of a module's ``versions.tf`` (a comment, an indented or
  top-level line, a second pin, a pin in another file, in a ``.tf.json`` file, in a string or in a heredoc), or a ``versions.tf`` that does not start
  with ``terraform {`` and then the pin line, or a module folder with no ``versions.tf``.
- ``setup`` follows or accepts a symbolic link, to a file or to a folder, under ``infra``.
- ``setup`` ends with a traceback on a pin, or on an installed version, with a number that has more digits than Python converts, instead of
  naming the pin's file and line.
- ``setup`` skips a module below a folder named ``.terraform``, accepts a pin or an installed version with a digit that is not ASCII, finds
  ``versions.tf`` through a path that a case-insensitive disk resolves, opens a Terraform entry that is a named pipe (and hangs), or reports a
  JSON escape at line 1 whatever its line.
- ``setup`` checks only the first pin of several module folders.
- ``setup`` refuses a module of the real ``infra`` folder, or accepts a layout that real Terraform refuses (the reviewer's probes, held in ``PROBES``).
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.process import CompletedProcess, run_command
from scripts.quality import push_hook, worktree
from tests.fast.git_fixture import ROOT, TIMEOUT_SECONDS, TemporaryRepository

HOOK_CONFIG = "default_install_hook_types: [pre-commit, commit-msg]\nrepos: []\n"
VERSIONS = 'terraform {\n  required_version = "~> 1.16.4"\n}\n'
PIN = '  required_version = "~> 1.16.4"'
# The reviewer's probes. Each has a valid ~> 1.16.4 pin, and setup must refuse each on Terraform 1.16.4, as Terraform does or because a requirement hides.
PROBES = {
    "second pin in a one-line terraform block": f'terraform {{\n{PIN}\n}}\nterraform {{ required_version = "~> 1.17.0" }}\n',
    "comment between the name and the equals sign": f'terraform {{\n{PIN}\n}}\nterraform {{\n  required_version /* multi-line\n  */ = "~> 1.17.0"\n}}\n',
    "top-level requirement": f'required_version = "~> 1.16.4"\nterraform {{\n{PIN}\n}}\n',
    "active pin after a heredoc that opens with a non-ASCII marker": (
        f'locals {{\n  a = <<\u00c9ND\n/*\n\u00c9ND\n}}\nterraform {{\n{PIN}\n}}\nterraform {{\n  required_version = "~> 1.17.0"\n}}\n'
    ),
    "commented ~> 1.16.4 above the active ~> 1.17.0": f'/*\nterraform {{\n{PIN}\n}}\n*/\nterraform {{\n  required_version = "~> 1.17.0"\n}}\n',
}
STAND_IN_PYTHON = """#!/bin/sh
here=$(dirname "$0")
case "$1" in
-I)
    cat > /dev/null
    if [ -f "$here/pins_differ" ]; then printf '["a-package: requirements.txt pins 2, the environment has 1"]'
    elif [ -f "$here/pins_garbled" ]; then cat "$here/pins_garbled"
    else printf '[]'; fi
    ;;
-m)
    if [ -f "$here/archives_silent" ]; then exit 1; fi
    if [ -f "$here/archives_differ" ]; then
        echo "gitleaks 8.30.1: the installed binary is missing or differs from the pinned archive" >&2
        exit 1
    fi
    ;;
esac
"""
STAND_IN_TERRAFORM = '#!/bin/sh\nprintf \'{"terraform_version": "%s"}\' "$(cat "$(dirname "$0")/version")"\n'


class WorktreeRepository(TemporaryRepository):
    """A main repository with the two ignored inputs and a linked worktree under ``.worktrees``."""

    def setUp(self) -> None:
        super().setUp()
        (self.repo / ".gitignore").write_text(".venv\n.tools\n/.worktrees/\n")
        (self.repo / ".pre-commit-config.yaml").write_text(HOOK_CONFIG)
        (self.repo / "requirements.txt").write_text("")
        (self.repo / "infra").mkdir()
        (self.repo / "infra" / "versions.tf").write_text(VERSIONS)
        self.git("add", "--all")
        self.git("commit", "--quiet", "-m", "chore: start")
        for name in worktree.INPUTS:
            (self.repo / name).mkdir()
        self.tree = self.repo / ".worktrees" / "fix-x"
        self.git("worktree", "add", "--quiet", "-b", "fix/x", str(self.tree))

    def run_in(self, folder: Path, *args: str) -> CompletedProcess[str]:
        return run_command(sys.executable, ["-m", "scripts.quality.worktree", *args], cwd=folder, env=self.env, timeout=TIMEOUT_SECONDS)

    def make_executables(self) -> None:
        for relative in worktree.PINNED_EXECUTABLES:
            path = self.repo / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("#!/bin/sh\n")
            path.chmod(0o755)

    def install_hooks(self) -> None:
        """What ``make setup`` leaves: the two hooks of ``pre-commit install`` and the project's own pre-push hook, written into this repository alone."""
        run_command(sys.executable, ["-m", "pre_commit", "install"], cwd=self.repo, env=self.env, timeout=TIMEOUT_SECONDS, check=True)
        hook = self.repo / ".git" / "hooks" / "pre-push"
        hook.write_text(push_hook.HOOK_TEXT)
        hook.chmod(0o755)


class LinkTest(WorktreeRepository):
    def test_a_new_worktree_gets_both_inputs_linked_to_the_main_checkout(self) -> None:
        result = self.run_in(self.tree, "link")
        self.assertEqual(0, result.returncode, result.stderr)
        for name in worktree.INPUTS:
            with self.subTest(name=name):
                self.assertTrue((self.tree / name).is_symlink())
                self.assertEqual((self.repo / name).resolve(), (self.tree / name).resolve())
                self.assertIn(f"linked {name}", result.stdout)

    def test_a_rerun_changes_nothing(self) -> None:
        self.run_in(self.tree, "link")
        before = {name: os.readlink(self.tree / name) for name in worktree.INPUTS}
        result = self.run_in(self.tree, "link")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(before, {name: os.readlink(self.tree / name) for name in worktree.INPUTS})
        self.assertIn("unchanged .venv", result.stdout)
        self.assertNotIn("linked", result.stdout.replace("unchanged", ""))

    def test_a_link_to_another_folder_is_refused_and_kept(self) -> None:
        elsewhere = self.repo.parent / "elsewhere"
        elsewhere.mkdir()
        (self.tree / ".venv").symlink_to(elsewhere)
        result = self.run_in(self.tree, "link")
        self.assertEqual(1, result.returncode)
        self.assertEqual(str(elsewhere), os.readlink(self.tree / ".venv"))
        self.assertIn(".venv", result.stderr)
        self.assertTrue((self.tree / ".tools").is_symlink(), "the other input is still linked")

    def test_a_real_folder_is_refused_and_kept(self) -> None:
        (self.tree / ".tools").mkdir()
        (self.tree / ".tools" / "mine.txt").write_text("keep\n")
        result = self.run_in(self.tree, "link")
        self.assertEqual(1, result.returncode)
        self.assertEqual("keep\n", (self.tree / ".tools" / "mine.txt").read_text())
        self.assertIn("already exists and is not a link", result.stderr)
        self.assertNotIn("Traceback", result.stderr)
        self.assertTrue((self.tree / ".venv").is_symlink(), "the other input is still linked")

    def test_a_missing_source_folder_is_named_and_the_other_input_is_linked(self) -> None:
        shutil.rmtree(self.repo / ".tools")
        result = self.run_in(self.tree, "link")
        self.assertEqual(1, result.returncode)
        self.assertIn(f"{self.repo / '.tools'} does not exist", result.stderr)
        self.assertTrue((self.tree / ".venv").is_symlink())
        self.assertFalse((self.tree / ".tools").exists())

    def test_a_worktree_outside_the_worktrees_folder_is_refused(self) -> None:
        outside = self.repo.parent / "outside"
        self.git("worktree", "add", "--quiet", "-b", "fix/y", str(outside))
        result = self.run_in(outside, "link")
        self.assertEqual(1, result.returncode)
        self.assertIn(".worktrees", result.stderr)
        self.assertFalse((outside / ".venv").exists() or (outside / ".venv").is_symlink())

    def test_the_main_checkout_links_nothing(self) -> None:
        result = self.run_in(self.repo, "link")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("main checkout", result.stdout)
        for name in worktree.INPUTS:
            self.assertFalse((self.repo / name).is_symlink())


class ToolsCheckTest(WorktreeRepository):
    def setUp(self) -> None:
        super().setUp()
        self.make_executables()
        self.install_hooks()
        self.run_in(self.tree, "link")

    def test_linked_inputs_and_installed_hooks_pass(self) -> None:
        result = self.run_in(self.tree, "tools", "--strict")
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("verified", result.stdout)

    def test_a_missing_executable_is_named(self) -> None:
        (self.repo / ".tools" / "bin" / "gitleaks").unlink()
        result = self.run_in(self.tree, "tools")
        self.assertEqual(1, result.returncode)
        self.assertIn(".tools/bin/gitleaks", result.stderr)

    def test_a_file_that_is_not_executable_is_named(self) -> None:
        (self.repo / ".venv" / "bin" / "ruff").chmod(0o644)
        result = self.run_in(self.tree, "tools")
        self.assertEqual(1, result.returncode)
        self.assertIn(".venv/bin/ruff", result.stderr)

    def test_a_link_to_another_folder_is_named(self) -> None:
        elsewhere = self.repo.parent / "elsewhere"
        shutil.copytree(self.repo / ".venv", elsewhere)
        (self.tree / ".venv").unlink()
        (self.tree / ".venv").symlink_to(elsewhere)
        result = self.run_in(self.tree, "tools")
        self.assertEqual(1, result.returncode)
        self.assertIn("does not link to the main checkout", result.stderr)

    def test_a_real_folder_in_a_worktree_is_named(self) -> None:
        (self.tree / ".venv").unlink()
        shutil.copytree(self.repo / ".venv", self.tree / ".venv")
        result = self.run_in(self.tree, "tools")
        self.assertEqual(1, result.returncode)
        self.assertIn(".venv", result.stderr)

    def test_a_hook_that_pre_commit_did_not_install_is_named(self) -> None:
        (self.repo / ".git" / "hooks" / "commit-msg").write_text("#!/bin/sh\n")
        result = self.run_in(self.tree, "tools")
        self.assertEqual(1, result.returncode)
        self.assertIn("commit-msg", result.stderr)

    def test_a_missing_pre_push_hook_warns_in_a_commit_and_fails_when_strict(self) -> None:
        (self.repo / ".git" / "hooks" / "pre-push").unlink()
        warned = self.run_in(self.tree, "tools")
        self.assertEqual(0, warned.returncode, warned.stderr)
        self.assertIn("WARN", warned.stderr)
        self.assertIn("pre-push", warned.stderr)
        strict = self.run_in(self.tree, "tools", "--strict")
        self.assertEqual(1, strict.returncode)
        self.assertIn("pre-push", strict.stderr)

    def test_a_pre_push_hook_that_pre_commit_wrote_is_not_the_projects_push_hook(self) -> None:
        hooks = self.repo / ".git" / "hooks"
        (hooks / "pre-push").write_text((hooks / "pre-commit").read_text())
        strict = self.run_in(self.tree, "tools", "--strict")
        self.assertEqual(1, strict.returncode, strict.stdout)
        self.assertIn("the pre-push hook", strict.stderr)

    def test_the_main_checkout_needs_real_folders_and_no_link(self) -> None:
        result = self.run_in(self.repo, "tools", "--strict")
        self.assertEqual(0, result.returncode, result.stderr)
        shutil.rmtree(self.repo / ".tools")
        result = self.run_in(self.repo, "tools")
        self.assertEqual(1, result.returncode)
        self.assertIn(".tools", result.stderr)


class SetupTest(WorktreeRepository):
    """``setup`` in a worktree, with a stand-in interpreter and a stand-in pinned Terraform that answer the checks that need the real tools."""

    def setUp(self) -> None:
        super().setUp()
        self.make_executables()
        self.install_hooks()
        python = self.repo / ".venv" / "bin" / "python"
        python.write_text(STAND_IN_PYTHON)
        python.chmod(0o755)
        ansible = self.repo / ".venv" / "bin" / "ansible-playbook"
        ansible.write_text("#!/bin/sh\n")
        ansible.chmod(0o755)
        self.terraform = self.repo / worktree.TERRAFORM
        self.terraform.write_text(STAND_IN_TERRAFORM)
        self.terraform.chmod(0o755)
        self.terraform_version("1.16.4")
        scratch = tempfile.TemporaryDirectory(prefix="stand_in_")
        self.addCleanup(scratch.cleanup)
        self.on_path = Path(scratch.name)
        self.env["PATH"] = f"{self.on_path}{os.pathsep}/usr/bin{os.pathsep}/bin"

    def terraform_version(self, version: str) -> None:
        (self.terraform.parent / "version").write_text(version)

    def computers_terraform(self, version: str) -> None:
        """A ``terraform`` on ``PATH`` that answers with ``version`` and leaves a mark when it runs."""
        (self.on_path / "version").write_text(version)
        (self.on_path / "terraform").write_text(STAND_IN_TERRAFORM + 'touch "$(dirname "$0")/ran"\n')
        (self.on_path / "terraform").chmod(0o755)

    def setup_tree(self) -> CompletedProcess[str]:
        return self.run_in(self.tree, "setup")

    def assert_refused(self, *messages: str) -> CompletedProcess[str]:
        result = self.setup_tree()
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        for message in messages:
            self.assertIn(message, result.stderr)
        return result

    def test_every_check_passing_verifies_each_step(self) -> None:
        result = self.setup_tree()
        self.assertEqual(0, result.returncode, result.stderr)
        for line in (
            "linked .venv",
            "verified   pinned inputs, executables and Git hooks are in place",
            "verified   .venv/bin/ansible-playbook exists and Terraform satisfies every requirement under infra/",
            "verified   .venv matches the pins in requirements.txt",
            "verified   .tools matches the pinned archives and the privacy and push hooks are installed",
        ):
            self.assertIn(line, result.stdout)

    def test_a_missing_ansible_playbook_is_named(self) -> None:
        (self.repo / ".venv" / "bin" / "ansible-playbook").unlink()
        self.assert_refused(".venv/bin/ansible-playbook")

    def test_an_ansible_playbook_that_is_not_executable_is_named(self) -> None:
        (self.repo / ".venv" / "bin" / "ansible-playbook").chmod(0o644)
        self.assert_refused(".venv/bin/ansible-playbook")

    def test_a_missing_pinned_terraform_is_named_and_the_computers_one_does_not_replace_it(self) -> None:
        self.computers_terraform("1.16.4")
        self.terraform.unlink()
        self.assert_refused(".tools/bin/terraform is missing or not executable")
        self.assertFalse((self.on_path / "ran").exists())

    def test_the_pinned_terraform_is_the_one_that_is_checked_and_the_computers_one_never_runs(self) -> None:
        self.computers_terraform("1.16.4")
        self.terraform_version("1.15.0")
        self.assert_refused("Terraform 1.15.0 does not satisfy ~> 1.16.4", ".tools/bin/terraform")
        self.assertFalse((self.on_path / "ran").exists())
        self.terraform_version("1.16.4")
        self.computers_terraform("1.15.0")
        result = self.setup_tree()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertFalse((self.on_path / "ran").exists())

    def test_a_terraform_outside_the_required_version_is_named(self) -> None:
        for version in ("1.16.3", "1.15.9", "1.17.0", "2.0.0", "1.16.5-dev"):
            with self.subTest(version=version):
                self.terraform_version(version)
                self.assert_refused(f"Terraform {version}", "~> 1.16.4")
        for version in ("1.16.4", "1.16.9"):
            with self.subTest(version=version):
                self.terraform_version(version)
                result = self.setup_tree()
                self.assertEqual(0, result.returncode, result.stderr)

    def test_a_terraform_that_gives_no_version_is_named(self) -> None:
        self.terraform.write_text("#!/bin/sh\necho not json\n")
        self.assert_refused("terraform version -json of .tools/bin/terraform gave no readable")

    def test_a_terraform_that_fails_is_named_although_it_printed_an_allowed_version(self) -> None:
        self.terraform.write_text(STAND_IN_TERRAFORM + "exit 1\n")
        self.assert_refused("terraform version -json of .tools/bin/terraform gave no readable")

    def test_the_version_is_read_without_the_update_check_that_calls_the_network(self) -> None:
        self.terraform.write_text(STAND_IN_TERRAFORM + 'printf "%s" "$CHECKPOINT_DISABLE" > "$(dirname "$0")/checkpoint"\n')
        self.assertEqual(0, self.setup_tree().returncode)
        self.assertEqual("1", (self.terraform.parent / "checkpoint").read_text())

    def test_a_pin_that_the_environment_does_not_match_fails_the_setup(self) -> None:
        (self.repo / ".venv" / "bin" / "pins_differ").write_text("")
        self.assert_refused("a-package: requirements.txt pins 2")

    def test_an_archive_check_that_fails_fails_the_setup(self) -> None:
        (self.repo / ".venv" / "bin" / "archives_differ").write_text("")
        self.assert_refused("gitleaks 8.30.1: the installed binary is missing or differs")

    def test_an_executable_that_is_a_directory_is_named(self) -> None:
        for relative in (*worktree.PINNED_EXECUTABLES, ".venv/bin/ansible-playbook"):
            with self.subTest(relative=relative):
                path = self.repo / relative
                path.unlink()
                path.mkdir(mode=0o755)
                try:
                    self.assertTrue(os.access(path, os.X_OK), "the planted directory must be searchable, or this case proves nothing")
                    self.assert_refused(relative)
                finally:
                    path.rmdir()
                    path.write_text({".venv/bin/python": STAND_IN_PYTHON, worktree.TERRAFORM: STAND_IN_TERRAFORM}.get(relative, "#!/bin/sh\n"))
                    path.chmod(0o755)

    def test_an_archive_check_that_fails_with_no_message_fails_the_setup_with_a_diagnostic(self) -> None:
        (self.repo / ".venv" / "bin" / "archives_silent").write_text("")
        result = self.assert_refused("the archive check exited 1 with no message")
        self.assertNotIn(".tools matches the pinned archives", result.stdout)

    def test_a_pin_check_that_prints_no_readable_list_fails_the_setup_with_a_diagnostic(self) -> None:
        for output in ("not a list", "{}", "0", '""'):
            with self.subTest(output=output):
                (self.repo / ".venv" / "bin" / "pins_garbled").write_text(output)
                result = self.assert_refused("the pin check printed no readable list")
                self.assertNotIn("Traceback", result.stderr)

    def write_infra(self, files: dict[str, str]) -> None:
        """Replace the whole ``infra`` folder of the worktree with ``files``, a path under ``infra`` and its text."""
        shutil.rmtree(self.tree / "infra")
        for name, text in files.items():
            path = self.tree / "infra" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)

    def assert_refused_with(self, path: str, *causes: str) -> CompletedProcess[str]:
        result = self.assert_refused(path, *causes)
        self.assertNotIn("Traceback", result.stderr)
        return result

    def test_a_pin_in_a_module_folder_is_checked_with_the_root_one(self) -> None:
        self.write_infra({"versions.tf": VERSIONS, "modules/host/versions.tf": 'terraform {\n  required_version = "~> 1.17.0"\n}\n'})
        self.assert_refused("Terraform 1.16.4", "~> 1.17.0")

    def test_the_pin_of_every_module_is_checked_and_not_only_the_first(self) -> None:
        self.write_infra({"versions.tf": VERSIONS, "modules/host/versions.tf": 'terraform {\n  required_version = "~> 1.17.0"\n}\n'})
        for version, unmet in (("1.16.4", "~> 1.17.0"), ("1.17.0", "~> 1.16.4")):
            with self.subTest(version=version):
                self.terraform_version(version)
                self.assert_refused(f"Terraform {version}", unmet)

    def test_a_correct_module_passes_with_blank_and_indented_lines_after_the_pin(self) -> None:
        self.write_infra({"versions.tf": '\n\nterraform {\n\n  required_version = "~> 1.16.4"\n\n  backend "s3" {}\n\n  required_providers {}\n}\n'})
        result = self.setup_tree()
        self.assertEqual(0, result.returncode, result.stderr)

    def test_every_module_of_the_real_infra_folder_passes_the_pin_rules(self) -> None:
        floors, problems = worktree.terraform_pins(worktree.Layout(ROOT, ROOT))
        self.assertEqual([], problems)
        self.assertNotEqual(set(), floors, "the real infra folder must hold at least one pin")

    def test_a_module_folder_without_versions_tf_is_refused_with_its_path_and_reason(self) -> None:
        for files in ({"versions.tf": VERSIONS, "modules/host/main.tf": "locals {}\n"}, {"main.tf": "locals {}\n"}):
            with self.subTest(files=files):
                self.write_infra(files)
                folder = "infra/modules/host/" if "modules/host/main.tf" in files else "infra/"
                self.assert_refused_with(folder, "has no versions.tf")

    def test_a_versions_tf_that_does_not_start_with_the_terraform_block_and_the_pin_is_refused_with_its_path_and_reason(self) -> None:
        cases = {
            "an empty block": "terraform {}\n",
            "a comment first": f"# the pin\nterraform {{\n{PIN}\n}}\n",
            "the block on a comment line": f"/* x */ terraform {{\n{PIN}\n}}\n",
            "a trailing space after the brace": f"terraform {{ \n{PIN}\n}}\n",
            "another block first": f"locals {{}}\nterraform {{\n{PIN}\n}}\n",
            "a backend before the pin": f'terraform {{\n  backend "s3" {{}}\n{PIN}\n}}\n',
            "another constraint": 'terraform {\n  required_version = ">= 1.0"\n}\n',
            "no spaces around the equals sign": 'terraform {\n  required_version="~> 1.16.4"\n}\n',
            "a trailing comment on the pin": f"terraform {{\n{PIN} # floor\n}}\n",
            "a tab": 'terraform {\n\trequired_version = "~> 1.16.4"\n}\n',
            "four spaces": 'terraform {\n    required_version = "~> 1.16.4"\n}\n',
            "carriage returns": f"terraform {{\r\n{PIN}\r\n}}\r\n",
            "a one-line block": 'terraform { required_version = "~> 1.16.4" }\n',
        }
        for name, text in cases.items():
            with self.subTest(name=name):
                self.write_infra({"versions.tf": text})
                self.assert_refused_with("infra/versions.tf", "must start with `terraform {`", "pin line")

    def test_a_pin_in_a_comment_or_a_second_pin_or_an_indented_pin_in_versions_tf_is_refused_with_its_line(self) -> None:
        cases = {
            "a comment": (4, f'terraform {{\n{PIN}\n\n  # required_version = "~> 1.16.4"\n}}\n'),
            "a block comment": (4, f"terraform {{\n{PIN}\n  /*\n  required_version\n  */\n}}\n"),
            "a second pin": (3, f'terraform {{\n{PIN}\n  required_version = "~> 1.17.0"\n}}\n'),
            "an indented pin in a nested block": (4, f'terraform {{\n{PIN}\n  cloud {{\n    required_version = "~> 1.16.4"\n  }}\n}}\n'),
            "a top-level pin after the block": (4, f'terraform {{\n{PIN}\n}}\nrequired_version = "~> 1.16.4"\n'),
            "a string": (4, f'terraform {{\n{PIN}\n}}\nlocals {{ a = "required_version" }}\n'),
            "a heredoc": (6, f"terraform {{\n{PIN}\n}}\nlocals {{\n  a = <<EOT\nrequired_version\nEOT\n}}\n"),
        }
        for name, (line, text) in cases.items():
            with self.subTest(name=name):
                self.write_infra({"versions.tf": text})
                self.assert_refused_with(f"infra/versions.tf:{line}", "outside the pin line")

    def test_a_pin_in_another_file_is_refused_with_its_path_line_and_reason(self) -> None:
        cases = {
            "a top-level line": 'required_version = "~> 1.16.4"\n',
            "an indented line": f"terraform {{\n{PIN}\n}}\n",
            "a commented-out line": f"# {PIN.strip()}\n",
            "a longer name": "locals {\n  my_required_version = 1\n}\n",
            "a heredoc at column 0": f"locals {{\n  a = <<EOT\n{PIN.strip()}\nEOT\n}}\n",
            "two on a line": f"{PIN} required_version\n",
        }
        for folder in ("", "modules/host/"):
            for name, text in cases.items():
                with self.subTest(folder=folder, name=name):
                    files = {"versions.tf": VERSIONS, "modules/host/versions.tf": VERSIONS, f"{folder}other.tf": text}
                    self.write_infra(files)
                    self.assert_refused_with(f"infra/{folder}other.tf:", "outside the pin line")

    def test_a_pin_in_a_json_terraform_file_is_refused_also_when_an_escape_spells_its_name(self) -> None:
        for name in ("main.tf.json", "modules/host/override.tf.json"):
            for text in ('{"terraform": {"required_version": "~> 1.16.4"}}\n', '{"terraform": {"required\\u005fversion": "~> 1.17.0"}}\n'):
                with self.subTest(name=name, text=text):
                    self.write_infra({"versions.tf": VERSIONS, "modules/host/versions.tf": VERSIONS, name: text})
                    self.assert_refused_with(f"infra/{name}:1", "required_version")

    def test_each_probe_that_terraform_refuses_or_that_hides_a_pin_is_refused_by_setup(self) -> None:
        for name, text in PROBES.items():
            with self.subTest(name=name):
                self.write_infra({"versions.tf": text})
                self.assert_refused_with("infra/versions.tf")

    def test_a_symlinked_module_folder_is_refused_with_its_path_and_not_followed(self) -> None:
        outside = self.repo / "outside_module"
        outside.mkdir(exist_ok=True)
        (outside / "versions.tf").write_text('terraform {\n  required_version = "~> 1.17.0"\n}\n')
        self.write_infra({"versions.tf": VERSIONS})
        (self.tree / "infra" / "modules").mkdir()
        (self.tree / "infra" / "modules" / "host").symlink_to(outside, target_is_directory=True)
        result = self.assert_refused_with("infra/modules/host", "symbolic link")
        self.assertNotIn("1.17.0", result.stderr, "the target of the link is not read")

    def test_an_infra_folder_without_terraform_files_is_refused(self) -> None:
        self.write_infra({"notes.txt": "nothing\n"})
        self.assert_refused_with("infra/", "has no versions.tf")

    def test_an_infra_folder_that_is_a_symlink_is_refused_and_not_followed(self) -> None:
        shutil.move(self.tree / "infra", self.repo / "moved_infra")
        (self.tree / "infra").symlink_to(self.repo / "moved_infra", target_is_directory=True)
        self.assert_refused_with("infra", "symbolic link")

    def test_a_symlink_to_a_folder_without_terraform_files_is_refused_too(self) -> None:
        self.write_infra({"versions.tf": VERSIONS})
        (self.tree / "infra" / "docs").symlink_to(self.repo / ".tools", target_is_directory=True)
        self.assert_refused_with("infra/docs", "symbolic link")

    def test_a_symlinked_file_is_refused_with_its_path(self) -> None:
        for name in ("versions.tf", "extra.tf", "data.json", "notes.txt"):
            with self.subTest(name=name):
                self.write_infra({"real.tf": VERSIONS, "target.txt": VERSIONS})
                (self.tree / "infra" / name).symlink_to("target.txt")
                self.assert_refused_with(f"infra/{name}", "symbolic link")

    def test_a_dangling_symlink_is_refused_with_its_path(self) -> None:
        self.write_infra({"versions.tf": VERSIONS})
        (self.tree / "infra" / "gone.tf").symlink_to("nowhere.tf")
        self.assert_refused_with("infra/gone.tf", "symbolic link")

    def test_a_module_below_a_terraform_work_folder_name_is_checked_like_any_other(self) -> None:
        self.write_infra({"versions.tf": VERSIONS, ".terraform/demo/versions.tf": 'terraform {\n  required_version = "~> 1.17.0"\n}\n'})
        self.assert_refused("Terraform 1.16.4", "~> 1.17.0")
        self.write_infra({"versions.tf": VERSIONS, ".terraform/demo/main.tf": "locals {}\n"})
        self.assert_refused_with("infra/.terraform/demo/", "has no versions.tf")
        self.write_infra({"versions.tf": VERSIONS, ".terraform/keep.txt": "x\n"})
        (self.tree / "infra" / ".terraform" / "bad").symlink_to("nowhere")
        self.assert_refused_with("infra/.terraform/bad", "symbolic link")

    def test_a_digit_that_is_not_an_ascii_digit_is_refused_in_a_pin_and_in_the_installed_version(self) -> None:
        self.write_infra({"versions.tf": 'terraform {\n  required_version = "~> 1.16.\u0664"\n}\n'})
        self.assert_refused_with("infra/versions.tf:1", "must start with `terraform {`")
        self.write_infra({"versions.tf": VERSIONS})
        self.terraform_version("1.16.\u0664")
        self.assert_refused("Terraform 1.16.\u0664", "~> 1.16.4")

    def test_a_pin_with_more_digits_than_python_converts_is_refused_with_its_path_and_line(self) -> None:
        zeros = "0" * 5000
        for position, version in (("major", f"{zeros}1.16.4"), ("minor", f"1.{zeros}16.4"), ("patch", f"1.16.{zeros}4")):
            with self.subTest(position=position):
                self.write_infra({"versions.tf": f'terraform {{\n  required_version = "~> {version}"\n}}\n'})
                result = self.assert_refused_with("infra/versions.tf:2 pins a version number with too many digits to convert")
                self.assertNotIn(zeros, result.stderr)
                self.assertNotIn("outside the pin line", result.stderr, "the pin line is still the one pin line")

    def test_an_installed_version_with_more_digits_than_python_converts_satisfies_no_pin_and_ends_without_a_traceback(self) -> None:
        self.terraform_version("1.16." + "0" * 5000 + "4")
        result = self.assert_refused("does not satisfy ~> 1.16.4")
        self.assertNotIn("Traceback", result.stderr)

    def test_a_versions_tf_is_found_by_its_exact_name_and_not_by_a_path_that_a_case_insensitive_disk_resolves(self) -> None:
        self.write_infra({"main.tf": "locals {}\n", "VERSIONS.TF": VERSIONS})
        self.assert_refused_with("infra/", "has no versions.tf")

    def test_a_terraform_entry_that_is_not_a_regular_file_is_refused_and_never_opened(self) -> None:
        for name in ("stale.tf", "stale.tf.json", "versions.tf"):
            with self.subTest(name=name):
                self.write_infra({"versions.tf": VERSIONS, "other.tf": "locals {}\n"})
                path = self.tree / "infra" / name
                path.unlink(missing_ok=True)
                os.mkfifo(path)
                self.assert_refused_with(f"infra/{name}", "is not a regular file")

    def test_a_module_folder_that_holds_only_a_json_terraform_file_needs_a_versions_tf(self) -> None:
        self.write_infra({"versions.tf": VERSIONS, "modules/host/main.tf.json": '{"locals": {}}\n'})
        self.assert_refused_with("infra/modules/host/", "has no versions.tf")

    def test_a_json_escape_is_reported_at_the_line_that_holds_it(self) -> None:
        text = '{\n"terraform": {\n"required\\u005fversion": "~> 1.17.0"\n}\n}\n'
        self.write_infra({"versions.tf": VERSIONS, "main.tf.json": text})
        result = self.assert_refused_with("infra/main.tf.json:3", "JSON escape")
        self.assertNotIn("infra/main.tf.json:1", result.stderr)


class PinCheckTest(unittest.TestCase):
    """The environment check against ``requirements.txt``, with the real interpreter of this repository's ``.venv``."""

    python = ROOT / ".venv" / "bin" / "python"

    def installed_pin(self) -> str:
        for line in (ROOT / "requirements.txt").read_text().splitlines():
            if line.startswith("ruff=="):
                return line.split()[0]
        raise AssertionError("requirements.txt pins no ruff")

    def test_the_real_pins_match_the_real_environment(self) -> None:
        self.assertEqual([], worktree.pin_problems(self.python, (ROOT / "requirements.txt").read_text()))

    def test_a_wrong_version_and_a_missing_package_are_named(self) -> None:
        text = "ruff==0.0.1 \\\n    --hash=sha256:00\nno-such-package-here==1.0 \\\n    --hash=sha256:00\n"
        problems = worktree.pin_problems(self.python, text)
        self.assertEqual(2, len(problems), problems)
        self.assertIn("ruff", problems[0])
        self.assertIn("0.0.1", problems[0])
        self.assertIn("no-such-package-here", problems[1])

    def test_a_pin_whose_marker_does_not_apply_is_skipped(self) -> None:
        text = "no-such-package-here==1.0 ; sys_platform == 'no-such-platform' \\\n    --hash=sha256:00\n"
        self.assertEqual([], worktree.pin_problems(self.python, text))

    def test_the_pin_check_does_not_trust_a_name_that_only_looks_pinned(self) -> None:
        self.assertEqual([], worktree.pin_problems(self.python, "# ruff==0.0.1\nruff>=0.0.1\n"))
        self.assertTrue(self.installed_pin().startswith("ruff=="))


if __name__ == "__main__":
    unittest.main()

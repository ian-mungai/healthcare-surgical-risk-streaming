"""No end-to-end runner and no shared module of a run removes an image tag, and the one command of the Silver reconcile SQL smoke check that removes an image
reads the inventory after it.

A run removes no image tag (owner decision B, Dec 15 2026): the tags stay, named in the run's registry file, until the operator's prune command removes them
(``test_image_tag_prune``). This module is the source check that no runner and no shared module of the run names a command that removes or untags an image
(``docker rmi``, ``docker image rm``, ``docker image prune``); the behavioural checks are in ``test_runner_built_images`` and ``test_run_registry``. The runners
stay untracked, so each test skips when its runner is not on this machine. No Docker runs here.

Failure modes covered here:

- A runner removed its image with ``docker rmi`` and read only the exit code, so a tag that stayed (or a removal that exited 1 on a tag that was already
  gone) gave the wrong cleanup verdict. Now no runner removes one.
- The command in the Silver reconcile SQL smoke check ended on the exit code of ``docker image rm``.
"""

from __future__ import annotations

import ast
import unittest
from pathlib import Path

from tests.fast import image_tag

E2E = Path(__file__).resolve().parents[1] / "e2e"
FAST = Path(__file__).resolve().parent
# The shared modules of a run: none of them removes an image tag. The operator's prune command (``image_prune``) is the one place that does.
SHARED = ("run_registry", "admitted_launch", "image_tag", "run_minimal")
REMOVING = (("image", "rm"), ("image", "remove"), ("image", "prune"), ("system", "prune"))


def strings_of(source: str) -> list[str]:
    """The strings that a module holds."""
    return [node.value for node in ast.walk(ast.parse(source)) if isinstance(node, ast.Constant) and isinstance(node.value, str)]


def removing_commands(source: str) -> list[int]:
    """The lines of each list or tuple of words that starts a command removing or untagging an image: ``image rm``, ``image remove``, ``image prune``,
    ``system prune`` or ``rmi``."""
    found = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, (ast.List, ast.Tuple)):
            words = tuple(item.value for item in node.elts[:2] if isinstance(item, ast.Constant) and isinstance(item.value, str))
            if words in REMOVING or words[:1] == ("rmi",):
                found.append(node.lineno)
    return found


class RunnersNeverRemoveWithRmi(unittest.TestCase):
    def test_the_source_check_finds_the_word(self) -> None:
        self.assertIn("rmi", strings_of('run("docker", ["rmi", tag])'))
        self.assertNotIn("rmi", strings_of('run("docker", ["image", "inspect", tag])'))

    def test_no_runner_names_rmi(self) -> None:
        if not E2E.is_dir() or not any(E2E.glob("*.py")):
            self.skipTest("the untracked runners are not on this machine")
        found = {path.stem for path in sorted(E2E.glob("*.py")) if "rmi" in strings_of(path.read_text())}
        self.assertEqual(set(), found, "a runner removes an image with docker rmi: a run keeps its image tags, which only the operator's prune command removes")


class NoRunRemovesAnImage(unittest.TestCase):
    def test_the_source_check_finds_a_removing_command(self) -> None:
        self.assertEqual([1], removing_commands('run(["image", "rm", tag])'))
        self.assertEqual([1], removing_commands('run(("rmi", tag))'))
        self.assertEqual([1], removing_commands('run(["image", "prune", "--all"])'))
        self.assertEqual([], removing_commands('run(["image", "inspect", tag])\nrun(["volume", "rm", name])'))

    def test_no_runner_sends_a_command_that_removes_an_image(self) -> None:
        if not E2E.is_dir() or not any(E2E.glob("*.py")):
            self.skipTest("the untracked runners are not on this machine")
        found = {path.stem: removing_commands(path.read_text()) for path in sorted(E2E.glob("*.py"))}
        self.assertEqual({}, {name: lines for name, lines in found.items() if lines}, "a runner sends a command that removes or untags an image")

    def test_no_shared_module_of_a_run_sends_a_command_that_removes_an_image(self) -> None:
        found = {name: removing_commands((FAST / f"{name}.py").read_text()) for name in SHARED}
        self.assertEqual({}, {name: lines for name, lines in found.items() if lines}, "a shared module of a run removes or untags an image")

    def test_the_module_that_builds_an_image_has_no_function_that_removes_one(self) -> None:
        for name in ("remove_image_tag", "remove_image_and_record", "tried_removal"):
            self.assertFalse(hasattr(image_tag, name), name)

    def test_the_cleaners_table_of_removals_has_no_image_command(self) -> None:
        from tests.fast import run_registry  # noqa: PLC0415 - one use

        self.assertNotIn("image", run_registry.REMOVALS)


class SqlSmokeCommand(unittest.TestCase):
    def test_the_command_reads_the_inventory_after_the_removal_and_ends_on_it(self) -> None:
        module_text = E2E / "silver_reconcile_sql_smoke.py"
        if not module_text.is_file():
            self.skipTest("the untracked runners are not on this machine")
        text = " ".join((ast.get_docstring(ast.parse(module_text.read_text())) or "").split())
        after = text[text.index('docker image rm "$TAG"') :]
        self.assertIn('docker image ls --quiet "$TAG"', after, "the command ends on the exit code of the removal")


if __name__ == "__main__":
    unittest.main()

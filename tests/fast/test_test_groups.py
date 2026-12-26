"""``make test-fast`` and the manual stage of the hooks, which hosted CI runs (``make check``), run the quick group, ``tests/fast``, in 4 processes
(``scripts/quality/parallel_tests.py``). A commit runs no test group, and the push gate runs the quick modules that cover the changed files. The slow group,
``tests/slow`` (Ansible playbook runs, tests that bind a local server, drive a stand-in or take seconds with temporary repositories or child
processes, and the planted workflow faults), runs in 4 processes too, with ``make test-slow`` and in CI as two jobs that
hold one part each. A case of a Git-ignored runner skips in CI, so the cases of the runners that are in ``tests/slow`` run only through ``make test-slow``
where the runners are.

The split is by folder. Accepted limit (owner, Nov 23 2026: "simplest redesign fix", after seven review rounds of an import blocker): no
check stops a quick test from importing or running slow code; the guard is the run time itself, which the hosted hooks job
bounds with its deadline, and review of each change that adds a test.
"""

from __future__ import annotations

import unittest
from pathlib import Path
from typing import Any

from scripts.stack.yaml_text import load_yaml

ROOT = Path(__file__).resolve().parents[2]
QUICK_ARGUMENTS = "-m scripts.quality.parallel_tests tests/fast --workers 4"
# The deadline is below the 200-minute limit of the hosted job, so a slow run ends with the runner's report and not with a job that GitHub cancelled.
SLOW_ARGUMENTS = "-m scripts.quality.parallel_tests tests/slow --workers 4 --deadline 10800$(if $(SHARD), --shard $(SHARD))"


class TestGroupsTest(unittest.TestCase):
    def test_the_manual_stage_and_make_run_the_quick_folder_only_and_a_commit_runs_no_test_group(self) -> None:
        config: Any = load_yaml((ROOT / ".pre-commit-config.yaml").read_text())
        hooks = [hook for repo in config["repos"] for hook in repo["hooks"]]
        groups = [(hook["id"], hook["entry"], hook["stages"]) for hook in hooks if "parallel_tests" in hook["entry"] or "unittest" in hook["entry"]]
        self.assertEqual([("fast-tests", f".venv/bin/python {QUICK_ARGUMENTS}", ["manual"])], groups)
        makefile = (ROOT / "Makefile").read_text()
        self.assertEqual(makefile.split("\ntest-fast:\n", 1)[1].split("\n\n", 1)[0].strip(), f"$(PYTHON) {QUICK_ARGUMENTS}")
        self.assertEqual(makefile.split("\ntest-slow:\n", 1)[1].split("\n\n", 1)[0].strip(), f"$(PYTHON) {SLOW_ARGUMENTS}")

    def test_the_slow_group_is_a_package_that_discovery_finds(self) -> None:
        self.assertTrue((ROOT / "tests" / "slow" / "__init__.py").is_file())
        self.assertTrue(any((ROOT / "tests" / "slow").glob("test_*.py")))

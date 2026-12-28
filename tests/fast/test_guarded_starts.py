"""Every Compose or Docker start in the repository's Python code goes through the one guard function (``compose_guard.start``).

A plain syntax search, not a model: in every tracked Python file outside ``tests``, a call that builds or runs a Docker or Compose command (a call of one
of ``COMMAND_CALLS``, or of a runner whose first argument is the word ``docker``) must not hold a start verb (``START_VERBS``) among its own arguments or
inside a list or tuple among them. The guard's own file is exempt; the files in ``PENDING`` are named with the reason they still start without the guard.
The Ansible side is ``tests/fast/test_start_guard.py``'s search, and the guard's created-container check is ``tests/fast/test_created_check.py``.
"""

from __future__ import annotations

import ast
import subprocess
import unittest

from scripts.project_config import ROOT

GUARD = "scripts/stack/guard/compose_guard.py"
START_VERBS = frozenset({"up", "run", "start", "create", "restart", "unpause", "scale", "watch"})
# The calls that build or run a Docker or Compose command by their own names.
COMMAND_CALLS = frozenset({"compose_arguments", "compose_call", "docker_call", "docker", "stop_arguments"})
# The calls that run any program: they count when their first argument is the word docker.
RUNNERS = frozenset({"run_command", "run", "Popen", "check_output", "check_call", "call"})
# The one-off launchers of the Spark slot use ``docker compose run``, which has no create-only form; how they reach the guard waits for the lead's
# answer (builder report of Dec 5 2026, QUESTION FOR LEAD 2). Each is named here until then.
PENDING = {
    "scripts/stack/spark_run.py": "Spark one-off (compose run) in the Spark slot",
    "scripts/ingestion/record_job.py": "record job one-off (compose run) in the Spark slot",
    "scripts/ingestion/table_checks.py": "table checks one-off (compose run) in the Spark slot",
}


def name_of(node: ast.expr) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return ""


def words(node: ast.expr) -> list[str]:
    """The string constants of an argument: itself, or the items of a list, tuple or starred list."""
    if isinstance(node, ast.Starred):
        return words(node.value)
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    if isinstance(node, (ast.List, ast.Tuple)):
        return [word for item in node.elts for word in words(item)]
    return []


def start_calls(source: str) -> list[int]:
    """The lines of the calls in ``source`` that build or run a Docker or Compose command with a start verb."""
    lines: list[int] = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Call):
            continue
        called = name_of(node.func)
        arguments = [word for argument in node.args for word in words(argument)]
        docker_runner = called in RUNNERS and arguments[:1] == ["docker"]
        if (called in COMMAND_CALLS or docker_runner) and START_VERBS & set(arguments):
            lines.append(node.lineno)
    return lines


def tracked_python() -> list[str]:
    listed = subprocess.run(["git", "ls-files", "-z", "--", "*.py"], cwd=ROOT, capture_output=True, check=True, timeout=60)  # noqa: S607 - git from PATH
    return [name for name in listed.stdout.decode().split("\0") if name and not name.startswith("tests/")]


def problems() -> list[str]:
    found: list[str] = []
    for relative in tracked_python():
        if relative == GUARD or relative in PENDING:
            continue
        found += [f"{relative}:{line}: a Docker or Compose start outside the guard" for line in start_calls((ROOT / relative).read_text())]
    return found


class GuardedStartTest(unittest.TestCase):
    def test_every_python_start_of_the_repository_calls_the_guard(self) -> None:
        self.assertEqual([], problems())

    def test_the_guard_s_users_call_its_start_function(self) -> None:
        for relative in ("scripts/stack/groups.py", "ansible/roles/compose_stack/library/compose_start.py"):
            with self.subTest(relative):
                tree = ast.parse((ROOT / relative).read_text())
                self.assertIn("start", {name_of(node.func) for node in ast.walk(tree) if isinstance(node, ast.Call)})

    def test_each_pending_launcher_still_starts_by_itself(self) -> None:
        """A pending file that no longer starts anything is dropped from the list, so the list never hides a new start in an old file."""
        for relative in PENDING:
            with self.subTest(relative):
                self.assertTrue(start_calls((ROOT / relative).read_text()), f"{relative} starts nothing: remove it from PENDING")

    def test_each_form_of_a_start_is_found(self) -> None:
        for label, source in (
            ("compose arguments", 'compose_arguments(settings, "batch", "up", "--detach")'),
            ("a starred list", 'compose_arguments(settings, profile, *["run", "--no-TTY"], *words)'),
            ("docker by a runner", 'run_command("docker", ["container", "start", name], timeout=5)'),
            ("subprocess", 'subprocess.run(["docker", "compose", "up"])'),
            ("a docker helper", 'docker(["start", identifier], timeout=5, label="x")'),
        ):
            with self.subTest(label):
                self.assertEqual([1], start_calls(source))
        self.assertEqual([], start_calls('docker(["ps", "--all"], timeout=5, label="x")'))


if __name__ == "__main__":
    unittest.main()

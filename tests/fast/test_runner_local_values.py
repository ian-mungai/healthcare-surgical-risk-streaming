"""The local playbooks of the stack runners are given every variable that the tasks they include use.

The deploy role's tasks read variables from four places: the group variables, the defaults of their roles, the tasks themselves (registered results, facts and
loop variables) and the values that the host command gives the playbook. A local run on this computer has no host command, so its runner must give the
playbook those values itself, made from the same sources as the host command's (its own functions), and a variable that a task has begun to use since is
found here, not by a playbook that stops in its first task.

The runners stay untracked, so the tests that need one skip when it is not on this machine. Nothing runs here but the readers of the task files.

Failure modes listed before the code:

1. A task of the deploy role reads a variable that the host command now gives (the heavy-job figure, for one), the runner of a local run gives none, and the
   playbook stops in its first task before it reaches Docker.
2. A runner copies a value of the host command by hand, so the copy drifts.
3. The check that finds the first misses a variable that a task reads only in a condition, in a loop or in an included file.
"""

from __future__ import annotations

import tempfile
import unittest
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import jinja2
import jinja2.nodes
import yaml

from scripts.infra.host import deploy_variables, heavy_memory_variables
from scripts.project_config import ROOT
from tests.fast.runner_import import ABSENT, import_runner, present

CONDITIONS = frozenset({"when", "failed_when", "changed_when", "until"})
INCLUDES = frozenset({"include_tasks", "import_tasks", "ansible.builtin.include_tasks", "ansible.builtin.import_tasks"})
ROLE_INCLUDES = frozenset({"include_role", "import_role", "ansible.builtin.include_role", "ansible.builtin.import_role"})
# What Ansible and Jinja give every template, and the names of values of the playbook's own run.
BUILT_IN = frozenset(
    {
        "item",
        "omit",
        "hostvars",
        "groups",
        "group_names",
        "vars",
        "loop",
        "lookup",
        "query",
        "range",
        "dict",
        "namespace",
        "inventory_hostname",
        "inventory_dir",
        "role_path",
        "role_name",
        "playbook_dir",
        "true",
        "false",
        "none",
        "True",
        "False",
        "None",
    }
)
ENVIRONMENT = jinja2.Environment(autoescape=True)


def strings(node: Any, expression: bool = False) -> Iterator[tuple[str, bool]]:
    """Every text of a parsed task file, and whether it is a bare condition (a value of ``when`` and its kind)."""
    if isinstance(node, str):
        yield node, expression
    elif isinstance(node, list):
        for item in node:
            yield from strings(item, expression)
    elif isinstance(node, dict):
        for key, value in node.items():
            yield from strings(value, expression or key in CONDITIONS or key == "that")


def parsed(text: str, expression: bool) -> jinja2.nodes.Template | None:
    if not expression and "{{" not in text and "{%" not in text:
        return None
    return ENVIRONMENT.parse("{{ " + text + " }}" if expression else text)


def names_in(text: str, expression: bool) -> set[str]:
    """The variables that a text reads: its names, but the ones that the text itself binds."""
    tree = parsed(text, expression)
    if tree is None:
        return set()
    loaded = {node.name for node in tree.find_all(jinja2.nodes.Name) if node.ctx == "load"}
    return loaded - {node.name for node in tree.find_all(jinja2.nodes.Name) if node.ctx in ("store", "param")}


def tested_in(text: str, expression: bool) -> set[str]:
    """The variables that a text tests with ``is defined`` or gives a default: the tasks do not need them given, so they are optional."""
    tree = parsed(text, expression)
    if tree is None:
        return set()
    tested = [node.node for node in tree.find_all(jinja2.nodes.Test) if node.name in ("defined", "undefined")]
    defaulted = [node.node for node in tree.find_all(jinja2.nodes.Filter) if node.name == "default"]
    return {operand.name for operand in [*tested, *defaulted] if isinstance(operand, jinja2.nodes.Name)}


def declared(node: Any) -> set[str]:
    """The names that the tasks of a file give themselves: registered results, set facts, task variables and the loop variables."""
    found: set[str] = set()
    if isinstance(node, list):
        for item in node:
            found |= declared(item)
    elif isinstance(node, dict):
        for key, value in node.items():
            if key == "register" and isinstance(value, str):
                found.add(value)
            elif key in ("set_fact", "ansible.builtin.set_fact", "vars") and isinstance(value, dict):
                found |= {name for name in value if isinstance(name, str) and name != "cacheable"}
            elif key == "loop_var" and isinstance(value, str):
                found.add(value)
            found |= declared(value)
    return found


def top_level_names(path: Path) -> set[str]:
    if not path.is_file():
        return set()
    document = yaml.safe_load(path.read_text())
    return {name for name in document if isinstance(name, str)} if isinstance(document, dict) else set()


def tasks_of(root: Path, role: str, tasks_from: str, seen: set[Path]) -> tuple[set[str], set[str]]:
    """The names that the tasks of ``tasks_from`` in ``role`` read (with the files that they include) and the names that the roles define for them."""
    path = root / "ansible" / "roles" / role / "tasks" / tasks_from
    if path in seen:
        return set(), set()
    seen.add(path)
    document = yaml.safe_load(path.read_text())
    used: set[str] = set()
    defined = declared(document) | top_level_names(root / "ansible" / "roles" / role / "defaults" / "main.yml")
    defined |= top_level_names(root / "ansible" / "roles" / role / "vars" / "main.yml")
    for text, expression in strings(document):
        used |= names_in(text, expression)
        defined |= tested_in(text, expression)

    def follow(node: Any) -> None:
        nonlocal used, defined
        if isinstance(node, list):
            for item in node:
                follow(item)
        elif isinstance(node, dict):
            for key, value in node.items():
                if key in INCLUDES:
                    name = value if isinstance(value, str) else (value or {}).get("file", "")
                    more_used, more_defined = tasks_of(root, role, str(name), seen)
                    used, defined = used | more_used, defined | more_defined
                elif key in ROLE_INCLUDES and isinstance(value, dict):
                    more_used, more_defined = tasks_of(root, str(value["name"]), str(value.get("tasks_from", "main.yml")), seen)
                    used, defined = used | more_used, defined | more_defined
                follow(value)

    follow(document)
    return used, defined


def missing_variables(root: Path, steps: list[tuple[str, str]], provided: set[str]) -> set[str]:
    """The variables that the tasks of ``steps`` (a role and a task file each) read and that no group variable, default, task or ``provided`` name gives."""
    used: set[str] = set()
    defined = top_level_names(root / "ansible" / "group_vars" / "all.yml") | set(provided)
    seen: set[Path] = set()
    for role, step in steps:
        more_used, more_defined = tasks_of(root, role, step, seen)
        used, defined = used | more_used, defined | more_defined
    return {name for name in used - defined - BUILT_IN if not name.startswith("ansible_")}


class TheChecker(unittest.TestCase):
    """The reader of the task files finds a variable that nothing gives, wherever a task reads it."""

    def role(self, tasks: str, defaults: str = "") -> Path:
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="local_values_test_"))).resolve()
        role = root / "ansible" / "roles" / "demo"
        (role / "tasks").mkdir(parents=True)
        (role / "tasks" / "main.yml").write_text(tasks)
        (root / "ansible" / "group_vars").mkdir(parents=True)
        (root / "ansible" / "group_vars" / "all.yml").write_text("from_group: 1\n")
        if defaults:
            (role / "defaults").mkdir()
            (role / "defaults" / "main.yml").write_text(defaults)
        return root

    def test_a_variable_in_a_content_a_condition_a_loop_or_an_included_file_is_found(self) -> None:
        root = self.role(
            "- ansible.builtin.copy:\n    dest: /x\n    content: '{{ in_content }}'\n"
            "- ansible.builtin.command: {argv: [a]}\n  when: in_condition == 1 and from_group\n"
            "- ansible.builtin.debug: {msg: x}\n  loop: '{{ in_loop }}'\n"
            "- ansible.builtin.include_tasks: more.yml\n"
        )
        (root / "ansible" / "roles" / "demo" / "tasks" / "more.yml").write_text("- ansible.builtin.debug:\n    msg: '{{ in_included }}'\n")
        self.assertEqual({"in_content", "in_condition", "in_loop", "in_included"}, missing_variables(root, [("demo", "main.yml")], set()))

    def test_a_variable_that_a_task_tests_or_defaults_is_optional_and_one_that_it_only_reads_is_not(self) -> None:
        root = self.role(
            "- ansible.builtin.debug: {msg: '{{ only_tested }}'}\n  when: only_tested is defined\n"
            "- ansible.builtin.debug: {msg: '{{ only_defaulted | default(1) }}'}\n"
            "- ansible.builtin.debug: {msg: '{{ only_read }}'}\n"
        )
        self.assertEqual({"only_read"}, missing_variables(root, [("demo", "main.yml")], set()))

    def test_a_variable_that_a_source_gives_is_not_missing(self) -> None:
        root = self.role(
            "- ansible.builtin.stat: {path: '{{ given }}'}\n  register: found\n"
            "- ansible.builtin.debug: {msg: '{{ found.stat.gid }} {{ from_group }} {{ fallback }}'}\n"
            "- ansible.builtin.debug: {msg: '{{ item }}'}\n  loop: '{{ provided }}'\n",
            "fallback: 1\n",
        )
        self.assertEqual({"given"}, missing_variables(root, [("demo", "main.yml")], {"provided"}))


@unittest.skipUnless(present("stack_postgres"), ABSENT)
class StackPostgresLocalPlaybook(unittest.TestCase):
    def test_every_variable_that_the_included_tasks_read_is_given_by_a_source(self) -> None:
        module: Any = import_runner("stack_postgres")
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="local_values_test_"))).resolve()
        provided = {*module.local_owner_variables(scratch), *module.local_variables(scratch / "platform", "stack_postgres_0a1b2c3d", 5432)}
        provided |= {"compose_stack_command", "compose_stack_start_services"}
        steps = [("compose_stack", step) for step, _ in module.LOCAL_STEPS]
        self.assertEqual(set(), missing_variables(ROOT, steps, provided))

    def test_the_values_of_the_host_command_are_made_by_its_own_functions(self) -> None:
        module: Any = import_runner("stack_postgres")
        values = module.host_command_values()
        self.assertTrue(set(heavy_memory_variables("run1", {"values": {"outputs": {"heavy_memory_mib": {"value": 7}}}}, 7)) <= set(values))
        self.assertTrue(set(deploy_variables(module.STAND_IN_CONFIGURATION, "0" * 40)) <= set(values))
        self.assertIsInstance(values["compose_stack_heavy_memory_mib"], int)
        self.assertGreater(values["compose_stack_heavy_memory_mib"], 0)


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class SecretSinksLocalPlaybook(unittest.TestCase):
    def test_every_variable_that_the_included_tasks_read_is_given_by_a_source(self) -> None:
        module: Any = import_runner("secret_sinks")
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="local_values_test_"))).resolve()
        ports = {"postgres": 5432, "openbao": 8200, "grafana": 3000, "nessie": 19120}
        provided = set(module.local_variables(scratch, scratch / "platform", "p2-sinks-0a1b2c3d", ports)) | {
            "compose_stack_command",
            "compose_stack_start_services",
        }
        steps = [
            (role, tasks_from)
            for role, tasks_from, _ in [*module.PASS_ONE, ("openbao", "prepare.yml", {}), ("compose_stack", "start.yml", {}), ("openbao", "bootstrap.yml", {})]
        ]
        self.assertEqual(set(), missing_variables(ROOT, steps, provided))


if __name__ == "__main__":
    unittest.main()

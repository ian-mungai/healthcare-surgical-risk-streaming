"""The project profile's access key is not placed on the host for Airbyte any more, and no deployment file takes an AWS key.

Airbyte's destination takes AIStor's own static key, which the AIStor step makes on the host. These cases hold that nothing under ``ansible`` exports or names
the project profile's key, that the key files of the earlier release are named only where the deploy removes them, and that no task passes a key as an
argument.
"""

from __future__ import annotations

import ast
import json
import re
import tempfile
import unittest
from pathlib import Path
from typing import Any

from scripts.project_config import ROOT
from scripts.stack.yaml_text import load_yaml

# The two key files of the earlier release, by their path (``<folder>/airbyte/...`` and ``<folder>/airbyte_api/...``) or by a join of their name to a folder.
# A bare field of the same name (the S3 connectors' configuration) is not a file.
RETIRED_KEY_FILE = re.compile(r"/airbyte(?:_api)?/aws_(?:secret_access_key|access_key_id)\b|/\s*[\"']aws_(?:secret_access_key|access_key_id)[\"']")
# A YAML or template file of the deployment holds no connector field, so the name alone is a use there: in a variable that a path takes, or joined in Jinja.
RETIRED_KEY_NAME = re.compile(r"\baws_(?:secret_access_key|access_key_id)\b")


# A mapping's lookup of a field by its name (``configuration.get("aws_secret_access_key")``) reads a connector field and is no path.
FIELD_LOOKUPS = frozenset({"get", "pop", "setdefault"})


def python_key_uses(text: str) -> bool:
    """Whether Python code uses an old key file's name where a path takes it: as an operand of ``/``, as an argument of a call, assigned to a name or as the
    source of a loop, which a path can then take, alone or in a tuple or list; a set, or a name that a set is assigned to, is a loop's source too. A connector
    field of the same name is a dictionary's key or value, a member of a set that is no loop's source, or the field that a mapping's lookup (``get``,
    ``pop``, ``setdefault``) names, and is not a use. Code that does not parse is taken as a use."""
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return True

    def named(node: ast.AST | None) -> bool:
        return isinstance(node, ast.Constant) and isinstance(node.value, str) and RETIRED_KEY_NAME.fullmatch(node.value) is not None

    def holds(node: ast.AST | None) -> bool:
        return named(node) or (isinstance(node, (ast.Tuple, ast.List)) and any(holds(item) for item in node.elts))

    def set_holds(node: ast.AST | None) -> bool:
        """A set literal, or a ``set`` or ``frozenset`` call, that holds an old key file's name."""
        if isinstance(node, ast.Set):
            return any(holds(item) for item in node.elts)
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in ("set", "frozenset")):
            return False
        return any(holds(item) or set_holds(item) for item in node.args)

    # A name that a set of an old key file's name is assigned to: a loop over that name takes each member as a loop over the set itself does.
    set_names = {
        target.id
        for node in ast.walk(tree)
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and set_holds(node.value)
        for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
        if isinstance(target, ast.Name)
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div) and (named(node.left) or named(node.right)):
            return True
        if isinstance(node, ast.Call):
            lookup = isinstance(node.func, ast.Attribute) and node.func.attr in FIELD_LOOKUPS
            if any(holds(item) for item in [*node.args[1 if lookup else 0 :], *(keyword.value for keyword in node.keywords)]):
                return True
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and holds(node.value):
            return True
        # A loop takes each member of a set as it takes each item of a tuple or a list, so a set, or a name it is assigned to, is a source of names there.
        if isinstance(node, (ast.For, ast.comprehension)) and (
            holds(node.iter) or set_holds(node.iter) or (isinstance(node.iter, ast.Name) and node.iter.id in set_names)
        ):
            return True
    return False


def key_pattern(path: Path) -> re.Pattern[str]:
    return RETIRED_KEY_NAME if path.suffix in (".yml", ".yaml", ".j2") else RETIRED_KEY_FILE


def tasks_of(document: Any) -> list[dict[str, Any]]:
    """Every task of a task list, with the tasks inside blocks, rescues and always sections."""
    found: list[dict[str, Any]] = []
    for task in document if isinstance(document, list) else []:
        if isinstance(task, dict):
            found.append(task)
            for section in ("block", "rescue", "always"):
                found.extend(tasks_of(task.get(section)))
    return found


def retired_key_uses(path: Path) -> list[str]:
    """Where a file places or reads an old key file: any mention of its path, or in a YAML or template file of its name, except in a task that removes
    it (``ansible.builtin.file`` with ``state: absent``). A file that cannot be read as tasks (a variables file among them) is taken whole."""
    text = path.read_text()
    pattern = key_pattern(path)
    if path.suffix == ".py" and python_key_uses(text):
        return [f"{path.name}: names an old key file where a path takes it"]
    if not pattern.search(text):
        return []
    if path.suffix not in (".yml", ".yaml"):
        return [f"{path.name}: names an old key file"]
    try:
        tasks = tasks_of(load_yaml(text))
    except Exception:
        return [f"{path.name}: names an old key file"]
    uses = []
    for task in tasks:
        own = {key: value for key, value in task.items() if key not in ("block", "rescue", "always")}
        if pattern.search(json.dumps(own)):
            removal = own.get("ansible.builtin.file")
            if not (isinstance(removal, dict) and removal.get("state") == "absent"):
                uses.append(f"{path.name}: {own.get('name', 'a task')} places or reads an old key file")
    return uses or ([] if tasks else [f"{path.name}: names an old key file"])


class NoKeyInAnsibleTest(unittest.TestCase):
    def files(self) -> list[Path]:
        return sorted(
            path
            for path in (ROOT / "ansible").rglob("*")
            if path.is_file() and path.suffix in (".yml", ".py", ".j2", ".cfg", ".yaml") and "__pycache__" not in path.parts
        )

    def test_no_file_under_ansible_refers_to_the_export_or_the_key_values(self) -> None:
        for forbidden in ("export-credentials", "airbyte_aws_profile", "airbyte_aws_cli", "airbyte_aws_key", "aws_key.yml"):
            with self.subTest(forbidden=forbidden):
                self.assertEqual([], [str(path.relative_to(ROOT)) for path in self.files() if forbidden in path.read_text()])

    def test_no_file_of_the_airbyte_deployment_names_the_fields_of_an_exported_credential(self) -> None:
        """The credential helper of the workload roles reads other credentials (its own role sessions), and so does the one session check that it shares with
        the deploy's sign-in check, which names the fields for both; every other file is held to this."""
        shared = ROOT / "ansible" / "roles" / "secret_files" / "module_utils" / "sts_session.py"
        for forbidden in ("AccessKeyId", "SecretAccessKey", "SessionToken"):
            with self.subTest(forbidden=forbidden):
                held = [path for path in self.files() if "workload_access" not in path.parts and path != shared]
                self.assertEqual([], [str(path.relative_to(ROOT)) for path in held if forbidden in path.read_text()])

    def test_the_old_key_files_are_placed_or_read_nowhere_and_named_only_where_an_earlier_copy_is_removed(self) -> None:
        self.assertEqual([], [use for path in self.files() for use in retired_key_uses(path)])
        holders = {path.name for path in self.files() if key_pattern(path).search(path.read_text())}
        self.assertEqual({"retire_project_key.yml", "remove_record_route.yml"}, holders)

    def test_the_guard_finds_a_placement_or_a_read_of_an_old_key_file_and_not_a_connector_field_of_the_same_name(self) -> None:
        """The connector's configuration has fields named like the old files (``aws_secret_access_key``): the guard is held to the files' paths."""
        planted = {
            "placement.yml": ('- ansible.builtin.copy:\n    content: x\n    dest: "{{ d }}/airbyte/aws_secret_access_key"\n', True),
            "read.yml": ('- ansible.builtin.slurp:\n    src: "{{ d }}/airbyte_api/aws_access_key_id"\n', True),
            "lookup.yml": ("- ansible.builtin.set_fact:\n    v: \"{{ lookup('file', d ~ '/airbyte/aws_secret_access_key') }}\"\n", True),
            "joined.py": ('value = (Path(folder) / "aws_secret_access_key").read_text()\n', True),
            "removal.yml": (
                '- ansible.builtin.file:\n    path: "{{ item }}"\n    state: absent\n  loop:\n    - "{{ d }}/airbyte/aws_secret_access_key"\n',
                False,
            ),
            "variable.yml": (
                "- ansible.builtin.set_fact:\n    old_name: aws_secret_access_key\n"
                '- ansible.builtin.copy:\n    content: x\n    dest: "{{ d }}/airbyte/{{ old_name }}"\n',
                True,
            ),
            "task_vars.yml": (
                '- ansible.builtin.copy:\n    content: x\n    dest: "{{ d }}/airbyte/{{ old_name }}"\n  vars:\n    old_name: aws_access_key_id\n',
                True,
            ),
            "group_vars.yml": ("old_name: aws_secret_access_key\n", True),
            "jinja_join.yml": ("- ansible.builtin.copy:\n    content: x\n    dest: \"{{ d ~ '/airbyte/' ~ 'aws_secret_access_key' }}\"\n", True),
            "field.py": ('FIELDS = {"aws_access_key_id": "anonymous", "aws_secret_access_key": "anonymous"}\n', False),
            "nested_field.py": ('KEYS = {"credentials.aws_secret_access_key": "aws_secret_access_key"}\n', False),
            "field_set.py": ('CREDENTIALS = frozenset({"aws_access_key_id", "aws_secret_access_key"})\n', False),
            "assigned.py": ('old_name = "aws_secret_access_key"\nvalue = (Path(folder) / old_name).read_text()\n', True),
            "annotated.py": ('OLD: str = "aws_access_key_id"\n', True),
            "call.py": ('value = open(os.path.join(folder, "aws_access_key_id")).read()\n', True),
            "keyword.py": ('value = Path(folder).joinpath(name="aws_secret_access_key")\n', True),
            "unparsed.py": ('value = (Path(folder) / "aws_secret_access_key"\n', True),
            "tuple_loop.py": ('for name in ("aws_secret_access_key",):\n    (Path(folder) / name).read_text()\n', True),
            "set_loop.py": ('for name in {"aws_secret_access_key"}:\n    (Path(folder) / name).read_text()\n', True),
            "set_comprehension.py": ('paths = [Path(folder) / name for name in {"aws_access_key_id"}]\n', True),
            "set_assigned_loop.py": ('names = {"aws_secret_access_key"}\nfor name in names:\n    (Path(folder) / name).read_text()\n', True),
            "frozenset_assigned_loop.py": ('NAMES = frozenset({"aws_access_key_id"})\npaths = [Path(folder) / name for name in NAMES]\n', True),
            "frozenset_loop.py": ('for name in frozenset(["aws_access_key_id"]):\n    (Path(folder) / name).read_text()\n', True),
            "field_set_member.py": ('FIELDS = frozenset({"aws_access_key_id"})\nfound = [name for name in configuration if name in FIELDS]\n', False),
            "tuple_assigned.py": ('NAMES = ("aws_access_key_id", "aws_secret_access_key")\n', True),
            "list_argument.py": ('paths = map(Path(folder).joinpath, ["aws_access_key_id"])\n', True),
            "comprehension.py": ('paths = [Path(folder) / name for name in ["aws_secret_access_key"]]\n', True),
            "lookup.py": ('value = configuration.get("aws_secret_access_key")\n', False),
            "removed_field.py": ('configuration.pop("aws_access_key_id", None)\nconfiguration.setdefault("aws_secret_access_key", "")\n', False),
            "lookup_default.py": ('value = configuration.get("role", "aws_secret_access_key")\n', True),
        }
        with tempfile.TemporaryDirectory() as scratch:
            for name, (text, flagged) in planted.items():
                with self.subTest(name):
                    path = Path(scratch) / name
                    path.write_text(text)
                    self.assertEqual(flagged, bool(retired_key_uses(path)))

    def test_no_deployment_file_names_the_project_profile_in_the_airbyte_role(self) -> None:
        for path in sorted((ROOT / "ansible" / "roles" / "airbyte").rglob("*")):
            if path.is_file() and path.suffix in (".yml", ".py", ".j2", ".yaml"):
                with self.subTest(file=path.name):
                    self.assertNotRegex(path.read_text(), r"AWS_PROFILE|project profile's (?:access )?key is placed|export-credentials")

    def test_no_task_or_module_of_the_role_takes_a_key_as_an_argument(self) -> None:
        for path in (ROOT / "ansible" / "roles" / "airbyte" / "tasks").glob("*.yml"):
            with self.subTest(task_file=path.name):
                self.assertNotRegex(path.read_text(), r"(?i)\b(secret_access_key|access_key_id|exported)\b\s*:")

    def test_the_launcher_has_no_ansible_setting_guard_because_ansible_never_holds_the_key(self) -> None:
        text = (ROOT / "scripts" / "infra" / "host.py").read_text()
        for gone in ("refuse_unsafe_ansible_settings", "UNSAFE_ANSIBLE_SETTINGS", "FALSE_SETTING_VALUES"):
            self.assertNotIn(gone, text)


if __name__ == "__main__":
    unittest.main()

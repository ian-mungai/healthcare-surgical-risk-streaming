"""The playbooks of the EC2 host and of an existing machine are the same playbooks: only the listed tasks read the target.

``deploy_target`` (``host`` by default, ``vm`` in ``ansible/inventory_vm.yml``) marks the parts that exist on EC2 alone and the ownership check of an existing
machine. No other variable divides the two: the slice switches of the self-host migration went with the slices that replaced the AWS parts. The list below is
closed: a task, a role entry of a play, a play or a file that reads the target and is not listed, a listed one whose condition changed and a host task that
moved under a condition each fail a test, so the EC2 path cannot lose a task unseen.

Every read of this module takes the one extracted snapshot of the check run (``tests/fast/git_fixture.py``, ``staged_snapshot``): the files that the index
holds (the index that a commit hook names), written byte for byte to a scratch folder, so a change that is not staged is never read. The count is Ansible's
own: ``tests/fast/ansible_load.py`` loads each playbook of the snapshot with Ansible's parser and loads each dynamic include with the code of Ansible's
strategy, so Ansible resolves every include form and path, and a file that two includes load counts twice. Each load of a watched task is compared, by its
file, its name and the conditions that Ansible applies to it, with the loads that the list admits, which this module fixes and never reads from the files
under test. The count refuses every form that it does not read and names its path and line, never the text (``tests/fast/scan_forms.py``): an include that
loops or whose target is a template, a file that Ansible does not load or that lies outside the snapshot, any error of Ansible, a tracked symbolic link, a
.gitattributes rule that changes a file's text, two staged paths that differ only by case, a file under ``ansible/`` that is not UTF-8 text and a tracked
YAML file that the strict loader does not load.
"""

from __future__ import annotations

import copy
import json
import os
import re
import sys
import tempfile
import traceback
import unittest
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast
from unittest import mock

import jinja2

from scripts.infra import vm_deploy
from scripts.infra.host import workload_variables
from scripts.process import run_command
from scripts.project_config import ROOT
from tests.fast.git_fixture import ScanRefusal, clean_git_env, git_in, listed_files, staged_snapshot
from tests.fast.read_audit import run_tool
from tests.fast.scan_forms import text_of, yaml_documents
from tests.fast.snapshot_gate import ABSOLUTE, OUTSIDE, gate
from tests.fast.tool_answers import DEFAULT_HOST, MACHINE_HOST, compose_model, declared_of, host_variables, inventory_layers

ANSIBLE = ROOT / "ansible"
TARGET = "deploy_target"
NAMES = (TARGET,)
GUARD_TASK = "Load the metadata guard, which only an EC2 host has"
REMAINING_TASK = "Start the remaining services, except the lake, orchestration, storage and stream services, and wait for their health"
MARKER_READ = "Read the ownership marker of an existing machine"
MARKER_REFUSAL = "Refuse an existing machine that this deploy does not own"
DOCKER_ROLE = "roles/docker/tasks/main.yml"
# No role of the deploy has a handler file, so a case that needs one plants it.
HANDLERS = "roles/docker/handlers/main.yml"
HANDLER = "- name: Planted handler\n  ansible.builtin.debug:\n    msg: planted\n"
DOCKER_CHECK = "roles/docker/tasks/inventory.yml"
CHECK_BEFORE_CONFIGURATION = "Refuse a container that is not this deploy's before the role writes any configuration"
CHECK_BEFORE_PACKAGES = "Refuse a container that is not this deploy's before the Docker packages can restart Docker"
CHECK_BEFORE_RESTART = "Refuse a container that is not this deploy's before a changed configuration restarts Docker"
PACKAGES_TASK = "Install the pinned Docker packages"
RESTART_TASK = "Apply a changed Docker configuration before the checks"
# (file, task name): (the condition of its ``when``, whether the task runs on the EC2 host)
CONDITIONS = {
    ("roles/metadata_guard/tasks/main.yml", GUARD_TASK): ("deploy_target != 'vm'", True),
    ("host.yml", MARKER_READ): ("deploy_target == 'vm'", False),
    ("host.yml", MARKER_REFUSAL): ("deploy_target == 'vm'", False),
    (DOCKER_ROLE, CHECK_BEFORE_CONFIGURATION): ("deploy_target == 'vm'", False),
    (DOCKER_ROLE, CHECK_BEFORE_PACKAGES): ("deploy_target == 'vm'", False),
    (DOCKER_ROLE, CHECK_BEFORE_RESTART): ("deploy_target == 'vm'", False),
}
# Every file under ansible/ that names the target. Each is listed so that a template, a module or a file of a role cannot read it unseen.
FILES = {
    "group_vars/all.yml",
    "inventory_vm.yml",
    "host.yml",
    "roles/metadata_guard/tasks/main.yml",
    DOCKER_ROLE,
}
METADATA_GUARD_TASKS = [
    "Create the metadata guard configuration folder",
    "List the services that may reach instance metadata",
    "Install the metadata guard loader",
    "Install the metadata guard's boot unit",
    "Create a drop-in folder for each allowed service",
    "Load the table again whenever an allowed service starts, because its cgroup is new",
    "Make the container runtimes require the metadata guard",
    "Enable the metadata guard at boot",
    "Load the metadata guard now",
    "List the loaded table",
    "Check the metadata guard is loaded",
]
WORKLOAD_FILE = "roles/workload_access/tasks/main.yml"
FOLDER_TASK = "Create the folder of each workload's credentials for its group"
HELPER_TASK = "Install the credential helper"
WORKLOAD_TASKS = [
    "Create one group for each workload",
    "Create the workload access configuration folder",
    FOLDER_TASK,
    "List the workloads, the AIStor address and the OpenBao sign-in for the credential helper",
    "Write the client configuration that a workload mounts beside its credentials",
    "Install the session check that the credential helper shares with the deploy's sign-in check",
    HELPER_TASK,
    "Install the credential helper's service",
    "Install the credential helper's timer",
    "Start the timer now and at boot",
]
# Tasks that run on both kinds of machine and read no condition, watched so that a condition or a second copy of one is found: (file, task name).
WATCHED = (("roles/compose_stack/tasks/deploy.yml", REMAINING_TASK), *((WORKLOAD_FILE, name) for name in WORKLOAD_TASKS))
# The tasks inside each listed block, in order: each runs only under the block's condition.
BLOCK_MEMBERS = {
    ("roles/metadata_guard/tasks/main.yml", GUARD_TASK): METADATA_GUARD_TASKS,
}


LOADER = Path(__file__).with_name("ansible_load.py")
LOAD_SECONDS = 120
# The documents of each blob and Ansible's loads of each snapshot, kept for the run.
PARSED: dict[tuple[str, str], list[Any]] = {}
LOADS: dict[Path, list[dict[str, Any]]] = {}
GROUPS: dict[tuple[Path, str, str], list[str]] = {}


def snapshot_entries() -> tuple[Path, dict[str, str]]:
    """The extracted snapshot of the repository of ``ANSIBLE`` (``staged_snapshot``) and the blob of each of its files: the one tree that the count and
    every read of this module take, so a change that is not staged is never read."""
    return staged_snapshot(ANSIBLE.parent)


def snapshot() -> Path:
    """The extracted snapshot (``snapshot_entries``) after the boundary gate (``snapshot_gate.gate``) passed the whole tree: no reader of it starts on a
    snapshot that names a path outside itself."""
    tree = snapshot_entries()[0]
    gate(tree)
    return tree


def snapshot_bytes(relative: str) -> bytes:
    """The bytes that the index holds for ``relative`` (to ``ansible/``), refused when the index does not hold it."""
    path = snapshot() / ANSIBLE.name / relative
    if not path.is_file():
        raise ScanRefusal(f"{relative}: a file that the index does not hold, which the scan does not read")
    return path.read_bytes()


def documents(relative: str) -> list[Any]:
    """Every document of the tracked YAML file ``relative`` (to ``ansible/``), as the index holds it; text that ``yaml_documents`` refuses is refused by its
    path and line. A blob is loaded once, and each call returns its own copy."""
    _, blobs = snapshot_entries()
    blob = blobs.get(os.path.normpath(f"{ANSIBLE.name}/{relative}"))
    key = (relative, blob or "")
    if blob is None or key not in PARSED:
        PARSED[key] = yaml_documents(relative, snapshot_bytes(relative))
    return copy.deepcopy(PARSED[key])


def document(relative: str) -> Any:
    """The one document of ``relative``, or ``None`` for an empty file. A file of several documents is refused: Ansible reads one."""
    found = documents(relative)
    if len(found) > 1:
        raise ScanRefusal(f"{relative}: {len(found)} YAML documents where one is read")
    return found[0] if found else None


def tracked() -> list[str]:
    """The files under ``ansible/`` that Git tracks, relative to it: an ignored file such as a local overlay is never read, and a link or an attribute
    rule that changes the text of one is refused (``index_entries``)."""
    return sorted(name.removeprefix(f"{ANSIBLE.name}/") for name in snapshot_entries()[1] if name.startswith(f"{ANSIBLE.name}/"))


def yaml_files() -> list[str]:
    """Every tracked YAML file (``.yml`` or ``.yaml``) of the repository, relative to ``ansible/`` (``../`` before a file outside it)."""
    return sorted(os.path.relpath(ANSIBLE.parent / name, ANSIBLE) for name in snapshot_entries()[1] if name.endswith((".yml", ".yaml")))


def is_playbook(content: object) -> bool:
    return isinstance(content, list) and any(
        isinstance(item, dict) and ({"hosts", "import_playbook", "ansible.builtin.import_playbook"} & set(item)) for item in content
    )


def playbooks() -> list[str]:
    """The tracked YAML files of one document that holds plays. Every tracked YAML file is loaded, document by document, by the strict reader, so one that
    does not load is refused wherever it stands."""
    found = []
    for name in yaml_files():
        content = documents(name)
        if len(content) == 1 and is_playbook(content[0]):
            found.append(name)
    return found


def loader_environment(tree: Path) -> dict[str, str]:
    """Ansible's settings for the load: the snapshot's own ``ansible.cfg``, its home and temporary folders in the snapshot and a repeated mapping key as an
    error."""
    folder = tree / ANSIBLE.name
    settings = folder / "ansible.cfg"
    return {
        "PATH": "/usr/bin:/bin",
        "HOME": str(tree),
        "ANSIBLE_CONFIG": str(settings) if settings.is_file() else os.devnull,
        "ANSIBLE_HOME": str(tree / ".ansible_home"),
        "ANSIBLE_LOCAL_TEMP": str(tree / ".ansible_home" / "tmp"),
        "ANSIBLE_DUPLICATE_YAML_DICT_KEY": "error",
        "ANSIBLE_NOCOLOR": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
    }


def loads() -> list[dict[str, Any]]:
    """Every play, role entry, named block and task that Ansible's own loader loads for the playbooks of the snapshot, once for each time it loads it
    (``tests/fast/ansible_load.py``), each with its file relative to ``ansible/``, its line, its name, the conditions that Ansible applies to it and its
    own keys. The boundary gate (``snapshot_gate.gate``) runs first, so Ansible never reads a path outside the snapshot. A form that the loader refuses, or
    any error of Ansible, is a refusal that names a file and line; Ansible's own messages are never shown."""
    tree = snapshot()
    gate(tree)
    if tree not in LOADS:
        LOADS[tree] = cast(list[dict[str, Any]], load_answer(tree, [], {"loaded"})["loaded"])
    return LOADS[tree]


def host_groups(inventory: str, host: str) -> list[str]:
    """The groups of ``host`` of the inventory ``ansible/<inventory>`` of the snapshot, in the order that Ansible's variable manager merges their
    variables, the strongest first (``tests/fast/ansible_load.py --groups``)."""
    tree = snapshot()
    gate(tree)
    key = (tree, inventory, host)
    if key not in GROUPS:
        GROUPS[key] = [str(group) for group in load_answer(tree, ["--groups", inventory, host], {"loaded", "groups"})["groups"]]
    return GROUPS[key]


def load_answer(tree: Path, options: list[str], keys: set[str]) -> dict[str, Any]:
    """The loader's answer for the playbooks of ``tree`` with the options ``options``, which holds ``keys``; a refusal names a file and line."""
    names = playbooks()
    if not names:
        return {"loaded": [], "host": {}}
    result = run_tool(
        sys.executable,
        ["-I", str(LOADER), str(tree / ANSIBLE.name), *options, *names],
        cwd=tree / ANSIBLE.name,
        env=loader_environment(tree),
        timeout=LOAD_SECONDS,
        places=(tree, LOADER),
    )
    try:
        answer = json.loads(result.stdout)
    except ValueError:
        answer = None
    if result.returncode != 0 or not isinstance(answer, dict) or not (set(answer) == keys or set(answer) == {"refused"}):
        raise ScanRefusal(f"{', '.join(names)}: Ansible's loader stopped without an answer; its messages are not shown, because they can quote a file")
    if "refused" in answer:
        raise ScanRefusal(str(answer["refused"]))
    return cast(dict[str, Any], answer)


def task_files() -> list[str]:
    """Every file of which Ansible loads a play, a block or a task for the playbooks, relative to ``ansible/``."""
    return sorted({item["file"] for item in loads() if item["kind"] in {"play", "block", "task"}})


def walk(tasks: object) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    for task in tasks if isinstance(tasks, list) else []:
        found.append(task)
        for section in ("block", "rescue", "always"):
            found.extend(walk(task.get(section)))
    return found


def every_task(relative: str) -> list[dict[str, Any]]:
    """The tasks of the tracked file ``relative`` as its text holds them, inside blocks too: the order and keys that the structure tests pin."""
    content = document(relative)
    if is_playbook(content):
        return [task for play in content for key in ("pre_tasks", "tasks", "post_tasks", "handlers") for task in walk(play.get(key))]
    return walk(content)


def mentions(value: object) -> bool:
    text = json.dumps(value, default=str)
    return any(name in text for name in NAMES)


def found_uses() -> dict[tuple[str, str], list[dict[str, str]]]:
    """Every task, block, role entry and play that Ansible loads and that reads the target in its own keys, with each key that does, and the
    text of its own ``when``, once for each time Ansible loads it: two objects of one name in a file, or one file that two includes load, are two entries."""
    found: dict[tuple[str, str], list[dict[str, str]]] = {}
    for item in loads():
        used = {key: str(value) if key == "when" else "*" for key, value in item["own"].items() if key != "name" and mentions(value)}
        if used:
            label = item["name"] if item["kind"] in {"task", "block"} else f"{item['kind']} {item['name']}"
            found.setdefault((item["file"], label), []).append(used)
    return found


def expected_uses() -> dict[tuple[str, str], list[dict[str, str]]]:
    """The listed uses, one entry for each name: ``CONDITIONS`` names each task once."""
    return {key: [{"when": condition}] for key, (condition, _) in CONDITIONS.items()}


def guarded_names() -> set[str]:
    return {name for _, name in (*CONDITIONS, *WATCHED)}


def expected_loads() -> dict[tuple[str, str], list[tuple[str, ...]]]:
    """The loads that the list admits, by file and name, each as the conditions that Ansible applies to it: each listed task and block once with its
    listed condition, each task of ``WATCHED`` once with none, and each task inside a listed block once with the block's condition. All of it is fixed
    here and never read from the files that the count reads."""
    expected: dict[tuple[str, str], list[tuple[str, ...]]] = {key: [(condition,)] for key, (condition, _) in CONDITIONS.items()}
    expected |= {key: [()] for key in WATCHED}
    for (relative, block), names in BLOCK_MEMBERS.items():
        expected |= {(relative, name): [(CONDITIONS[(relative, block)][0],)] for name in names}
    return expected


def occurrences() -> dict[tuple[str, str], list[tuple[str, ...]]]:
    """The conditions of each load of a task or block whose name ``expected_loads`` lists, by file and name, wherever Ansible loads it: a copy that omits
    the target is counted too, and a file that Ansible loads twice is counted twice."""
    watched = {name for _, name in expected_loads()}
    found: dict[tuple[str, str], list[tuple[str, ...]]] = {}
    for item in loads():
        if item["kind"] in {"task", "block"} and item["name"] in watched:
            found.setdefault((item["file"], item["name"]), []).append(tuple(item["when"]))
    return {key: sorted(conditions) for key, conditions in found.items()}


def expected_occurrences() -> dict[tuple[str, str], list[tuple[str, ...]]]:
    return {key: sorted(conditions) for key, conditions in expected_loads().items()}


def planted_task(name: str) -> dict[str, Any]:
    return {"name": name, "ansible.builtin.debug": {"msg": "planted"}}


@contextmanager
def scratch_ansible(base: Path) -> Iterator[Path]:
    """A copy of the repository's tracked YAML files and its ``ansible`` folder in a scratch repository at ``base``, all staged, with the count reading
    its ``ansible`` folder."""
    source = snapshot()
    for name in listed_files(ROOT, "--", "*.yml", "*.yaml", "ansible"):
        (base / name).parent.mkdir(parents=True, exist_ok=True)
        (base / name).write_bytes((source / name).read_bytes())
    git_in(base, "init", "--quiet")
    git_in(base, "add", "--", ".")
    with mock.patch.object(sys.modules[__name__], "ANSIBLE", base / "ansible"):
        yield base / "ansible"


def anchored(tasks: list[dict[str, Any]], prefix: str) -> list[dict[str, Any]]:
    """A copy of ``tasks`` whose relative task includes name their files through ``prefix``, the path from the tasks folder of the role that loads the
    copy to the folder that holds them, so the copy in another file includes the same files."""
    changed = json.loads(json.dumps(tasks))
    for task in walk(changed):
        for key, value in task.items():
            if key.rsplit(".", 1)[-1] in {"include_tasks", "import_tasks"} and isinstance(value, str) and not os.path.isabs(value):
                task[key] = f"{prefix}{value}"
    return cast(list[dict[str, Any]], changed)


def track(path: Path, text: str) -> None:
    """Write ``text`` to ``path`` and stage it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    git_in(path.parent, "add", "--", path.name)


def with_task(content: Any, task: dict[str, Any]) -> Any:
    """``content`` (a list of tasks or of plays) with ``task`` after its tasks, in the last play's ``tasks`` for a playbook."""
    if is_playbook(content):
        content[-1].setdefault("tasks", []).append(task)
        return content
    return [*(content or []), task]


def condition(task: dict[str, Any]) -> str:
    return str(task.get("when", ""))


def files_naming_the_switches() -> set[str]:
    return {name for name in tracked() if mentions(text_of(name, snapshot_bytes(name)))}


def variables(target: str) -> dict[str, Any]:
    """The target that Ansible gives the platform host of the target's inventory in the snapshot (``host_variables``)."""
    found = host_variables(snapshot(), *(DEFAULT_HOST if target == "host" else MACHINE_HOST))
    return {name: found[name] for name in NAMES}


def holds(condition: str, values: dict[str, Any]) -> bool:
    return bool(jinja2.Environment(autoescape=True).compile_expression(condition)(**values))


def render(template: str, values: dict[str, Any]) -> str:
    """Render a template the way Ansible does: trim_blocks on, lstrip_blocks off."""
    return jinja2.Environment(autoescape=True, trim_blocks=True, keep_trailing_newline=True).from_string(template).render(**values)


class SwitchListTest(unittest.TestCase):
    def test_only_the_listed_tasks_read_the_target_or_a_switch_and_with_the_listed_condition(self) -> None:
        self.assertEqual(expected_uses(), found_uses())

    def test_a_listed_task_name_that_is_used_a_second_time_with_the_opposite_condition_is_found_in_its_file(self) -> None:
        """One copy of each listed task with the opposite condition, after the others in its file: each listed name gains exactly that one use."""
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            planted = {key: {"name": key[1], "when": f"not ({when})", "ansible.builtin.debug": {"msg": "planted"}} for key, (when, _) in CONDITIONS.items()}
            for relative in sorted({relative for relative, _ in planted}):
                content = document(relative)
                for (file, _), task in planted.items():
                    content = with_task(content, task) if file == relative else content
                track(ansible / relative, json.dumps(content))
            found = found_uses()
        for key, uses in expected_uses().items():
            with self.subTest(task=key):
                added = [{"when": planted[key]["when"]}] if key in planted else []
                self.assertEqual(sorted([*uses, *added], key=json.dumps), sorted(found.get(key, []), key=json.dumps))

    def test_each_listed_task_name_stands_once_in_its_file_and_nowhere_else(self) -> None:
        self.assertEqual(expected_occurrences(), occurrences())

    def test_a_second_task_of_a_listed_name_is_found_also_when_it_reads_neither_the_target_nor_a_switch_in_its_file_or_another_one(self) -> None:
        """One copy of each watched name without a condition, after the others in its own file and in the stack playbook: each name gains those loads."""
        expected = expected_occurrences()
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            for relative in sorted({relative for relative, _ in expected} | {"stack.yml"}):
                content = document(relative)
                for file, name in expected:
                    content = with_task(content, planted_task(name)) if file == relative else content
                if relative == "stack.yml":
                    content = with_task(content, {"name": "Load a copy of each watched task", "block": [planted_task(name) for _, name in expected]})
                track(ansible / relative, json.dumps(content))
            found = occurrences()
        for (relative, name), conditions in expected.items():
            with self.subTest(file=relative, task=name):
                self.assertEqual(sorted([*conditions, ()]), found.get((relative, name)))
                self.assertEqual([()], found.get(("stack.yml", name)))

    def test_a_copy_of_a_guarded_task_is_counted_in_a_file_that_a_play_reaches_and_in_no_file_that_none_reaches(self) -> None:
        """A copy of the repository's tracked YAML files in a scratch repository, with one planted file each time, first tracked and named by no play,
        then reached by a literal include: a nested ``.yaml`` task file, a handler file of a role, a role task file in ``.yaml``, the guarded block in a
        role's ``files`` folder, the block without its condition outside ``ansible/``, and one task from inside a guarded block in a ``files`` or
        ``templates`` folder. A file that no play reaches is counted on neither side; once a play reaches it, its copy is one copy too many. The block outside
        ``ansible/`` names its role's task files by a path that leaves the snapshot from its own folder, so the boundary gate refuses it before any count."""
        guard = next(task for task in document("roles/metadata_guard/tasks/main.yml") if task.get("name") == GUARD_TASK)
        docker = "roles/docker/tasks/main.yml"
        plants: dict[str, tuple[str, list[dict[str, Any]], str, str]] = {
            "a nested yaml task file": (
                "roles/compose_stack/tasks/nested/more.yaml",
                [planted_task(REMAINING_TASK)],
                "roles/compose_stack/tasks/deploy.yml",
                "nested/more.yaml",
            ),
            "a yaml handler file": ("roles/docker/handlers/more.yaml", [planted_task(GUARD_TASK)], HANDLERS, "more.yaml"),
            "a yaml task file of a role": (
                "roles/metadata_guard/tasks/extra.yaml",
                [planted_task(MARKER_READ)],
                "roles/metadata_guard/tasks/main.yml",
                "extra.yaml",
            ),
            "the guarded block in a files folder": ("roles/docker/files/planted.yaml", [guard], docker, "../files/planted.yaml"),
            "the guarded block without its condition outside ansible": (
                "../planted/tasks.yml",
                [{key: value for key, value in guard.items() if key != "when"}],
                docker,
                "../../../../planted/tasks.yml",
            ),
            "one task of the guarded block in a files folder": ("roles/docker/files/one.yml", [guard["block"][0]], docker, "../files/one.yml"),
            "one workload task in a templates folder": (
                "roles/workload_access/templates/one.yaml",
                [planted_task(HELPER_TASK)],
                docker,
                "../../workload_access/templates/one.yaml",
            ),
        }
        for label, (relative, tasks, including, target) in plants.items():
            with self.subTest(plant=label), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                if including == HANDLERS:
                    track(ansible / HANDLERS, HANDLER)
                self.assertEqual(expected_occurrences(), occurrences())
                track(ansible / relative, json.dumps(anchored(tasks, "../../metadata_guard/tasks/")))
                if relative.startswith("../"):
                    with self.assertRaises(ScanRefusal) as refused:
                        occurrences()
                    self.assertEqual(f"{Path(relative).relative_to('..')}:1: {OUTSIDE}", str(refused.exception))
                    continue
                self.assertEqual(expected_occurrences(), occurrences())
                track(ansible / including, f"{(ansible / including).read_text()}\n- name: Load the planted tasks\n  ansible.builtin.include_tasks: {target}\n")
                self.assertNotEqual(expected_occurrences(), occurrences())

    def test_a_play_level_handler_of_a_listed_name_is_counted(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            text = (ansible / "stack.yml").read_text()
            track(
                ansible / "stack.yml",
                text.replace("  tasks:", f"  handlers:\n    - name: {REMAINING_TASK}\n      ansible.builtin.debug:\n        msg: x\n  tasks:", 1),
            )
            self.assertNotEqual(expected_occurrences(), occurrences())

    def test_a_second_copy_of_a_task_inside_a_guarded_block_with_another_condition_is_one_copy_too_many(self) -> None:
        blocks = [(relative, name) for relative, name in CONDITIONS if any(task.get("name") == name and task.get("block") for task in every_task(relative))]
        self.assertTrue(blocks)
        for relative, name in blocks:
            with self.subTest(file=relative, block=name), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                content = document(relative)
                target = next(task for task in walk(content) if task.get("name") == name)
                target["block"].append({**target["block"][0], "when": "planted_condition"})
                track(ansible / relative, json.dumps(content))
                self.assertNotEqual(expected_occurrences(), occurrences())

    def test_the_count_reads_the_staged_files_and_never_a_work_tree_copy_that_is_not_staged(self) -> None:
        """A second guarded Docker check staged with the opposite condition, then the work tree file put back without staging it: the count reads what
        the commit holds and finds the copy."""
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            original = (ansible / DOCKER_ROLE).read_text()
            copy = {"name": CHECK_BEFORE_PACKAGES, "ansible.builtin.include_tasks": "inventory.yml", "when": "deploy_target != 'vm'"}
            track(ansible / DOCKER_ROLE, json.dumps([*document(DOCKER_ROLE), copy]))
            (ansible / DOCKER_ROLE).write_text(original)
            self.assertNotEqual(expected_uses(), found_uses())
            self.assertNotEqual(expected_occurrences(), occurrences())

    def test_every_include_form_that_ansible_loads_is_counted(self) -> None:
        """Each include below stands in the Docker role and loads a tracked file with a copy of a guarded task: Ansible resolves each form itself."""
        plants: dict[str, tuple[str, dict[str, Any]]] = {
            "an action key that names include_tasks with a file argument": (
                "roles/docker/tasks/extra.yml",
                {"action": "ansible.builtin.include_tasks", "args": {"file": "extra.yml"}},
            ),
            "an action key that names include_tasks with a file without an extension": (
                "roles/docker/tasks/extra",
                {"action": "ansible.builtin.include_tasks extra"},
            ),
            "an include of a tracked file without an extension outside ansible": (
                "../planted/tasks",
                {"ansible.builtin.include_tasks": "../../../../planted/tasks"},
            ),
            "an import of a json task file": ("roles/docker/tasks/extra.json", {"ansible.builtin.import_tasks": "extra.json"}),
            "a role include of a task file without an extension": (
                "roles/docker/tasks/extra",
                {"ansible.builtin.include_role": {"name": "docker", "tasks_from": "extra"}},
            ),
            "a role include with a handler file too": (
                "roles/docker/tasks/extra.yml",
                {"ansible.builtin.include_role": {"name": "docker", "tasks_from": "extra.yml", "handlers_from": "main.yml"}},
            ),
            "an include with a file key": ("roles/docker/tasks/extra.yml", {"ansible.builtin.include_tasks": {"file": "extra.yml"}}),
            "a static import of a tracked file beside the playbooks": ("extra.yml", {"ansible.builtin.import_tasks": "extra.yml"}),
        }
        for label, (relative, include) in plants.items():
            with self.subTest(case=label), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                track(ansible / relative, json.dumps([{"name": MARKER_READ, "ansible.builtin.debug": {"msg": "planted"}, "when": "deploy_target == 'vm'"}]))
                if "handlers_from" in str(include):
                    track(ansible / HANDLERS, HANDLER)
                track(ansible / DOCKER_ROLE, json.dumps([*document(DOCKER_ROLE), {"name": "Load the planted tasks", **include}]))
                self.assertIn(os.path.normpath(relative), task_files())
                self.assertNotEqual(expected_occurrences(), occurrences())

    def test_a_repeated_dynamic_role_include_loads_its_tasks_twice_and_each_load_is_counted(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            plays = document("stack.yml")
            plays[0]["tasks"].append(dict(plays[0]["tasks"][0]))
            track(ansible / "stack.yml", json.dumps(plays))
            found = occurrences()
        self.assertEqual(2, len(found[("roles/compose_stack/tasks/deploy.yml", REMAINING_TASK)]))

    def test_an_include_or_import_of_a_file_outside_the_snapshot_is_refused_by_its_path_even_when_it_loads_nothing(self) -> None:
        for action in ("ansible.builtin.include_tasks", "ansible.builtin.import_tasks"):
            with (
                self.subTest(action=action),
                tempfile.TemporaryDirectory() as scratch,
                tempfile.TemporaryDirectory() as outside,
                scratch_ansible(Path(scratch)) as ansible,
            ):
                empty = Path(outside).resolve() / "planted_empty.yml"
                empty.write_text("[]\n")
                track(ansible / DOCKER_ROLE, json.dumps([*document(DOCKER_ROLE), {"name": "Load the planted tasks", action: str(empty)}]))
                refused = self.refusal(occurrences)
                self.assertIn(f"ansible/{DOCKER_ROLE}:1: {ABSOLUTE}", refused)
                self.assertNotIn(str(empty), refused)

    def test_a_role_include_or_import_of_an_empty_role_folder_outside_the_snapshot_is_refused_by_its_path(self) -> None:
        for action in ("ansible.builtin.include_role", "ansible.builtin.import_role"):
            with (
                self.subTest(action=action),
                tempfile.TemporaryDirectory() as scratch,
                tempfile.TemporaryDirectory() as outside,
                scratch_ansible(Path(scratch)) as ansible,
            ):
                empty = Path(outside).resolve() / "planted_empty_role"
                (empty / "tasks").mkdir(parents=True)
                plays = document("stack.yml")
                plays[0]["tasks"].append({"name": "Load the planted role", action: {"name": str(empty)}})
                track(ansible / "stack.yml", json.dumps(plays))
                refused = self.refusal(occurrences)
                self.assertIn(f"ansible/stack.yml:1: {ABSOLUTE}", refused)
                self.assertNotIn(str(empty), refused)

    def test_a_role_dependency_that_names_an_empty_role_folder_outside_the_snapshot_is_refused_by_its_path(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, tempfile.TemporaryDirectory() as outside, scratch_ansible(Path(scratch)) as ansible:
            empty = Path(outside).resolve() / "planted_empty_role"
            (empty / "tasks").mkdir(parents=True)
            meta = ansible / "roles" / "docker" / "meta" / "main.yml"
            track(meta, json.dumps({"dependencies": [{"role": str(empty)}]}))
            meta.unlink()
            refused = self.refusal(occurrences)
        self.assertIn(f"ansible/roles/docker/meta/main.yml:1: {ABSOLUTE}", refused)
        self.assertNotIn(str(empty), refused)

    def test_a_dynamic_role_include_loads_its_handler_once_and_it_is_counted_once(self) -> None:
        handler = "Planted handler of an included role"
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            track(ansible / "roles" / "planted_role" / "tasks" / "main.yml", json.dumps([planted_task("Planted task of an included role")]))
            track(ansible / "roles" / "planted_role" / "handlers" / "main.yml", json.dumps([planted_task(handler)]))
            plays = document("stack.yml")
            plays[0]["tasks"].append({"name": "Load the planted role", "ansible.builtin.include_role": {"name": "planted_role"}})
            track(ansible / "stack.yml", json.dumps(plays))
            found = [item for item in loads() if item["name"] == handler]
        self.assertEqual(1, len(found))

    def test_a_condition_added_to_a_task_inside_a_guarded_block_is_found(self) -> None:
        """``when: false`` on one task inside the metadata guard's block and on the watched "Install the credential helper" task: the expected conditions
        are fixed in this module, never read from the file."""
        for relative, name in (("roles/metadata_guard/tasks/main.yml", METADATA_GUARD_TASKS[0]), (WORKLOAD_FILE, HELPER_TASK)):
            with self.subTest(task=name), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                content = document(relative)
                next(task for task in walk(content) if task.get("name") == name)["when"] = False
                track(ansible / relative, json.dumps(content))
                self.assertNotEqual(expected_occurrences(), occurrences())

    def test_an_include_that_ansible_does_not_load_is_refused_naming_the_including_file(self) -> None:
        """Each include below stands in the Docker role, whose tasks a play reaches; a file that it names is tracked unless the case says otherwise."""
        cases: dict[str, tuple[str, dict[str, Any], bool]] = {
            "an include of an untracked yaml file": ("roles/docker/tasks/extra.yml", {"ansible.builtin.include_tasks": "extra.yml"}, False),
            "an include whose target is a template": ("roles/docker/tasks/extra.yml", {"ansible.builtin.include_tasks": "{{ planted }}.yml"}, True),
            "an include that loops": ("roles/docker/tasks/extra.yml", {"ansible.builtin.include_tasks": "extra.yml", "loop": [1, 2]}, True),
            "a role include of a role that is not there": ("roles/docker/tasks/extra.yml", {"ansible.builtin.include_role": {"name": "planted"}}, True),
            "the legacy include": ("roles/docker/tasks/extra.yml", {"include": "extra.yml"}, True),
            "an include of another collection": ("roles/docker/tasks/extra.yml", {"planted.collection.include_tasks": "extra.yml"}, True),
        }
        for label, (relative, include, tracked_file) in cases.items():
            with self.subTest(case=label), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                (ansible / relative).parent.mkdir(parents=True, exist_ok=True)
                (ansible / relative).write_text(json.dumps([planted_task(MARKER_READ)]))
                if tracked_file:
                    git_in(ansible.parent, "add", "--", ".")
                track(ansible / DOCKER_ROLE, json.dumps([*document(DOCKER_ROLE), {"name": "Load the planted tasks", **include}]))
                self.assertIn(DOCKER_ROLE, self.refusal(occurrences))

    def test_a_tracked_link_or_a_text_attribute_rule_in_the_yaml_files_is_refused_by_its_path(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            (ansible / "roles" / "docker" / "tasks" / "link.yml").symlink_to("main.yml")
            git_in(ansible.parent, "add", "--", ".")
            self.assertIn("ansible/roles/docker/tasks/link.yml", self.refusal(occurrences))
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            track(ansible.parent / ".gitattributes", "ansible/roles/docker/tasks/*.yml eol=crlf\n")
            self.assertIn("ansible/roles/docker/tasks/main.yml", self.refusal(occurrences))

    def test_a_file_under_ansible_that_is_not_utf8_text_is_refused_by_its_path(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            (ansible / "notes.txt").write_bytes(f"when: {TARGET} == 'vm'\n".encode("utf-16-le"))
            git_in(ansible, "add", "--", "notes.txt")
            self.assertIn("notes.txt", self.refusal(files_naming_the_switches))

    def test_a_tracked_yaml_file_that_does_not_parse_is_refused_by_its_place_and_never_by_its_text(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            track(ansible.parent / "notes" / "broken.yml", "a: 1\nb: plantedsecretvalue: here\n")
            text = self.refusal(occurrences)
        self.assertIn("ScanRefusal: notes/broken.yml:2: not YAML that the scan reads", text)
        self.assertNotIn("plantedsecretvalue", text)

    def test_yaml_keys_that_load_as_one_key_and_a_tag_whose_value_does_not_load_are_refused_by_place_and_never_by_text(self) -> None:
        for text in ("true: 1\nyes: plantedsecretvalue\n", "a: 1\nb: !!int plantedsecretvalue\n"):
            with self.subTest(text=text), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                track(ansible.parent / "notes" / "bad.yml", text)
                refused = self.refusal(occurrences)
                self.assertIn("ScanRefusal: notes/bad.yml:2: ", refused)
                self.assertNotIn("plantedsecretvalue", refused)

    def test_a_multi_document_yaml_file_outside_the_deploy_is_read_document_by_document(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            track(ansible.parent / "manifests" / "service.yaml", "apiVersion: v1\nkind: Service\n---\napiVersion: v1\nkind: ConfigMap\n")
            self.assertEqual(expected_occurrences(), occurrences())

    def refusal(self, check: Callable[[], object]) -> str:
        """The traceback that ``check`` stops with, which must be a refusal."""
        try:
            check()
        except Exception as error:
            text = "".join(traceback.format_exception(error))
            self.assertIsInstance(error, ScanRefusal, text)
            return text
        self.fail("the count read a form that it does not read instead of refusing it")

    def test_an_ignored_file_under_ansible_is_never_read(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            base = Path(scratch)
            (base / "ansible").mkdir()
            (base / ".gitignore").write_text("ansible/overlay.yml\n")
            (base / "ansible" / "kept.yml").write_text(f"- name: kept\n  when: {TARGET} == 'vm'\n")
            (base / "ansible" / "overlay.yml").write_text(f"- name: {REMAINING_TASK}\n  when: {TARGET} == 'vm'\n")
            git_in(base, "init", "--quiet")
            git_in(base, "add", "--", ".gitignore", "ansible/kept.yml")
            with mock.patch.object(sys.modules[__name__], "ANSIBLE", base / "ansible"):
                self.assertEqual(["kept.yml"], tracked())
                self.assertEqual({"kept.yml"}, files_naming_the_switches())
                self.assertEqual({}, occurrences())

    def test_a_role_entry_an_include_or_a_play_that_reads_the_target_is_found_too(self) -> None:
        """The scan is not limited to ``when`` of a task: a planted role entry, play and include each show up."""
        planted_play = [
            {"name": "Planted", "hosts": "platform", "when": "deploy_target == 'vm'", "roles": [{"role": "docker", "when": "deploy_target == 'vm'"}, "k3s"]}
        ]
        entry = planted_play[0]["roles"][0]
        self.assertTrue(mentions(entry))
        self.assertFalse(mentions(planted_play[0]["roles"][1]))
        self.assertTrue(mentions({"ansible.builtin.include_tasks": "x.yml", "vars": {"deploy_target": "vm"}}))
        self.assertFalse(mentions({"ansible.builtin.include_tasks": "x.yml"}))

    def test_every_file_under_ansible_that_names_the_target_or_a_switch_is_listed(self) -> None:
        self.assertEqual(FILES, files_naming_the_switches())

    def test_every_listed_task_runs_on_the_host_target_or_on_the_machine_as_listed_and_never_on_both_kinds_the_wrong_way_round(self) -> None:
        host, machine = variables("host"), variables("vm")
        for key, (condition, runs_on_host) in CONDITIONS.items():
            with self.subTest(task=key):
                self.assertEqual(runs_on_host, holds(condition, host))
                self.assertEqual(not runs_on_host, holds(condition, machine))

    def test_ansible_gives_the_ec2_host_the_host_target_and_the_machine_the_vm_target(self) -> None:
        ec2, machine = host_variables(snapshot(), *DEFAULT_HOST), host_variables(snapshot(), *MACHINE_HOST)
        self.assertTrue(ec2.get(TARGET) == "host", "Ansible does not give the EC2 host the host target")
        self.assertTrue(machine.get(TARGET) == "vm", "Ansible does not give the machine the vm target")

    def test_the_target_is_host_by_default_vm_in_the_machine_inventory_and_absent_from_the_ec2_inventory(self) -> None:
        """Ansible's layers: the group defaults give the host target, the machine's inventory sets the other one and the EC2 inventory sets none."""
        defaults, ec2, _ = inventory_layers(snapshot(), DEFAULT_HOST[0])
        machine = inventory_layers(snapshot(), MACHINE_HOST[0])[1][MACHINE_HOST[1]]
        self.assertTrue(defaults.get(TARGET) == "host", "the group defaults do not give the host target")
        self.assertTrue(machine.get(TARGET) == "vm", "the machine's inventory does not set the vm target")
        self.assertTrue(TARGET not in ec2[DEFAULT_HOST[1]], "the EC2 inventory sets the target itself")

    def test_no_variable_of_either_host_is_a_slice_switch(self) -> None:
        """The switches of slices 4a and 4b left with the AWS parts that they skipped, so both kinds of machine renew AIStor sessions, make the raw
        connection and start what uses the lake."""
        for host in (DEFAULT_HOST, MACHINE_HOST):
            with self.subTest(inventory=host[0]):
                self.assertFalse(any(name.startswith("skip_slice_") for name in host_variables(snapshot(), *host)), "a slice switch is set")

    def test_a_staged_host_variables_file_that_ansible_merges_fails_the_target_and_endpoint_tests_by_a_fixed_reason(self) -> None:
        plants = (
            (
                SwitchListTest,
                "test_ansible_gives_the_ec2_host_the_host_target_and_the_machine_the_vm_target",
                "deploy_target: plantedproject",
            ),
            (
                DockerEndpointTest,
                "test_the_endpoint_is_the_launchers_local_socket_the_project_is_the_probes_and_only_the_plays_name_them",
                "compose_stack_project: plantedproject",
            ),
        )
        for case, name, line in plants:
            with self.subTest(test=name), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                track(ansible / "host_vars" / "platform.yml", f"{line}\n")
                with self.assertRaises(AssertionError) as failed:
                    getattr(case(name), name)()
                self.assertFalse("plantedproject" in "".join(traceback.format_exception(failed.exception)), "the failure shows the staged value")

    def test_the_launcher_skips_only_the_slice_that_has_not_landed(self) -> None:
        self.assertEqual({"6"}, set(vm_deploy.SLICE_SKIPS))


class HostTasksStayTest(unittest.TestCase):
    """A task that the EC2 host runs must not move under a condition: the tasks inside the guarded block are exactly the ones that were there."""

    def test_nftables_is_installed_on_every_target_before_the_metadata_guard_block(self) -> None:
        tasks = document("roles/metadata_guard/tasks/main.yml")
        self.assertEqual(2, len(tasks))
        self.assertEqual("Install nftables", tasks[0]["name"])
        self.assertNotIn("when", tasks[0])
        self.assertEqual(GUARD_TASK, tasks[1]["name"])
        self.assertEqual(METADATA_GUARD_TASKS, [task["name"] for task in tasks[1]["block"]])

    def test_the_workload_tasks_with_the_credential_helper_run_on_every_target(self) -> None:
        tasks = document(WORKLOAD_FILE)
        self.assertEqual(WORKLOAD_TASKS, [task["name"] for task in tasks])
        for task in tasks:
            with self.subTest(task=task["name"]):
                self.assertNotIn("when", task)

    def test_the_connection_playbook_keeps_every_step_on_every_target_and_only_the_bucket_check_decides_the_last(self) -> None:
        tasks = document("connection.yml")[0]["tasks"]
        self.assertEqual(
            [
                "Make the raw connection in Airbyte",
                "Refuse the release when Nessie main moved during the cutover",
                "Read the containers of the services that use the lake",
                "Make Docker never start the services that use the lake on its own, whatever the bucket check finds",
                "Check the bucket and turn the lake profile on only for a bucket that is ready, else stop what uses the lake",
                "Start the lake services and the orchestration services, which mount files that the Airbyte role made",
            ],
            [task["name"] for task in tasks],
        )
        for index in (0, 1, 2, 4):
            self.assertNotIn("when", tasks[index])
        self.assertEqual("compose_stack_lake_containers.stdout_lines | length > 0", tasks[3]["when"])
        self.assertEqual("(compose_stack_aistor_bucket_check | default({})).bucket_ready | default(false) is sameas true", tasks[5]["when"])

    def test_the_marker_tasks_come_first_in_the_host_playbook_and_every_other_pre_task_of_the_host_stays(self) -> None:
        names = [task["name"] for task in document("host.yml")[0]["pre_tasks"]]
        self.assertEqual(
            [
                MARKER_READ,
                MARKER_REFUSAL,
                "Refuse a host that is not x86-64 Ubuntu 24.04",
                "Refuse a deploy where Airbyte does not land in the landing prefix of the lake's bucket on AIStor",
                "Remove the earlier release's forwarder from Airbyte's pods to Nessie",
                "Record Nessie main's head before the cutover",
            ],
            names,
        )


class MachineFoldersTest(unittest.TestCase):
    """The folder of each workload is a bind source of its container, on both kinds of machine. After a boot, when ``/run`` is empty, the credential
    helper makes it again (``tests/slow/test_workload_credentials.py``)."""

    def test_the_folders_are_those_that_the_compose_files_mount_and_each_has_its_group(self) -> None:
        values = workload_variables({}, "us-west-2")
        names = {item["name"] for item in values["workload_access_workloads"]}
        mounted: set[str] = set()
        tree = snapshot()
        for path in sorted((tree / "compose" / "services").glob("*.yml")):
            for line in text_of(path.relative_to(tree).as_posix(), path.read_bytes()).splitlines():
                if "_ACCESS_DIR:-/run/workload_access/" in line:
                    mounted.add(line.rsplit("/", 1)[1].rstrip("}"))
        self.assertTrue(mounted)
        self.assertLessEqual(mounted, names)
        (folder,) = [task["ansible.builtin.file"] for task in document(WORKLOAD_FILE) if task["name"] == FOLDER_TASK]
        self.assertEqual(
            ("/run/workload_access/{{ item.name }}", "root", "workload_{{ item.name }}", "0750"),
            tuple(folder[key] for key in ("path", "owner", "group", "mode")),
        )
        groups = document(WORKLOAD_FILE)[0]
        self.assertEqual("workload_{{ item.name }}", groups["ansible.builtin.group"]["name"])


class GatedServicesTest(unittest.TestCase):
    """The services that mount the workload credentials, and those that wait for them, stay off on both kinds of machine until the connection playbook's
    own check finds the bucket ready."""

    @staticmethod
    def compose_services() -> dict[str, dict[str, Any]]:
        """The services of Compose's own model of the staged snapshot (``tests/fast/tool_answers.py``, ``compose_model``): every file that the root file
        includes, every ``extends`` and every profile, as Compose resolves them. A file that Compose loads and the snapshot does not hold is refused by
        its path."""
        return cast(dict[str, dict[str, Any]], compose_model(snapshot())["services"])

    def test_a_staged_include_anywhere_in_the_snapshot_is_loaded_by_compose_when_the_work_tree_root_is_restored(self) -> None:
        service = "services:\n  planted_service:\n    image: example\n    volumes:\n      - /run/workload_access/aws:/aws:ro\n"
        for include in ("planted.yml", "../planted.yml", "services/../planted.yml", "{path: planted.yml}"):
            with self.subTest(include=include), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                compose = ansible.parent / "compose"
                original = (compose / "compose.yml").read_text()
                track(compose / "planted.yml", service)
                track(ansible.parent / "planted.yml", service)
                track(compose / "compose.yml", f"{original}  - {include}\n")
                (compose / "compose.yml").write_text(original)
                self.assertIn("planted_service", self.compose_services())
                name = "test_the_gated_lists_are_every_always_on_service_that_mounts_the_workload_credentials_and_every_one_that_waits_for_them"
                with self.assertRaises(AssertionError):
                    getattr(GatedServicesTest(name), name)()

    def test_a_staged_nested_include_inside_a_service_file_is_loaded_by_compose_when_the_work_tree_copy_is_restored(self) -> None:
        service = "services:\n  planted_service:\n    image: example\n    volumes:\n      - /run/workload_access/aws:/aws:ro\n"
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            compose = ansible.parent / "compose"
            postgres = compose / "services" / "postgres.yml"
            original = postgres.read_text()
            track(compose / "planted.yml", service)
            track(postgres, f"{original}include:\n  - ../planted.yml\n")
            postgres.write_text(original)
            self.assertIn("planted_service", self.compose_services())
            name = "test_the_gated_lists_are_every_always_on_service_that_mounts_the_workload_credentials_and_every_one_that_waits_for_them"
            with self.assertRaises(AssertionError):
                getattr(GatedServicesTest(name), name)()

    def test_a_staged_extends_of_a_missing_file_is_refused_by_that_files_path_when_the_work_tree_copy_is_restored(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            loki = ansible.parent / "compose" / "services" / "loki.yml"
            original = loki.read_text()
            track(loki, original.replace("  loki:\n", "  loki:\n    extends:\n      file: planted_base.yml\n      service: base\n", 1))
            loki.write_text(original)
            with self.assertRaises(ScanRefusal) as refused:
                self.compose_services()
        self.assertIn("compose/services/planted_base.yml", str(refused.exception))

    def test_a_dependency_that_a_staged_extends_inherits_is_in_the_service_list_that_compose_loads(self) -> None:
        """Loki extends a staged base service that waits for Trino: Compose gives Loki that dependency, so Loki waits for a gated service and
        the list test fails until the list names it."""
        base = "services:\n  base:\n    depends_on:\n      trino:\n        condition: service_healthy\n"
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            loki = ansible.parent / "compose" / "services" / "loki.yml"
            original = loki.read_text()
            track(loki.parent / "planted_base.yml", base)
            track(loki, original.replace("  loki:\n", "  loki:\n    extends:\n      file: planted_base.yml\n      service: base\n", 1))
            loki.write_text(original)
            self.assertIn("trino", self.compose_services()["loki"].get("depends_on", {}))
            name = "test_the_gated_lists_are_every_always_on_service_that_mounts_the_workload_credentials_and_every_one_that_waits_for_them"
            with self.assertRaises(AssertionError):
                getattr(GatedServicesTest(name), name)()

    def test_a_staged_service_is_read_from_the_snapshot_when_its_work_tree_copy_is_gone(self) -> None:
        service = "services:\n  planted_service:\n    image: example\n    volumes:\n      - /run/workload_access/aws:/aws:ro\n"
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            root = ansible.parent / "compose" / "compose.yml"
            original = root.read_text()
            track(ansible.parent / "compose" / "services" / "planted.yml", service)
            track(root, f"{original}  - services/planted.yml\n")
            (ansible.parent / "compose" / "services" / "planted.yml").unlink()
            root.write_text(original)
            self.assertIn("planted_service", set(self.compose_services()))

    def test_a_service_file_that_compose_does_not_parse_is_refused_by_its_place_and_never_by_its_text(self) -> None:
        for planted, line in (
            ("    image: plantedsecretvalue: here\n", 3),
            ("    image: !!int plantedsecretvalue\n", 3),
            ("    image: a\n    image: plantedsecretvalue\n", 4),
        ):
            with self.subTest(planted=planted), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                track(ansible.parent / "compose" / "services" / "postgres.yml", f"services:\n  postgres:\n{planted}")
                try:
                    self.compose_services()
                except Exception as error:
                    text = "".join(traceback.format_exception(error))
                    self.assertIsInstance(error, ScanRefusal, "a refusal of another kind")
                else:
                    self.fail("a service file that does not load was read")
                self.assertIn(f"compose/services/postgres.yml:{line}", text)
                self.assertFalse("plantedsecretvalue" in text, "the refusal shows the file's text")

    @staticmethod
    def gated(host: tuple[str, str]) -> list[str]:
        """The three lists of the services that the connection playbook starts, as Ansible gives them to ``host``."""
        values = host_variables(snapshot(), *host)
        names = ("compose_stack_lake_services", "compose_stack_orchestration_services", "compose_stack_stream_services")
        return [service for name in names for service in values[name]]

    def test_the_gated_lists_are_every_always_on_service_that_mounts_the_workload_credentials_and_every_one_that_waits_for_them(self) -> None:
        services = {name: spec for name, spec in self.compose_services().items() if spec.get("profiles", []) in ([], ["lake"])}
        gated = {name for name, spec in services.items() if any("workload_access" in str(volume) for volume in spec.get("volumes", []))}
        self.assertTrue(gated)
        while more := {name for name, spec in services.items() if name not in gated and gated & set(spec.get("depends_on", {}))}:
            gated |= more
        for host in (DEFAULT_HOST, MACHINE_HOST):
            with self.subTest(inventory=host[0]):
                self.assertEqual(sorted(gated), sorted(self.gated(host)))

    def test_the_start_of_the_rest_leaves_out_the_gated_services_and_the_storage_on_both_kinds_of_machine(self) -> None:
        task = [task for task in every_task("roles/compose_stack/tasks/deploy.yml") if task.get("name") == REMAINING_TASK][0]
        expression = str(task["vars"]["compose_stack_start_except"]).strip().removeprefix("{{").removesuffix("}}").strip()
        for host in (DEFAULT_HOST, MACHINE_HOST):
            with self.subTest(inventory=host[0]):
                values = host_variables(snapshot(), *host)
                left_out = cast(list[str], jinja2.Environment(autoescape=True).compile_expression(expression)(**values))
                self.assertEqual(sorted([*self.gated(host), *values["compose_stack_storage_services"]]), sorted(left_out))


class DockerInventoryTest(unittest.TestCase):
    """On the machine, the Docker role reads the containers before it writes anything and again directly before each step that can restart Docker, and
    stops on anything but the deploy's own containers or no container, or no Docker before Docker is installed and started."""

    BEFORE_START = ["docker=absent", "docker=none", "docker=ours"]
    AFTER_START = ["docker=none", "docker=ours"]

    def checks(self) -> list[tuple[str, int, list[str]]]:
        tasks = every_task(DOCKER_ROLE)
        return [
            (task["name"], index, task.get("vars", {}).get("deploy_docker_inventory_accepted"))
            for index, task in enumerate(tasks)
            if task.get("ansible.builtin.include_tasks") == "inventory.yml"
        ]

    def test_the_first_check_comes_before_any_write_and_the_others_directly_before_the_package_step_and_the_only_restart(self) -> None:
        tasks = every_task(DOCKER_ROLE)
        names = [task.get("name") for task in tasks]
        self.assertEqual(
            [
                (CHECK_BEFORE_CONFIGURATION, 0, self.BEFORE_START),
                (CHECK_BEFORE_PACKAGES, names.index(PACKAGES_TASK) - 1, self.BEFORE_START),
                (CHECK_BEFORE_RESTART, names.index(RESTART_TASK) - 1, self.AFTER_START),
            ],
            self.checks(),
        )
        self.assertEqual({"name": "unit_start"}, tasks[names.index(RESTART_TASK)].get("ansible.builtin.include_role"))
        restarts = [
            (relative, task["name"])
            for relative in task_files()
            for task in every_task(relative)
            if task.get("vars", {}).get("unit_start_unit") == "docker"
            or (
                (task.get("ansible.builtin.systemd_service") or {}).get("name") == "docker"
                and task["ansible.builtin.systemd_service"].get("state") != "started"
            )
        ]
        self.assertEqual([(DOCKER_ROLE, RESTART_TASK)], restarts)

    def test_the_launchers_command_holds_no_template_mark_so_ansible_passes_it_to_the_machine_unchanged(self) -> None:
        for part in vm_deploy.docker_inventory_command():
            with self.subTest(part=part[:40]):
                self.assertEqual([], [mark for mark in ("{{", "{%", "{#") if mark in part])
                self.assertEqual(part, render(part, {}))

    def test_the_check_runs_the_launchers_command_unexpanded_and_passes_only_the_states_its_place_accepts(self) -> None:
        read, refuse = every_task(DOCKER_CHECK)
        self.assertEqual(
            {"argv": "{{ deploy_docker_inventory_command }}", "expand_argument_vars": False, "strip_empty_ends": False}, read["ansible.builtin.command"]
        )
        self.assertIs(False, read["changed_when"])
        self.assertIs(False, read["failed_when"])
        conditions = refuse["ansible.builtin.assert"]["that"]

        def passes(code: int, printed: str, accepted: list[str]) -> bool:
            values = {read["register"]: {"rc": code, "stdout": printed}, "deploy_docker_inventory_accepted": accepted}
            return all(holds(condition, values) for condition in conditions)

        for name, _, accepted in self.checks():
            for state in ("absent", "none", "ours", "stopped", "foreign", "unreadable"):
                with self.subTest(check=name, state=state):
                    self.assertEqual(f"docker={state}" in accepted, passes(0, f"docker={state}\n", accepted))
                    self.assertFalse(passes(1, f"docker={state}\n", accepted))
            for printed in (
                "",
                "\n",
                "docker=ours",
                "docker=ours\n\n",
                "\ndocker=ours\n",
                "docker=ours\r\n",
                "docker=ours\ndocker=foreign\n",
                "docker=ours \n",
            ):
                with self.subTest(check=name, printed=printed):
                    self.assertFalse(passes(0, printed, accepted))


class DockerEndpointTest(unittest.TestCase):
    """Every playbook binds Docker to the local daemon that the Docker role manages, the one that the launcher's probe and the role's check read, and
    Compose to the project whose label the probe reads, whatever DOCKER_HOST, DOCKER_CONTEXT or COMPOSE_PROJECT_NAME the login hands Ansible. The runs of
    each playbook's environment are in tests/slow/test_vm_deploy_ansible.py."""

    PLAYBOOKS = ("host.yml", "stack.yml", "storage.yml", "connection.yml")

    def test_the_endpoint_is_the_launchers_local_socket_the_project_is_the_probes_and_only_the_plays_name_them(self) -> None:
        endpoint = {"DOCKER_HOST": vm_deploy.LOCAL_DOCKER_HOST, "DOCKER_CONTEXT": "default", "COMPOSE_PROJECT_NAME": "{{ compose_stack_project }}"}
        for host in (DEFAULT_HOST, MACHINE_HOST):
            group = host_variables(snapshot(), *host)
            self.assertTrue(group.get("docker_endpoint_environment") == endpoint, "Ansible does not give the plays the launcher's local Docker endpoint")
            self.assertTrue(group.get("compose_stack_project") == vm_deploy.COMPOSE_PROJECT, "Ansible does not give the plays the deploy's project")
            compose_call = str(group.get("compose_stack_docker", ""))
            self.assertTrue(compose_call.endswith(" + ['--project-name', compose_stack_project] }}"), "Ansible's Compose call does not name the project")
        defaults = inventory_layers(snapshot(), DEFAULT_HOST[0])[0]
        self.assertTrue(defaults.get("docker_endpoint_environment") == endpoint, "the group defaults do not give the launcher's local Docker endpoint")
        self.assertTrue(defaults.get("compose_stack_project") == vm_deploy.COMPOSE_PROJECT, "the group defaults do not give the deploy's project")
        self.assertTrue(compose_model(snapshot()).get("name") == vm_deploy.COMPOSE_PROJECT, "Compose does not give the deploy's project name")
        self.assertEqual(set(self.PLAYBOOKS), set(playbooks()))
        for playbook in self.PLAYBOOKS:
            for play in document(playbook):
                with self.subTest(play=play.get("name")):
                    self.assertEqual("{{ docker_endpoint_environment }}", play.get("environment"))
        for relative in task_files():
            for task in every_task(relative):
                with self.subTest(file=relative, task=task.get("name")):
                    self.assertEqual(set(), {"DOCKER_HOST", "DOCKER_CONTEXT", "COMPOSE_PROJECT_NAME"} & set(task.get("environment") or {}))

    def test_every_compose_call_that_a_task_writes_out_names_the_deploys_project(self) -> None:
        """A task that writes ``docker compose`` out instead of using ``compose_stack_docker`` passes ``--project-name`` with the deploy's project too, so
        the README's claim that every Compose call names the project holds for each such call."""
        written_out: list[str] = []
        missing: list[str] = []
        for relative in task_files():
            for task in every_task(relative):
                for module in ("ansible.builtin.command", "ansible.builtin.shell", "command", "shell"):
                    if module not in task:
                        continue
                    text = json.dumps(task[module])
                    if re.search(r"\bdocker\W+compose\b", text):
                        written_out.append(f"{relative}: {task.get('name')}")
                        if not re.search(r"--project-name\W+(\{\{ compose_stack_project \}\}|surgical_risk\b)", text):
                            missing.append(f"{relative}: {task.get('name')}")
        self.assertTrue(written_out)
        self.assertEqual([], missing)


class SnapshotIndexTest(unittest.TestCase):
    """The snapshot follows the index that the environment names at each call: a commit hook's alternate index while it is named, and the index that
    the run started with once that name is gone, even after the alternate index file is removed."""

    def test_the_snapshot_reads_the_named_alternate_index_only_while_it_is_named_and_never_after_it_is_removed(self) -> None:
        before = staged_snapshot(ROOT)[1]
        planted = "planted_alternate_index_entry.md"
        with tempfile.TemporaryDirectory() as scratch:
            alternate = Path(scratch) / "alternate_index"
            for arguments in (["read-tree", "HEAD"], ["update-index", "--add", "--cacheinfo", f"100644,{before['README.md']},{planted}"]):
                run_command("git", arguments, cwd=ROOT, env=clean_git_env() | {"GIT_INDEX_FILE": str(alternate)}, timeout=60, check=True)
            with mock.patch.dict(os.environ, {"GIT_INDEX_FILE": str(alternate)}):
                self.assertIn(planted, staged_snapshot(ROOT)[1])
            self.assertEqual(before, staged_snapshot(ROOT)[1], "the snapshot still reads the alternate index after its name is gone")
        self.assertEqual(before, staged_snapshot(ROOT)[1], "the snapshot reads an alternate index that was removed")


class DeclaredLayerTest(unittest.TestCase):
    def test_a_child_group_and_its_parent_that_give_one_host_s_variable_different_values_are_refused_and_equal_values_are_not(self) -> None:
        def export(child: object) -> dict[str, Any]:
            return {
                "_meta": {"hostvars": {"planted_host": {}}},
                "all": {"children": ["planted_parent"]},
                "planted_parent": {"children": ["planted_child"], "vars": {"planted_name": "parent"}},
                "planted_child": {"hosts": ["planted_host"], "vars": {"planted_name": child}},
            }

        self.assertEqual({"planted_host": {"planted_name": "parent"}}, declared_of(export("parent"), "planted_inventory.yml"))
        with self.assertRaises(ScanRefusal) as refused:
            declared_of(export("plantedsecretvalue"), "planted_inventory.yml")
        self.assertEqual(
            "ansible/planted_inventory.yml: two groups that hold one host give one variable different values; neither is shown", str(refused.exception)
        )


if __name__ == "__main__":
    unittest.main()

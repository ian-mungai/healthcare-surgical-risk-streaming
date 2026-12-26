"""Ansible's own task listing of each playbook against the switch list of ``tests/fast/test_vm_target_switches.py``.

The fast tests count what Ansible's own loader loads for each playbook of the staged files, dynamic includes too (``tests/fast/ansible_load.py``). Here
``ansible-playbook --list-tasks`` says which tasks Ansible loads when it parses each playbook, whatever key, folder, file name or extension loads them:
Ansible lists no task name more often in all playbooks together than the fast tests' loader loads it (a count of loads on both sides, so a second
task of a name already there is found too, and a file that no play reaches adds nothing), and each listed task of the switch list must stand once in the
whole deploy. A task found listed too often is reported by a fixed reason, never by its name. A refusal of the fast tests is a problem here too.
Limit: a dynamic include (``include_tasks``, ``include_role``) is listed as itself, because Ansible loads its tasks only when the play runs, so the tasks
behind it are counted by the fast tests alone, which load them with the code of Ansible's strategy.
"""

from __future__ import annotations

import tempfile
import traceback
import unittest
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from unittest import mock

from scripts.project_config import ROOT
from tests.fast import test_vm_target_switches as switches
from tests.fast.git_fixture import ScanRefusal, git_in, staged_tree, tracked_tree
from tests.fast.snapshot_gate import ABSOLUTE
from tests.fast.test_vm_target_switches import (
    CHECK_BEFORE_CONFIGURATION,
    CHECK_BEFORE_PACKAGES,
    CHECK_BEFORE_RESTART,
    GUARD_TASK,
    MARKER_READ,
    MARKER_REFUSAL,
    PACKAGES_TASK,
    REMAINING_TASK,
    WORKLOAD_TASKS,
    guarded_names,
    playbooks,
    track,
)
from tests.slow import ansible_support
from tests.slow.ansible_support import included_roles, listed_tasks

MORE_LISTED = "a task that Ansible lists more often than its loader loads it"
# The tasks of the switch list that Ansible lists: each stands once.
LISTED_ONCE = {
    MARKER_READ,
    MARKER_REFUSAL,
    CHECK_BEFORE_CONFIGURATION,
    CHECK_BEFORE_PACKAGES,
    CHECK_BEFORE_RESTART,
    *WORKLOAD_TASKS,
}
# The tasks of the switch list that Ansible does not list: a block (the guard) and a task behind a dynamic include.
NOT_LISTED = {GUARD_TASK, REMAINING_TASK}


def listing_problems() -> list[str]:
    """What Ansible's listing of each playbook of the staged snapshot shows that the fast tests' loader does not load or that the switch list does not
    hold, and the refusal of the fast tests' scan or of the listing."""
    ansible = switches.snapshot() / switches.ANSIBLE.name
    listed: Counter[str] = Counter()
    try:
        read = Counter(str(item["name"]) for item in switches.loads() if item["kind"] == "task")
        for playbook in playbooks():
            listed.update(listed_tasks(ansible / playbook, ansible))
    except ScanRefusal as refusal:
        return [f"refused: {refusal}"]
    problems = [MORE_LISTED] if any(listed[name] > read[name] for name in listed) else []
    problems += [f"listed {listed[name]} times: {name}" for name in sorted(LISTED_ONCE) if listed[name] != 1]
    return problems + [f"listed although the switch list does not list it: {name}" for name in sorted(NOT_LISTED) if listed[name]]


def switch_problems() -> list[str]:
    """What the fast tests' switch scan finds that the switch list does not hold, and its refusal."""
    try:
        uses = [] if switches.expected_uses() == switches.found_uses() else ["a use of the target that the switch list does not hold"]
        return uses + ([] if switches.expected_occurrences() == switches.occurrences() else ["a copy of a task of the switch list"])
    except ScanRefusal as refusal:
        return [f"refused: {refusal}"]


class TaskListingTest(unittest.TestCase):
    def test_the_lists_hold_every_task_of_the_switch_list(self) -> None:
        self.assertEqual(guarded_names(), LISTED_ONCE | NOT_LISTED)

    def test_ansible_loads_no_task_that_the_fast_tests_do_not_read_and_each_listed_switch_task_once(self) -> None:
        self.assertEqual([], listing_problems())

    def test_a_task_that_ansible_loads_from_a_file_that_the_fast_tests_do_not_read_is_found(self) -> None:
        def task(name: str) -> str:
            return f"- name: {name}\n  ansible.builtin.debug:\n    msg: planted\n"

        plants = {
            "an import through ansible.legacy of a file without an extension": ("roles/docker/tasks/extra", task(MARKER_READ), "ansible.legacy", "extra"),
            "an import of a file outside the ansible folder": (
                "../outside.yml",
                task(CHECK_BEFORE_RESTART),
                "ansible.builtin",
                "../../../../outside.yml",
            ),
            "an import of a task file in a files folder": ("roles/docker/files/extra.yaml", task(GUARD_TASK), "ansible.builtin", "../files/extra.yaml"),
        }
        for label, (relative, text, collection, named) in plants.items():
            with self.subTest(plant=label), tempfile.TemporaryDirectory() as scratch:
                base = tracked_tree(ROOT, Path(scratch), "ansible", "*.yml", "*.yaml")
                git_in(base, "init", "--quiet")
                git_in(base, "add", "--", ".")
                ansible = base / "ansible"
                with mock.patch.object(switches, "ANSIBLE", ansible):
                    self.assertEqual([], listing_problems())
                    planted = (ansible / relative).resolve()
                    planted.parent.mkdir(parents=True, exist_ok=True)
                    planted.write_text(text)
                    role = ansible / "roles" / "docker" / "tasks" / "main.yml"
                    role.write_text(f"{role.read_text()}\n- name: Load the planted tasks\n  {collection}.import_tasks: {named}\n")
                    git_in(base, "add", "--", ".")
                    self.assertNotEqual([], listing_problems())

    def test_a_second_task_of_a_name_that_the_deploy_has_is_found_whatever_tracked_file_holds_it(self) -> None:
        """A tracked task outside ``ansible/`` with the name of a task of the Docker role and a condition that only the machine meets, imported by the
        role: Ansible lists the name twice, and the fast tests count the copy and its condition from a YAML file and from a file without an extension."""
        text = "- name: Create the apt keyring folder\n  ansible.builtin.debug:\n    msg: planted\n  when: deploy_target == 'vm'\n"
        for label, relative in (("a YAML file", "planted/tasks.yml"), ("a file without an extension", "planted/tasks")):
            with self.subTest(plant=label), tempfile.TemporaryDirectory() as scratch:
                base = tracked_tree(ROOT, Path(scratch), "ansible", "*.yml", "*.yaml")
                git_in(base, "init", "--quiet")
                git_in(base, "add", "--", ".")
                ansible = base / "ansible"
                with mock.patch.object(switches, "ANSIBLE", ansible):
                    self.assertEqual([], listing_problems() + switch_problems())
                    (base / relative).parent.mkdir(parents=True, exist_ok=True)
                    (base / relative).write_text(text)
                    role = ansible / "roles" / "docker" / "tasks" / "main.yml"
                    role.write_text(f"{role.read_text()}\n- name: Load the planted task\n  ansible.builtin.import_tasks: ../../../../{relative}\n")
                    git_in(base, "add", "--", ".")
                    self.assertNotEqual([], listing_problems() + switch_problems())

    def test_an_extensionless_import_beside_an_unreferenced_fixture_of_the_same_task_is_found(self) -> None:
        """A tracked task file without an extension, imported by the Docker role, with a second "Create the apt keyring folder" task that only the
        machine runs, and a tracked YAML fixture that no play reaches with a task of the same name: Ansible lists the name twice. The fixture does not
        make up the count, and the fast tests count the imported copy."""
        task = "- name: Create the apt keyring folder\n  ansible.builtin.debug:\n    msg: planted\n"
        with tempfile.TemporaryDirectory() as scratch:
            base = tracked_tree(ROOT, Path(scratch), "ansible", "*.yml", "*.yaml")
            git_in(base, "init", "--quiet")
            git_in(base, "add", "--", ".")
            ansible = base / "ansible"
            with mock.patch.object(switches, "ANSIBLE", ansible):
                self.assertEqual([], listing_problems() + switch_problems())
                (base / "planted").mkdir()
                (base / "planted" / "tasks").write_text(f"{task}  when: deploy_target == 'vm'\n")
                (base / "planted" / "fixture.yml").write_text(task)
                role = ansible / "roles" / "docker" / "tasks" / "main.yml"
                role.write_text(f"{role.read_text()}\n- name: Load the planted task\n  ansible.builtin.import_tasks: ../../../../planted/tasks\n")
                git_in(base, "add", "--", ".")
                self.assertNotEqual([], listing_problems() + switch_problems())


class StagedReadTest(unittest.TestCase):
    """The listing and the role reader read the staged snapshot with the strict reader, and a refusal names a place and a fixed reason only."""

    BROKEN = "- hosts: localhost\n  tasks:\n    - name: plantedsecretvalue: here\n"
    BAD_TAG = "- hosts: localhost\n  tasks:\n    - name: !!int plantedsecretvalue\n"

    @staticmethod
    def staged_copy(scratch: str) -> Path:
        base = tracked_tree(ROOT, Path(scratch), "ansible", "*.yml", "*.yaml")
        git_in(base, "init", "--quiet")
        git_in(base, "add", "--", ".")
        return base

    def failure(self, check: Callable[[], object]) -> str:
        try:
            check()
        except Exception as error:
            text = "".join(traceback.format_exception(error))
            self.assertIsInstance(error, ScanRefusal, text)
            return text
        self.fail("a form that the reader does not read was read")

    def test_a_malformed_work_tree_playbook_whose_staged_copy_is_good_is_never_listed(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            base = self.staged_copy(scratch)
            ansible = base / "ansible"
            (ansible / "stack.yml").write_text(self.BROKEN)
            with mock.patch.object(switches, "ANSIBLE", ansible):
                self.assertEqual([], listing_problems())

    def test_a_role_is_listed_from_the_snapshot_that_holds_the_playbook_and_never_from_the_work_tree(self) -> None:
        """A staged playbook in a folder without its own roles finds its role in the roles of the snapshot: both staged tasks of the role are listed,
        with the work tree's copy of the role restored."""
        with tempfile.TemporaryDirectory() as scratch:
            base = self.staged_copy(scratch)
            ansible = base / "ansible"
            role = ansible / "roles" / "docker" / "tasks" / "main.yml"
            original = role.read_text()
            role.write_text(f"{original}\n- name: Planted second task\n  ansible.builtin.debug:\n    msg: planted\n")
            (ansible / "nested").mkdir()
            (ansible / "nested" / "planted.yml").write_text("- hosts: localhost\n  gather_facts: false\n  roles: [docker]\n")
            git_in(base, "add", "--", ".")
            role.write_text(original)
            snapshot = staged_tree(base) / "ansible"
            self.assertIn("Planted second task", listed_tasks(snapshot / "nested" / "planted.yml", snapshot))

    def test_a_playbook_that_ansible_does_not_list_is_refused_by_its_path_and_never_by_its_text(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            (Path(scratch) / "broken.yml").write_text(self.BROKEN)
            text = self.failure(lambda: listed_tasks(Path(scratch) / "broken.yml", Path(scratch)))
        self.assertIn("broken.yml:3:", text)
        self.assertNotIn("plantedsecretvalue", text)

    def test_the_included_roles_come_from_the_staged_playbook_and_a_bad_tag_is_refused_by_its_place_and_never_by_its_text(self) -> None:
        expected = included_roles("stack.yml")
        with tempfile.TemporaryDirectory() as scratch, mock.patch.object(ansible_support, "ROOT", self.staged_copy(scratch)) as base:
            (base / "ansible" / "stack.yml").write_text(self.BAD_TAG)
            self.assertEqual(expected, included_roles("stack.yml"))
            git_in(base, "add", "--", "ansible/stack.yml")
            text = self.failure(lambda: included_roles("stack.yml"))
        self.assertIn("stack.yml:3", text)
        self.assertNotIn("plantedsecretvalue", text)

    def test_a_role_and_its_dependency_run_from_the_staged_snapshot_when_their_work_tree_copies_are_gone(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, mock.patch.object(ansible_support, "ROOT", self.staged_copy(scratch)) as base:
            roles = base / "ansible" / "roles"
            planted = {
                roles / "planted_role" / "tasks" / "main.yml": "- name: Planted role task\n  ansible.builtin.debug:\n    msg: planted role\n",
                roles / "planted_role" / "meta" / "main.yml": "dependencies:\n  - planted_dependency\n",
                roles / "planted_dependency" / "tasks" / "main.yml": "- name: Planted dependency task\n  ansible.builtin.debug:\n    msg: planted\n",
            }
            for path, text in planted.items():
                track(path, text)
                path.unlink()
            result = ansible_support.run_role_tasks("planted_role", ["main.yml"], {})
        self.assertEqual(0, result.returncode, "the staged role did not run")
        self.assertIn("Planted dependency task", result.stdout)

    def test_the_role_order_reads_a_staged_task_file_beside_the_ansible_folder_when_the_work_tree_copy_is_restored(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, mock.patch.object(ansible_support, "ROOT", self.staged_copy(scratch)) as base:
            expected = ansible_support.role_order("host.yml")
            track(base / "planted" / "tasks.yml", "- name: Planted sibling task\n  ansible.builtin.debug:\n    msg: planted\n")
            role = base / "ansible" / "roles" / "docker" / "tasks" / "main.yml"
            original = role.read_text()
            track(role, f"{original}\n- name: Load the planted tasks\n  ansible.builtin.import_tasks: ../../../../planted/tasks.yml\n")
            role.write_text(original)
            self.assertEqual(expected, ansible_support.role_order("host.yml"))

    def test_a_variable_is_the_staged_value_when_the_work_tree_copy_holds_another(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, mock.patch.object(ansible_support, "ROOT", self.staged_copy(scratch)) as base:
            variables = base / "ansible" / "group_vars" / "all.yml"
            original = variables.read_text()
            track(variables, f"{original}planted_count: 7\n")
            variables.write_text(f"{original}planted_count: 3\n")
            self.assertTrue(ansible_support.load_variable(variables, "planted_count") == 7, "the variable is not the staged one")

    def test_a_variables_file_outside_the_snapshot_is_refused_by_its_path(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, tempfile.TemporaryDirectory() as outside:
            (Path(outside) / "planted.yml").write_text("planted_count: 3\n")
            with mock.patch.object(ansible_support, "ROOT", self.staged_copy(scratch)):
                text = self.failure(lambda: ansible_support.load_variable(Path(outside) / "planted.yml", "planted_count"))
        self.assertIn("planted.yml: a file outside the snapshot", text)

    def test_the_role_order_refuses_an_absolute_task_import_outside_the_snapshot_by_its_path(self) -> None:
        with (
            tempfile.TemporaryDirectory() as scratch,
            tempfile.TemporaryDirectory() as outside,
            mock.patch.object(ansible_support, "ROOT", self.staged_copy(scratch)) as base,
        ):
            (Path(outside) / "outside.yml").write_text("- name: Planted outside task\n  ansible.builtin.debug:\n    msg: plantedsecretvalue\n")
            role = base / "ansible" / "roles" / "docker" / "tasks" / "main.yml"
            original = role.read_text()
            track(role, f"{original}\n- name: Load the planted tasks\n  ansible.builtin.import_tasks: {Path(outside).resolve() / 'outside.yml'}\n")
            role.write_text(original)
            text = self.failure(lambda: ansible_support.role_order("host.yml"))
        self.assertIn(f"ansible/roles/docker/tasks/main.yml:{original.count(chr(10)) + 3}: {ABSOLUTE}", text)
        self.assertNotIn("plantedsecretvalue", text)

    def test_the_loader_s_refusal_of_an_import_outside_the_snapshot_is_the_gate_s_and_the_file_outside_is_never_opened(self) -> None:
        """The file outside is not YAML: a refusal formatter that opened it would answer with its place; the gate refuses by the staged line first."""
        with (
            tempfile.TemporaryDirectory() as scratch,
            tempfile.TemporaryDirectory() as outside,
            mock.patch.object(ansible_support, "ROOT", self.staged_copy(scratch)) as base,
        ):
            (Path(outside) / "outside.yml").write_text("- name: planted\n  bad: [plantedsecretvalue\n")
            role = base / "ansible" / "roles" / "docker" / "tasks" / "main.yml"
            original = role.read_text()
            track(role, f"{original}\n- name: Load the planted tasks\n  ansible.builtin.import_tasks: {Path(outside).resolve() / 'outside.yml'}\n")
            text = self.failure(lambda: ansible_support.playbook_loads(ansible_support.staged_ansible(), "host.yml"))
        self.assertIn(f"ansible/roles/docker/tasks/main.yml:{original.count(chr(10)) + 3}: {ABSOLUTE}", text)
        self.assertNotIn("outside.yml", text)
        self.assertNotIn("plantedsecretvalue", text)

    def test_a_link_of_the_work_tree_never_redirects_the_variable_read_to_another_staged_file(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, mock.patch.object(ansible_support, "ROOT", self.staged_copy(scratch)) as base:
            variables = base / "ansible" / "group_vars" / "all.yml"
            track(variables, f"{variables.read_text()}planted_count: 7\n")
            track(base / "ansible" / "planted_other.yml", "planted_count: 3\n")
            variables.unlink()
            variables.symlink_to("../planted_other.yml")
            self.assertTrue(ansible_support.load_variable(variables, "planted_count") == 7, "the variable is not the staged one")

    def test_a_task_that_ansible_lists_more_often_than_the_fast_tests_load_it_is_named_by_a_fixed_reason_and_never_by_its_name(self) -> None:
        with mock.patch.object(switches, "loads", return_value=[]):
            problems = listing_problems()
        self.assertIn(MORE_LISTED, problems)
        self.assertFalse(any(PACKAGES_TASK in problem for problem in problems), "a problem names a task")


if __name__ == "__main__":
    unittest.main()

"""The boundary gate (``tests/fast/snapshot_gate.py``) refuses, before any tool runs, every path of a staged file that leaves the snapshot.

Each case stages a path that names a file outside the snapshot, a file whose read would change the tool's answer: a Compose file that loads, an environment
file with a password setting, a task file and a variables plugin. The tool's answer must be the gate's refusal by the staged file and line, so the file
outside was never read; on the code before the gate each tool read it and gave another answer.
"""

from __future__ import annotations

import os
import tempfile
import traceback
import unittest
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

from tests.fast import test_vm_target_switches as switches
from tests.fast.git_fixture import ScanRefusal
from tests.fast.snapshot_gate import ABSOLUTE, OUTSIDE, SYMBOLIC_LINK, TAGGED, VARIABLE, boundary_refusals, gate
from tests.fast.test_vm_target_switches import scratch_ansible, snapshot, snapshot_entries, track
from tests.fast.tool_answers import DEFAULT_HOST, compose_model, host_variables

PLANTED = "plantedsecretvalue"
# A relative path that climbs from any folder of a snapshot to the root of the file system: Python and the tools resolve it to the absolute path after it.
CLIMB = "../" * 40


def line_of(text: str, needle: str) -> int:
    return text[: text.index(needle)].count("\n") + 1


@contextmanager
def restored_modes(*paths: Path) -> Iterator[None]:
    """Give ``paths`` back their owner's access when the block ends, so the scratch folder that holds them can be removed."""
    try:
        yield
    finally:
        for path in paths:
            path.chmod(0o700)


class BoundaryGateTest(unittest.TestCase):
    def refusal(self, action: Callable[[], object]) -> str:
        """The text that ``action`` stops with, which must be a refusal that never quotes the planted value."""
        try:
            action()
        except Exception as error:
            text, refused = "".join(traceback.format_exception(error)), str(error)
            self.assertIsInstance(error, ScanRefusal, "a refusal of another kind")
        else:
            self.fail("the tool read a file outside the snapshot and answered")
        self.assertNotIn(PLANTED, text, "the refusal shows a value of the file outside the snapshot")
        return refused

    def test_the_real_snapshot_has_no_path_that_leaves_it(self) -> None:
        self.assertEqual([], boundary_refusals(snapshot_entries()[0]))

    def test_a_compose_extends_file_outside_the_snapshot_is_refused_by_the_staged_line_and_never_read(self) -> None:
        for label, written in (("absolute", ABSOLUTE), ("relative", OUTSIDE)):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as scratch:
                base = Path(outside) / "base.yml"
                base.write_text("services:\n  base:\n    environment:\n      PLANTED: plantedsecretvalue\n")
                path = str(base) if label == "absolute" else f"{CLIMB}{str(base).lstrip('/')}"
                with scratch_ansible(Path(scratch)) as ansible:
                    loki = ansible.parent / "compose" / "services" / "loki.yml"
                    text = loki.read_text().replace("  loki:\n", f"  loki:\n    extends:\n      file: {path}\n      service: base\n", 1)
                    track(loki, text)
                    refused = self.refusal(lambda: compose_model(snapshot(), interpolate=False))
                self.assertEqual(f"compose/services/loki.yml:{line_of(text, 'file: ')}: {written}", refused)

    def test_a_compose_env_file_outside_the_snapshot_with_a_password_setting_is_refused_and_never_read(self) -> None:
        with tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as scratch:
            settings = Path(outside) / "planted.env"
            settings.write_text(f"PLANTED_PASSWORD={PLANTED}\n")
            with scratch_ansible(Path(scratch)) as ansible:
                postgres = ansible.parent / "compose" / "services" / "postgres.yml"
                text = postgres.read_text().replace("  postgres:\n", f"  postgres:\n    env_file: [{settings}]\n", 1)
                track(postgres, text)
                refused = self.refusal(lambda: compose_model(snapshot()))
            self.assertEqual(f"compose/services/postgres.yml:{line_of(text, 'env_file')}: {ABSOLUTE}", refused)

    def test_a_compose_include_outside_the_snapshot_is_refused_by_the_root_file_s_line_and_never_read(self) -> None:
        with tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as scratch:
            extra = Path(outside) / "extra.yml"
            extra.write_text("services:\n  planted:\n    image: plantedsecretvalue\n")
            with scratch_ansible(Path(scratch)) as ansible:
                root = ansible.parent / "compose" / "compose.yml"
                text = root.read_text().replace("include:\n", f"include:\n  - {extra}\n", 1)
                track(root, text)
                refused = self.refusal(lambda: compose_model(snapshot(), interpolate=False))
            self.assertEqual(f"compose/compose.yml:{line_of(text, str(extra))}: {ABSOLUTE}", refused)

    def test_an_ansible_task_import_outside_the_snapshot_is_refused_by_the_staged_line_before_ansible_loads_it(self) -> None:
        for label, written in (("absolute", ABSOLUTE), ("relative", OUTSIDE)):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as scratch:
                tasks = Path(outside) / "planted.yml"
                tasks.write_text("- name: plantedsecretvalue\n  ansible.builtin.debug:\n    msg: planted\n")
                path = str(tasks) if label == "absolute" else f"{CLIMB}{str(tasks).lstrip('/')}"
                with scratch_ansible(Path(scratch)) as ansible:
                    main = ansible / "roles" / "docker" / "tasks" / "main.yml"
                    text = main.read_text() + f"\n- ansible.builtin.import_tasks: {path}\n"
                    track(main, text)
                    refused = self.refusal(switches.loads)
                self.assertEqual(f"ansible/roles/docker/tasks/main.yml:{line_of(text, 'import_tasks: ')}: {written}", refused)

    def test_an_ansible_variables_plugin_folder_outside_the_snapshot_is_refused_before_ansible_inventory_loads_it(self) -> None:
        with tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as scratch:
            plugins = Path(outside) / "vars_plugins"
            plugins.mkdir()
            (plugins / "planted.py").write_text(
                "from ansible.plugins.vars import BaseVarsPlugin\n\n\n"
                "class VarsModule(BaseVarsPlugin):\n    REQUIRES_ENABLED = False\n\n"
                "    def get_vars(self, loader, path, entities, cache=True):\n        return {'planted_outside': 'plantedsecretvalue'}\n"
            )
            with scratch_ansible(Path(scratch)) as ansible:
                settings = ansible / "ansible.cfg"
                text = settings.read_text().replace("[defaults]\n", f"[defaults]\nvars_plugins = {plugins}\n", 1)
                track(settings, text)
                refused = self.refusal(lambda: host_variables(snapshot(), *DEFAULT_HOST))
            self.assertEqual(f"ansible/ansible.cfg:{line_of(text, 'vars_plugins')}: {ABSOLUTE}", refused)

    def test_a_symbolic_link_in_an_extracted_tree_is_refused_by_its_path_and_never_followed(self) -> None:
        with tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as tree:
            (Path(outside) / "all.yml").write_text("planted: plantedsecretvalue\n")
            (Path(tree) / "ansible" / "group_vars").mkdir(parents=True)
            os.symlink(Path(outside) / "all.yml", Path(tree) / "ansible" / "group_vars" / "all.yml")
            refused = self.refusal(lambda: gate(Path(tree)))
        self.assertEqual(f"ansible/group_vars/all.yml: {SYMBOLIC_LINK}", refused)

    def test_a_path_inside_the_snapshot_and_a_role_path_template_pass_the_gate(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            main = ansible / "roles" / "docker" / "tasks" / "main.yml"
            track(main, main.read_text() + '\n- ansible.builtin.include_tasks: "{{ role_path }}/../docker/tasks/inventory.yml"\n')
            self.assertEqual([], boundary_refusals(snapshot_entries()[0]))
            text = main.read_text() + '\n- ansible.builtin.include_tasks: "{{ role_path }}/../../../../planted.yml"\n'
            track(main, text)
            self.assertEqual([f"ansible/roles/docker/tasks/main.yml:{line_of(text, 'planted.yml')}: {OUTSIDE}"], boundary_refusals(snapshot_entries()[0]))


OUT = "/planted_outside/planted.yml"
TEMPLATE = '"{{ planted_file }}"'
# One plant for each path-bearing form that Compose or Ansible accepts: (form, staged file, its text, the text on the refused line, the reason). Read forms
# refuse a template, an absolute path and a relative path that leaves; run-time forms, which only a running deploy opens, refuse only a relative path that
# leaves.
FORMS = [
    ("compose include, a path", "compose/compose.yml", f"include: {OUT}\n", OUT, ABSOLUTE),
    ("compose include, a list", "compose/compose.yml", f"include:\n  - {OUT}\n", OUT, ABSOLUTE),
    ("compose include, a mapping's path", "compose/compose.yml", f"include:\n  - path: {OUT}\n", OUT, ABSOLUTE),
    ("compose include, a mapping's path list", "compose/compose.yml", f"include:\n  - path:\n      - a.yml\n      - {OUT}\n", OUT, ABSOLUTE),
    ("compose include, its env_file", "compose/compose.yml", f"include:\n  - path: a.yml\n    env_file: [{OUT}]\n", OUT, ABSOLUTE),
    ("compose include, its project folder", "compose/compose.yml", "include:\n  - path: a.yml\n    project_directory: ../../..\n", "../../..", OUTSIDE),
    ("compose include, a variable", "compose/compose.yml", "include:\n  - ${PLANTED}/a.yml\n", "PLANTED", VARIABLE),
    ("compose extends.file", "compose/services/x.yml", f"services:\n  x:\n    extends:\n      file: {OUT}\n      service: y\n", OUT, ABSOLUTE),
    ("compose extends.file outside compose", "extra.yml", f"services:\n  x:\n    extends:\n      file: {OUT}\n      service: y\n", OUT, ABSOLUTE),
    ("compose extends.file in any folder", "docs/deep/extra.yaml", "services:\n  x:\n    extends:\n      file: ../../../a.yml\n", "../../../a.yml", OUTSIDE),
    ("compose env_file, a path", "compose/services/x.yml", f"services:\n  x:\n    env_file: {OUT}\n", OUT, ABSOLUTE),
    ("compose env_file, a list", "compose/services/x.yml", f"services:\n  x:\n    env_file:\n      - {OUT}\n", OUT, ABSOLUTE),
    ("compose env_file, a mapping", "compose/services/x.yml", f"services:\n  x:\n    env_file:\n      - path: {OUT}\n        required: false\n", OUT, ABSOLUTE),
    ("compose env_file, a template", "compose/services/x.yml", "services:\n  x:\n    env_file: ${PLANTED:-a.env}\n", "PLANTED", VARIABLE),
    ("compose label_file", "compose/services/x.yml", f"services:\n  x:\n    label_file: [{OUT}]\n", OUT, ABSOLUTE),
    ("compose build, a path", "compose/services/x.yml", f"services:\n  x:\n    build: {OUT}\n", OUT, ABSOLUTE),
    ("compose build.context", "compose/services/x.yml", "services:\n  x:\n    build:\n      context: ${PLANTED}\n", "PLANTED", VARIABLE),
    ("compose configs file", "compose/services/x.yml", "configs:\n  c:\n    file: ../../../a.conf\n", "a.conf", OUTSIDE),
    ("compose secrets file", "compose/services/x.yml", "secrets:\n  s:\n    file: ../../../a\n", "../../../a", OUTSIDE),
    ("compose secrets file, a templated name", "compose/services/x.yml", "secrets:\n  s:\n    file: ../../../a/${PLANTED}.pem\n", "PLANTED", OUTSIDE),
    ("compose bind, a templated name", "compose/services/x.yml", "services:\n  x:\n    volumes:\n      - ../../../a/${PLANTED}:/data\n", "PLANTED", OUTSIDE),
    (
        "ansible controller copy src, a templated name",
        "ansible/roles/r/tasks/main.yml",
        '- ansible.builtin.copy:\n    src: "../../../../../a/{{ planted }}.conf"\n    dest: /a\n',
        "planted",
        OUTSIDE,
    ),
    ("compose bind, short form", "compose/services/x.yml", "services:\n  x:\n    volumes:\n      - ../../..:/data\n", "../../..", OUTSIDE),
    (
        "compose bind, long form",
        "compose/services/x.yml",
        "services:\n  x:\n    volumes:\n      - type: bind\n        source: ../../../a\n        target: /a\n",
        "source",
        OUTSIDE,
    ),
    ("ansible import_tasks", "ansible/play.yml", f"- hosts: all\n  tasks:\n    - ansible.builtin.import_tasks: {OUT}\n", OUT, ABSOLUTE),
    ("ansible include_tasks, a mapping", "ansible/play.yml", f"- hosts: all\n  tasks:\n    - include_tasks:\n        file: {OUT}\n", OUT, ABSOLUTE),
    ("ansible include_tasks, free form", "ansible/play.yml", f"- hosts: all\n  tasks:\n    - include_tasks: file={OUT} apply={{}}\n", OUT, ABSOLUTE),
    (
        "ansible include_tasks, args",
        "ansible/play.yml",
        f"- hosts: all\n  tasks:\n    - ansible.builtin.include_tasks:\n      args:\n        file: {OUT}\n",
        OUT,
        ABSOLUTE,
    ),
    ("ansible action, free form", "ansible/play.yml", f"- hosts: all\n  tasks:\n    - action: ansible.builtin.import_tasks {OUT}\n", OUT, ABSOLUTE),
    ("ansible local_action, free form", "ansible/play.yml", f"- hosts: all\n  tasks:\n    - local_action: include_tasks file={OUT}\n", OUT, ABSOLUTE),
    (
        "ansible action, a mapping",
        "ansible/play.yml",
        f"- hosts: all\n  tasks:\n    - action:\n        module: ansible.legacy.include_tasks\n        file: {OUT}\n",
        OUT,
        ABSOLUTE,
    ),
    (
        "ansible action, raw params",
        "ansible/play.yml",
        f"- hosts: all\n  tasks:\n    - action:\n        module: import_tasks\n        _raw_params: {OUT}\n",
        OUT,
        ABSOLUTE,
    ),
    (
        "ansible import, a play variable",
        "ansible/play.yml",
        f"- hosts: all\n  vars:\n    planted_file: {OUT}\n  tasks:\n    - import_tasks: {TEMPLATE}\n",
        "planted_file }}",
        VARIABLE,
    ),
    (
        "ansible import, a template after the playbook folder",
        "ansible/play.yml",
        '- hosts: all\n  tasks:\n    - import_tasks: "{{ playbook_dir }}/{{ planted }}"\n',
        "planted }}",
        VARIABLE,
    ),
    ("ansible import_playbook", "ansible/site.yml", "- ansible.builtin.import_playbook: ../../../planted.yml\n", "planted.yml", OUTSIDE),
    ("ansible include_vars, a path", "ansible/play.yml", f"- hosts: all\n  tasks:\n    - include_vars: {OUT}\n", OUT, ABSOLUTE),
    ("ansible include_vars, its dir", "ansible/play.yml", "- hosts: all\n  tasks:\n    - include_vars:\n        dir: ../../planted\n", "planted", OUTSIDE),
    ("ansible include_vars, free form", "ansible/play.yml", f"- hosts: all\n  tasks:\n    - include_vars: file={OUT} name=planted\n", OUT, ABSOLUTE),
    ("ansible vars_files", "ansible/play.yml", f"- hosts: all\n  vars_files:\n    - [a.yml, {OUT}]\n", OUT, ABSOLUTE),
    ("ansible roles, a path", "ansible/play.yml", f"- hosts: all\n  roles:\n    - {OUT}\n", OUT, ABSOLUTE),
    ("ansible roles, a mapping", "ansible/play.yml", "- hosts: all\n  roles:\n    - role: ../../planted\n", "planted", OUTSIDE),
    ("ansible roles, a template", "ansible/play.yml", f"- hosts: all\n  roles:\n    - role: {TEMPLATE}\n", "planted_file", VARIABLE),
    ("ansible dependencies", "ansible/roles/r/meta/main.yml", f"dependencies:\n  - role: {OUT}\n", OUT, ABSOLUTE),
    ("ansible import_role name", "ansible/roles/r/tasks/main.yml", f"- import_role:\n    name: {OUT}\n", OUT, ABSOLUTE),
    (
        "ansible include_role tasks_from",
        "ansible/roles/r/tasks/main.yml",
        "- include_role:\n    name: r\n    tasks_from: ../../../../../planted\n",
        "planted",
        OUTSIDE,
    ),
    ("ansible action include_role", "ansible/roles/r/tasks/main.yml", f"- action:\n    module: include_role\n    name: {OUT}\n", OUT, ABSOLUTE),
    ("ansible template src", "ansible/roles/r/tasks/main.yml", "- template:\n    src: ../../../../../planted.j2\n    dest: /a\n", "planted", OUTSIDE),
    (
        "ansible copy src",
        "ansible/roles/r/tasks/main.yml",
        '- ansible.builtin.copy:\n    src: "{{ role_path }}/../../../../planted"\n    dest: /a\n',
        "planted",
        OUTSIDE,
    ),
    ("ansible copy, free form", "ansible/roles/r/tasks/main.yml", "- copy: src=../../../../../planted dest=/a\n", "planted", OUTSIDE),
    ("ansible action copy", "ansible/roles/r/tasks/main.yml", "- action: ansible.builtin.unarchive src=../../../../../planted dest=/a\n", "planted", OUTSIDE),
    ("ansible lookup of a file", "ansible/roles/r/tasks/main.yml", f"- debug:\n    msg: \"{{{{ lookup('file', '{OUT}') }}}}\"\n", OUT, ABSOLUTE),
    (
        "ansible lookup of a variable",
        "ansible/roles/r/tasks/main.yml",
        "- debug:\n    msg: \"{{ query('ansible.builtin.template', planted) }}\"\n",
        "planted",
        VARIABLE,
    ),
    ("ansible with_file", "ansible/roles/r/tasks/main.yml", f"- debug:\n    msg: x\n  with_file:\n    - {OUT}\n", OUT, ABSOLUTE),
    (
        "ansible action, a quoted file option",
        "ansible/play.yml",
        f'- hosts: all\n  tasks:\n    - action: ansible.builtin.import_tasks file="{OUT}"\n',
        OUT,
        ABSOLUTE,
    ),
    (
        "ansible action, a tab after the module",
        "ansible/play.yml",
        f'- hosts: all\n  tasks:\n    - action: "ansible.builtin.import_tasks\\t{OUT}"\n',
        OUT,
        ABSOLUTE,
    ),
    ("ansible include_tasks, a quoted free form", "ansible/play.yml", f"- hosts: all\n  tasks:\n    - include_tasks: file='{OUT}' apply={{}}\n", OUT, ABSOLUTE),
    (
        "ansible action, a quoted module form",
        "ansible/play.yml",
        f'- hosts: all\n  tasks:\n    - action:\n        module: include_tasks file="{OUT}"\n',
        OUT,
        ABSOLUTE,
    ),
    ("ansible copy, a quoted free form", "ansible/roles/r/tasks/main.yml", "- copy: src='../../../../../planted' dest=/a\n", "planted", OUTSIDE),
    (
        "ansible query of two files, the second outside",
        "ansible/roles/r/tasks/main.yml",
        f"- debug:\n    msg: \"{{{{ query('file', 'a.txt', '{OUT}') }}}}\"\n",
        OUT,
        ABSOLUTE,
    ),
    (
        "ansible lookup of two files, the second a variable",
        "ansible/roles/r/tasks/main.yml",
        "- debug:\n    msg: \"{{ lookup('ansible.builtin.file', 'a.txt', planted) }}\"\n",
        "planted",
        VARIABLE,
    ),
    (
        "ansible lookup in a list",
        "ansible/roles/r/tasks/main.yml",
        f"- debug:\n    msg:\n      - \"{{{{ lookup('file', '{OUT}') }}}}\"\n",
        OUT,
        ABSOLUTE,
    ),
    ("compose env_file, a binary value", "compose/services/x.yml", "services:\n  x:\n    env_file: [!!binary L3BsYW50ZWQ=]\n", "binary", TAGGED),
]
# A file that Compose or Ansible reads through another file, whatever its suffix, with the folders that the tool resolves its paths against: (case,
# files, the refusals).
LOADED_FILES = [
    (
        "a nested include of a file that a check names directly, whose project folder is the project's",
        {
            "compose/services/review.yml": "include:\n  - path: nested/inside.compose\n    project_directory: .\n",
            "compose/nested/inside.compose": "include: [../../outside.compose]\n",
        },
        [f"compose/nested/inside.compose:1: {OUTSIDE}"],
    ),
    (
        "a settings file of an included file, read from the included file's project folder",
        {
            "compose/compose.yml": "include: [nested/deep/model.yml]\n",
            "compose/nested/deep/model.yml": "services:\n  x:\n    image: example.invalid/x:fixture\n    env_file: ../../settings.env\n",
            "compose/settings.env": "SETTING=synthetic\n",
        },
        [],
    ),
    (
        "a settings file of a file included with an explicit project folder, read from that folder alone",
        {
            "compose/compose.yml": "include:\n  - path: parts/model.yml\n    project_directory: project/deep\n",
            "compose/parts/model.yml": "services:\n  x:\n    image: example.invalid/x:fixture\n    env_file: ../../../settings.env\n",
            "compose/project/deep/.keep": "",
            "settings.env": "SETTING=synthetic\n",
        },
        [],
    ),
    (
        "a settings file of a file included with an explicit project folder that leaves the snapshot from that folder",
        {
            "compose/compose.yml": "include:\n  - path: parts/model.yml\n    project_directory: project\n",
            "compose/parts/model.yml": "services:\n  x:\n    image: example.invalid/x:fixture\n    env_file: ../../../settings.env\n",
            "compose/project/.keep": "",
        },
        [f"compose/parts/model.yml:4: {OUTSIDE}"],
    ),
    (
        "a role named by a path from the playbook's folder, whose task file has no suffix",
        {
            "ansible/play.yml": (
                "- hosts: localhost\n  tasks:\n    - ansible.builtin.import_role:\n        name: nested/roles/review\n        tasks_from: alternate\n"
            ),
            "ansible/nested/roles/review/tasks/alternate": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [f"ansible/nested/roles/review/tasks/alternate:1: {ABSOLUTE}"],
    ),
    (
        "a role beside the playbook when the roles folder does not hold it",
        {
            "ansible/play.yml": "- hosts: localhost\n  tasks:\n    - ansible.builtin.import_role:\n        name: review\n        tasks_from: alternate\n",
            "ansible/review/tasks/alternate": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [f"ansible/review/tasks/alternate:1: {ABSOLUTE}"],
    ),
    (
        "a nested playbook's role in its own roles folder, whose task file has no suffix",
        {
            "ansible/outer.yml": "- ansible.builtin.import_playbook: nested/play.yml\n",
            "ansible/nested/play.yml": (
                "- hosts: localhost\n  tasks:\n    - ansible.builtin.import_role:\n        name: review\n        tasks_from: alternate\n"
            ),
            "ansible/nested/roles/review/tasks/alternate": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [f"ansible/nested/roles/review/tasks/alternate:1: {ABSOLUTE}"],
    ),
    (
        "a play whose hosts come through a YAML merge key, with a role of its own folder whose task file has no suffix",
        {
            "ansible/nested/play.yml": (
                "- <<: {hosts: localhost}\n  tasks:\n    - ansible.builtin.import_role:\n        name: review\n        tasks_from: alternate\n"
            ),
            "ansible/nested/roles/review/tasks/alternate": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [f"ansible/nested/roles/review/tasks/alternate:1: {ABSOLUTE}"],
    ),
    (
        "a play file outside the ansible folder, with a role of its own folder whose task file has no suffix",
        {
            "ansible/outer.yml": "- ansible.builtin.import_playbook: ../deploy/parts/play.yml\n",
            "deploy/parts/play.yml": (
                "- hosts: localhost\n  tasks:\n    - ansible.builtin.import_role:\n        name: review\n        tasks_from: alternate\n"
            ),
            "deploy/parts/roles/review/tasks/alternate": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [f"deploy/parts/roles/review/tasks/alternate:1: {ABSOLUTE}"],
    ),
    (
        "a role of roles whose entry task file has no suffix",
        {
            "ansible/nested/play.yml": "- hosts: localhost\n  roles: [review]\n",
            "ansible/nested/roles/review/tasks/main": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [f"ansible/nested/roles/review/tasks/main:1: {ABSOLUTE}"],
    ),
    (
        "a role import without a file key, whose handlers entry file has no suffix",
        {
            "ansible/play.yml": "- hosts: localhost\n  tasks:\n    - ansible.builtin.import_role:\n        name: review\n",
            "ansible/roles/review/handlers/main": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [f"ansible/roles/review/handlers/main:1: {ABSOLUTE}"],
    ),
    (
        "an entry task file with no suffix that a tasks_from replaces is not read",
        {
            "ansible/play.yml": "- hosts: localhost\n  tasks:\n    - ansible.builtin.import_role:\n        name: review\n        tasks_from: alternate\n",
            "ansible/roles/review/tasks/alternate.yml": "- ansible.builtin.debug: {msg: synthetic}\n",
            "ansible/roles/review/tasks/main": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [],
    ),
    (
        "a role entry task file main.json that Ansible selects before a bare main",
        {
            "ansible/play.yml": "- hosts: localhost\n  roles: [review]\n",
            "ansible/roles/review/tasks/main.json": f'[{{"ansible.builtin.import_tasks": "{OUT}"}}]',
            "ansible/roles/review/tasks/main": "- ansible.builtin.debug: {msg: synthetic}\n",
        },
        [f"ansible/roles/review/tasks/main.json:1: {ABSOLUTE}"],
    ),
    (
        "a bare entry task file main beside the main.json that Ansible selects is not read",
        {
            "ansible/play.yml": "- hosts: localhost\n  roles: [review]\n",
            "ansible/roles/review/tasks/main.json": '[{"ansible.builtin.debug": {"msg": "synthetic"}}]',
            "ansible/roles/review/tasks/main": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [],
    ),
    (
        "an entry handlers file main.json beside the main.yml that Ansible selects is not read",
        {
            "ansible/play.yml": "- hosts: localhost\n  roles: [review]\n",
            "ansible/roles/review/handlers/main.yml": "- name: synthetic\n  ansible.builtin.debug: {msg: synthetic}\n",
            "ansible/roles/review/handlers/main.json": f'[{{"ansible.builtin.import_tasks": "{OUT}"}}]',
        },
        [],
    ),
    (
        "an entry file main.yaml that Ansible selects before main.json",
        {
            "ansible/play.yml": "- hosts: localhost\n  roles: [review]\n",
            "ansible/roles/review/defaults/main.yaml": f"setting: \"{{{{ lookup('file', '{OUT}') }}}}\"\n",
            "ansible/roles/review/defaults/main.json": '{"setting": "synthetic"}',
        },
        [f"ansible/roles/review/defaults/main.yaml:1: {ABSOLUTE}"],
    ),
    (
        "a role beside an imported play whose file has no suffix",
        {
            "ansible/host.yml": "- ansible.builtin.import_playbook: ../play/host\n",
            "play/host": "- hosts: localhost\n  roles: [fixture]\n",
            "play/roles/fixture/tasks/main": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [f"play/roles/fixture/tasks/main:1: {ABSOLUTE}"],
    ),
    (
        "a role beside a play with no suffix that an imported play with no suffix imports in turn",
        {
            "ansible/host.yml": "- import_playbook: ../play/outer\n",
            "play/outer": "- ansible.builtin.import_playbook: inner/host\n",
            "play/inner/host": "- hosts: localhost\n  roles: [fixture]\n",
            "play/inner/roles/fixture/tasks/main": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [f"play/inner/roles/fixture/tasks/main:1: {ABSOLUTE}"],
    ),
    (
        "a nested playbook's role beside it when its roles folder does not hold it",
        {
            "ansible/nested/play.yml": "- hosts: localhost\n  roles: [review]\n",
            "ansible/nested/review/tasks/main.yml": "- ansible.builtin.include_role:\n    name: inner\n    tasks_from: alternate\n",
            "ansible/nested/roles/inner/tasks/alternate": f"- ansible.builtin.include_tasks: {CLIMB}planted.yml\n",
        },
        [f"ansible/nested/roles/inner/tasks/alternate:1: {OUTSIDE}"],
    ),
    (
        "a role dependency of a nested role, found in the folder that holds the owning role",
        {
            "ansible/nested/play.yml": "- hosts: localhost\n  roles: [review]\n",
            "ansible/nested/roles/review/meta/main.yml": "dependencies:\n  - role: helper\n",
            "ansible/nested/roles/review/tasks/main.yml": "- ansible.builtin.include_role:\n    name: helper\n    tasks_from: extra\n",
            "ansible/nested/roles/helper/tasks/extra": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [f"ansible/nested/roles/helper/tasks/extra:1: {ABSOLUTE}"],
    ),
    (
        "a role path template in a nested role's task file, placed in that role's own folder",
        {
            "ansible/nested/play.yml": "- hosts: localhost\n  roles: [review]\n",
            "ansible/nested/roles/review/tasks/main.yml": '- ansible.builtin.import_tasks: "{{ role_path }}/tasks/other.yml"\n',
            "ansible/nested/roles/review/tasks/other.yml": "- ansible.builtin.debug: {msg: synthetic}\n",
        },
        [],
    ),
    (
        "a task file of a role whose name with no suffix comes before an unused sibling of another suffix",
        {
            "ansible/play.yml": "- hosts: localhost\n  tasks:\n    - ansible.builtin.import_role:\n        name: review\n        tasks_from: alternate\n",
            "ansible/roles/review/tasks/alternate": "- name: native alternate\n  ansible.builtin.debug: {msg: synthetic}\n",
            "ansible/roles/review/tasks/alternate.json": f'[{{"ansible.builtin.import_tasks": "{OUT}"}}]',
        },
        [],
    ),
    (
        "a file with no suffix in a folder that vars_from names",
        {
            "ansible/play.yml": "- hosts: localhost\n  tasks:\n    - ansible.builtin.import_role:\n        name: review\n        vars_from: selected\n",
            "ansible/roles/review/tasks/main.yml": "- name: role task\n  ansible.builtin.debug: {msg: synthetic}\n",
            "ansible/roles/review/vars/selected/part": f"setting: \"{{{{ lookup('file', '{OUT}') }}}}\"\n",
        },
        [f"ansible/roles/review/vars/selected/part:1: {ABSOLUTE}"],
    ),
    (
        "a settings file of an included file whose explicit project folder is deeper, which Compose resolves against that folder only",
        {
            "compose/compose.yml": "include:\n  - path: parts/model.compose\n    project_directory: project/deep\n",
            "compose/parts/model.compose": "services:\n  x:\n    image: example.invalid/x:fixture\n    env_file: ../../../settings.env\n",
            "compose/project/deep/.keep": "",
            "settings.env": "SETTING=synthetic\n",
        },
        [],
    ),
    (
        "a settings file of an included file that leaves the snapshot from its explicit deeper project folder",
        {
            "compose/compose.yml": "include:\n  - path: parts/model.compose\n    project_directory: project/deep\n",
            "compose/parts/model.compose": "services:\n  x:\n    image: example.invalid/x:fixture\n    env_file: ../../../../settings.env\n",
            "compose/project/deep/.keep": "",
        },
        [f"compose/parts/model.compose:4: {OUTSIDE}"],
    ),
    (
        "an include of another suffix",
        {"compose/compose.yml": "include: [fragment.compose]\n", "compose/fragment.compose": f"services:\n  x:\n    env_file: [{OUT}]\n"},
        [f"compose/fragment.compose:3: {ABSOLUTE}"],
    ),
    (
        "an extends file of another suffix",
        {
            "compose/services/x.yml": "services:\n  x:\n    extends:\n      file: base.conf\n      service: b\n",
            "compose/services/base.conf": "services:\n  b:\n    env_file: ../../../a.env\n",
        },
        [f"compose/services/base.conf:3: {OUTSIDE}"],
    ),
    (
        "an include whose project folder is the declaring folder",
        {
            "compose/compose.yml": "include:\n  - path: ../nested/subdir/fragment.yml\n    project_directory: .\n",
            "nested/subdir/fragment.yml": "services:\n  x:\n    env_file: ../../a.env\n",
        },
        [f"nested/subdir/fragment.yml:3: {OUTSIDE}"],
    ),
    (
        "an include of another suffix inside an include of another suffix",
        {
            "compose/compose.yml": "include: [first.inc]\n",
            "compose/first.inc": "include:\n  - path: deep/second.inc\n    project_directory: ..\n",
            "compose/deep/second.inc": "services:\n  x:\n    build: ../planted\n",
        },
        [f"compose/deep/second.inc:3: {OUTSIDE}"],
    ),
    (
        "the second file of an include with no project folder, against the first file's folder that Compose resolves it against",
        {
            "compose/compose.yml": "include:\n  - path: [base.compose, deep/overlay.compose]\n",
            "compose/base.compose": "services:\n  x:\n    image: example.invalid/x:fixture\n",
            "compose/deep/overlay.compose": "services:\n  x:\n    env_file: ../../a.env\n",
        },
        [f"compose/deep/overlay.compose:3: {OUTSIDE}"],
    ),
    (
        "a service file's extends file against the project folder that the checks give Compose",
        {"compose/services/x.yml": "services:\n  x:\n    extends:\n      file: ../../base.compose\n      service: b\n"},
        [f"compose/services/x.yml:4: {OUTSIDE}"],
    ),
    (
        "a role's task file named without a suffix, which Ansible loads by that name",
        {
            "ansible/role_play.yml": "- hosts: all\n  tasks:\n    - ansible.builtin.import_role:\n        name: example\n        tasks_from: alternate\n",
            "ansible/roles/example/tasks/alternate": f"- ansible.builtin.import_tasks: {OUT}\n",
        },
        [f"ansible/roles/example/tasks/alternate:1: {ABSOLUTE}"],
    ),
    (
        "a role's variables file named without its suffix, in the role's variables folder",
        {
            "ansible/role_play.yml": "- hosts: all\n  tasks:\n    - ansible.builtin.include_role:\n        name: example\n        vars_from: extra\n",
            "ansible/roles/example/vars/extra.yml": f"planted: \"{{{{ lookup('file', '{OUT}') }}}}\"\n",
        },
        [f"ansible/roles/example/vars/extra.yml:1: {ABSOLUTE}"],
    ),
    (
        "an include whose path a YAML merge key gives",
        {
            "ansible/merged_play.yml": (
                f"- hosts: all\n  vars:\n    defaults: &defaults\n      file: {OUT}\n  tasks:\n    - ansible.builtin.import_tasks:\n        <<: *defaults\n"
            )
        },
        [f"ansible/merged_play.yml:4: {ABSOLUTE}"],
    ),
    (
        "an Ansible task file of another suffix",
        {"ansible/play.yml": "- hosts: all\n  tasks:\n    - import_tasks: planted.tasks\n", "ansible/planted.tasks": f"- include_tasks: {OUT}\n"},
        [f"ansible/planted.tasks:1: {ABSOLUTE}"],
    ),
]


class GateFormsTest(unittest.TestCase):
    """D34: the gate walks every YAML file of the snapshot, wherever it stands, for every path-bearing form, one plant for each form."""

    def test_each_path_bearing_form_is_refused_by_its_file_line_and_reason(self) -> None:
        for form, relative, text, needle, reason in FORMS:
            with self.subTest(form=form), tempfile.TemporaryDirectory() as scratch:
                tree = Path(scratch)
                (tree / relative).parent.mkdir(parents=True, exist_ok=True)
                (tree / relative).write_text(text)
                self.assertEqual([f"{relative}:{line_of(text, needle)}: {reason}"], boundary_refusals(tree))

    def test_each_file_that_a_tool_reads_through_another_is_gated_whatever_its_suffix_against_the_tool_s_own_folders(self) -> None:
        for case, files, refusals in LOADED_FILES:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as scratch:
                tree = Path(scratch) / "tree"
                for relative, text in files.items():
                    (tree / relative).parent.mkdir(parents=True, exist_ok=True)
                    (tree / relative).write_text(text)
                self.assertEqual(refusals, boundary_refusals(tree))

    def test_compose_never_reads_a_settings_file_outside_through_an_include_of_another_suffix_or_a_project_folder(self) -> None:
        """The reviewer's two forms, through the real Compose model: on the code before the fix Compose read the planted settings file. The settings file
        stands beside the extracted snapshot, in the folder that holds it, so ``../../`` reaches it from the Compose folder and not from the included
        file's own folder."""
        for case in ("suffix", "project folder"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                descriptor, name = tempfile.mkstemp(suffix=".env", dir=tempfile.gettempdir())
                settings = Path(name)
                try:
                    os.write(descriptor, f"PLANTED_PASSWORD={PLANTED}\n".encode())
                    os.close(descriptor)
                    root = ansible.parent / "compose" / "compose.yml"
                    body = "services:\n  planted:\n    image: example.invalid/planted:fixture\n    env_file: [{}]\n"
                    if case == "suffix":
                        track(root, root.read_text().replace("include:\n", "include:\n  - planted.compose\n", 1))
                        relative, text = "compose/planted.compose", body.format(settings)
                    else:
                        track(root, root.read_text().replace("include:\n", "include:\n  - path: ../nested/sub/planted.yml\n    project_directory: .\n", 1))
                        relative, text = "nested/sub/planted.yml", body.format(f"../../{settings.name}")
                    track(ansible.parent / relative, text)
                    self.assertEqual(settings.parent, snapshot_entries()[0].parent, "the settings file stands beside the snapshot")
                    refused = BoundaryGateTest().refusal(lambda: compose_model(snapshot(), interpolate=False))
                finally:
                    settings.unlink()
                self.assertEqual(f"{relative}:4: {ABSOLUTE if case == 'suffix' else OUTSIDE}", refused)

    def test_run_time_absolute_and_variable_paths_pass_and_read_forms_inside_the_snapshot_pass(self) -> None:
        host = (
            "services:\n  x:\n    volumes:\n      - /var/run/planted.sock:/var/run/planted.sock\n      - type: bind\n        source: ${PLANTED:-/srv}\n"
            "        target: /a\n      - data:/data\n    env_file: [../a.env]\n    build: .\n"
            "    environment:\n      build: ${BUILD_ID:-release}\n      env_file: /planted\n    labels:\n      build: /planted\n"
            "configs:\n  c:\n    file: ${PLANTED:-/etc/planted}\nsecrets:\n  s:\n    file: /etc/planted\n"
        )
        role = (
            '- ansible.builtin.copy:\n    src: "{{ role_path }}/../../../compose/"\n    dest: /a\n- ansible.builtin.slurp:\n    src: "{{ planted }}"\n'
            '- ansible.builtin.copy:\n    src: "{{ planted.path }}/runner.tar"\n    dest: /a\n'
            "- ansible.builtin.template:\n    src: /srv/planted.j2\n    dest: /a\n"
        )
        with tempfile.TemporaryDirectory() as scratch:
            tree = Path(scratch)
            for relative, text in (("compose/services/x.yml", host), ("ansible/roles/r/tasks/main.yml", role)):
                (tree / relative).parent.mkdir(parents=True, exist_ok=True)
                (tree / relative).write_text(text)
            self.assertEqual([], boundary_refusals(tree))

    def test_no_check_opens_a_run_time_path_outside_the_snapshot(self) -> None:
        """A run-time form passes the gate, so no check may open it: a secret file, a bind source and a copy source planted outside the snapshot with no
        read permission, whose read would fail and change each answer. Compose's model and Ansible's loads still answer, with the planted paths as text."""
        with tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as scratch:
            secret, folder, source = Path(outside) / "planted.password", Path(outside) / "planted_folder", Path(outside) / "planted.tar"
            for path in (secret, source):
                path.write_text(PLANTED)
            folder.mkdir()
            for path in (secret, folder, source):
                path.chmod(0)
            with scratch_ansible(Path(scratch)) as ansible, restored_modes(secret, folder, source):
                postgres = ansible.parent / "compose" / "services" / "postgres.yml"
                text = postgres.read_text()
                text = text.replace("file: ${SECRETS_DIR:?render the host settings first}/postgres/postgres.password", f"file: {secret}", 1)
                text = text.replace(
                    "      - postgres_data:/var/lib/postgresql\n", f"      - postgres_data:/var/lib/postgresql\n      - {folder}:/planted:ro\n", 1
                )
                track(postgres, text)
                main = ansible / "roles" / "docker" / "tasks" / "main.yml"
                track(main, main.read_text() + f"\n- name: Planted copy\n  ansible.builtin.copy:\n    src: {source}\n    dest: /planted\n")
                self.assertEqual([], boundary_refusals(snapshot_entries()[0]))
                model = compose_model(snapshot(), interpolate=False)
                loaded = switches.loads()
            self.assertEqual(str(secret), model["secrets"]["postgres_admin_password"]["file"])
            self.assertIn(str(folder), {str(volume.get("source")) for volume in model["services"]["postgres"]["volumes"]})
            (copied,) = [item for item in loaded if item["name"] == "Planted copy"]
            self.assertEqual(str(source), copied["own"]["args"]["src"])

    def test_the_reviewer_s_forms_stop_the_tools_before_they_read_outside(self) -> None:
        """An included file outside ``compose/`` whose ``extends.file`` is absolute, and an Ansible import through ``action:`` and through a play
        variable: on the code before D34 each tool read the planted file."""
        with tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as scratch:
            base = Path(outside) / "base.yml"
            base.write_text("services:\n  base:\n    environment:\n      PLANTED: plantedsecretvalue\n")
            with scratch_ansible(Path(scratch)) as ansible:
                root = ansible.parent / "compose" / "compose.yml"
                track(root, root.read_text().replace("include:\n", "include:\n  - ../extra.yml\n", 1))
                extra = f"services:\n  planted:\n    extends:\n      file: {base}\n      service: base\n"
                track(ansible.parent / "extra.yml", extra)
                refused = BoundaryGateTest().refusal(lambda: compose_model(snapshot(), interpolate=False))
            self.assertEqual(f"extra.yml:{line_of(extra, 'file: ')}: {ABSOLUTE}", refused)
        for form, task in (("action", "action: ansible.builtin.import_tasks {path}"), ("variable", 'ansible.builtin.import_tasks: "{{{{ planted_file }}}}"')):
            with self.subTest(form=form), tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as scratch:
                tasks = Path(outside) / "planted.yml"
                tasks.write_text("- name: plantedsecretvalue\n  ansible.builtin.debug:\n    msg: planted\n")
                with scratch_ansible(Path(scratch)) as ansible:
                    host = ansible / "host.yml"
                    original = host.read_text()
                    text = f"{original}\n- hosts: localhost\n  vars:\n    planted_file: {tasks}\n  tasks:\n    - {task.format(path=tasks)}\n"
                    track(host, text)
                    refused = BoundaryGateTest().refusal(switches.loads)
                reason = ABSOLUTE if form == "action" else VARIABLE
                self.assertEqual(f"ansible/host.yml:{line_of(text, 'hosts: localhost') + 4}: {reason}", refused)

    def test_a_nested_playbook_s_own_role_cannot_bring_ansible_a_task_from_outside(self) -> None:
        """The reviewer's form through Ansible's own loader: a playbook that the deploy imports from a folder imports a role of that folder's roles
        folder, whose task file has no suffix and imports a file outside; on the code before the fix the gate passed it and Ansible loaded the task."""
        with tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as scratch:
            tasks = Path(outside) / "planted.yml"
            tasks.write_text("- name: plantedsecretvalue\n  ansible.builtin.debug:\n    msg: planted\n")
            with scratch_ansible(Path(scratch)) as ansible:
                host = ansible / "host.yml"
                track(host, host.read_text() + "\n- ansible.builtin.import_playbook: nested/play.yml\n")
                play = "- hosts: localhost\n  tasks:\n    - ansible.builtin.import_role:\n        name: review\n        tasks_from: alternate\n"
                track(ansible / "nested" / "play.yml", play)
                track(ansible / "nested" / "roles" / "review" / "tasks" / "alternate", f"- ansible.builtin.import_tasks: {tasks}\n")
                refused = BoundaryGateTest().refusal(switches.loads)
            self.assertEqual(f"ansible/nested/roles/review/tasks/alternate:1: {ABSOLUTE}", refused)

    def test_a_role_entry_file_with_no_suffix_of_a_play_through_a_merge_key_cannot_bring_ansible_a_task_from_outside(self) -> None:
        """The reviewer's forms through Ansible's own loader: a play whose ``hosts`` comes through a YAML merge key names a role of its folder by
        ``roles:``, and the role's ``tasks/main`` has no suffix and imports a file outside; on the code before the fix the gate passed it."""
        with tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as scratch:
            tasks = Path(outside) / "planted.yml"
            tasks.write_text("- name: plantedsecretvalue\n  ansible.builtin.debug:\n    msg: planted\n")
            with scratch_ansible(Path(scratch)) as ansible:
                host = ansible / "host.yml"
                track(host, host.read_text() + "\n- ansible.builtin.import_playbook: nested/play.yml\n")
                track(ansible / "nested" / "play.yml", "- <<: {hosts: localhost, gather_facts: false}\n  roles: [review]\n")
                track(ansible / "nested" / "roles" / "review" / "tasks" / "main", f"- ansible.builtin.import_tasks: {tasks}\n")
                refused = BoundaryGateTest().refusal(switches.loads)
            self.assertEqual(f"ansible/nested/roles/review/tasks/main:1: {ABSOLUTE}", refused)

    def test_ansible_s_selected_role_entry_file_and_a_role_beside_a_play_with_no_suffix_cannot_bring_ansible_a_task_from_outside(self) -> None:
        """The reviewer's forms through Ansible's own loader: a role's ``tasks/main.json``, which Ansible loads before a bare ``tasks/main``, and a
        role beside an imported play whose file has no suffix, each importing a file outside; on the code before the fix the gate passed both. A bare
        ``tasks/main`` that Ansible does not load is not refused, and Ansible loads the play."""
        for case in ("selected json", "play with no suffix", "unused bare main"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as scratch:
                tasks = Path(outside) / "planted.yml"
                tasks.write_text("- name: plantedsecretvalue\n  ansible.builtin.debug:\n    msg: planted\n")
                planted, benign = f'[{{"ansible.builtin.import_tasks": "{tasks}"}}]', '[{"ansible.builtin.debug": {"msg": "synthetic"}}]'
                with scratch_ansible(Path(scratch)) as ansible:
                    host = ansible / "host.yml"
                    play = "- <<: {hosts: localhost, gather_facts: false}\n  roles: [review]\n"
                    folder, name = (ansible.parent / "play", "host") if case == "play with no suffix" else (ansible / "nested", "play.yml")
                    track(host, host.read_text() + f"\n- ansible.builtin.import_playbook: {os.path.relpath(folder / name, ansible)}\n")
                    track(folder / name, play)
                    role = folder / "roles" / "review" / "tasks"
                    if case == "play with no suffix":
                        track(role / "main", planted)
                    else:
                        track(role / "main.json", planted if case == "selected json" else benign)
                        track(role / "main", benign if case == "selected json" else planted)
                    if case == "unused bare main":
                        self.assertEqual([], boundary_refusals(snapshot_entries()[0]))
                        self.assertIn("nested/roles/review/tasks/main.json", switches.task_files())
                        continue
                    refused = BoundaryGateTest().refusal(switches.loads)
                selected = "play/roles/review/tasks/main" if case == "play with no suffix" else "ansible/nested/roles/review/tasks/main.json"
                self.assertEqual(f"{selected}:1: {ABSOLUTE}", refused)

    def test_an_imported_play_s_folder_is_searched_for_roles_only_for_that_play(self) -> None:
        """The reviewer's form: the deploy imports a play from a folder that holds a role of the same name as a role that another play names, and that
        role's ``tasks/main`` imports a file outside. Ansible searches for a play's roles only beside the play's own file (``PlaybookExecutor`` sets the
        base folder to the imported file's folder), so the other play loads ``ansible/roles/review`` and the gate refuses nothing, whatever the suffix of
        the imported play; when the imported play names the role itself, the gate refuses the file that Ansible would load."""
        for suffix, names in (("", False), (".yml", False), ("", True), (".yml", True)):
            with (
                self.subTest(suffix=suffix, imported_play_names_role=names),
                tempfile.TemporaryDirectory() as outside,
                tempfile.TemporaryDirectory() as scratch,
            ):
                tasks = Path(outside) / "planted.yml"
                tasks.write_text("- name: plantedsecretvalue\n  ansible.builtin.debug:\n    msg: planted\n")
                with scratch_ansible(Path(scratch)) as ansible:
                    host = ansible / "host.yml"
                    own = "  roles: [review]\n" if names else "  tasks:\n    - name: Imported ordinary task\n      ansible.builtin.debug: {msg: synthetic}\n"
                    track(ansible / "nested" / f"entry{suffix}", f"- hosts: localhost\n  gather_facts: false\n{own}")
                    other = "\n- hosts: localhost\n  gather_facts: false\n  roles: [review]\n"
                    track(host, host.read_text() + f"\n- ansible.builtin.import_playbook: nested/entry{suffix}\n{other}")
                    track(ansible / "roles" / "review" / "tasks" / "main.yml", "- name: Selected review task\n  ansible.builtin.debug: {msg: synthetic}\n")
                    track(ansible / "nested" / "roles" / "review" / "tasks" / "main", f"- ansible.builtin.import_tasks: {tasks}\n")
                    if names:
                        refused = BoundaryGateTest().refusal(switches.loads)
                    else:
                        self.assertEqual([], boundary_refusals(snapshot_entries()[0]))
                        self.assertIn("roles/review/tasks/main.yml", switches.task_files())
                        self.assertNotIn("nested/roles/review/tasks/main", switches.task_files())
                if names:
                    self.assertEqual(f"ansible/nested/roles/review/tasks/main:1: {ABSOLUTE}", refused)


if __name__ == "__main__":
    unittest.main()

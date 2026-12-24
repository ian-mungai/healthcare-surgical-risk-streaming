"""No ``stat`` task of a secret file computes a checksum or a content type: a checksum is a value of the secret, and a verbose run prints the result of a stat.

Ansible's ``stat`` computes a SHA-1 of a readable file unless ``get_checksum`` is false, and the joined stack runner runs the deploy with ``-v``. The rule is
closed: every ``stat`` task of every tracked playbook and task file (``.yml`` and ``.yaml``) sets both options to false, except the ones listed here, each of
which reads no secret or hides its result (``no_log``), as every task that uses that result does. A new ``stat`` task therefore sets both options or is added
here by a change that a review sees. A task names the module as its key or through ``action`` or ``local_action``; its options count only as a mapping, so a
``stat`` that gives them as a text never passes. That name must be plain text in every task: a template could name ``stat``, which no read of the file can
tell, so a templated name there is refused.
The name is read as Ansible's own ``split_args`` reads it (a split at a space or a newline only, a quoted or templated stretch kept whole), not at any
white space, so a template after a tab or inside a quoted, continued name is refused too. What a ``set_fact`` holds is facts, not tasks: a fact named
``action`` is no task key, but an ``action`` key beside it in the task or in any other task is still read.

Setting both to false is enough only while nothing else can set them. The module takes an alias of an option over the option itself (``mime`` turns
``get_mime`` back on), and it reads the aliases after Ansible has merged each source of arguments. So the options and the task's own ``args`` may name only
the options and aliases of the installed module's argument spec, without the aliases of ``get_checksum`` and ``get_mime``: an alias that a later Ansible adds
to either is refused too. This also refuses a nested ``args``, the internal keys through which Ansible adds templated arguments and a templated name. Both
sources must be mappings, as a template in the place of ``args`` can add any name, and ``module`` holds no arguments after the module's name. No
``module_defaults``, wherever it is set, names the module or an action group, which can hold it: no file is followed to find the tasks that inherit it. The
verbose runs of the secret checks are in ``tests/slow``.
"""

from __future__ import annotations

import contextlib
import importlib
import json
import tempfile
import unittest
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.stack.yaml_text import load_yaml

ROOT = Path(__file__).resolve().parents[2]
ANSIBLE = ROOT / "ansible"
STAT = ("ansible.builtin.stat", "ansible.legacy.stat", "stat")
# The names of the module whose arguments are facts: what it holds is no task, whatever the facts are named.
SET_FACT = ("ansible.builtin.set_fact", "ansible.legacy.set_fact", "set_fact")
# The task keys that name their module in their value: as the first word of a text, or as the first word of the ``module`` entry of a mapping.
NAMED_IN_VALUE = ("action", "local_action")
# The marks that start a template.
TEMPLATE_MARKS = ("{{", "{%", "{#")
# The options that make a checksum and a content type.
COMPUTING = ("get_checksum", "get_mime")
# The stat tasks that read no secret, as (file under ansible/, task name): public configuration, the Docker socket and the runner checkout, which holds none.
NO_SECRET = {
    ("roles/airbyte/tasks/release.yml", "Read the checksum of each values file"),
    ("roles/compose_stack/tasks/render_environment.yml", "Read the group of the Docker socket"),
    ("roles/runner_checkout/tasks/archive.yml", "Look at the new folder without following a link"),
    ("roles/runner_checkout/tasks/finish.yml", "Look at the folder itself and the Git folder"),
    ("roles/runner_checkout/tasks/folders.yml", "Look at the runner folder without following a link"),
    ("roles/runner_checkout/tasks/folders.yml", "Look at the runner folder and the commit's folder without following a link"),
    ("roles/runner_checkout/tasks/folders.yml", "Look for the finished marker of this commit's folder"),
    ("roles/runner_checkout/tasks/python.yml", "Look at the published name of the installed interpreter without following a link"),
    ("roles/runner_checkout/tasks/python.yml", "Look at the folder that the link names without following a link"),
    ("roles/runner_checkout/tasks/python.yml", "Look for the marker that names the archive of the installed interpreter"),
    ("roles/runner_checkout/tasks/python.yml", "Look at the folder of the interpreters without following a link"),
}


# The stat task that needs the digest of a file that can hold a secret, and the name of its result: every task of its file that uses the result hides it.
HIDDEN = {("roles/unit_start/tasks/main.yml", "Read the files that the unit starts with"): "unit_start_state"}

# The names beside ``get_mime`` that Ansible 2.22.0 reads as it, even when ``get_mime`` is also there.
MIME_ALIASES = ("mime", "mime_type", "mime-type")
BOTH_OFF = "path: /x, get_checksum: false, get_mime: false"


def argument_sources(extra: str) -> Iterator[tuple[str, str]]:
    """A task named x with both options false and ``extra`` added, once in each place where a task can give a stat its arguments as a mapping."""
    for module in STAT:
        yield f"{module} options", f"- name: x\n  {module}: {{{BOTH_OFF}, {extra}}}\n"
        yield f"args beside {module}", f"- name: x\n  {module}: {{{BOTH_OFF}}}\n  args: {{{extra}}}\n"
    for key in NAMED_IN_VALUE:
        yield f"{key} options", f"- name: x\n  {key}: {{module: stat, {BOTH_OFF}, {extra}}}\n"
        yield f"args beside {key}", f"- name: x\n  {key}: {{module: stat, {BOTH_OFF}}}\n  args: {{{extra}}}\n"


class SpecRead(Exception):
    """Ends the ``main`` of Ansible's ``stat`` module at its call of ``AnsibleModule``, whose arguments are then known."""


def plain_names() -> frozenset[str]:
    """The names that an argument of a ``stat`` may have: each option of the installed module's argument spec and its aliases, without the aliases of the two
    options that compute."""
    module: Any = importlib.import_module("ansible.modules.stat")
    with mock.patch.object(module, "AnsibleModule", side_effect=SpecRead) as made, contextlib.suppress(SpecRead):
        module.main()
    spec: dict[str, dict[str, Any]] = made.call_args.kwargs["argument_spec"]
    return frozenset(name for option, entry in spec.items() for name in (option, *(() if option in COMPUTING else entry.get("aliases", ()))))


PLAIN_NAMES = plain_names()


def names_set_fact(value: Any) -> bool:
    """Whether the value of an ``action`` or ``local_action`` key names the ``set_fact`` module, in the first word as Ansible reads it."""
    named = value.get("module") if isinstance(value, dict) else value
    return isinstance(named, str) and bool(named.split()) and ansible_word(named) in SET_FACT


def holds_no_task(key: str, value: Any, node: dict[str, Any]) -> bool:
    """True for the value of a key that no task is under: what ``module_defaults`` holds (``reaching_defaults`` reads it), the facts that a ``set_fact``
    gives, whatever they are named (also through the ``args`` of a ``set_fact`` task), and the mapping of an ``action`` or ``local_action`` whose module is
    ``set_fact``."""
    if key in ("module_defaults", *SET_FACT):
        return True
    if key in NAMED_IN_VALUE and isinstance(value, dict) and names_set_fact(value):
        return True
    sets_facts = any(name in node for name in SET_FACT) or any(names_set_fact(node.get(name)) for name in NAMED_IN_VALUE)
    return key == "args" and sets_facts


def mappings(node: Any) -> Iterator[dict[str, Any]]:
    """Every mapping of a document at any depth: a task of a play, of a block, of a rescue or of a handler list is one of them. What a key with no task
    under it holds is none (``holds_no_task``)."""
    if isinstance(node, dict):
        yield node
    values = [value for key, value in node.items() if not holds_no_task(key, value, node)] if isinstance(node, dict) else node if isinstance(node, list) else []
    for value in values:
        yield from mappings(value)


def reaching_defaults(node: dict[str, Any]) -> Iterator[str]:
    """What a mapping's ``module_defaults`` holds that can give a ``stat`` its arguments: a name of the module, an action group, or a part that is no mapping,
    whose modules cannot be read."""
    value = node.get("module_defaults")
    for defaults in value if isinstance(value, list) else [] if value is None else [value]:
        if isinstance(defaults, dict):
            yield from (str(name) for name in defaults if name in STAT or str(name).startswith("group/"))
        else:
            yield "not a mapping"


def named_modules(task: dict[str, Any]) -> Iterator[tuple[str, str, Any]]:
    """Each ``action`` and ``local_action`` of a mapping as (its key, the first word of the text that names the module as Ansible reads it, its whole
    value): a backslash and a newline before the name are nothing to Ansible."""
    for key, value in ((key, task[key]) for key in NAMED_IN_VALUE if key in task):
        named = value.get("module") if isinstance(value, dict) else value
        if isinstance(named, str) and named.split():
            yield key, ansible_word(named), value


def ansible_word(named: str) -> str:
    """The first word of a text that names a module as Ansible reads it: ``split_args`` splits at a space or a newline only and keeps a quoted or templated
    stretch whole, so a word can reach past a tab, another white space or a line. A text that Ansible cannot split is returned whole."""
    splitter: Any = importlib.import_module("ansible.parsing.splitter")
    parse_error: type[Exception] = importlib.import_module("ansible.errors").AnsibleParserError
    try:
        return str(splitter.split_args(named)[0]).strip()
    except parse_error, IndexError:
        return named


def ansible_words(named: str) -> int:
    """How many words Ansible reads in a text that names a module and its options (a backslash and a newline are nothing to it); a text that Ansible cannot
    split counts as more than one, so it is never taken as a bare module name."""
    splitter: Any = importlib.import_module("ansible.parsing.splitter")
    parse_error: type[Exception] = importlib.import_module("ansible.errors").AnsibleParserError
    try:
        return len([word for word in splitter.split_args(named) if str(word).strip()])
    except parse_error:
        return 2


def templated_names(node: dict[str, Any]) -> Iterator[str]:
    """The keys of a mapping that take the name of their module from a template, in the first word as Ansible reads it."""
    for key in NAMED_IN_VALUE:
        value = node.get(key)
        named = value.get("module") if isinstance(value, dict) else value
        if isinstance(named, str) and named.split() and any(mark in ansible_word(named) for mark in TEMPLATE_MARKS):
            yield key


def stat_options(task: dict[str, Any]) -> Iterator[Any]:
    """The options of each ``stat`` that a mapping runs."""
    yield from (task[key] for key in STAT if key in task)
    yield from (value for _, word, value in named_modules(task) if word in STAT)


def stat_tasks(text: str) -> list[tuple[str, tuple[Any, Any]]]:
    """Each ``stat`` of a file as (task name, (its options, the task's own ``args``))."""
    return [(str(task.get("name")), (options, task.get("args"))) for task in mappings(load_yaml(text)) for options in stat_options(task)]


def plain(arguments: Any, *others: str) -> bool:
    """True for a mapping whose names are all names that an argument may have, or among ``others``."""
    return isinstance(arguments, dict) and set(arguments) <= PLAIN_NAMES.union(others)


def computes_nothing(found: tuple[Any, Any]) -> bool:
    """True only for options that set both computations to false while neither they nor the task's ``args`` can set one again."""
    options, added = found
    if not plain(options, "module") or not (added is None or plain(added)) or ansible_words(str(options.get("module", ""))) > 1:
        return False
    return all(options.get(option) is False for option in COMPUTING)


def task_files(folder: Path) -> Iterator[tuple[str, str]]:
    """Each playbook and task file under a folder as (its path under the folder, its text)."""
    for path in sorted(path for suffix in ("*.yml", "*.yaml") for path in folder.rglob(suffix)):
        yield path.relative_to(folder).as_posix(), path.read_text()


class SecretStatTest(unittest.TestCase):
    def found(self, folder: Path = ANSIBLE) -> dict[tuple[str, str], list[tuple[Any, Any]]]:
        tasks: dict[tuple[str, str], list[tuple[Any, Any]]] = {}
        for file, text in task_files(folder):
            for name, found in stat_tasks(text):
                tasks.setdefault((file, name), []).append(found)
        return tasks

    def refused(self, folder: Path = ANSIBLE) -> list[tuple[str, str]]:
        """What the rule refuses in the files of a folder, each as (file under the folder, name)."""
        tasks = [key for key, runs in self.found(folder).items() if key not in NO_SECRET | HIDDEN.keys() and not all(map(computes_nothing, runs))]
        nodes = [(file, node) for file, text in task_files(folder) for node in mappings(load_yaml(text))]
        defaults = [(file, f"module_defaults: {entry}") for file, node in nodes for entry in reaching_defaults(node)]
        templated = [(file, f"templated {key}: {node.get('name')}") for file, node in nodes for key in templated_names(node)]
        return sorted(tasks + defaults + templated)

    def refused_of(self, text: str) -> list[str]:
        """The names of what the rule refuses in one planted task file."""
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "planted.yaml").write_text(text)
            return [name for _, name in self.refused(Path(folder))]

    def test_every_stat_task_but_the_listed_ones_computes_no_checksum_or_content_type_and_no_module_defaults_reaches_one(self) -> None:
        self.assertEqual([], self.refused())

    def test_each_listed_exception_is_one_stat_task_that_is_still_there(self) -> None:
        found = self.found()
        self.assertEqual([], sorted(key for key in NO_SECRET | HIDDEN.keys() if len(found.get(key, [])) != 1))

    def test_each_task_that_makes_or_uses_the_digest_of_a_file_that_can_hold_a_secret_hides_it(self) -> None:
        for (file, name), result in HIDDEN.items():
            text = (ANSIBLE / file).read_text()
            tasks = {str(task["name"]): task for task in mappings(load_yaml(text)) if "name" in task and "block" not in task}
            facts = {key for node in mappings(load_yaml(text)) for key, value in node.items() if result in str(value) and key.startswith("unit_start_")}
            uses = {title for title, task in tasks.items() if any(word in str(task) for word in {result, *facts})}
            self.assertIn(name, uses)
            self.assertGreater(len(uses), 1)
            self.assertEqual([], sorted(title for title in uses if tasks[title].get("no_log") is not True))

    def test_each_secret_check_is_among_the_tasks_that_the_rule_reads(self) -> None:
        files = {file for file, _ in self.found()}
        for file in (
            "roles/compose_stack/tasks/aistor_licence.yml",
            "roles/compose_stack/tasks/verify_aistor_credentials.yml",
            "roles/compose_stack/tasks/verify_grafana_password.yml",
            "roles/compose_stack/tasks/verify_secrets.yml",
            "roles/openbao/tasks/verify_secrets.yml",
            "roles/unlock_key/tasks/verify_file.yml",
            "roles/workload_access/tasks/renew.yml",
            "roles/compose_stack/tasks/aistor_workload_users.yml",
        ):
            with self.subTest(file=file):
                self.assertIn(file, files)

    def test_a_planted_task_in_a_block_with_either_option_missing_or_not_false_is_found(self) -> None:
        for options in ("{path: /x}", "{path: /x, get_checksum: false}", "{path: /x, get_mime: false}", "{path: /x, get_checksum: 'no', get_mime: false}"):
            with self.subTest(options=options):
                planted = f"- block:\n    - name: x\n      ansible.builtin.stat: {options}\n      register: found\n"
                self.assertEqual([False], [computes_nothing(found) for _, found in stat_tasks(planted)])

    def planted_forms(self, options: dict[str, str]) -> Iterator[tuple[str, str]]:
        """A task that runs ``stat`` through ``action`` or ``local_action``, as a text and as a mapping, under each name of the module."""
        words = "".join(f" {key}={value}" for key, value in options.items())
        entries = "".join(f", {key}: {value}" for key, value in options.items())
        for key in ("action", "local_action"):
            for module in ("ansible.builtin.stat", "ansible.legacy.stat", "stat"):
                for form, value in (("text", f"{module} path=/x{words}"), ("mapping", f"{{module: {module}, path: /x{entries}}}")):
                    yield form, f"- block:\n    - name: x\n      {key}: {value}\n      register: found\n"

    def test_a_planted_stat_through_action_or_local_action_without_both_options_is_found(self) -> None:
        for options in ({}, {"get_checksum": "false"}, {"get_mime": "false"}):
            for _, planted in self.planted_forms(options):
                with self.subTest(planted=planted):
                    self.assertEqual([False], [computes_nothing(found) for _, found in stat_tasks(planted)])

    def test_a_stat_named_past_a_continued_line_through_action_or_local_action_is_found(self) -> None:
        # Ansible reads a backslash and a newline before the module name as nothing: the module is stat, and its options compute.
        for key in ("action", "local_action"):
            with self.subTest(key=key):
                self.assertEqual(["x"], self.refused_of(f'- name: x\n  {key}: {{module: "\\\\\\nstat", path: /tmp/planted}}\n'))

    def test_a_stat_named_past_a_continued_line_with_both_options_false_passes(self) -> None:
        for key in ("action", "local_action"):
            with self.subTest(key=key):
                planted = f'- name: x\n  {key}: {{module: "\\\\\\nstat", path: /tmp/planted, get_checksum: false, get_mime: false}}\n'
                self.assertEqual([], self.refused_of(planted))

    def test_a_stat_through_action_passes_only_as_a_mapping_with_both_options_false(self) -> None:
        for form, planted in self.planted_forms({"get_checksum": "false", "get_mime": "false"}):
            with self.subTest(planted=planted):
                self.assertEqual([form == "mapping"], [computes_nothing(found) for _, found in stat_tasks(planted)])

    def test_a_stat_with_arguments_in_its_module_text_or_in_a_nested_args_never_passes(self) -> None:
        safe = "path: /x, get_checksum: false, get_mime: false"
        override = "{get_checksum: true}"
        values = [
            (key, value)
            for key in ("action", "local_action")
            for value in (
                f"{{module: stat get_checksum=true, {safe}}}",
                f"{{module: ansible.builtin.stat get_mime=true, {safe}}}",
                f"{{module: stat, {safe}, args: {override}}}",
                f"{{module: stat, {safe}, args: get_checksum=true}}",
                'stat path=/x get_checksum=false get_mime=false args="get_checksum=true"',
                "stat path=/x get_checksum=true",
            )
        ]
        values += [(module, f"{{{safe}, args: {override}}}") for module in ("ansible.builtin.stat", "ansible.legacy.stat", "stat")]
        for key, value in values:
            with self.subTest(key=key, value=value):
                planted = f"- block:\n    - name: x\n      {key}: {value}\n      args: {{get_checksum: false, get_mime: false}}\n"
                self.assertEqual([False], [computes_nothing(found) for _, found in stat_tasks(planted)])

    def test_an_alias_of_the_content_type_option_is_refused_beside_the_options_and_in_the_args_of_the_task(self) -> None:
        for alias in MIME_ALIASES:
            for source, planted in argument_sources(f"{alias}: true"):
                with self.subTest(alias=alias, source=source):
                    self.assertEqual(["x"], self.refused_of(planted))

    def test_arguments_that_a_template_or_an_internal_key_can_add_are_refused(self) -> None:
        for words, extra in (
            ("variable params", "_variable_params: '{{ extra }}'"),
            ("raw params", "_raw_params: '{{ extra }}'"),
            ("a templated name", "'{{ name }}': true"),
        ):
            for source, planted in argument_sources(extra):
                with self.subTest(words, source=source):
                    self.assertEqual(["x"], self.refused_of(planted))
        for added in ("'{{ extra }}'", "get_mime=true", "[{mime: true}]"):
            for module in STAT:
                with self.subTest(added=added, module=module):
                    self.assertEqual(["x"], self.refused_of(f"- name: x\n  {module}: {{{BOTH_OFF}}}\n  args: {added}\n"))

    def test_options_and_args_that_cannot_turn_a_checksum_or_a_content_type_on_pass(self) -> None:
        for extra in (
            "follow: false",
            "get_attributes: false",
            "attr: false",
            "attributes: false",
            "get_selinux_context: false",
            "checksum_algorithm: sha256",
            "checksum: sha256",
            "checksum_algo: sha256",
            "dest: /y",
            "name: /y",
        ):
            for source, planted in argument_sources(extra):
                with self.subTest(extra=extra, source=source):
                    self.assertEqual([], self.refused_of(planted))
        for added in ("", " {get_checksum: false, get_mime: false}"):
            with self.subTest(added=added):
                self.assertEqual([], self.refused_of(f"- name: x\n  ansible.builtin.stat: {{{BOTH_OFF}}}\n  args:{added}\n"))

    def test_module_defaults_that_can_reach_a_stat_are_refused_wherever_they_are_set(self) -> None:
        task = f"    - name: y\n      ansible.builtin.stat: {{{BOTH_OFF}}}\n"
        defaults = [f"{module}: {{{alias}: true}}" for module in STAT for alias in MIME_ALIASES]
        defaults += [f"{module}: {value}" for module in STAT for value in ("{get_mime: true}", "{get_checksum: true}", "{follow: true}", "'{{ extra }}'")]
        defaults += ["group/community.general.planted: {mime: true}", "group/aws: {mime: true}"]
        for entry in defaults:
            for words, planted in (
                ("a play", f"- hosts: all\n  module_defaults:\n    {entry}\n  tasks:\n{task}"),
                ("a block, as a list", f"- module_defaults:\n    - ansible.builtin.copy: {{mode: '0600'}}\n    - {entry}\n  block:\n{task}"),
                ("a task", f"- name: y\n  ansible.builtin.stat: {{{BOTH_OFF}}}\n  module_defaults:\n    {entry}\n"),
                ("an apply", f"- ansible.builtin.include_tasks:\n    file: z.yml\n    apply:\n      module_defaults:\n        {entry}\n"),
            ):
                with self.subTest(entry=entry, where=words):
                    self.assertEqual([f"module_defaults: {entry.split(':', 1)[0]}"], self.refused_of(planted))

    def test_module_defaults_whose_modules_cannot_be_read_are_refused(self) -> None:
        for value in ("'{{ extra }}'", "['{{ extra }}']", "[[{stat: {mime: true}}]]"):
            with self.subTest(value=value):
                self.assertEqual(["module_defaults: not a mapping"], self.refused_of(f"- module_defaults: {value}\n  block: []\n"))

    def test_module_defaults_of_other_modules_pass(self) -> None:
        for value in ("{ansible.builtin.copy: {mode: '0600'}}", "[{ansible.builtin.command: {chdir: /x}}, {uri: {timeout: 5}}]", "", "[]"):
            with self.subTest(value=value):
                self.assertEqual([], self.refused_of(f"- module_defaults: {value}\n  block: []\n"))

    def test_another_module_through_action_or_local_action_is_not_a_stat_task(self) -> None:
        for value in ("ansible.builtin.command stat /x", "{module: ansible.builtin.command, cmd: stat /x}", "{path: /x}", "''"):
            for key in ("action", "local_action"):
                with self.subTest(key=key, value=value):
                    self.assertEqual([], stat_tasks(f"- name: x\n  {key}: {value}\n"))

    def test_a_module_name_that_a_template_supplies_through_action_or_local_action_is_refused(self) -> None:
        templates = ("{{ planted }}", "{{planted}}", "st{{ 'at' }}", "{% if true %}stat{% endif %}", "{# planted #}stat", "ansible.builtin.{{ planted }}")
        for key in ("action", "local_action"):
            for template in templates:
                for form, value in (
                    ("a text", f"{template} path=/x get_checksum=false get_mime=false"),
                    ("a mapping", f"{{module: {json.dumps(template)}, {BOTH_OFF}}}"),
                    ("a mapping without options", f"{{module: {json.dumps(template)}, path: /x}}"),
                ):
                    with self.subTest(key=key, template=template, form=form):
                        scalar = json.dumps(value) if form == "a text" else value
                        planted = f"- block:\n    - name: x\n      {key}: {scalar}\n"
                        self.assertEqual([f"templated {key}: x"], self.refused_of(planted))
            with self.subTest(key=key, form="the whole value"):
                self.assertEqual([f"templated {key}: x"], self.refused_of(f"- name: x\n  {key}: '{{{{ planted }}}}'\n"))

    def test_a_template_in_the_module_name_that_ansible_reads_past_a_tab_a_quote_or_a_line_is_refused(self) -> None:
        """Ansible splits the text of an ``action`` at a space or a newline only, and keeps a quoted or templated stretch in one word, so the name that it
        reads can hold a template beyond the first word that a split at any whitespace finds."""
        names = (
            "ansible.builtin.command\t{{ planted }}",
            "command\t{% if true %}stat{% endif %}",
            "command\u00a0{{ planted }}",
            "'command {{ planted }}'",
            "'command\n{{ planted }}'",
            '"command\n{{ planted }}"',
            "'command {{ planted }}",
            "command {{ planted",
        )
        for key in ("action", "local_action"):
            for name in names:
                for form, value in (("a text", f"{name} path=/x"), ("a mapping", f"{{module: {json.dumps(name)}, path: /x}}")):
                    with self.subTest(key=key, name=name, form=form):
                        scalar = json.dumps(value) if form == "a text" else value
                        self.assertEqual([f"templated {key}: x"], self.refused_of(f"- block:\n    - name: x\n      {key}: {scalar}\n"))

    def test_a_tab_or_a_quote_in_a_plain_module_name_is_not_a_templated_name(self) -> None:
        for key in ("action", "local_action"):
            for value in ("command\techo {{ planted }}", "'command echo' {{ planted }}"):
                with self.subTest(key=key, value=value):
                    self.assertEqual([], self.refused_of(f"- name: x\n  {key}: {json.dumps(value)}\n"))

    def test_a_set_fact_that_holds_a_templated_action_fact_is_no_task_and_no_templated_name(self) -> None:
        for module in SET_FACT:
            for key in ("action", "local_action"):
                for where, planted in (
                    ("a task", f"- name: x\n  {module}:\n    {key}: '{{{{ planted }}}}'\n"),
                    ("a block", f"- block:\n    - name: x\n      {module}:\n        {key}: '{{{{ planted }}}}'\n        other: 1\n"),
                    ("a fact of a mapping", f"- name: x\n  {module}:\n    {key}: {{module: '{{{{ planted }}}}'}}\n"),
                    ("a fact named stat", f"- name: x\n  {module}:\n    stat: {{get_checksum: true}}\n    {key}: '{{{{ planted }}}}'\n"),
                ):
                    with self.subTest(module=module, key=key, where=where):
                        self.assertEqual([], self.refused_of(planted))
        for key in ("action", "local_action"):
            with self.subTest(key=key, where="a mapping of the action key"):
                self.assertEqual([], self.refused_of(f"- name: x\n  {key}: {{module: set_fact, {key}: '{{{{ planted }}}}'}}\n"))
            with self.subTest(key=key, where="a mapping whose module name Ansible reads past a continued line"):
                self.assertEqual([], self.refused_of(f"- name: x\n  {key}: {{module: \"\\\\\\nset_fact\", {key}: '{{{{ planted }}}}'}}\n"))
            for module in SET_FACT:
                with self.subTest(key=key, module=module, where="the args of a set_fact task"):
                    self.assertEqual([], self.refused_of(f"- name: x\n  {module}:\n  args:\n    {key}: '{{{{ planted }}}}'\n"))
            with self.subTest(key=key, where="the args of a task whose action is set_fact"):
                self.assertEqual([], self.refused_of(f"- name: x\n  action: set_fact\n  args:\n    {key}: '{{{{ planted }}}}'\n"))

    def test_a_templated_action_beside_a_set_fact_or_where_a_set_fact_cannot_hide_it_is_still_refused(self) -> None:
        for module in SET_FACT:
            for key in ("action", "local_action"):
                for where, planted in (
                    ("a key of the same task", f"- name: x\n  {module}: {{fact: 1}}\n  {key}: '{{{{ planted }}}}'\n"),
                    ("a task after it", f"- {module}: {{{key}: 1}}\n- name: x\n  {key}: '{{{{ planted }}}}'\n"),
                    ("a task of a block beside it", f"- block:\n    - {module}: {{{key}: 1}}\n    - name: x\n      {key}: '{{{{ planted }}}}'\n"),
                    (
                        "a task in a rescue of a task that sets facts",
                        f"- {module}: {{fact: 1}}\n  block: []\n  rescue:\n    - name: x\n      {key}: '{{{{ planted }}}}'\n",
                    ),
                ):
                    with self.subTest(module=module, key=key, where=where):
                        self.assertEqual([f"templated {key}: x"], self.refused_of(planted))
        for key in ("action", "local_action"):
            with self.subTest(key=key, where="the args of a task of another module"):
                planted = f"- name: x\n  ansible.builtin.debug:\n  args:\n    {key}: '{{{{ planted }}}}'\n"
                self.assertEqual([f"templated {key}: None"], self.refused_of(planted))

    def test_a_template_after_a_plain_module_name_through_action_or_local_action_is_not_a_templated_name(self) -> None:
        for key in ("action", "local_action"):
            for value in ("'ansible.builtin.command echo {{ planted }}'", "{module: ansible.builtin.command, cmd: 'echo {{ planted }}'}"):
                with self.subTest(key=key, value=value):
                    self.assertEqual([], self.refused_of(f"- name: x\n  {key}: {value}\n"))

    def test_a_task_file_with_either_yaml_suffix_is_read(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            for suffix in ("yml", "yaml"):
                tasks = Path(folder) / "roles" / "planted" / "tasks" / f"main.{suffix}"
                tasks.parent.mkdir(parents=True, exist_ok=True)
                tasks.write_text("- name: x\n  ansible.builtin.stat: {path: /x}\n")
            self.assertEqual({("roles/planted/tasks/main.yml", "x"), ("roles/planted/tasks/main.yaml", "x")}, set(self.found(Path(folder))))


if __name__ == "__main__":
    unittest.main()

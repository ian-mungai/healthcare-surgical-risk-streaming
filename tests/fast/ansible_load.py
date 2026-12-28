"""Load playbooks with Ansible's own loader and write, as JSON, every play, role, block and task that it loads, each time it loads it.

Run as a program, with the folder of the playbooks and their names: ``python -I tests/fast/ansible_load.py <folder> <playbook>...``. Ansible parses each
playbook (``Playbook.load``), which also loads its static imports, roles, role dependencies and handlers. Each dynamic include is then loaded the way
Ansible's strategy loads it when the play runs: an ``include_role`` through ``IncludeRole.get_block_list`` and an ``include_tasks`` through
``IncludedFile.process_include_results`` and the strategy's ``_load_included_file``, so Ansible itself resolves every path and every form, and a file
that two includes load is loaded twice. Every file that Ansible's loader reads, every role folder and every role that a role depends on are checked
to resolve inside the folder's parent before they are read, and a role include's handlers, which Ansible adds to the play's handlers, are recorded
once, with the include. The answer holds, for each object, its kind, its file relative to the folder and its line, its name, the conditions that
Ansible applies to it (its own and its parents') and its own keys with their values; a task also holds the variables that it runs with (its own and
its parents', an import's and an include's among them), whether it is a handler, and its load: one number for each time Ansible loads the file that holds
it, which the tasks of that load share.

Ansible's messages can quote a file, so they never leave this program: an include whose target is a template or that loops, a file outside the folder's
parent and any error of Ansible stop it with a ``refused`` answer that names a file and line only.

With ``--groups <inventory> <host>`` before the playbooks, the answer also holds ``groups``: the groups of that host of the inventory in the order
that Ansible's variable manager merges their variables (``sort_groups``), the strongest first.
"""

from __future__ import annotations

import importlib
import json
import os
import sys
import types
from collections.abc import Iterable
from pathlib import Path
from typing import Any


def ansible(module: str, name: str) -> Any:
    """``name`` of the Ansible module ``module``. Ansible ships no type information, so it is imported by name, as ``tests/fast/ansible_paths.py`` does."""
    return getattr(importlib.import_module(module), name)


Origin = ansible("ansible._internal._datatag._tags", "Origin")
AnsibleError = ansible("ansible.errors", "AnsibleError")
InventoryManager = ansible("ansible.inventory.manager", "InventoryManager")
to_text = ansible("ansible.module_utils.common.text.converters", "to_text")
DataLoader = ansible("ansible.parsing.dataloader", "DataLoader")
Playbook = ansible("ansible.playbook", "Playbook")
Block = ansible("ansible.playbook.block", "Block")
Handler = ansible("ansible.playbook.handler", "Handler")
IncludedFile = ansible("ansible.playbook.included_file", "IncludedFile")
IncludeRole = ansible("ansible.playbook.role_include", "IncludeRole")
TaskInclude = ansible("ansible.playbook.task_include", "TaskInclude")
init_plugin_loader = ansible("ansible.plugins.loader", "init_plugin_loader")
StrategyBase = ansible("ansible.plugins.strategy", "StrategyBase")
Sentinel = ansible("ansible.utils.sentinel", "Sentinel")
sort_groups = ansible("ansible.inventory.helpers", "sort_groups")
VariableManager = ansible("ansible.vars.manager", "VariableManager")

TASK_INCLUDES = {
    "include_tasks",
    "ansible.builtin.include_tasks",
    "ansible.legacy.include_tasks",
}
# Keys that hold the objects below this one, each recorded on its own.
NESTED = {
    "block",
    "rescue",
    "always",
    "tasks",
    "pre_tasks",
    "post_tasks",
    "handlers",
    "roles",
}


class Refused(Exception):
    """A form that the count does not read. The message names a file and line only."""


class Loads:
    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.loader = DataLoader()
        read = self.loader._get_file_contents

        def read_inside(name: str) -> Any:
            self.inside(str(name))
            return read(name)

        self.loader._get_file_contents = read_inside
        inventory = InventoryManager(loader=self.loader, sources="localhost,")
        self.variables = VariableManager(loader=self.loader, inventory=inventory)
        self.host = inventory.get_host("localhost")
        self.strategy = types.SimpleNamespace(_loader=self.loader, _variable_manager=self.variables)
        self.strategy._copy_included_file = lambda included: StrategyBase._copy_included_file(self.strategy, included)
        self.records: list[dict[str, Any]] = []
        self.running = ""
        # Each import, include and role that holds a recorded task is kept to the end, so no later one takes its identity as a load.
        self.kept: list[Any] = []

    def place(self, item: Any) -> str:
        path, _, line = str(item.get_path()).rpartition(":")
        return f"{self.inside(path)}:{line}"

    def inside(self, path: str) -> str:
        """``path`` relative to the folder, refused by its path when it resolves outside the snapshot: every file that Ansible reads passes here first."""
        resolved = Path(path).resolve()
        if not path or not resolved.is_relative_to(self.folder.parent):
            raise Refused(f"{path or 'an object without a file'}: a file outside the snapshot")
        return os.path.relpath(resolved, self.folder)

    def roles(self, roles: list[Any]) -> None:
        """Refuse each role of ``roles`` and each role that it depends on (``meta/main.yml``, at any depth) whose folder resolves outside the snapshot,
        by its path: a role folder that holds no file is loaded without a read that ``inside`` sees."""
        for role in roles:
            for each in (role, *(role.get_all_dependencies() if role is not None else [])):
                self.inside(str(getattr(each, "_role_path", None) or ""))

    def error_place(self, error: BaseException, fallback: str) -> str:
        """The file and line that Ansible's error names, from the origin that it carries, the origin of the object that it carries or of an error that it
        wraps; the file alone when Ansible names no line."""
        current: BaseException | None = error
        while current is not None:
            carried = getattr(current, "obj", None)
            origin = carried if isinstance(carried, Origin) else Origin.get_tag(carried)
            if origin is not None and origin.path:
                return f"{self.inside(origin.path)}{f':{origin.line_num}' if origin.line_num else ''}"
            current = getattr(current, "orig_exc", None) or current.__cause__
        return fallback

    def record(
        self,
        kind: str,
        item: Any,
        conditions: Iterable[object],
        place: str | None = None,
    ) -> None:
        file, _, line = (place or self.place(item)).rpartition(":")
        own = {key: getattr(item, f"_{key}", Sentinel) for key in item.fattributes if key not in NESTED}
        kept = {key: value for key, value in own.items() if value is not Sentinel and not (isinstance(value, (dict, list, str)) and not value)}
        if "loop_control" in kept:
            kept["loop_control"] = {"loop_var": to_text(kept["loop_control"].loop_var)}
        self.records.append(
            {
                "kind": kind,
                "playbook": self.running,
                "file": file,
                "line": int(line or 0),
                "name": to_text(item.get_name() if kind == "role" else item.name or ""),
                "when": [to_text(condition) for condition in conditions],
                "own": kept,
            }
        )

    def load(self, task: Any) -> int:
        """The load of ``task``: the import or include nearest above it, or else its role, or else its play."""
        current = getattr(task, "_parent", None)
        while current is not None and not isinstance(current, TaskInclude):
            current = getattr(current, "_parent", None)
        holder = current if current is not None else getattr(task, "_role", None) or getattr(task, "_play", None)
        self.kept.append(holder)
        return id(holder)

    def blocks(self, blocks: Iterable[Any], play: Any) -> None:
        for block in blocks:
            if block.name:
                self.record("block", block, block.when)
            for section in (block.block, block.rescue, block.always):
                for item in section:
                    if isinstance(item, Block):
                        self.blocks([item], play)
                    else:
                        self.task(item, play)

    def task(self, task: Any, play: Any) -> None:
        self.record("task", task, task.when)
        self.records[-1] |= {"vars": task.get_vars(), "handler": isinstance(task, Handler), "load": self.load(task)}
        self.included(task, play)

    def included(self, task: Any, play: Any) -> None:
        """Load what the include ``task`` loads, as Ansible's strategy loads it."""
        if isinstance(task, IncludeRole):
            self.refuse_unread(task)
            try:
                found, handlers = task.get_block_list(play=play, variable_manager=self.variables, loader=self.loader)
            except AnsibleError as error:
                raise Refused(f"{self.error_place(error, self.place(task))}: a role include that Ansible does not load") from None
            loaded = [role for role in play.roles if role._role_path == getattr(task, "_role_path", None)]
            self.roles(loaded[-1:] or [None])
            self.blocks([*found, *handlers], play)
        elif isinstance(task, TaskInclude) and task.action in TASK_INCLUDES:
            self.refuse_unread(task)
            iterator = types.SimpleNamespace(_play=play)
            outcome = types.SimpleNamespace(
                loop_results=None,
                skipped=False,
                failed=False,
                include_args={},
                include_file=task.args.get("_raw_params"),
                loop_var=None,
                loop_index_var=None,
                loop_item_label=None,
                loop_extended=None,
            )
            try:
                for included in IncludedFile.process_include_results(
                    [types.SimpleNamespace(host=self.host, task=task, utr=outcome)],
                    iterator,
                    self.loader,
                    self.variables,
                ):
                    self.blocks(
                        StrategyBase._load_included_file(
                            self.strategy,
                            included,
                            iterator,
                            is_handler=isinstance(task, Handler),
                        ),
                        play,
                    )
            except AnsibleError as error:
                raise Refused(f"{self.error_place(error, self.place(task))}: an include that Ansible does not load") from None

    def refuse_unread(self, task: Any) -> None:
        """An include that loops or whose target is a template: what it loads depends on the values of a run, which the count does not have."""
        targets = [value for key, value in task.args.items() if key in {"_raw_params", "name", "role"} or key.endswith("_from")]
        if task.loop is not None or task.loop_with or any("{{" in str(value) or "{%" in str(value) for value in targets):
            raise Refused(f"{self.place(task)}: an include that loops or whose target is a template")

    def playbook(self, name: str) -> None:
        self.running = name
        self.loader.set_basedir(str((self.folder / name).parent))
        try:
            book = Playbook.load(
                str(self.folder / name),
                variable_manager=self.variables,
                loader=self.loader,
            )
        except AnsibleError as error:
            raise Refused(f"{self.error_place(error, name)}: a playbook that Ansible does not load") from None
        for play in book.get_plays():
            where = self.place(play)
            self.record("play", play, [], where)
            for role in play.roles:
                self.roles([role])
                self.record("role", role, role.when, where)
                self.records[-1]["own"] |= {
                    key: value
                    for key, value in (
                        ("params", role._role_params),
                        ("vars", role._role_vars),
                    )
                    if value
                }
            handlers = [*play.compile_roles_handlers(), *play.handlers]
            self.loader.set_basedir(str(getattr(play, "_included_path", None) or book._basedir))
            self.blocks(play.compile(), play)
            self.blocks(handlers, play)

    def host_groups(self, inventory: str, host: str) -> list[str]:
        """The groups of ``host`` of the inventory ``inventory`` (relative to the folder) in the order that Ansible's variable manager merges their
        variables (``sort_groups``), the strongest first."""
        found = InventoryManager(loader=self.loader, sources=str(self.folder / inventory)).get_host(host)
        if found is None:
            raise Refused(f"{inventory}: an inventory that does not hold the host")
        return [str(group.name) for group in reversed(sort_groups(found.get_groups()))]


def main(arguments: list[str]) -> int:
    """Write the loads of the playbooks ``arguments[1:]`` of the folder ``arguments[0]``, or the refusal, as JSON."""
    folder = Path(arguments[0]).resolve()
    host: list[str] = []
    if arguments[1:2] == ["--groups"]:
        host, arguments = arguments[2:4], [arguments[0], *arguments[4:]]
    init_plugin_loader()
    loads = Loads(folder)
    try:
        for name in arguments[1:]:
            loads.playbook(name)
        answer: dict[str, Any] = {"loaded": loads.records} | ({"groups": loads.host_groups(*host)} if host else {})
    except Refused as refusal:
        sys.stdout.write(json.dumps({"refused": str(refusal)}))
        return 0
    except AnsibleError:
        sys.stdout.write(json.dumps({"refused": "Ansible stopped while it loaded the playbooks"}))
        return 0
    sys.stdout.write(json.dumps(answer, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

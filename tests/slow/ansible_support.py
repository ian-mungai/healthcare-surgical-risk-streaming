"""Run one Ansible task file of a role on this computer with given variables, through the real ``ansible-playbook``.

The role's checks are task files that read the variables a role registers from the host. These runs give them the
registered values a real host would give and show the check's verdict, with no host and no network.

Every run takes its roles, its role dependencies and the deploy's playbooks from the one extracted snapshot of the index of ``ROOT``
(``tests/fast/git_fixture.py``, ``staged_snapshot``), so a change that is not staged is never run and a file that a role or a playbook loads beside
another is the staged one. ``ROOT`` names the repository whose index is read; the programs are the running interpreter's own (``PROGRAMS``). ``ROLES``
is the snapshot's roles folder, so a test that names a role, a task file or a module by it hands Ansible the staged file.

Two checks keep the work tree's text out. The start check (``require_staged_checkout``) makes the two texts equal: no test gets staged text
(``staged_ansible``, ``ROLES``, and so every play) while a folder of the checkout that the tests belong to differs from its index. Whatever a test then
reads from the checkout in its own process (the group variables, a shared module, a service file) is the staged text too. It looks once in each process,
so it does not see a change that is made later in the run, and it does not see what ``unstaged_files`` does not name. The read audit
(``ansible_command``) stops, on Linux, a play that reads a file of the checkout itself.
"""

from __future__ import annotations

import base64
import json
import os
import re
import sys
import tempfile
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from functools import cache
from pathlib import Path
from typing import Any, cast
from unittest import mock

from scripts.process import CompletedProcess
from scripts.project_config import ROOT
from tests.fast.ansible_paths import shared_module as shared_module
from tests.fast.git_fixture import ROOT as CHECKOUT
from tests.fast.git_fixture import ScanRefusal, staged_tree, unstaged_files
from tests.fast.read_audit import PROGRAMS, run_tool
from tests.fast.scan_forms import yaml_documents
from tests.fast.snapshot_gate import gate
from tests.fast.test_vm_target_switches import LOADER, loader_environment, scratch_ansible

PLAYBOOK_SECONDS = 120
# The most files that the start check names.
NAMED_FILES = 5
# The line that Ansible's ``-v`` output gives a failed task: the whole result of the task as one JSON object.
FAILED_TASK = re.compile(r"^fatal: \[[^\]]*\]: FAILED! => (\{.*\})$", re.MULTILINE)
# The value that the play of ``load_variable`` prints: the text that ``debug`` gives as its message.
LOADED_VALUE = re.compile(r'^    "msg": "loaded:([A-Za-z0-9+/=]*)"$', re.MULTILINE)
QUOTES_A_FILE = "Ansible's messages are not shown, because they can quote a file"
# Declared without a value: ``__getattr__`` makes it when a test takes it.
ROLES: Path


@contextmanager
def staged_repository(base: Path) -> Iterator[Path]:
    """A scratch repository at ``base`` with the tracked YAML files staged (``scratch_ansible``), read by this module's helpers in place of ``ROOT``:
    a test stages a change there and restores the work tree's copy, so a helper that read the work tree would miss it."""
    with scratch_ansible(base) as ansible, mock.patch.object(sys.modules[__name__], "ROOT", ansible.parent):
        yield ansible


@cache
def differing_files(checkout: Path) -> list[str]:
    """``unstaged_files`` of ``checkout``, asked of Git once in each process."""
    return unstaged_files(checkout)


def require_staged_checkout() -> None:
    """Stop with ``ScanRefusal`` while a file of the checkout that the tests belong to differs from its index (``differing_files``). It is always this
    checkout, never a scratch repository that a test puts in ``ROOT``'s place."""
    if files := differing_files(CHECKOUT):
        more = f" and {len(files) - NAMED_FILES} more" if len(files) > NAMED_FILES else ""
        raise ScanRefusal(f"{', '.join(files[:NAMED_FILES])}{more}: files of the checkout that differ from the index, so stage them or remove them")


def staged_ansible() -> Path:
    """The ``ansible`` folder of the extracted snapshot of the index of ``ROOT``, after the start check (``require_staged_checkout``) and the boundary
    gate (``snapshot_gate.gate``): no Ansible run of this module starts beside a checkout with other text or on a snapshot that names a path outside
    itself."""
    require_staged_checkout()
    tree = staged_tree(ROOT)
    gate(tree)
    return tree / "ansible"


def __getattr__(name: str) -> Path:
    """``ROLES``, the snapshot's roles folder, made when a test takes it: an import of this module alone, as a fast test does it, runs no start check."""
    if name != "ROLES":
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    return staged_ansible() / "roles"


def environment(folder: Path, roles: Path | None = None) -> dict[str, str]:
    """The environment of an Ansible run in ``folder`` whose roles come from ``roles``, the snapshot's roles (``staged_ansible``) unless named."""
    roles = roles or staged_ansible() / "roles"
    return {
        "PATH": "/usr/bin:/bin",
        "ANSIBLE_HOME": str(folder / "home"),
        "ANSIBLE_LOCAL_TEMP": str(folder / "tmp"),
        "ANSIBLE_REMOTE_TMP": str(folder / "remote_tmp"),
        "ANSIBLE_PYTHON_INTERPRETER": sys.executable,
        "ANSIBLE_ROLES_PATH": str(roles),
        # The module_utils path of ansible.cfg: the shared guard of every Compose start, from the same tree as the roles.
        "ANSIBLE_MODULE_UTILS": str(roles.parent.parent / "scripts" / "stack" / "guard"),
        "ANSIBLE_NOCOLOR": "1",
        "ANSIBLE_FORCE_COLOR": "0",
    }


def ansible_command(
    program: str, arguments: Sequence[str], *, cwd: Path, env: Mapping[str, str], timeout: float, places: Sequence[Path] = (), executes: bool = False
) -> CompletedProcess[str]:
    """Run the Ansible program ``program`` of the running interpreter (``PROGRAMS``) through the read audit (``run_tool``): it may read the
    extracted snapshot (``staged_ansible``), ``cwd`` and ``places`` (the run's own folders). A call that only reads the staged files (a syntax check,
    a listing, an inventory read) stops on any other file that it opens. A call that ``executes`` a play stops on a file of the checkout, this one or
    the repository that ``ROOT`` names, outside those places: the audit's execution form, which checks no file outside the checkouts."""
    checkouts = (CHECKOUT, ROOT) if executes else ()
    return run_tool(str(PROGRAMS / program), list(arguments), cwd=cwd, env=env, timeout=timeout, places=(staged_ansible().parent, *places), checkouts=checkouts)


def run_playbook(
    folder: Path,
    playbook: Path,
    extra: list[str],
    cwd: Path | None = None,
    inherited: Mapping[str, str] | None = None,
    roles: Path | None = None,
    *,
    executes: bool = True,
) -> CompletedProcess[str]:
    """Run ``playbook`` with the arguments ``extra`` through the read audit (``ansible_command``), as a play that ``executes`` unless the caller says that
    the arguments only read it. The run's environment is ``environment(folder, roles)`` with the names of ``inherited`` added or replaced, as a login on a
    machine hands Ansible's modules its own values. A playbook inside the checkout, or inside the repository that ``ROOT`` names, is refused: its folder
    would be one of the places. A relative name is one of the folder that the command runs in, and Ansible gets the real path that was judged."""
    given = ((cwd or folder) / playbook).resolve()
    if any(given.is_relative_to(root.resolve()) for root in (CHECKOUT, ROOT)):
        raise ScanRefusal(f"{playbook}: a playbook of the checkout, not of the snapshot")
    places = [folder, given.parent, *((roles.parent.parent,) if roles else ())]
    return ansible_command(
        "ansible-playbook",
        [*extra, str(given)],
        cwd=cwd or folder,
        env=environment(folder, roles) | dict(inherited or {}),
        timeout=PLAYBOOK_SECONDS,
        places=places,
        executes=executes,
    )


def failed_command(output: str) -> dict[str, Any]:
    """The result of the one command task that failed in a ``-v`` run of a playbook, as the child gave it: ``rc``, ``stdout`` and ``stderr`` (Ansible removes
    the final line break of each stream). A case that judges the child's own reply reads these and not the whole text of the run, which also holds the
    task's name, its command and the playbook's own lines, so a line of the child's that shows beside its row cannot hide in it.

    Raises ValueError unless exactly one task failed, so a run that failed in another way, or in two places, is no answer."""
    failed = FAILED_TASK.findall(output)
    if len(failed) != 1:
        raise ValueError(f"expected one failed task in the output, found {len(failed)}:\n{output}")
    result = json.loads(failed[0])
    if not isinstance(result, dict):
        raise ValueError("the failed task's result is not an object")
    return result


def run_task_files(role: str, task_files: list[str], variables: dict[str, object], *, verbose: bool = False) -> CompletedProcess[str]:
    """Run ``ansible/roles/<role>/tasks/<file>`` of the snapshot for each file in order on localhost and return the playbook's exit code and output."""
    with tempfile.TemporaryDirectory() as scratch:
        work = Path(scratch)
        playbook = work / "check.yml"
        roles = staged_ansible() / "roles"
        includes = "".join(f"    - ansible.builtin.include_tasks: {roles / role / 'tasks' / name}\n" for name in task_files)
        playbook.write_text(f"- hosts: localhost\n  connection: local\n  gather_facts: false\n  tasks:\n{includes}")
        return run_playbook(work, playbook, [*(["-v"] if verbose else []), "-i", "localhost,", "--extra-vars", json.dumps(variables)])


def run_role_tasks(role: str, task_files: list[str], variables: dict[str, object], *, verbose: bool = False) -> CompletedProcess[str]:
    """Run ``ansible/roles/<role>/tasks/<file>`` of the snapshot for each file in order as the role's own tasks, so its library and its dependencies
    load."""
    with tempfile.TemporaryDirectory() as scratch:
        work = Path(scratch)
        playbook = work / "check.yml"
        roles = staged_ansible() / "roles"
        includes = "".join(f"    - ansible.builtin.include_role:\n        name: {roles / role}\n        tasks_from: {name}\n" for name in task_files)
        playbook.write_text(f"- hosts: localhost\n  connection: local\n  gather_facts: false\n  tasks:\n{includes}")
        return run_playbook(work, playbook, [*(["-v"] if verbose else []), "-i", "localhost,", "--extra-vars", json.dumps(variables)])


def run_task_file(role: str, task_file: str, variables: dict[str, object], *, verbose: bool = False) -> CompletedProcess[str]:
    """Run ``ansible/roles/<role>/tasks/<task_file>`` on localhost and return the playbook's exit code and output."""
    return run_task_files(role, [task_file], variables, verbose=verbose)


def load_list(variables_file: Path, name: str) -> list[str]:
    """The named list variable of a variables file, as Ansible loads it."""
    values = load_variable(variables_file, name)
    if not isinstance(values, list):
        raise TypeError(f"{name} is not a list")
    return [str(value) for value in values]


def in_snapshot(path: Path) -> Path:
    """``path`` in the extracted snapshot of the index of ``ROOT``, placed by its text and never by a link: a path of the snapshot as it is, a path of this
    checkout at the same place in the snapshot (a link of the work tree is never followed), and any other path, or a place that the snapshot does not
    hold as a plain file, refused by its path."""
    snapshot = staged_ansible().parent
    absolute = Path(os.path.abspath(path))
    for root in (snapshot, snapshot.resolve(), Path(os.path.abspath(ROOT)), ROOT.resolve()):
        if absolute.is_relative_to(root):
            placed = snapshot / absolute.relative_to(root)
            if placed.is_file() and not placed.is_symlink():
                return placed
            break
    raise ScanRefusal(f"{path}: a file outside the snapshot, which the reader does not read")


def load_variable(variables_file: Path, name: str) -> object:
    """The named variable of a variables file of the snapshot (``in_snapshot``), as Ansible loads it. The play only prints it (``debug``, which runs in
    Ansible's own process): a module such as ``copy`` would start a shell and other programs of the system, which the checker form does not allow."""
    variables_file = in_snapshot(variables_file)
    with tempfile.TemporaryDirectory() as scratch:
        folder = Path(scratch)
        playbook = folder / "load.yml"
        playbook.write_text(
            f"- hosts: localhost\n  connection: local\n  gather_facts: false\n  vars_files: [{variables_file}]\n  tasks:\n"
            f'    - ansible.builtin.debug:\n        msg: "loaded:{{{{ {name} | to_json | b64encode }}}}"\n'
        )
        result = run_playbook(folder, playbook, ["-i", "localhost,"], executes=False)
        printed = LOADED_VALUE.findall(result.stdout)
        if result.returncode != 0 or len(printed) != 1:
            raise ScanRefusal(f"{variables_file}: a variables file that Ansible does not load; {QUOTES_A_FILE}")
        return json.loads(base64.b64decode(printed[0], validate=True))


def included_roles(playbook: str) -> list[tuple[str, str]]:
    """The roles that the tasks of ``ansible/<playbook>`` of the snapshot include, in order, each as ``(role name, tasks file)``; ``main.yml`` when no
    file is named. ``role_order`` lists only the roles of a playbook's ``roles`` section, so the includes are Ansible's own loads of the playbook
    (``playbook_loads``): each ``include_role`` task that the playbook's own file holds."""
    found: list[tuple[str, str]] = []
    for record in playbook_loads(staged_ansible(), playbook):
        own = record["own"]
        if record["kind"] == "task" and record["file"] == playbook and str(own.get("action")).rsplit(".", 1)[-1] == "include_role":
            arguments = own.get("args") or {}
            found.append((str(arguments["name"]), str(arguments.get("tasks_from", "main.yml"))))
    return found


def refused_place(result: CompletedProcess[str], playbook: Path) -> str:
    """The file and line where Ansible stopped (its ``Origin: <file>:<line>``), or ``playbook`` alone when Ansible names no place: never its message."""
    found = re.search(r"^\s*Origin: (.+?):(\d+)(?::\d+)?\s*$", f"{result.stdout}\n{result.stderr}", flags=re.MULTILINE)
    return f"{found.group(1)}:{found.group(2)}:" if found else f"{playbook}:"


def listed_tasks(playbook: Path, cwd: Path) -> list[str]:
    """The names of the tasks that Ansible loads for ``playbook`` when it parses it (``--list-tasks`` run in ``cwd``, the ansible folder of a snapshot,
    with the roles of that folder alone, never those of the work tree, after the boundary gate of that snapshot), in order, each without its role's
    prefix. A block is listed as its tasks and a static import as the tasks that it imports. A dynamic include is listed as itself: Ansible loads its
    tasks only when the play runs."""
    gate(cwd.parent if cwd.name == "ansible" else cwd)
    with tempfile.TemporaryDirectory() as scratch:
        result = run_playbook(Path(scratch), playbook, ["--list-tasks"], cwd=cwd, roles=cwd / "roles", executes=False)
    if result.returncode != 0:
        raise ScanRefusal(f"{refused_place(result, playbook)} a playbook that Ansible does not list; {QUOTES_A_FILE}")
    names: list[str] = []
    for line in result.stdout.splitlines():
        task, tab, _ = line.strip().partition("\tTAGS: ")
        if tab and not task.startswith("play #"):
            names.append(re.sub(r"^\w+ : ", "", task))
    return names


def playbook_loads(ansible: Path, playbook: str) -> list[dict[str, Any]]:
    """Every play, role, block and task that Ansible's own loader loads for ``playbook`` of the snapshot's ``ansible`` folder
    (``tests/fast/ansible_load.py``), after the boundary gate (``snapshot_gate.gate``), which refuses by the staged file and line every path that leaves
    the snapshot before Ansible or a message reads it; any refusal of the loader, by a file and line only, stops the caller. When Ansible names a file
    of the snapshot and no line, the strict reader (``yaml_documents``) names the line, as ``tool_answers.compose_refusal`` does for Compose; no other
    file is opened."""
    gate(ansible.parent)
    result = run_tool(
        sys.executable,
        ["-I", str(LOADER), str(ansible), playbook],
        cwd=ansible,
        env=loader_environment(ansible.parent),
        timeout=PLAYBOOK_SECONDS,
        places=(ansible.parent, LOADER),
    )
    try:
        answer = json.loads(result.stdout)
    except ValueError:
        answer = None
    if result.returncode != 0 or not isinstance(answer, dict) or not ({"loaded", "refused"} & set(answer)):
        raise ScanRefusal(f"ansible/{playbook}: Ansible's loader stopped without an answer; {QUOTES_A_FILE}")
    if "refused" in answer:
        refused = str(answer["refused"])
        named = re.match(r"([^:]+): ", refused)
        place = Path(os.path.normpath(ansible / named.group(1))) if named else None
        if named and place is not None and place.is_relative_to(ansible.parent) and not named.group(1).startswith(("/", "~")) and place.is_file():
            try:
                yaml_documents(named.group(1), (ansible / named.group(1)).read_bytes())
            except ScanRefusal as place:
                raise ScanRefusal(f"{place}; Ansible does not load it either") from None
        raise ScanRefusal(refused)
    return cast(list[dict[str, Any]], answer["loaded"])


def role_order(playbook: str) -> list[str]:
    """The roles of ``ansible/<playbook>`` of the staged snapshot in the order that Ansible would run them, listed in the snapshot's ``ansible`` folder:
    a task file that a role imports from beside that folder is the staged one, and a file outside the snapshot is refused by its path
    (``playbook_loads``)."""
    ansible = staged_ansible()
    playbook_loads(ansible, playbook)
    with tempfile.TemporaryDirectory() as scratch:
        result = run_playbook(Path(scratch), ansible / playbook, ["--list-tasks"], cwd=ansible, roles=ansible / "roles", executes=False)
    if result.returncode != 0:
        raise ScanRefusal(f"{refused_place(result, ansible / playbook)} a playbook that Ansible does not list; {QUOTES_A_FILE}")
    order: list[str] = []
    for role in re.findall(r"^\s+(\w+) : ", result.stdout, flags=re.MULTILINE):
        if role not in order:
            order.append(role)
    return order

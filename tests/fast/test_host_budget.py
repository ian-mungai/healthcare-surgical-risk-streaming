"""The time that the host setup run may take is the sum of the deadlines of every task on the path of ``host.yml`` plus a tenth, rounded up to five minutes.

The path is read from the playbook: its roles, and from each role's ``main.yml`` every ``include_tasks`` and ``include_role``, once per call, so a task that two
calls reach counts twice. Ansible's attempts count too: a task with ``until`` runs ``retries + 1`` times (3 retries when none are set) and waits ``delay``
between them. A wait whose ``until`` ends it at a time (``ENDS_IN_TIME``) takes at most its deadline and the one try that starts just before it.

Ansible's own loader is the referee of that reading (``loads``): both have to give the same tasks, as often, with the same retries, deadlines and variables.
"""

from __future__ import annotations

import functools
import json
import math
import re
import sys
import tempfile
import unittest
from collections import Counter
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from unittest import mock

import jinja2
import jinja2.meta

from scripts.infra import host
from scripts.project_config import ROOT
from scripts.stack.yaml_text import load_yaml
from tests.fast.ansible_paths import ROLES, group_variables
from tests.fast.test_vm_target_switches import loads, scratch_ansible, snapshot, track
from tests.fast.tool_answers import DEFAULT_HOST, MACHINE_HOST, host_variables

ANSIBLE = ROOT / "ansible"
DEPLOY_PLAYBOOKS = ("host.yml", "stack.yml", "storage.yml", "connection.yml")
MARGIN = 1.1
ROUND_TO_SECONDS = 300
DEFAULT_RETRIES = 3
DEFAULT_DELAY = 5
# The least time that a task's own ``timeout`` leaves beside the deadline of its work, for the way to the host. A task uses several
# connections, and one alone has taken almost 8 seconds to be set up over a lossy network.
WAY_TO_THE_HOST_SECONDS = 30
# The end of a wait that counts its deadline in time: ``<name>_end`` is the time of its start and ``<name>_deadline_seconds``, set by the task before it.
ENDS_IN_TIME = re.compile(r" or now\(\)\.timestamp\(\) \+ (\d+) >= (\w+)_end \| float$")
RELEASE_FILE = "release.yml"
INSTALL_TASK = "Install or upgrade the release from the pinned chart archive"
RECOVERY_TASKS = ("Roll the release back to its last deployed revision", "Uninstall the release that never finished its first install or its uninstall")
MODULE_TIMEOUT = ("ansible.builtin.uri", "ansible.builtin.get_url")
APT = "ansible.builtin.apt"
INCLUDES = ("include_tasks", "include_role")
# The keys of a task that say how often and how long it runs, as its text and as Ansible's loader name them (``with_items`` is a ``loop`` there).
RUN_KEYS = ("until", "retries", "delay", "timeout", "async", "poll", "loop")
# The whole of each step that Ansible itself adds, with no name and at the place of its play: at the end of a role and of each section of a play.
OWN_STEPS = (
    {"action": "meta", "args": {"_raw_params": "flush_handlers"}, "tags": ["always"]},
    {"action": "meta", "args": {"_raw_params": "role_complete"}, "tags": ["always"], "when": True},
)
# Task files that no include of the two playbooks reaches (the role's own main.yml when the callers include its parts one by one).
NOT_REACHED = {("openbao", "main.yml")}


@dataclass(frozen=True)
class Occurrence:
    """One run of one task: the role and file it is in, the task, the variables that the task, its blocks and the includes on the way set, and the run of the
    task just before it in the same list of tasks. A value that an earlier task works out is read from that run, with the variables that it had there."""

    role: str
    file: str
    task: dict[str, Any]
    given: dict[str, Any] = field(default_factory=dict)
    before: Occurrence | None = None


def flatten(tasks: object) -> list[dict[str, Any]]:
    """Every task of a task list, with the tasks inside blocks, rescues and always sections, in file order."""
    found: list[dict[str, Any]] = []
    for task in tasks if isinstance(tasks, list) else []:
        found.append(task)
        for section in ("block", "rescue", "always"):
            found.extend(flatten(task.get(section)))
    return found


def module_name(task: dict[str, Any], names: tuple[str, ...]) -> str | None:
    """The key of a task that is one of the names, with or without the ``ansible.builtin.`` prefix."""
    return next((key for key in task if key.removeprefix("ansible.builtin.") in names), None)


def occurrences(role: str, file: str, tasks: object, given: dict[str, Any] | None = None) -> list[Occurrence]:
    """The runs of the tasks, of the tasks inside their blocks and, for each include, of the file it includes, in order. ``given`` holds the variables of the
    includes and blocks on the way. What this walk does not follow, the comparison with Ansible's loader finds."""
    found: list[Occurrence] = []
    before: Occurrence | None = None
    for task in tasks if isinstance(tasks, list) else []:
        own = task.get("vars") or {}
        if changed := [name for name, value in own.items() if (given or {}).get(name, value) != value]:
            raise AssertionError(f"{role}/{file}: {changed} is set again inside; an include's value would win over a task's, so give each its own name")
        here = (given or {}) | own
        before = Occurrence(role, file, task, here, before)
        found.append(before)
        if "block" in task and "timeout" in task:
            raise AssertionError(f"{role}/{file}: the timeout of a block holds for each task inside it; write it on those tasks")
        for section in ("block", "rescue", "always"):
            found.extend(occurrences(role, file, task.get(section), here))
        if (key := module_name(task, INCLUDES)) is None:
            continue
        target = task[key]
        if "apply" in ((target if isinstance(target, dict) else {}) | (task.get("args") or {})):
            raise AssertionError(f"{role}/{file}: what an include applies to its tasks is not counted; write it on those tasks")
        if key.removeprefix("ansible.builtin.") == "include_tasks":
            name = target["file"] if isinstance(target, dict) else target
            found.extend(file_occurrences(role, str(name), here))
        else:
            found.extend(file_occurrences(str(target["name"]), str(target.get("tasks_from", "main.yml")), here))
    return found


def file_occurrences(role: str, file: str, given: dict[str, Any] | None = None) -> list[Occurrence]:
    if "{{" in file or "{{" in role:
        raise AssertionError(f"{role}/{file}: the name of an included file or role must be fixed text, so that the sum finds it")
    return occurrences(role, file, load_yaml((ROLES / role / "tasks" / file).read_text()), given)


def plays_of(playbook: str) -> list[dict[str, Any]]:
    plays = load_yaml((ANSIBLE / playbook).read_text())
    if not isinstance(plays, list):
        raise TypeError("expected a list of plays")
    return plays


def playbook_occurrences(playbook: str) -> list[Occurrence]:
    """The runs of every task of the playbook in order: its own tasks and each role's main.yml, whatever they include."""
    found: list[Occurrence] = []
    for play in plays_of(playbook):
        found += occurrences("", playbook, play.get("pre_tasks"))
        for role in play.get("roles", []):
            found += file_occurrences(str(role["role"] if isinstance(role, dict) else role), "main.yml")
        found += occurrences("", playbook, play.get("tasks"))
        found += occurrences("", playbook, play.get("post_tasks"))
    return found


@functools.cache
def defaults_and_group(roles: Path) -> dict[str, Any]:
    found: dict[str, Any] = {}
    for path in sorted(roles.glob("*/defaults/*.yml")):
        defaults = load_yaml(path.read_text())
        if not isinstance(defaults, dict):
            raise TypeError("expected a mapping")
        if twice := [name for name, value in defaults.items() if found.get(name, value) != value]:
            raise AssertionError(f"{path.relative_to(roles)}: {twice} has another default in another file, and this test reads one value for each name")
        found |= defaults
    return found | group_variables()


def variables() -> dict[str, Any]:
    """The group variables and the defaults of the roles (the group variables win)."""
    return dict(defaults_and_group(ROLES))


def names_in(expression: object) -> set[str]:
    """The variables that a template reads."""
    return jinja2.meta.find_undeclared_variables(jinja2.Environment(autoescape=True).parse(str(expression)))


def number(expression: object, given: dict[str, Any] | None = None) -> int:
    """A whole number from a number or from a template (``{{ x | int + 120 }}``, ``{{ (x / 25) | int }}``) worked out with the group variables, over which the
    variables that the task runs with (``given``) win. A variable that is itself a template is refused, because ``int`` would read it as 0."""
    known = variables() | (given or {})
    try:
        if unread := [name for name in names_in(expression) if name in known and re.fullmatch(r"\d+", str(known[name])) is None]:
            raise ValueError(f"{unread} is not a whole number")
        value = int(
            jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=jinja2.select_autoescape(default_for_string=False))
            .from_string(str(expression))
            .render(known)
        )
        if value < 0:
            raise ValueError("a time or a count is not negative")
    except (jinja2.TemplateError, ValueError) as error:
        raise AssertionError(f"{expression!r} is not a number or a template of the group variables: {error}") from None
    return value


def loop_of(occurrence: Occurrence) -> tuple[object, dict[str, Any]]:
    """The loop of a task and the variables that it is read with. For ``<name>.results`` it is the loop of the last task before it in the same list that
    registered that name."""
    loop = occurrence.task.get("loop")
    results = re.fullmatch(r"\{\{ (\w+)\.results \}\}", str(loop))
    if results is None:
        return loop, occurrence.given
    source = occurrence.before
    while source is not None and source.task.get("register") != results.group(1):
        source = source.before
    if source is None:
        raise AssertionError(f"{occurrence.role}/{occurrence.file}: no task before it in the same list registers {results.group(1)}")
    return loop_of(source)


def loop_length(occurrence: Occurrence) -> int:
    """How many times a task runs for its loop: the length of the list, or of the loop of the task that registered ``<name>.results``."""
    if "loop" not in occurrence.task:
        return 1
    if other := sorted(set(occurrence.task.get("loop_control", {})) - {"loop_var", "label"}):
        raise AssertionError(f"{occurrence.role}/{occurrence.file}: {other} of a loop is not counted, such as the pause between its items")
    loop, given = loop_of(occurrence)
    variable = re.fullmatch(r"\{\{ (\w+) \}\}", str(loop))
    items = loop if variable is None else (variables() | given).get(variable.group(1))
    if not isinstance(items, list):
        raise AssertionError(f"{occurrence.role}/{occurrence.file}: the loop {loop!r} must be a list, a group variable or the results of a looped task")
    return len(items)


def module_timeout(task: dict[str, Any]) -> object:
    """The timeout that a download or request states for itself, or None."""
    key = module_name(task, tuple(name.removeprefix("ansible.builtin.") for name in MODULE_TIMEOUT))
    return task[key].get("timeout") if key is not None and isinstance(task[key], dict) else None


def one_try_seconds(task: dict[str, Any], given: dict[str, Any] | None = None) -> int | None:
    """The deadline of one try: the task's timeout, else the timeout of a download or request. An async task is refused: Ansible takes only the pauses between
    its questions off the async deadline, and not the time of the questions."""
    if "async" in task:
        raise AssertionError(f"{task['name']}: the time of an async task has no end that this test can count; use a timeout")
    limit = task.get("timeout", module_timeout(task))
    return None if limit is None else number(limit, given)


def tried_again(task: dict[str, Any]) -> bool:
    """Whether Ansible tries the task again. It does so with ``until``, and with ``retries`` after each failure when there is no ``until`` or one that holds
    nothing (an empty list, null, false). That second form is refused here, because it is a wait that names no end: this is the one place that knows what a
    retry is."""
    if "until" not in task and "retries" not in task:
        return False
    if not task.get("until"):
        raise AssertionError(f"{task['name']}: a task with retries needs an until that says when the tries end")
    return True


def attempts(task: dict[str, Any], given: dict[str, Any] | None = None) -> int:
    """How often Ansible runs a task: once, or with ``until`` the first run and each retry (3 when ``retries`` is not set)."""
    if not tried_again(task):
        return 1
    return 1 + number(task.get("retries", DEFAULT_RETRIES), given)


def end_of(name: str) -> str:
    """The text that sets ``<name>_end``."""
    return f"{{{{ now().timestamp() + ({name}_deadline_seconds | int) }}}}"


def deadline_in_time(occurrence: Occurrence) -> int | None:
    """The deadline of a wait whose ``until`` ends it at a time, or None. The end has to be set just before the wait by a task that does nothing else and always
    runs, and no try may start after it. The deadline is read with the variables of that task, which works the end out."""
    task = occurrence.task
    found = ENDS_IN_TIME.search(str(task.get("until", "")))
    if found is None or re.search(r"\belse\b", str(task["until"])) is not None:
        return None
    delay, name = found.groups()
    before, end = occurrence.before, {f"{name}_end": end_of(name)}
    if before is None or before.task != {"name": before.task.get("name"), "ansible.builtin.set_fact": end}:
        raise AssertionError(f"{task['name']}: the task just before it has to set {end}, with a name and no other key")
    if number(delay) != number(task["delay"], occurrence.given) or f"{name}_end" in occurrence.given:
        raise AssertionError(f"{task['name']}: the end has to count the delay of the wait, and no variable may stand in for it")
    return number(f"{{{{ {name}_deadline_seconds }}}}", before.given)


def task_seconds(occurrence: Occurrence) -> int:
    """The longest one run of a task takes: its tries, each for its deadline, and the waits between them, for each item of its loop."""
    task = occurrence.task
    one = one_try_seconds(task, occurrence.given)
    if not tried_again(task) and one is None:
        return 0
    if (deadline := deadline_in_time(occurrence)) is not None:
        return loop_length(occurrence) * (deadline + (one or 0))
    tries = attempts(task, occurrence.given)
    delay = number(task.get("delay", DEFAULT_DELAY), occurrence.given) if "delay" in task or tried_again(task) else 0
    return loop_length(occurrence) * (tries * (one or 0) + (tries - 1) * delay)


def total_seconds(found: list[Occurrence]) -> dict[str, int]:
    """The seconds of each role's tasks on the path, with the rollback and the uninstall counted once (the release's status decides which of them runs)."""
    recovery = [task_seconds(item) for item in found if item.file == RELEASE_FILE and item.task.get("name") in RECOVERY_TASKS]
    if len(recovery) not in (0, 2):
        raise AssertionError("the rollback and the uninstall must both be found, or neither (a playbook that does not run the release)")
    sums: Counter[str] = Counter()
    for item in found:
        if not (item.file == RELEASE_FILE and item.task.get("name") in RECOVERY_TASKS):
            sums[item.role or "playbook"] += task_seconds(item)
    if recovery:
        sums["airbyte"] += max(recovery)
    return dict(sums)


def deployment() -> list[Occurrence]:
    """The runs of the host playbook and the stack playbook together: what the host setup did before the playbooks were split around the launcher's intake."""
    return playbook_occurrences("host.yml") + playbook_occurrences("stack.yml")


def parts(playbook: str = "host.yml") -> dict[str, int]:
    return total_seconds(playbook_occurrences(playbook))


def required_seconds(playbook: str = "host.yml") -> int:
    return math.ceil(sum(parts(playbook).values()) * MARGIN / ROUND_TO_SECONDS) * ROUND_TO_SECONDS


def shortfall(budget: float, playbook: str = "host.yml") -> str | None:
    """What is wrong with a budget for a playbook, or None when it is a whole number of five minutes that covers the sum."""
    if budget < required_seconds(playbook):
        return f"{budget} s is less than the {required_seconds(playbook)} s that the deadlines of the tasks add up to ({parts(playbook)}) plus a tenth"
    if budget % ROUND_TO_SECONDS:
        return f"{budget} s is not a whole number of {ROUND_TO_SECONDS} s"
    return None


def runs_of_file(found: list[Occurrence], role: str, file: str) -> int:
    """How many times a task file runs: the runs of its first task."""
    first = flatten(load_yaml((ROLES / role / "tasks" / file).read_text()))[0]["name"]
    return sum(1 for item in found if (item.role, item.file) == (role, file) and item.task.get("name") == first)


def one(found: list[Occurrence], file: str, name: str) -> Occurrence:
    return next(item for item in found if item.file == file and item.task.get("name") == name)


def work_limits(task: dict[str, Any]) -> list[object]:
    """What limits the whole work of a task, in one of the two known forms, or nothing."""
    command = task.get("ansible.builtin.command")
    words = command.get("argv") if isinstance(command, dict) else None
    if task.get("airbyte_connection", {}).get("operation") == "health":
        return [task["airbyte_connection"].get("run_seconds", 0)]
    if isinstance(words, list) and len(words) > 3 and words[0] == "timeout" and str(words[1]).startswith("--kill-after="):
        return [str(words[1]).removeprefix("--kill-after="), words[2]]
    return []


def work_seconds(task: dict[str, Any], given: dict[str, Any] | None = None) -> int:
    """The time after which the work of a task has ended by itself on the host. Two forms limit the whole work: GNU ``timeout`` with ``--kill-after`` around the
    command, and the run time of the health question of the role's own module, whose other operations can go on after it. Every other form fails, and so does a
    limit of 0, which means no limit."""
    seconds = [number(limit, given) for limit in work_limits(task)]
    if not seconds or min(seconds) <= 0:
        raise AssertionError(f"{task['name']}: the work of a task that is tried again needs a limit of its own for the whole work, more than 0 seconds")
    return sum(seconds)


def waits() -> list[Occurrence]:
    """The runs of every task that is tried again, on the paths of the four playbooks."""
    return [item for playbook in DEPLOY_PLAYBOOKS for item in playbook_occurrences(playbook) if tried_again(item.task)]


def differences(playbook: str) -> list[str]:
    """Each task that this module and Ansible's own loader do not read alike for a playbook: the file and name, how often each reads it, and what it reads."""
    walked = Counter(
        json.dumps(
            [
                f"roles/{item.role}/tasks/{item.file}" if item.role else item.file,
                item.task.get("name") or "",
                {key: item.task[key] for key in RUN_KEYS if item.task.get(key) is not None},
                module_timeout(item.task),
                item.given,
            ],
            sort_keys=True,
            default=str,
        )
        for item in playbook_occurrences(playbook)
        if "block" not in item.task
    )
    records = [record for record in loads() if record["playbook"] == playbook]
    plays = {(record["file"], record["line"]) for record in records if record["kind"] == "play"}
    loaded: Counter[str] = Counter()
    for record in records:
        own = record["own"]
        if record["kind"] != "task" or (own in OWN_STEPS and (record["file"], record["line"]) in plays):
            continue
        requests = str(own["action"]).rsplit(".", 1)[-1] in {name.rsplit(".", 1)[-1] for name in MODULE_TIMEOUT}
        limit = own.get("args", {}).get("timeout") if requests else None
        keys = {key: own[key] for key in RUN_KEYS if own.get(key) is not None}
        loaded[json.dumps([record["file"], record["name"], keys, limit, record["vars"]], sort_keys=True, default=str)] += 1
    return [f"Ansible {loaded[key]}, this test {walked[key]}: {key}" for key in sorted(loaded | walked) if loaded[key] != walked[key]]


def deadline_names(item: Occurrence) -> set[str]:
    """The variables that the time of a run is worked out from."""
    task = item.task
    limit, again = task.get("timeout", module_timeout(task)), tried_again(task)
    if limit is None and not again:
        return set()
    loop = loop_of(item)[0]
    read = [limit, task.get("retries"), task.get("delay"), *(work_limits(task) if again else []), None if isinstance(loop, list) else loop]
    found = {name for expression in read for name in names_in(expression)}
    if (ends := ENDS_IN_TIME.search(str(task.get("until", "")))) is not None:
        found |= {f"{ends.group(2)}_deadline_seconds", f"{ends.group(2)}_end"}
    return found


def set_elsewhere() -> list[str]:
    """Each place that sets a variable of a deadline where neither this module nor the variables of Ansible's loader show it, and each play or role entry that
    gives its tasks a timeout. The end of a wait is set by a task on purpose, in the one form that ``deadline_in_time`` asks for."""
    names = {name for playbook in DEPLOY_PLAYBOOKS for item in playbook_occurrences(playbook) for name in deadline_names(item)}
    found: list[tuple[str, set[str]]] = []
    for playbook in DEPLOY_PLAYBOOKS:
        for play in plays_of(playbook):
            text = json.dumps({key: value for key, value in play.items() if key not in ("pre_tasks", "tasks", "post_tasks", "handlers")}, default=str)
            found.append((playbook, set(re.findall(r"\w+", text)) & (names | {"timeout", "vars_files"})))
    for record in loads():
        if record["playbook"] not in DEPLOY_PLAYBOOKS or record["kind"] != "task":
            continue
        own = record["own"]
        action, facts = str(own["action"]).rsplit(".", 1)[-1], own.get("args", {})
        told = {*own.get("register", {}), own.get("loop_control", {}).get("loop_var")} & names
        if action == "set_fact":
            told |= {name for name in names & set(facts) if facts[name] != end_of(name.removesuffix("_end"))}
        found.append((f"{record['file']}:{record['line']}", told | ({action} & {"include_vars"})))
    for path in (*sorted(ROLES.glob("*/vars/**/*")), *sorted((ROOT / "scripts" / "infra").glob("*.py"))):
        if path.is_file():
            found.append((path.name if path.suffix == ".py" else str(path.relative_to(ROLES)), set(re.findall(r"\w+", path.read_text())) & names))
    for inventory, machine in (DEFAULT_HOST, MACHINE_HOST):
        answer = host_variables(snapshot(), inventory, machine)
        found.append((inventory, {name for name in names & set(answer) if answer[name] != variables().get(name)}))
    return [f"{place}: {name}" for place, told in found for name in sorted(told)]


class WayToTheHostTest(unittest.TestCase):
    """A task's ``timeout`` also counts the time in which Ansible sends the task to the host, and Ansible does not try a task again that ran out of it. So the
    work of a task that waits with ``until`` ends by itself, and the task's timeout leaves time for the way beside it. Failure modes: a slow or lossy
    connection takes the seconds that were meant for the answer, and the deploy stops although the service is well; an answer that arrives piece by piece, or a
    command that hangs, uses up the task's timeout, and the deploy stops at the first try; a wait that counts its tries as time runs far past its deadline."""

    def test_a_task_that_is_tried_again_leaves_time_for_the_way_to_the_host_beside_the_deadline_of_its_work(self) -> None:
        found = waits()
        self.assertLessEqual(7, len({(item.role, item.file, item.task["name"]) for item in found}), "the control: the waits of the deploy are found")
        for item in found:
            with self.subTest(role=item.role, file=item.file, task=item.task["name"]):
                self.assertIn("timeout", item.task, "a try that hangs keeps the wait from looking at its deadline")
                self.assertGreaterEqual(number(item.task["timeout"], item.given) - work_seconds(item.task, item.given), WAY_TO_THE_HOST_SECONDS)

    def test_no_task_has_less_time_than_the_way_to_the_host_takes(self) -> None:
        for playbook in ("host.yml", "stack.yml", "storage.yml", "connection.yml"):
            for item in playbook_occurrences(playbook):
                if "timeout" in item.task:
                    with self.subTest(role=item.role, file=item.file, task=item.task["name"]):
                        self.assertGreaterEqual(number(item.task["timeout"], item.given), WAY_TO_THE_HOST_SECONDS)

    def test_a_wait_with_a_deadline_ends_at_that_time_and_has_retries_for_the_quickest_tries(self) -> None:
        """Only a wait that states a number of tries, and no deadline, may count its tries."""
        found = [item for item in waits() if "deadline" in f"{item.task['until']}{item.task.get('retries')}"]
        self.assertLessEqual(6, len({(item.role, item.file, item.task["name"]) for item in found}), "the control: the waits of the deploy are found")
        for item in found:
            with self.subTest(role=item.role, file=item.file, task=item.task["name"]):
                deadline = deadline_in_time(item)
                if deadline is None:
                    self.fail("the wait counts its tries and not the time, so slow tries take it past its deadline")
                self.assertEqual(deadline + (one_try_seconds(item.task, item.given) or 0), task_seconds(item))
                self.assertGreaterEqual(
                    (attempts(item.task, item.given) - 1) * number(item.task["delay"], item.given), deadline, "tries that fail at once must not run out first"
                )
                unset = replace(item, before=None)
                ends = {name: 0 for name in deadline_names(item) if name.endswith("_end")}
                self.assertEqual(1, len(ends))
                both = item.task | {"until": item.task["until"].replace(" or now()", " and now()")}
                other = item.task | {"until": f"false if true else {item.task['until']}"}
                for until in (both, other):
                    self.assertIsNone(deadline_in_time(replace(item, task=until)), "the time alone has to end the wait")
                for changed in (unset, replace(item, given=item.given | ends)):
                    with self.assertRaises(AssertionError):
                        task_seconds(changed)

    def test_a_task_with_retries_and_no_until_is_refused_wherever_the_deploy_would_run_it(self) -> None:
        """Ansible tries such a task again when it fails, so it is a wait with no deadline that no other rule here would see."""
        command = {"ansible.builtin.command": {"argv": ["k3s", "kubectl", "get", "nodes"]}, "delay": 5}
        retried: list[dict[str, Any]] = [{"retries": 3, "timeout": 40}, {"retries": 3}, {"retries": 0}]
        retried += [{"retries": 3, "until": []}, {"retries": 3, "until": ""}, {"retries": 3, "until": None}, {"retries": 3, "until": False}]
        for retry in retried:
            task = {"name": "x", **retry, **command}
            with self.subTest(task=task):
                for read in (tried_again, attempts, lambda one: task_seconds(Occurrence("r", "f", one))):
                    with self.assertRaises(AssertionError):
                        read(task)
        self.assertTrue(tried_again({"name": "x", "until": "false"}), "Ansible tries a task with until again also when it names no retries")
        self.assertFalse(tried_again({"name": "x", **command}))

    def test_control_work_with_no_limit_or_one_that_does_not_hold_for_the_whole_work_is_found(self) -> None:
        command = "ansible.builtin.command"
        for work in (
            {command: {"argv": ["k3s", "kubectl", "get", "nodes"]}},
            {command: {"argv": ["k3s", "kubectl", "get", "nodes", "--request-timeout=10s"]}},
            {command: {"cmd": "k3s kubectl wait --timeout=20s"}},
            {command: {"cmd": "timeout --kill-after=5 10 k3s kubectl get nodes"}},
            {command: {"argv": ["curl", "--max-time", "5", "http://127.0.0.1/"]}},
            {command: {"argv": ["timeout", "10", "k3s", "kubectl"]}},
            {command: {"argv": ["timeout", "5", "10", "k3s"]}},
            {command: {"argv": ["timeout", "--kill-after=5", "0", "k3s"]}},
            {command: {"argv": ["timeout", "--kill-after=0", "10", "k3s"]}},
            {command: {"argv": ["timeout", "--kill-after=5", "-1", "k3s"]}},
            {command: {"argv": ["timeout", "--kill-after=5", "10m", "k3s"]}},
            {command: {"argv": ["timeout", "--kill-after=5", "10"]}},
            {command: {"argv": ["sh", "-c", "timeout --kill-after=5 10 k3s"]}},
            {command: "timeout --kill-after=5 10 k3s"},
            {"ansible.builtin.uri": {"url": "http://127.0.0.1/", "timeout": 5}},
            {"ansible.builtin.shell": {"cmd": "timeout --kill-after=5 10 k3s"}},
            {"airbyte_connection": {"operation": "health", "timeout_seconds": 8, "run_seconds": 0}},
            {"airbyte_connection": {"operation": "health", "timeout_seconds": 8}},
            {"airbyte_connection": {"timeout_seconds": 8, "run_seconds": 8}},
            {"airbyte_connection": {"operation": "check", "timeout_seconds": 8, "run_seconds": 8}},
            {"airbyte_connection": {"operation": "apply", "timeout_seconds": 8, "run_seconds": 8}},
            {"airbyte_connection": {"operation": "{{ operation }}", "timeout_seconds": 8, "run_seconds": 8}},
            {"ansible.builtin.slurp": {"src": "/run/flannel/subnet.env"}},
            {},
        ):
            with self.subTest(work=work), self.assertRaises(AssertionError):
                work_seconds({"name": "x", **work})
        self.assertEqual(15, work_seconds({"name": "x", command: {"argv": ["timeout", "--kill-after=5", "10", "k3s", "kubectl"]}}))
        self.assertEqual(8, work_seconds({"name": "x", "airbyte_connection": {"operation": "health", "timeout_seconds": 20, "run_seconds": 8}}))


def planted(name: str, **keys: object) -> dict[str, Any]:
    return {"name": name, "ansible.builtin.command": {"argv": ["true"]}, **keys}


class AnsibleIsTheRefereeTest(unittest.TestCase):
    """This module reads the playbooks with rules of its own. Failure modes: Ansible runs a task that this module does not see (a handler, an import, a role's
    dependency), reads other keys of it or gives it other variables, and a wait with no end or a deadline that is too short passes every test here."""

    ADVICE = "write the task in the tasks of the playbook or role, or in a file of a role that include_tasks or include_role names in fixed text"

    def test_this_module_reads_the_same_tasks_keys_and_variables_as_ansibles_own_loader(self) -> None:
        for playbook in DEPLOY_PLAYBOOKS:
            with self.subTest(playbook=playbook):
                self.assertLess(50, len(playbook_occurrences(playbook)), "the control: the playbook's tasks are found")
                unlike = differences(playbook)
                self.assertEqual([], unlike, "\n".join([self.ADVICE, *unlike[:5]]))

    def test_no_variable_of_a_deadline_is_set_where_this_module_does_not_see_it(self) -> None:
        self.assertEqual([], set_elsewhere(), "set a variable of a deadline in group_vars/all.yml or in the vars of an include, a block or the task")

    def test_control_each_form_that_this_module_does_not_follow_and_each_hidden_variable_is_found(self) -> None:
        """All of them are planted in one copy, because Ansible loads the whole copy each time."""
        tries = {"retries": 3, "until": "false"}
        inner = {"name": "Inner block", "vars": {"b": 2}, "block": [planted("Variables", vars={"c": 3})]}
        tasks = [
            {"name": "Import", "ansible.builtin.import_tasks": "planted_import.yml"},
            {"name": "Followed file", "ansible.builtin.include_tasks": {"file": "planted_file.yml"}, "vars": {"d": 4}},
            {"name": "Outer block", "vars": {"a": 1}, "block": [inner]},
            planted("Items", with_items=[1, 2], loop_control={"loop_var": "airbyte_release_deadline_seconds"}),
            {"name": "Request", "ansible.builtin.uri": {"url": "http://127.0.0.1/"}, "args": {"timeout": 900}},
            {"name": "Action", "action": {"module": "ansible.builtin.include_tasks", "file": "planted_action.yml"}},
            {"ansible.builtin.meta": "flush_handlers"},
            planted("Registers", register="airbyte_health_deadline_seconds"),
            {"name": "Fact", "ansible.builtin.set_fact": {"k3s_ready_deadline_seconds": 900, "airbyte_health_end": 0}},
            {"name": "Variables file", "ansible.builtin.include_vars": "planted.yml"},
        ]
        files = {
            "roles/docker/tasks/planted.yml": tasks,
            "roles/docker/tasks/planted_import.yml": [planted("Imported task", **tries), {"meta": "flush_handlers", "tags": ["always"]}],
            "roles/docker/tasks/planted_file.yml": [planted("Followed task", **tries)],
            "roles/docker/tasks/planted_action.yml": [planted("Task of an action", **tries)],
            "roles/planted_needed/tasks/main.yml": [planted("Task of a dependency", **tries)],
            "roles/planted_role/meta/main.yml": {"dependencies": [{"role": "planted_needed"}]},
            "roles/planted_role/tasks/main.yml": [planted("Task of a role", **tries)],
            "roles/planted_role/handlers/main.yml": [planted("Handler of a role", **tries)],
            "roles/planted_role/vars/main.yml": {"runner_checkout_stop_grace_seconds": 900},
            "planted_playbook.yml": [{"hosts": "platform", "tasks": [planted("Task of an imported playbook", **tries)]}],
            "host_vars/platform.yml": {"airbyte_ready_deadline_seconds": 900},
        }
        play = {
            "hosts": "platform",
            "timeout": 900,
            "vars": {"airbyte_bridge_deadline_seconds": 900},
            "roles": [
                {"role": "planted_role", "vars": {"compose_stack_pull_deadline_seconds": 900}, "openbao_ready_deadline_seconds": 900},
                "planted_needed",
            ],
            "tasks": [{"name": "Planted include", "ansible.builtin.include_role": {"name": "docker", "tasks_from": "planted.yml"}}],
            "handlers": [planted("Handler of a play", **tries)],
        }
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            for name, content in files.items():
                track(ansible / name, json.dumps(content))
            track(ansible / "storage.yml", json.dumps([*plays_of("storage.yml"), play, {"ansible.builtin.import_playbook": "planted_playbook.yml"}]))
            track(ansible.parent / "scripts" / "infra" / "planted.py", 'variables = {"airbyte_publisher_deadline_seconds": 900}\n')
            with mock.patch.multiple(sys.modules[__name__], ROOT=ansible.parent, ANSIBLE=ansible, ROLES=ansible / "roles"):
                unlike = differences("storage.yml")
                hidden = {line.rpartition(": ")[2] for line in set_elsewhere()}
                seen = {item.task.get("name"): item for item in playbook_occurrences("storage.yml")}
        read = [json.loads(line.partition(": ")[2]) for line in unlike]
        self.assertEqual(
            {
                "roles/docker/tasks/planted_import.yml",
                "Import",
                "Imported task",
                "Items",
                "Request",
                "Task of an action",
                "Task of a dependency",
                "Handler of a role",
                "Handler of a play",
                "Task of an imported playbook",
            },
            {name or file for file, name, *_ in read},
        )
        self.assertEqual({"a": 1, "b": 2, "c": 3}, seen["Variables"].given)
        self.assertEqual({"d": 4}, seen["Followed task"].given)
        self.assertEqual(
            {
                "timeout",
                "airbyte_bridge_deadline_seconds",
                "compose_stack_pull_deadline_seconds",
                "openbao_ready_deadline_seconds",
                "airbyte_health_deadline_seconds",
                "k3s_ready_deadline_seconds",
                "airbyte_health_end",
                "runner_checkout_stop_grace_seconds",
                "airbyte_ready_deadline_seconds",
                "airbyte_publisher_deadline_seconds",
                "airbyte_release_deadline_seconds",
                "include_vars",
            },
            hidden,
        )


class HostSetupBudgetTest(unittest.TestCase):
    def test_the_host_setup_budget_covers_the_deadlines_of_every_task_on_the_playbook_path_plus_a_tenth_in_whole_five_minutes(self) -> None:
        self.assertIsNone(shortfall(host.HOST_SETUP_TIMEOUT_SECONDS))

    def test_the_stack_playbook_budget_covers_the_deadlines_of_every_task_on_its_path_plus_a_tenth_in_whole_five_minutes(self) -> None:
        self.assertIsNone(shortfall(host.STACK_TIMEOUT_SECONDS, "stack.yml"))

    def test_the_connection_step_budget_covers_the_deadlines_of_every_task_on_its_playbook_path_plus_a_tenth_in_whole_five_minutes(self) -> None:
        self.assertIsNone(shortfall(host.CONNECTION_TIMEOUT_SECONDS, "connection.yml"))

    def test_the_aistor_step_budget_covers_the_deadlines_of_every_task_on_its_playbook_path_plus_a_tenth_in_whole_five_minutes(self) -> None:
        self.assertIsNone(shortfall(host.STORAGE_TIMEOUT_SECONDS, "storage.yml"))

    def test_a_budget_below_the_sum_or_not_in_whole_five_minutes_is_found(self) -> None:
        self.assertIsNotNone(shortfall(required_seconds() - ROUND_TO_SECONDS))
        self.assertIsNotNone(shortfall(required_seconds() + 1))
        self.assertIsNone(shortfall(required_seconds()))

    def test_the_required_budget_is_the_sum_plus_a_tenth_rounded_up_to_five_minutes(self) -> None:
        total = sum(parts().values())
        self.assertGreater(total, 0)
        self.assertGreaterEqual(required_seconds(), total + total / 10)
        self.assertLess(required_seconds(), total + total / 10 + 300)
        self.assertEqual(0, required_seconds() % 300)

    def test_a_deadline_that_depends_on_the_variables_of_an_include_is_worked_out_with_the_variables_of_each_call(self) -> None:
        name = "Run the group command in a temporary container of the code location service"
        for playbook, expected in (("stack.yml", 900 + 90), ("connection.yml", 600 + 90)):
            with self.subTest(playbook=playbook):
                self.assertEqual(expected, task_seconds(one(playbook_occurrences(playbook), "group_command.yml", name)))

    def test_a_task_that_two_calls_reach_counts_twice_and_the_counts_come_from_the_calls_in_the_files(self) -> None:
        found = deployment()
        compose = (ROLES / "compose_stack" / "tasks" / "main.yml").read_text() + (ROLES / "compose_stack" / "tasks" / "deploy.yml").read_text()
        self.assertEqual(
            3, compose.count("include_tasks: start.yml"), "the Compose role starts OpenBao alone, PostgreSQL alone and then the remaining services"
        )
        self.assertEqual(compose.count("include_tasks: start.yml"), runs_of_file(found, "compose_stack", "start.yml"))
        storage = (ROLES / "compose_stack" / "tasks" / "storage.yml").read_text()
        self.assertEqual(1, storage.count("include_tasks: start.yml"))
        self.assertEqual(1, runs_of_file(playbook_occurrences("storage.yml"), "compose_stack", "start.yml"))
        k3s = "".join(path.read_text() for path in (ROLES / "k3s" / "tasks").glob("*.yml"))
        self.assertEqual(k3s.count("include_tasks: wait_ready.yml"), runs_of_file(found, "k3s", "wait_ready.yml"))
        self.assertEqual(2, runs_of_file(found, "k3s", "wait_ready.yml"), "once after the install and once after the restart that turns secret encryption on")
        self.assertEqual(1, runs_of_file(found, "airbyte", RELEASE_FILE))
        self.assertEqual(2, runs_of_file(found, "airbyte", "cluster.yml"), "the Compose role and the Airbyte role each include it")

    def test_the_compose_recreations_across_the_start_calls_are_in_the_sum_of_their_playbook(self) -> None:
        deadline = int(group_variables()["compose_stack_start_deadline_seconds"])
        for name, found, calls in (("host.yml and stack.yml", deployment(), 3), ("storage.yml", playbook_occurrences("storage.yml"), 1)):
            recreate = [item for item in found if item.file == "start.yml" and str(item.task.get("name")).startswith("Recreate the services")]
            start = [item for item in found if item.file == "start.yml" and item.task.get("name") == "Start the services"]
            with self.subTest(name):
                self.assertEqual(calls, len(recreate))
                self.assertEqual(calls, len(start))
                self.assertEqual(2 * calls * deadline, sum(task_seconds(item) for item in recreate + start))

    def test_an_until_task_counts_its_first_attempt_and_each_retry_with_its_delay(self) -> None:
        found = deployment()
        stopped = one(found, "processes.yml", "Look for a process of a build, or one that works in the runner folder, that still works")
        self.assertEqual(4 * 45 + 3 * 5, task_seconds(stopped), "4 attempts of 45 s and 3 delays of 5 s")
        unset = {"name": "x", "timeout": 10, "until": "false", "delay": 2}
        self.assertEqual(4 * 10 + 3 * 2, task_seconds(Occurrence("r", "f", unset)), "Ansible retries 3 times when until has no retries")

    def test_a_wait_that_ends_at_a_time_counts_its_deadline_and_one_try(self) -> None:
        found = deployment()
        for file, name, deadline, one_try in (
            ("wait_ready.yml", "Wait for the k3s node to be ready", "k3s_ready_deadline_seconds", 60),
            ("loki_ready.yml", "Wait until Loki's readiness path answers 200 on the host's local address", "compose_stack_loki_ready_deadline_seconds", 40),
            ("group_access.yml", "Wait for the cluster to write the token into the secret", "airbyte_group_access_deadline_seconds", 45),
            ("verify.yml", "Wait for the health path to answer on the local address", "airbyte_health_deadline_seconds", 40),
            (
                "verify_publisher_route.yml",
                "Ask the publisher's proxy on the bridge address, which shows that its service starts",
                "airbyte_publisher_deadline_seconds",
                40,
            ),
            ("bridge_address.yml", "Wait for flannel's subnet file to name the node's subnet", "airbyte_bridge_deadline_seconds", 40),
        ):
            with self.subTest(file=file):
                self.assertEqual(int(group_variables()[deadline]) + one_try, task_seconds(one(found, file, name)))

    def test_a_value_that_an_earlier_task_works_out_is_read_with_the_variables_of_that_task(self) -> None:
        name = "compose_stack_loki_ready"
        end = {"name": "End", "ansible.builtin.set_fact": {f"{name}_end": end_of(name)}}
        wait = {"name": "Wait", "until": f"false or now().timestamp() + 5 >= {name}_end | float", "timeout": 40, "delay": 5, "retries": 100}
        seconds, longer = int(group_variables()[f"{name}_deadline_seconds"]), {f"{name}_deadline_seconds": 900}

        def of(*tasks: dict[str, Any]) -> int:
            return task_seconds(occurrences("r", "f", [*tasks])[-1])

        self.assertEqual(seconds + 40, of(end, wait))
        self.assertEqual(900 + 40, of({"name": "Both", "vars": longer, "block": [end, wait]}))
        self.assertEqual(seconds + 40, of(end, wait | {"vars": longer}), "the end is worked out before, without the variables of the wait")
        for changed in ({"vars": longer}, {"when": False}, {"loop": [1]}, {"delegate_to": "localhost"}):
            with self.subTest(changed=changed), self.assertRaises(AssertionError):
                of(end | changed, wait)
        for tasks in (
            [wait],
            [{"name": "Other", "block": [end]}, wait],
            [end, planted("Between"), wait],
            [{"name": "x", "block": [planted("y")], "rescue": [end]}, wait],
        ):
            with self.subTest(tasks=tasks), self.assertRaises(AssertionError):
                of(*tasks)
        source, items = planted("Source", loop="{{ items }}", register="found"), {"name": "Items", "loop": "{{ found.results }}", "timeout": 7}
        self.assertEqual(3 * 7, of(source | {"vars": {"items": [1, 2, 3]}}, items | {"vars": {"items": [1]}}))
        self.assertEqual(2 * 7, of(planted("Earlier", loop=[1], register="found"), planted("Source", loop=[1, 2], register="found"), items))
        for tasks in ([items], [{"name": "Other", "vars": {"items": [1]}, "block": [source]}, items]):
            with self.subTest(tasks=tasks), self.assertRaises(AssertionError):
                of(*tasks)

    def test_the_timeout_inside_a_download_is_the_deadline_of_its_task(self) -> None:
        key = one(deployment(), "main.yml", "Install Docker's package signing key, checked against its pinned hash")
        self.assertEqual(60, task_seconds(key))

    def test_a_loop_runs_a_timed_task_for_each_item_and_the_pull_waits_for_its_one_deadline(self) -> None:
        found = deployment()
        pull = one(found, "pull_images.yml", "Pull every image of the Compose files, each by its digest")
        self.assertEqual(int(group_variables()["compose_stack_pull_deadline_seconds"]), task_seconds(pull))
        listed = Occurrence("r", "f", {"name": "x", "timeout": 7, "loop": [1, 2, 3]})
        self.assertEqual(21, task_seconds(listed))

    def test_a_task_whose_time_this_module_cannot_count_is_refused(self) -> None:
        """Each of these would count as less time than Ansible takes for it."""
        limited = {"name": "x", "timeout": 40}
        for task, given in (
            ({**limited, "async": 30, "poll": 2}, {}),
            ({**limited, "async": 30}, {}),
            ({**limited, "loop": [1, 2], "loop_control": {"pause": 600}}, {}),
            ({**limited, "loop": [1, 2], "loop_control": {"index_var": "seconds"}}, {}),
            ({**limited, "loop": "{{ items }}"}, {"items": "{{ others }}"}),
            ({**limited, "until": "false", "delay": -5}, {}),
            ({**limited, "timeout": "{{ seconds | int + 90 }}"}, {"seconds": "{{ others }}"}),
        ):
            with self.subTest(task=task), self.assertRaises(AssertionError):
                task_seconds(Occurrence("r", "f", task, given))

    def test_a_name_with_another_default_in_another_role_is_refused(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            for role, seconds in (("one", 5), ("two", 6)):
                path = Path(scratch) / role / "defaults" / "main.yml"
                path.parent.mkdir(parents=True)
                path.write_text(f"planted_seconds: {seconds}\n")
            with self.assertRaises(AssertionError):
                defaults_and_group(Path(scratch))

    def test_every_number_of_a_run_is_worked_out_with_the_variables_of_its_task(self) -> None:
        text = {"timeout": "{{ k3s_ready_deadline_seconds }}", "retries": "{{ tries }}", "delay": "{{ pause }}", "loop": "{{ items }}", "until": "false"}
        given = {"k3s_ready_deadline_seconds": 7, "tries": 2, "pause": 11, "items": [1, 2]}
        self.assertEqual(2 * (3 * 7 + 2 * 11), task_seconds(Occurrence("r", "f", {"name": "x", **text}, given)))

    def test_the_cold_package_installs_have_a_task_deadline_that_is_counted(self) -> None:
        found = deployment()
        installs = [item for item in found if APT in item.task]
        self.assertEqual({"docker", "metadata_guard"}, {item.role for item in installs}, "every package install on the host path is checked")
        for item in installs:
            with self.subTest(task=item.task["name"]):
                self.assertIn("timeout", item.task, "a cold install downloads packages, and only the lock wait has a deadline without it")
                self.assertGreater(task_seconds(item), int(item.task[APT]["lock_timeout"]))

    def test_the_runner_checkout_role_counts_each_of_its_deadlines_once_and_the_budget_covers_them(self) -> None:
        found = playbook_occurrences("host.yml")
        names = group_variables()
        grace = int(names["runner_checkout_stop_grace_seconds"])

        def seconds(name: str) -> int:
            return int(names[f"runner_checkout_{name}_deadline_seconds"])

        def under_timeout(*deadlines: str) -> int:
            """Commands that run under timeout: the task's deadline is the command's deadline and the grace that lets timeout stop the command first."""
            return sum(seconds(name) + grace for name in deadlines)

        python = seconds("download") + under_timeout("unpack", "check", "remove", "remove", "check")
        controller = under_timeout("remove", "archive") + seconds("manifest")
        decision = seconds("manifest") + seconds("environment_check")
        retries = 1 + int(names["runner_checkout_stop_check_retries"])
        stop_check = retries * (seconds("stop_check") + grace) + (retries - 1) * int(names["runner_checkout_stop_check_delay_seconds"])
        python += stop_check
        build = (
            under_timeout("remove", "remove")
            + seconds("unpack")
            + under_timeout("unpack", "environment", "check", "install", "remove")
            + 2 * stop_check
            + under_timeout("remove")
        )
        closing = under_timeout("close", "close") + seconds("manifest") + seconds("scan")
        self.assertEqual(
            python + controller + decision + build + closing,
            parts()["runner_checkout"],
            "the interpreter's download, unpack, checks, the stop check before the old folders go and the removals (those, a failed install's folder); "
            "the controller's archive, its read and its scratch removal; the manifest and environment checks; the removals, the copy, the unpack, "
            "the environment, its check, the install, the archive's removals and the build's two stop checks (before a removal, and after a failed build); "
            "the closing, the manifest and the listing",
        )
        timed = [item for item in found if item.role == "runner_checkout" and task_seconds(item)]
        self.assertEqual(27, len(timed))

    def test_the_rollback_and_the_uninstall_count_once_and_the_install_counts_beside_the_recovery(self) -> None:
        found = deployment()
        deadline = int(group_variables()["airbyte_release_deadline_seconds"])
        self.assertEqual(deadline + 120, task_seconds(one(found, RELEASE_FILE, INSTALL_TASK)))
        release = sum(task_seconds(item) for item in found if item.file == RELEASE_FILE)
        counted = total_seconds([item for item in found if item.file == RELEASE_FILE])["airbyte"]
        self.assertEqual(release - (deadline + 120), counted, "one of the two recovery tasks is left out")
        self.assertGreaterEqual(counted, 2 * (deadline + 120))

    def test_a_renamed_recovery_task_is_found_missing_and_not_counted_as_an_ordinary_task(self) -> None:
        found = [item for item in deployment() if item.file == RELEASE_FILE and item.task.get("name") != RECOVERY_TASKS[0]]
        with self.assertRaises(AssertionError):
            total_seconds(found)

    def test_a_form_that_the_walk_cannot_follow_is_refused_and_not_skipped(self) -> None:
        include = "ansible.builtin.include_tasks"
        for task in (
            {include: "{{ name }}.yml"},
            {include: {"file": "inventory.yml", "apply": {"timeout": 900}}},
            {include: "inventory.yml", "args": {"apply": {"timeout": 900}}},
            {"timeout": 900, "block": [{"name": "y"}]},
            {"vars": {"seconds": 5}, "block": [{"name": "y", "vars": {"seconds": 6}}]},
        ):
            with self.subTest(task=task), self.assertRaises(AssertionError):
                occurrences("docker", "main.yml", [{"name": "x", **task}])
        with self.assertRaises(AssertionError):
            number("{{ no_such_variable }}")

    def test_every_task_file_of_the_roles_is_reached_by_one_of_the_four_playbooks(self) -> None:
        playbooks = ("host.yml", "stack.yml", "storage.yml", "connection.yml")
        reached = {(item.role, item.file) for playbook in playbooks for item in playbook_occurrences(playbook) if item.role}
        roles = {role for role, _ in reached}
        present = {(path.parent.parent.name, path.name) for role in roles for path in (ROLES / role / "tasks").glob("*.yml")}
        self.assertEqual(
            NOT_REACHED, present - reached, "a task file that no playbook includes is never run, or is included in a way that the walk does not follow"
        )

    def test_each_playbook_has_its_own_named_budget_and_the_connection_step_keeps_its_own(self) -> None:
        self.assertEqual(
            {
                "host.yml": host.HOST_SETUP_TIMEOUT_SECONDS,
                "stack.yml": host.STACK_TIMEOUT_SECONDS,
                "storage.yml": host.STORAGE_TIMEOUT_SECONDS,
                "connection.yml": host.CONNECTION_TIMEOUT_SECONDS,
            },
            {name: budget for name, (_, _, budget) in host.PLAYBOOKS.items()},
        )
        self.assertGreater(host.CONNECTION_TIMEOUT_SECONDS, int(group_variables()["airbyte_connection_run_seconds"]))


RUNNING_MODULES = ("command", "shell", "raw", "script", "expect")
ADDRESS_READER = ("compose_stack", "tailscale_address.yml")
SAVED_RULE = "Write the pod network and the address that the pod guard keeps it from"
GATEWAY_SETTINGS = "Write the settings Caddy reads"
POLICIES = "Write the network policies"


def runs_tailscale(task: dict[str, Any]) -> bool:
    """Whether a task runs a program and names ``tailscale`` in what it runs."""
    key = module_name(task, RUNNING_MODULES)
    return key is not None and re.search(r"\btailscale\b", json.dumps(task[key])) is not None


class OneAddressReadPerDeployTest(unittest.TestCase):
    """A deploy runs the four playbooks in order. The pod guard's rule, the gateway's settings and the network policy hold one address if one task reads it."""

    def deploy(self) -> list[tuple[str, Occurrence]]:
        return [(playbook, item) for playbook in DEPLOY_PLAYBOOKS for item in playbook_occurrences(playbook)]

    def test_one_task_of_a_whole_deploy_asks_tailscale_for_anything(self) -> None:
        found = [(playbook, item.role, item.file) for playbook, item in self.deploy() if runs_tailscale(item.task)]
        self.assertEqual([("host.yml", *ADDRESS_READER)], found)

    def test_no_other_task_file_or_playbook_asks_tailscale_for_anything(self) -> None:
        files = [*ROLES.glob("*/tasks/*.yml"), *(ANSIBLE / playbook for playbook in DEPLOY_PLAYBOOKS)]
        found = []
        for path in sorted(files):
            document: Any = load_yaml(path.read_text())
            plays = [task for play in document for key in ("pre_tasks", "tasks", "post_tasks") for task in flatten(play.get(key))]
            if any(runs_tailscale(task) for task in (plays if path.parent == ANSIBLE else flatten(document))):
                found.append(str(path.relative_to(ANSIBLE)))
        self.assertEqual([f"roles/{ADDRESS_READER[0]}/tasks/{ADDRESS_READER[1]}"], found)

    def test_a_deploy_writes_the_saved_rule_then_the_gateway_settings_and_then_the_policy_each_once_after_the_read(self) -> None:
        found = self.deploy()
        read = [index for index, (_, item) in enumerate(found) if runs_tailscale(item.task)]
        self.assertEqual(1, len(read))
        written = [
            (index, playbook, item.task["name"])
            for index, (playbook, item) in enumerate(found)
            if item.task.get("name") in (SAVED_RULE, GATEWAY_SETTINGS) or (item.file == "network_policy_files.yml" and item.task.get("name") == POLICIES)
        ]
        self.assertEqual(
            [("host.yml", SAVED_RULE), ("host.yml", GATEWAY_SETTINGS), ("stack.yml", POLICIES)],
            [(playbook, name) for _, playbook, name in written],
        )
        self.assertLess(read[0], written[0][0])

    def test_control_the_search_finds_a_read_in_each_form_a_task_runs_a_program(self) -> None:
        for task in (
            {"ansible.builtin.command": {"argv": ["tailscale", "ip", "-4"]}},
            {"command": "tailscale status --json"},
            {"ansible.builtin.shell": "ip=$(tailscale ip -4)"},
        ):
            with self.subTest(task=task):
                self.assertTrue(runs_tailscale(task))
        self.assertFalse(runs_tailscale({"ansible.builtin.assert": {"fail_msg": "tailscale status failed"}}))
        self.assertFalse(runs_tailscale({"ansible.builtin.command": {"argv": ["systemctl", "is-active", "tailscaled.service"]}}))


if __name__ == "__main__":
    unittest.main()

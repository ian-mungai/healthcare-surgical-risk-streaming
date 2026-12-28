"""No step of the deploy that reloads or restarts a unit depends on what this run changed.

A deploy that stops after it wrote a file reports that change once: the next deploy finds the file as it should be. A reload or a restart that waits for "is
changed", or for a handler, is then never done. So every task that starts or enables a unit reloads systemd first, always (Ansible reports no change for a
reload), and a restart is decided from what the host shows: a comparison (a task that only compares, ``check_mode: true``) or a value that was read. What the
restarts do is in ``tests/slow/test_unit_starts.py``.
"""

from __future__ import annotations

import json
import re
import unittest
from typing import Any

from tests.fast.test_vm_target_switches import loads

CHANGED = re.compile(r"\b(\w+)(?:\.\w+)*(?:\s+is\s+(?:not\s+)?changed\b|\.changed\b)")
UNIT_MODULES = ("service", "systemd", "systemd_service")


def problems(records: list[dict[str, Any]]) -> list[str]:
    tasks = [(record["file"], record["own"], record["when"]) for record in records if record["kind"] == "task"]
    # Ansible's loader gives a registered name as the key of a mapping.
    compared = {name for _, own, _ in tasks if own.get("check_mode") is True for name in own.get("register", {})}
    found = set()
    for file, own, conditions in tasks:
        module, given = str(own.get("action", "")).rpartition(".")[2], own.get("args", {})
        place = f"{file}: {own.get('name')}"
        if own.get("notify"):
            found.add(f"{place}: a handler is lost when the deploy stops before it")
        reloads = module == "command" and "daemon-reload" in json.dumps(given)
        if module not in UNIT_MODULES and not reloads:
            continue
        if not reloads and given.get("daemon_reload") is not True:
            found.add(f"{place}: it does not always reload systemd")
        decided = CHANGED.findall(json.dumps([given, conditions]))
        found |= {f"{place}: it depends on what this run changed ({name})" for name in decided if name not in compared}
    return sorted(found)


class UnitRestartsTest(unittest.TestCase):
    def test_no_reload_or_restart_of_the_deploy_depends_on_what_this_run_changed(self) -> None:
        self.assertEqual([], problems(loads()))

    def test_each_planted_dependence_is_named(self) -> None:
        def task(own: dict[str, object]) -> list[dict[str, Any]]:
            whole = {"name": "planted", "action": "ansible.builtin.systemd_service", "args": {"name": "x", "daemon_reload": True}, "when": []} | own
            return [*loads(), {"kind": "task", "file": "planted.yml", "own": whole, "when": whole["when"], "vars": {}}]

        restart = {"name": "x", "state": "restarted", "daemon_reload": True}
        cases: dict[str, tuple[dict[str, object], list[str]]] = {
            "the control": ({}, []),
            "a restart on a comparison": ({"args": restart, "when": ["unit_start_stamp is changed"]}, []),
            "a reload on a change": (
                {"args": {"name": "x", "daemon_reload": "{{ unit_file is changed }}"}},
                ["it depends on what this run changed (unit_file)", "it does not always reload systemd"],
            ),
            "no reload": ({"args": {"name": "x", "state": "started"}}, ["it does not always reload systemd"]),
            "a restart on a change": ({"args": restart, "when": ["unit_file is changed"]}, ["it depends on what this run changed (unit_file)"]),
            "a restart on a result's key": ({"args": restart, "when": ["unit_file.changed"]}, ["it depends on what this run changed (unit_file)"]),
            "a state on a change": (
                {"args": restart | {"state": "{{ 'restarted' if unit_file is changed else 'started' }}"}},
                ["it depends on what this run changed (unit_file)"],
            ),
            "a command that reloads on a change": (
                {"action": "ansible.builtin.command", "args": {"argv": ["systemctl", "daemon-reload"]}, "when": ["unit_file is changed"]},
                ["it depends on what this run changed (unit_file)"],
            ),
            "a handler": ({"notify": ["Restart it"]}, ["a handler is lost when the deploy stops before it"]),
        }
        for label, (own, expected) in cases.items():
            with self.subTest(label=label):
                self.assertEqual([f"planted.yml: planted: {text}" for text in expected], [text for text in problems(task(own)) if "planted.yml" in text])


if __name__ == "__main__":
    unittest.main()

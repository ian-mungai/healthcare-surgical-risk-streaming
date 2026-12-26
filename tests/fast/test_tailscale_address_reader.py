"""The deploy's read of the host's Tailscale status (ansible/roles/compose_stack/tasks/tailscale_address.yml) refuses a status that two readers could
read in two ways before it takes the name and the address from it.

Ansible's from_json keeps the last of two fields with the same name and reads NaN and Infinity as numbers. So a task runs a strict check of the status with
the host's Python first, and the deploy stops unless it passed. These tests run that check's program, as the task holds it, on the statuses that from_json
would accept, and check the order of the tasks.
"""

from __future__ import annotations

import json
import sys
import unittest
from typing import Any

from scripts.process import run_command
from scripts.stack.yaml_text import load_yaml
from tests.fast.ansible_paths import ROLES

TASKS = ROLES / "compose_stack" / "tasks" / "tailscale_address.yml"
CHECK = "Check that the status has no field given twice and no number that is not finite"
GOOD = {"Self": {"DNSName": "platform-dev.example.ts.net.", "TailscaleIPs": ["100.64.0.1"]}, "CertDomains": ["platform-dev.example.ts.net"]}


def tasks() -> list[dict[str, Any]]:
    document: Any = load_yaml(TASKS.read_text())
    return list(document)


def check_task() -> dict[str, Any]:
    found = [task for task in tasks() if task.get("name") == CHECK]
    if len(found) != 1:
        raise AssertionError(f"one task named {CHECK!r} is expected, found {len(found)}")
    return found[0]


class StrictStatusTest(unittest.TestCase):
    def check(self, text: str) -> int:
        argv = check_task()["ansible.builtin.command"]["argv"]
        self.assertEqual(["python3", "-I", "-c"], argv[:3])
        return run_command(sys.executable, argv[1:], input_text=text, timeout=30).returncode

    def test_a_status_with_a_field_given_twice_or_a_number_that_is_not_finite_fails_the_check(self) -> None:
        for label, text in {
            "a field given twice": '{"Self": {"DNSName": "a.example.ts.net."}, "Self": {"DNSName": "b.example.ts.net."}}',
            "a field given twice inside Self": '{"Self": {"TailscaleIPs": ["100.64.0.1"], "TailscaleIPs": ["100.64.0.2"]}}',
            "NaN": '{"Self": {"DNSName": "a.example.ts.net.", "Weight": NaN}}',
            "Infinity": '{"Self": {}, "Weight": Infinity}',
            "minus Infinity": '{"Self": {}, "Weight": -Infinity}',
            "a number too large for a float": '{"Self": {}, "Weight": 1e999}',
            "not JSON": "not json",
        }.items():
            with self.subTest(label=label):
                self.assertNotEqual(0, self.check(text))

    def test_a_status_with_a_byte_that_is_not_utf8_fails_the_check_whatever_the_hosts_locale(self) -> None:
        argv = check_task()["ansible.builtin.command"]["argv"]
        for locale in ("C", "C.UTF-8", "en_US.UTF-8"):
            for label, text in {"in a value": '{"Self": {"DNSName": "a\udcff.example.ts.net."}}', "in a name": '{"Self": {}, "N\udcfe": 1}'}.items():
                with self.subTest(locale=locale, label=label):
                    env = {"PATH": "/usr/bin:/bin", "LC_ALL": locale}
                    result = run_command(sys.executable, argv[1:], input_text=text, timeout=30, keep_newlines=True, env=env)
                    self.assertNotEqual(0, result.returncode)

    def test_a_status_that_one_reading_gives_passes_the_check(self) -> None:
        self.assertEqual(0, self.check(json.dumps(GOOD)))
        self.assertEqual(0, self.check(json.dumps(GOOD | {"Weight": 1.5})))

    def test_the_check_runs_after_the_read_hides_its_input_and_the_deploy_stops_before_the_name_is_taken_unless_it_passed(self) -> None:
        names = [task.get("name") for task in tasks()]
        read, check = names.index("Read the host's Tailscale status"), names.index(CHECK)
        task = check_task()
        self.assertEqual("{{ compose_stack_tailscale_status.stdout }}", task["ansible.builtin.command"]["stdin"])
        self.assertIs(True, task.get("no_log"))
        self.assertEqual("compose_stack_tailscale_strict", task.get("register"))
        refuse = tasks()[check + 1]
        self.assertEqual(["compose_stack_tailscale_strict.rc | default(-1) == 0"], refuse["ansible.builtin.assert"]["that"])
        taken = next(index for index, name in enumerate(names) if name == "Read the host's Tailscale name, address and certificate names")
        self.assertLess(read, check)
        self.assertLess(check + 1, taken)


if __name__ == "__main__":
    unittest.main()

"""The k3s role waits for the node until its deadline (``ansible/roles/k3s/tasks/wait_ready.yml``).

The role's task file runs with Ansible, and a stand-in ``k3s`` on the PATH of the run answers the readiness command. No k3s and no host runs here.

Failure modes covered here:

- The API server is not up yet, so ``kubectl wait`` fails at once and not after its own 20 seconds. The wait counts its tries as time and ends at a fifth of
  its deadline, while k3s still starts.
- The wait has no end.
- A ``kubectl`` that does not end by itself uses up the task's timeout, after which Ansible does not try again.
"""

from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path

from tests.slow.ansible_support import environment, run_playbook

DEADLINE_SECONDS = 30
DELAY_SECONDS = 5


class NodeReadyWaitTest(unittest.TestCase):
    def wait(self, refusals: int, hold: str = ":", deadline: int = DEADLINE_SECONDS) -> tuple[int, int, float]:
        """The exit code of the wait on a cluster that refuses the first ``refusals`` readiness commands, each after the shell command ``hold``, how many it was
        asked and the seconds."""
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch).resolve()
            asked = folder / "asked"
            asked.write_text("")
            stand_in = folder / "bin" / "k3s"
            stand_in.parent.mkdir()
            stand_in.write_text(f'#!/bin/sh\necho "$*" >> "{asked}"\n[ "$(wc -l < "{asked}")" -gt {refusals} ] && exit 0\n{hold}\nexit 1\n')
            stand_in.chmod(0o755)
            playbook = folder / "check.yml"
            include = "    - ansible.builtin.include_role:\n        name: k3s\n        tasks_from: wait_ready.yml\n"
            playbook.write_text(f"- hosts: localhost\n  connection: local\n  gather_facts: false\n  tasks:\n{include}")
            path = f"{stand_in.parent}:{environment(folder)['PATH']}"
            began = time.monotonic()
            values = json.dumps({"k3s_ready_deadline_seconds": deadline})
            result = run_playbook(folder, playbook, ["-i", "localhost,", "--extra-vars", values], inherited={"PATH": path})
            seconds = time.monotonic() - began
            commands = asked.read_text().splitlines()
        self.assertEqual({"kubectl wait --for=condition=Ready node --all --timeout=20s"}, set(commands))
        return result.returncode, len(commands), seconds

    def test_a_node_that_gets_ready_after_some_quick_refusals_is_waited_for(self) -> None:
        code, asked, _ = self.wait(refusals=3)
        self.assertEqual((0, 4), (code, asked))

    def test_a_kubectl_that_hangs_is_ended_and_the_node_is_asked_again(self) -> None:
        code, asked, _ = self.wait(refusals=1, hold="sleep 100", deadline=60)
        self.assertEqual((0, 2), (code, asked))

    def test_a_node_that_never_gets_ready_fails_at_the_deadline(self) -> None:
        code, _, seconds = self.wait(refusals=1000)
        self.assertNotEqual(0, code)
        self.assertGreaterEqual(seconds, DEADLINE_SECONDS - DELAY_SECONDS)
        self.assertLess(seconds, DEADLINE_SECONDS + 60)


if __name__ == "__main__":
    unittest.main()

"""A launch counts as sent only once its process has started, at the real process boundary.

The runners stay untracked, so each test skips when they are not on this machine. Real child processes run here; Docker, SSH, Ansible and AWS do not. The
playbooks' own starts of Compose go through the one launch path (``tests.fast.admitted_launch``, design M4) and are tested there.

Failure modes listed before the code:

1. The start of the ingestion group is judged by its exit code: a process that started and returned 127 is taken for one that never started, and the note that
   the group may be left running is dropped.
2. A program that is not on the path leaves the note.
"""

from __future__ import annotations

import json
import unittest
from pathlib import Path
from typing import Any, cast

from scripts.process import run_command as launch
from tests.fast import run_minimal
from tests.fast.runner_import import ABSENT, import_runner, present


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class StartOfTheGroupByItsProcess(unittest.TestCase):
    """The note that the group may be left running follows the start of the process of the group command, never its exit code."""

    def limits_after(self, start: str) -> int:
        runner: Any = import_runner("secret_sinks")
        record = run_minimal.MinimalRecord(feature="test", slug="secret_sinks", rerun="none", sources=(Path(str(runner.__file__)), Path(__file__)))

        class Target:
            name, compose_directory, secrets_directory, project = "live host", "c", "s", "p"
            ports: dict[str, int] = {}

            def capture(self, args: list[str], **_options: Any) -> tuple[int, str, str]:
                if "scripts.stack.groups" not in args:
                    return 0, json.dumps({"status": "ok", "workloads": []}) + "\n", ""
                if start == "no program":
                    launch("no-such-program-of-this-test", [], timeout=30)
                if start == "started and returned 127":
                    launch("sh", ["-c", "exit 127"], timeout=30)
                    return 127, "", ""
                if start == "started and returned 0":
                    launch("true", [], timeout=30)
                    return 0, "", ""
                raise AssertionError(start)

        stack = runner.Stack(cast("Any", Target()), record, [])
        stack.local_capture = stack.target.capture
        runner.start_ingestion_group(stack, record, True)
        return len([limit for limit in record.limits if limit == runner.GROUP_LEFT_LIMIT])

    def test_a_process_that_started_and_returned_127_leaves_the_note_and_a_program_that_is_not_there_takes_it_back(self) -> None:
        self.assertEqual(1, self.limits_after("started and returned 127"))
        self.assertEqual(1, self.limits_after("started and returned 0"))
        self.assertEqual(0, self.limits_after("no program"))


if __name__ == "__main__":
    unittest.main()

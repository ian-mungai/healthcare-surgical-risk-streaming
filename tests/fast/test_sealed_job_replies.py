"""A sealed runner takes a stand-in's reply only in its closed form, and nothing of a job's standard error reaches a record or the output.

The runners stay untracked, so each test skips when its runner is not on this machine. Docker is a fake: the launch is replaced, so no container runs. The
marker is a made-up number that stands for a count of the test set.

Failure modes covered here:

- A reply with the expected flag and one field more (a count) was taken, and the field crossed from the job.
- The standard error of a stand-in reached the runner, and its length or its text was saved.
"""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from dataclasses import asdict
from pathlib import Path
from typing import Any
from unittest import mock

from tests.e2e.run_record import ROOT, Record
from tests.fast import run_minimal
from tests.fast.runner_import import import_runner

MARKER = "763846271"
DIGEST = {"pairs": 4, "sha256": "a" * 64}
STAND_INS: dict[str, tuple[str, str, dict[str, Any]]] = {
    "silver_cases": ("Stack", "unmark", {"unmarked": 1}),
    "gold_dimensions": ("GoldStack", "gold_digest", {"dim_case": DIGEST, "dim_patient": DIGEST}),
}


def present(name: str) -> bool:
    return (ROOT / "tests" / "e2e" / f"{name}.py").is_file()


class StandInReplies(unittest.TestCase):
    def call(self, name: str, reply: dict[str, Any]) -> tuple[int, dict[str, Any], str, list[str], str]:
        """One stand-in call whose launch gives ``reply`` on its standard output and the marker on its standard error: the exit code, the reply and the error
        text that the runner gives back, the command that it launched and everything that it keeps (its log, its record and what it printed)."""
        stack_name, mode, _ = STAND_INS[name]
        module = import_runner(name)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="sealed_reply_")))
        record: Any = Record(feature="test", slug="test", rerun="none")
        log: list[str] = []
        if name in ("silver_cases", "gold_dimensions"):
            record = run_minimal.MinimalRecord(feature="test", slug=name, rerun="none", sources=(Path(str(module.__file__)),))
            stack = getattr(module, stack_name)(root, "probe", root, record)
        else:
            stack = getattr(module, stack_name)(root, "probe", root, record, log)
        commands: list[str] = []

        def launch(_: Any, command: list[str], __: float, **___: Any) -> tuple[int, str, str]:
            commands.extend(command)
            return 0, "a line of the engine\nRESULT " + json.dumps(reply) + "\n", f"STEP pin_ok\nthe test set holds {MARKER} rows\n"

        owner = module.base if stack_name == "GoldStack" else module
        printed = io.StringIO()
        with contextlib.ExitStack() as patches:
            patches.enter_context(mock.patch.object(owner, "launch_in_slot", side_effect=launch))
            if hasattr(owner.Stack, "watch"):
                patches.enter_context(mock.patch.object(owner.Stack, "watch", lambda *_: None))
            patches.enter_context(contextlib.redirect_stdout(printed))
            patches.enter_context(contextlib.redirect_stderr(printed))
            stack.write_spec({})
            code, found, error, _seconds = stack.stand_in(mode, "probe")
        kept = "\n".join(str(line) for line in log) + json.dumps(asdict(record), default=str) + printed.getvalue()
        return code, found, str(error or ""), commands, kept

    def test_the_whole_reply_is_taken_and_nothing_of_the_standard_error_is_kept(self) -> None:
        for name, (_, _, reply) in STAND_INS.items():
            if present(name):
                with self.subTest(name):
                    code, found, error, commands, kept = self.call(name, reply)
                    self.assertEqual((0, reply), (code, found), kept)
                    self.assertNotIn(MARKER, kept + error)
                    self.assertNotRegex(kept, r"(?:output|error) [0-9]+ bytes")

    def test_a_reply_with_a_field_more_is_refused_with_one_fixed_failure_that_holds_nothing_of_it(self) -> None:
        for name, (_, _, reply) in STAND_INS.items():
            if present(name):
                with self.subTest(name):
                    code, found, error, _, kept = self.call(name, {**reply, "test_rows": int(MARKER)})
                    self.assertEqual({}, found)
                    self.assertNotEqual(0, code)
                    self.assertNotIn(MARKER, kept + error)
                    self.assertIn("the reply of a job", kept)

    def test_the_standard_error_of_a_stand_in_is_discarded_inside_the_container(self) -> None:
        for name in STAND_INS:
            if present(name):
                with self.subTest(name):
                    commands = self.call(name, STAND_INS[name][2])[3]
                    self.assertIn('exec python "$@" 2>/dev/null', commands)


if __name__ == "__main__":
    unittest.main()

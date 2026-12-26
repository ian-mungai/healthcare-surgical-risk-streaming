"""The PostgreSQL runner keeps the standard error of its cleanup and scans it for the passwords that it learned.

The runner stays untracked, so each test skips when it is not on this machine. Docker is a stand-in; the run goes through the runner's own ``main``, so its
teardown, read-back and one save are the real ones.

Failure modes listed before the code:

1. A password on the standard error of a command of the cleanup (a refused inspect, a failed removal) is dropped by the cleanup's adapter, and the observation
   of the passwords, which was taken before the cleanup, passes.
"""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.project_config import ROOT
from tests.e2e import commit_guards, run_record
from tests.fast import proven_gate, run_minimal, run_registry
from tests.fast.gate_stand_in import bare_words
from tests.fast.runner_import import ABSENT, import_runner, present

RUN_HEX = "0a1b2c3d"
LEARNED = {"postgres": "synthetic-password-one", "airbyte": "synthetic-password-two", "grafana": "synthetic-password-three"}


@unittest.skipUnless(present("stack_postgres"), ABSENT)
class CleanupStandardError(unittest.TestCase):
    def run_main(self, stderr_of_inspect: str) -> tuple[int, dict[str, Any], str]:
        module: Any = import_runner("stack_postgres")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stack_postgres_test_"))).resolve()
        (folder / "compose").symlink_to(ROOT / "compose", target_is_directory=True)
        runs = folder / "runs"

        def command(program: str, words: list[str], **_options: Any) -> SimpleNamespace:
            if bare_words(program, words)[:2] == ["container", "inspect"]:
                return SimpleNamespace(returncode=1, stdout="", stderr=stderr_of_inspect)
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        def local(run: run_minimal.MinimalRun) -> None:
            stack = module.Stack(module.Local(folder / "compose", folder / "secrets", "stack_postgres_project", run.registry), run.record, ["postgres"])
            stack.passwords = dict(LEARNED)
            module.STACKS.append(stack)
            entry = run.registry.add("container", f"stack_postgres_{run.token}-postgres-1")
            run.registry.created(entry)

        patches: list[Any] = [
            mock.patch.object(module, "ROOT", folder),
            mock.patch.object(run_record, "ROOT", folder),
            mock.patch.object(module, "run_local", local),
            mock.patch.object(module, "run_command", command),
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _size=4: RUN_HEX)),
            mock.patch.object(module, "recorded_state", lambda _root: ("no commit", "")),
            mock.patch.object(commit_guards, "recorded_state", lambda _root: ("no commit", "")),
        ]
        with contextlib.ExitStack() as stack, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            for patch in patches:
                stack.enter_context(patch)
            with mock.patch("sys.argv", ["stack_postgres", "local"]):
                code = int(module.main())
        (record_path,) = runs.glob("*/record.json")
        (log_path,) = runs.glob("*/log.txt")
        return code, json.loads(record_path.read_text()), log_path.read_text()

    def after_cleanup(self, record: dict[str, Any]) -> list[bool]:
        return [item["passed"] for item in record["observations"] if item["case"] == "no password outside its file after the cleanup"]

    def test_a_password_on_the_standard_error_of_a_cleanup_read_fails_the_run_and_stays_out_of_the_evidence(self) -> None:
        code, record, log = self.run_main(f"Error response from daemon: {LEARNED['postgres']}")
        self.assertEqual([False], self.after_cleanup(record))
        self.assertNotEqual(0, code)
        self.assertNotIn(LEARNED["postgres"], json.dumps(record) + log)

    def test_a_cleanup_whose_standard_error_holds_no_password_passes_that_observation(self) -> None:
        _, record, _ = self.run_main("Error response from daemon: No such container")
        self.assertEqual([True], self.after_cleanup(record))

    def test_the_adapter_keeps_the_standard_error_of_each_command_and_gives_the_same_answer_as_before(self) -> None:
        run_registry.LOCAL_DOCKER_ERRORS.clear()
        answer = SimpleNamespace(returncode=3, stdout="out", stderr="err")
        with mock.patch.object(proven_gate, "run_command", lambda *_a, **_o: answer):
            self.assertEqual((3, ""), run_registry.local_docker(5)(["ps"]), "a command that wrote to standard error is no answer")
        self.assertEqual(["err"], run_registry.LOCAL_DOCKER_ERRORS)


if __name__ == "__main__":
    unittest.main()

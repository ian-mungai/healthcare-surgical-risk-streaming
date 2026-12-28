"""No runner stops, restarts or recreates a deployed service that it did not make, and the catalog proof's restart of its own local Trino is proven.

The runners stay untracked, so each test skips when its runner is not on this machine. No Docker, SSH or host runs: each command is a stand-in. The fault
cases on the deployed Trino and the deployed Kafka broker are no case of a runner: they are cases of a separate procedure, ``tests/e2e/deployed_faults.py``,
which ``tests/slow/test_runner_deployed_faults.py`` holds to its confirmation, identity and restore rules. ``tests/slow/test_stream_group_runs.py`` holds the
streaming batch to its own rules and ``tests/fast/test_runner_minimal_runners.py`` the catalog proof.

Failure modes covered here:

- A restart of the local Trino that left another container passed as a restart.
- Round 17: the restart ran beside the gate, so its check passed on the runner's own exit.
- Round 18 (rule G2): the restart's check needs the gate's read of a later start of the same container, so the stand-in engine answers that read.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from tests.fast import inherited_workloads, proven_gate, run_minimal, run_registry
from tests.fast.engine_one_off import docker_words, reply
from tests.fast.runner_import import import_runner

FIRST = "ab" * 32
OTHER = "de" * 32


def engine_of_restarts() -> Any:
    """The engine of one restart: the container, of the run's project ``p-abcd0123`` and its Trino service, starts again later after it."""
    restarted = {"done": False}

    def docker(program: str, args: list[str], **_options: Any) -> SimpleNamespace:
        words, _ = docker_words(program, args)
        if words[:1] == ["restart"]:
            restarted["done"] = True
            return reply(0, words[-1] + "\n")
        if words[:1] == ["inspect"]:
            started = "2026-12-04T07:00:09Z" if restarted["done"] else "2026-12-04T07:00:00Z"
            labels = {proven_gate.PROJECT_LABEL: "p-abcd0123", proven_gate.SERVICE_LABEL: "trino"}
            return reply(0, json.dumps({"Id": words[-1], "StartedAt": started, "Running": True, "Labels": labels}) + "\n")
        raise AssertionError("an unexpected engine command")

    return docker


class LocalTrinoRestart(unittest.TestCase):
    """The catalog proof restarts only its own local Trino (``test_runner_minimal_runners``: no command of it changes a deployed service)."""

    def test_a_restart_that_leaves_another_container_fails(self) -> None:
        module = import_runner("catalog_proof")
        for after in (FIRST, OTHER):
            with self.subTest(after=after):
                held = iter([FIRST, after])
                folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="trino_restart_")))
                registry = run_registry.Registry(folder, "abcd0123")
                sources = (Path(str(module.__file__)),)
                record = run_minimal.MinimalRecord(feature="t", slug="catalog_proof", rerun="none", sources=sources, gated=module.GATED_CHECKS)
                record.bind(registry)
                stack = module.Stack(module.Local(folder, folder, "p-abcd0123"), record)
                stack.own_registry = registry
                proof = module.Proof.__new__(module.Proof)
                stack.inherited = inherited_workloads.Inherited("p2_spark_trino_0a1b2c3d", frozenset())
                proof.record, proof.stack, proof.registry = record, stack, registry
                proof.trino_rows, proof.trino_snapshot = lambda _: [[1, 1]], lambda _: 7
                with (
                    mock.patch.object(proven_gate, "run_command", engine_of_restarts()),
                    mock.patch.object(stack, "wait_healthy", return_value=1.0),
                    mock.patch.object(stack, "container", side_effect=lambda _service, held=held: next(held)),
                ):
                    proof.restart("tag")
                (found,) = record.observations
                self.assertEqual(after == FIRST, found.passed, found.observed)


if __name__ == "__main__":
    unittest.main()

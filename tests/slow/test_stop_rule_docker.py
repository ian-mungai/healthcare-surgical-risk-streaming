"""A stop signal ends a run of a runner that starts a Spark one-off the same way everywhere, and Docker's own read-back shows what the run left: nothing.

The runners of ``SLOT_RUNNERS`` run as a ``SlotRun``: their real slot cleanup reads the one Spark slot with Docker. Their cases moved here unchanged
from ``tests/fast/test_stop_rule.py``, with every assertion they had, because that cleanup runs against the engine of the machine and waits 60 seconds for
an engine that does not answer. As in the fast group, each case replaces the runner's ``run_local`` with the stop itself, so the run starts no container,
volume, network or slot one-off: these cases prove the stop handling, the interrupted record and an empty read-back on a real engine, not that a teardown
removes a real leftover. That removal is proven by the plants of ``tests/slow/test_docker_read_back.py`` and by each runner's and the slot teardown's own
tests. They run on the VM, against its real Docker. Each case ends with the read-back of
``tests/slow/docker_read_back.py``: after the run's stop and cleanup, Docker lists no container, volume, network or image that carries the run's label or the
label of a Compose project of its registry, or that holds a name of the registry, and the one Spark slot holds no container with the run's owner label. The
run's own record of its cleanup is not the judge. These runners are untracked, so on a checkout that does not hold them (the hosted run) each case skips
with the words of the fast group's cases ("the temporary runner is not on this machine"); the VM holds them and runs them.

Failure modes covered here:

- The case passes on a machine with no Docker engine, because the cleanup failed and the record still says interrupted. Closed: every case fails first with
  a named environment refusal (``require_engine``). Nothing here skips for Docker.
- The run's record says interrupted while its container, volume or network, or its container in the Spark slot, is still there. Closed: the read-back.
- A listing of the read-back fails, times out, is cut or is incomplete, and the case passes. Closed: each of these fails the case
  (``tests/slow/test_docker_read_back.py`` and ``tests/slow/test_docker_read_back_rules.py``).
- The run's registry or owner note is missing, cut or invalid, or a Compose-labelled resource of the registry stays, and the case passes. Closed: the
  read-back fails the case unless both are read whole and valid, and it lists by every label and name of the registry.
- A failure text shows a value of the engine, of the child's exit status or of the saved outcome. Closed: every failure text of the case is fixed.
"""

from __future__ import annotations

from tests.fast.stop_rule_children import DOCKER_CASES, RUNNER_BODY, ChildRuns, present
from tests.slow import docker_read_back

# What a child writes first: the owner label of its process in the Spark slot, which only the child knows (a random value made when it starts).
OWNER_NOTE = f"""
from tests.e2e.spark_launch import RUN_OWNER

(root / "{docker_read_back.OWNER_NOTE}").write_text(RUN_OWNER)
"""


class Children(ChildRuns):
    def setUp(self) -> None:
        docker_read_back.require_engine(docker_read_back.engine())

    def test_a_stop_during_the_steps_of_any_runner_is_cleaned_up_and_saved_as_interrupted(self) -> None:
        for name, kind in DOCKER_CASES:
            with self.subTest(runner=name, signal=kind):
                if not present(name):
                    self.skipTest("the temporary runner is not on this machine")
                root, done = self.child(OWNER_NOTE + RUNNER_BODY, name, STOP_KIND=kind)
                if done.returncode != 1:
                    self.fail("the runner did not end with exit status 1 after its stop")
                if self.saved(root) != ["blocked: interrupted"]:
                    self.fail("the saved record does not say interrupted")
                if (root / "went_on").exists():
                    self.fail("the runner went on after its stop")
                if docker_read_back.read_back_of(root):
                    self.fail("Docker lists what the run left after its stop and cleanup")

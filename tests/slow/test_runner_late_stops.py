"""A stop that arrives early in a run of the streaming runners: its record, its console and what it removes. A stop during the end of a run is the shared
minimal run's (``tests/fast/test_run_minimal.py``).

The runners stay untracked, so each test skips when the runner is not on this machine. Each case that sends a signal runs in a process of its own. No Docker,
Kafka or host runs: each command is a stand-in or a small shell command.

Failure modes covered here:

- A stop that arrived after a topic's creation had succeeded hid the exit of 0, so the cleanup never deleted the topic.
- A deletion of a topic that a stopped creation had never made counted as a topic left behind.
- A stop during a check that a runner made before its controlled run (the plan check, the checkout seal) ended it with no record.
- A stop during the download of a run of the replay or the host batch ended it with no record, or left a scratch folder.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from tests.e2e.run_record import ROOT
from tests.fast import run_registry
from tests.fast.runner_import import import_runner
from tests.fast.stop_support import Children

PRESENT = (ROOT / "tests" / "e2e" / "stream_host.py").is_file()
TOPIC = "replay_events_p8h_0123abcd_control"

HOST_BODY = """
from tests.fast.runner_import import import_runner

host = import_runner("stream_host")
run_record.ROOT = root
host.EVIDENCE_ROOT = root / "runs"
tempfile.tempdir = str(root / "temporary")
(root / "temporary").mkdir()


def fill(*_):
    (root / "folders").write_text(str(len(list((root / "temporary").iterdir()))))
    os.kill(os.getpid(), signal.SIGTERM)
    time.sleep(5)
    raise AssertionError("the stop did not cut the download short")


from tests.fast import run_registry

# The clean-start listing of the host's Docker is stood in: no case here reaches an engine.
with mock.patch.object(host, "fill_landed_cache", fill), mock.patch.object(run_registry, "names_unused", lambda *_: True):
    sys.exit(run_save.sealed_exit(lambda: host.main(["--landed-cache", str(root)]), final=True))
"""

TOPIC_BODY = """
from tests.fast.runner_import import import_runner

host = import_runner("stream_host")
from tests.fast import run_registry

topic = sys.argv[2]
stack = object.__new__(host.HostStack)
stack.token, stack.rows, stack.registry = "0123abcd", host.topic_rows(), run_registry.Registry(root, "0123abcd")
stack.existing_topics = lambda: set()


def command(*_):
    # The stop arrives while the creation runs, which ends with exit 0 and so makes the topic.
    return run_command("/bin/sh", ["-c", f"kill -TERM {os.getpid()}; sleep 1; : > {root}/made"], timeout=30)


stack.topic_command = command


def run():
    try:
        stack.create_topic(topic)
    except BaseException:
        (root / "stopped").write_text("yes")
    (root / "registered").write_text(" ".join(entry.name for entry in stack.registry.entries("topic") if stack.registry.owns(entry)))
    return 0


sys.exit(run_save.sealed_exit(run))
"""

PREFLIGHT_RUNNER_BODY = """
from tests.fast.runner_import import import_runner

name, where = sys.argv[2], sys.argv[3]
module = import_runner(name)
run_record.ROOT = root
# The folder of runs of each streaming runner is this test's own, never the checkout's.
for folder_name in ("EVIDENCE_ROOT", "EVIDENCE_RUNS"):
    if folder_name in vars(module):
        setattr(module, folder_name, root / "runs")
if name in ("stack_replay", "signal_profile", "silver_hypotension", "silver_signals", "silver_cases", "gold_dimensions"):
    module.ROOT = root


def stop(*_, **__):
    (root / "reached").write_text("yes")
    os.kill(os.getpid(), signal.SIGTERM)
    time.sleep(5)
    raise AssertionError("the stop did not cut the check short")


arguments = {
    "stream_host": [["--landed-cache", str(root)]],
    "stream_features": [[]],
    "stack_replay": [[]],
}.get(name, [])
with mock.patch.object(module, where, stop), mock.patch.object(sys, "argv", ["runner"]):
    sys.exit(run_save.sealed_exit(lambda: module.main(*arguments), final=True))
"""

REPLAY_BODY = """
from tests.fast.runner_import import import_runner

replay = import_runner("stack_replay")
run_record.ROOT = root
replay.ROOT = root
tempfile.tempdir = str(root / "temporary")
(root / "temporary").mkdir()


def fill(*_):
    (root / "folders").write_text(str(len(list((root / "temporary").iterdir()))))
    os.kill(os.getpid(), signal.SIGTERM)
    time.sleep(5)
    raise AssertionError("the stop did not cut the download short")


every = frozenset(range(1, 6389))
from tests.fast import run_registry

# The clean-start listing of Docker is stood in: no case here reaches an engine.
with mock.patch.object(replay, "recorded_state", lambda *_: ("a" * 40, "")), \
        mock.patch.object(run_registry, "names_unused", lambda *_: True), \
        mock.patch.object(replay, "fill_landed_cache", fill), mock.patch.object(run_data, "pinned_cases", lambda _: (every, every)):
    # As the runner was started on its own: nothing around its main holds the signals for it.
    sys.exit(replay.main([]))
"""

PRELUDE_OF_A_DOWNLOAD = "import tempfile\n"

# Each runner and a check that it makes before its steps: the controller runs it, so a stop in it is saved.
CHECKS_BEFORE_THE_STEPS = (
    ("stream_host", "rooms_plan_problems"),
    ("stream_features", "plan_problems"),
    ("stack_replay", "plan_problems"),
    ("gold_dimensions", "checkout_state"),
    ("silver_signals", "checkout_state"),
    ("silver_hypotension", "checkout_state"),
    ("signal_profile", "sealed_start"),
)


@unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
class StopsBeforeTheSteps(Children):
    def test_a_stop_in_the_check_before_the_steps_of_each_runner_is_one_blocked_record(self) -> None:
        for name, where in CHECKS_BEFORE_THE_STEPS:
            with self.subTest(runner=name):
                root, done = self.child(PREFLIGHT_RUNNER_BODY, name, where)
                self.assertTrue((root / "reached").is_file(), done.stderr[-2000:])
                found = (done.returncode, self.saved(root), "pass: record in" in done.stdout)
                self.assertEqual((1, ["blocked: interrupted"], False), found, done.stdout[-2000:] + done.stderr[-2000:])

    def test_a_stop_of_the_replay_runner_saves_one_blocked_record_and_removes_both_of_its_scratch_folders(self) -> None:
        root, done = self.child(PRELUDE_OF_A_DOWNLOAD + REPLAY_BODY)
        found = (done.returncode, self.saved(root), (root / "folders").read_text(), list((root / "temporary").iterdir()))
        self.assertEqual((1, ["blocked: interrupted"], "2", []), found, done.stdout[-2000:] + done.stderr[-2000:])

    def test_a_stop_of_the_host_runner_during_its_download_saves_one_blocked_record_and_removes_its_scratch_folder(self) -> None:
        root, done = self.child(PRELUDE_OF_A_DOWNLOAD + HOST_BODY)
        found = (done.returncode, self.saved(root), (root / "folders").read_text(), list((root / "temporary").iterdir()))
        self.assertEqual((1, ["blocked: interrupted"], "1", []), found, done.stdout[-2000:] + done.stderr[-2000:])


@unittest.skipUnless(PRESENT, "the temporary runners are not in this checkout")
class TopicsOfAStoppedRun(Children):
    def test_a_stop_that_hides_the_exit_of_a_creation_leaves_the_topic_registered_for_the_cleanup(self) -> None:
        root, done = self.child(TOPIC_BODY, TOPIC)
        found = ((root / "made").exists(), (root / "stopped").exists(), (root / "registered").read_text())
        self.assertEqual((True, True, TOPIC), found, done.stderr[-2000:])

    def test_a_failed_deletion_of_a_topic_that_the_broker_does_not_hold_leaves_nothing_behind(self) -> None:
        host = import_runner("stream_host")
        for listed, removed in ((set(), True), ({TOPIC}, False)):
            with self.subTest(listed=listed):
                registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stopped_topic_"))), "0123abcd")
                entry = registry.add("topic", TOPIC)
                registry.created(entry)
                with (
                    mock.patch.object(host, "broker_topics", lambda _registry, listed=listed: set(listed)),
                    mock.patch.object(host, "run_command", lambda *_a, **_k: SimpleNamespace(returncode=1, stdout="", stderr="")),
                ):
                    self.assertEqual(removed, host.host_cleaner(registry, None).remove(entry))


if __name__ == "__main__":
    unittest.main()

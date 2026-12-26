"""The end-to-end runners that start a Spark job name its service, profile, credential folder and memory limit through ``scripts/stack/job_workloads.py``.

The runners are not tracked (``tests/e2e/*`` is ignored but for four files), so each check skips when the runners are absent. The one ``spark`` service, the
``batch`` profile, ``SPARK_ACCESS_DIR`` and ``MEM_LIMIT_SPARK`` are gone: a runner that still names one would start no job, or start it under no identity. The
scan reads every runner for those names, and the launch helper of the runners (``tests/e2e/spark_launch.py``) is held to what the services and the launcher
do. The planted cases put each stale name into a clean text and expect the scan to name it.
"""

from __future__ import annotations

import ast
import contextlib
import io
import re
import tempfile
import threading
import types
import unittest
from collections.abc import Callable, Sequence
from pathlib import Path
from subprocess import CompletedProcess
from typing import Any
from unittest import mock

from scripts import cleanup_engine, process
from scripts.process import TimeoutExpired
from scripts.stack import spark_slot
from scripts.stack.job_workloads import JOB_WORKLOADS, SERVICE_WORKLOADS, SPARK_SERVICES
from scripts.stack.spark_slot import CLEANUP_ATTEMPTS, OWNER_LABEL, SLOT_NAME, UNPROVEN_LINE, SlotBusy, SlotError
from tests.fast import run_minimal, run_registry, slot_teardown
from tests.fast.compose_run import starts_no_dependency
from tests.fast.launch_stand_in import launched_in_launch
from tests.fast.runner_import import import_runner, present
from tests.fast.spark_engine import Box, Engine, finishes, separate_runs
from tests.fast.tool_reply import passed_deadline, timed_out_reply

ROOT = Path(__file__).resolve().parents[2]
RUNNERS = sorted((ROOT / "tests" / "e2e").glob("*.py")) + sorted((ROOT / "tests" / "e2e").glob("*/*.py"))
# A runner whose own Compose file (a stream stack, a replay stack) has its own ``batch`` service is not about the Spark services.
OWN_COMPOSE = frozenset({"stream_features.py", "stream_host.py", "runner_checks.py", "batch_features.py", "batch_oracle.py"})
STALE = {
    "the old access setting": re.compile(r"SPARK_ACCESS_DIR"),
    "the old memory limit": re.compile(r"MEM_LIMIT_SPARK(?!_)"),
    "the old service": re.compile(r"""["']spark["']"""),
    "the old profile": re.compile(r"""["']batch["']"""),
    "the old service file": re.compile(r"spark\.yml"),
    "the old workload role": re.compile(r"workload_spark"),
    "the old container filter": re.compile(r"com\.docker\.compose\.service=spark(?!_)"),
}
# The only line that names the ``spark`` folder as a string: a path, not a service.
PATHS = re.compile(r"""ROOT / ["']spark["']|ROOT / 'spark'|\{ROOT / 'spark'\}""")
# The pin file names the project's images, and the Spark image is still "spark" there: a call that reads that image's pin names no service.
IMAGE_NAMES = re.compile(r"""\b(?:pinned_reference|committed_reference)\("spark"\)""")
# The table checks keep their own removal after a timeout, which waits for a listing that shows each container gone (``tests.fast.owned_removal``), because
# their containers are not one-offs of a Spark service (test_owned_removal). Their launches still go through the shared path, and every other check holds for
# them.
OWN_REMOVAL = frozenset({"table_checks.py"})


def stale_names(text: str) -> list[str]:
    """Each stale name in ``text``, as ``what: line``, ignoring the ``spark`` folder as a path."""
    found = []
    for number, line in enumerate(text.splitlines(), start=1):
        if PATHS.search(line):
            continue
        line = IMAGE_NAMES.sub("", line)
        found += [f"{what}: line {number}" for what, pattern in STALE.items() if pattern.search(line)]
    return found


def repeated_filters(text: str) -> list[str]:
    """Each line of ``text`` that lists Spark containers with a repeated filter key: the old list ``SPARK_FILTERS``, or two values of the service label."""
    found = []
    for number, line in enumerate(text.splitlines(), start=1):
        if "SPARK_FILTERS" in line:
            found.append(f"SPARK_FILTERS: line {number}")
        if len(re.findall(r"label=com\.docker\.compose\.service=", line)) > 1:
            found.append(f"the service label twice in one request: line {number}")
    return found


@unittest.skipUnless(RUNNERS, "the untracked runners are not here")
class RunnerScanTest(unittest.TestCase):
    def test_no_runner_names_a_removed_service_profile_or_setting(self) -> None:
        found = {path.relative_to(ROOT).as_posix(): stale_names(path.read_text()) for path in RUNNERS if path.name not in OWN_COMPOSE}
        self.assertEqual({}, {name: hits for name, hits in found.items() if hits})

    def test_the_scan_names_each_stale_name_when_one_is_planted(self) -> None:
        planted = {
            "the old access setting": 'f"SPARK_ACCESS_DIR={access}"',
            "the old memory limit": 're.sub(r"MEM_LIMIT_SPARK=\\d+m", "x", text)',
            "the old service": 'words = ["docker", "compose", "run", "spark", "x"]',
            "the old profile": 'command = ["--profile", "batch", "run"]',
            "the old service file": 'path = compose / "services" / "spark.yml"',
            "the old workload role": '"workload_spark" in identity',
            "the old container filter": '"label=com.docker.compose.service=spark"',
        }
        for what, text in planted.items():
            with self.subTest(what=what):
                self.assertEqual([f"{what}: line 1"], stale_names(text))
        self.assertEqual([], stale_names('build = ["--file", str(ROOT / "spark" / "Dockerfile")]\nservice = "spark_silver"\nprofile = "batch_silver"'))


@unittest.skipUnless((ROOT / "tests" / "e2e" / "spark_launch.py").is_file(), "the untracked runner helper is not here")
class LaunchHelperTest(unittest.TestCase):
    def setUp(self) -> None:
        separate_runs(self)
        self.launch: Any = import_runner("spark_launch")

    def test_a_launch_keeps_the_python_entry_point_and_names_the_service_of_the_job_that_its_arguments_run(self) -> None:
        job = ["-m", "spark.jobs.silver_cases", "build", "--branch", "b"]
        self.assertEqual(["--entrypoint", "python", *self.launch.slot_words()], self.launch.launch_options(job, "gold_dimensions"))
        self.assertEqual(["spark_silver", *job], self.launch.launch_words(job, "gold_dimensions"))
        script = ["/data/stand_in.py", "build", "b"]
        self.assertEqual(["spark_gold", *script], self.launch.launch_words(script, "gold_dimensions"))

    def test_every_job_resolves_to_its_workloads_service_profile_and_credential_folder(self) -> None:
        for job, workload in JOB_WORKLOADS.items():
            if workload not in SERVICE_WORKLOADS:
                continue
            arguments = ["-m", f"spark.jobs.{job}", "x"]
            with self.subTest(job=job):
                self.assertEqual(f"spark_{workload}", self.launch.service_for(arguments, "catalog_proof"))
                self.assertEqual(f"batch_{workload}", self.launch.profile_for(arguments, "catalog_proof"))
                self.assertEqual([ROOT / "a" / workload], self.launch.access_folders(ROOT / "a", [job]))
                self.assertEqual([f"{workload.upper()}_ACCESS_DIR={ROOT / 'a' / workload}"], self.launch.access_settings(ROOT / "a", [job]))

    def test_a_conflict_that_the_stall_watch_recorded_blocks_the_launchs_own_cleanup(self) -> None:
        """The stall watch ends the launch's container while ``docker compose run`` still waits (``end_own_job``): its removal fails and the next listing
        names the container with another launch's owner. The launch then ends, and its own cleanup takes the same teardown: it sends nothing more, the other
        launch's container is left as it is and the launch fails with that container named in its ``SlotError``."""
        container = "a" * 64
        owners = iter(["", self.launch.RUN_OWNER, "2" * 32, self.launch.RUN_OWNER, ""])
        sent: list[str] = []
        command = ["docker", "compose", "run", "--no-deps", "stand-in"]

        def run(words: list[str], _seconds: float) -> tuple[int, str, str]:
            if words == command:
                self.launch.end_own_job(run, threading.Event())
                return 1, "", "stand-in launch stopped"
            sent.append(words[2])
            if words[2] == "ls":
                owner = next(owners, "")
                return 0, f"{container}|exited|{owner}\n" if owner else "", ""
            return int(sent.count("rm") == 1), "", ""

        with contextlib.redirect_stderr(io.StringIO()) as warned, self.assertRaisesRegex(SlotError, f"another launch's: container {container} was not removed"):
            self.launch.launch_in_slot(run, command, 40)
        self.assertEqual(["ls", "ls", "rm", "ls"], sent, "the slot check, then the watch's listing, its failed removal and the listing that saw the conflict")
        self.assertEqual(UNPROVEN_LINE, warned.getvalue(), "the stall watch's own fixed report, which raises nothing")

    LABEL = "com.docker.compose"

    def docker_ps(self, containers: list[tuple[str, str, dict[str, str]]], arguments: list[str]) -> str:
        """The output of ``docker ps`` over ``containers`` (ID, state, labels), with the label filters of Docker 29.9.3: the filters of one key are ANDed
        (``daemon/internal/filters/parse.go``, ``GetBoolOrDefault`` and ``Match`` over a list of values), so two values for one label key match no container."""
        self.assertEqual("ps", arguments[0])
        wanted = [arguments[position + 1].removeprefix("label=").split("=", 1) for position, word in enumerate(arguments) if word == "--filter"]
        every = "--all" in arguments
        lines = []
        for identifier, state, labels in containers:
            if (every or state == "running") and all(labels.get(key) == value for key, value in wanted):
                lines.append(f"{identifier} {labels.get(self.LABEL + '.service', '')}")
        return "\n".join(lines) + "\n" if lines else ""

    def stack(self, live: str) -> list[tuple[str, str, dict[str, str]]]:
        project = {f"{self.LABEL}.project": "stack_example"}
        return [
            ("c_nessie", "running", project | {f"{self.LABEL}.service": "nessie"}),
            ("c_live", "running", project | {f"{self.LABEL}.service": live}),
            ("c_old", "exited", project | {f"{self.LABEL}.service": "spark_gold"}),
            ("c_other", "running", {f"{self.LABEL}.project": "another", f"{self.LABEL}.service": live}),
        ]

    def test_one_live_container_of_each_spark_service_is_listed_with_the_filters_of_docker_29_9_3(self) -> None:
        """One live Silver container gave an empty list, so the stall check and the cleanup saw no Spark container: four values of one key are ANDed."""
        for service in SPARK_SERVICES:
            with self.subTest(service=service):
                listed = self.docker_ps(self.stack(service), self.launch.ps_arguments("stack_example", all_states=False))
                self.assertEqual(["c_live"], self.launch.spark_ids(listed))

    def test_the_cleanup_listing_keeps_a_stopped_spark_container_and_the_live_listing_does_not(self) -> None:
        containers = self.stack("spark_silver")
        self.assertEqual(["c_live"], self.launch.spark_ids(self.docker_ps(containers, self.launch.ps_arguments("stack_example", all_states=False))))
        self.assertEqual(["c_live", "c_old"], self.launch.spark_ids(self.docker_ps(containers, self.launch.ps_arguments("stack_example", all_states=True))))

    def test_the_listing_asks_once_by_project_with_no_service_filter_and_selects_the_spark_services_in_python(self) -> None:
        arguments = self.launch.ps_arguments("stack_example", all_states=True)
        filters = [arguments[position + 1] for position, word in enumerate(arguments) if word == "--filter"]
        self.assertEqual(["label=com.docker.compose.project=stack_example"], filters)
        self.assertEqual(["c_a", "c_b"], self.launch.spark_ids("c_a spark_bronze\nc_n nessie\nc_b spark_maintenance\n\nc_x\nc_y spark_bronze_extra\n"))
        self.assertEqual([], self.launch.spark_ids(""))

    def test_the_old_helper_list_is_gone(self) -> None:
        self.assertFalse(hasattr(self.launch, "SPARK_FILTERS"))


SLOT_OPTIONS = frozenset({"slot_words", "launch_options"})
SERVICE_NAMES = frozenset({"service_of", "service_for", "profile_of_job", "profile_for", "launch_words"})
# A removal of every container that a listing returned, in place of the one cleanup path that removes the launch's own container.
HAND_REMOVAL = re.compile(r"""docker\("rm", "-f", \*|def remove_timed_out""")


def called_name(node: ast.AST) -> str:
    return getattr(node.func, "id", getattr(node.func, "attr", "")) if isinstance(node, ast.Call) else ""


def problems_of(path: Path) -> list[str]:
    """``spark_launch_problems`` of a runner file; a runner of ``OWN_REMOVAL`` in the runner folder may keep its own removal of listed containers."""
    found = spark_launch_problems(path.read_text())
    if path.parent == ROOT / "tests" / "e2e" and path.name in OWN_REMOVAL:
        return [item for item in found if not item.startswith("a removal by hand: ")]
    return found


def service_word(word: ast.expr) -> bool:
    """Whether ``word`` is the service of the one-off: a call of a job helper that names it, also unpacked."""
    return called_name(word.value if isinstance(word, ast.Starred) else word) in SERVICE_NAMES


def option_words(words: Sequence[ast.expr]) -> list[str | None]:
    """The words after ``run`` as Compose reads them: a constant text is itself, the options that a slot helper gives are no word, any other is unknown."""
    return [
        word.value if isinstance(word, ast.Constant) and isinstance(word.value, str) else None
        for word in words
        if not (isinstance(word, ast.Starred) and called_name(word.value) in SLOT_OPTIONS)
    ]


def spark_launch_problems(text: str) -> list[str]:
    """What is wrong with the Spark one-offs of a runner: the words of a ``docker compose run`` (a list or a call that holds ``run`` and a name of the job
    helper or the slot's options) must take the slot, must not use ``--rm``, must start no dependency (``--no-deps``), and the function that holds them must
    start them through ``launch_in_slot``, the one launch and cleanup path. A removal of listed containers by hand is a second cleanup path."""
    tree = ast.parse(text)
    outers: list[ast.Module | ast.ClassDef] = [tree, *(node for node in tree.body if isinstance(node, ast.ClassDef))]
    functions = [node for outer in outers for node in outer.body if isinstance(node, ast.FunctionDef)]
    found = [f"a removal by hand: line {number}" for number, line in enumerate(text.splitlines(), start=1) if HAND_REMOVAL.search(line)]
    for function in functions:
        shared = any(called_name(node) == "launch_in_slot" for node in ast.walk(function))
        for node in ast.walk(function):
            if not isinstance(node, (ast.List, ast.Call)):
                continue
            words = node.elts if isinstance(node, ast.List) else node.args
            constants = {word.value for word in words if isinstance(word, ast.Constant)}
            if "run" not in constants:
                continue
            slot_at = next((index for index, word in enumerate(words) if isinstance(word, ast.Starred) and called_name(word.value) in SLOT_OPTIONS), None)
            if slot_at is None and not any(called_name(inner) in SERVICE_NAMES for word in words for inner in ast.walk(word)):
                continue
            # The service is the first word after ``run`` that is a call of the job helper; the slot options and ``--no-deps`` count only before it.
            run_at = next(index for index, word in enumerate(words) if isinstance(word, ast.Constant) and word.value == "run")
            service_at = next((index for index, word in enumerate(words) if index > run_at and service_word(word)), None)
            takes = slot_at is not None and (service_at is None or slot_at < service_at)
            wrong = [] if takes else ["no slot"]
            wrong += ["--rm"] if "--rm" in constants else []
            wrong += [] if starts_no_dependency(option_words(words[run_at + 1 :]), 0) else ["starts dependencies"]
            wrong += [] if shared else ["outside the shared path"]
            found += [f"{what}: line {node.lineno}" for what in wrong]
    return found


def recorder(sent: list[list[str]]) -> Callable[[list[str], float], tuple[int, str, str]]:
    """A client that keeps each command it is sent and answers each with exit 0 and no output."""

    def client(words: list[str], _seconds: float) -> tuple[int, str, str]:
        sent.append(words)
        return 0, "", ""

    return client


class RunTeardownTest(unittest.TestCase):
    """One teardown for the whole run (``spark_slot.run_teardown``): what the launch's cleanup or its stall watch learned stays in it until the final
    settlement and the read-back of the journal. Failure modes covered:

    - A stop of a cleanup command's own processes that was not confirmed is dropped when the launch ends: the launch returns success and the final
      settlement, a fresh teardown, is clean and proves the one-off.
    - A conflict that the stall watch recorded is dropped when the launch ends: the final settlement removes the container that another launch now holds,
      is clean and writes a proof.
    - The second cleanup of a run over SSH that ended with a host error opens a phase of its own: its failed listings are counted again from zero.
    - The read-back looks at the journal only: a stop that a later cleanup of the run did not confirm leaves it clean.
    - A container that an earlier launch's cleanup found proves a later launch whose owner check cannot be read.
    - The stall watch's read of the running containers answers after its launch is done, and the watch still stops the launch's container.
    - A stall watch whose launch is done cleans up inside a later launch's phase, or cleans up outside any phase; or it finds the launch running and sends
      its commands after the launch's own cleanup ended it.
    """

    def setUp(self) -> None:
        self.launch: Any = import_runner("spark_launch")
        # The Silver runners bind the launcher's owner when they are first imported, so they are imported before the test's own owner is set.
        self.silver = {name: import_runner(name) for name in ("silver_labels", "silver_cases") if present(name)}
        # Each test is a run of its own, with an owner of its own.
        self.enterContext(mock.patch.object(self.launch, "RUN_OWNER", spark_slot.new_owner()))
        folder = tempfile.TemporaryDirectory(prefix="run_teardown_")
        self.addCleanup(folder.cleanup)
        self.journal = run_registry.Journal(Path(folder.name), slot_teardown.JOURNAL_STEPS)
        self.slots = slot_teardown.SlotLaunches(self.launch.RUN_OWNER, lambda: self.journal)
        self.command = ["docker", "compose", "run", "--no-deps", "stand-in"]
        self.sent: list[str] = []

    def settle(self, client: Callable[[list[str], float], tuple[int, str, str]]) -> bool:
        def docker(words: list[str], seconds: float) -> tuple[int, str]:
            code, out, _ = client(["docker", *words], seconds)
            return code, out

        return slot_teardown.end_own_slot(docker, self.slots)

    def test_a_stop_of_a_cleanup_command_that_was_not_confirmed_fails_the_launch_and_the_final_settlement(self) -> None:
        container = "a" * 64
        present = False

        def client(words: list[str], _seconds: float) -> tuple[int, str, str]:
            nonlocal present
            if words == self.command:
                present = True
                return 0, "", ""
            self.sent.append(words[2])
            if words[2] == "ls":
                return 0, f"{container}|exited|{self.launch.RUN_OWNER}\n" if present else "", ""
            present = False
            raise process.ProcessGroupSurvived("a stand-in client whose stop was not confirmed")

        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SlotError):
            self.launch.launch_in_slot(self.slots.watched(client), self.command, 10, on_start=lambda: self.slots.sending(lambda: None))
        self.assertEqual(["ls", "ls", "rm", "ls"], self.sent, "the slot check, then the launch's cleanup")
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertFalse(self.settle(client))
        self.assertFalse(self.slots.proved())

    def test_a_conflict_that_the_stall_watch_recorded_fails_the_final_settlement_and_sends_nothing_more(self) -> None:
        container = "a" * 64
        owners = iter(["", self.launch.RUN_OWNER, "2" * 32, self.launch.RUN_OWNER, ""])

        def client(words: list[str], _seconds: float) -> tuple[int, str, str]:
            if words == self.command:
                self.launch.end_own_job(self.slots.watched(client), threading.Event())
                return 1, "", "stand-in launch stopped"
            self.sent.append(words[2])
            if words[2] == "ls":
                owner = next(owners, "")
                return 0, f"{container}|exited|{owner}\n" if owner else "", ""
            return int(self.sent.count("rm") == 1), "", ""

        with contextlib.redirect_stderr(io.StringIO()), contextlib.suppress(SlotError):
            self.launch.launch_in_slot(self.slots.watched(client), self.command, 10, on_start=lambda: self.slots.sending(lambda: None))
        launched = list(self.sent)
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertFalse(self.settle(client))
        self.assertEqual(["ls", "ls", "rm", "ls"], launched)
        self.assertEqual([], self.sent[len(launched) :], "the conflict blocks the settlement: nothing more is sent")
        self.assertFalse(self.slots.proved())
        self.assertNotIn(slot_teardown.PROVED_STEP, [step for step, _, _ in self.journal.read()])

    def test_the_second_cleanup_of_a_run_over_ssh_takes_the_failed_listings_that_the_launchs_own_cleanup_left(self) -> None:
        """The launch over SSH ends with 255 and a host error after its own cleanup needed three listings, two of them failed. The second cleanup is in
        the same phase: it has one failed listing left, not a fresh count."""
        replies = iter([0, 255, 255, 0])

        def client(words: list[str], _seconds: float) -> tuple[int, str, str]:
            if words == self.command:
                return 255, "", "HostError"
            self.sent.append(words[2])
            return next(replies, 255), "", ""

        with self.assertRaisesRegex(SlotError, "cannot be read"):
            self.launch.launch_in_slot(client, self.command, 10)
        self.assertEqual(["ls"] * (1 + 3 + 1), self.sent, "the slot check, the launch's cleanup, then the second cleanup's one listing that was left")

    def test_a_container_of_an_earlier_launch_proves_nothing_for_a_later_launch_whose_owner_check_cannot_be_read(self) -> None:
        """The run's second launch prints the engine's refusal of the slot's name, its owner check cannot be read and its cleanup finds no container: the
        container that the first launch's cleanup found and removed is not this launch's, so the check's error is raised."""
        container = "a" * 64
        refusal = (
            f'Error response from daemon: Conflict. The container name "/{SLOT_NAME}" is already in use by container "{container}". '
            "You have to remove (or rename) that container to be able to reuse that name."
        )
        launched, present, unreadable = 0, False, False

        def client(words: list[str], _seconds: float) -> tuple[int, str, str]:
            nonlocal launched, present, unreadable
            if words == self.command:
                launched += 1
                if launched == 2:
                    return 1, "", refusal
                present = True
                return 0, "", ""
            if words[2] == "rm":
                present = False
                return 0, "", ""
            if launched == 2 and not unreadable:
                unreadable = True
                return 8, "", ""
            return 0, f"{container}|exited|{self.launch.RUN_OWNER}\n" if present else "", ""

        self.assertEqual(0, self.launch.launch_in_slot(client, self.command, 10)[0])
        with self.assertRaisesRegex(SlotError, "cannot be read") as raised:
            self.launch.launch_in_slot(client, self.command, 10)
        self.assertNotIn(container, str(raised.exception), "the report names no container of an earlier launch")

    def test_the_report_of_a_launch_whose_listings_fail_names_no_container_of_an_earlier_launch(self) -> None:
        """The run's first launch ends clean; every listing of the second launch's cleanup fails: its report says that the slot cannot be read and names
        no container of the first launch."""
        container = "a" * 64
        launched, present = 0, False

        def client(words: list[str], _seconds: float) -> tuple[int, str, str]:
            nonlocal launched, present
            if words == self.command:
                launched += 1
                present = launched == 1
                return 0, "", ""
            if words[2] == "rm":
                present = False
                return 0, "", ""
            if launched == 2:
                return 8, "", ""
            return 0, f"{container}|exited|{self.launch.RUN_OWNER}\n" if present else "", ""

        self.assertEqual(0, self.launch.launch_in_slot(client, self.command, 10)[0])
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaisesRegex(SlotError, "cannot be read") as raised:
            self.launch.launch_in_slot(client, self.command, 10)
        self.assertNotIn(container, str(raised.exception))

    def test_a_stall_watch_whose_launch_is_done_sends_nothing_while_a_later_launch_runs(self) -> None:
        sent: list[list[str]] = []
        done = threading.Event()
        done.set()
        with spark_slot.run_teardown(self.launch.RUN_OWNER).phase():
            self.launch.end_own_job(recorder(sent), done)
        self.assertEqual([], sent)

    def test_a_stall_watch_sends_nothing_once_its_launchs_phase_ended(self) -> None:
        sent: list[list[str]] = []
        self.launch.end_own_job(recorder(sent), threading.Event())
        self.assertEqual([], sent)

    def test_the_launchs_own_cleanup_waits_for_a_stall_watch_that_found_the_launch_running(self) -> None:
        """The watch finds the launch's phase open and is held there until the launch could end: the launch's own cleanup waits for the watch's, so no
        command of the watch is sent after the launch ended."""
        job_running, watch_checked, launch_ended = threading.Event(), threading.Event(), threading.Event()
        watch_sends: list[bool] = []
        failures: list[BaseException] = []

        class Held(cleanup_engine.Teardown):
            """The run's teardown, whose phase count holds the watch's first read until the launch ends or half a second passes."""

            @property
            def phases(self) -> int:
                if threading.current_thread().name == "stall-watch" and not watch_checked.is_set():
                    watch_checked.set()
                    launch_ended.wait(0.5)
                return self.count_of_phases

            @phases.setter
            def phases(self, value: int) -> None:
                self.count_of_phases = value

        self.enterContext(mock.patch.dict(spark_slot.RUNS, {self.launch.RUN_OWNER: Held(spark_slot.CLEANUP_SECONDS)}))

        def client(words: list[str], _seconds: float) -> tuple[int, str, str]:
            if words == self.command:
                job_running.set()
                self.assertTrue(watch_checked.wait(5))
                return 0, "", ""
            if threading.current_thread().name == "stall-watch":
                watch_sends.append(launch_ended.is_set())
            return 0, "", ""

        def launch() -> None:
            try:
                self.launch.launch_in_slot(client, self.command, 10)
            except BaseException as error:
                failures.append(error)
            finally:
                launch_ended.set()

        def watch() -> None:
            try:
                self.assertTrue(job_running.wait(5))
                self.launch.end_own_job(client, threading.Event())
            except BaseException as error:
                failures.append(error)

        threads = [threading.Thread(target=launch, name="launch"), threading.Thread(target=watch, name="stall-watch")]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        self.assertEqual([], [thread.name for thread in threads if thread.is_alive()])
        self.assertEqual([], failures)
        self.assertTrue(watch_sends, "the watch found the launch running and cleaned up")
        self.assertNotIn(True, watch_sends, "a command of the watch was sent after its launch ended")

    def test_the_stall_watch_of_a_launch_that_is_done_sends_nothing(self) -> None:
        """The watch reads the running Spark containers while the launch ends; its read answers only after the launch is done: the watch sends nothing."""
        self.assertTrue(self.silver, "the Silver runners are on this machine")
        for name, runner in self.silver.items():
            entered, release, done, stalled = (threading.Event() for _ in range(4))
            sent: list[str] = []
            failures: list[BaseException] = []

            def running(entered: threading.Event = entered, release: threading.Event = release) -> list[str]:
                entered.set()
                self.assertTrue(release.wait(5))
                return ["a" * 64]

            def client(words: list[str], _seconds: float, sent: list[str] = sent) -> tuple[int, str, str]:
                sent.append(threading.current_thread().name)
                return 0, "", ""

            stack = types.SimpleNamespace(cpu_percentages=lambda: [], running_spark=running, run=client, slots=self.slots)

            def watch(
                runner: Any = runner,
                stack: Any = stack,
                done: threading.Event = done,
                stalled: threading.Event = stalled,
                failures: list[BaseException] = failures,
            ) -> None:
                try:
                    runner.Stack.watch(stack, done, stalled)
                except BaseException as error:
                    failures.append(error)

            worker = threading.Thread(target=watch, name="stall-watch")
            with (
                self.subTest(runner=name),
                mock.patch.object(runner, "StallWatch", return_value=types.SimpleNamespace(stalled=lambda: True)),
                mock.patch.object(runner, "POLL_SECONDS", 0),
            ):
                worker.start()
                try:
                    self.assertTrue(entered.wait(5))
                    self.assertEqual(0, self.launch.launch_in_slot(client, self.command, 10)[0])
                    done.set()
                finally:
                    release.set()
                    worker.join(5)
                self.assertFalse(worker.is_alive())
                self.assertEqual([], failures)
                self.assertNotIn("stall-watch", sent, "the watch sent a command after its launch was done")

    def test_a_stop_that_a_later_cleanup_of_the_run_did_not_confirm_fails_the_read_back_after_a_settlement_that_held(self) -> None:
        """A teardown step after the settlement (a runner's final cleanup of the slot) takes the run's teardown, and the stop of its listing's own processes
        is not confirmed: the journal holds the proof, but the read-back fails."""
        container = "a" * 64
        present = False
        survives = False

        def client(words: list[str], _seconds: float) -> tuple[int, str, str]:
            nonlocal present
            if words == self.command:
                launched_in_launch()
                present = True
                return 0, "", ""
            if survives:
                raise process.ProcessGroupSurvived("a stand-in client whose stop was not confirmed")
            if words[2] == "ls":
                return 0, f"{container}|exited|{self.launch.RUN_OWNER}\n" if present else "", ""
            present = False
            return 0, "", ""

        self.assertEqual(0, self.launch.launch_in_slot(self.slots.watched(client), self.command, 10, on_start=lambda: self.slots.sending(lambda: None))[0])
        self.assertTrue(self.settle(client))
        self.assertTrue(self.slots.proved())
        survives = True
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertIsNotNone(spark_slot.settle_owned(self.launch.docker_of(client), self.launch.RUN_OWNER))
        self.assertIn(slot_teardown.PROVED_STEP, [step for step, _, _ in self.journal.read()])
        self.assertFalse(self.slots.proved())


class FakeTarget:
    """The target of the catalog proof runner: its ``run`` answers like ``Local.run`` and ``Remote.run`` over the stand-in engine."""

    compose_directory = "/c"
    project = "p"
    secrets_directory = "/s"

    def __init__(self, engine: Engine, *, over_ssh: bool = False) -> None:
        self.engine = engine
        self.over_ssh = over_ssh

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 60) -> tuple[int, str, str]:
        try:
            reply = self.engine.docker(args[1:] if args[0] == "docker" else args, timeout)
        except TimeoutExpired as error:
            if not self.over_ssh:
                raise
            return timed_out_reply(error, 255)
        return reply.returncode, reply.stdout, reply.stderr


@unittest.skipUnless((ROOT / "tests" / "e2e" / "catalog_proof.py").is_file(), "the untracked catalog proof runner is not here")
class CatalogProofLaunchTest(unittest.TestCase):
    """The catalog proof starts its Spark job in the one slot: the same container name that ``spark_run`` and the table checks use."""

    def setUp(self) -> None:
        separate_runs(self)
        self.proof: Any = import_runner("catalog_proof")
        self.launch: Any = import_runner("spark_launch")
        self.engine = Engine()

    def stack(self, *, over_ssh: bool = False) -> Any:
        return self.proof.Stack(FakeTarget(self.engine, over_ssh=over_ssh), types.SimpleNamespace(commands=[]), [])

    def test_the_job_is_refused_while_a_container_holds_the_slots_name_in_any_state_and_that_container_is_left_alone(self) -> None:
        for state in ("running", "paused", "restarting", "exited"):
            engine = Engine()
            engine.hold(state=state)
            self.engine = engine
            with self.subTest(state=state), self.assertRaisesRegex(SlotBusy, SLOT_NAME):
                self.stack().job(["--branch", "b"])
            self.assertEqual([], engine.launches())
            self.assertEqual(1, len(engine.boxes))

    def test_the_job_container_has_the_slots_name_and_this_runs_owner_before_the_service(self) -> None:
        code, _, _, _ = self.stack().job(["--branch", "b"], {"JOB_DEADLINE_SECONDS": "3"})
        (launch,) = self.engine.launches()
        self.assertEqual(0, code)
        self.assertEqual(SLOT_NAME, launch[launch.index("--name") + 1])
        self.assertEqual(f"{OWNER_LABEL}={self.launch.RUN_OWNER}", launch[launch.index("--label") + 1])
        self.assertLess(launch.index("--label"), launch.index("spark_maintenance"))
        self.assertIn("--env", launch)

    def test_a_start_that_loses_the_name_to_another_launch_is_refused_and_that_container_is_left_alone(self) -> None:
        listed: list[bool] = []
        real = self.engine.docker

        def racing(arguments: Sequence[str], timeout: float) -> CompletedProcess[str]:
            reply = real(arguments, timeout)
            if list(arguments[:2]) == ["container", "ls"] and not listed:
                listed.append(True)
                self.engine.hold(owner="the_other_launch")
            return reply

        with mock.patch.object(self.engine, "docker", racing), self.assertRaisesRegex(SlotBusy, "taken by another launch"):
            self.stack().job(["--branch", "b"])
        self.assertEqual(["the_other_launch"], [box.labels[OWNER_LABEL] for box in self.engine.boxes.values()])

    def test_a_job_that_passes_its_deadline_has_its_own_container_stopped_and_removed_on_a_local_run_and_over_ssh(self) -> None:
        for over_ssh in (False, True):
            engine = Engine()
            # What the job wrote before the deadline is in its error output: the deadline is read from the status and never from that text.
            engine.on_start = lambda _engine, _box: (_ for _ in ()).throw(TimeoutExpired("docker", 5, stderr=b"synthetic partial\n"))
            self.engine = engine
            with self.subTest(over_ssh=over_ssh):
                if over_ssh:
                    code, _, err, _ = self.stack(over_ssh=True).job(["--branch", "b"])
                    self.assertEqual((255, "synthetic partial\n"), (code, err))
                    self.assertTrue(passed_deadline(code))
                else:
                    with self.assertRaises(TimeoutExpired):
                        self.stack().job(["--branch", "b"])
                self.assertEqual({}, engine.boxes)

    def test_a_second_cleanup_over_ssh_after_the_first_used_up_its_listings_sends_nothing_and_fails(self) -> None:
        """The launch over SSH ends with 255 and a host error, and every listing of its cleanup fails. The second cleanup of the SSH failure takes the
        teardown's one cleanup state, whose failed listings are used up: it sends no command, and the launch fails with a ``SlotError``."""
        engine = Engine(on_start=lambda _engine, _box: (_ for _ in ()).throw(TimeoutExpired("docker", 5)))
        sent: list[str] = []

        def flaky(
            arguments: Sequence[str], timeout: float, real: Callable[[Sequence[str], float], CompletedProcess[str]] = engine.docker
        ) -> CompletedProcess[str]:
            if engine.launches():
                sent.append(arguments[1] if arguments[0] == "container" else arguments[0])
                if list(arguments[:2]) == ["container", "ls"]:
                    return CompletedProcess(list(arguments), 255, "", "HostError")
            return real(arguments, timeout)

        self.engine = engine
        with (
            mock.patch.object(engine, "docker", flaky),
            contextlib.redirect_stderr(io.StringIO()) as error,
            self.assertRaisesRegex(SlotError, "cannot be read"),
        ):
            self.stack(over_ssh=True).job(["--branch", "b"])
        self.assertEqual((["ls"] * CLEANUP_ATTEMPTS, 1, 1), (sent, len(engine.launches()), len(engine.boxes)))
        self.assertEqual("", error.getvalue())

    def test_a_container_that_cannot_be_removed_after_the_deadline_is_a_slot_error(self) -> None:
        self.engine.on_start = lambda _engine, _box: (_ for _ in ()).throw(TimeoutExpired("docker", 5))
        self.engine.removal_fails = True
        with self.assertRaisesRegex(SlotError, "still there"):
            self.stack().job(["--branch", "b"])

    def test_the_job_of_a_failed_run_is_not_started_twice_and_its_result_is_returned(self) -> None:
        self.engine.on_start = finishes(3, "out", "err")
        self.assertEqual((3, "out", "err"), self.stack().job(["--branch", "b"])[:3])
        self.assertEqual(1, len(self.engine.launches()))


def interrupted(engine: Engine, box: Box) -> CompletedProcess[str]:
    raise KeyboardInterrupt


@unittest.skipUnless((ROOT / "tests" / "e2e" / "spark_launch.py").is_file(), "the untracked runners are not here")
class RunnerInterruptTest(unittest.TestCase):
    """An interrupt during a runner's Spark job stops and removes the runner's own container, or names the one that survives, and starts nothing again."""

    def setUp(self) -> None:
        separate_runs(self)

    def catalog_proof_on_the_host(self, engine: Engine) -> Callable[[], object]:
        proof: Any = import_runner("catalog_proof")
        stack = proof.Stack(FakeTarget(engine, over_ssh=True), types.SimpleNamespace())
        return lambda: stack.job(["--branch", "b"])

    def bronze_decode(self, engine: Engine) -> Callable[[], object]:
        module: Any = import_runner("bronze_decode")
        run = module.Run.__new__(module.Run)
        # What the job marks as able to be made is the ownership tests' to prove (``test_runner_minimal_runners``): these cases are about the slot.
        run.compose_dir, run.project, run.sending = Path("/c"), "p", lambda *_, **__: None
        self.enterContext(mock.patch.object(module, "run_command", engine.run_command))
        return lambda: run.job(["--branch", "b"])

    def retention(self, engine: Engine) -> Any:
        module: Any = import_runner("snapshot_retention")
        retention = module.Retention.__new__(module.Retention)
        # The catalog proof's stack, which holds no registry: its marks are the ownership tests' to prove (``test_runner_minimal_runners``).
        retention.stack = import_runner("catalog_proof").Stack(FakeTarget(engine), types.SimpleNamespace())
        retention.record = types.SimpleNamespace(commands=[])
        return retention

    def retention_script(self, engine: Engine) -> Callable[[], object]:
        retention = self.retention(engine)
        return lambda: retention.python_job("print()")

    def retention_maintenance(self, engine: Engine) -> Callable[[], object]:
        retention = self.retention(engine)
        return lambda: retention.maintenance("--dry-run")

    def joined_stack(self, engine: Engine) -> Callable[[], object]:
        module: Any = import_runner("stack_joined")
        run = module.Run.__new__(module.Run)
        run.docker_command, run.project, run.environment = ["docker", "compose"], "p-0a1b2c3d", {}
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="joined_proof_"))), "0a1b2c3d")
        minimal = types.SimpleNamespace(**{"registry": registry, "token": "0a1b2c3d"})
        run.record, run.run, run.ports = mock.Mock(), minimal, {"nessie": 1}
        run.compose_entries, run.cleaner = [], mock.Mock()
        # Each name of the proof's own volumes reads free: the inspect finds nothing, and the exact-name listing is whole, clean and empty.
        run.reader = lambda: lambda words: (1, "", "Error response from daemon: no such volume\n") if words[1:2] == ["inspect"] else (0, "", "")
        self.enterContext(mock.patch.object(module, "run_command", engine.run_command))
        nessie = mock.Mock()
        nessie.return_value.reference.return_value.hash = "1" * 64
        self.enterContext(mock.patch.object(module, "NessieClient", nessie))
        return lambda: module.spark_proof(run)

    def labels_stack(self, engine: Engine) -> Any:
        module: Any = import_runner("silver_labels")
        stack = module.Stack.__new__(module.Stack)
        stack.record = run_minimal.MinimalRecord(feature="test", slug="silver_labels", rerun="none", sources=(Path(module.__file__),))
        stack.stalled, stack.registry, stack.project = False, None, "p"
        stack.compose_directory = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="labels_stack_")))
        stack.watch = lambda done, stalled: None
        stack.run = lambda args, timeout=60, stdin=None: FakeTarget(engine).run(args, timeout=timeout)
        self.enterContext(mock.patch.object(module.Stack, "compose", new_callable=mock.PropertyMock, return_value=["docker", "compose"]))
        return stack

    def labels(self, engine: Engine) -> Callable[[], object]:
        stack = self.labels_stack(engine)
        return lambda: stack.job(["-m", "spark.jobs.silver_labels", "build"])

    def runners(self) -> list[Callable[[Engine], Callable[[], object]]]:
        return [self.catalog_proof_on_the_host, self.bronze_decode, self.retention_script, self.retention_maintenance, self.joined_stack, self.labels]

    def test_an_interrupt_removes_the_runners_own_container_and_no_other_job_starts(self) -> None:
        for runner in self.runners():
            engine = Engine(on_start=interrupted)
            start = runner(engine)
            with self.subTest(runner=runner.__name__):
                with self.assertRaises(KeyboardInterrupt):
                    start()
                self.assertEqual({}, engine.boxes)
                self.assertEqual(1, len(engine.launches()))

    def test_an_interrupt_whose_removal_fails_says_that_the_container_may_be_there_in_fixed_text(self) -> None:
        for runner in self.runners():
            engine = Engine(on_start=interrupted, removal_fails=True)
            start = runner(engine)
            with self.subTest(runner=runner.__name__):
                with contextlib.redirect_stderr(io.StringIO()) as error, self.assertRaises(KeyboardInterrupt):
                    start()
                self.assertEqual(UNPROVEN_LINE, error.getvalue())
                self.assertEqual(1, len(engine.launches()))

    def test_a_finished_job_of_each_runner_leaves_no_container(self) -> None:
        for runner in self.runners():
            engine = Engine(on_start=finishes(3, "", "failed\n"))
            start = runner(engine)
            with self.subTest(runner=runner.__name__):
                with contextlib.suppress(Exception):
                    start()
                self.assertEqual(({}, 1), (engine.boxes, len(engine.launches())))

    def test_a_stalled_step_whose_container_survives_is_not_undone_or_tried_again(self) -> None:
        """The launch ends after a stall, and the removal fails: the launch fails with its container named, the step is not undone while that container may
        still run, and nothing starts again."""
        for name in ("silver_labels", "silver_cases"):
            engine = Engine(on_start=finishes(137), removal_fails=True)
            module: Any = import_runner(name)
            stack = module.Stack.__new__(module.Stack)
            stack.record, stack.log, stack.stalls, stack.project = types.SimpleNamespace(commands=[]), [], [], "p"
            stack.stalled, stack.registry = False, None
            if name == "silver_cases":
                stack.slots = slot_teardown.SlotLaunches(import_runner("spark_launch").RUN_OWNER)
            stack.compose_directory = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stalled_stack_")))
            stack.watch = lambda done, stalled: stalled.set()
            stack.run = lambda args, timeout=60, stdin=None, engine=engine: FakeTarget(engine).run(args, timeout=timeout)
            reset: list[bool] = []
            with (
                self.subTest(name=name),
                mock.patch.object(module.Stack, "compose", new_callable=mock.PropertyMock, return_value=["docker", "compose"]),
                contextlib.redirect_stderr(io.StringIO()),
                self.assertRaisesRegex(SlotError, f"{1:064x} \\(exited\\)"),
            ):
                # Both Silver runners are of the minimal form: a stalled step runs again on a new branch (``retry``).
                stack.job(["-m", f"spark.jobs.{name}", "build"], retry=lambda reset=reset: reset.append(True))
            self.assertEqual((1, []), (len(engine.launches()), reset))

    def test_a_labels_step_that_passes_its_limit_is_not_tried_again_while_its_own_container_survives(self) -> None:
        def killed(engine: Engine, box: Box) -> CompletedProcess[str]:
            raise TimeoutExpired("docker", 5)

        engine = Engine(on_start=killed, removal_fails=True)
        reset: list[bool] = []
        stack = self.labels_stack(engine)
        with self.assertRaisesRegex(SlotError, f"container {1:064x} \\(exited\\)"):
            stack.job(["-m", "spark.jobs.silver_labels", "build"], retry=lambda: reset.append(True))
        self.assertEqual((1, []), (len(engine.launches()), reset))

    def test_a_labels_step_that_passes_its_limit_is_tried_again_only_after_its_container_is_gone(self) -> None:
        held: list[int] = []

        def killed(engine: Engine, box: Box) -> CompletedProcess[str]:
            held.append(len(engine.named()))
            raise TimeoutExpired("docker", 5)

        engine = Engine(on_start=killed)
        stack = self.labels_stack(engine)
        with self.assertRaisesRegex(RuntimeError, "stalled"):
            stack.job(["-m", "spark.jobs.silver_labels", "build"])
        self.assertEqual(({}, {1}), (engine.boxes, set(held)))
        self.assertEqual(len(held), len(engine.launches()))


@unittest.skipUnless(RUNNERS, "the untracked runners are not here")
class RunnerSlotScanTest(unittest.TestCase):
    """A runner that starts a one-off of a Spark service takes the slot and goes through the one launch and cleanup path."""

    def test_every_runner_starts_its_spark_one_offs_through_the_shared_path(self) -> None:
        found = {path.relative_to(ROOT).as_posix(): problems_of(path) for path in RUNNERS if path.name != "spark_launch.py"}
        self.assertEqual({}, {name: hits for name, hits in found.items() if hits})

    def test_only_the_named_runners_may_remove_listed_containers_by_hand_and_every_other_check_still_holds_for_them(self) -> None:
        self.assertEqual({"table_checks.py"}, OWN_REMOVAL)
        planted = (
            "def remove_timed_out(self):\n"
            '    self.docker("rm", "-f", *self.spark_containers())\n'
            "def job(self):\n"
            '    command = ["--profile", profile_of_job(job), "run", "--rm", "--no-deps", service_of(job)]\n'
        )
        by_hand = ["a removal by hand: line 1", "a removal by hand: line 2"]
        wrong = ["no slot: line 4", "--rm: line 4", "outside the shared path: line 4"]
        self.assertEqual([*by_hand, *wrong], spark_launch_problems(planted))
        with tempfile.TemporaryDirectory() as scratch:
            for folder, name, expected in (
                (ROOT / "tests" / "e2e", "table_checks.py", wrong),
                (ROOT / "tests" / "e2e", "silver_signals.py", [*by_hand, *wrong]),
                (ROOT / "tests" / "e2e", "silver_cases.py", [*by_hand, *wrong]),
                (ROOT / "tests" / "e2e", "gold_dimensions.py", [*by_hand, *wrong]),
                (ROOT / "tests" / "e2e" / "stream_stack", "table_checks.py", [*by_hand, *wrong]),
                (Path(scratch), "table_checks.py", [*by_hand, *wrong]),
            ):
                path: Any = types.SimpleNamespace(read_text=lambda: planted, parent=folder, name=name)
                with self.subTest(folder=folder.name, name=name):
                    self.assertEqual(expected, problems_of(path))

    def test_an_image_pin_call_names_no_service_and_a_service_named_beside_it_is_still_found(self) -> None:
        self.assertEqual([], stale_names('pinned = committed_reference("spark")\nother = pinned_reference("spark")'))
        self.assertEqual(["the old service: line 1"], stale_names('document["services"]["spark"]["image"] == committed_reference("spark")'))

    def test_the_scan_names_each_planted_way_around_the_shared_path(self) -> None:
        good = (
            "def job(self):\n"
            '    command = ["--profile", profile_of_job(job), "run", "--no-deps", *slot_words(), service_of(job)]\n'
            "    return launch_in_slot(self.run, command, 9)\n"
        )
        self.assertEqual([], spark_launch_problems(good))
        planted = {
            "no slot: line 2": good.replace("*slot_words(), ", ""),
            "--rm: line 2": good.replace('"run", ', '"run", "--rm", '),
            "starts dependencies: line 2": good.replace('"--no-deps", ', ""),
            "starts dependencies: line 2 (the option after the service)": good.replace('"--no-deps", ', "").replace(
                "service_of(job)]", 'service_of(job), "--no-deps"]'
            ),
            "no slot: line 2 (the options after the service)": good.replace("*slot_words(), service_of(job)", "service_of(job), *slot_words()"),
            "outside the shared path: line 2": good.replace("launch_in_slot(self.run, command, 9)", "self.run(command, 9)"),
            "a removal by hand: line 3": good.replace("    return", '    self.docker("rm", "-f", *self.spark_containers())\n    return').replace(
                "    command", "    command", 1
            ),
        }
        for expected, text in planted.items():
            with self.subTest(expected=expected):
                self.assertEqual([expected.split(" (")[0]], spark_launch_problems(text))


@unittest.skipUnless(RUNNERS, "the untracked runners are not here")
class RunnerListingScanTest(unittest.TestCase):
    """A runner lists its Spark containers through the helper. A list of several values for one label filter key is ANDed by Docker, so it lists nothing."""

    def test_no_runner_uses_the_filters_that_listed_nothing(self) -> None:
        found = {path.relative_to(ROOT).as_posix(): repeated_filters(path.read_text()) for path in RUNNERS}
        self.assertEqual({}, {name: hits for name, hits in found.items() if hits})

    def test_the_scan_names_a_planted_repeat_and_a_planted_use_of_the_old_list(self) -> None:
        self.assertEqual(["SPARK_FILTERS: line 1"], repeated_filters("*SPARK_FILTERS,"))
        planted = '"--filter", "label=com.docker.compose.service=spark_silver", "--filter", "label=com.docker.compose.service=spark_gold",'
        self.assertEqual(["the service label twice in one request: line 1"], repeated_filters(planted))
        self.assertEqual([], repeated_filters('"--filter", "label=com.docker.compose.project=p", "--filter", f"label=com.docker.compose.service={service}",'))


if __name__ == "__main__":
    unittest.main()

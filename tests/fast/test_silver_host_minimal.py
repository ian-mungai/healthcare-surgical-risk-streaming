"""The host mode of the Silver runners of the minimal form refuses a wrong setting before any work, takes its limits from the stated figures, stops a run past
its deadline, names a given image by its verified ID or digest and registers each resource before it makes it.

The runners stay untracked, so each test skips when they are not on this machine. No test starts Docker: every call that would reach the daemon is replaced by
a stand-in that fails the test when it is called.

Failure modes covered here:

- A host flag written as ``true`` or `` 1`` ran the local mode (local defaults, local limits, emulation text) on the host without a word.
- A host run with no landed folder, a relative folder or a bad ``SPARK_IMAGE`` started anyway, or its refusal repeated the value that was given.
- The host's limits were not the stated figures: the job's own deadline was not passed to the container, or the local limits stayed on the host.
- A run that had passed its deadline started one more job (so the run had no ceiling), or the check stopped a local run that has no deadline.
- A given image was taken by its tag, which can name another build than the tested one, its immutable ID was not checked, or the run made a tag of it.
- A Compose that refused the image's bare ID or digest was followed by a tag or by the cases.
- The host preflight passed a daemon without the memory, a host that gave no free-memory figure, or a host that has the memory free but not the reserve of
  ``compose/limits.yml``; the memory was read once, before a long build, and not again before the services started.
- The caller's environment reached Compose or Docker: an exported ``WAREHOUSE_LOCATION``, ``NESSIE_URI`` or ``COMPOSE_*`` setting beat the run's env files and
  Spark wrote to the deployed catalog or warehouse.
- A one-off container or a volume of the setup had no project label or was made before the registry held it, so the cleanup could not find it.
- A build, a job, a health wait or a Docker command got its full limit with only seconds of the run left, so the run went past its deadline; the cleanup had no
  budget of its own; a job's own deadline was longer than its cap, so the runner stopped a job that was still inside its own deadline.
- A call to Nessie and the launch of a job took the rest of the run before the steps that come first, so a step could start with a cap longer than the rest of
  the run.
- A step that passed its limit was followed by the next step while its container still held the Spark slot.
- A given image with the recorded ID was taken as the tested build though the Python files in it were not the files of the reviewed commit; the record held
  the ID or a file name.
- A host run asked Git for the commit's files (``git ls-tree``, ``git show``), which exits 128 in a checkout with no history, so its image check failed on every
  run; or it read the files from the source manifest without checking each one against its digest; or a run that is not on the host stopped asking Git.
- The memory was read before the password file and the warehouse volume were made, so their seconds were not between the reading and the first service.
- A fast test bound a real loopback port, or the scratch folder stayed after a setup that failed before the first service.
"""

from __future__ import annotations

import ast
import contextlib
import hashlib
import io
import json
import os
import re
import shutil
import sys
import tempfile
import time
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

import yaml

from scripts.process import TimeoutExpired, run_command
from scripts.sample.candidates import CANDIDATES_FILE, read_candidates
from scripts.stack.limits import load_limits
from scripts.stack.spark_slot import SLOT_NAME
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import host_mode, run_data, run_minimal, run_registry
from tests.fast.host_mode import HOST_LIMITS, LOCAL_LIMITS
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import ABSENT, present, safe_execute
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_run_registry import Engine, SlotEngine, made_by
from tests.fast.test_runner_gold_sealed import runner

E2E = Path(__file__).resolve().parents[1] / "e2e"
FLAGS = {"silver_signals": "SILVER_SIGNALS_HOST", "silver_hypotension": "SILVER_HYPOTENSION_HOST"}
RUN_HEX = "0a1b2c3d"
GIB = 1024**3
SETTING_NAMES = ("LANDED_CACHE", "SIGNAL_CASE_CACHE", "SPARK_IMAGE", "SPARK_IMAGE_ID", *FLAGS.values())
IMAGE_ID = "sha256:" + "ab" * 32
OTHER_ID = "sha256:" + "cd" * 32
STAND_IN_DIGEST = "ianmungai/healthcare_surgical_risk_streaming@sha256:" + "ef" * 32
SHA_X, SHA_Y, SHA_Z = "a1" * 20, "b2" * 20, "c3" * 20
# What ``git ls-tree -r HEAD`` says of the reviewed commit, and what the image's own listing says of the Python files under /opt/jobs.
TREE = (
    f"100644 blob {SHA_X}\tspark/jobs/x.py\n100644 blob {SHA_Y}\tspark/silver/y.py\n100644 blob {SHA_Z}\tscripts/stack/nessie.py\n"
    f"100644 blob {'d4' * 20}\tspark/Dockerfile\n100644 blob {'e5' * 20}\tREADME.md\n"
)
IMAGE_FILES = f"{SHA_X} spark/jobs/x.py\n{SHA_Y} spark/silver/y.py\n{SHA_Z} scripts/stack/nessie.py\n"
# The Dockerfile of the same commit: what the image must hold under /opt/jobs is what its COPY instructions put there.
DOCKERFILE = "COPY spark /opt/jobs/spark\nCOPY scripts/stack/nessie.py /opt/jobs/scripts/stack/nessie.py\n"
# Its Docker ignore file: what the build leaves out of the context before ``COPY`` reads it.
DOCKERIGNORE = "*\n!spark\n!scripts/stack/nessie.py\n"


def blob_of(data: bytes) -> str:
    """The Git blob ID of the content (``git hash-object``)."""
    return hashlib.sha1(b"blob %d\0" % len(data) + data, usedforsecurity=False).hexdigest()


# A host checkout has no Git history: its files and the source manifest that lists them stand in for ``git ls-tree`` and ``git show``.
CHECKOUT_FILES = {
    "spark/Dockerfile": DOCKERFILE.encode(),
    "spark/Dockerfile.dockerignore": DOCKERIGNORE.encode(),
    "spark/jobs/x.py": b"x = 1\n",
    "spark/silver/y.py": b"y = 2\n",
    "scripts/stack/nessie.py": b"z = 3\n",
    "README.md": b"readme\n",
}
CHECKOUT_IMAGE_FILES = "".join(f"{blob_of(CHECKOUT_FILES[path])} {path}\n" for path in ("scripts/stack/nessie.py", "spark/jobs/x.py", "spark/silver/y.py"))

# Settings of the deployed stack and of Compose that a caller may have exported. None of them may reach a call of the run.
BOUND = {"WAREHOUSE_LOCATION", "NESSIE_URI", "AWS_REGION", "POSTGRES_HOST_PORT", "MEM_LIMIT_SPARK_SILVER"}
DEPLOYED = {
    "WAREHOUSE_LOCATION": "s3://deployed/warehouse",
    "NESSIE_URI": "http://deployed:19120/api/v2",
    "AWS_REGION": "eu-west-1",
    "AWS_ACCESS_KEY_ID": "deployed-key",
    "COMPOSE_PROJECT_NAME": "deployed",
    "COMPOSE_FILE": "/deployed/compose.yml",
    "COMPOSE_PROFILES": "all",
    "MEM_LIMIT_SPARK_SILVER": "1m",
    "SPARK_IMAGE": "deployed:1",
    "POSTGRES_HOST_PORT": "5432",
    "DOCKER_DEFAULT_PLATFORM": "linux/arm64",
}


def clean_environment(**given: str) -> dict[str, str]:
    """The environment of a test: no setting of the runners except the ones given."""
    return {**{name: value for name, value in os.environ.items() if name not in SETTING_NAMES}, **given}


def load_copy(name: str, **given: str) -> ModuleType:
    """A private copy of the runner, read with the given settings (the module reads its flag when it is imported)."""
    runner(name)
    with mock.patch.dict(os.environ, clean_environment(**given), clear=True), mock.patch.dict(sys.modules):
        return safe_execute(E2E / f"{name}.py", f"host_copy_{name}")


def observed(record: run_minimal.MinimalRecord, case: str) -> str:
    """The text of the observation of one case of the record."""
    (item,) = [item for item in record.observations if item.case == case]
    return item.observed


def forbidden(*_: object, **__: object) -> None:
    raise AssertionError("a call that reaches the Docker daemon or a process was made")


# A program that writes to both streams and exits 3, as a job does that logs a value of its input.
LOUD_PROGRAM = "import sys; print('a value'); print('a value', file=sys.stderr); sys.exit(3)"
NO_LOG = {"driver": "none"}


def entry_run(command: list[str]) -> tuple[str, list[str], tuple[int, str, str]]:
    """The entrypoint of a Compose one-off, the words that its shell gives the job, and what leaves that shell when the job is ``LOUD_PROGRAM``: the shell
    words run here, with this interpreter first on the path."""
    entry = command[command.index("--entrypoint") + 1]
    shell = command.index("-c", command.index("--entrypoint"))
    path = os.pathsep.join([str(Path(sys.executable).parent), os.environ["PATH"]])
    done = run_command(entry, ["-c", command[shell + 1], command[shell + 2], "-c", LOUD_PROGRAM], timeout=30, env={"PATH": path})
    return entry, command[shell + 3 :], (done.returncode, done.stdout, done.stderr)


def spark_logging(command: list[str]) -> object:
    """The log setting of the Spark service that a Compose one-off starts, as the run's Compose copy declares it when the command is sent."""
    services = Path(command[command.index("--project-directory") + 1]) / "services"
    name = next(word for word in command[command.index("run") + 1 :] if word.startswith("spark_") and (services / f"{word}.yml").is_file())
    return yaml.safe_load((services / f"{name}.yml").read_text())["services"][name].get("logging")


def no_log_driver(command: list[str]) -> bool:
    return any(command[at : at + 2] == ["--log-driver", "none"] for at in range(len(command)))


def name_read(args: list[str]) -> bool:
    """Whether a Docker call is the read of a one-off's exact name: the inspect of its labels, or the listing of exactly that name."""
    inspect = args[:4] == ["container", "inspect", "--format", run_registry.LABEL_FORMAT["container"]]
    return inspect or (args[:2] == ["ps", "--all"] and any(word.startswith("name=^/") for word in args))


class Calls:
    """The processes that a runner started: each one as its program, its arguments and the keyword arguments of the call. ``answer`` gives the standard output
    of a call (by its arguments) and ``code`` its exit code; a call whose answer is an exception is raised."""

    def __init__(self, answer: Any = None, code: Any = None) -> None:
        self.items: list[tuple[str, list[str], dict[str, Any]]] = []
        self.answer = answer or (lambda _: "")
        self.code = code or (lambda _: 0)

    def run_command(self, program: str, args: Any, **given: Any) -> Any:
        if name_read(list(args)):
            # The read of a one-off's name before its launch (``admitted_launch.launched_one_off``), which is not kept: no resource of that name is there.
            return mock.Mock(returncode=1 if args[0] == "container" else 0, stdout="", stderr="")
        self.items.append((program, list(args), given))
        reply = self.replied(list(args))
        return mock.Mock(returncode=self.code(list(args)), stdout=reply, stderr="")

    def run_discarding_output(self, program: str, args: Any, **given: Any) -> int:
        self.items.append((program, list(args), given))
        self.replied(list(args))
        return int(self.code(list(args)))

    def replied(self, args: list[str]) -> Any:
        """The answer of the call, after its process started unless the answer says that it never did (a ``FileNotFoundError``)."""
        reply = self.answer(args)
        if not isinstance(reply, FileNotFoundError):
            launched()
        if isinstance(reply, BaseException):
            raise reply
        return reply

    def jobs(self) -> list[tuple[str, list[str], dict[str, Any]]]:
        """The calls that start a job's one-off. The other calls of a job are the reads of the one Spark slot before and after it."""
        return [item for item in self.items if "--entrypoint" in item[1]]

    def words(self) -> list[str]:
        return [" ".join(args) for _, args, _ in self.items]

    def patches(self, module: ModuleType) -> contextlib.ExitStack:
        stack = contextlib.ExitStack()
        stack.enter_context(mock.patch.object(module, "run_command", self.run_command))
        stack.enter_context(mock.patch.object(module, "run_discarding_output", self.run_discarding_output))
        return stack


@contextlib.contextmanager
def refused(module: ModuleType, **given: str) -> Iterator[io.StringIO]:
    """Run ``main`` with the given settings, with every process call replaced by a stand-in that fails the test, and give the standard error text."""
    errors = io.StringIO()
    with (
        mock.patch.dict(os.environ, clean_environment(**given), clear=True),
        mock.patch.object(module, "run_command", forbidden),
        mock.patch.object(module, "checkout_state", forbidden),
        contextlib.redirect_stderr(errors),
    ):
        yield errors


class HostMinimalCase(unittest.TestCase):
    NAME = ""

    def module(self, **given: str) -> ModuleType:
        """A private copy of the runner. A host copy reads the pin file of its checkout through ``pinned_reference``, which here names a stand-in digest (the
        tests of the pin file's own use give their own)."""
        loaded = load_copy(self.NAME, **given)
        vars(loaded)["pinned_reference"] = lambda _name: STAND_IN_DIGEST
        return loaded

    def source(self) -> str:
        """The runner's own text, read without running it. A test that reads it is skipped when the runner is not on this machine."""
        if not present(self.NAME):
            raise unittest.SkipTest(ABSENT)
        return (E2E / f"{self.NAME}.py").read_text()

    @property
    def flag(self) -> str:
        return FLAGS[self.NAME]

    def test_a_flag_that_is_not_exactly_one_is_refused_and_never_runs_the_local_mode(self) -> None:
        for value in ("true", "yes", " 1", "1 ", "01", "on"):
            with self.subTest(value=value):
                module = self.module(**{self.flag: value})
                with refused(module, **{self.flag: value}) as errors:
                    self.assertEqual(2, module.main())
                self.assertEqual(module.SETTING_REFUSED, errors.getvalue())

    def test_a_host_run_without_a_landed_folder_is_refused_with_no_default_path(self) -> None:
        module = self.module(**{self.flag: "1"})
        self.assertTrue(module.HOST)
        with refused(module, **{self.flag: "1"}) as errors:
            self.assertEqual(2, module.main())
        self.assertEqual(module.SETTING_REFUSED, errors.getvalue())

    def test_a_relative_folder_is_refused_and_the_text_never_holds_the_value(self) -> None:
        module = self.module(**{self.flag: "1"})
        with refused(module, **{self.flag: "1"}, LANDED_CACHE="relative/private_name") as errors:
            self.assertEqual(2, module.main())
        self.assertEqual(module.SETTING_REFUSED, errors.getvalue())
        self.assertNotIn("private", errors.getvalue())
        with refused(module, **{self.flag: "1"}, LANDED_CACHE="/cache", SIGNAL_CASE_CACHE="private_name") as errors:
            self.assertEqual(2, module.main())
        self.assertEqual(module.SETTING_REFUSED, errors.getvalue())
        self.assertNotIn("private", errors.getvalue())

    def given_image(self) -> dict[str, str]:
        return {"SPARK_IMAGE": "surgical-risk-spark:4.1.4", "SPARK_IMAGE_ID": IMAGE_ID}

    def test_an_image_that_docker_could_read_as_an_option_is_refused_and_the_text_never_holds_the_value(self) -> None:
        module = self.module(**{self.flag: "1"})
        for value in ("--private-option", "no tag", "image:"):
            with (
                self.subTest(value=value),
                refused(module, **{self.flag: "1"}, LANDED_CACHE="/cache", SPARK_IMAGE=value, SPARK_IMAGE_ID=IMAGE_ID) as errors,
            ):
                self.assertEqual(2, module.main())
            self.assertEqual(module.SETTING_REFUSED, errors.getvalue())

    def test_a_given_image_without_the_id_that_the_deploy_recorded_is_refused_before_any_work(self) -> None:
        module = self.module(**{self.flag: "1"})
        with refused(module, **{self.flag: "1"}, LANDED_CACHE="/cache", SPARK_IMAGE="surgical-risk-spark:4.1.4") as errors:
            self.assertEqual(2, module.main())
        self.assertEqual(module.SETTING_REFUSED, errors.getvalue())
        with refused(module, **{self.flag: "1"}, LANDED_CACHE="/cache", **{**self.given_image(), "SPARK_IMAGE_ID": "sha256:private"}) as errors:
            self.assertEqual(2, module.main())
        self.assertNotIn("private", errors.getvalue())

    def settings(self, module: ModuleType, **given: str) -> Any:
        with (
            mock.patch.dict(os.environ, clean_environment(**{self.flag: "1"}, LANDED_CACHE="/cache", **given), clear=True),
            mock.patch.object(module, "BUILT_HERE", module.BUILT_HERE),
            mock.patch.object(module, "SOURCE_IMAGE", None, create=True),
            mock.patch.object(module, "EXPECTED_IMAGE_ID", None, create=True),
        ):
            result = module.select_settings()
            return result, (module.BUILT_HERE, module.SOURCE_IMAGE, module.EXPECTED_IMAGE_ID)

    def test_a_given_image_is_read_and_a_run_that_is_given_none_builds_one(self) -> None:
        module = self.module(**{self.flag: "1"})
        result, (built, source, expected) = self.settings(module, **self.given_image())
        self.assertEqual(None, result[-1])
        self.assertEqual(Path("/cache"), result[0])
        self.assertEqual((False, "surgical-risk-spark:4.1.4", IMAGE_ID), (built, source, expected))
        local = self.module()
        first, (built, source, expected) = self.settings(local, SPARK_IMAGE="")
        self.assertEqual((None, True, None, None), (first[-1], built, source, expected))

    DIGEST = "ianmungai/healthcare_surgical_risk_streaming@sha256:" + "cd" * 32

    def pinned(self, module: ModuleType, reference: Any) -> Any:
        return mock.patch.object(module, "pinned_reference", reference, create=True)

    def test_a_host_that_is_given_no_image_runs_the_digest_that_the_pin_file_of_its_checkout_names(self) -> None:
        module = self.module(**{self.flag: "1"})
        asked: list[str] = []

        def reference(name: str) -> str:
            asked.append(name)
            return self.DIGEST

        with self.pinned(module, reference):
            result, (built, source, expected) = self.settings(module, SPARK_IMAGE="")
        self.assertEqual(None, result[-1])
        self.assertEqual(["spark"], asked)
        self.assertEqual((False, self.DIGEST, None), (built, source, expected))

    def test_a_host_that_is_given_an_image_never_reads_the_pin_file(self) -> None:
        module = self.module(**{self.flag: "1"})
        with self.pinned(module, mock.Mock(side_effect=AssertionError("the pin file was read"))):
            result, (built, source, expected) = self.settings(module, **self.given_image())
        self.assertEqual((None, False, "surgical-risk-spark:4.1.4", IMAGE_ID), (result[-1], built, source, expected))

    def test_a_host_whose_pin_file_cannot_be_used_is_refused_in_fixed_words_before_any_work(self) -> None:
        module = self.module(**{self.flag: "1"})
        failure = module.HostCheckoutError("compose/image_pins.yml differs from the source manifest")
        with self.pinned(module, mock.Mock(side_effect=failure)), refused(module, **{self.flag: "1"}, LANDED_CACHE="/cache") as errors:
            self.assertEqual(2, module.main())
        self.assertEqual(module.SETTING_REFUSED, errors.getvalue())

    def test_a_run_on_this_computer_that_builds_never_reads_the_pin_file(self) -> None:
        module = self.module()
        with self.pinned(module, mock.Mock(side_effect=AssertionError("the pin file was read"))):
            result, (built, source, expected) = self.settings(module, SPARK_IMAGE="")
        self.assertEqual((None, True, None, None), (result[-1], built, source, expected))

    def test_the_case_folder_falls_back_to_the_landed_folder_on_the_host(self) -> None:
        module = self.module(**{self.flag: "1"})
        with (
            mock.patch.dict(os.environ, clean_environment(**{self.flag: "1"}, LANDED_CACHE="/cache"), clear=True),
            mock.patch.object(module, "BUILT_HERE", True),
        ):
            self.assertEqual((Path("/cache"), Path("/cache"), None), module.select_settings())

    def test_the_host_limits_are_the_stated_figures_and_the_local_limits_are_unchanged(self) -> None:
        host, local = self.module(**{self.flag: "1"}), self.module()
        self.assertIs(HOST_LIMITS, host.LIMITS)
        self.assertEqual(
            (1800, 1800, 300, 30, 180), (host.BUILD_SECONDS, host.JOB_SECONDS, host.HEALTH_DEADLINE_SECONDS, host.CALL_SECONDS, host.COMMAND_SECONDS)
        )
        self.assertEqual((1700, 5400), (host.JOB_DEADLINE_SECONDS, host.RUN_SECONDS))
        self.assertIs(LOCAL_LIMITS, local.LIMITS)
        self.assertEqual(
            (3000, 3600, 300, 30, 180), (local.BUILD_SECONDS, local.JOB_SECONDS, local.HEALTH_DEADLINE_SECONDS, local.CALL_SECONDS, local.COMMAND_SECONDS)
        )
        self.assertEqual((3500, None), (local.JOB_DEADLINE_SECONDS, local.RUN_SECONDS))

    def record(self, module: ModuleType) -> run_minimal.MinimalRecord:
        return run_minimal.MinimalRecord(feature="f", slug=self.NAME, rerun="r", sources=(Path(str(module.__file__)),))

    def registry(self, folder: str) -> run_registry.Registry:
        return run_registry.Registry(Path(tempfile.mkdtemp(prefix="registry_", dir=folder)), RUN_HEX)

    def stack(self, module: ModuleType, folder: str) -> Any:
        return module.Stack(Path(folder) / "compose", "project", Path(folder) / "data", self.record(module))

    def left(self, stack: Any, seconds: float) -> None:
        """Set the run clock so that ``seconds`` of the run deadline are left."""
        stack.started = time.monotonic() - ((HOST_LIMITS.run_seconds or 0) - seconds)

    def test_a_host_run_past_its_deadline_starts_no_further_job(self) -> None:
        module = self.module(**{self.flag: "1"})
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, mock.patch.object(module, "run_discarding_output", forbidden):
            stack = self.stack(module, folder)
            stack.started = time.monotonic() - (HOST_LIMITS.run_seconds or 0)
            with mock.patch.object(module, "run_command", forbidden), self.assertRaises(RuntimeError) as caught:
                stack.job(["-m", "spark.jobs.x", "build", "--branch", "b"])
            self.assertIn("run deadline of 5400 seconds passed before the step -m spark.jobs.x build --branch started", str(caught.exception))

    def job_started(self, module: ModuleType, remaining: float | None) -> Calls:
        """Run one job with ``remaining`` seconds of the run left (None: the run has no deadline) and give the calls that it made."""
        calls = Calls()
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module), mock.patch.object(module, "read_result", lambda *_: None):
            stack = self.stack(module, folder)
            if remaining is None:
                stack.started = time.monotonic() - 10**7
            else:
                self.left(stack, remaining)
            stack.job(["-m", "spark.jobs.x", "build"])
        return calls

    def test_a_host_job_with_the_whole_run_left_gets_its_own_limit_and_its_own_deadline(self) -> None:
        module = self.module(**{self.flag: "1"})
        ((_, command, given),) = self.job_started(module, 4000).jobs()
        self.assertEqual(1800, given["timeout"])
        self.assertIn("JOB_DEADLINE_SECONDS=1700", command)

    def test_a_host_job_near_the_end_of_the_run_gets_only_the_rest_of_the_run_and_a_deadline_inside_it(self) -> None:
        module = self.module(**{self.flag: "1"})
        ((_, command, given),) = self.job_started(module, 500).jobs()
        self.assertLessEqual(given["timeout"], 500)
        self.assertGreater(given["timeout"], 450)
        deadline = int(command[command.index("--env") + 1].split("=")[1])
        self.assertLessEqual(deadline, given["timeout"] - (HOST_LIMITS.job_seconds - HOST_LIMITS.job_deadline_seconds))
        self.assertGreater(deadline, 350)

    def test_a_job_takes_the_rest_of_the_run_when_it_launches_and_not_before_its_scratch_folder_is_made(self) -> None:
        module = self.module(**{self.flag: "1"})
        calls = Calls()
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module), mock.patch.object(module, "read_result", lambda *_: None):
            stack = self.stack(module, folder)
            self.left(stack, 600)
            made = module.tempfile.mkdtemp

            def slow(*args: Any, **given: Any) -> str:
                stack.started -= 200
                return str(made(*args, **given))

            with mock.patch.object(module.tempfile, "mkdtemp", slow):
                stack.job(["-m", "spark.jobs.x", "build"])
        ((_, command, given),) = calls.jobs()
        self.assertLessEqual(given["timeout"], 400)
        deadline = int(command[command.index("--env") + 1].split("=")[1])
        self.assertLessEqual(deadline, given["timeout"] - (HOST_LIMITS.job_seconds - HOST_LIMITS.job_deadline_seconds))

    def test_a_job_whose_rest_of_the_run_is_spent_while_its_scratch_folder_is_made_is_not_started(self) -> None:
        module = self.module(**{self.flag: "1"})
        calls = Calls()
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
            stack = self.stack(module, folder)
            self.left(stack, 600)
            made = module.tempfile.mkdtemp

            def slow(*args: Any, **given: Any) -> str:
                stack.started -= 590
                return str(made(*args, **given))

            with mock.patch.object(module.tempfile, "mkdtemp", slow), self.assertRaises(RuntimeError):
                stack.job(["-m", "spark.jobs.x", "build"])
        self.assertEqual([], calls.items)

    def test_the_stack_gives_the_rest_of_the_run_to_a_call_to_nessie_and_a_local_run_has_no_rest_to_give(self) -> None:
        host, local = self.module(**{self.flag: "1"}), self.module()
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder:
            stack = self.stack(host, folder)
            self.left(stack, 40)
            left = stack.run_left()
            self.assertIsNotNone(left)
            self.assertLessEqual(left or 0, 40)
            self.assertGreater(left or 0, 30)
            self.left(stack, -5)
            self.assertEqual(0, stack.run_left())
            self.assertIsNone(self.stack(local, folder).run_left())

    def test_the_client_of_the_run_gets_the_runs_absolute_end_and_no_reading_of_the_rest(self) -> None:
        # Medium 11: the client's one deadline is the run's end, fixed at the run's start (``Deadline.at``), so no reading of the seconds that are left can
        # move it.
        function = next(node for node in ast.walk(ast.parse(self.source())) if isinstance(node, ast.FunctionDef) and node.name == "run_local")
        clients = [node for node in ast.walk(function) if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "NessieClient"]
        self.assertEqual(1, len(clients))
        self.assertEqual([("deadline", "Deadline.at(stack.run_end())")], [(keyword.arg, ast.unparse(keyword.value)) for keyword in clients[0].keywords])

    def test_the_end_of_the_run_is_its_start_and_its_limit_and_a_local_run_has_none(self) -> None:
        host, local = self.module(**{self.flag: "1"}), self.module()
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder:
            stack = self.stack(host, folder)
            self.assertEqual(stack.started + host.LIMITS.run_seconds, stack.run_end())
            self.assertIsNone(self.stack(local, folder).run_end())

    def test_a_host_job_with_no_more_than_its_margin_left_is_not_started(self) -> None:
        module = self.module(**{self.flag: "1"})
        calls = Calls()
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
            stack = self.stack(module, folder)
            self.left(stack, 90)
            with self.assertRaises(RuntimeError) as caught:
                stack.job(["-m", "spark.jobs.x", "build"])
        self.assertIn("run deadline of 5400 seconds passed before the step", str(caught.exception))
        self.assertEqual([], calls.items)

    def test_a_local_run_has_no_deadline_however_long_it_has_run(self) -> None:
        module = self.module()
        ((_, command, given),) = self.job_started(module, None).jobs()
        self.assertEqual(3600, given["timeout"])
        self.assertIn("JOB_DEADLINE_SECONDS=3500", command)

    def test_a_build_a_command_and_a_health_wait_get_the_rest_of_the_run_and_none_starts_after_it(self) -> None:
        module = self.module(**{self.flag: "1"})
        calls = Calls()
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
            stack = self.stack(module, folder)
            self.left(stack, 100)
            stack.docker("build", "--tag", "x", timeout=module.BUILD_SECONDS)
            stack.docker("image", "ls")
            stack.up("postgres")
            self.left(stack, 20)
            stack.docker("image", "ls")
            self.left(stack, 0)
            late: list[Any] = [lambda: stack.docker("image", "ls"), lambda: stack.up("nessie"), lambda: stack.compose_run("ps")]
            for call in late:
                with self.assertRaises(RuntimeError):
                    call()
        build, listing, up, brief = calls.items
        self.assertLessEqual(build[2]["timeout"], 100)
        self.assertGreater(build[2]["timeout"], 80)
        self.assertLessEqual(listing[2]["timeout"], 100)
        self.assertLessEqual(up[2]["timeout"], 100)
        self.assertLessEqual(brief[2]["timeout"], 20)
        waited = int(up[1][up[1].index("--wait-timeout") + 1])
        self.assertLessEqual(waited, 100 - module.CALL_SECONDS)
        self.assertEqual(4, len(calls.items))

    def test_a_health_wait_with_the_whole_run_left_waits_the_stated_figure_and_the_command_outlasts_it(self) -> None:
        for flag in (True, False):
            with self.subTest(host=flag):
                module = self.module(**{self.flag: "1"}) if flag else self.module()
                calls = Calls()
                with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
                    self.stack(module, folder).up("postgres")
                ((_, command, given),) = calls.items
                waited = int(command[command.index("--wait-timeout") + 1])
                self.assertEqual(300, waited)
                self.assertGreater(given["timeout"], waited)

    def test_the_teardown_has_a_budget_of_its_own_whatever_the_run_deadline_says(self) -> None:
        module = self.module(**{self.flag: "1"})
        calls = Calls()
        clock = {"now": 1000.0}
        with calls.patches(module), mock.patch.object(module.time, "monotonic", lambda: clock["now"]):
            docker = module.teardown_docker()
            self.assertEqual((0, ""), docker(["ps"]))
            self.assertEqual(180, calls.items[0][2]["timeout"])
            clock["now"] += HOST_LIMITS.cleanup_seconds - 40
            self.assertEqual((0, ""), docker(["ps"]))
            self.assertLessEqual(calls.items[1][2]["timeout"], 40)
            clock["now"] += 40
            with self.assertRaises(TimeoutExpired):
                docker(["ps"])
        self.assertEqual(2, len(calls.items))

    def test_a_teardown_command_that_times_out_or_cannot_start_is_no_clean_answer(self) -> None:
        module = self.module(**{self.flag: "1"})
        for error in (TimeoutExpired("docker", 1), FileNotFoundError("docker"), RuntimeError("group survived")):
            with self.subTest(error=type(error).__name__):
                calls = Calls(lambda _, error=error: error)
                with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
                    registry = self.registry(folder)
                    entry = registry.add("volume", f"project_{RUN_HEX}_data", f"{run_registry.COMPOSE_LABEL}=project_{RUN_HEX}")
                    registry.created(entry)
                    cleaner = run_registry.Cleaner(registry, module.teardown_docker())
                    self.assertFalse(cleaner.remove(entry))
                    self.assertFalse(cleaner.read_back())

    def preflight(self, module: ModuleType, total: int, available: int | None) -> bool:
        record = self.record(module)
        with (
            tempfile.TemporaryDirectory(prefix="host_runner_") as folder,
            Calls(lambda _: f"{total}\n").patches(module),
            mock.patch.object(module, "available_memory_mib", lambda: available),
        ):
            module.preflight(record, Path("/no/such/cache"), *self.extra(), self.stack(module, folder))
        (observation,) = [item for item in record.observations if item.case == "preflight"]
        return observation.passed

    def needed_mib(self) -> int:
        limits = load_limits()
        # One Spark job runs at a time (the one slot), so the need holds one Spark limit: the larger of the two services that the runners' jobs run in.
        spark = max(limits.services[name].memory_limit_mib for name in ("spark_bronze", "spark_silver"))
        return sum(limits.services[name].memory_limit_mib for name in ("postgres", "nessie")) + spark + limits.host_reserve_mib

    def test_the_host_preflight_needs_the_services_limits_and_the_host_reserve_free_now_and_a_free_figure(self) -> None:
        module = self.module(**{self.flag: "1"})
        needed = self.needed_mib()
        self.assertEqual(6 * 1024 + load_limits().host_reserve_mib, needed)
        self.assertTrue(self.preflight(module, 32 * GIB, needed + 1024))
        self.assertTrue(self.preflight(module, 32 * GIB, needed))
        self.assertFalse(self.preflight(module, 32 * GIB, needed - 1))
        self.assertFalse(self.preflight(module, 32 * GIB, 6 * 1024))
        self.assertFalse(self.preflight(module, 32 * GIB, None))
        self.assertFalse(self.preflight(module, 8 * GIB, 20 * 1024))

    def test_the_local_preflight_asks_the_shared_rule_for_the_daemon_total_only(self) -> None:
        module = self.module()
        needed, reserve = module.memory_need()
        for total in (needed + reserve, needed + reserve - 1, 2 * needed, 2 * needed - 1, 64 * GIB):
            with self.subTest(total=total):
                self.assertIs(host_mode.memory_problem(total, None, needed, False, reserve) is None, self.preflight(module, total, None))

    def test_the_memory_is_read_again_before_the_services_start_and_a_short_reading_stops_the_run(self) -> None:
        module = self.module(**{self.flag: "1"})
        needed = self.needed_mib()
        for available, passed in ((needed, True), (needed - 1, False), (None, False)):
            with self.subTest(available=available):
                record = self.record(module)
                with mock.patch.object(module, "available_memory_mib", lambda available=available: available):
                    self.assertIs(passed, module.memory_before_start(record))
                (observation,) = [item for item in record.observations if item.case == "memory before start"]
                self.assertIs(passed, observation.passed)

    def test_the_local_run_reads_no_free_memory_before_the_services_start(self) -> None:
        module = self.module()
        record = self.record(module)
        with mock.patch.object(module, "available_memory_mib", forbidden):
            self.assertTrue(module.memory_before_start(record))
        self.assertEqual([], record.observations)

    def run_local_calls(self, module: ModuleType) -> list[tuple[str, int]]:
        function = next(node for node in ast.walk(ast.parse(self.source())) if isinstance(node, ast.FunctionDef) and node.name == "run_local")
        found: list[tuple[str, int]] = []
        for node in ast.walk(function):
            if isinstance(node, ast.Call):
                name = node.func.id if isinstance(node.func, ast.Name) else node.func.attr if isinstance(node.func, ast.Attribute) else ""
                found.append((name, node.lineno))
        return found

    def test_the_memory_is_read_after_the_image_the_warehouse_volume_and_the_password_file_and_right_before_the_first_service_starts(self) -> None:
        module = self.module()
        found = self.run_local_calls(module)
        steps = ("prepare_image", "prepare_warehouse", "place_nessie_password", "image_starts")
        first = {name: min(line for found_name, line in found if found_name == name) for name in steps}
        memory = min(line for name, line in found if name == "memory_before_start")
        first_start = min(line for name, line in found if name == "up")
        for name, line in first.items():
            with self.subTest(step=name):
                self.assertLess(line, memory)
        self.assertLess(memory, first_start)
        between = [name for name, line in found if memory < line < first_start and name not in ("memory_before_start", "up")]
        self.assertEqual([], between, "a step runs between the memory reading and the first service")

    def deployed(self) -> Any:
        return mock.patch.dict(os.environ, {**clean_environment(), **DEPLOYED, "PATH": os.environ.get("PATH", "/usr/bin")}, clear=True)

    def sent(self, stack: Any) -> set[tuple[str, str]]:
        """The registered Docker resources that the run holds as ones that a command which it sent can create."""
        return {(entry.kind, entry.name) for entry in stack.registry.entries(*run_registry.DOCKER_KINDS) if stack.registry.sent(entry)}

    def test_an_up_whose_program_never_starts_takes_back_its_mark(self) -> None:
        module = self.module(**{self.flag: "1"})
        calls = Calls(lambda _: FileNotFoundError("program not found on PATH: docker"))
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
            stack = self.written_stack(module, folder)
            with self.assertRaises(OSError):
                stack.up("postgres")
            self.assertEqual(set(), self.sent(stack))

    def test_an_up_that_the_run_deadline_stops_before_its_process_starts_marks_nothing(self) -> None:
        module = self.module(**{self.flag: "1"})
        calls = Calls()
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
            stack = self.written_stack(module, folder)
            read = module.Stack.environment.fget

            def spent(found: Any) -> Any:
                stack.started = time.monotonic() - (HOST_LIMITS.run_seconds or 0)
                return read(found)

            # The deadline passes while the call is made ready: after the health wait was set and before the command starts.
            capped = stack.cap
            answers = iter((False, True))

            def cap(seconds: float, words: list[str]) -> float:
                if next(answers):
                    spent(stack)
                return float(capped(seconds, words))

            with mock.patch.object(stack, "cap", cap), self.assertRaises(RuntimeError):
                stack.up("postgres")
            self.assertEqual([], calls.items)
            self.assertEqual(set(), self.sent(stack))

    def test_an_up_that_ran_keeps_its_mark_also_when_it_failed_or_passed_its_limit(self) -> None:
        module = self.module(**{self.flag: "1"})
        for label, reply, code in (("passed", "", 0), ("failed", "", 1), ("past its limit", TimeoutExpired("docker", 1), 0)):
            calls = Calls(lambda _, reply=reply: reply, lambda _, code=code: code)
            with self.subTest(up=label), tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
                stack = self.written_stack(module, folder)
                with contextlib.suppress(TimeoutExpired):
                    stack.up("postgres")
                self.assertIn(("container", f"{stack.project}-postgres-1"), self.sent(stack))

    def test_a_one_off_that_the_run_deadline_stops_after_the_slot_check_marks_nothing(self) -> None:
        module = self.module(**{self.flag: "1"})
        held: list[Any] = []

        def answer(args: list[str]) -> str:
            if args[:2] == ["container", "ls"]:
                held[0].started = time.monotonic() - (HOST_LIMITS.run_seconds or 0)
            return ""

        calls = Calls(answer)
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
            held.append(self.written_stack(module, folder))
            with self.assertRaises(RuntimeError):
                held[0].job(["-m", "spark.jobs.silver_hypotension", "build"])
            self.assertEqual([], calls.jobs())
            self.assertEqual(set(), self.sent(held[0]))

    def test_a_one_off_marks_what_it_can_create_only_when_its_process_starts(self) -> None:
        module = self.module(**{self.flag: "1"})
        for label, failure in (("it ran", ""), ("it never started", FileNotFoundError("program not found on PATH: docker"))):
            calls = Calls(lambda args, failure=failure: failure if "--entrypoint" in args else "")
            with self.subTest(one_off=label), tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
                stack = self.written_stack(module, folder)
                with contextlib.suppress(OSError), mock.patch.object(module, "read_result", lambda *_: None):
                    stack.job(["-m", "spark.jobs.silver_hypotension", "build"])
                self.assertIs(label == "it ran", ("network", f"{stack.project}_default") in self.sent(stack))

    def one_job(self, module: ModuleType, kind: str) -> list[str]:
        """The Compose command of one job of the given kind."""
        calls = Calls()
        with (
            tempfile.TemporaryDirectory(prefix="host_runner_") as folder,
            calls.patches(module),
            mock.patch.object(module, "read_result", lambda *_: None),
            mock.patch.object(module, "stand_in_form", lambda *_: None),
            mock.patch.object(module, "stand_in_result", lambda *_: None),
            mock.patch.object(module, "decoder_result", lambda *_: None),
        ):
            self.written_stack(module, folder).job(["-m", "spark.jobs.silver_signals", "build"], kind=kind)
        ((_, command, _),) = calls.jobs()
        return command

    def test_a_sealed_job_and_a_stand_in_discard_both_streams_inside_their_container(self) -> None:
        module = self.module(**{self.flag: "1"})
        for kind in ("silver", "stand_in"):
            with self.subTest(job=kind):
                command = self.one_job(module, kind)
                self.assertEqual("sh", command[command.index("--entrypoint") + 1])
                _, given, left = entry_run(command)
                self.assertEqual(["-m", "spark.jobs.silver_signals", "build"], given[:3])
                self.assertEqual((3, "", ""), left)

    def test_a_job_whose_printed_reply_the_run_reads_keeps_its_own_entrypoint(self) -> None:
        module = self.module(**{self.flag: "1"})
        command = self.one_job(module, "decoder")
        self.assertEqual("python", command[command.index("--entrypoint") + 1])

    def test_no_container_of_a_local_run_keeps_a_log_that_could_hold_a_job_s_output(self) -> None:
        module = self.module()
        jobs: list[object] = []
        one_offs: list[list[str]] = []

        def seen(words: list[str]) -> bool:
            if words[:1] == ["compose"] and "run" in words:
                jobs.append(spark_logging(words))
            elif words[:1] == ["run"]:
                one_offs.append(words)
            return False

        code, record, _, _, _ = self.drive_local(module, seen)
        self.assertEqual(0, code, record["observations"])
        self.assertTrue(jobs and one_offs, "the run started no Spark job or no one-off")
        self.assertEqual([NO_LOG] * len(jobs), jobs)
        self.assertEqual([], [words for words in one_offs if not no_log_driver(words)])

    def written_stack(self, module: ModuleType, folder: str) -> Any:
        """A stack of a project of the run, with its env files and its compose copy, and a registry that holds what the project's ``up`` makes."""
        stack = module.Stack(Path(folder) / "compose", f"project-{RUN_HEX}", Path(folder) / "data", self.record(module))
        compose = Path(folder) / "compose"
        (compose / "services").mkdir(parents=True)
        (Path(folder) / "data").mkdir()
        (compose / "host.env").write_text(
            "WAREHOUSE_LOCATION=file:///warehouse/\nNESSIE_URI=http://nessie:19120/api/v2\nAWS_REGION=\nPOSTGRES_HOST_PORT=60001\n"
        )
        (compose / "limits.env").write_text("MEM_LIMIT_SPARK=4096m\n")
        for name in ("postgres", "nessie", *module.service_names(module.SPARK_JOBS)):
            shutil.copyfile(ROOT / "compose" / "services" / f"{name}.yml", compose / "services" / f"{name}.yml")
        stack.registry = self.registry(folder)
        run_registry.register_compose(stack.registry, stack.project, module.SERVICES, module.VOLUMES)
        return stack

    def setup_steps(self, module: ModuleType, folder: str, calls: Calls) -> Any:
        """The warehouse volume and the Nessie password file of a written stack, with the password's read-back answering as the deploy places it."""
        stack = self.written_stack(module, folder)
        password = Path(folder) / "password"
        password.write_text("secret\n")
        record = stack.record
        self.assertTrue(module.prepare_warehouse(stack, record, stack.registry))
        self.assertTrue(module.place_nessie_password(stack, password, "an-image", record, stack.registry))
        return stack

    def test_no_deployment_setting_of_the_caller_reaches_any_compose_or_docker_call_and_the_run_binding_does(self) -> None:
        module = self.module(**{self.flag: "1"})
        # The slot's listing answers with no container: a line of another form is no free slot (scripts/stack/spark_slot.py).
        calls = Calls(lambda args: "" if args[:2] == ["container", "ls"] else "10000:10001 400\n" if "stat" in args else "")
        with (
            tempfile.TemporaryDirectory(prefix="host_runner_") as folder,
            self.deployed(),
            calls.patches(module),
            mock.patch.object(module, "read_result", lambda *_: None),
        ):
            stack = self.setup_steps(module, folder, calls)
            stack.docker("image", "ls")
            stack.compose_run("ps")
            stack.up("postgres")
            stack.job(["-m", "spark.jobs.x", "build"])
            stack.job(["/data/stand_in.py", "x", "b", "/result/result.json"], kind="decoder")
            stack.spark_containers()
            module.environment_docker(1)(["ps"])
            module.teardown_docker()(["ps"])
        self.assertGreater(len(calls.items), 12)
        for program, args, given in calls.items:
            with self.subTest(command=" ".join([program, *args[:3]])):
                environment = given["env"]
                self.assertEqual([], sorted(set(DEPLOYED) & (set(environment) - BOUND)))
                self.assertEqual(os.environ["PATH"], environment["PATH"])
                if args[:1] != ["ps"] or "--filter" in args:
                    self.assertEqual("file:///warehouse/", environment.get("WAREHOUSE_LOCATION", "file:///warehouse/"))

    def test_the_preflight_call_gets_the_explicit_environment_too(self) -> None:
        module = self.module(**{self.flag: "1"})
        calls = Calls(lambda _: "34359738368\n")
        record = self.record(module)
        with (
            tempfile.TemporaryDirectory(prefix="host_runner_") as folder,
            self.deployed(),
            calls.patches(module),
            mock.patch.object(module, "available_memory_mib", lambda: 64 * 1024),
        ):
            module.preflight(record, Path("/no/such/cache"), *self.extra(), self.stack(module, folder))
        ((_, _, given),) = calls.items
        self.assertEqual([], sorted(set(DEPLOYED) & set(given["env"])))

    def test_every_process_call_of_the_runner_passes_an_explicit_environment(self) -> None:
        tree = ast.parse(self.source())
        calls = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in ("run_command", "run_discarding_output")
        ]
        self.assertGreaterEqual(len(calls), 3)
        for call in calls:
            with self.subTest(line=call.lineno):
                self.assertIn("env", [keyword.arg for keyword in call.keywords])

    def test_every_container_and_volume_of_the_setup_carries_the_project_label_and_is_registered_and_proved(self) -> None:
        module = self.module(**{self.flag: "1"})
        calls = Calls(lambda args: "10000:10001 400\n" if "stat" in args else "")
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
            stack = self.setup_steps(module, folder, calls)
            registry = stack.registry
            label = f"com.docker.compose.project={stack.project}"
            runs = [args for _, args, _ in calls.items if args[:1] == ["run"]]
            creates = [args for _, args, _ in calls.items if args[:2] == ["volume", "create"]]
            self.assertEqual(3, len(runs))
            self.assertEqual(2, len(creates))
            for args in [*runs, *creates]:
                with self.subTest(command=" ".join(args[:2])):
                    self.assertIn(label, args)
                    self.assertEqual("--label", args[args.index(label) - 1])
                    name = args[args.index("--name") + 1] if "--name" in args else args[-1]
                    (entry,) = [item for item in registry.entries("container", "volume") if item.name == name]
                    self.assertTrue(registry.owns(entry), name)

    def test_a_volume_create_that_fails_stops_the_setup_and_leaves_the_entry_unproved(self) -> None:
        module = self.module(**{self.flag: "1"})
        calls = Calls(code=lambda args: 1 if args[:2] == ["volume", "create"] else 0)
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
            stack = self.written_stack(module, folder)
            self.assertFalse(module.prepare_warehouse(stack, stack.record, stack.registry))
            self.assertEqual([], [args for _, args, _ in calls.items if args[:1] == ["run"]])
            self.assertEqual([], [entry.name for entry in stack.registry.entries("volume") if stack.registry.owns(entry)])
        self.assertFalse(all(item.passed for item in stack.record.observations))

    def test_a_job_container_is_a_compose_run_in_the_project_so_that_it_carries_the_label_by_itself(self) -> None:
        module = self.module(**{self.flag: "1"})
        ((_, command, _),) = self.job_started(module, 4000).jobs()
        self.assertIn("--project-name", command)
        self.assertEqual("project", command[command.index("--project-name") + 1])

    def test_a_job_that_passes_its_limit_fails_the_run_only_after_the_slot_is_read_as_free_of_it(self) -> None:
        module = self.module(**{self.flag: "1"})
        for held, raised in (("", RuntimeError), (f"{'c' * 64}|running|another\n", Exception)):
            with self.subTest(held=bool(held)):
                reads: list[list[str]] = []

                def answer(args: list[str], held: str = held, reads: list[list[str]] = reads) -> Any:
                    if "--entrypoint" in args:
                        return TimeoutExpired("docker", 1)
                    if args[:2] == ["container", "ls"]:
                        reads.append(args)
                        return held if len(reads) > 1 else ""
                    return ""

                calls = Calls(answer)
                with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module), self.assertRaises(raised) as caught:
                    stack = self.stack(module, folder)
                    stack.job(["-m", "spark.jobs.x", "build"])
                self.assertGreater(len(reads), 1, "the slot is not read after the step passed its limit")
                if not held:
                    self.assertIn("did not finish within", str(caught.exception))
                    self.assertTrue(stack.stalled)

    def image_run(
        self,
        module: ModuleType,
        *,
        given: bool,
        answer: Any,
        code: Any = None,
        files: str = IMAGE_FILES,
        tree: str = TREE,
        dockerfile: str = DOCKERFILE,
        dockerignore: str = DOCKERIGNORE,
        image_settings: dict[str, str] | None = None,
        host: bool = False,
        checkout: Any = None,
    ) -> tuple[str | None, Calls, run_minimal.MinimalRecord, run_registry.Registry]:
        def with_source(args: list[str]) -> Any:
            """The answers of the four source calls (the commit's tree, its Dockerfile, its Docker ignore file and the Python files in the image) beside the
            test's own."""
            if "ls-tree" in args:
                return tree
            if "show" in args:
                return dockerignore if args[-1] == "HEAD:spark/Dockerfile.dockerignore" else dockerfile
            if args[:1] == ["run"] and args[-1] == host_mode.SOURCE_SCRIPT:
                return files
            return answer(args)

        calls = Calls(with_source, code)
        settings = image_settings if image_settings is not None else self.given_image() if given else {}
        with (
            mock.patch.dict(os.environ, clean_environment(**{self.flag: "1"}, LANDED_CACHE="/cache", **settings), clear=True),
            tempfile.TemporaryDirectory(prefix="host_runner_") as folder,
            calls.patches(module),
            mock.patch.object(module, "HOST", host),
        ):
            root = module.ROOT if checkout is None else checkout(folder)
            module.select_settings()
            stack = self.written_stack(module, folder)
            with mock.patch.object(module, "ROOT", root):
                reference = module.prepare_image(stack, stack.record, stack.registry)
            return reference, calls, stack.record, run_registry.Registry.load(stack.registry.path)

    def inspected(self, image_id: str = IMAGE_ID) -> Any:
        return lambda args: f"{image_id}\n" if args[:2] == ["image", "inspect"] else ""

    def makes_no_tag(self, calls: Calls) -> bool:
        return not any(words.startswith(("image tag", "tag ")) for words in calls.words())

    def test_a_run_that_builds_registers_its_own_tag_with_the_run_token_and_label_before_the_build_and_proves_it(self) -> None:
        module = self.module(**{self.flag: "1"})
        reference, calls, record, registry = self.image_run(module, given=False, answer=lambda _: "")
        (build,) = [args for _, args, _ in calls.items if args[:1] == ["build"]]
        self.assertEqual(f"{module.IMAGE_TAG}-{RUN_HEX}", reference)
        self.assertEqual(reference, build[build.index("--tag") + 1])
        self.assertEqual(f"{run_registry.RUN_LABEL}={RUN_HEX}", build[build.index("--label") + 1])
        (entry,) = registry.entries("image")
        self.assertEqual((reference, True), (entry.name, registry.owns(entry)))
        self.assertTrue(all(item.passed for item in record.observations))
        self.assertFalse(any("ls-tree" in args or args[:1] == ["run"] for _, args, _ in calls.items))

    def test_a_build_that_fails_or_is_stopped_by_a_timeout_leaves_the_tag_registered_and_unproved(self) -> None:
        module = self.module(**{self.flag: "1"})
        reference, _, record, registry = self.image_run(module, given=False, answer=lambda _: "", code=lambda args: 1 if args[:1] == ["build"] else 0)
        self.assertIsNone(reference)
        self.assertEqual([False], [registry.owns(entry) for entry in registry.entries("image")])
        self.assertFalse(all(item.passed for item in record.observations))
        with self.assertRaises(TimeoutExpired):
            self.image_run(module, given=False, answer=lambda args: TimeoutExpired("docker", 1) if args[:1] == ["build"] else "")

    def test_a_given_image_with_the_recorded_id_is_named_by_that_id_and_no_tag_is_made_or_built(self) -> None:
        module = self.module(**{self.flag: "1"})
        reference, calls, record, registry = self.image_run(module, given=True, answer=self.inspected())
        self.assertEqual(IMAGE_ID, reference)
        self.assertTrue(self.makes_no_tag(calls))
        self.assertFalse(any(words.startswith("build") for words in calls.words()))
        self.assertEqual([], registry.entries("image"))
        self.assertIn("the image ID is the recorded one: True", observed(record, "image"))
        self.assertTrue(all(item.passed for item in record.observations))

    def test_a_given_digest_reference_needs_no_id_and_is_named_by_its_digest(self) -> None:
        module = self.module(**{self.flag: "1"})
        reference, calls, record, _ = self.image_run(module, given=True, image_settings={"SPARK_IMAGE": self.DIGEST}, answer=self.inspected())
        self.assertEqual(self.DIGEST, reference)
        inspected = next(args for _, args, _ in calls.items if args[:2] == ["image", "inspect"])
        self.assertEqual(self.DIGEST, inspected[-1])
        self.assertTrue(self.makes_no_tag(calls))
        self.assertTrue(all(item.passed for item in record.observations))

    def test_a_given_digest_reference_that_docker_cannot_read_an_id_for_is_refused(self) -> None:
        module = self.module(**{self.flag: "1"})
        reference, calls, _, _ = self.image_run(module, given=True, image_settings={"SPARK_IMAGE": self.DIGEST}, answer=lambda _: "not an id\n")
        self.assertIsNone(reference)
        self.assertFalse(any(args[:1] == ["run"] for _, args, _ in calls.items))

    def test_a_given_image_with_another_id_is_refused_and_nothing_is_tagged_or_built(self) -> None:
        module = self.module(**{self.flag: "1"})
        reference, calls, record, _ = self.image_run(module, given=True, answer=self.inspected(OTHER_ID))
        self.assertIsNone(reference)
        self.assertTrue(self.makes_no_tag(calls))
        self.assertFalse(any(words.startswith("build") for words in calls.words()))
        self.assertIn("the image ID is the recorded one: False", observed(record, "image"))
        self.assertNotIn(OTHER_ID, " ".join(item.observed for item in record.observations))

    def test_a_given_image_that_docker_cannot_inspect_is_refused(self) -> None:
        module = self.module(**{self.flag: "1"})
        reference, calls, _, _ = self.image_run(module, given=True, answer=lambda _: "", code=lambda args: 1 if args[:2] == ["image", "inspect"] else 0)
        self.assertIsNone(reference)
        self.assertFalse(any(args[:1] == ["run"] for _, args, _ in calls.items))

    def test_a_given_image_with_the_recorded_id_is_read_for_its_files_by_its_id_in_a_registered_container_with_no_network(self) -> None:
        module = self.module(**{self.flag: "1"})
        reference, calls, record, registry = self.image_run(module, given=True, answer=self.inspected())
        self.assertEqual(IMAGE_ID, reference)
        (probe,) = [args for _, args, _ in calls.items if args[:1] == ["run"]]
        label = f"com.docker.compose.project=project-{RUN_HEX}"
        self.assertEqual("--label", probe[probe.index(label) - 1])
        self.assertEqual("none", probe[probe.index("--network") + 1])
        self.assertIn(IMAGE_ID, probe)
        self.assertNotIn("surgical-risk-spark:4.1.4", probe)
        self.assertIn(probe[probe.index("--name") + 1], [entry.name for entry in registry.entries("container")])
        (tree,) = [args for _, args, _ in calls.items if "ls-tree" in args]
        self.assertEqual("HEAD", tree[tree.index("ls-tree") + 2])
        self.assertEqual(["HEAD:spark/Dockerfile", "HEAD:spark/Dockerfile.dockerignore"], [args[-1] for _, args, _ in calls.items if "show" in args])
        self.assertTrue(self.passed(record, "image source"))

    def test_a_given_image_that_lacks_a_file_that_the_dockerfile_copies_from_a_folder_other_than_spark_is_refused(self) -> None:
        module = self.module(**{self.flag: "1"})
        tree = TREE + f"100644 blob {SHA_Z}\tfeatures/signal_validity.py\n"
        dockerfile = DOCKERFILE + "COPY features/signal_validity.py /opt/jobs/features/signal_validity.py\n"
        for label, files, accepted in (
            ("the file is missing", IMAGE_FILES, False),
            ("the file is there", IMAGE_FILES + f"{SHA_Z} features/signal_validity.py\n", True),
        ):
            with self.subTest(case=label):
                ignore = DOCKERIGNORE + "!features/signal_validity.py\n"
                reference, calls, record, _ = self.image_run(
                    module, given=True, answer=self.inspected(), files=files, tree=tree, dockerfile=dockerfile, dockerignore=ignore
                )
                self.assertEqual(accepted, reference is not None)
                self.assertTrue(self.makes_no_tag(calls))
                self.assertEqual(accepted, self.passed(record, "image source"))

    def test_a_file_that_the_docker_ignore_file_leaves_out_is_not_in_the_image_that_the_run_accepts(self) -> None:
        module = self.module(**{self.flag: "1"})
        without_x = f"{SHA_Y} spark/silver/y.py\n{SHA_Z} scripts/stack/nessie.py\n"
        for label, files, ignore, accepted in (
            ("the file is left out and the image lacks it", without_x, DOCKERIGNORE + "spark/jobs/x.py\n", True),
            ("the file is left out and the image holds it", IMAGE_FILES, DOCKERIGNORE + "spark/jobs/x.py\n", False),
            ("the file is not left out and the image lacks it", without_x, DOCKERIGNORE, False),
            ("a rule of a form that is not read", without_x, DOCKERIGNORE + "spark/jobs/*.py\n", False),
        ):
            with self.subTest(case=label):
                reference, _, record, _ = self.image_run(module, given=True, answer=self.inspected(), files=files, dockerignore=ignore)
                self.assertEqual(accepted, reference is not None)
                self.assertEqual(accepted, self.passed(record, "image source"))

    def test_the_docker_ignore_file_is_read_as_docker_reads_it_before_the_run_accepts_an_image(self) -> None:
        module = self.module(**{self.flag: "1"})
        without_x = f"{SHA_Y} spark/silver/y.py\n{SHA_Z} scripts/stack/nessie.py\n"
        for label, files, ignore, accepted in (
            ("a hash after a space is a rule of a form that is not read", IMAGE_FILES, DOCKERIGNORE + " #*/drop.py\n", False),
            ("a hash after a tab is a rule of a form that is not read", IMAGE_FILES, DOCKERIGNORE + "\t#spark/jobs/*.py\n", False),
            ("a hash in the first column is a comment", IMAGE_FILES, DOCKERIGNORE + "#*/drop.py\n", True),
            ("a mark before the rule leaves the file out and the image holds it", IMAGE_FILES, "﻿spark/jobs/x.py\n", False),
            ("a mark before the rule leaves the file out and the image lacks it", without_x, "﻿spark/jobs/x.py\n", True),
            ("a mark alone on the first line changes no rule", without_x, "﻿\nspark/jobs/x.py\n", True),
            ("a mark before a comment is a comment", IMAGE_FILES, "﻿# spark/jobs/x.py\n", True),
            ("line ends of a carriage return and a line feed change no rule", without_x, DOCKERIGNORE.replace("\n", "\r\n") + "spark/jobs/x.py\r\n", True),
        ):
            with self.subTest(case=label):
                reference, _, record, _ = self.image_run(module, given=True, answer=self.inspected(), files=files, dockerignore=ignore)
                self.assertEqual(accepted, reference is not None)
                self.assertEqual(accepted, self.passed(record, "image source"))

    def test_a_given_image_with_the_recorded_id_but_other_files_than_the_commit_is_refused(self) -> None:
        module = self.module(**{self.flag: "1"})
        for label, files in (
            ("a file that differs", IMAGE_FILES.replace(SHA_Y, "f6" * 20)),
            ("a file that the commit does not hold", IMAGE_FILES + f"{SHA_X} spark/jobs/extra.py\n"),
            ("a job file that is missing", f"{SHA_X} spark/jobs/x.py\n"),
            ("no listing", ""),
        ):
            with self.subTest(case=label):
                reference, calls, record, _ = self.image_run(module, given=True, answer=self.inspected(), files=files)
                self.assertIsNone(reference)
                self.assertTrue(self.makes_no_tag(calls))
                self.assertFalse(self.passed(record, "image source"))

    def test_a_given_image_whose_files_cannot_be_read_or_whose_commit_cannot_be_listed_is_refused(self) -> None:
        module = self.module(**{self.flag: "1"})
        for failing in ("probe", "tree", "dockerfile", "dockerignore"):
            with self.subTest(failing=failing):

                def code(args: list[str], failing: str = failing) -> int:
                    probed = args[:1] == ["run"] and args[-1] == host_mode.SOURCE_SCRIPT
                    named = {"dockerfile": "HEAD:spark/Dockerfile", "dockerignore": "HEAD:spark/Dockerfile.dockerignore"}.get(failing)
                    return (
                        1 if (failing == "probe" and probed) or (failing == "tree" and "ls-tree" in args) or (named is not None and args[-1:] == [named]) else 0
                    )

                reference, _, record, _ = self.image_run(module, given=True, answer=self.inspected(), code=code)
                self.assertIsNone(reference)
                self.assertFalse(self.passed(record, "image source"))

    def test_the_services_start_the_verified_image_through_compose_with_no_pull_in_the_spark_slot(self) -> None:
        module = self.module(**{self.flag: "1"})
        calls = Calls()
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
            stack = self.written_stack(module, folder)
            stack.image = IMAGE_ID
            self.assertTrue(module.image_starts(stack, stack.record))
        ((_, command, _),) = calls.jobs()
        self.assertIn("compose", [command[0], *command[:1]])
        self.assertEqual("never", command[command.index("--pull") + 1])
        self.assertIn("run", command)
        self.assertTrue(self.makes_no_tag(calls))
        self.assertTrue(self.passed(stack.record, module.IMAGE_STARTS_CASE))

    def test_a_compose_that_refuses_the_bare_image_id_fails_the_run_at_that_step_with_no_tag_and_no_case(self) -> None:
        module = self.module(**{self.flag: "1"})
        calls = Calls(code=lambda args: 1 if "--pull" in args else 0)
        with tempfile.TemporaryDirectory(prefix="host_runner_") as folder, calls.patches(module):
            stack = self.written_stack(module, folder)
            stack.image = IMAGE_ID
            self.assertFalse(module.image_starts(stack, stack.record))
        self.assertFalse(self.passed(stack.record, module.IMAGE_STARTS_CASE))
        self.assertTrue(self.makes_no_tag(calls))
        self.assertEqual(1, len(calls.jobs()))
        # The run stops there: the step's answer guards the first service and every case.
        function = next(node for node in ast.walk(ast.parse(self.source())) if isinstance(node, ast.FunctionDef) and node.name == "run_local")
        guards = [
            node
            for node in ast.walk(function)
            if isinstance(node, ast.If) and "image_starts(" in ast.unparse(node.test) and [ast.unparse(item) for item in node.body] == ["return"]
        ]
        self.assertEqual(1, len(guards))
        start = min(node.lineno for node in ast.walk(function) if isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "up")
        self.assertLess(guards[0].lineno, start)
        self.assertNotIn("image tag", ast.unparse(ast.parse(self.source())))

    def checkout_with(self, folder: str, files: dict[str, bytes] | None = None, *, listed: dict[str, bytes] | None = None, manifest: bool = True) -> Path:
        """A host checkout: the files on disk (``files``), the files that the source manifest lists with their SHA-256 (``listed``, the files on disk by
        default), and no Git history."""
        root = Path(folder) / "checkout"
        disk = CHECKOUT_FILES if files is None else files
        for name, data in disk.items():
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_bytes(data)
        if manifest:
            digests = {name: hashlib.sha256(data).hexdigest() for name, data in (disk if listed is None else listed).items()}
            (root / "runner_manifest.json").write_text(json.dumps({"commit": "a" * 40, "files": digests}))
        return root

    def host_image_run(self, module: ModuleType, build_checkout: Any, files: str = CHECKOUT_IMAGE_FILES) -> tuple[str | None, Calls, run_minimal.MinimalRecord]:
        """``prepare_image`` of a host run whose checkout has no Git history: every ``git`` call exits 128, and the checkout is the one that ``build_checkout``
        makes in a scratch folder."""

        def answer(args: list[str]) -> Any:
            if args[:2] == ["image", "inspect"]:
                return f"{IMAGE_ID}\n"
            return ""

        reference, calls, record, _ = self.image_run(
            module, given=True, answer=answer, code=lambda args: 128 if args[:1] == ["-C"] else 0, files=files, host=True, checkout=build_checkout
        )
        return reference, calls, record

    def test_a_host_checkout_with_no_git_history_gives_the_files_of_the_commit_from_its_manifest(self) -> None:
        module = self.module(**{self.flag: "1"})
        reference, calls, record = self.host_image_run(module, self.checkout_with)
        self.assertEqual(IMAGE_ID, reference)
        self.assertEqual([], [program for program, _, _ in calls.items if program == "git"])
        self.assertTrue(self.passed(record, "image source"))
        self.assertTrue(self.makes_no_tag(calls))
        self.assertEqual(1, len([args for _, args, _ in calls.items if args[:1] == ["run"]]))

    def test_a_host_checkout_whose_files_or_manifest_do_not_agree_gives_no_image(self) -> None:
        module = self.module(**{self.flag: "1"})
        changed = {**CHECKOUT_FILES, "spark/jobs/x.py": b"x = 'edited on the host'\n"}
        cases = {
            "a file differs from its manifest digest": lambda folder: self.checkout_with(folder, changed, listed=CHECKOUT_FILES),
            "the Dockerfile differs from its manifest digest": lambda folder: self.checkout_with(
                folder, {**CHECKOUT_FILES, "spark/Dockerfile": CHECKOUT_FILES["spark/Dockerfile"] + b"# x\n"}, listed=CHECKOUT_FILES
            ),
            "a copied file is not listed": lambda folder: self.checkout_with(
                folder, listed={name: data for name, data in CHECKOUT_FILES.items() if name != "spark/silver/y.py"}
            ),
            "the Dockerfile is not listed": lambda folder: self.checkout_with(
                folder, listed={n: d for n, d in CHECKOUT_FILES.items() if n != "spark/Dockerfile"}
            ),
            "a listed file is gone": lambda folder: self.checkout_with(
                folder, {n: d for n, d in CHECKOUT_FILES.items() if n != "spark/silver/y.py"}, listed=CHECKOUT_FILES
            ),
            "there is no manifest": lambda folder: self.checkout_with(folder, manifest=False),
        }
        for label, build in cases.items():
            with self.subTest(case=label):
                reference, calls, record = self.host_image_run(module, build)
                self.assertIsNone(reference)
                self.assertEqual([], [program for program, _, _ in calls.items if program == "git"])
                self.assertTrue(self.makes_no_tag(calls))
                self.assertFalse(self.passed(record, "image source"))

    def test_a_file_of_the_host_checkout_that_is_a_link_gives_no_image(self) -> None:
        module = self.module(**{self.flag: "1"})

        def build(folder: str) -> Path:
            root = self.checkout_with(folder)
            outside = Path(folder) / "outside.py"
            outside.write_bytes(CHECKOUT_FILES["spark/jobs/x.py"])
            (root / "spark" / "jobs" / "x.py").unlink()
            (root / "spark" / "jobs" / "x.py").symlink_to(outside)
            return root

        reference, _, record = self.host_image_run(module, build)
        self.assertIsNone(reference)
        self.assertFalse(self.passed(record, "image source"))

    def test_a_host_image_that_holds_other_files_than_the_manifest_lists_is_refused_whatever_the_checkout_says(self) -> None:
        module = self.module(**{self.flag: "1"})
        for label, files in (
            ("a file that differs", CHECKOUT_IMAGE_FILES.replace(blob_of(CHECKOUT_FILES["spark/jobs/x.py"]), SHA_X)),
            ("a file that the commit does not hold", CHECKOUT_IMAGE_FILES + f"{SHA_X} spark/jobs/extra.py\n"),
            ("a file that is missing", "".join(line for line in CHECKOUT_IMAGE_FILES.splitlines(keepends=True) if "nessie" not in line)),
            ("no listing", ""),
        ):
            with self.subTest(case=label):
                reference, _, record = self.host_image_run(module, self.checkout_with, files)
                self.assertIsNone(reference)
                self.assertFalse(self.passed(record, "image source"))

    def passed(self, record: Any, case: str) -> bool:
        (observation,) = [item for item in record.observations if item.case == case]
        return bool(observation.passed)

    def test_the_record_holds_only_booleans_of_the_image_check_and_never_the_id_a_file_name_or_a_file_id(self) -> None:
        module = self.module(**{self.flag: "1"})
        for files in (IMAGE_FILES, IMAGE_FILES.replace(SHA_Y, "f6" * 20)):
            _, _, record, _ = self.image_run(module, given=True, answer=self.inspected(), files=files)
            text = " ".join(item.observed for item in record.observations) + " " + str(record.environment)
            for private in (IMAGE_ID, "ab" * 32, SHA_X, SHA_Y, SHA_Z, "f6" * 20, "spark/jobs", "x.py", "nessie.py"):
                self.assertNotIn(private, text)
            literals = run_minimal.literals_of(record.sources)
            self.assertEqual([], [item.case for item in record.observations if not {item.case, item.step, item.expected} <= literals])
        self.assertIn("the image files are the files of the commit", observed(record, "image source"))

    def test_the_header_of_the_runner_promises_no_raw_image_id_and_names_the_check_of_the_files(self) -> None:
        text = self.source()
        header = text[: text.index("from __future__")]
        self.assertNotIn("spark_image_id", header)
        self.assertNotIn("spark_image_id", text)
        self.assertIn("SPARK_IMAGE_ID", header)
        self.assertIn("/opt/jobs", header)
        self.assertIn("Boolean", header)
        self.assertNotIn("makes its own tag from the ID", header)

    def test_the_two_accepted_limits_of_the_host_mode_are_in_the_header_and_in_the_limits_of_the_host_record(self) -> None:
        text = self.source()
        header = " ".join(text[: text.index("from __future__")].split())
        limits = (
            "a call to Nessie can finish up to about one socket timeout after the run deadline",
            "a very slow read of an environment file can let Spark start with a memory cap that was computed before the read",
        )
        start = re.search(r"record\.limits = \[", text)
        self.assertIsNotNone(start)
        host_branch = text[start.start() :] if start else ""
        for limit in limits:
            with self.subTest(limit=limit):
                self.assertIn(limit, header)
                self.assertEqual(1, len(re.findall(rf'record\.limits\.append\(\s*"{re.escape(limit)}"', host_branch)))
                self.assertLess(host_branch.index("if HOST:"), host_branch.index(limit))
                self.assertLess(host_branch.index(limit), host_branch.index("else:"))

    def extra(self) -> tuple[Any, ...]:
        extra = (Path("/no/such/extra"),)
        return (*extra, read_candidates(CANDIDATES_FILE)) if self.NAME == "silver_signals" else extra

    def development_cases(self, module: ModuleType) -> Any:
        """The development data check of the signals run answers from a pinned table that holds exactly its cases, which are development ones."""
        return mock.patch.object(run_data, "pinned_cases", lambda _: (frozenset(module.CASES), frozenset(module.CASES)))

    def main_run(self, module: ModuleType, *patches: Any) -> tuple[int, dict[str, Any], list[list[str]], Path]:
        """``main`` with the host settings and the pinned files not there, Docker stood in and no real port (the allocation is a stand-in, any socket fails the
        test): the exit code, the record, the commands and the run folder."""
        private_tempdir(self)
        calls = Calls(lambda _: "")
        ports = iter(range(60001, 60100))
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="host_main_")))
        (root / "compose").symlink_to(ROOT / "compose")
        with (
            mock.patch.dict(os.environ, clean_environment(**{self.flag: "1"}, LANDED_CACHE="/cache", **self.given_image()), clear=True),
            calls.patches(module),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(module, "ROOT", root),
            mock.patch.object(module, "checkout_state", lambda *_: ("a" * 40, "b" * 64)),
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN_HEX)),
            mock.patch.object(module, "free_port", lambda taken: next(ports)),
            mock.patch.object(module.socket, "socket", forbidden),
            self.development_cases(module),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
            contextlib.ExitStack() as stack,
        ):
            for patch in patches:
                stack.enter_context(patch)
            code = module.main()
        (folder,) = (root / "runs").iterdir()
        return code, json.loads((folder / "record.json").read_text()), [args for _, args, _ in calls.items], folder

    def drive_local(self, module: ModuleType, refused_command: Callable[[list[str]], bool]) -> tuple[int, dict[str, Any], list[str], Engine, Path]:
        """A local ``main`` that builds its image, with the pinned files and the cases stood in and a Docker engine stand-in: the exit code, the record, the
        names that a command gave before the registry held them, what the engine holds at the end and the run folder."""
        private_tempdir(self)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="host_drive_")))
        (root / "compose").symlink_to(ROOT / "compose")
        held = SlotEngine()
        self.engine = held
        unregistered: list[str] = []

        def registered() -> set[str]:
            (path,) = (root / "runs").glob(f"*/{run_registry.REGISTRY_FILE}")
            return {line["name"] for line in map(json.loads, path.read_text().splitlines()) if line["event"] == "add"}

        def answer(words: list[str]) -> int:
            names = [words[words.index(flag) + 1] for flag in ("--name", "--tag") if flag in words and words[words.index(flag) + 1] != SLOT_NAME]
            names += [words[-1]] if words[:2] == ["volume", "create"] else []
            if "--project-name" in words and "up" in words:
                names.append(f"{words[words.index('--project-name') + 1]}-{words[-1]}-1")
            unregistered.extend(name for name in names if name not in registered())
            failing = refused_command(words)
            launched()
            made_by(held, words, root / "runs", failing)
            return 1 if failing else 0

        def command(program: str, args: Any, **_: Any) -> Any:
            if "stat" in args:
                answer(list(args))
                return mock.Mock(returncode=0, stdout="10000:10001 400\n", stderr="")
            if held.slot_command(list(args)) or args[:1] in (["ps"], ["rm"], ["stop"]) or list(args[1:2]) in (["ls"], ["inspect"], ["rm"]):
                launched()
                code, out = held(list(args))
                return mock.Mock(returncode=code, stdout=out, stderr="")
            return mock.Mock(returncode=answer(list(args)), stdout="", stderr="")

        def cases(run: Any) -> None:
            """The cases stood in: a one-off of each Spark service, and then the volumes that only a one-off makes are there."""
            run.stack.job(["-m", "spark.jobs.bronze_decode"])
            run.stack.job(["-m", "spark.jobs.silver_signals", "build"])
            (path,) = (root / "runs").glob(f"*/{run_registry.REGISTRY_FILE}")
            for line in run_registry.read_lines(path):
                if line["event"] == "add" and line["kind"] == "volume" and any(word in line["name"] for word in ("_spark_", "_workload_access_")):
                    held.add("volume", line["name"], line["label"])
            run.record.check("merge of the verified hash", "control", "the branch is still at the hash that the verify checked, so that the merge takes that "
                             "commit and no other", True)  # fmt: skip

        pinned = {"files": {case: {"sha256": "a" * 64, "source": str(root)} for case in module.CASES}, "paths": {"SHA256SUMS.txt": root}}
        release = json.loads(module.RELEASE_FILE.read_text())
        clinical = next(item["sha256"] for item in release["tables"] if item["key"].endswith("clinical_data.csv"))
        (root / "cache").mkdir()
        (root / "cache" / "clinical_data.csv").write_text("x")
        with (
            mock.patch.dict(os.environ, clean_environment(LANDED_CACHE=str(root / "cache")), clear=True),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(module, "ROOT", root),
            mock.patch.object(module, "checkout_state", lambda *_: ("a" * 40, "b" * 64)),
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN_HEX)),
            mock.patch.object(module, "free_port", lambda taken: 64001 + len(taken)),
            mock.patch.object(module, "run_command", command),
            mock.patch.object(module, "run_discarding_output", lambda program, args, **_: answer(list(args))),
            mock.patch.object(module, "preflight", lambda *_, **__: (pinned["files"], pinned["paths"])),
            mock.patch.object(module, "file_sha256", lambda _: clinical),
            # The pressure series run reads its clinical rows itself, and the signals run has the shared development data check.
            mock.patch.object(module, "clinical_rows", lambda *_: [["908", "1", "1", "2"]] * len(module.CASES), create=True),
            mock.patch.object(module, "development_flag", lambda _: True, create=True),
            self.development_cases(module),
            mock.patch.object(module, "land_files", lambda *_: 0),
            mock.patch.object(module, "cases", cases),
            mock.patch.object(module.NessieClient, "initialise", lambda *_: True),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            code = module.main()
        (folder,) = (root / "runs").iterdir()
        return code, json.loads((folder / "record.json").read_text()), unregistered, held, folder

    def test_a_local_run_registers_each_resource_before_its_command_and_a_clean_run_passes_its_read_back(self) -> None:
        module = self.module()
        code, record, unregistered, held, folder = self.drive_local(module, lambda _: False)
        self.assertEqual([], unregistered)
        self.assertEqual((0, "pass", run_minimal.CLEAN), (code, record["outcome"], record["cleanup"]), record["observations"])
        self.assertEqual({}, {key: labels for key, labels in held.held.items() if key[0] != "image"})
        self.assertEqual({"image"}, {kind for kind, _ in held.held}, "the run's image tag stays: a run removes none")
        self.assertNotIn(RUN_HEX, (folder / "record.json").read_text() + (folder / "log.txt").read_text())

    def test_a_first_service_that_fails_is_a_failing_run_whose_proved_resources_are_removed(self) -> None:
        module = self.module()
        code, record, unregistered, held, folder = self.drive_local(module, lambda words: "up" in words)
        self.assertEqual([], unregistered)
        self.assertEqual((1, "fail"), (code, record["outcome"]))
        self.assertEqual({}, {key: labels for key, labels in held.held.items() if key[0] != "image"}, "what the stand-in engine holds after the run")
        entries = run_registry.Registry.load(folder / run_registry.REGISTRY_FILE)
        self.assertIn(f"{run_registry.RUN_LABEL}={entries.run}", [entry.label for entry in entries.entries("image")])

    def test_a_setup_that_fails_before_the_first_service_removes_the_scratch_folder_and_the_read_back_says_clean(self) -> None:
        module = self.module(**{self.flag: "1"})
        failures = {
            "no free port": mock.patch.object(module, "free_port", mock.Mock(side_effect=RuntimeError("no free port"))),
            "no compose copy": mock.patch.object(module.shutil, "copytree", mock.Mock(side_effect=OSError("disk"))),
        }
        for label, failure in failures.items():
            with self.subTest(case=label):
                code, record, _, folder = self.main_run(module, failure)
                self.assertEqual((1, "fail", run_minimal.CLEAN), (code, record["outcome"], record["cleanup"]), record["observations"])
                registry = run_registry.Registry.load(folder / run_registry.REGISTRY_FILE)
                self.assertTrue(registry.entries("folder"))
                self.assertEqual([], [entry.name for entry in registry.entries("folder") if Path(entry.name).exists()])

    def test_a_preflight_refusal_removes_no_image_builds_none_and_every_call_has_the_environment(self) -> None:
        module = self.module(**{self.flag: "1"})

        def refusing(record: run_minimal.MinimalRecord, *_: Any) -> None:
            record.check("preflight", "setup", "the Docker daemon answers", False)

        code, record, commands, folder = self.main_run(module, mock.patch.object(module, "preflight", refusing))
        self.assertEqual((1, run_minimal.CLEAN), (code, record["cleanup"]), record["observations"])
        words = [" ".join(args) for args in commands]
        self.assertFalse(any(line.startswith(("rmi", "image rm", "build", "image tag", "image inspect", "volume create", "run ")) for line in words))
        self.assertEqual([], run_registry.Registry.load(folder / run_registry.REGISTRY_FILE).entries("image"))


class HypotensionHostMinimal(HostMinimalCase):
    NAME = "silver_hypotension"


class SignalsHostMinimal(HostMinimalCase):
    NAME = "silver_signals"

    def candidates_run(self, read: Callable[[Any], list[Any]]) -> tuple[int, dict[str, Any], list[tuple[Any, ...]]]:
        """``main`` with the candidate list read by ``read`` and the setup and cases stood in: the exit code, the record and the arguments of each run."""
        module = self.module(**{self.flag: "1"})
        started: list[tuple[Any, ...]] = []

        def run_local(run: Any, *given: Any) -> None:
            started.append(given)
            run.record.check("the case files", "setup", "the run uses no other case", True)

        patches = (mock.patch.object(module, "read_candidates", read), mock.patch.object(module, "run_local", run_local))
        code, record, _, _ = self.main_run(module, *patches)
        return code, record, started

    def test_a_candidate_list_that_cannot_be_read_fails_the_run_and_starts_none(self) -> None:
        for error in (OSError("/no/such/candidates.tsv"), ValueError("a line of another form")):
            with self.subTest(error=type(error).__name__):
                code, record, started = self.candidates_run(mock.Mock(side_effect=error))
                self.assertEqual((1, "fail", []), (code, record["outcome"], started), record["observations"])
                self.assertEqual(["the fixed-sample candidate list is read"], [item["case"] for item in record["observations"] if not item["passed"]])
                self.assertNotIn(str(error), json.dumps(record))

    def test_main_reads_the_candidate_list_once_and_hands_that_list_to_the_run(self) -> None:
        tracked = read_candidates(CANDIDATES_FILE)
        read = mock.Mock(return_value=tracked)
        _, record, started = self.candidates_run(read)
        self.assertEqual(1, read.call_count, record["observations"])
        (given,) = started
        self.assertIn(tracked, given)


del HostMinimalCase

if __name__ == "__main__":
    unittest.main()

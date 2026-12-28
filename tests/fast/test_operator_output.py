"""Every operator output boundary of a failure shows fixed text or closed codes only, and the details go to a local file.

The boundary (lead rule E3, Dec 5 2026): the failure output of every operator command in ``scripts/stack``, ``scripts/infra``, ``scripts/evidence``,
``scripts/ingestion``, ``scripts/images`` and ``scripts/sample``, of the replay service, and of the Dagster ops: each command's standard error and the
exceptions that leave it, each op's failure event, its metadata and its log lines. A child's standard error is never forwarded, and a child's standard output
only as the product of a command that succeeded. The Spark jobs are covered where they are launched (``scripts/stack/spark_run.py``, the record and table
checks one-offs), because the launcher never forwards their errors. Success output that is the command's product (run IDs, counts, recorded paths, the
teardown's confirmations), usage lines and the developer tools of ``scripts/quality`` stay as they are.

Each case runs a real entry point with one synthetic marker (``MARKER``, and ``FIGURE`` for a number such as an exit value or a count) in every input that the
failure is about: a configured name, a typed name, a path, a child's errors and its exit value. It fails when the marker reaches any output or event.

Failure modes listed before the code (Dec 5 2026, round 3 of the error classes):

1. A launcher forwards a child's standard error, which names a configured network, a path or a reply.
2. A Dagster failure event, its metadata or a log line holds an exit value, a folder count or a digest of a Silver, Gold or label table, which changes
   when a clinical outcome changes (the held-out sealing rule).
3. An exception that leaves a command or a resource holds a tool's exit value, a configured name or a path, and Dagster or Python prints it.
4. A refusal names a configured group, service, namespace or file, or a key of a reply, because its text is built from them.
5. A failure whose reasons name paths prints them, or an unreadable file escapes as a traceback that names its path.
6. A refusal that the README describes with a closed code shows other text.
7. An exception that nothing catches leaves a command, and Python prints its traceback with the exception's text: a binding file's key, a path or a reply.
8. A case writes into the repository's runs folder or the real home folder (the local state folder of Terraform), so it is no test of a stand-in.

Lead rule E4 (Dec 5 2026, round 4, structural; for the owner's review) closes the class "the boundaries and the entry points are listed by hand":

1. The test finds the entry points itself (``scanned_entry_points`` and ``scanned_ops``): every module under the operator folders and ``replay/service`` with
   a ``__main__`` block, every subcommand of their parsers, ``spark/launcher.py`` and every Dagster op of ``orchestration/surgical_risk``. An entry point with
   no drive fails; ``SKIPPED`` holds a reason for each skip and is itself tested to be short and current. The project declares no console entry point, and
   a test fails when ``pyproject.toml`` gains one, since the scan does not read them.
2. Each case first asserts that it reached the call that fails (a sentinel at it), then checks the output, and runs in a real temporary folder, never one
   reached through a link.
3. A process that handles project data (the Spark jobs, the Dagster ops, the replay service, the ingestion checks and the record load) keeps in its local
   files only fixed codes and its own observations, never a child's output or an exception's text. The kept files of Terraform, Ansible and the AWS command
   line under ``scripts/infra`` (``terraform_*_failure.txt``, ``apply_output.txt``, ``storage_*``, the Ansible output, ``runs/raw_errors``,
   ``destroy_apply.txt``) stay the debugging copy: private operational files that hold no project data (lead, Dec 5 2026).
4. No value that changes with a test-set outcome reaches a Dagster record, tag, metadata or exported run record: no digest of a Silver, Gold or label
   table, split or model. The checksums of the publisher's unchanged public input files and of the manifests that list them may appear in manifests, run
   configuration and success output (the owner's provenance exception, Dec 5 2026): the record load keeps the manifest digest there, and no tag or log line
   repeats it, since the run configuration already names it.

Failure modes listed before the code (round 4):

9. A command, subcommand or op that the hand-written list misses shows a value, so each review finds another one.
10. A case asserts that nothing leaked from a call it never reached: a symlinked temporary root refused early, before the call that leaks.
11. A kept file of a data process holds a child's output or an exception's text, which can name a path, a value of the data or a reply.
12. A Dagster log line or failure event holds a staging folder count, a branch or a hash, or a tag repeats the manifest digest of the run configuration.
13. A notice is shown on a failure with its value slots filled: a source key, a count, a position or a digest.
14. A wait for memory shows the configured group and the memory figures; a refused intake still shows the name of a secret it placed before.
"""

from __future__ import annotations

import ast
import contextlib
import dataclasses
import http.client
import importlib
import importlib.util
import io
import json
import os
import sys
import tempfile
import time
import tomllib
import traceback
import types
import unittest
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from orchestration.surgical_risk import concurrency
from scripts import operator_output, results
from scripts.evidence import export as evidence_export
from scripts.evidence import verify as evidence_verify
from scripts.infra import local_state
from scripts.ingestion import store, table_checks
from scripts.ingestion.notice import Code, Notice, describe_error, render
from scripts.process import CompletedProcess
from scripts.project_config import ROOT
from scripts.quality.repo_checks import line_privacy
from scripts.stack import admission, groups, k3s_limits, spark_run, spark_slot
from scripts.stack.admission import EXIT_WAIT
from spark import table_checks as table_rules
from tests.fast import test_group_resource as group_resource
from tests.fast.test_groups import GOOD
from tests.fast.test_refusal_advice import load_record_document
from tests.fast.test_terraform_wrapper import RUN
from tests.slow.test_replay_observe_command import stand_ins

MARKER = "zq_marker_7319"
# The marker of what a child program, a service or a job replies: it holds ``MARKER``, so no screen may show it either, and no kept file of a data process may
# hold it (lead rule E4, item 3). A kept file may hold a configured or typed name, which the command line or the configuration gave.
REPLY_MARKER = f"{MARKER}_reply"
FIGURE = 48173


@contextlib.contextmanager
def captured() -> Iterator[tuple[io.StringIO, io.StringIO]]:
    with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
        yield out, err


class Marked(unittest.TestCase):
    """A case with a local folder for the kept files and the check that no marker reached what an operator sees."""

    def setUp(self) -> None:
        # The real path: a root through a link (macOS's /var is one) makes a command refuse its output path before the call that the case is about.
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix=f"{MARKER}_"))).resolve()
        self.assertEqual(self.folder, Path(os.path.realpath(self.folder)))
        self.local = self.folder / "local"
        self.enterContext(mock.patch.object(operator_output, "LOCAL_FOLDER", self.local))

    def assertHidden(self, *shown: object) -> None:
        for text in shown:
            self.assertNotIn(MARKER, str(text))
            self.assertNotIn(str(FIGURE), str(text))
            self.assertNotIn(MARK, str(text))

    def kept(self, name: str) -> str:
        return (self.local / name).read_text()


class SparkRunOutput(Marked):
    """``scripts/stack/spark_run.py``: a failed create or a failed job shows fixed advice; the local file keeps the launcher's own observations (the exit
    status and whether each stream held text), never the child's output (lead rule E4, item 3)."""

    def assertKeptObservations(self, row: str = "exited_1") -> None:
        self.assertEqual(f"{row}\n", self.kept("spark_run_output.txt"), "the kept file holds the row's code alone")

    def launch(self, docker: Callable[[Sequence[str], float], CompletedProcess[str]]) -> tuple[int, str, str]:
        (self.folder / "limits.yml").write_text(GOOD)
        settings = groups.Settings(compose_directory=self.folder, project=f"{MARKER}_stack")
        with (
            mock.patch.object(spark_run, "settings_from_environment", return_value=settings),
            mock.patch.object(spark_slot, "local_docker", return_value=docker),
            captured() as (out, err),
        ):
            code = spark_run.main(["table_checks"], running=lambda _: ())
        return code, out.getvalue(), err.getvalue()

    def test_a_create_that_compose_refused_shows_fixed_advice_and_keeps_the_errors(self) -> None:
        def refused(words: Sequence[str], _timeout: float) -> CompletedProcess[str]:
            if list(words[:2]) == ["container", "ls"]:
                return CompletedProcess(list(words), 0, "", "")
            return CompletedProcess(list(words), 1, "", f"network {MARKER} not found\n")

        code, out, err = self.launch(refused)
        # The refused create is a reply that is no whole reply of the table at the status 1: the invalid row, at the status of the process (rule E9.9 d).
        self.assertEqual((1, "", results.line("reply_invalid")), (code, out, err))
        self.assertKeptObservations("reply_invalid")

    def test_a_job_that_failed_shows_fixed_advice_and_never_its_output(self) -> None:
        class Engine:
            owner: str | None = None

            def __call__(self, words: Sequence[str], _timeout: float) -> CompletedProcess[str]:
                if list(words[:2]) == ["container", "ls"]:
                    return CompletedProcess(list(words), 0, "" if self.owner is None else f"{'e7' * 32}|exited|{self.owner}\n", "")
                if "run" in words:
                    self.owner = words[words.index("--label") + 1].split("=", 1)[1]
                    return CompletedProcess(list(words), 7, f"{MARKER} rows {FIGURE}\n", f"{MARKER} failed at {FIGURE}\n")
                self.owner = None
                return CompletedProcess(list(words), 0, "", "")

        code, out, err = self.launch(Engine())
        # A status that the table does not name stays the command's status, and a reply that is no whole reply is the invalid row at that status.
        self.assertEqual((7, "", results.line("reply_invalid")), (code, out, err))
        self.assertKeptObservations("reply_invalid")

    def test_a_job_that_succeeded_with_a_container_left_fails_with_the_closed_code_of_the_readme(self) -> None:
        class Left:
            owner: str | None = None

            def __call__(self, words: Sequence[str], _timeout: float) -> CompletedProcess[str]:
                if list(words[:2]) == ["container", "ls"]:
                    return CompletedProcess(list(words), 0, "" if self.owner is None else f"{'e7' * 32}|exited|{self.owner}\n", "")
                if "run" in words:
                    self.owner = words[words.index("--label") + 1].split("=", 1)[1]
                    return CompletedProcess(list(words), 0, "fixed synthetic job result\n", results.line("exited_0"))
                return CompletedProcess(list(words), 1, "", f"{MARKER} remove reply\n")

        code, out, err = self.launch(Left())
        self.assertEqual((1, ""), (code, out), "a launch whose cleanup is not clean fails, whatever its job returned")
        self.assertIn("[spark_slot_left]", err)
        self.assertHidden(err)


class GroupCommandOutput(Marked):
    """``make group-up`` and the admission check: no configured group and no exit value of a tool reaches the refusal."""

    def test_a_group_with_aistor_and_no_readiness_record_names_no_configured_group(self) -> None:
        (self.folder / "compose.yml").write_text("name: synthetic\n")
        (self.folder / "limits.yml").write_text(GOOD.replace("batch_worker", "aistor").replace("group: batch", f"group: {MARKER}"))
        with captured() as (out, err):
            code = groups.main(["up", MARKER, "--compose-directory", str(self.folder), "--available-mib", "150000"])
        self.assertEqual((1, results.line("readiness_records_missing")), (code, err.getvalue()))
        self.assertHidden(out.getvalue(), err.getvalue())

    def test_a_failed_docker_read_of_the_admission_check_shows_no_exit_value(self) -> None:
        limits = self.folder / "limits.yml"
        limits.write_text(GOOD)
        failed = CompletedProcess(["docker"], FIGURE, "", f"{MARKER} daemon reply")
        with mock.patch.object(admission, "run_command", return_value=failed), captured() as (out, err):
            code = admission.main(["batch", "--limits", str(limits), "--available-mib", "150000"])
        self.assertEqual((1, ""), (code, out.getvalue()))
        self.assertEqual("cannot list the running services: docker ps failed; state them with --running\n", err.getvalue())

    def test_a_chart_that_does_not_match_shows_fixed_advice_and_keeps_its_problems(self) -> None:
        with (
            mock.patch.object(sys, "argv", ["k3s_limits", "check-chart"]),
            mock.patch.object(sys, "stdin", io.StringIO(f"{MARKER}: {{enabled: true}}\n")),
            captured() as (out, err),
        ):
            code = k3s_limits.main()
        self.assertEqual((1, ""), (code, out.getvalue()))
        self.assertEqual(
            "k3s limits: the chart's values do not agree with the limits file and the tracked values\n",
            err.getvalue(),
        )
        self.assertEqual("k3s_chart_setting_missing\nk3s_chart_workload_not_set\n", self.kept("k3s_chart_problems.txt"), "one code for each kind")


class DagsterTagOutput(Marked):
    """The Dagster job tags, read when the code location loads: a limits file that cannot be judged names no service and no file."""

    def test_a_limits_file_that_cannot_be_judged_names_no_service_and_no_file(self) -> None:
        for text in (f"services:\n  {MARKER}: {{group: batch_bronze, memory_limit_mib: missing}}\n", "services: []\n", ": [", "services: {}\n"):
            with self.subTest(text=text):
                path = self.folder / f"{MARKER}.yml"
                path.write_text(text)
                with self.assertRaises(concurrency.ConcurrencyError) as raised:
                    concurrency.job_tags("table_checks_job", path, environment={})
                self.assertHidden(str(raised.exception), describe_error(raised.exception))


class ReplayOutput(Marked):
    """The replay service: a refused start writes no configured path to its log."""

    def test_a_refused_start_names_no_configured_path(self) -> None:
        inbox = self.folder / MARKER
        with mock.patch.dict(sys.modules, stand_ins()), captured() as (out, err):
            replay = importlib.import_module("replay.service.__main__")
            code = replay.main(["serve", "--inbox", str(inbox), "--state", str(inbox)])
        self.assertEqual((2, "", results.line("replay_health_file_in_inbox")), (code, out.getvalue(), err.getvalue()))


class EvidenceOutput(Marked):
    """``make evidence-export`` and ``make evidence-verify``: the reasons, which name paths, go to the run's folder; the screen shows fixed advice."""

    def run_folder(self) -> Path:
        folder = self.folder / "runs" / RUN.run_id
        (folder / "acceptance").mkdir(parents=True)
        (folder / "inventory.json").write_text("{}\n")
        return folder

    def test_an_export_with_a_path_that_is_not_plain_shows_fixed_advice_and_keeps_the_reasons(self) -> None:
        folder = self.run_folder()
        (folder / "acceptance" / f"{MARKER}\\check.json").write_text("{}\n")
        with (
            mock.patch.object(evidence_export, "ROOT", self.folder),
            mock.patch.object(evidence_export, "load_run", return_value=RUN),
            mock.patch.object(sys, "argv", ["export"]),
            captured() as (out, err),
        ):
            code = evidence_export.main()
        self.assertEqual((1, ""), (code, out.getvalue()))
        self.assertEqual(
            "the export was refused and nothing was exported; its list of reasons is in the run's folder as export_problems.txt\n",
            err.getvalue(),
        )
        self.assertEqual("manifest_path_form\n", (folder / "export_problems.txt").read_text())
        self.assertFalse((folder / "export" / "evidence.tar.gz").exists())

    def test_a_manifest_that_cannot_be_read_shows_fixed_advice_and_never_its_path(self) -> None:
        folder = self.run_folder()
        export = folder / "export"
        export.mkdir()
        (export / "manifest.json").write_text("{}")
        (export / "evidence.tar.gz").write_bytes(b"")
        key = self.folder / "key"
        key.touch()
        (export / "manifest.json").chmod(0)
        self.addCleanup((export / "manifest.json").chmod, 0o600)
        with (
            mock.patch.object(evidence_verify, "ROOT", self.folder),
            mock.patch.object(evidence_verify, "load_run", return_value=RUN),
            mock.patch.object(evidence_verify, "load_configuration", return_value={"EVIDENCE_VERIFIER_KEY": str(key)}),
            mock.patch.object(evidence_verify, "run_command") as sign,
            mock.patch.object(sys, "argv", ["verify"]),
            captured() as (out, err),
        ):
            code = evidence_verify.main()
        sign.assert_not_called()
        self.assertEqual(
            (1, "", "the export is not verified and no receipt was written; its list of reasons is in the run's folder as verify_problems.txt\n"),
            (code, out.getvalue(), err.getvalue()),
        )
        self.assertIn("manifest", (folder / "verify_problems.txt").read_text())


class OpFailure(Exception):
    """Dagster's ``Failure``, which keeps the description and the metadata that Dagster shows in its interface and its event log."""

    def __init__(self, description: str, metadata: dict[str, Any] | None = None, **_: Any) -> None:
        super().__init__(description)
        self.description = description
        self.metadata = metadata or {}


def table_checks_op() -> Any:
    """The module of the Dagster job of the table checks, built from its source with stand-ins for the parts of Dagster that it uses."""
    dagster = types.ModuleType("dagster")
    dagster.__dict__.update(
        Config=object,
        Definitions=mock.Mock(),
        Failure=OpFailure,
        OpExecutionContext=object,
        in_process_executor=object(),
        job=lambda **_: lambda value: value,
        op=lambda value: value,
    )
    path = ROOT / "orchestration" / "surgical_risk" / "table_checks.py"
    spec = importlib.util.spec_from_file_location("orchestration.surgical_risk.op_marked", path)
    if spec is None or spec.loader is None:
        raise ImportError(path)
    module = importlib.util.module_from_spec(spec)
    with mock.patch.dict(sys.modules, {"dagster": dagster}), mock.patch.object(concurrency, "job_tags", return_value={}):
        spec.loader.exec_module(module)
    return module


DIGEST = "7d" * 32
MARKED_RECORD = load_record_document(
    branch=f"load_{MARKER}",
    branch_hash="5e" * 32,
    manifest={"bucket": MARKER, "key": f"manifests/{MARKER}/{DIGEST}.json", "version_id": MARKER, "sha256": DIGEST},
)


class TableChecksOpOutput(Marked):
    """The Dagster job of the table checks: its failure event, its metadata and every log line hold no digest, branch, count or exit value."""

    def step(self, outcome: Callable[..., Any], removed: Callable[[], int] = lambda: FIGURE) -> tuple[BaseException | None, mock.Mock]:
        op = table_checks_op()
        config = SimpleNamespace(load_record=str(self.folder / "load.json"), results_root=str(self.folder), empty_form="null", deadline_seconds=1)
        context = SimpleNamespace(log=mock.Mock(), run_id="synthetic_run")
        raised: BaseException | None = None
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.dict(os.environ, {"NESSIE_URI": f"http://synthetic.invalid/{MARKER}"}))
            stack.enter_context(mock.patch.object(op, "remove_leftover_staging", side_effect=removed))
            stack.enter_context(mock.patch.object(op, "current_load_record_text", return_value=json.dumps(MARKED_RECORD)))
            stack.enter_context(mock.patch.object(op, "project_store"))
            stack.enter_context(mock.patch.object(op, "settings_from_environment"))
            stack.enter_context(mock.patch.object(op.checks, "compose_runner"))
            stack.enter_context(mock.patch.object(op.checks, "read_track_pin", return_value=table_rules.TrackPin(1, "b" * 64)))
            stack.enter_context(mock.patch.object(op, "NessieClient"))
            stack.enter_context(mock.patch.object(op.checks, "run_table_checks", side_effect=outcome))
            try:
                op.table_checks_step(context, config)
            except Exception as error:  # noqa: BLE001 - the case looks at whatever leaves the op
                raised = error
        return raised, context.log

    def assertOpHidden(self, raised: BaseException | None, log: mock.Mock) -> None:
        shown = [str(raised), getattr(raised, "metadata", {}), *[str(call) for call in log.mock_calls]]
        self.assertHidden(*shown)
        for text in shown:
            self.assertNotIn(DIGEST, str(text))
            self.assertNotIn("5e" * 32, str(text))

    def test_a_check_that_failed_fails_the_op_with_no_digest_table_or_metadata(self) -> None:
        failed = {"checked": {"tables": [{"table": MARKER, "checks": [{"name": MARKER, "passed": False}]}]}}
        raised, log = self.step(lambda **_: table_checks.Outcome(False, False, failed))
        self.assertIsInstance(raised, OpFailure)
        self.assertEqual({}, getattr(raised, "metadata", None))
        self.assertOpHidden(raised, log)

    def test_a_staging_cleanup_that_failed_fails_the_op_with_fixed_text(self) -> None:
        def removed() -> int:
            (self.folder / "ingestion_range_a1b2c3d4").mkdir(exist_ok=True)
            with mock.patch.object(store, "remove_leftover", side_effect=PermissionError(MARKER)):
                return store.remove_leftover_staging(self.folder)

        raised, log = self.step(lambda **_: None, removed)
        self.assertIsInstance(raised, OpFailure)
        self.assertNotIn(": 1", str(raised))
        self.assertOpHidden(raised, log)

    def test_a_job_that_passed_logs_no_branch_hash_digest_or_count(self) -> None:
        passed = {"checked": {"tables": []}, "merged_into": MARKER, "merged_hash": "5e" * 32}
        raised, log = self.step(lambda **_: table_checks.Outcome(True, True, passed))
        self.assertIsNone(raised)
        self.assertTrue(log.mock_calls)
        self.assertOpHidden(raised, log)


class GroupResourceOutput(Marked):
    """The Dagster group resource: a read that failed before the start raises fixed text with its code and no exit value."""

    def test_a_failed_read_before_the_start_raises_no_exit_value(self) -> None:
        module = group_resource.resource_module()
        run = group_resource.Run()
        resource = module.GroupResource(group="ingestion")
        (self.folder / "limits.yml").write_text(GOOD)
        settings = groups.Settings(compose_directory=self.folder, project=f"{MARKER}_stack", available_mib=150_000)
        failed = CompletedProcess(["docker"], FIGURE, "", f"{MARKER} reply")
        with (
            mock.patch.object(module, "current_settings", return_value=settings),
            mock.patch.object(groups, "run_command", return_value=failed),
            self.assertRaises(groups.GroupError) as raised,
            resource.yield_for_execution(run),
        ):
            pass
        self.assertEqual(results.TABLE["docker_failed"].advice, str(raised.exception), "the op's failure is the advice of its one row")
        self.assertHidden(str(raised.exception), describe_error(raised.exception), *run.messages)


class StandInClass(type):
    """A class of the Dagster stand-in: any attribute that the class itself lacks, such as an enum member or ``Definitions.merge``, is a mock."""

    def __getattr__(cls, name: str) -> Any:
        return mock.MagicMock(name=name)


def stand_in_decorator(*args: Any, **kwargs: Any) -> Any:
    """``@op``, ``@job``, ``@sensor`` and the like, bare or with arguments: each gives back the function that it decorates."""
    if len(args) == 1 and callable(args[0]) and not kwargs:
        return args[0]
    return lambda value: value


class DagsterStandIn(types.ModuleType):
    """The parts of Dagster that the code location imports: ``Failure`` keeps its description and metadata, a name that starts with a capital is a class and
    any other name a decorator."""

    def __getattr__(self, name: str) -> Any:
        if name == "Failure":
            return OpFailure
        if name == "ConfigurableResource":
            return StandInClass(name, (group_resource.ResourceStandIn,), {})
        if name[:1].isupper():
            made = StandInClass(name, (), {"__init__": lambda self, *_, **values: self.__dict__.update(values)})
            setattr(self, name, made)
            return made
        return stand_in_decorator


def op_module(stem: str) -> Any:
    """The module ``orchestration.surgical_risk.<stem>``, and the modules of the code location that it imports, built from their source with the Dagster
    stand-in. They leave ``sys.modules`` again, so no other test sees them."""
    pydantic = types.ModuleType("pydantic")
    pydantic.__dict__.update(PrivateAttr=lambda default=None: default)
    names = [f"orchestration.surgical_risk.{path.stem}" for path in (ROOT / OP_FOLDER).glob("*.py") if path.stem not in ("__init__", "concurrency")]
    with (
        mock.patch.dict(sys.modules, {"dagster": DagsterStandIn("dagster"), "pydantic": pydantic}),
        mock.patch.object(concurrency, "job_tags", return_value={}),
        mock.patch.object(concurrency, "heavy_memory_mib", return_value=1),
    ):
        for name in names:
            sys.modules.pop(name, None)
        return importlib.import_module(f"orchestration.surgical_risk.{stem}")


class OpContext:
    """The parts of an op's context that the ops use: the log, the run and the instance, whose added tags are kept."""

    def __init__(self) -> None:
        self.log = mock.Mock()
        self.tags: list[dict[str, str]] = []
        self.run_id = f"{MARKER}_run"
        self.dagster_run = SimpleNamespace(run_id=self.run_id, step_keys_to_execute=None, resolved_op_selection=None)
        self.instance = mock.Mock()
        self.instance.add_run_tags.side_effect = lambda _run, tags: self.tags.append(dict(tags))
        self.instance.get_run_records.return_value = []

    def shown(self) -> list[str]:
        return [str(call) for call in self.log.mock_calls] + [json.dumps(tags) for tags in self.tags]


# Each scanned op, and the case that drives it to a marked failure: the attributes of the op's module to replace, the op's arguments after its context and
# the replaced call (or argument method) that must be reached before the failure counts.
def marked_error() -> Exception:
    return RuntimeError(f"{MARKER} exit status {FIGURE}")


def staging_error() -> Exception:
    return store.StoreError(Notice(Code.STAGING_NOT_REMOVED, count=FIGURE))


def group_error() -> Exception:
    return groups.GroupError(f"{MARKER} exit status {FIGURE}")


class OpFailures(Marked):
    """Every op that the scan finds in the code location fails through ``fixed_failure``: what leaves it is a ``Failure`` with fixed text and no metadata, and
    no log line or tag holds the marker or a figure. Each case first shows that it reached the call that fails (lead rule E4, item 2)."""

    def run_op(self, stem: str, op_name: str, *arguments: Any, patches: dict[str, Any] | None = None) -> tuple[BaseException | None, OpContext]:
        module = op_module(stem)
        context = OpContext()
        raised: BaseException | None = None
        with contextlib.ExitStack() as stack:
            for name, value in (patches or {}).items():
                stack.enter_context(mock.patch.object(module, name, value))
            try:
                getattr(module, op_name)(context, *arguments)
            except Exception as error:  # noqa: BLE001 - the case looks at whatever leaves the op
                raised = error
        return raised, context

    def assertOpFailedHidden(self, reached: Any, raised: BaseException | None, context: OpContext) -> None:
        self.assertTrue(reached.called, "the case never reached the call that fails")
        self.assertIsInstance(raised, OpFailure)
        self.assertEqual({}, getattr(raised, "metadata", None))
        # The Failure is built outside the handler of the error, so it carries neither a cause nor a context that a log or a debugger could show.
        self.assertTrue(raised is not None and raised.__cause__ is None and raised.__context__ is None)
        self.assertHidden(str(raised), *context.shown())
        # The one log line of the failure: its fixed text at error level, the event that a stack runner compares whole (lead rule E6).
        self.assertEqual(str(mock.call.error(str(raised))), [str(call) for call in context.log.mock_calls][-1])
        self.assertEqual(1, sum(1 for call in context.log.mock_calls if call[0] == "error"))

    def assertPlanted(self, raised: BaseException | None, text: str, context: OpContext) -> None:
        """The probes' planted failure, which the stack's runners look for, leaves as the literal ``RuntimeError`` that ``PLANTED_FAILURES`` lists."""
        self.assertIs(RuntimeError, type(raised))
        self.assertEqual((text,), getattr(raised, "args", None))
        self.assertIn(text, op_module("op_failure").PLANTED_FAILURES)
        self.assertEqual([mock.call.error(text)], [call for call in context.log.mock_calls if call[0] == "error"])

    def test_an_op_s_own_failure_with_input_text_and_metadata_leaves_as_a_new_failure_of_the_closed_result_only(self) -> None:
        """An unchained ``Failure`` was raised again as it was, so its description and its metadata left the op with it (review half A, M5)."""
        own = OpFailure(description=f"{MARKER} {FIGURE}", metadata={"sample": f"{MARKER} {FIGURE}"})
        group = SimpleNamespace(group=MARKER, services_ready=mock.Mock(side_effect=own))
        raised, context = self.run_op("definitions", "group_probe", SimpleNamespace(fail=False, seconds=0), group)
        self.assertOpFailedHidden(group.services_ready, raised, context)
        self.assertIsNot(own, raised)
        self.assertEqual((results.TABLE["op_failed"].advice,), getattr(raised, "args", None))

    def test_every_op_that_succeeds_ends_with_the_one_row_of_a_finished_step(self) -> None:
        healthy = SimpleNamespace(group=MARKER, services_ready=mock.Mock(return_value=True))
        for stem, name, arguments, own in (
            ("definitions", "ping", (SimpleNamespace(fail=False, seconds=0),), ["ping"]),
            ("definitions", "group_probe", (SimpleNamespace(fail=False, seconds=0), healthy), [op_module("definitions").GROUP_HEALTHY]),
        ):
            with self.subTest(op=name):
                raised, context = self.run_op(stem, name, *arguments)
                self.assertIsNone(raised)
                lines = [*own, results.line("op_finished").rstrip("\n")]
                self.assertEqual([str(mock.call.info(line)) for line in lines], context.shown())
                self.assertEqual("op_finished", results.code_of(lines[-1]))

    def test_ping(self) -> None:
        raised, context = self.run_op("definitions", "ping", SimpleNamespace(fail=True, seconds=0))
        self.assertPlanted(raised, "ping was asked to fail", context)
        self.assertHidden(*context.shown())

    def test_group_probe(self) -> None:
        group = SimpleNamespace(group=MARKER, services_ready=mock.Mock(side_effect=group_error()))
        raised, context = self.run_op("definitions", "group_probe", SimpleNamespace(fail=False, seconds=0), group)
        self.assertOpFailedHidden(group.services_ready, raised, context)

    def test_group_probe_of_a_group_that_is_not_healthy_fails_with_fixed_text(self) -> None:
        group = SimpleNamespace(group=MARKER, services_ready=mock.Mock(return_value=False))
        raised, context = self.run_op("definitions", "group_probe", SimpleNamespace(fail=False, seconds=0), group)
        self.assertOpFailedHidden(group.services_ready, raised, context)
        self.assertNotIn(op_module("definitions").GROUP_HEALTHY, context.shown())

    def test_group_probe_of_a_healthy_group_logs_its_fixed_line(self) -> None:
        group = SimpleNamespace(group=MARKER, services_ready=mock.Mock(return_value=True))
        raised, context = self.run_op("definitions", "group_probe", SimpleNamespace(fail=False, seconds=0), group)
        self.assertIsNone(raised)
        self.assertEqual(str(mock.call.info(op_module("definitions").GROUP_HEALTHY)), context.shown()[0])

    def test_group_probe_that_was_asked_to_fail(self) -> None:
        group = SimpleNamespace(group=MARKER, services_ready=mock.Mock(return_value=True))
        raised, context = self.run_op("definitions", "group_probe", SimpleNamespace(fail=True, seconds=0), group)
        self.assertTrue(group.services_ready.called, "the probe never checked the group's services")
        self.assertPlanted(raised, "group_probe was asked to fail", context)
        self.assertHidden(*context.shown())

    def test_a_probe_holds_for_the_seconds_that_its_launch_gives_and_for_none_by_default(self) -> None:
        for name in ("ping", "group_probe"):
            for seconds in (0, 1, 14, 300):
                with self.subTest(op=name, seconds=seconds):
                    raised, slept, context = self.held(name, seconds)
                    self.assertIsNone(raised)
                    self.assertEqual([seconds] if seconds else [], slept)
                    self.assertEqual(results.line("op_finished").rstrip("\n"), context.log.info.call_args_list[-1].args[0])
        for config in ("PingConfig", "GroupProbeConfig"):
            self.assertEqual(0, getattr(op_module("definitions"), config).seconds)

    def test_a_probe_refuses_a_hold_outside_its_bounds_before_it_waits(self) -> None:
        for name in ("ping", "group_probe"):
            for seconds in (-1, 301, FIGURE):
                with self.subTest(op=name, seconds=seconds):
                    raised, slept, context = self.held(name, seconds)
                    self.assertEqual([], slept)
                    self.assertIsInstance(raised, OpFailure)
                    self.assertEqual((results.TABLE["probe_hold_out_of_bounds"].advice,), getattr(raised, "args", None))
                    self.assertHidden(str(raised), *context.shown())

    def held(self, name: str, seconds: int) -> tuple[BaseException | None, list[int], OpContext]:
        """What leaves the probe op ``name`` that is asked to hold for ``seconds``, the sleeps that it asked for and its context."""
        slept: list[int] = []
        group = SimpleNamespace(group=MARKER, services_ready=mock.Mock(return_value=True))
        arguments = [SimpleNamespace(fail=False, seconds=seconds), *([group] if name == "group_probe" else [])]
        with mock.patch.object(time, "sleep", slept.append):
            raised, context = self.run_op("definitions", name, *arguments)
        return raised, slept, context

    def test_any_exception_leaves_an_op_as_a_fixed_failure_with_no_chained_cause(self) -> None:
        """A structured argument (a list in a RuntimeError) once broke the check for the planted failures, so the raw error left the op."""
        for error in (RuntimeError([MARKER]), RuntimeError(MARKER, FIGURE), RuntimeError({MARKER: FIGURE}), KeyError(MARKER), RuntimeError()):
            with self.subTest(error=type(error).__name__):
                group = SimpleNamespace(group=MARKER, services_ready=mock.Mock(side_effect=error))
                raised, context = self.run_op("definitions", "group_probe", SimpleNamespace(fail=False, seconds=0), group)
                self.assertOpFailedHidden(group.services_ready, raised, context)
                shown = "".join(traceback.TracebackException.from_exception(raised).format()) if raised is not None else self.fail("no failure left the op")
                self.assertNotIn(MARKER, shown)

    def test_stop_service_group(self) -> None:
        group = SimpleNamespace(stop_what_this_run_started=mock.Mock(side_effect=group_error()))
        raised, context = self.run_op("groups", "stop_service_group", group)
        self.assertOpFailedHidden(group.stop_what_this_run_started, raised, context)

    def test_prune_old_runs(self) -> None:
        context_records = mock.Mock(side_effect=marked_error())
        module = op_module("housekeeping")
        context = OpContext()
        context.instance.get_run_records = context_records
        raised: BaseException | None = None
        try:
            module.prune_old_runs(context, SimpleNamespace(now=float(FIGURE)))
        except Exception as error:  # noqa: BLE001 - the case looks at whatever leaves the op
            raised = error
        self.assertOpFailedHidden(context_records, raised, context)

    def test_load_record_tables(self) -> None:
        config = SimpleNamespace(run_id=MARKER, manifest_reference=json.dumps({"bucket": MARKER}))
        removed = mock.Mock(side_effect=staging_error())
        raised, context = self.run_op("record_load", "load_record_tables", config, patches={"remove_leftover_staging": removed})
        self.assertOpFailedHidden(removed, raised, context)
        self.assertNotIn(": 1", str(raised))
        loaded = mock.Mock(side_effect=marked_error())
        patches = {"remove_leftover_staging": mock.Mock(return_value=FIGURE), "settings_from_environment": mock.Mock(), "run_load": loaded}
        raised, context = self.run_op("record_load", "load_record_tables", SimpleNamespace(run_id=MARKER, manifest_reference=reference_json()), patches=patches)
        self.assertOpFailedHidden(loaded, raised, context)

    def test_table_checks_step(self) -> None:
        config = SimpleNamespace(load_record=str(self.folder / f"{MARKER}.json"), results_root=str(self.folder), empty_form="null", deadline_seconds=1)
        removed = mock.Mock(side_effect=staging_error())
        with mock.patch.dict(os.environ, {"NESSIE_URI": f"http://synthetic.invalid/{MARKER}"}):
            raised, context = self.run_op("table_checks", "table_checks_step", config, patches={"remove_leftover_staging": removed})
        self.assertOpFailedHidden(removed, raised, context)


def reference_json() -> str:
    return json.dumps({"bucket": MARKER, "key": f"manifests/{MARKER}/{DIGEST}.json", "version_id": MARKER, "sha256": DIGEST})


# The calls whose result an op may log although it is no fixed text, each with its reason (lead rule E4, item 3: an op logs fixed codes and its own
# observations only).
LOGGED_RECORDS = {
    "removal_message": "the pruning job's record of a removed run, its run ID and end time, which run_records.py reads back into that run's folder",
}


def fixed_text(node: ast.expr) -> bool:
    """Whether the expression is fixed text: a literal, a constant whose name is upper case, or an f-string built from those."""
    if isinstance(node, ast.Constant):
        return True
    if isinstance(node, ast.Name):
        return node.id.isupper()
    if isinstance(node, ast.Attribute):
        return node.attr.isupper()
    if isinstance(node, ast.JoinedStr):
        return all(fixed_text(part.value if isinstance(part, ast.FormattedValue) else part) for part in node.values)
    return False


def op_files() -> list[Path]:
    return sorted((ROOT / OP_FOLDER).glob("*.py"))


class OpRules(Marked):
    """The rules that keep every op of the code location behind ``fixed_failure``, its logs fixed and its records free of a digest, checked on the source."""

    def test_every_scanned_op_has_its_failure_case(self) -> None:
        cases = {name.removeprefix("test_") for name in dir(OpFailures) if name.startswith("test_")}
        self.assertEqual(6, len(scanned_ops()))
        self.assertLessEqual({entry.split(".")[1] for entry in scanned_ops()}, cases)

    def test_every_op_runs_its_body_inside_fixed_failure(self) -> None:
        """``fixed_failure`` is the decorator right under ``@op``, so it wraps the whole body and raises its Failure outside any handler."""
        for path in op_files():
            for node in ast.parse(path.read_text()).body:
                if isinstance(node, ast.FunctionDef) and any(op_decorator(decorator) for decorator in node.decorator_list):
                    with self.subTest(op=f"{path.stem}.{node.name}"):
                        self.assertEqual(2, len(node.decorator_list))
                        self.assertTrue(op_decorator(node.decorator_list[0]))
                        call = node.decorator_list[1]
                        self.assertEqual("fixed_failure", getattr(getattr(call, "func", None), "id", None))
                        self.assertEqual(["Failure"], [getattr(argument, "id", None) for argument in getattr(call, "args", [])])

    def test_every_log_line_of_the_code_location_is_fixed_text_or_a_listed_record(self) -> None:
        for path in op_files():
            for node in ast.walk(ast.parse(path.read_text())):
                function = node.func if isinstance(node, ast.Call) else None
                if isinstance(node, ast.Call) and isinstance(function, ast.Attribute) and isinstance(function.value, ast.Attribute):
                    if function.value.attr != "log":
                        continue
                    with self.subTest(file=path.name, line=node.lineno):
                        self.assertEqual(1, len(node.args))
                        text = node.args[0]
                        listed = isinstance(text, ast.Call) and getattr(text.func, "id", None) in LOGGED_RECORDS
                        self.assertTrue(fixed_text(text) or listed, "a log line is built from values")
                if isinstance(node, ast.Lambda) and isinstance(node.body, ast.Call):
                    called = node.body.func
                    if isinstance(called, ast.Attribute) and isinstance(called.value, ast.Attribute) and called.value.attr == "log":
                        with self.subTest(file=path.name, line=node.lineno):
                            self.assertTrue(all(fixed_text(argument) for argument in node.body.args), "a log callback passes on its message")

    def test_every_failure_that_an_op_raises_has_fixed_text_or_closed_codes_and_no_metadata(self) -> None:
        for path in op_files():
            for node in ast.walk(ast.parse(path.read_text())):
                if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "Failure":
                    with self.subTest(file=path.name, line=node.lineno):
                        keywords = {keyword.arg: keyword.value for keyword in node.keywords}
                        self.assertEqual({"description"}, set(keywords) | {"description"})
                        self.assertNotIn("metadata", keywords)
                        description = keywords.get("description", node.args[0] if node.args else ast.Constant(""))
                        shown = isinstance(description, ast.Call) and getattr(description.func, "id", None) == "describe_error"
                        # The advice of a row of the result table (``results.TABLE[code].advice``) is fixed text.
                        row = (
                            isinstance(description, ast.Attribute)
                            and description.attr == "advice"
                            and isinstance(description.value, ast.Subscript)
                            and ast.unparse(description.value.value) == "results.TABLE"
                        )
                        self.assertTrue(fixed_text(description) or shown or row or self.describes(description), "a failure is built from values")

    @staticmethod
    def describes(node: ast.expr) -> bool:
        """An f-string whose values are fixed text, ``describe_error(...)`` or the name of an exception's type."""
        if not isinstance(node, ast.JoinedStr):
            return False
        for part in node.values:
            value = part.value if isinstance(part, ast.FormattedValue) else part
            called = getattr(getattr(value, "func", None), "id", None)
            type_name = isinstance(value, ast.Attribute) and value.attr == "__name__"
            if not (fixed_text(value) or called == "describe_error" or type_name):
                return False
        return True

    def test_no_op_tags_the_manifest_digest(self) -> None:
        from scripts.ingestion import record_load
        from scripts.ingestion.manifest import ManifestRef

        reference = ManifestRef(MARKER, f"manifests/{MARKER}/{DIGEST}.json", MARKER, DIGEST)
        result = record_load.LoadResult(f"records_{MARKER}", reference, f"load_{MARKER}", "5e" * 32, "6f" * 32, {"clinical_data": FIGURE}, ())
        loaded = mock.Mock(return_value=result)
        module = op_module("record_load")
        context = OpContext()
        config = SimpleNamespace(run_id=result.run_id, manifest_reference=reference.to_json())
        with (
            mock.patch.object(module, "remove_leftover_staging", return_value=FIGURE),
            mock.patch.object(module, "settings_from_environment"),
            mock.patch.object(module, "run_load", loaded),
        ):
            module.load_record_tables(context, config)
        self.assertTrue(loaded.called and context.tags)
        for tags in context.tags:
            self.assertNotIn(DIGEST, json.dumps(tags))
            self.assertEqual([], [key for key in tags if "manifest" in key])
        for call in context.log.mock_calls:
            self.assertNotIn(DIGEST, str(call))
            self.assertNotIn("6f" * 32, str(call))
            self.assertNotIn(str(FIGURE), str(call))
            self.assertNotIn(f"load_{MARKER}", str(call))


class FoundFailures(Marked):
    """The failures that the third review found beside the scanned drives. Each case first shows that it reached the call that fails (lead rule E4, item 2),
    then that nothing it shows holds the marker, a figure or a digest."""

    def test_a_notice_shown_for_a_failure_holds_no_value_and_says_each_line_once(self) -> None:
        from scripts.ingestion.notice import Cause, ClosedError, Code, Notice

        notices = (
            Notice(Code.ENTRY_POSITION, position=FIGURE + 1, cause=Cause.MISSING),
            Notice(Code.ENTRY_POSITION, position=FIGURE + 2, cause=Cause.MISSING),
            Notice(Code.CHECK_FAILED, count=FIGURE, total=FIGURE + 1),
            Notice(Code.ENTRY_POSITION, position=FIGURE, cause=Cause.CHECKSUM_DIFFERS),
            Notice(Code.STAGING_NOT_REMOVED, count=FIGURE),
            Notice(Code.CHECK_PASSED, count=FIGURE, total=FIGURE, digest=DIGEST),
        )
        shown = describe_error(ClosedError(*notices))
        self.assertHidden(shown)
        self.assertNotIn(DIGEST, shown)
        self.assertEqual(1, shown.count("manifest entry N: missing"), shown)
        self.assertIn("manifest entry N: checksum_differs", shown)
        self.assertIn(str(FIGURE), render(notices[3]), "a result file and a success line still render the values")

    def test_a_check_with_missing_pairings_shows_closed_lines_with_no_key_or_count(self) -> None:
        from scripts.ingestion import cli
        from tests.fast.ingestion_support import SOURCE, landed_set, list_text_for, synthetic_pin
        from tests.fast.test_ingestion_cli import Workspace

        self.enterContext(synthetic_pin(list_text_for(SOURCE).encode()))
        work = Workspace(str(self.folder), landed_set())
        work.write(work.pairings.name, "[]\n")
        with mock.patch.object(cli, "refuse", wraps=cli.refuse) as refused:
            code, out, err = work.check()
        self.assertTrue(refused.called, "the check never reached its refusal")
        self.assertEqual((1, ""), (code, out))
        self.assertTrue(work.result.exists(), "the result file keeps what the check found")
        # The progress lines ("checked N of N files") are written while the check runs, before any fault is known.
        found = [line for line in err.splitlines() if not line.startswith("checked ")]
        self.assertTrue(found)
        self.assertEqual([], [line for line in found if "vitaldb/" in line or any(character.isdigit() for character in line)])
        self.assertEqual(len(found), len(set(found)), err)

    def test_a_group_that_waits_for_memory_shows_fixed_text_on_the_command_and_in_dagster(self) -> None:
        from scripts.stack import groups_k3s

        (self.folder / "compose.yml").write_text("name: synthetic\n")
        (self.folder / "limits.yml").write_text(GOOD.replace("group: batch", f"group: {MARKER}"))
        quiet = CompletedProcess([], 0, "", "")
        with (
            mock.patch.object(groups_k3s, "control_from_environment", return_value=None),
            mock.patch.object(groups, "run_command", return_value=quiet),
            mock.patch.object(groups, "admit", wraps=groups.admit) as admitted,
            captured() as (out, err),
        ):
            code = groups.main(["up", MARKER, "--compose-directory", str(self.folder), "--available-mib", str(FIGURE % 7)])
        self.assertTrue(admitted.called)
        self.assertEqual(EXIT_WAIT, code)
        self.assertHidden(out.getvalue(), err.getvalue())
        self.assertNotIn(f"{FIGURE % 7} MiB", out.getvalue() + err.getvalue())
        module = group_resource.resource_module()
        settings = groups.Settings(compose_directory=self.folder, project="synthetic", available_mib=FIGURE % 7)
        run = group_resource.Run()
        resource = module.GroupResource(group=MARKER, wait_seconds=0)
        with (
            mock.patch.object(module, "current_settings", return_value=settings),
            mock.patch.object(groups, "run_command", return_value=quiet),
            mock.patch.object(groups, "admit", wraps=groups.admit) as admitted,
            self.assertRaises(groups.GroupWaits) as raised,
            resource.yield_for_execution(run),
        ):
            pass
        self.assertEqual(results.TABLE["groups_waits_memory"].advice, str(raised.exception), "the op's failure is the command's row of a wait for memory")
        self.assertTrue(admitted.called)
        self.assertHidden(str(raised.exception), describe_error(raised.exception), *run.messages)
        self.assertNotIn(f"{FIGURE % 7} MiB", str(raised.exception) + "".join(run.messages))

    def test_the_admission_wait_shows_fixed_text_and_keeps_only_its_code(self) -> None:
        limits = self.folder / "limits.yml"
        limits.write_text(GOOD.replace("group: batch", f"group: {MARKER}"))
        with mock.patch.object(admission, "check_group", wraps=admission.check_group) as checked, captured() as (out, err):
            code = admission.main([MARKER, "--limits", str(limits), "--available-mib", str(FIGURE % 7), "--running", ""])
        self.assertTrue(checked.called)
        self.assertEqual(admission.EXIT_WAIT, code)
        self.assertTrue(err.getvalue(), "a wait says so on standard error")
        self.assertHidden(out.getvalue(), err.getvalue())
        self.assertNotIn(f"{FIGURE % 7} MiB", out.getvalue() + err.getvalue())
        self.assertEqual("admission_waits_memory\n", self.kept("admission_wait.txt"), "the kept file holds the row's code alone")

    def test_a_failed_playbook_shows_no_recap_and_keeps_its_output_in_the_raw_folder(self) -> None:
        from scripts.infra import host

        failed = CompletedProcess([], FIGURE, f"PLAY RECAP\nplatform : ok={FIGURE} changed=0 failed=1\n", MARKER)
        with (
            mock.patch.object(host, "ssh_arguments", return_value=[]),
            mock.patch.object(host, "run_command", return_value=failed) as ran,
            mock.patch.object(host, "kept_note", return_value="its full output is in the run's raw folder as ansible_host.txt"),
            captured() as (out, err),
            self.assertRaises(host.HostError) as raised,
        ):
            host.run_ansible(RUN.run_id, "synthetic.invalid", {})
        self.assertTrue(ran.called)
        self.assertHidden(out.getvalue(), err.getvalue(), str(raised.exception))
        self.assertEqual("", out.getvalue())

    def test_a_playbook_that_passed_still_shows_its_recap(self) -> None:
        from scripts.infra import host

        passed = CompletedProcess([], 0, "PLAY RECAP\nplatform : ok=12 changed=0 failed=0\n", "")
        with (
            mock.patch.object(host, "ssh_arguments", return_value=[]),
            mock.patch.object(host, "run_command", return_value=passed),
            mock.patch.object(host, "kept_note", return_value="kept"),
            captured() as (out, _),
        ):
            host.run_ansible(RUN.run_id, "synthetic.invalid", {})
        self.assertIn("platform : ok=12 changed=0 failed=0", out.getvalue())

    def test_an_intake_that_failed_at_its_second_secret_shows_no_secret_name(self) -> None:
        from scripts.infra import external_intake, host, terraform_wrapper

        items = [SimpleNamespace(name=f"{MARKER}_first"), SimpleNamespace(name=f"{MARKER}_second")]
        replies = [SimpleNamespace(returncode=0, output="present", answered=True), SimpleNamespace(returncode=FIGURE, output=MARKER, answered=True)]
        with (
            mock.patch.object(host, "sudo_policy_problem", return_value=None),
            mock.patch.object(host, "ssh_arguments", return_value=[]),
            mock.patch.object(terraform_wrapper, "ROOT", self.folder),
            mock.patch.object(host, "secret_session", side_effect=replies) as ran,
            mock.patch.object(external_intake, "declared_secrets", return_value=items),
            mock.patch.object(external_intake, "helper", return_value=SimpleNamespace(form_ok=None)),
            mock.patch.object(external_intake, "timed_prompt_source"),
            captured() as (out, err),
            self.assertRaises(host.IntakeRefusal) as raised,
        ):
            host.place_external_secrets(RUN.run_id, "synthetic.invalid", {})
        self.assertEqual(2, ran.call_count, "the case never reached the second secret")
        self.assertHidden(out.getvalue(), err.getvalue(), describe_error(raised.exception))

    def test_an_intake_that_passed_names_each_secret_after_the_whole_intake(self) -> None:
        from scripts.infra import external_intake, host, terraform_wrapper

        items = [SimpleNamespace(name="synthetic_first"), SimpleNamespace(name="synthetic_second")]
        with (
            mock.patch.object(host, "sudo_policy_problem", return_value=None),
            mock.patch.object(host, "ssh_arguments", return_value=[]),
            mock.patch.object(terraform_wrapper, "ROOT", self.folder),
            mock.patch.object(host, "secret_session", return_value=SimpleNamespace(returncode=0, output="present", answered=True)),
            mock.patch.object(external_intake, "declared_secrets", return_value=items),
            mock.patch.object(external_intake, "helper", return_value=SimpleNamespace(form_ok=None)),
            mock.patch.object(external_intake, "timed_prompt_source"),
            captured() as (out, _),
        ):
            host.place_external_secrets(RUN.run_id, "synthetic.invalid", {})
        self.assertIn("synthetic_first", out.getvalue())
        self.assertIn("synthetic_second", out.getvalue())

    def test_a_runner_file_with_private_data_shows_fixed_text_and_keeps_its_line(self) -> None:
        from scripts.infra import host, runner_place

        path = f"tests/e2e/{MARK}_{FIGURE}.py"
        (self.folder / path).parent.mkdir(parents=True)
        (self.folder / path).write_text(f"# {MARKER}\n")
        with (
            mock.patch.object(runner_place, "git_succeeds", side_effect=[True, False, True]),
            mock.patch.object(runner_place, "env_values", return_value=[MARKER]),
            mock.patch.object(runner_place, "line_privacy", wraps=line_privacy) as scanned,
            captured() as (out, err),
            self.assertRaises(host.HostError) as raised,
        ):
            runner_place.runner_text(path, "a" * 40, self.folder)
        self.assertTrue(scanned.called)
        self.assertEqual("", out.getvalue())
        self.assertHidden(out.getvalue(), err.getvalue(), str(raised.exception))
        self.assertEqual("privacy_env_value\n", self.kept("runner_privacy.txt"), "one code for each kind found")

    def replay(self) -> Any:
        return importlib.import_module("replay.service.__main__")

    def test_a_replay_request_that_failed_logs_no_request_and_no_exit_value(self) -> None:
        from tests.fast.test_replay_serve import RECORD, REFERENCE

        inbox, state = self.folder / "inbox", self.folder / "state"
        state.mkdir()
        record = json.dumps(RECORD | {"run_id": MARKER, "state_dir": str(state / MARKER)})
        (self.folder / "reference.json").write_text(REFERENCE)
        stop = SimpleNamespace(is_set=mock.Mock(side_effect=[False, False, False, True]), wait=mock.Mock())
        with mock.patch.dict(sys.modules, stand_ins()):
            replay = self.replay()
            standin = SimpleNamespace(buffer=io.BytesIO(record.encode()))
            with mock.patch.object(sys, "stdin", standin), captured():
                self.assertEqual(0, replay.main(["submit", "--inbox", str(inbox), "--manifest-reference", str(self.folder / "reference.json")]))
            with (
                mock.patch.object(replay, "StopFlag", return_value=stop),
                mock.patch.object(replay, "replay_record", return_value=FIGURE) as ran,
                captured() as (out, err),
            ):
                replay.main(["serve", "--inbox", str(inbox), "--state", str(state)])
        self.assertTrue(ran.called, "the service never ran the request")
        self.assertIn("request_end", err.getvalue())
        self.assertHidden(out.getvalue(), err.getvalue())

    def test_a_replay_gate_refusal_shows_its_row_and_no_cause_or_position(self) -> None:
        from scripts.ingestion.gate import GateRefused, Problem
        from scripts.ingestion.notice import Cause, Code, Notice
        from tests.fast.test_replay_serve import RECORD

        path = self.folder / "record.json"
        path.write_text(json.dumps(RECORD | {"run_id": "replay_synthetic", "state_dir": str(self.folder / "state")}))
        problem = Problem(FIGURE, Cause.MISSING, False)
        refused = GateRefused(Notice(Code.GATE_REFUSED), problem.notice, problems=(problem,))
        with mock.patch.dict(sys.modules, stand_ins()):
            replay = self.replay()
            with mock.patch.object(replay, "verify_inputs", side_effect=refused) as verified, captured() as (out, err):
                code = replay.main(["freeze", "--run-record", str(path)])
        self.assertTrue(verified.called)
        self.assertEqual(3, code)
        self.assertHidden(out.getvalue(), err.getvalue())
        self.assertEqual(("", results.line("replay_gate_missing")), (out.getvalue(), err.getvalue()), "the row names the cause and no place")

    def test_a_replay_compare_that_failed_shows_its_row_and_no_section(self) -> None:
        from tests.fast.test_replay_serve import RECORD

        path = self.folder / "record.json"
        path.write_text(json.dumps(RECORD | {"run_id": "replay_synthetic", "state_dir": str(self.folder / "state")}))
        report = {"ok": False, "missing_ids": FIGURE, "missing_occurrences": [f"{MARKER}_occurrence"], "unexpected_ids": 0, "first_send_ok": True}
        compared = mock.Mock(return_value=(json.dumps(report) + "\n", False))
        with mock.patch.dict(sys.modules, stand_ins()):
            replay = self.replay()
            arguments = ["compare", "--run-record", str(path), "--manifest", str(self.folder / "m.json"), "--observed", str(self.folder / "o.json")]
            with mock.patch.object(replay, "compare_files", compared), captured() as (out, err):
                code = replay.main(arguments)
        self.assertTrue(compared.called)
        self.assertEqual(1, code)
        self.assertEqual(("", results.line("replay_compare_failed")), (out.getvalue(), err.getvalue()), "the sections are in the report, never on screen")

    def test_a_replay_compare_that_passed_writes_its_whole_report(self) -> None:
        from tests.fast.test_replay_serve import RECORD

        path = self.folder / "record.json"
        path.write_text(json.dumps(RECORD | {"run_id": "replay_synthetic", "state_dir": str(self.folder / "state")}))
        report = json.dumps({"ok": True, "missing_ids": 0, "expected_events": 12}) + "\n"
        with mock.patch.dict(sys.modules, stand_ins()):
            replay = self.replay()
            arguments = ["compare", "--run-record", str(path), "--manifest", str(self.folder / "m.json"), "--observed", str(self.folder / "o.json")]
            with mock.patch.object(replay, "compare_files", return_value=(report, True)), captured() as (out, _):
                self.assertEqual(0, replay.main(arguments))
        self.assertEqual(report, out.getvalue())

    def test_the_replay_log_takes_only_its_closed_fields(self) -> None:
        with mock.patch.dict(sys.modules, stand_ins()):
            replay = self.replay()
            with captured() as (_, err):
                replay.log("request_end", request=MARKER, outcome="failed", exit_code=FIGURE, error="RuntimeError", schedule_sha256=DIGEST, sent=FIGURE)
        self.assertEqual({"event": "request_end", "outcome": "failed", "error": "RuntimeError"}, json.loads(err.getvalue()))

    def test_spark_launcher_turns_an_escaping_error_into_fixed_text(self) -> None:
        from spark import launcher

        failing = mock.Mock(side_effect=RuntimeError(f"{MARKER} at {self.folder} exit status {FIGURE}"))
        with (
            mock.patch.object(sys, "argv", ["launcher"]),
            mock.patch.object(launcher, "runpy", SimpleNamespace(run_module=failing)),
            captured() as (out, err),
        ):
            code = launcher.main(["table_checks", MARKER], {"SPARK_WORKLOAD": "bronze"})
        self.assertTrue(failing.called)
        self.assertEqual(1, code)
        self.assertTrue(err.getvalue())
        self.assertHidden(out.getvalue(), err.getvalue())


class FourthReviewFailures(Marked):
    """The failures that the fourth review found on a failure path. Each case first shows that it reached the call that fails."""

    def test_a_data_command_keeps_no_error_text_of_the_aws_command_line(self) -> None:
        from scripts import aws_cli
        from scripts.ingestion import cli
        from scripts.process import TimeoutExpired

        reply = f"An error occurred (AccessDenied) when calling the ListObjectVersions operation: {MARKER}\n"
        raw = self.folder / "raw_errors"
        for timed_out in (False, True):
            child = (
                mock.Mock(side_effect=TimeoutExpired("aws", 2, stderr=reply.encode()))
                if timed_out
                else mock.Mock(return_value=CompletedProcess(["aws"], 73, "", reply))
            )
            with (
                self.subTest(timed_out=timed_out),
                mock.patch.object(cli, "load_configuration", return_value=dict(CONFIGURATION)),
                mock.patch.object(aws_cli, "RAW_ERRORS", raw),
                mock.patch.object(aws_cli, "run_command", child),
                captured() as (out, err),
            ):
                code = cli.main(["pairings", "--pairings", str(self.folder / f"pairs_{timed_out}.json")])
                self.assertTrue(child.called)
                self.assertEqual(1, code)
                self.assertHidden(out.getvalue(), err.getvalue())
                self.assertEqual([], [path.name for path in raw.glob("*")] if raw.is_dir() else [])

    def test_an_operational_command_still_keeps_the_aws_error_text(self) -> None:
        from scripts import aws_cli

        raw = self.folder / "raw_errors"
        child = mock.Mock(return_value=CompletedProcess(["aws"], 73, "", f"An error occurred (AccessDenied) when calling the HeadBucket operation: {MARKER}\n"))
        with mock.patch.object(aws_cli, "RAW_ERRORS", raw), mock.patch.object(aws_cli, "run_command", child), self.assertRaises(aws_cli.AwsError):
            aws_cli.Aws("synthetic", "us-west-2", keeps_errors=True).call("s3api", "head-bucket")
        self.assertEqual(1, len(list(raw.glob("*.txt"))))

    def test_a_track_list_that_differs_from_its_pin_keeps_no_row_count(self) -> None:
        from scripts.ingestion import track_list

        document = self.folder / "track_list.csv"
        document.write_text("caseid,tname,tid\n17,synthetic_channel,024\n")
        pin = track_list.PinnedTrackList("https://synthetic.invalid", FIGURE, "b" * 64, 92, "e" * 64)
        with mock.patch.object(track_list, "pinned_track_list", return_value=pin), captured() as (out, err):
            self.assertEqual(1, track_list.main(["check", "--file", str(document)]))
        kept = self.kept(track_list.PROBLEMS_FILE)
        self.assertEqual("track_list_digest_differs\ntrack_list_row_count_differs\n", kept, "one code for each kind")
        self.assertHidden(out.getvalue(), err.getvalue(), kept)

    def test_a_check_that_failed_shows_no_progress_count_and_a_check_that_passed_shows_its_row_alone(self) -> None:
        from tests.fast.ingestion_support import landed_set, pin_the_synthetic_list
        from tests.fast.test_ingestion_cli import Workspace

        pin_the_synthetic_list()
        for name in ("failing", "passing"):
            (self.folder / name).mkdir()
        failing = Workspace(str(self.folder / "failing"), landed_set())
        failing.pairings.write_text("[]")
        code, out, err = failing.check()
        self.assertEqual((1, ""), (code, out))
        self.assertIn("check failed:", err)
        self.assertNotRegex(err, r"checked [0-9]+ of [0-9]+ files")
        passing = Workspace(str(self.folder / "passing"), landed_set())
        code, out, err = passing.check()
        self.assertEqual(0, code, err)
        self.assertRegex(out, r"\Acheck passed: [0-9]+ of [0-9]+ selected files verified; result [0-9a-f]{64}\n\Z")
        self.assertNotRegex(out + err, r"checked [0-9]+ of [0-9]+ files")
        self.assertEqual(results.line("exited_0"), err, "standard error holds the row alone")

    def test_a_group_start_that_failed_shows_no_group_and_no_figure(self) -> None:
        from scripts.stack.group_errors import GroupError
        from tests.fast.test_groups import GOOD

        (self.folder / "limits.yml").write_text(GOOD.replace("group: batch", f"group: {MARKER}"))
        settings = groups.Settings(compose_directory=self.folder, project=f"{MARKER}_stack", available_mib=FIGURE)
        refused = mock.Mock(side_effect=GroupError(MARKER))
        with (
            mock.patch.object(groups, "settings_from_environment", return_value=settings),
            mock.patch.object(groups, "running_services", return_value=frozenset()),
            mock.patch.object(groups, "start_compose", refused),
            captured() as (out, err),
        ):
            self.assertEqual(1, groups.main(["up", MARKER]))
        self.assertTrue(refused.called)
        self.assertHidden(out.getvalue(), err.getvalue())
        self.assertNotIn("MiB", out.getvalue() + err.getvalue())

    def test_a_group_start_that_succeeded_shows_its_lines_after_the_start(self) -> None:
        from tests.fast.test_groups import GOOD

        (self.folder / "limits.yml").write_text(GOOD)
        settings = groups.Settings(compose_directory=self.folder, project="synthetic_stack", available_mib=150000)
        order: list[str] = []
        shown = io.StringIO()
        started = mock.Mock(side_effect=lambda *_args, **_kwargs: order.append(f"start, with {shown.getvalue().count(chr(10))} lines shown"))
        with (
            mock.patch.object(groups, "settings_from_environment", return_value=settings),
            mock.patch.object(groups, "running_services", return_value=frozenset()),
            mock.patch.object(groups, "start_compose", started),
            contextlib.redirect_stdout(shown) as out,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            self.assertEqual(0, groups.main(["up", "batch"]))
        self.assertEqual(["start, with 0 lines shown"], order)
        self.assertIn("groups: admission: group batch admitted", out.getvalue())
        self.assertEqual("groups: group batch is up: nothing to start", out.getvalue().splitlines()[-1])

    def test_a_wait_for_the_spark_slot_shows_the_slot_advice_and_no_memory_shortfall(self) -> None:
        from scripts.stack import admission

        with captured() as (out, err):
            code = admission.main(["batch_bronze", "--available-mib", "1000000", "--running", "spark_silver"])
        self.assertEqual((75, ""), (code, out.getvalue()))
        self.assertEqual(
            "admission: the group waits for the one Spark slot: one Spark job runs at a time; start it again after the running Spark job ends\n", err.getvalue()
        )
        self.assertNotIn("spark_silver", err.getvalue())
        self.assertEqual("admission_waits_slot\n", self.kept(admission.WAIT_FILE), "the kept file holds the row's code alone")

    def test_spark_launcher_discards_the_job_error_output_in_python_and_at_its_descriptor(self) -> None:
        from spark import launcher

        seen: list[bool] = []

        def job(*_: Any, **__: Any) -> None:
            seen.append(os.path.samestat(os.fstat(2), os.stat(os.devnull)))
            sys.stderr.write(f"{MARKER} {FIGURE}\n")
            raise RuntimeError(MARKER)

        with mock.patch("runpy.run_module", side_effect=job) as loaded, mock.patch.object(sys, "argv", ["launcher"]), captured() as (out, err):
            code = launcher.main(["stream_features"], environment={"SPARK_WORKLOAD": "stream"})
        self.assertTrue(loaded.called)
        self.assertEqual([True], seen, "the job's descriptor 2 was not discarded")
        self.assertEqual((1, "", "an unexpected error stopped the command; no detail of it is shown\n"), (code, out.getvalue(), err.getvalue()))
        self.assertFalse(os.path.samestat(os.fstat(2), os.stat(os.devnull)), "the launcher did not give its descriptor 2 back")

    def test_spark_launcher_refuses_an_unknown_job_without_its_name(self) -> None:
        from spark import launcher

        with mock.patch("runpy.run_module") as loaded, captured() as (out, err):
            code = launcher.main([MARKER, MARKER], environment={"SPARK_WORKLOAD": "bronze"})
        self.assertFalse(loaded.called)
        self.assertEqual((2, "", "spark_launcher: unknown_job\n"), (code, out.getvalue(), err.getvalue()))

    def test_a_gate_logs_each_closed_cause_once(self) -> None:
        from scripts.ingestion.gate import GateRefused, Problem
        from scripts.ingestion.notice import Cause, Code, Notice

        problems = tuple(Problem(position, cause, True) for position, cause in enumerate((Cause.VERSION_SUBSTITUTED, Cause.MISSING, Cause.VERSION_SUBSTITUTED)))
        refused = GateRefused(Notice(Code.GATE_REFUSED), *(problem.notice for problem in problems), problems=problems)
        self.assertEqual(["version_substituted", "missing"], refused.causes)


class StatusArguments(unittest.TestCase):
    """No refusal template of the host launcher or the Tailscale key is filled with an exit value: the calls that fill them pass no ``status``."""

    def test_no_call_passes_a_status_to_a_template(self) -> None:
        for relative in ("scripts/infra/host.py", "scripts/infra/tailscale_key.py"):
            for node in ast.walk(ast.parse((ROOT / relative).read_text())):
                if isinstance(node, ast.Call):
                    with self.subTest(file=relative, line=node.lineno):
                        self.assertNotIn("status", [keyword.arg for keyword in node.keywords])


MARK = "zqmark"
# A configuration that the loader accepts, with the marker in every value whose pattern allows it. ENVIRONMENT has two closed values.
CONFIGURATION = {
    "AWS_REGION": f"zq-{MARK}-1",
    "AWS_PROFILE": f"{MARK}_profile",
    "AWS_ACCOUNT_ID": f"{FIGURE:012d}",
    "PROJECT_NAME": f"{MARK}_project",
    "ENVIRONMENT": "dev",
    "S3_BUCKET": f"{MARK}-bucket",
    "IMAGE_REPOSITORY": f"{MARK}/{MARK}-image",
    "TAILSCALE_CLIENT_ID": f"{MARK}-client",
    "TAILSCALE_AUDIENCE": f"{MARK}-audience",
    "EVIDENCE_VERIFIER_KEY": f"/{MARK}/verifier.pub",
    "EXTERNAL_SECRETS_SOURCE": "prompt",
}

MARKED_BINDING = {
    "run_id": f"{MARK}{FIGURE}",
    "commit": MARKER,
    "backend": MARKER,
    "region": CONFIGURATION["AWS_REGION"],
    "bucket": CONFIGURATION["S3_BUCKET"],
    "workspace": MARKER,
    "state_keys": [MARKER],
    "status": MARKER,
    "bucket_creation": MARKER,
    "bucket_mode": MARKER,
}


def marked_environment(folder: Path) -> dict[str, str]:
    return {
        "HOME": str(folder / "home"),
        "NESSIE_URI": f"http://{MARK}.invalid:{FIGURE}/api/v2",
        "RAW_COPY_STATE_DIR": str(folder / f"{MARKER}_ledger"),
        "STREAM_CHECKPOINT_DIR": str(folder / MARKER),
    }


def child_text(program: str, args: Sequence[str], **_: Any) -> CompletedProcess[str]:
    """Every child program fails with the marker in both streams and the figure as its exit value."""
    return CompletedProcess([program, *args], FIGURE, f"{REPLY_MARKER} {MARK} {FIGURE}\n", f"{REPLY_MARKER} {MARK} failed with {FIGURE}\n")


def marked_answer(program: str, args: Sequence[str], **_: Any) -> CompletedProcess[str]:
    """Every child program succeeds with a JSON reply whose values hold the marker: an AWS read of a bucket's settings or rules, for example."""
    reply = {
        "Status": REPLY_MARKER,
        "PublicAccessBlockConfiguration": {"BlockPublicAcls": REPLY_MARKER},
        "TagSet": [{"Key": REPLY_MARKER, "Value": REPLY_MARKER}],
        "Rules": [
            {"ID": REPLY_MARKER, "Status": REPLY_MARKER},
            {"ID": REPLY_MARKER, "Status": "Enabled", "Filter": {"Prefix": ""}, "Expiration": {"Days": FIGURE}},
        ],
    }
    return CompletedProcess([program, *args], 0, json.dumps(reply), "")


def child_bytes(program: str, args: Sequence[str], **_: Any) -> CompletedProcess[bytes]:
    return CompletedProcess([program, *args], FIGURE, f"{REPLY_MARKER} {FIGURE}\n".encode(), f"{REPLY_MARKER} failed with {FIGURE}\n".encode())


def child_quiet(_program: str, _args: Sequence[str], **_: Any) -> int:
    return FIGURE


REPLY_BODY = json.dumps({"message": f"{REPLY_MARKER} {FIGURE}", "errorCode": REPLY_MARKER, "detail": [REPLY_MARKER]}).encode()
REPLY = f"HTTP/1.1 500 {MARKER}\r\nContent-Type: application/json\r\nContent-Length: {len(REPLY_BODY)}\r\nX-Marker: {MARKER}\r\n\r\n".encode() + REPLY_BODY


class Wire:
    """The socket of a marked service: its one reply is ``REPLY``."""

    def makefile(self, *_: Any, **__: Any) -> io.BytesIO:
        return io.BytesIO(REPLY)

    def settimeout(self, _seconds: float | None) -> None:
        return None

    def shutdown(self, _how: int) -> None:
        return None

    def close(self) -> None:
        return None


class Connection:
    """``http.client.HTTPConnection`` for a marked service, which answers 500 with the marker in its reason, its headers and its body. ``refused`` refuses
    the connection instead, with the marker in the text of the error."""

    refused = False

    def __init__(self, *_: Any, **__: Any) -> None:
        self.sock: Wire | None = None

    def request(self, *_: Any, **__: Any) -> None:
        if self.refused:
            raise ConnectionRefusedError(f"{MARKER} refused at {FIGURE}")
        self.sock = Wire()

    def getresponse(self) -> http.client.HTTPResponse:
        response = http.client.HTTPResponse(Wire())  # type: ignore[arg-type]
        response.begin()
        return response

    def connect(self) -> None:
        self.request()

    def close(self) -> None:
        return None


class Refused(Connection):
    refused = True


def child_quiet_success(_program: str, args: Sequence[str], **_: Any) -> CompletedProcess[str]:
    """A child program that succeeds and says nothing, so a command gets past its reads to the decision that the case is about."""
    return CompletedProcess(list(args), 0, "", "")


class MarkedEngine:
    """A Docker engine for the one Spark slot whose job fails with ``status`` and the marker in both of its streams, then removes its own container."""

    def __init__(self, status: int) -> None:
        self.status = status
        self.owner: str | None = None

    def __call__(self, words: Sequence[str], _timeout: float) -> CompletedProcess[str]:
        if list(words[:2]) == ["container", "ls"]:
            return CompletedProcess(list(words), 0, "" if self.owner is None else f"{'e7' * 32}|exited|{self.owner}\n", "")
        if "run" in words:
            self.owner = words[words.index("--label") + 1].split("=", 1)[1]
            return CompletedProcess(list(words), self.status, f"{REPLY_MARKER} rows {FIGURE}\n", f"{REPLY_MARKER} failed at {FIGURE}\n")
        self.owner = None
        return CompletedProcess(list(words), 0, "", "")


@contextlib.contextmanager
def marked_world(
    folder: Path, connection: type[Connection] = Connection, child: Callable[..., CompletedProcess[str]] = child_text, touched: list[str] | None = None
) -> Iterator[None]:
    """Stand in for every child program, the configuration file and every HTTP service of the loaded project modules, and send the files that a command keeps
    to ``folder``. ``touched`` gets ``child`` for each child program that a command starts and ``http`` for each request."""
    seen = [] if touched is None else touched

    def recorded(stand_in: Callable[..., Any]) -> Callable[..., Any]:
        def run(*args: Any, **kwargs: Any) -> Any:
            seen.append("child")
            return stand_in(*args, **kwargs)

        return run

    def opened(*args: Any, **kwargs: Any) -> Connection:
        made = connection(*args, **kwargs)
        request = made.request

        def recorded_request(*request_args: Any, **request_kwargs: Any) -> None:
            seen.append("http")
            request(*request_args, **request_kwargs)

        vars(made)["request"] = recorded_request
        return made

    from scripts import aws_cli, process, project_config
    from scripts.infra import state_bootstrap

    swaps = {
        id(process.run_command): recorded(child),
        id(process.run_bytes): recorded(child_bytes),
        id(process.run_discarding_output): recorded(child_quiet),
        id(project_config.load_configuration): lambda *_, **__: dict(CONFIGURATION),
    }
    with contextlib.ExitStack() as stack:
        for module in list(sys.modules.values()):
            if not isinstance(module, types.ModuleType) or not module.__name__.startswith(("scripts.", "spark.", "replay.", "orchestration.")):
                continue
            for name, value in list(vars(module).items()):
                if id(value) in swaps:
                    stack.enter_context(mock.patch.object(module, name, swaps[id(value)]))
            # The infra commands build their run folders under the repository: each keeps them in ``folder`` instead.
            if module.__name__.startswith(("scripts.infra.", "scripts.evidence.")) and vars(module).get("ROOT") is ROOT:
                stack.enter_context(mock.patch.object(module, "ROOT", folder))
        stack.enter_context(mock.patch.object(http.client, "HTTPConnection", opened))
        stack.enter_context(mock.patch.dict(os.environ, marked_environment(folder)))
        stack.enter_context(mock.patch.object(aws_cli, "RAW_ERRORS", folder / "raw_errors"))
        stack.enter_context(mock.patch.object(state_bootstrap, "RUNS", folder / "runs"))
        stack.enter_context(mock.patch.object(time, "sleep", lambda _seconds: None))
        yield


# The folders of the operator commands that the scan reads, and the Spark launcher: a module with a ``__main__`` block in one of them is an entry point.
OPERATOR_FOLDERS = (
    "scripts/stack",
    "scripts/infra",
    "scripts/evidence",
    "scripts/ingestion",
    "scripts/images",
    "scripts/sample",
    "replay/service",
    "spark/streaming",
)
OPERATOR_FILES = ("spark/launcher.py",)
OP_FOLDER = "orchestration/surgical_risk"
# The commands whose kept files may hold a child's raw output: the operational commands that handle no project data, whose raw folder is the debugging copy
# of Terraform, Ansible, the AWS command line and the image tools (lead rule E4, item 3, as the lead narrowed it on Dec 5 2026). Every other command keeps
# only fixed codes and its own observations. ``scripts.stack.lifecycle`` checks the bucket's lifecycle rules through the AWS command line and
# ``scripts.stack.k3s_limits`` checks the rendered k3s chart: both read infrastructure settings, never project data, and their problem lists are the
# operator's debugging copy.
KEPT_RAW_ALLOWED = ("scripts.infra.", "scripts.images.", "scripts.stack.lifecycle ", "scripts.stack.k3s_limits ")
# An entry point that no case drives, with the reason. The list is short and every entry is still scanned (``EntryPoints``).
SKIPPED: dict[str, str] = {}


def file_states(folder: Path) -> dict[Path, tuple[int, int]]:
    """The size and modification time of every file under ``folder`` that can be listed."""
    found: dict[Path, tuple[int, int]] = {}
    for parent, _, names in os.walk(folder):
        for name in names:
            path = Path(parent) / name
            with contextlib.suppress(OSError):
                state = path.lstat()
                found[path] = (state.st_size, state.st_mtime_ns)
    return found


def marked_kept_files(folder: Path, before: dict[Path, tuple[int, int]]) -> list[str]:
    """The files under ``folder`` that a command made or changed and that hold the marker of a reply."""
    found = []
    for path, state in file_states(folder).items():
        if before.get(path) != state and path.is_file() and not path.is_symlink():
            with contextlib.suppress(OSError):
                if REPLY_MARKER.encode() in path.read_bytes():
                    found.append(str(path.relative_to(folder)))
    return found


def marked_job_failure(folder: Path) -> Callable[..., None]:
    """A Spark job that writes the marker to its error output, through Python and through the descriptor that the JVM writes to, and fails with it."""

    def run(*_: Any, **__: Any) -> None:
        sys.stderr.write(f"{REPLY_MARKER} {FIGURE}\n")
        os.write(2, b"")
        raise RuntimeError(f"{REPLY_MARKER} at {folder} {FIGURE}")

    return run


def has_main_block(path: Path) -> bool:
    """Whether the module runs as a program: a top-level ``if __name__ == "__main__":``."""
    for node in ast.parse(path.read_text()).body:
        test = node.test if isinstance(node, ast.If) else None
        if isinstance(test, ast.Compare) and isinstance(test.left, ast.Name) and test.left.id == "__name__":
            return True
    return False


def scanned_modules() -> list[str]:
    """Each module of the operator folders, in any subfolder, that runs as a program: one with a ``__main__`` block, and every ``__main__.py``, which
    ``python -m <package>`` runs whole."""
    paths = sorted({path for folder in OPERATOR_FOLDERS for path in (ROOT / folder).rglob("*.py")} | {ROOT / name for name in OPERATOR_FILES})
    return [".".join(path.relative_to(ROOT).with_suffix("").parts) for path in paths if path.name == "__main__.py" or has_main_block(path)]


# The command whose first word is a name that a table of another module checks, and the table: the Spark launcher runs the job that ``refusal_of`` finds in
# ``JOB_WORKLOADS``, so each job is one of its subcommands. The table is read from the source like every other name, never by running the command.
VERB_TABLES = {"spark.launcher": ("scripts/stack/job_workloads.py", "JOB_WORKLOADS")}


def module_path(module_name: str) -> Path:
    return ROOT.joinpath(*module_name.split(".")).with_suffix(".py")


def literal_strings(node: ast.expr | None) -> list[str] | None:
    """The strings of a literal: one string, or a tuple, list or set of strings, or the keys of a dict with string keys; None for anything else."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    if isinstance(node, (ast.Tuple, ast.List, ast.Set)) and all(isinstance(item, ast.Constant) and isinstance(item.value, str) for item in node.elts):
        return [item.value for item in node.elts if isinstance(item, ast.Constant) and isinstance(item.value, str)]
    if isinstance(node, ast.Dict) and all(isinstance(key, ast.Constant) and isinstance(key.value, str) for key in node.keys):
        return [key.value for key in node.keys if isinstance(key, ast.Constant) and isinstance(key.value, str)]
    return None


def module_constants(tree: ast.Module) -> dict[str, list[str]]:
    """The module-level names bound to a literal of strings (``literal_strings``)."""
    found: dict[str, list[str]] = {}
    for node in tree.body:
        target, value = (node.targets[0], node.value) if isinstance(node, ast.Assign) and len(node.targets) == 1 else (None, None)
        if isinstance(node, ast.AnnAssign):
            target, value = node.target, node.value
        strings = literal_strings(value)
        if isinstance(target, ast.Name) and strings is not None:
            found[target.id] = strings
    return found


def reads_argv(node: ast.AST) -> bool:
    """Whether the expression holds ``sys.argv``."""
    return any(
        isinstance(part, ast.Attribute) and part.attr == "argv" and isinstance(part.value, ast.Name) and part.value.id == "sys" for part in ast.walk(node)
    )


def manual_verbs(tree: ast.Module) -> list[str]:
    """The first words that a command without a parser compares its command line with: ``words == ["values"]``, ``words[0] == "limit-range"``, or
    ``verb in ("render", "write")`` for a name bound to the first word."""
    argv_names = {
        target.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign) and reads_argv(node.value)
        for target in node.targets
        if isinstance(target, ast.Name)
    }

    def is_words(node: ast.expr) -> bool:
        return (isinstance(node, ast.Name) and node.id in argv_names) or (
            isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Slice) and reads_argv(node)
        )

    def is_first(node: ast.expr) -> bool:
        if not isinstance(node, ast.Subscript) or not is_words(node.value):
            return False
        index = node.slice
        return (isinstance(index, ast.Constant) and index.value == 0) or (isinstance(index, ast.Slice) and index.lower is None)

    verb_names = {
        target.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign) and any(is_first(part) for part in ast.walk(node.value) if isinstance(part, ast.expr))
        for target in node.targets
        if isinstance(target, ast.Name)
    }
    found: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Compare):
            continue
        for left, compared in zip([node.left, *node.comparators], node.comparators, strict=False):
            for side, other in ((left, compared), (compared, left)):
                strings = literal_strings(other)
                if strings is None:
                    continue
                sequence = isinstance(other, (ast.List, ast.Tuple))
                leading = is_words(side) or (is_first(side) and isinstance(side, ast.Subscript) and isinstance(side.slice, ast.Slice))
                if sequence and leading:
                    found.append(strings[0])
                elif (is_first(side) and isinstance(other, ast.Constant)) or (isinstance(side, ast.Name) and side.id in verb_names):
                    found.extend(strings)
    return found


def subcommands(module_name: str) -> list[str]:
    """The subcommands of a command, read from its source and never by running it (lead rule E5): each name given to ``add_parser``, each choice of a
    positional ``command`` or ``action``, each first word that a command without a parser compares its command line with (``manual_verbs``), and for a
    command of ``VERB_TABLES`` the keys of its table. A name may be a literal, a module-level name bound to one, or a loop's name over one."""
    if module_name in VERB_TABLES:
        source, name = VERB_TABLES[module_name]
        return module_constants(ast.parse((ROOT / source).read_text())).get(name, [])
    tree = ast.parse(module_path(module_name).read_text())
    constants = module_constants(tree)
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}

    def named(node: ast.expr) -> list[str]:
        """The strings of a literal, or of a name: the loop that binds it around ``node`` first, then a module-level name."""
        if not isinstance(node, ast.Name):
            return literal_strings(node) or []
        around: ast.AST | None = node
        while around is not None:
            if isinstance(around, ast.For) and isinstance(around.target, ast.Name) and around.target.id == node.id:
                iterated = around.iter
                return literal_strings(iterated) or (constants.get(iterated.id, []) if isinstance(iterated, ast.Name) else [])
            around = parents.get(around)
        return constants.get(node.id, [])

    found: list[str] = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
            continue
        if node.func.attr == "add_parser" and node.args:
            found.extend(named(node.args[0]))
        if node.func.attr == "add_argument" and node.args and literal_strings(node.args[0]) in (["command"], ["action"]):
            found.extend(strings for keyword in node.keywords if keyword.arg == "choices" for strings in named(keyword.value))
    found.extend(manual_verbs(tree))
    return list(dict.fromkeys(found))


def scanned_entry_points() -> set[str]:
    """Each scanned module, or each of its subcommands when its parser has them, as ``<module>`` or ``<module> <subcommand>``."""
    return {f"{name} {sub}" if sub else name for name in scanned_modules() for sub in (subcommands(name) or [""])}


def scanned_ops() -> set[str]:
    """Each function in the Dagster code location that ``@op`` or ``@op(...)`` decorates, as ``<module>.<function>``."""
    found = set()
    for path in sorted((ROOT / OP_FOLDER).glob("*.py")):
        for node in ast.parse(path.read_text()).body:
            if isinstance(node, ast.FunctionDef) and any(op_decorator(decorator) for decorator in node.decorator_list):
                found.add(f"{path.stem}.{node.name}")
    return found


def op_decorator(node: ast.expr) -> bool:
    target = node.func if isinstance(node, ast.Call) else node
    return isinstance(target, ast.Name) and target.id == "op"


@contextlib.contextmanager
def sentinel(target: str) -> Iterator[list[int]]:
    """Count the calls of ``target`` (``module:qualname``) while it runs as before: a module-level function is wrapped in every loaded module that holds it,
    a method on its class. The count proves that a case reached the call that fails, and not an earlier refusal."""
    module_name, _, qualname = target.partition(":")
    owner: Any = importlib.import_module(module_name)
    *parents, name = qualname.split(".")
    for part in parents:
        owner = getattr(owner, part)
    raw = owner.__dict__[name] if parents else getattr(owner, name)
    original = raw.__func__ if isinstance(raw, (staticmethod, classmethod)) else raw
    calls: list[int] = []

    def spy(*args: Any, **kwargs: Any) -> Any:
        calls.append(1)
        return original(*args, **kwargs)

    with contextlib.ExitStack() as stack:
        if parents:
            stack.enter_context(mock.patch.object(owner, name, type(raw)(spy) if isinstance(raw, (staticmethod, classmethod)) else spy))
        else:
            for module in list(sys.modules.values()):
                if isinstance(module, types.ModuleType) and module.__name__.startswith(PROJECT_PACKAGES):
                    for held, value in list(vars(module).items()):
                        if value is original:
                            stack.enter_context(mock.patch.object(module, held, spy))
        yield calls


PROJECT_PACKAGES = ("scripts.", "spark.", "replay.", "orchestration.")


@dataclasses.dataclass(frozen=True)
class Drive:
    """One run of an entry point: its command line, and ``reach``, the call that its failure passes through (``child`` for a child program, ``http`` for a
    service's reply, else ``module:qualname``). The other fields are as ``CommandFailures.command`` takes them."""

    argv: tuple[str, ...]
    reach: str
    by_sys_argv: bool = False
    patches: tuple[tuple[str, str, object], ...] = ()
    keywords: dict[str, Any] | None = None
    child: Callable[..., CompletedProcess[str]] | None = None
    stdin: str = ""
    silent: bool = False
    connections: tuple[type[Connection], ...] = (Connection, Refused)


class CommandFailures(Marked):
    """Every entry point that the scan finds, run through its ``main`` with the marker in its configuration, its typed names and paths, its files, its
    children's output and exit values, and its services' replies. Each run first shows that it reached the call that fails (``Drive.reach``); then its
    failure must show fixed text or closed codes. An exception that leaves the command is shown as Python would show it, with its traceback, and must hold
    no marker either."""

    def setUp(self) -> None:
        super().setUp()
        self.before = self.held_outside()
        (self.folder / "runs").mkdir()
        (self.folder / "home").mkdir()
        self.marked = self.folder / f"{MARKER}.json"
        self.marked.write_text(json.dumps({MARKER: MARKER, "run_id": MARKER, "value": FIGURE}) + "\n")
        self.text = self.folder / f"{MARKER}.txt"
        self.text.write_text(f"{MARKER},{FIGURE}\n")
        self.binding = self.folder / "runs" / f"{MARKER}_binding.json"
        self.binding.write_text(json.dumps(MARKED_BINDING) + "\n")
        self.odd_binding = self.folder / "runs" / f"{MARKER}_odd.json"
        self.odd_binding.write_text(self.marked.read_text())

    @staticmethod
    def held_outside() -> list[str]:
        """The names in the runs folder of the repository and whether the project's state folder under the real home folder exists, which no case may
        change. Other programs add their own folders beside the project's, so only the project's is watched."""
        state = Path.home().joinpath(*local_state.STATE_ROOT_PARTS[:-1])
        runs = ROOT / "runs"
        names = sorted(runs.iterdir()) if runs.is_dir() else []
        return [f"{runs}/{path.name}" for path in names] + [f"{state} exists: {state.exists()}"]

    def tearDown(self) -> None:
        self.assertEqual(self.before, self.held_outside(), "a command wrote outside the folder of the case")
        super().tearDown()

    def words(self, argv: Sequence[str]) -> list[str]:
        values = {
            "{folder}": str(self.folder),
            "{json}": str(self.marked),
            "{text}": str(self.text),
            "{binding}": str(self.binding),
            "{odd_binding}": str(self.odd_binding),
            "{new}": str(self.folder / f"{MARKER}_new.txt"),
        }
        return [values.get(word, word) for word in argv]

    def command(self, module_name: str, drive: Drive, connection: type[Connection]) -> tuple[object, str, str, bool]:
        """Run the command's ``main`` as ``drive`` says and return its exit value, its standard output, its standard error, with the traceback of an
        exception that left it, and whether the run reached ``drive.reach``. Each of ``drive.patches`` names a module, a name in it and what stands in for
        it: a marked file (``{json}``, ``{text}``, ...) for a path, or any other value."""
        words = self.words(drive.argv)
        touched: list[str] = []
        code: object
        with contextlib.ExitStack() as stack:
            if module_name.startswith("replay."):
                stack.enter_context(mock.patch.dict(sys.modules, stand_ins()))
            module = importlib.import_module(module_name)
            for target, name, value in drive.patches:
                stand_in = Path(self.words([value])[0]) if isinstance(value, str) else value
                stack.enter_context(mock.patch.object(importlib.import_module(target), name, stand_in))
            stack.enter_context(marked_world(self.folder, connection, drive.child or child_text, touched))
            calls = stack.enter_context(sentinel(drive.reach)) if ":" in drive.reach else []
            stack.enter_context(mock.patch.object(sys, "stdin", io.TextIOWrapper(io.BytesIO(drive.stdin.encode()))))
            out, err = stack.enter_context(captured())
            try:
                if drive.by_sys_argv:
                    with mock.patch.object(sys, "argv", [module_name, *words]):
                        code = module.main(**(drive.keywords or {}))
                else:
                    code = module.main(words, **(drive.keywords or {}))
            except SystemExit as stop:
                code = stop.code
            except Exception:  # noqa: BLE001 - Python shows an exception that leaves a command with its traceback, so the case does too
                code = "escaped"
                err.write(traceback.format_exc())
        if drive.reach == "patched":
            held_values = [held for _, _, value in drive.patches for held in (vars(value).values() if isinstance(value, SimpleNamespace) else [value])]
            mocks = [held for held in held_values if isinstance(held, mock.Mock)]
            reached = bool(mocks) and all(held.called for held in mocks)
        else:
            reached = bool(calls) if ":" in drive.reach else drive.reach in touched
        return code, out.getvalue(), err.getvalue(), reached

    def good_binding(self) -> str:
        """A binding that fits the marked configuration, so a command gets past its checks to the bucket's settings."""
        path = self.folder / "runs" / f"{MARKER}_good.json"
        state = local_state.state_folder("dev", home=self.folder / "home") / local_state.STATE_NAME
        binding = MARKED_BINDING | {
            "backend": "environment",
            "state_keys": [str(state)],
            "status": "verified",
            "bucket_creation": "none",
            "bucket_mode": "permanent",
        }
        path.write_text(json.dumps(binding) + "\n")
        return str(path)

    def drives(self) -> list[tuple[str, Drive]]:
        """Each entry point with the runs that drive it to a failure. The files a run needs are written here, in the folder of the case."""
        from scripts import project_config
        from scripts.images import publish
        from scripts.stack import limits

        table: list[tuple[str, Drive]] = []

        def add(entry: str, *argvs: Sequence[str], reach: str, **options: Any) -> None:
            table.extend((entry, Drive(tuple(argv), reach, **options)) for argv in argvs)

        def good_or(good: str, kind: str) -> str:
            """A marked binding is refused by its checks and an odd one by its reader; a good one reaches ``good``."""
            return good if kind == "good" else "scripts.infra.state_bootstrap:read_binding"

        pin_files = []
        for number, entry in enumerate(({"tag": MARKER}, {"tag": MARKER, "digest": MARKER}, {"tag": f"{MARK}/x:{MARKER}-1-{'a' * 12}", "digest": MARKER})):
            pin_file = self.folder / f"{MARKER}_pins_{number}.yml"
            pin_file.write_text(json.dumps({"images": {MARKER: entry}}) + "\n")
            pin_files.append(["render", "--pins", str(pin_file)])
        add(
            "scripts.images.pins render",
            ["render", "--pins", "{json}"],
            ["render", "--pins", "{text}"],
            ["render", "--pins", "{folder}"],
            reach="scripts.images.pins:load",
        )
        add("scripts.images.pins render", *pin_files, reach="scripts.images.pins:validate")
        add("scripts.images.publish", [], reach="child")
        refused = publish.PublishError(f"{MARKER} refused", exit_status=FIGURE % 256, findings=(f"{MARKER} CVE-{FIGURE}",))
        add("scripts.images.publish", [], reach="patched", patches=(("scripts.images.publish", "publish", mock.Mock(side_effect=refused)),))
        add(
            "scripts.images.trivy_scan",
            [],
            reach="scripts.images.trivy_scan:load_databases",
            keywords={"trivy": f"{MARKER}_trivy", "cache": self.folder / MARKER, "database_file": self.marked},
        )

        # The binding of a marked backend is refused by the checks of the binding, an odd one by its reader, and a good one at a later call: the state
        # file, the plan's inputs or the tracked provider lock (``BINDING_REACH``).
        for binding, kind in ((["--binding", "{binding}"], "marked"), (["--binding", "{odd_binding}"], "odd"), (["--binding", self.good_binding()], "good")):
            add("scripts.infra.host check", ["check", "--host-name", "platform-dev", "--instance-id", "i-0123abcd", *binding], reach="child", by_sys_argv=True)
            add("scripts.infra.host stop", ["stop", *binding], reach=good_or("scripts.infra.local_state:read_seal", kind), by_sys_argv=True)
            add("scripts.infra.host start", ["start", *binding], reach=good_or("scripts.infra.host:host_start", kind), by_sys_argv=True)
            add("scripts.infra.host up", ["up", "--confirm", MARKER, *binding], reach=good_or("child", kind), by_sys_argv=True)
            add("scripts.infra.inventory", binding, reach=good_or("scripts.infra.local_state:read_seal", kind), by_sys_argv=True)
            add(
                "scripts.infra.runner_place", [f"tests/e2e/{MARKER}.py", *binding], reach=good_or("scripts.infra.local_state:read_seal", kind), by_sys_argv=True
            )
            for sub in ("create", "verify", "migrate-binding"):
                add(
                    f"scripts.infra.state_bootstrap {sub}",
                    [sub, *binding],
                    reach=good_or({"create": "child", "verify": "child", "migrate-binding": "scripts.infra.state_bootstrap:migrate_binding"}[sub], kind),
                    by_sys_argv=True,
                )
            add(
                "scripts.infra.storage up",
                ["up", "--confirm", MARKER, *binding],
                reach="scripts.infra.storage:require_provider_hashes",
                by_sys_argv=True,
            )
            add("scripts.infra.teardown plan", ["plan", *binding], reach=good_or("scripts.infra.local_state:identity", kind), by_sys_argv=True)
            add(
                "scripts.infra.teardown destroy",
                ["destroy", "--confirm", MARKER, *binding],
                reach=good_or("scripts.infra.teardown:approval_bytes", kind),
                by_sys_argv=True,
            )
            add(
                "scripts.infra.terraform_wrapper plan",
                ["plan", *binding],
                ["plan", "--destroy", *binding],
                reach=good_or("scripts.stack.limits:load_limits", kind),
                by_sys_argv=True,
            )
            add(
                "scripts.infra.terraform_wrapper apply",
                ["apply", "--confirm", MARKER, *binding],
                reach=good_or("scripts.infra.local_state:read_seal", kind),
                by_sys_argv=True,
            )
        add("scripts.infra.state_bootstrap create", ["create", "--binding", "{json}"], reach="scripts.infra.state_bootstrap:create", by_sys_argv=True)
        add("scripts.infra.state_bootstrap verify", ["verify", "--binding", self.good_binding()], reach="child", by_sys_argv=True, child=marked_answer)
        add("scripts.infra.local_state status", ["status"], reach="scripts.infra.local_state:command", by_sys_argv=True)
        add("scripts.infra.local_state adopt", ["adopt", "--resources", str(FIGURE)], reach="scripts.infra.local_state:command", by_sys_argv=True)
        add(
            "scripts.infra.local_state install",
            ["install", "--resources", str(FIGURE), "--from", "{json}"],
            reach="scripts.infra.local_state:command",
            by_sys_argv=True,
        )

        add("scripts.ingestion.airbyte_api check", ["check", "--address", f"{MARK}.invalid:{FIGURE}"], reach="scripts.ingestion.airbyte_api:check_api_origin")
        add(
            "scripts.ingestion.cli check",
            ["check", "--selection", "{json}", "--checksum-list", "{text}", "--pairings", "{json}", "--result", "{new}"],
            reach="scripts.ingestion.closed:closed_object",
        )
        add("scripts.ingestion.cli pairings", ["pairings", "--pairings", "{new}", "--succeeded-sync", str(FIGURE)], reach="child")
        add(
            "scripts.ingestion.cli publish",
            ["publish", "--selection", "{json}", "--result", "{json}", "--reference", "{new}"],
            reach="scripts.ingestion.closed:closed_object",
        )
        add("scripts.ingestion.cli verify", ["verify", "--reference", "{json}", "--source-key", MARKER], reach="scripts.ingestion.closed:closed_object")
        add(
            "scripts.ingestion.connection render",
            [
                *("render", "--bucket", MARKER, "--region", MARKER, "--endpoint", MARKER, "--publisher-endpoint", MARKER),
                *("--source-tag", MARKER, "--destination-tag", MARKER, "--selection", "{json}"),
            ],
            reach="scripts.ingestion.closed:closed_object",
        )
        add("scripts.ingestion.connection selection", ["selection", "--selection", "{text}"], reach="scripts.ingestion.closed:parse_json")
        add("scripts.ingestion.connection selection", ["selection", "--selection", "{folder}"], reach="scripts.sample.candidates:require_own_file")
        since = ["--since", "2026-12-05T00:00:00Z", "--output", "{new}"]
        add("scripts.ingestion.copy_cost", ["--result", "{json}", "--region", MARKER, *since], reach="scripts.ingestion.check:CheckResult.from_json")
        add("scripts.ingestion.copy_cost", ["--result", "{folder}", "--region", MARKER, *since], reach="scripts.sample.candidates:require_own_file")
        failed_selection = mock.Mock(side_effect=RuntimeError(f"{MARKER} {self.folder} {FIGURE}"))
        add(
            "scripts.ingestion.copy_probe selection",
            ["selection"],
            reach="patched",
            patches=(("scripts.ingestion.copy_probe", "probe_selection", failed_selection),),
        )
        add("scripts.ingestion.copy_probe landed", ["landed", "--reference", "{json}"], reach="scripts.ingestion.closed:closed_object")
        add("scripts.ingestion.copy_probe job", ["job", "--job", "{json}", "--log", "{text}"], reach="scripts.ingestion.copy_probe:read_job")
        add("scripts.ingestion.copy_probe sample", ["sample", "--reference", "{json}", "--output", "{new}"], reach="scripts.ingestion.closed:closed_object")
        add("scripts.ingestion.fetch_list", ["--output", "{new}"], reach="child")
        run = ["--run", f"{FIGURE}abc"]
        add("scripts.ingestion.raw_copy status", ["status", "--bucket", MARKER], reach="scripts.ingestion.record_run:setting")
        add("scripts.ingestion.raw_copy start", ["start", "--bucket", MARKER, *run], reach="scripts.ingestion.record_run:setting")
        add("scripts.ingestion.raw_copy record", ["record", "--job", str(FIGURE), *run], reach="scripts.ingestion.record_run:setting")
        add(
            "scripts.ingestion.raw_copy wait",
            ["wait", "--job", str(FIGURE), *run, "--deadline-seconds", "1", "--poll-seconds", "1"],
            reach="scripts.ingestion.record_run:setting",
        )
        add("scripts.ingestion.raw_copy cancel", ["cancel", "--job", str(FIGURE), *run], reach="scripts.ingestion.record_run:setting")
        environment = marked_environment(self.folder) | {"WAREHOUSE_LOCATION": f"s3://{MARK}-bucket/warehouse/", "AIRBYTE_API_URL_FILE": str(self.text)}
        add(
            "scripts.ingestion.record_run load",
            ["load", "--run-id", MARKER, "--reference", "{json}"],
            reach="scripts.ingestion.closed:closed_object",
            keywords={"environment": environment},
        )
        add(
            "scripts.ingestion.record_run retire-airbyte",
            ["retire-airbyte", "--run-id", MARKER],
            reach="scripts.ingestion.record_run:setting",
            keywords={"environment": environment},
        )
        add("scripts.ingestion.staging_peak peak", ["peak", "--samples", "{json}", "--output", "{new}"], reach="scripts.ingestion.staging_peak:peak_record")
        add(
            "scripts.ingestion.staging_peak sample",
            ["sample", "--output", "{new}", "--node", MARKER, "--namespace", MARK, "--max-seconds", "1", "--", f"{MARKER}_kubectl"],
            reach="scripts.ingestion.staging_peak:command_sample",
        )
        rows = self.folder / f"{MARKER}_tracks.csv"
        rows.write_text("caseid,tname,tid\n" + "".join(f"{number},SNUADC/ART,{number}\n" for number in range(FIGURE)))
        add(
            "scripts.ingestion.track_list check",
            ["check", "--file", "{text}"],
            ["check", "--file", str(rows)],
            reach="scripts.ingestion.track_list:file_problems",
        )
        add("scripts.ingestion.track_list check", ["check", "--file", "{folder}"], reach="scripts.sample.candidates:require_own_file")

        add(
            "scripts.sample.candidates check",
            ["check", "--candidates", "{json}", "--tracks", "{text}", "--release", "{json}"],
            reach="scripts.sample.candidates:parse_candidates",
        )
        add(
            "scripts.sample.candidates build",
            ["build", "--release", "{json}", "--tracks", "{text}", "--output", "{new}"],
            reach="scripts.sample.candidates:main",
        )
        add(
            "scripts.sample.candidates tracks",
            ["tracks", "--release", "{json}", "--candidates", "{json}", "--case-files", "{folder}", "--output", "{new}"],
            reach="scripts.sample.candidates:parse_candidates",
        )

        limits_file = self.folder / "limits.yml"
        limits_file.write_text(GOOD.replace("group: batch", f"group: {MARKER}"))
        (self.folder / "compose.yml").write_text("name: synthetic\n")
        add(
            "scripts.stack.admission",
            [MARKER, "--limits", str(limits_file), "--available-mib", "1", "--running", ""],
            reach="scripts.stack.admission:check_group",
        )
        add("scripts.stack.admission", ["batch", "--limits", str(limits_file), "--available-mib", "150000"], reach="child")
        add("scripts.stack.caddy render", ["render", "{json}"], ["render", "{text}"], reach="scripts.stack.caddy:parse_route", by_sys_argv=True)
        for verb in ("write", "check"):
            add(
                f"scripts.stack.caddy {verb}",
                [verb],
                reach="scripts.stack.caddy:parse_route",
                by_sys_argv=True,
                patches=(("scripts.stack.caddy", "ROUTES_FILE", "{json}"),),
            )
        add("scripts.stack.capacity_sampler", ["--output", "{folder}"], ["--output", "{json}"], reach="scripts.ingestion.output_file:check_new_output")
        add(
            "scripts.stack.disk_summary",
            ["--phase", "copy={json}", "--phase", "retry={text}", "--output", "{new}"],
            reach="scripts.stack.disk_summary:summarize",
        )
        # The existing-machine adapter: a name in no usual form is refused before anything starts, and a usual one reaches the program or the settings.
        machine = ["--address", "vm.example", "--user", "operator"]
        approved = [*machine, "--host-key-fingerprint", f"SHA256:{'A' * 43}"]
        credentials = "scripts.infra.vm_deploy:refuse_credentials"
        add("scripts.infra.vm_deploy up", ["up", "--address", f"{MARKER}/x", "--user", MARKER], ["up", *machine], reach=credentials, by_sys_argv=True)
        add("scripts.infra.vm_deploy up", ["up", *approved], reach="scripts.infra.vm_deploy:vm_configuration", by_sys_argv=True)
        add("scripts.infra.vm_deploy check", ["check", *machine], ["check", *approved], reach="child", by_sys_argv=True)
        for sub in ("start", "stop"):
            add(f"scripts.infra.vm_deploy {sub}", [sub, "--address", MARKER, "--user", MARKER], reach=credentials, by_sys_argv=True)
        starter = ["--requests", "{folder}", "--results", "{folder}"]
        add("scripts.stack.host_starter", starter, reach="scripts.stack.host_starter:run_once")
        add("scripts.stack.host_starter", [*starter, "--one-offs"], reach="scripts.stack.host_starter:run_jobs_once")
        compose = ["--compose-directory", "{folder}", "--available-mib", "1"]
        add("scripts.stack.groups up", ["up", MARKER, *compose, "--wait-seconds", "0"], reach="scripts.stack.groups:admit", child=child_quiet_success)
        add("scripts.stack.groups up", ["up", MARKER, *compose], reach="child")
        add("scripts.stack.groups down", ["down", MARKER, *compose], reach="child")
        add("scripts.stack.heavy_inputs", [], reach="scripts.stack.limits:parse_limits", patches=(("scripts.stack.heavy_inputs", "LIMITS_FILE", "{json}"),))
        for words in (["values"], ["limit-range", MARKER]):
            marked_k3s_limits = mock.Mock(side_effect=lambda *_: limits.load_limits(self.marked))
            add(
                f"scripts.stack.k3s_limits {words[0]}",
                words,
                reach="patched",
                by_sys_argv=True,
                patches=(("scripts.stack.k3s_limits", "load_limits", marked_k3s_limits),),
            )
        add(
            "scripts.stack.k3s_limits check-chart",
            ["check-chart"],
            reach="scripts.stack.k3s_limits:chart_problems",
            by_sys_argv=True,
            stdin=f"{REPLY_MARKER}: {{enabled: {FIGURE}}}\n",
        )
        declared = self.folder / "infra"
        declared.mkdir(exist_ok=True)
        (declared / f"{MARKER}.tf").write_text(f'resource "aws_s3_bucket_lifecycle_configuration" "{MARKER}" {{}}\n')
        add("scripts.stack.lifecycle check", ["check"], reach="child", patches=(("scripts.stack.lifecycle", "INFRA_FOLDER", "{folder}"),))
        add(
            "scripts.stack.lifecycle check",
            ["check"],
            reach="scripts.stack.lifecycle:expiring_rule_problems",
            patches=(("scripts.stack.lifecycle", "INFRA_FOLDER", str(declared)),),
            child=marked_answer,
        )
        read_limits = limits.load_limits
        marked_limits = mock.Mock(side_effect=lambda *_: read_limits(self.marked))
        add("scripts.stack.limits render", ["render"], reach="patched", by_sys_argv=True, patches=(("scripts.stack.limits", "load_limits", marked_limits),))
        add("scripts.stack.nessie initialise", ["initialise", "--namespace", f"{MARK}_namespace", "--branch", MARKER], reach="http")
        settings = groups.Settings(compose_directory=self.folder, project=f"{MARKER}_stack")
        add(
            "scripts.stack.spark_run",
            ["table_checks", "--staging", f"/staging/{MARKER}"],
            reach="patched",
            patches=(
                ("scripts.stack.spark_run", "settings_from_environment", mock.Mock(return_value=settings)),
                ("scripts.stack.spark_slot", "local_docker", mock.Mock(return_value=MarkedEngine(FIGURE % 256))),
            ),
            keywords={"running": lambda _timeout: ()},
            connections=(Connection,),
        )
        hidden = self.folder / MARKER
        (hidden / MARKER).mkdir(parents=True, exist_ok=True)
        hidden.chmod(0)
        self.addCleanup(hidden.chmod, 0o700)
        add("scripts.stack.staging_walk", [f"{hidden}/{MARKER}*"], reach="scripts.stack.staging_walk:expand_pattern", silent=True)
        add(
            "scripts.stack.tags tag",
            ["tag", "--run-id", MARKER, "--hash", "ab" * 32, "--run-folder", "{folder}", "--trunk", MARKER, "--deadline-seconds", "2"],
            reach="scripts.stack.tags:read_record",
        )
        read_configuration = project_config.load_configuration
        marked_configuration = mock.Mock(side_effect=lambda *_: read_configuration(self.marked))
        add(
            "scripts.stack.warehouse", [], reach="patched", by_sys_argv=True, patches=(("scripts.stack.warehouse", "load_configuration", marked_configuration),)
        )

        evidence = self.folder / "runs" / str(MARKED_BINDING["run_id"])
        (evidence / "acceptance").mkdir(parents=True, exist_ok=True)
        (evidence / "inventory.json").write_text("{}\n")
        (evidence / "acceptance" / f"{MARKER}\\check.json").write_text("{}\n")
        add(
            "scripts.evidence.export",
            ["--binding", "{binding}"],
            ["--binding", self.good_binding()],
            reach="scripts.evidence.manifest:manifest_problems",
            by_sys_argv=True,
        )
        export = evidence / "export"
        export.mkdir(exist_ok=True)
        (export / "evidence.tar.gz").write_bytes(b"")
        (export / "manifest.json").write_text(f'{{"{MARKER}": {FIGURE}}}')
        (export / "manifest.json").chmod(0)
        self.addCleanup((export / "manifest.json").chmod, 0o600)
        key = self.folder / f"{MARKER}_verifier.pub"
        key.write_text(f"{MARKER}\n")
        verifier = mock.Mock(return_value={"EVIDENCE_VERIFIER_KEY": str(key)})
        verify_patches = (("scripts.evidence.verify", "load_configuration", verifier),)
        add(
            "scripts.evidence.verify",
            ["--binding", self.good_binding()],
            reach="scripts.evidence.verify:verify_export",
            by_sys_argv=True,
            patches=verify_patches,
        )

        record = ["--run-record", "{json}"]
        add("replay.service.__main__ serve", ["serve", "--inbox", "{folder}", "--state", "{folder}"], reach="replay.service.serve:serve")
        add(
            "replay.service.__main__ submit",
            ["submit", "--inbox", "{folder}", "--manifest-reference", "{json}"],
            reach="replay.service.serve:submit_command",
            stdin=f'{{"{MARKER}": {FIGURE}}}',
        )
        add("replay.service.__main__ health", ["health", "--state", "{folder}"], reach="replay.service.serve:healthy", silent=True)
        for sub in ("freeze", "run", "formats"):
            add(f"replay.service.__main__ {sub}", [sub, *record], reach="replay.service.run_record:closed")
        add("replay.service.__main__ manifest", ["manifest", *record, "--out", "{new}"], reach="replay.service.run_record:closed")
        add("replay.service.__main__ observe", ["observe", *record, "--out", "{new}"], reach="replay.service.run_record:closed")
        add("replay.service.__main__ compare", ["compare", *record, "--manifest", "{json}", "--observed", "{text}"], reach="replay.service.run_record:closed")

        from scripts.stack.job_workloads import JOB_WORKLOADS

        # Every Spark job, each in its own workload: the job writes the marker to its error output and fails with it in its text.
        for job, workload in JOB_WORKLOADS.items():
            failed_job = SimpleNamespace(run_module=mock.Mock(side_effect=marked_job_failure(self.folder)))
            add(
                f"spark.launcher {job}",
                [job, MARKER],
                reach="patched",
                keywords={"environment": {"SPARK_WORKLOAD": workload}},
                patches=(("spark.launcher", "runpy", failed_job),),
            )
        add("spark.launcher table_checks", ["table_checks", MARKER], reach="spark.launcher:refusal_of", keywords={"environment": {"SPARK_WORKLOAD": MARKER}})
        add("spark.streaming.health", [], reach="spark.streaming.health:main", by_sys_argv=True, silent=True)
        return table

    def test_every_scanned_entry_point_has_a_drive_or_a_reasoned_skip(self) -> None:
        driven = {entry for entry, _ in self.drives()}
        self.assertEqual(scanned_entry_points(), driven | set(SKIPPED))
        self.assertFalse(driven & set(SKIPPED), "an entry point is both driven and skipped")

    def test_the_project_declares_no_console_entry_point_that_the_scan_would_miss(self) -> None:
        project = tomllib.loads((ROOT / "pyproject.toml").read_text())
        declared = {key: project.get("project", {}).get(key) for key in ("scripts", "gui-scripts", "entry-points")}
        self.assertEqual({}, {key: value for key, value in declared.items() if value})
        self.assertNotIn("scripts", project.get("tool", {}).get("poetry", {}))

    def test_the_skip_list_is_short_and_each_entry_is_current_and_has_its_reason(self) -> None:
        self.assertLessEqual(len(SKIPPED), 3)
        scanned = scanned_entry_points()
        for entry, reason in SKIPPED.items():
            with self.subTest(entry=entry):
                self.assertIn(entry, scanned)
                self.assertGreaterEqual(len(reason.split()), 5)

    def test_a_drive_of_a_subcommand_names_it_first(self) -> None:
        for entry, drive in self.drives():
            _, _, sub = entry.partition(" ")
            with self.subTest(entry=entry, argv=list(drive.argv)):
                if sub:
                    self.assertEqual(sub, drive.argv[0])

    def test_each_entry_point_reaches_its_failure_and_shows_no_marker(self) -> None:
        for entry, drive in self.drives():
            for connection in drive.connections:
                before = file_states(self.folder)
                code, out, err, reached = self.command(entry.split(" ")[0], drive, connection)
                kept = [] if entry.startswith(KEPT_RAW_ALLOWED) else marked_kept_files(self.folder, before)
                with self.subTest(entry=entry, argv=list(drive.argv), connection=connection.__name__):
                    self.assertEqual([], kept, "a kept file of a data process holds a marked reply")
                    self.assertTrue(reached, f"the case never reached {drive.reach}: {err[-400:]!r}")
                    self.assertNotIn(code, (0, None), f"the case reached no failure: {out!r} {err!r}")
                    self.assertTrue(drive.silent or err.strip(), "the failure said nothing")
                    self.assertNotEqual("escaped", code, f"an exception left the command: {err[-400:]!r}")
                    self.assertFalse(err.startswith("usage:") or "the command line is not valid" in err, f"the case stopped at the usage check: {err!r}")
                    self.assertHidden(out, err)


class Discovery(unittest.TestCase):
    """The scan reads the source and never runs a command (lead rule E5): a command's body can publish an image or download a database."""

    def test_discovery_imports_and_runs_no_command(self) -> None:
        from scripts.images import publish, trivy_scan

        with (
            mock.patch.object(publish, "publish") as pushed,
            mock.patch.object(trivy_scan, "fetch_databases") as downloaded,
            mock.patch.object(importlib, "import_module", side_effect=AssertionError("discovery imported a module")) as imported,
        ):
            found = scanned_entry_points()
        self.assertEqual((False, False, False), (pushed.called, downloaded.called, imported.called))
        self.assertIn("scripts.images.publish", found)

    def test_the_verbs_of_a_command_without_a_parser_are_found(self) -> None:
        from scripts.stack.job_workloads import JOB_WORKLOADS

        expected = {
            "scripts.stack.caddy": {"render", "write", "check"},
            "scripts.stack.k3s_limits": {"values", "limit-range", "check-chart"},
            "scripts.stack.limits": {"render"},
            "scripts.images.pins": {"render"},
            "scripts.infra.local_state": {"adopt", "status", "install"},
            "replay.service.__main__": {"serve", "submit", "health", "freeze", "run", "manifest", "observe", "compare", "formats"},
            "spark.launcher": set(JOB_WORKLOADS),
            "scripts.images.publish": set(),
            "scripts.stack.staging_walk": set(),
        }
        self.assertEqual(expected, {name: set(subcommands(name)) for name in expected})

    def test_a_nested_package_main_is_an_entry_point_that_the_scan_finds_without_running_it(self) -> None:
        """``python -m <package>`` runs a nested ``__main__.py`` whole, with or without a ``__main__`` block, so the scan finds it in any subfolder."""
        with tempfile.TemporaryDirectory(prefix="nested_main_") as folder:
            root = Path(folder)
            for package, body in (
                ("synthetic_guarded", 'if __name__ == "__main__":\n    raise AssertionError("ran")\n'),
                ("deep/synthetic_bare", "raise SystemExit(3)\n"),
            ):
                nested = root / "scripts" / "ingestion" / package
                nested.mkdir(parents=True)
                (nested / "__main__.py").write_text(body)
            (root / "scripts" / "ingestion" / "deep" / "helper.py").write_text("VALUE = 1\n")
            with (
                mock.patch(f"{__name__}.ROOT", root),
                mock.patch(f"{__name__}.OPERATOR_FILES", ()),
                mock.patch(f"{__name__}.OPERATOR_FOLDERS", ("scripts/ingestion",)),
            ):
                found = scanned_modules()
        self.assertEqual(["scripts.ingestion.deep.synthetic_bare.__main__", "scripts.ingestion.synthetic_guarded.__main__"], found)

    def test_the_scan_needs_no_runs_folder_in_the_checkout(self) -> None:
        with tempfile.TemporaryDirectory(prefix="clean_checkout_") as folder, mock.patch(f"{__name__}.ROOT", Path(folder)):
            held = CommandFailures.held_outside()
        self.assertEqual(1, len(held))


class UnexpectedFailures(Marked):
    """An exception that nothing in a command catches leaves through its guard: the screen shows the command's name and the type, and its traceback goes to
    ``runs/local`` with the frames and the type names only, never the exception's text (lead rule E4, item 3)."""

    def test_an_exception_that_leaves_a_command_shows_the_unexpected_row_and_keeps_no_traceback(self) -> None:
        cases: tuple[tuple[str, str, str, list[str] | None], ...] = (
            ("scripts.stack.warehouse", "configured_warehouse_location", "warehouse", None),
            ("scripts.ingestion.track_list", "pinned_track_list", "track_list", ["check", "--file", str(self.folder / MARKER)]),
            ("scripts.infra.local_state", "command", "local_state", None),
        )
        for module_name, inner, name, argv in cases:
            module = importlib.import_module(module_name)
            with self.subTest(command=module_name):
                failed = RuntimeError(f"{MARKER} at {self.folder} with {FIGURE}")
                with (
                    mock.patch.object(module, inner, side_effect=failed),
                    mock.patch.object(sys, "argv", [module_name, "status"]),
                    mock.patch.object(module, "load_configuration", return_value=dict(CONFIGURATION), create=True),
                    captured() as (out, err),
                ):
                    code = module.main() if argv is None else module.main(argv)
                self.assertEqual((1, ""), (code, out.getvalue()))
                self.assertEqual("an unexpected error stopped the command; no detail of it is shown\n", err.getvalue())
                self.assertFalse((self.local / f"{name}_traceback.txt").exists(), "no traceback is kept: a kept file holds only table codes")

    def test_an_exit_and_an_interrupt_end_a_command_with_their_rows_and_statuses(self) -> None:
        from scripts.stack import warehouse

        with mock.patch.object(warehouse, "configured_warehouse_location", side_effect=SystemExit(2)), captured() as (_, err):
            self.assertEqual((2, results.line("exited_2")), (warehouse.main(), err.getvalue()), "an exit ends with the row of its status")
        with mock.patch.object(warehouse, "configured_warehouse_location", side_effect=KeyboardInterrupt()), captured() as (out, err):
            self.assertEqual((130, "", results.line("command_interrupted")), (warehouse.main(), out.getvalue(), err.getvalue()))


class IntakeOutput(Marked):
    """``make host-up`` places the external secrets: a refused intake names no secret and no exit value; its message is kept in the run's raw folder."""

    def test_a_refused_intake_shows_fixed_text_and_keeps_the_named_reason(self) -> None:
        from scripts.infra import external_intake, host, terraform_wrapper

        refused = external_intake.IntakeError(f"the intake of external secret {MARKER} could not reach the host (exit status {FIGURE})")
        with (
            mock.patch.object(terraform_wrapper, "ROOT", self.folder),
            mock.patch.object(host, "sudo_policy_problem", return_value=None),
            mock.patch.object(external_intake, "run_intake", side_effect=refused),
            mock.patch.object(external_intake, "declared_secrets", return_value=[]),
            mock.patch.object(external_intake, "timed_prompt_source"),
            self.assertRaises(host.IntakeRefusal) as raised,
        ):
            host.place_external_secrets(f"{MARK}{FIGURE}", f"{MARK}.invalid", dict(CONFIGURATION))
        self.assertHidden(str(raised.exception), describe_error(raised.exception))
        self.assertEqual(
            "the intake of the external secrets stopped and sent nothing more; its reason is in the run's raw folder as external_intake_failure.txt",
            describe_error(raised.exception),
        )
        self.assertIn(MARKER, (self.folder / "runs" / f"{MARK}{FIGURE}" / "raw" / "external_intake_failure.txt").read_text())


class RefusalTemplates(unittest.TestCase):
    """The message templates that a launcher shows name no exit value: the formatter scan reads only the raise sites, and these texts are filled in later."""

    def test_no_shown_template_has_a_place_for_an_exit_value(self) -> None:
        from scripts.infra import host, tailscale_key

        templates = {
            "host.INTAKE_POLICY_MESSAGES": host.INTAKE_POLICY_MESSAGES,
            "host.LICENCE_MESSAGES": host.LICENCE_MESSAGES,
            "tailscale_key.MESSAGES": tailscale_key.MESSAGES,
        }
        for name, messages in templates.items():
            for code, text in messages.items():
                with self.subTest(template=name, code=code):
                    self.assertNotIn("{status}", text)
                    self.assertNotIn("exit status", text)


class MergeNotFoundOutput(unittest.TestCase):
    def test_a_merge_with_no_history_entry_shows_its_fixed_advice(self) -> None:
        error = table_checks.MergeNotFound(table_checks.MERGE_NOT_FOUND_ADVICE)
        self.assertEqual(table_checks.MERGE_NOT_FOUND_ADVICE, describe_error(error))
        self.assertTrue(table_checks.MERGE_NOT_FOUND_ADVICE.startswith("merge_not_found: "))


# The writes to standard error of the operator commands that are held lines, not advice (lead rule E7): each is shown after the command succeeded and dropped
# when it fails.
HELD_ERROR_WRITES = {
    ("scripts.ingestion.cli", "show_progress"): "the progress lines of a check, which name counts and are shown after the check passed",
    ("scripts.stack.capacity_sampler", "emit"): "the sampler's progress lines, which name a count of samples; its failure is advice (``say_error``)",
    ("replay.service.__main__", "log"): "the replay command's event log of a run that goes on; a refusal is advice (``refused_event``)",
}


class HeldOutput(Marked):
    """Lead rule E7 (Dec 5 2026): on a nonzero exit or an exception an operator command shows only its fixed advice; every other line that it wrote while it
    ran (progress on standard output, a warning, a job's line, a measured figure, a recap count) is held by ``operator_command`` and dropped. A command that
    succeeds shows the held lines in the order it wrote them."""

    def test_a_long_running_service_writes_its_log_at_once(self) -> None:
        seen: list[str] = []

        @operator_output.operator_command
        def main() -> int:
            with operator_output.live():
                sys.stderr.write("synthetic: serving\n")
                seen.append(stream.getvalue())
            return 1

        with captured() as (_, stream):
            self.assertEqual(1, main())
        self.assertEqual(["synthetic: serving\n"], seen)

    def test_every_operator_command_writes_its_advice_only_through_advise(self) -> None:
        """A write to ``sys.stderr`` of a command is held and dropped on a failure, so fixed advice written that way would vanish, and a line of progress that
        bypassed the hold would stay. Every write to standard error of a scanned module goes through ``advise``, except the held lines that
        ``HELD_ERROR_WRITES`` lists with their reason; none writes to the streams that Python keeps beside them or to descriptor 2."""
        found: set[tuple[str, str]] = set()
        for module_name in scanned_modules():
            tree = ast.parse(module_path(module_name).read_text())
            for function in (node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)):
                for node in ast.walk(function):
                    text = ast.unparse(node.func) if isinstance(node, ast.Call) else ""
                    with self.subTest(module=module_name, line=getattr(node, "lineno", 0)):
                        self.assertNotIn(text, ("sys.__stderr__.write", "sys.__stdout__.write"))
                        to_descriptor = text == "os.write" and isinstance(node, ast.Call) and ast.unparse(node.args[0]) in ("1", "2")
                        self.assertFalse(to_descriptor, "a write to descriptor 1 or 2 that bypasses the hold")
                        to_error = text == "sys.stderr.write" or (
                            text == "print"
                            and isinstance(node, ast.Call)
                            and any(item.arg == "file" and ast.unparse(item.value) == "sys.stderr" for item in node.keywords)
                        )
                        if to_error:
                            found.add((module_name, function.name))
                            self.assertIn((module_name, function.name), HELD_ERROR_WRITES, "a write to standard error that is no listed held line")
        self.assertEqual(set(HELD_ERROR_WRITES), found)

    def test_a_spark_job_that_exits_nonzero_shows_only_the_fixed_advice_and_its_exit_status(self) -> None:
        from spark import launcher

        for ending, expected_code, expected in (
            (SystemExit(2), 2, results.line("exited_2")),
            (RuntimeError(MARKER), 1, results.line("unexpected_error")),
            (SystemExit("a message"), 1, results.line("exited_1")),
        ):

            def run_job(*_args: object, ending: BaseException = ending, **_kw: object) -> None:
                sys.stderr.write("stream_features: a fixed refusal\n")
                sys.stderr.write(f"stream_features: {MARKER}\n")
                sys.stderr.write(f"raw warning {MARKER}\n")
                sys.stdout.write(f"{FIGURE}\n")
                raise ending

            with (
                self.subTest(ending=repr(ending)),
                mock.patch("spark.launcher.runpy.run_module", side_effect=run_job),
                mock.patch.object(sys, "argv", ["launcher"]),
                captured() as (out, err),
            ):
                code = launcher.main(["stream_features"], environment={"SPARK_WORKLOAD": "stream"})
            self.assertEqual((expected_code, "", expected), (code, out.getvalue(), err.getvalue()))

    def test_a_spark_job_that_succeeds_shows_its_product_after_it_ended_and_drops_its_error_lines(self) -> None:
        from spark import launcher

        def run_job(*_args: object, **_kw: object) -> None:
            sys.stderr.write("stream_features: started\n")
            sys.stdout.write("stream_features: done\n")

        with (
            mock.patch("spark.launcher.runpy.run_module", side_effect=run_job),
            mock.patch.object(sys, "argv", ["launcher"]),
            captured() as (out, err),
        ):
            code = launcher.main(["stream_features"], environment={"SPARK_WORKLOAD": "stream"})
        self.assertEqual((0, "stream_features: done\n", results.line("exited_0")), (code, out.getvalue(), err.getvalue()))

    def test_a_bronze_operation_that_failed_shows_no_measured_duration(self) -> None:
        from spark import launcher
        from spark.bronze_clinical_lab_spark import SparkAdapter

        session = mock.Mock()
        session.sql.side_effect = RuntimeError(MARKER)
        adapter = SparkAdapter(session, mock.Mock(), mock.Mock(), ValueError, mock.Mock())
        with (
            mock.patch("spark.launcher.runpy.run_module", side_effect=lambda *_a, **_k: adapter.prepare()),
            mock.patch("spark.bronze_clinical_lab_spark.time.monotonic", side_effect=[10.0, 132.5]),
            mock.patch.object(sys, "argv", ["launcher"]),
            captured() as (out, err),
        ):
            code = launcher.main(["bronze_clinical_lab"], environment={"SPARK_WORKLOAD": "bronze"})
        session.sql.assert_called_once()
        self.assertEqual((1, "", "an unexpected error stopped the command; no detail of it is shown\n"), (code, out.getvalue(), err.getvalue()))

    def test_a_host_up_whose_later_playbook_failed_shows_no_recap_count(self) -> None:
        from scripts.infra import host, state_bootstrap

        run = SimpleNamespace(backend="s3", provision_host=True, run_id="synthetic")
        peer = SimpleNamespace(address="synthetic.invalid", device_id="synthetic")
        fixed = {
            "registry_user": mock.Mock(),
            "load_run": mock.Mock(return_value=run),
            "save_plan": mock.Mock(return_value=False),
            "state_json": mock.Mock(return_value={}),
            "saved_plan": mock.Mock(return_value={}),
            "require_current_inputs": mock.Mock(),
            "heavy_memory_variables": mock.Mock(return_value={}),
            "planned_heavy_figure": mock.Mock(return_value=None),
            "deploy_variables": mock.Mock(return_value={}),
            "platform_commit": mock.Mock(return_value="synthetic"),
            "wait_until_reachable": mock.Mock(return_value=peer),
            "instance_id": mock.Mock(return_value="synthetic"),
            "record_tailscale_device": mock.Mock(),
            "workload_variables": mock.Mock(return_value={}),
            "place_external_secrets": mock.Mock(),
            "load_configuration": mock.Mock(return_value={"AWS_PROFILE": "no-such-profile", "AWS_REGION": "us-west-2", "ENVIRONMENT": "dev"}),
            "ssh_arguments": mock.Mock(return_value=[]),
            "kept_note": mock.Mock(return_value="its full output is in the run's raw folder"),
        }
        recap = f"PLAY RECAP\nplatform : ok={FIGURE} changed=0 unreachable=0 failed=0 skipped=0 rescued=0 ignored=0\n"
        child = mock.Mock(side_effect=[CompletedProcess(["ansible-playbook"], 0, recap, ""), CompletedProcess(["ansible-playbook"], 9, "", MARKER)])
        with (
            mock.patch.object(state_bootstrap, "create", return_value=0),
            mock.patch.multiple(host, **fixed),
            mock.patch.object(host, "run_command", child),
            mock.patch.object(sys, "argv", ["host", "up", "--binding", str(self.folder / "missing.json")]),
            captured() as (out, err),
        ):
            code = host.main()
        self.assertEqual((1, 2), (code, child.call_count))
        self.assertEqual(("", "refused: host error\n"), (out.getvalue(), err.getvalue()))


if __name__ == "__main__":
    unittest.main()

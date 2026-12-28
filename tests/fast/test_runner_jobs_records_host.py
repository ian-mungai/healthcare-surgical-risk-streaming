"""The live host form of the jobs and run folders runner: what it sends to the deployed stack, what it can never send, and what its cases accept.

The runner stays untracked, so each test skips when it is not on this machine. The host is a stand-in (``Host``): a clock, a run queue with one slot for the
heavy tag, and the run folders that the deployed sensor writes. No SSH, no Docker and no Dagster runs here.

Failure modes covered here:

- A run on the host launches the job that removes old runs, or sends a clock, so the deployed history loses runs.
- A launch on the host carries a field, a value or a tag that its job does not have, such as a hold outside its bounds.
- A run on the host starts, stops, restarts or recreates a deployed service, or fills the deployed history or its run folders on purpose.
- A run stays in the deployed history with no trace of who launched it, or the record calls the cleanup clean while one is not told apart.
- An answer that Dagster gives for a tag, a run ID or a name is taken for the thing asked for, although it names another one.
- A run folder counts by its name while its record is missing, unreadable or that of another run or job, or under a time that is not the run's start.
- One case applies less of that rule than another, or an entry beside the run's folder that holds no record of the run hides the folder.
- A list is read as a dictionary or by its first match, so a second tag, assertion or asset of one name that says something else is not seen.
- One run that a listing gives twice, or with no ID, counts as two runs.
- A listing of the ended runs that ends before its last page, or that leaves out a run that was seen ended, is taken for all of them, so a second folder of the
  run that it leaves out is not seen.
- A launch whose answer names an earlier run counts as a run of its own.
- A text of a run folder counts by a part of it, so a text that says something else passes.
- Two held jobs overlap with the heavy tag, or do not overlap without it, or were not held at all, and the case passes.
- The two runs of the heavy pair run in turn for another reason than the heavy tag, which Dagster does not hold on them, and the case passes.
- A hold outside its bounds runs, or its refusal is any other failure.
- A deployed stack that is not healthy, or whose web port is not read, runs a case.
- A reply of the host enters the record, the log or the console.
- The run folders of a held, a passing and a failing run are read but nothing of them gets into the run's evidence, or the export does not take the file.
- The file in the evidence says pass although a case, the teardown or the read-back of the run failed, or it is placed before they ended.
- An earlier run's pass stays in the evidence while a later run calls the host, or after one that was cut, that failed or that ran only some of the cases.
- A run that was cut leaves a job of its own that is queued or runs, and the cleanup says that nothing goes on.
- A run whose codes could not be placed after its verdict ends as a pass.
- The file in the evidence holds more of a run folder than fixed codes, such as a run ID, a time or a configuration.
- A held run's folder is not read, or it says that the run was shorter than it was held.
- A run of a selection of the cases says pass in the evidence.
- An error at or after the step that puts the pass in place, or at the release of the machine, leaves a pass that the export takes, although the run failed.
- The file that is judged is not the one that is put in place, or a pass that can be neither made void nor removed is not named.
- A stop or an error before the first try to make the evidence void, or a stop after the pass is in place, leaves a pass that no line names, or a line that
  is printed after the name hides it.
"""

from __future__ import annotations

import ast
import contextlib
import functools
import io
import itertools
import json
import os
import signal
import sys
import tempfile
import time
import types
import unittest
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from types import FrameType, SimpleNamespace
from typing import Any
from unittest import mock

from orchestration.surgical_risk.run_folder import LEFT_RUNNING_TAG, CheckFacts, RunFacts, StepFacts, build_record, folder_name, iso, left_running_tag_value
from scripts import results
from scripts.evidence.manifest import build_manifest, evidence_files
from tests.e2e import run_record
from tests.e2e.run_record import ROOT
from tests.fast import host_target, run_minimal, run_registry
from tests.fast.run_folders_stand_in import Entries, RunFolders, states
from tests.fast.runner_import import ABSENT, import_runner, present
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_operator_output import op_module

NAME = "stack_jobs_records"
RUN = "0a1b2c3d"
HEAD = "a" * 40
CONTAINER_ID = "0" * 64
# The folder of the machine's run below ``runs/``, which holds the run's evidence.
MACHINE_RUN = "20000101T000000Z_synthetic"
ANOTHER_RUN = "20000102T000000Z_synthetic"
EVIDENCE = "acceptance/orchestration_run_folders.json"
EARLIER = '{"outcome": "pass"}'
KINDS = ("held_job", "passing_run", "failing_run")
# The start of the stand-in host's clock: a synthetic moment.
START = 1_000_000.0
FINAL = ("SUCCESS", "FAILURE")
STOPS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
LINEAGE_STEPS = tuple(f"lineage_proof_{name}" for name in ("input", "output", "output_lineage_proof_output_has_rows"))
JOB_FIELDS = ("status", "startTime", "endTime", "runConfigYaml", "tags")


@functools.cache
def paging() -> Any:
    """The code location's own module of the run records, which reads Dagster's ended runs page by page."""
    return op_module("run_records")


class Host:
    """The deployed stack as the runner's target reaches it. Time moves only with the runner's sleeps and a little with each request."""

    name = "live host"
    compose_directory, secrets_directory, project = "/opt/platform/compose", "/opt/platform/secrets", ""

    def __init__(self, heavy_key: str, folders: RunFolders) -> None:
        self.heavy_key = heavy_key
        self.folders = folders
        self.now = START
        self.runs: dict[str, dict[str, Any]] = {}
        self.asked: list[str] = []
        self.commands: list[list[str]] = []
        self.health = "healthy"
        self.port = "127.0.0.1:3001\n"
        # Planted faults: the queue holds no slot for the heavy tag, every run waits for the one before it, no run is held, any hold is taken.
        self.one_slot, self.one_at_a_time, self.holds, self.bounds = True, False, True, True
        # Planted faults of the answers: a listing holds every run whatever its filter, and an answer names another thing than the one asked for.
        self.filters = True
        self.named: dict[str, str] = {}
        # Planted faults: a listing gives a run under another ID, and the graph holds one more asset before its own.
        self.listed_ids: dict[str, str] = {}
        self.first_nodes: list[dict[str, Any]] = []
        # The runs of one page of Dagster's listing, and how often a page was asked for. Planted faults: the runs that the listing leaves out, and the run that
        # is deleted once its page was read.
        self.page, self.pages = 2, 0
        self.unlisted: frozenset[str] = frozenset()
        self.deleted = ""
        self.lost_reply = 0
        self.registered: Callable[[], int] = lambda: 0
        self.registered_at_launch: list[int] = []

    def sleep(self, seconds: float) -> None:
        self.now += seconds

    def clock(self) -> float:
        return self.now

    def start_time(self, tags: dict[str, str]) -> float:
        held: list[float] = [
            run["end"] for run in self.runs.values() if self.one_at_a_time or (self.one_slot and self.heavy_key in tags and self.heavy_key in run["tags"])
        ]
        return max([self.now, *held])

    def launch(self, params: dict[str, Any]) -> dict[str, Any]:
        job = params["selector"]["jobName"]
        [config] = [op["config"] for op in params["runConfigData"].get("ops", {}).values()] or [{}]
        tags = {item["key"]: item["value"] for item in params["executionMetadata"].get("tags", [])}
        # The heavy probe jobs of the local form have the tag by their definition.
        tags |= {self.heavy_key: "true"} if job.startswith("heavy_probe") else {}
        tags |= {LEFT_RUNNING_TAG: left_running_tag_value(config["left_running"])} if "left_running" in config else {}
        seconds = config.get("seconds", 0)
        refused = self.bounds and not 0 <= seconds <= 300
        start = self.start_time(tags)
        self.registered_at_launch.append(self.registered())
        run_id = f"run{len(self.runs) + 1}"
        self.runs[run_id] = {
            "job": job,
            "params": params,
            "tags": tags,
            "asked": self.now,
            "start": start,
            "end": start + 1 + (seconds if self.holds and not refused else 0),
            "error": self.error(job, config, refused),
        }
        if len(self.runs) == self.lost_reply:
            return {"launchRun": {"__typename": "PythonError"}}
        return {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": run_id}}}

    def error(self, job: str, config: dict[str, Any], refused: bool) -> str:
        """The error of the run in the form in which Dagster names it, or an empty text."""
        if refused:
            return f"Failure: {results.TABLE['probe_hold_out_of_bounds'].advice}"
        if not config.get("fail"):
            return ""
        return f"Failure: {results.TABLE['ping_planted'].advice}" if job == "ping_job" else f"RuntimeError: probe failed with {config.get('api_token')}"

    def status(self, run: dict[str, Any]) -> str:
        if self.now < run["start"]:
            return "QUEUED"
        if self.now < run["end"]:
            return "STARTED"
        return "FAILURE" if run["error"] else "SUCCESS"

    def listed(self, run: dict[str, Any]) -> list[dict[str, str]]:
        return [{"key": key, "value": value} for key, value in run["tags"].items()]

    def read_back(self, query: str, kind: str, field: str, asked: str) -> dict[str, str]:
        """The member ``field`` of an answer of the type ``kind`` when the query selects it first, as GraphQL gives it, or the planted other name."""
        return {field: self.named.get(kind, asked)} if f"... on {kind} {{ {field} " in query else {}

    def data(self, query: str, variables: dict[str, Any]) -> dict[str, Any]:
        if "launchRun" in query:
            return self.launch(variables["params"])
        if "assetNodes" in query:
            check = {"__typename": "AssetChecks", "checks": [{"name": "lineage_proof_output_has_rows"}]}
            source = {"path": ["lineage_proof_input"]}
            return {
                "assetNodes": [
                    *self.first_nodes,
                    {"assetKey": {"path": ["lineage_proof_output"]}, "dependencyKeys": [source], "assetChecksOrError": check},
                    {"assetKey": source, "dependencyKeys": [], "assetChecksOrError": {"__typename": "AssetChecks", "checks": []}},
                ]
            }
        if "logsForRun" in query:
            evaluation = {"checkName": "lineage_proof_output_has_rows", "success": True}
            named = self.read_back(query, "AssetCheckEvaluationEvent", "runId", variables["id"])
            event = {"__typename": "AssetCheckEvaluationEvent", **named, "evaluation": evaluation}
            return {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": [event]}}
        if "scheduleOrError" in query:
            named = self.read_back(query, "Schedule", "name", "prune_old_runs_daily")
            return {"scheduleOrError": {"__typename": "Schedule", **named, "scheduleState": {"status": "RUNNING"}}}
        if "runsOrError" in query:
            [wanted] = variables["filter"]["tags"]
            found = [
                {"runId": self.listed_ids.get(run_id, run_id), "tags": self.listed(run)}
                for run_id, run in self.runs.items()
                if not self.filters or run["tags"].get(wanted["key"]) == wanted["value"]
            ]
            return {"runsOrError": {"__typename": "Runs", "results": found}}
        run = self.runs.get(variables["id"])
        if run is None:
            return {"runOrError": {"__typename": "RunNotFoundError"}}
        state = self.status(run)
        times = (run["start"] if state != "QUEUED" else None, run["end"] if state in FINAL else None)
        fields = dict(zip(("__typename", *JOB_FIELDS), ("Run", state, *times, json.dumps(run["params"]["runConfigData"]), self.listed(run)), strict=True))
        return {"runOrError": fields | self.read_back(query, "Run", "runId", variables["id"])}

    def http(self, port: int, path: str, body: str = "", timeout: float = 60) -> tuple[int, str]:
        self.now += 0.1
        self.asked.append(body)
        sent = json.loads(body)
        return 200, json.dumps({"data": self.data(sent["query"], sent["variables"])})

    def ended_records(self) -> list[SimpleNamespace]:
        """Dagster's records of the ended runs, in the order in which it stored them."""

        def record(run_id: str, run: dict[str, Any]) -> SimpleNamespace:
            stored = SimpleNamespace(run_id=self.listed_ids.get(run_id, run_id), job_name=run["job"], status=SimpleNamespace(value=self.status(run)))
            return SimpleNamespace(dagster_run=stored, start_time=run["start"])

        listed = {run_id: run for run_id, run in self.runs.items() if run_id not in self.unlisted}
        return [record(run_id, run) for run_id, run in listed.items() if not self.filters or self.status(run) in FINAL]

    def get_run_records(self, _filters: object, limit: int, ascending: bool, cursor: str | None) -> list[SimpleNamespace]:
        self.pages += 1
        listed = self.ended_records()
        places = [place for place, item in enumerate(listed) if item.dagster_run.run_id == cursor]
        if not ascending or (cursor and (not places or cursor == self.deleted)):
            return []
        return listed[places[0] + 1 if places else 0 :][:limit]

    def get_run_by_id(self, run_id: str) -> str | None:
        return None if run_id == self.deleted else run_id

    def code_modules(self) -> dict[str, types.ModuleType]:
        """Dagster with this host's runs, and the code location's module of the run records with this host's page."""
        dagster, records = types.ModuleType("dagster"), paging()
        vars(dagster)["DagsterInstance"] = SimpleNamespace(get=lambda: contextlib.nullcontext(self))
        records.BATCH_LIMIT = self.page
        return {"dagster": dagster, "surgical_risk__run_records": records}

    def folder_name(self, run_id: str) -> str:
        run = self.runs[run_id]
        return folder_name({"started_utc": iso(run["start"]), "job_name": run["job"], "run_id": run_id})

    def folder(self, run_id: str) -> dict[str, Any]:
        """The record that the product makes of the run."""
        run = self.runs[run_id]
        start, end, passed = run["start"], run["end"], not run["error"]
        lineage = run["job"] == "lineage_proof_job"
        keys = LINEAGE_STEPS if lineage else ("ping",) if run["job"] == "ping_job" else ("span",)
        facts = RunFacts(
            run_id=run_id,
            job_name=run["job"],
            status="SUCCESS" if passed else "FAILURE",
            run_config=run["params"]["runConfigData"],
            tags=run["tags"],
            enqueued=run["asked"],
            launched=start,
            started=start,
            ended=end,
            steps=[StepFacts(key, "SUCCESS" if passed else "FAILURE", start, end) for key in keys],
            checks=[CheckFacts("lineage_proof_output_has_rows", "lineage_proof_output", True)] if lineage else [],
            error=run["error"],
            parent_run_id=None,
            asset_selection=(),
        )
        return build_record(facts, commit=HEAD, environment={"dagster": "synthetic"}, recorded=datetime.fromtimestamp(end, UTC))

    def record_text(self, run_id: str) -> str:
        return json.dumps(self.folder(run_id))

    def entries(self, run_id: str) -> Entries:
        """What the run folders hold for the run once it ended."""
        return {self.folder_name(run_id): self.record_text(run_id)}

    def code_location(self, words: list[str]) -> tuple[int, str]:
        ended = [run_id for run_id, run in self.runs.items() if self.status(run) in FINAL]
        self.folders.hold({name: text for run_id in ended for name, text in self.entries(run_id).items()})
        program, _, script, *rest = words
        return self.folders.python(script, *rest, **self.code_modules()) if program == "python" else self.folders.shell(script)

    def run_apart(self, args: list[str], *, stdin: str | None = None, timeout: float = 180, env: dict[str, str] | None = None) -> tuple[int, str, str]:
        self.commands.append(list(args))
        if args[:2] == ["docker", "inspect"]:
            return 0, f"{self.health}\n", ""
        if "port" in args:
            return 0, self.port, ""
        if "ps" in args:
            return 0, f"{CONTAINER_ID}\n", ""
        if "exec" in args:
            return *self.code_location(args[args.index("-c") - 1 :]), ""
        raise AssertionError("a command that the host form never sends")

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 180, env: dict[str, str] | None = None) -> tuple[int, str]:
        code, out, error = self.run_apart(args, stdin=stdin, timeout=timeout, env=env)
        return code, out + error


@unittest.skipUnless(present(NAME), ABSENT)
class HostForm(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner(NAME)
        # The run that the binding names from its second reading on, and the run of the machine that the lookup finds.
        self.bound_later = self.machine_run = MACHINE_RUN
        self.host = Host(self.runner.HEAVY_TAG_KEY, RunFolders(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="run_folders_")))))
        self.at_lookup: list[str] = []
        self.file = Path()
        self.console = io.StringIO()
        self.enterContext(mock.patch.object(self.runner, "Remote", lambda _machine: self.host))
        self.enterContext(
            mock.patch.object(self.runner, "time", types.SimpleNamespace(**{**vars(time), "sleep": self.host.sleep, "monotonic": self.host.clock}))
        )

    def stack(self) -> Any:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="jobs_records_host_")))
        registry = run_registry.Registry(folder, RUN)
        self.host.registered = lambda: len(registry.entries(run_registry.OBJECT))
        record = run_minimal.MinimalRecord(feature="fast test", slug=NAME, rerun="none", sources=(Path(self.runner.__file__),))
        stack = self.runner.HostStack(record, registry, None)
        stack.head, stack.port = HEAD, 3001
        return stack

    def verdicts(self, stack: Any) -> dict[str, bool]:
        return {item.case: item.passed for item in stack.record.observations}

    def drive(self, *words: str, earlier: str = "", placed: bool = True, replaced: tuple[tuple[Any, str, Any], ...] = ()) -> SimpleNamespace:
        """``main`` of the host form with the run's token ``RUN`` against the stand-in host. No process starts. The machine's run folder is there when
        ``placed``, with the file of an earlier run in its evidence when ``earlier`` is its text. ``replaced`` puts more stand-ins in, as object, name and
        stand-in."""
        private_tempdir(self)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="jobs_records_main_")))
        machine = root / "runs" / MACHINE_RUN
        if placed:
            machine.mkdir(parents=True)
        if earlier:
            (machine / EVIDENCE).parent.mkdir()
            (machine / EVIDENCE).write_text(earlier)
        console = io.StringIO()
        self.file = machine / EVIDENCE
        bound = itertools.chain([MACHINE_RUN], itertools.repeat(self.bound_later))

        def found(_target: object) -> SimpleNamespace:
            # The lookup of the machine is the first call that can reach the host: it reads the host key of an existing machine.
            self.at_lookup.append(self.file.read_text() if self.file.is_file() else "")
            return SimpleNamespace(run_id=self.machine_run)

        patches: tuple[contextlib.AbstractContextManager[Any], ...] = (
            mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _: RUN)),
            mock.patch.object(run_record, "ROOT", root),
            mock.patch.object(self.runner, "ROOT", root),
            mock.patch.object(self.runner, "recorded_state", lambda _: (HEAD, "b" * 64)),
            mock.patch("scripts.process.subprocess.Popen", side_effect=AssertionError("a command reached the real launcher")),
            mock.patch.object(self.runner.sys, "argv", [NAME, *words]),
            mock.patch.object(host_target.HostTarget, "machine", found),
            mock.patch.object(host_target, "load_run", lambda _binding: SimpleNamespace(run_id=next(bound))),
            *(mock.patch.object(*parts) for parts in replaced),
            contextlib.redirect_stdout(console),
            contextlib.redirect_stderr(console),
        )
        self.console = console
        with contextlib.ExitStack() as entered:
            for patch in patches:
                entered.enter_context(patch)
            code = self.runner.main()
        folders = [folder for folder in (root / "runs").iterdir() if folder != machine] if (root / "runs").is_dir() else []
        record = json.loads((folders[0] / "record.json").read_text()) if folders and (folders[0] / "record.json").is_file() else {}
        texts = [path.read_text() for folder in folders for path in (folder / "record.json", folder / "log.txt") if path.is_file()]
        evidence = (machine / EVIDENCE).read_text() if (machine / EVIDENCE).is_file() else ""
        exported = evidence_files(machine) if machine.is_dir() else []
        saved = "\n".join([*texts, console.getvalue()])
        return SimpleNamespace(code=code, record=record, saved=saved, folders=folders, evidence=evidence, exported=exported, console=console.getvalue())

    # What a run on the host can never send.

    def test_a_launch_of_the_job_that_removes_old_runs_is_refused_before_anything_is_sent_or_registered(self) -> None:
        stack = self.stack()
        for config in (None, {}, {"ops": {"prune_old_runs": {"config": {"now": START}}}}):
            with self.subTest(config=config), self.assertRaises(RuntimeError):
                stack.launch("prune_old_runs_job", config)
        self.assertEqual(([], {}, []), (self.host.asked, self.host.runs, stack.registry.entries()))

    def test_a_launch_of_any_job_but_the_probe_and_the_sample_job_is_refused(self) -> None:
        stack = self.stack()
        for job in ("group_probe_job", "record_load_job", "table_checks_job", "heavy_probe_a", ""):
            with self.subTest(job=job), self.assertRaises(RuntimeError):
                stack.launch(job)
        self.assertEqual({}, self.host.runs)

    def test_a_launch_takes_only_the_fields_of_its_own_job_and_refuses_the_rest_before_anything_is_sent_or_registered(self) -> None:
        def ping(**fields: Any) -> dict[str, Any]:
            return {"ops": {"ping": {"config": fields}}}

        heavy = {self.runner.HEAVY_TAG_KEY: self.runner.HEAVY_TAG_VALUE}
        stack = self.stack()
        for job, config, tags in (
            ("ping_job", ping(seconds=301), None),
            ("ping_job", ping(seconds=-1), None),
            ("ping_job", ping(seconds=1.5), None),
            ("ping_job", ping(seconds=True), None),
            ("ping_job", ping(seconds="14"), None),
            ("ping_job", ping(fail="true"), None),
            ("ping_job", ping(fail=None), None),
            ("ping_job", ping(now=START), None),
            ("ping_job", ping(seconds=1, now=START), None),
            ("ping_job", {"ops": {"prune_old_runs": {"config": {"now": START}}}}, None),
            ("ping_job", {"ops": {"ping": {"config": {}}, "prune_old_runs": {"config": {"now": START}}}}, None),
            ("ping_job", {"ops": {"ping": {"config": {}, "inputs": {}}}}, None),
            ("ping_job", {**ping(), "execution": {"config": {}}}, None),
            ("ping_job", {"resources": {}}, None),
            ("ping_job", {"ops": None}, None),
            ("ping_job", [], None),
            ("lineage_proof_job", ping(), None),
            ("lineage_proof_job", {"ops": {}}, None),
            ("ping_job", None, {"dagster/max_runtime": "1"}),
            ("ping_job", None, {self.runner.HEAVY_TAG_KEY: "another"}),
            ("ping_job", None, {**heavy, "marker": "x"}),
            ("ping_job", None, {self.runner.PROBE_RUN_KEY: "another"}),
        ):
            with self.subTest(job=job, config=config, tags=tags), self.assertRaises(RuntimeError):
                stack.launch(job, config, tags)
        self.assertEqual(([], {}, []), (self.host.asked, self.host.runs, stack.registry.entries()))
        taken: tuple[tuple[str, dict[str, Any] | None, dict[str, str] | None], ...] = (
            ("ping_job", None, None),
            ("ping_job", {}, {}),
            ("ping_job", ping(), heavy),
            ("ping_job", ping(fail=True), None),
            ("ping_job", ping(fail=False, seconds=0), None),
            ("ping_job", ping(seconds=300), None),
            ("lineage_proof_job", None, None),
        )
        for job, config, tags in taken:
            with self.subTest(job=job, config=config, tags=tags):
                self.assertNotEqual("", stack.launch(job, config, tags))

    def test_the_bound_of_a_hold_is_that_of_the_code_location(self) -> None:
        self.assertEqual(op_module("definitions").HOLD_LIMIT_SECONDS, self.runner.HOLD_LIMIT_SECONDS)
        self.assertEqual(self.runner.HOLD_LIMIT_SECONDS + 1, self.runner.REFUSED_HOLD_SECONDS)

    def test_no_request_of_a_whole_host_run_launches_the_prune_job_or_holds_a_clock(self) -> None:
        result = self.drive("host")
        self.assertEqual(0, result.code, "the run did not pass")
        self.assertEqual({"ping_job", "lineage_proof_job"}, {run["job"] for run in self.host.runs.values()})
        for body in self.host.asked:
            sent = json.loads(body)
            self.assertNotIn("now", self.keys(sent["variables"]))
            self.assertNotIn("prune_old_runs_job", body)

    def keys(self, value: Any) -> set[str]:
        if isinstance(value, dict):
            return set(value) | {key for item in value.values() for key in self.keys(item)}
        return {key for item in value for key in self.keys(item)} if isinstance(value, list) else set()

    def test_a_host_run_only_reads_the_deployed_services(self) -> None:
        self.assertEqual(0, self.drive("host").code)
        for words in self.host.commands:
            verbs = {"up", "stop", "start", "restart", "down", "rm", "kill", "run", "create"} & set(words)
            self.assertEqual(set(), verbs, "a command of the host form changes a deployed service")
            self.assertNotIn("chmod", " ".join(words))
        for name in ("up", "recreate"):
            self.assertFalse(hasattr(self.runner.HostStack, name), "the host form can start a service")

    def test_a_case_that_changes_the_stack_or_its_history_is_no_case_of_the_host_form(self) -> None:
        self.assertEqual(
            {"held_jobs", "lineage", "passing_folder", "failing_folder", "daily_schedule"}, {name for name, _ in self.runner.HOST_CASES}, "the host's cases"
        )
        local_only = {name for name, _ in self.runner.CASES} - {name for name, _ in self.runner.HOST_CASES}
        self.assertLessEqual({"retention", "many_runs", "refused_hold", "restarts", "unwritable_folder"}, local_only)
        for name in sorted(local_only):
            with self.subTest(case=name):
                result = self.drive("host", name)
                self.assertEqual((2, [], []), (result.code, result.folders, self.host.commands))

    def test_words_that_name_no_mode_or_no_case_start_nothing(self) -> None:
        for words in (("host", "lineage", "lineage"), ("hosts",), ("lineage", "host"), ("host", ""), ("",)):
            with self.subTest(words=words):
                result = self.drive(*words)
                self.assertEqual((2, []), (result.code, result.folders))
                self.assertTrue(self.runner.USAGE in result.saved, "the saved text does not hold what it must, or holds what it must not")

    # The whole run.

    def test_a_whole_run_passes_every_host_case_and_keeps_its_runs_as_its_own(self) -> None:
        result = self.drive("host")
        failed = [item["case"] for item in result.record["observations"] if not item["passed"]]
        self.assertEqual((0, "pass", run_minimal.CLEAN, []), (result.code, result.record["outcome"], result.record["cleanup"], failed))
        self.assertEqual("live host", result.record["environment"]["target"])
        self.assertTrue(self.host.runs)
        for value in (*self.host.runs, CONTAINER_ID, "3001"):
            self.assertTrue(f'"{value}"' not in result.saved, "the saved text does not hold what it must, or holds what it must not")

    def test_a_selection_runs_only_its_cases(self) -> None:
        result = self.drive("host", "lineage")
        self.assertEqual((0, {"lineage_proof_job"}), (result.code, {run["job"] for run in self.host.runs.values()}))

    def test_a_stack_that_is_not_healthy_or_has_no_port_runs_no_case(self) -> None:
        for health, port in (("unhealthy", "127.0.0.1:3001\n"), ("healthy", "")):
            with self.subTest(health=health):
                self.host.health, self.host.port = health, port
                result = self.drive("host")
                self.assertEqual((1, "fail", {}), (result.code, result.record["outcome"], self.host.runs))

    def test_a_run_that_was_cut_waits_for_the_end_of_each_job_that_it_launched_and_fails_the_step_without_it(self) -> None:
        step, status = self.runner.KEEP_PROBE_RUNS, self.host.status

        def cut(stack: Any) -> None:
            for _ in range(2):
                stack.launch("ping_job", self.runner.held(self.runner.HELD_SECONDS), {self.runner.HEAVY_TAG_KEY: self.runner.HEAVY_TAG_VALUE})
            raise KeyboardInterrupt

        for goes_on in (False, True):
            with (
                self.subTest(goes_on=goes_on),
                mock.patch.object(self.runner, "HOST_CASES", (("held_jobs", cut),)),
                mock.patch.object(self.host, "status", (lambda _run: "STARTED") if goes_on else status),
            ):
                self.host.runs.clear()
                result = self.drive("host")
                self.assertEqual([not goes_on], [item["passed"] for item in result.record["observations"] if item["case"] == step])
                self.assertEqual(2, len(self.host.runs))
                if not goes_on:
                    self.assertEqual({True}, {status(run) in FINAL for run in self.host.runs.values()})
                self.assertEqual(1, result.code)

    # The run folders in the run's evidence.

    @staticmethod
    def evidence_of(passed: bool) -> dict[str, Any]:
        """The whole file of a run that passed, or the void one, written out here: the runner's own constants would agree with themselves."""
        good = {"job": "ping_job", "status": "SUCCESS", "outcome": "pass", "error": "", "steps": [{"name": "step ping", "passed": True}]}
        bad = {"job": "ping_job", "status": "FAILURE", "outcome": "fail", "error": "ping_planted", "steps": [{"name": "step ping", "passed": False}]}
        codes = {"held_job": good, "passing_run": good, "failing_run": bad}
        rows = [{"run": name, "proven": passed, **(codes[name] if passed else {})} for name in KINDS]
        return {"record": "orchestration_run_folders", "revision": HEAD, "outcome": "pass" if passed else "fail", "run_folders": rows}

    def test_a_whole_run_places_the_codes_of_its_three_run_folders_in_the_evidence_that_the_export_takes(self) -> None:
        for earlier in ("", '{"outcome": "fail"}'):
            with self.subTest(earlier=bool(earlier)):
                self.host.runs.clear()
                result = self.drive("host", earlier=earlier)
                self.assertEqual((0, [EVIDENCE]), (result.code, result.exported))
                self.assertEqual(self.evidence_of(True), json.loads(result.evidence))

    def void(self, *words: str) -> SimpleNamespace:
        """A run of the host form that must fail and leave the void file in the place of an earlier pass."""
        self.host.runs.clear()
        result = self.drive("host", *words, earlier=EARLIER)
        self.assertEqual(1, result.code)
        self.assertEqual(self.evidence_of(False), json.loads(result.evidence))
        return result

    def test_a_run_with_a_failed_case_says_no_pass_in_the_evidence(self) -> None:
        whole = self.host.folder

        def changed(case: str) -> Callable[[str], dict[str, Any]]:
            def folder(run_id: str) -> dict[str, Any]:
                fields = self.host.runs[run_id]["params"]["runConfigData"].get("ops", {}).get("ping", {}).get("config", {})
                hit = {"held_job": "seconds" in fields, "passing_run": fields == {"fail": False}, "failing_run": fields == {"fail": True}}[case]
                return whole(run_id) | ({"assertions": []} if hit else {})

            return folder

        for case in KINDS:
            with self.subTest(case=case), mock.patch.object(self.host, "folder", changed(case)):
                self.void()
        # A case that is no run folder's: the heavy jobs were not run in turn.
        self.host.one_slot = False
        failed = [item["case"] for item in self.void().record["observations"] if not item["passed"]]
        self.assertEqual(["two held jobs with the heavy tag"], failed, "each of the three run folders was proven")

    def test_a_run_whose_teardown_or_read_back_failed_says_no_pass_in_the_evidence(self) -> None:
        with self.subTest("the runs that it keeps are not read back"), mock.patch.object(self.runner.HostStack, "runs_kept", lambda _stack: False):
            self.void()
        cleaner = SimpleNamespace(read_back=lambda _kept: False)
        with (
            self.subTest("the read-back does not hold"),
            mock.patch.object(self.runner, "local_cleaner", lambda *_: cleaner),
            mock.patch.object(run_minimal, "remove_registered"),
        ):
            self.void()

    def test_the_pass_is_placed_only_after_the_run_s_own_record_says_pass(self) -> None:
        said: list[tuple[str, str]] = []
        end = run_minimal.minimal_run

        def ended(*arguments: Any, **options: Any) -> int:
            code = end(*arguments, **options)
            said.append((arguments[0].record.outcome, json.loads(self.file.read_text())["outcome"]))
            return code

        with mock.patch.object(run_minimal, "minimal_run", ended):
            result = self.drive("host")
        self.assertEqual(([("pass", "fail")], self.evidence_of(True)), (said, json.loads(result.evidence)))

    def test_a_binding_that_names_another_run_after_the_first_look_changes_nothing_for_the_run_s_own_folder(self) -> None:
        self.bound_later = ANOTHER_RUN
        result = self.drive("host", earlier=EARLIER)
        self.assertEqual((0, self.evidence_of(True)), (result.code, json.loads(result.evidence)))

    def test_a_machine_of_another_run_than_the_one_whose_evidence_was_made_void_fails_by_name_before_any_case(self) -> None:
        self.machine_run = ANOTHER_RUN
        result = self.void()
        self.assertEqual({}, self.host.runs)
        self.assertEqual([False], [item["passed"] for item in result.record["observations"] if item["case"] == "machine of the run folder"])

    def test_an_exit_code_with_no_saved_record_that_says_pass_places_no_pass(self) -> None:
        def ended(run: Any, steps: Callable[[], None], *_: Any, **_options: Any) -> int:
            run.start()
            steps()
            if saved:
                (run.folder / "record.json").write_text(saved)
            return 0

        for saved in ("", '{"outcome": "fail"}'):
            self.host.runs.clear()
            with self.subTest(saved=saved), mock.patch.object(run_minimal, "minimal_run", ended):
                result = self.drive("host", earlier=EARLIER)
                self.assertEqual((1, self.evidence_of(False)), (result.code, json.loads(result.evidence)))

    def test_an_earlier_pass_is_void_before_the_first_call_to_the_host_and_after_a_run_that_was_cut(self) -> None:
        cut = mock.Mock(side_effect=KeyboardInterrupt)
        with mock.patch.object(self.runner, "HOST_CASES", (("held_jobs", cut),)):
            self.void()
        cut.assert_called_once()
        self.assertEqual([self.evidence_of(False)], [json.loads(text) for text in self.at_lookup])

    def test_a_run_that_reaches_no_case_leaves_no_earlier_pass_in_the_evidence(self) -> None:
        self.host.health = "unhealthy"
        self.void()
        self.assertEqual({}, self.host.runs)

    def test_a_run_whose_evidence_cannot_be_made_void_fails_before_any_call_to_the_host(self) -> None:
        result = self.drive("host", placed=False)
        self.assertEqual((1, "fail", {}, "", []), (result.code, result.record["outcome"], self.host.runs, result.evidence, self.at_lookup))

    def test_a_run_whose_codes_cannot_be_placed_after_its_verdict_ends_with_a_line_and_no_pass(self) -> None:
        place = self.runner.replace_owned_file

        def full(path: Path, text: str, **options: Any) -> None:
            if json.loads(text)["outcome"] == "pass":
                raise OSError("synthetic")
            place(path, text, **options)

        with mock.patch.object(self.runner, "replace_owned_file", full):
            result = self.void()
        self.assertEqual("pass", result.record["outcome"])
        self.assertTrue(self.runner.NOT_PLACED in result.saved, "the saved text does not hold what it must, or holds what it must not")

    def after_the_verdict(self, plant: Callable[[str], bool], error: type[BaseException]) -> SimpleNamespace:
        """A whole run in which, once its own verdict is saved, each file step is asked of ``plant`` by its name, right before and right after it, and ends
        with ``error`` where that says so. Gives the exit code, the output, the names of the steps and the outcomes that the real manifest then lists."""
        armed, steps, end, main = list[bool](), list[str](), run_minimal.minimal_run, self.runner.main

        def ended(*arguments: Any, **options: Any) -> int:
            code = end(*arguments, **options)
            armed.append(True)
            return code

        def whole_main() -> int:
            try:
                return int(main())
            finally:
                armed.clear()

        def act(step: str) -> None:
            if plant(step):
                raise error

        self.host.runs.clear()
        code: int | None = None
        with contextlib.ExitStack() as entered, contextlib.suppress(OSError, KeyboardInterrupt):
            entered.enter_context(mock.patch.object(run_minimal, "minimal_run", ended))
            entered.enter_context(mock.patch.object(self.runner, "main", whole_main))
            entered.enter_context(self.file_steps(armed, steps, act))
            result = self.drive("host", earlier=EARLIER)
            code = result.code
        return SimpleNamespace(code=code, saved="" if code is None else result.saved, steps=steps, outcomes=self.listed_outcomes())

    @contextlib.contextmanager
    def file_steps(self, armed: list[bool], steps: list[str], act: Callable[[str], None]) -> Iterator[None]:
        """While ``armed`` holds anything, each file step of the runner is noted in ``steps`` by its name, right before and right after it, and ``act`` is
        called with that name."""

        def planted(name: str, real: Callable[..., Any]) -> Callable[..., Any]:
            def step(*arguments: Any, **options: Any) -> Any:
                for when in ("before", "after"):
                    if when == "after":
                        found = real(*arguments, **options)
                    if armed:
                        steps.append(f"{when} {name}")
                        act(steps[-1])
                return found

            return step

        with contextlib.ExitStack() as entered:
            entered.enter_context(mock.patch.object(self.runner, "evidence_files", planted("list", evidence_files)))
            entered.enter_context(mock.patch.object(Path, "read_text", planted("read", Path.read_text)))
            for name in ("replace", "fsync", "unlink", "open", "mkdir"):
                entered.enter_context(mock.patch.object(os, name, planted(name, getattr(os, name))))
            yield

    def listed_outcomes(self) -> list[str]:
        """The outcome of each file that the real manifest lists for the machine's run."""
        machine = self.file.parents[1]
        listed = [machine / item["path"] for item in build_manifest(machine, MACHINE_RUN, HEAD)["files"]]
        return [json.loads(path.read_text())["outcome"] for path in listed]

    def stopped_in_the_first_void(self, number: int | None, stop: signal.Signals = signal.SIGTERM) -> SimpleNamespace:
        """A whole run over an earlier pass in which the real signal ``stop`` comes at file step ``number`` of the first time that the evidence is made void
        (at none when ``number`` is None). The run's own stop rule takes the signal. Gives the exit code, the steps of that first time, the outcomes that
        the real manifest then lists and what the evidence held at each lookup of the machine, the first call that can reach the host."""
        armed, steps, calls, real = list[bool](), list[str](), list[bool](), self.runner.void_or_named
        self.caught_stops()

        def first(*arguments: Any, **options: Any) -> Any:
            armed.extend([] if calls else [True])
            calls.append(True)
            try:
                return real(*arguments, **options)
            finally:
                armed.clear()

        def act(_step: str) -> None:
            if len(steps) - 1 == number:
                signal.raise_signal(stop)

        self.host.runs.clear()
        self.at_lookup.clear()
        with mock.patch.object(self.runner, "void_or_named", first), self.file_steps(armed, steps, act):
            result = self.drive("host", earlier=EARLIER)
        return SimpleNamespace(
            code=result.code, steps=steps, outcomes=self.listed_outcomes(), lookups=list(self.at_lookup), runs=dict(self.host.runs), record=result.record
        )

    def test_a_stop_at_any_step_of_the_first_invalidation_leaves_no_earlier_pass_and_reaches_no_host(self) -> None:
        whole = self.stopped_in_the_first_void(None)
        self.assertEqual((0, ["pass"], 1), (whole.code, whole.outcomes, len(whole.lookups)))
        self.assertIn("after replace", whole.steps)
        for stop in STOPS:
            for number in range(len(whole.steps)):
                with self.subTest(step=whole.steps[number], number=number, stop=stop.name):
                    result = self.stopped_in_the_first_void(number, stop)
                    self.assertEqual(whole.steps, result.steps, "the stop cut the step that makes the evidence void")
                    self.assertEqual((1, ["fail"], [], {}), (result.code, result.outcomes, result.lookups, result.runs))
                    self.assertNotEqual("pass", result.record.get("outcome"))

    def test_a_void_that_is_not_confirmed_is_named_by_the_last_line_of_the_run(self) -> None:
        for failure in (OSError, ValueError):
            unlisted = mock.patch.object(self.runner, "evidence_files", side_effect=failure("synthetic"))
            with self.subTest("the listing that confirms the void file fails", failure=failure.__name__), unlisted:
                result = self.drive("host", earlier=EARLIER)
                self.assertEqual((1, {}, []), (result.code, self.host.runs, self.at_lookup))
                self.assertTrue(result.console.endswith(self.runner.NOT_MADE_VOID), "the last line of the run does not name the file")
        with self.subTest("the machine's run has no folder"):
            result = self.drive("host", placed=False)
            self.assertTrue(result.console.endswith(self.runner.NOT_MADE_VOID), "the last line of the run does not name the file")
        with self.subTest("a void file that was confirmed is not named"):
            self.assertNotIn(self.runner.NOT_MADE_VOID, self.drive("host", "held_jobs", earlier=EARLIER).console)

    def test_no_error_at_any_step_after_the_verdict_leaves_a_pass_that_the_manifest_lists(self) -> None:
        whole = self.after_the_verdict(lambda _: False, OSError)
        self.assertEqual((0, ["pass"]), (whole.code, whole.outcomes))
        with self.subTest("the rename that puts the judged file in place is the last step"):
            self.assertEqual("after replace", whole.steps[-1])
        for error in (OSError, KeyboardInterrupt):
            for number in range(len(whole.steps)):
                count = itertools.count()

                def reached(_step: str, count: Iterator[int] = count, number: int = number) -> bool:
                    return next(count) == number

                with self.subTest(step=whole.steps[number], number=number, error=error.__name__):
                    result = self.after_the_verdict(reached, error)
                    self.assertNotEqual(0, result.code)
                    self.assertNotIn("pass", result.outcomes)

    def test_a_pass_that_can_no_longer_be_made_void_is_named(self) -> None:
        for lasting, outcomes, named in (((), ["fail"], False), (("fsync", "open"), ["pass"], True)):
            renamed: list[bool] = []

            def plant(step: str, lasting: tuple[str, ...] = lasting, renamed: list[bool] = renamed) -> bool:
                """The rename of the judged file ends with an error although it was made, and from then on each step of ``lasting`` fails."""
                last = step == "after replace" and json.loads(self.file.read_bytes())["outcome"] == "pass"
                renamed.extend([True] if last else [])
                return last or (bool(renamed) and step.removeprefix("before ") in lasting)

            with self.subTest(lasting=lasting):
                result = self.after_the_verdict(plant, OSError)
                self.assertEqual((1, outcomes, True), (result.code, result.outcomes, bool(renamed)))
                self.assertEqual((named, not named), (result.saved.endswith(self.runner.NOT_MADE_VOID), self.runner.NOT_PLACED in result.saved))
        self.assertIn(EVIDENCE, self.runner.NOT_MADE_VOID)

    def caught_stops(self) -> None:
        """Signals that the run hands on after its end go to the test, which goes on."""
        for held in STOPS:
            self.addCleanup(signal.signal, held, signal.signal(held, lambda _taken, _frame: None))

    def test_a_stop_after_the_pass_is_in_place_ends_the_run_as_no_pass_and_names_the_file_last(self) -> None:
        self.caught_stops()
        place = self.runner.place_pass
        for stop in STOPS:

            def placed(*arguments: Any, stop: signal.Signals = stop) -> bool:
                done = bool(place(*arguments))
                signal.raise_signal(stop)
                return done

            self.host.runs.clear()
            with self.subTest(stop=stop.name), mock.patch.object(self.runner, "place_pass", placed):
                result = self.drive("host", earlier=EARLIER)
                self.assertEqual((1, ["pass"]), (result.code, self.listed_outcomes()))
                self.assertTrue(result.console.endswith(self.runner.NOT_MADE_VOID), "the last line of the run does not name the file")

    def before_the_void(self, words: tuple[str, ...], act: Callable[[int], None], replaced: tuple[tuple[Any, str, Any], ...] = ()) -> SimpleNamespace:
        """A whole run of ``words`` over an earlier pass in which ``act`` is called with a number before each line that the runner reaches in ``whole_run``
        and in its steps, from the first line of ``whole_run`` to its first try to make the evidence void, with no line left out. Gives the run, those lines
        and, for each of them, whether the run had found by then that it is a local one."""
        lines, local, found, tried = list[int](), list[bool](), [False], list[bool]()
        whole, real = self.runner.whole_run.__code__, self.runner.void_or_named
        own = {whole, *(code for code in whole.co_consts if isinstance(code, types.CodeType) and code.co_name in ("steps", "revision"))}

        def line(frame: FrameType, event: str, _argument: object) -> Any:
            if event != "line" or tried:
                return line
            if frame.f_code is whole:
                found[:] = [frame.f_locals.get("mode") == "local"]
            lines.append(frame.f_lineno)
            local.append(found[0])
            act(len(lines) - 1)
            return line

        def first(*arguments: Any) -> Any:
            tried.append(True)
            return real(*arguments)

        self.host.runs.clear()
        self.at_lookup.clear()
        earlier = sys.gettrace()
        with mock.patch.object(self.runner, "void_or_named", first):
            sys.settrace(lambda frame, _event, _argument: line if frame.f_code in own else None)
            try:
                result = self.drive(*words, earlier=EARLIER, replaced=replaced)
            finally:
                sys.settrace(earlier)
        return SimpleNamespace(run=result, lines=lines, local=local)

    def assert_named_last(self, result: SimpleNamespace) -> None:
        self.assertEqual((1, EARLIER, [], {}), (result.code, result.evidence, self.at_lookup, self.host.runs))
        self.assertTrue(result.console.endswith(self.runner.NOT_MADE_VOID), "the last line of the run does not name the file")

    def test_a_stop_or_an_error_at_any_line_from_the_first_to_the_first_invalidation_names_the_file_last(self) -> None:
        """Every command, at every line: the file is named last unless the run had found by that line that it is a local one. A command that is refused
        is refused by its last line here, so each of its lines comes before the refusal."""
        self.caught_stops()
        code = self.runner.whole_run.__code__
        first = min(number for _, _, number in code.co_lines() if number is not None and number > code.co_firstlineno)
        local_run = ((self.runner, "run_local", lambda *_: None),)
        commands: tuple[tuple[tuple[str, ...], tuple[tuple[Any, str, Any], ...], int, int], ...] = (
            (("host",), (), 0, 12),
            (("host", "no_such_case"), (), 2, 5),
            (("host", "held_jobs", "lineage"), (), 2, 5),
            (("host", "--user=synthetic"), (), 2, 1),
            (("no_such_case",), (), 2, 5),
            (("lineage",), local_run, 1, 12),
        )
        for words, replaced, ends, least in commands:
            whole = self.before_the_void(words, lambda _: None, replaced)
            with self.subTest(words=words, planted="nothing"):
                self.assertEqual((ends, first), (whole.run.code, whole.lines[0]), "the first line that the test acts at is not the first line of the run")
                self.assertNotIn(self.runner.NOT_MADE_VOID, whole.run.console)
                self.assertGreaterEqual(len(whole.lines), least)
                self.assertEqual(words[0] != "host", True in whole.local)
            for number in range(len(whole.lines)):
                for planted in ("error", *STOPS):

                    def act(reached: int, number: int = number, planted: str | signal.Signals = planted) -> None:
                        if reached != number:
                            return
                        if isinstance(planted, signal.Signals):
                            signal.raise_signal(planted)
                        else:
                            raise OSError("synthetic")

                    with self.subTest(words=words, number=number, line=whole.lines[number] - first, planted=str(planted)):
                        result = self.before_the_void(words, act, replaced).run
                        if whole.local[number]:
                            self.assertEqual((1, EARLIER, [], {}), (result.code, result.evidence, self.at_lookup, self.host.runs))
                            self.assertNotIn(self.runner.NOT_MADE_VOID, result.console)
                        else:
                            self.assert_named_last(result)

    def test_a_stop_or_an_error_at_the_recorded_state_or_the_lookup_of_the_run_folder_names_the_file_last(self) -> None:
        self.caught_stops()
        for place, name in ((self.runner, "recorded_state"), (host_target.HostTarget, "run_folder")):
            answer: object = (HEAD, "b" * 64) if name == "recorded_state" else MACHINE_RUN
            for planted in (OSError("synthetic"), ValueError("synthetic"), *STOPS):

                def step(*_: Any, planted: BaseException | signal.Signals = planted, answer: object = answer) -> object:
                    if isinstance(planted, BaseException):
                        raise planted
                    signal.raise_signal(planted)
                    return answer

                self.host.runs.clear()
                self.at_lookup.clear()
                with self.subTest(step=name, planted=type(planted).__name__ if isinstance(planted, BaseException) else planted.name):
                    self.assert_named_last(self.drive("host", earlier=EARLIER, replaced=((place, name, step),)))

    def test_words_that_start_no_host_run_name_no_file(self) -> None:
        for words in (("host", "no_such_case"), ("host", "held_jobs", "lineage"), ("host", "--user=synthetic"), ("no_such_case",)):
            with self.subTest(words=words):
                result = self.drive(*words, earlier=EARLIER)
                self.assertEqual((2, EARLIER, []), (result.code, result.evidence, result.folders))
                self.assertNotIn(self.runner.NOT_MADE_VOID, result.console)

    def test_an_error_at_the_release_of_the_machine_comes_before_the_pass(self) -> None:
        with mock.patch.object(host_target.HostTarget, "__exit__", side_effect=OSError("synthetic")):
            result = self.drive("host", earlier=EARLIER)
        self.assertEqual((1, self.evidence_of(False)), (result.code, json.loads(result.evidence)))
        self.assertNotIn(self.runner.NOT_MADE_VOID, result.console)

    def test_a_selection_says_no_pass_and_leaves_no_earlier_one(self) -> None:
        result = self.drive("host", "held_jobs,passing_folder,failing_folder", earlier=EARLIER)
        self.assertEqual((0, self.evidence_of(False)), (result.code, json.loads(result.evidence)))

    def test_a_held_run_s_folder_counts_only_with_the_time_that_it_was_held_and_its_own_passed_step(self) -> None:
        whole, case = self.host.folder, self.FOLDERS
        changes: dict[str, dict[str, Any]] = {
            "shorter": {"timings": {"run_seconds": self.runner.HELD_SECONDS - 1}},
            "no time": {"timings": {}},
            "outcome": {"outcome": "fail"},
            "error": {"outputs": {"error": "ping_planted"}},
            "step": {"assertions": []},
        }
        stack = self.stack()
        self.runner.held_jobs(stack)
        self.assertTrue(self.verdicts(stack)[case])
        for name, change in changes.items():
            # The second run of the pair alone is changed: one good folder is not two.
            with self.subTest(change=name):
                stack, last = self.stack(), f"run{len(self.host.runs) + 2}"
                folder = functools.partial(lambda run_id, last, change: whole(run_id) | (change if run_id == last else {}), last=last, change=change)
                with mock.patch.object(self.host, "folder", folder):
                    self.runner.held_jobs(stack)
                self.assertFalse(self.verdicts(stack)[case])

    # The runs that stay in the deployed history.

    def test_each_launch_is_registered_first_and_carries_the_run_s_token_and_a_name_of_its_own(self) -> None:
        stack = self.stack()
        for _ in range(3):
            stack.launch("ping_job")
        self.assertEqual([1, 2, 3], self.host.registered_at_launch)
        tags = [run["tags"] for run in self.host.runs.values()]
        self.assertEqual({RUN}, {found[self.runner.PROBE_RUN_KEY] for found in tags})
        self.assertEqual(3, len({found[self.runner.PROBE_IDENTITY_KEY] for found in tags}))
        self.assertTrue(stack.runs_kept())
        self.assertEqual([], stack.registry.unresolved())

    def test_a_run_that_the_history_does_not_show_as_the_run_s_own_leaves_the_cleanup_unproven(self) -> None:
        token, identity = self.runner.PROBE_RUN_KEY, self.runner.PROBE_IDENTITY_KEY

        def gone(runs: dict[str, Any]) -> None:
            del runs["run1"]

        def no_name(runs: dict[str, Any]) -> None:
            del runs["run1"]["tags"][identity]

        def one_more(runs: dict[str, Any]) -> None:
            runs["run9"] = {**runs["run1"], "tags": {token: RUN, identity: "another"}}

        def twice(runs: dict[str, Any]) -> None:
            runs["run9"] = runs["run1"]

        def another_id(runs: dict[str, Any]) -> None:
            runs["run9"] = runs.pop("run1")

        for change in (gone, no_name, one_more, twice, another_id):
            with self.subTest(change.__name__):
                self.host.runs.clear()
                stack = self.stack()
                stack.launch("ping_job")
                stack.launch("ping_job")
                change(self.host.runs)
                self.assertFalse(stack.runs_kept())
                self.assertNotEqual([], stack.registry.unresolved())

    def test_a_listing_counts_only_when_each_of_its_runs_carries_the_token_and_the_name_of_its_launch(self) -> None:
        """Dagster was asked for the runs of the token, but only the tags of each run that it gives back say whose run it is."""
        token, identity = self.runner.PROBE_RUN_KEY, self.runner.PROBE_IDENTITY_KEY

        def none(tags: list[dict[str, str]]) -> list[dict[str, str]]:
            return tags

        def another_token(tags: list[dict[str, str]]) -> list[dict[str, str]]:
            return [{**tag, "value": "f" * 8} if tag["key"] == token else tag for tag in tags]

        def no_token(tags: list[dict[str, str]]) -> list[dict[str, str]]:
            return [tag for tag in tags if tag["key"] != token]

        def two_tokens(tags: list[dict[str, str]]) -> list[dict[str, str]]:
            return [*tags, {"key": token, "value": "f" * 8}]

        def longer_token(tags: list[dict[str, str]]) -> list[dict[str, str]]:
            return [{**tag, "value": f"{tag['value']}0"} if tag["key"] == token else tag for tag in tags]

        def another_name(tags: list[dict[str, str]]) -> list[dict[str, str]]:
            return [{**tag, "value": "launch_9"} if tag["key"] == identity else tag for tag in tags]

        for change in (none, another_token, no_token, two_tokens, longer_token, another_name):
            with self.subTest(change.__name__):
                self.host.runs.clear()
                self.host.filters = False
                stack = self.stack()
                stack.launch("ping_job")
                stack.launch("ping_job")
                real = self.host.listed
                first = self.host.runs["run1"]
                with mock.patch.object(
                    self.host, "listed", lambda run, real=real, first=first, change=change: change(real(run)) if run is first else real(run)
                ):
                    kept = stack.runs_kept()
                self.assertEqual((change is none, change is none), (kept, not stack.registry.unresolved()))

    def test_one_run_that_the_listing_gives_twice_or_with_no_id_is_not_two_runs(self) -> None:
        """The reply of the second launch was lost, so only the listing says which run it made."""
        for given, kept in ({}, True), ({"run2": "run1"}, False), ({"run2": ""}, False):
            with self.subTest(given=given):
                self.host.runs.clear()
                self.host.lost_reply, self.host.listed_ids = 2, given
                stack = self.stack()
                stack.launch("ping_job")
                stack.launch("ping_job")
                self.assertEqual((kept, kept), (stack.runs_kept(), not stack.registry.unresolved()))

    def test_a_launch_whose_reply_was_lost_is_found_again_by_its_tags(self) -> None:
        self.host.lost_reply = 1
        stack = self.stack()
        self.assertEqual("", stack.launch("ping_job"))
        self.assertTrue(stack.runs_kept())

    # The held jobs.

    def held(self, **faults: bool) -> dict[str, bool]:
        for name, value in faults.items():
            setattr(self.host, name, value)
        stack = self.stack()
        self.runner.held_jobs(stack)
        return self.verdicts(stack)

    TOGETHER, IN_TURN, REFUSED = "two held jobs without the heavy tag", "two held jobs with the heavy tag", "hold outside its bounds"
    FOLDERS = "run folders of two held jobs"

    def local_stack(self) -> Any:
        """A stack that is not the host's, for a case that only the local form can launch."""
        local = self.stack()
        stack = self.runner.Stack(self.host, local.record, local.registry)
        stack.head, stack.port = HEAD, 3001
        return stack

    def refused_hold(self) -> bool:
        stack = self.local_stack()
        self.runner.refused_hold(stack)
        return self.verdicts(stack)[self.REFUSED]

    def with_one_more_tag(self, run_id: str, value: str, first: bool) -> contextlib.AbstractContextManager[Any]:
        """Dagster's record of the run ``run_id`` holds one more heavy tag, before or after its own tags."""
        real, more = self.host.listed, [{"key": self.runner.HEAVY_TAG_KEY, "value": value}]

        def listed(run: dict[str, Any]) -> list[dict[str, str]]:
            if run is not self.host.runs.get(run_id):
                return real(run)
            return [*more, *real(run)] if first else [*real(run), *more]

        return mock.patch.object(self.host, "listed", listed)

    def test_a_second_heavy_tag_on_a_run_is_not_the_one_tag_that_the_case_expects(self) -> None:
        """The first tag of the key was read alone, so a run whose tags contradict each other passed."""
        own = self.runner.HEAVY_TAG_VALUE
        for value, first in (("another", False), ("another", True), (own, False)):
            with self.subTest(value=value, first=first), self.with_one_more_tag("run3", value, first):
                self.host.runs.clear()
                self.assertEqual({self.TOGETHER: True, self.FOLDERS: True, self.IN_TURN: False}, self.held())

    def heavy_jobs(self) -> dict[str, bool]:
        self.host.runs.clear()
        stack = self.local_stack()
        self.runner.heavy_jobs(stack)
        return self.verdicts(stack)

    def test_each_heavy_job_has_exactly_the_heavy_tag_and_the_job_at_the_figure_has_none(self) -> None:
        self.assertEqual({True}, set(self.heavy_jobs().values()))
        edge = next(run_id for run_id, run in self.host.runs.items() if run["job"] == "edge_probe")
        for run_id, case in (("run2", "heavy tag on the runs"), (edge, "job exactly at the figure")):
            for value, first in (("another", False), ("another", True), (self.runner.HEAVY_TAG_VALUE, False)):
                with self.subTest(case=case, value=value, first=first), self.with_one_more_tag(run_id, value, first):
                    self.assertEqual({case}, {name for name, passed in self.heavy_jobs().items() if not passed})

    def test_held_jobs_overlap_without_the_heavy_tag_and_run_in_turn_with_it(self) -> None:
        self.assertEqual({self.TOGETHER: True, self.FOLDERS: True, self.IN_TURN: True}, self.held())
        heavy = [self.runner.HEAVY_TAG_KEY in run["tags"] for run in self.host.runs.values()]
        self.assertEqual([False, False, True, True], heavy, "the tag is given at launch to the second pair alone")

    def test_a_queue_that_does_not_hold_the_heavy_tag_fails_the_fault_alone(self) -> None:
        self.assertEqual({self.TOGETHER: True, self.FOLDERS: True, self.IN_TURN: False}, self.held(one_slot=False))

    def held_as_listed(self, change: Callable[[dict[str, Any], dict[str, str]], dict[str, str]]) -> dict[str, bool]:
        """The verdicts of the held jobs when Dagster's record of each run holds the tags that ``change`` makes of those of its launch."""
        with mock.patch.object(self.host, "listed", lambda run: [{"key": key, "value": value} for key, value in change(run, dict(run["tags"])).items()]):
            return self.held()

    def test_a_pair_that_runs_in_turn_without_the_heavy_tag_on_each_of_its_runs_does_not_prove_the_tag(self) -> None:
        key = self.runner.HEAVY_TAG_KEY
        changes: dict[str, Callable[[dict[str, Any], dict[str, str]], dict[str, str]]] = {
            "no run holds it": lambda run, tags: {name: value for name, value in tags.items() if name != key},
            "one run does not hold it": lambda run, tags: {name: value for name, value in tags.items() if name != key or run is not self.host.runs["run4"]},
            "one run holds another value": lambda run, tags: tags | ({key: "another"} if run is self.host.runs.get("run3") else {}),
        }
        for what, planted in changes.items():
            with self.subTest(what):
                self.host.runs.clear()
                self.assertEqual({self.TOGETHER: True, self.FOLDERS: True, self.IN_TURN: False}, self.held_as_listed(planted))

    def test_a_pair_that_overlaps_with_a_heavy_tag_on_one_of_its_runs_is_no_control(self) -> None:
        key, value = self.runner.HEAVY_TAG_KEY, self.runner.HEAVY_TAG_VALUE
        for name in ("run1", "run2"):
            with self.subTest(name):
                self.host.runs.clear()

                def one_more(run: dict[str, Any], tags: dict[str, str], name: str = name) -> dict[str, str]:
                    return tags | ({key: value} if run is self.host.runs.get(name) else {})

                self.assertEqual({self.TOGETHER: False, self.FOLDERS: True, self.IN_TURN: True}, self.held_as_listed(one_more))

    def test_a_queue_that_runs_every_job_in_turn_fails_the_control(self) -> None:
        self.assertFalse(self.held(one_at_a_time=True)[self.TOGETHER])

    def test_jobs_that_were_not_held_prove_nothing(self) -> None:
        found = self.held(holds=False)
        self.assertEqual((False, False), (found[self.TOGETHER], found[self.IN_TURN]))

    def test_a_hold_outside_its_bounds_that_runs_or_fails_for_another_reason_is_no_refusal(self) -> None:
        self.assertTrue(self.refused_hold())
        self.host.bounds = False
        self.assertFalse(self.refused_hold())
        real = self.host.folder
        self.host.bounds = True
        with mock.patch.object(self.host, "folder", lambda run_id: real(run_id) | {"outputs": {"error": "unexpected_error"}}):
            self.assertFalse(self.refused_hold())

    # What an answer or a record must name.

    def test_a_record_counts_only_when_it_names_the_run_and_the_job_of_the_launch(self) -> None:
        real = self.host.folder
        changes: dict[str, Callable[[str], str]] = {
            "another run": lambda run_id: json.dumps(real(run_id) | {"run_id": "run77"}),
            "a run whose ID goes on": lambda run_id: json.dumps(real(run_id) | {"run_id": f"{run_id}0"}),
            "another job": lambda run_id: json.dumps(real(run_id) | {"job_name": "another_job"}),
            "no run": lambda run_id: json.dumps({key: value for key, value in real(run_id).items() if key != "run_id"}),
            "no job": lambda run_id: json.dumps({key: value for key, value in real(run_id).items() if key != "job_name"}),
            "two records": lambda run_id: json.dumps(real(run_id)) * 2,
            "a cut record": lambda run_id: json.dumps(real(run_id))[:-1],
            "a list": lambda run_id: json.dumps([real(run_id)]),
            "nothing": lambda run_id: "",
        }
        cases = {
            "passing_folder": "run folder of a passing run",
            "failing_folder": "run folder of a planted failure",
            "lineage": "sample job run folder",
        }
        for name, case in cases.items():
            stack = self.stack()
            getattr(self.runner, name)(stack)
            self.assertTrue(self.verdicts(stack)[case])
            for what, change in changes.items():
                with self.subTest(case=name, record=what), mock.patch.object(self.host, "record_text", change):
                    stack = self.stack()
                    getattr(self.runner, name)(stack)
                    self.assertFalse(self.verdicts(stack)[case])

    def test_a_record_counts_only_with_the_whole_list_of_assertions_and_the_status_of_its_job(self) -> None:
        real = self.host.folder

        def listed(change: Callable[[list[dict[str, Any]]], list[dict[str, Any]]]) -> Callable[[str], dict[str, Any]]:
            return lambda run_id: real(run_id) | {"assertions": change(real(run_id)["assertions"])}

        changes: dict[str, Callable[[str], dict[str, Any]]] = {
            "no assertion": listed(lambda items: []),
            "one is missing": listed(lambda items: items[1:]),
            "the first one twice": listed(lambda items: [items[0], *items]),
            "the other result of the first one before it": listed(lambda items: [items[0] | {"passed": not items[0]["passed"]}, *items]),
            "the other result of the last one": listed(lambda items: [*items[:-1], items[-1] | {"passed": not items[-1]["passed"]}]),
            "another name": listed(lambda items: [items[0] | {"name": "step another"}, *items[1:]]),
            "one more passed step": listed(lambda items: [*items, {"name": "step another", "passed": True}]),
            "one more failed step": listed(lambda items: [*items, {"name": "step another", "passed": False}]),
            "a result that is no true or false": listed(lambda items: [items[0] | {"passed": int(items[0]["passed"])}, *items[1:]]),
            "another status": lambda run_id: real(run_id) | {"status": "CANCELED"},
        }
        cases = {
            "passing_folder": "run folder of a passing run",
            "failing_folder": "run folder of a planted failure",
            "lineage": "sample job run folder",
            "refused_hold": self.REFUSED,
        }
        for name, case in cases.items():
            for what, change in {"the record": real, **changes}.items():
                with self.subTest(case=name, record=what), mock.patch.object(self.host, "folder", change):
                    self.host.runs.clear()
                    stack = self.local_stack()
                    getattr(self.runner, name)(stack)
                    self.assertIs(change == real, self.verdicts(stack)[case])

    # The observations of each case that rest on a run's folder. The host form runs the first four.
    FOLDER_CASES: tuple[tuple[str, frozenset[str]], ...] = (
        ("passing_folder", frozenset({"run folder of a passing run", "folder name", "what was left running"})),
        ("failing_folder", frozenset({"run folder of a planted failure"})),
        ("lineage", frozenset({"sample job run folder"})),
        ("held_jobs", frozenset({FOLDERS})),
        ("refused_hold", frozenset({REFUSED})),
        ("secret_folder", frozenset({"secret in the run folders"})),
        ("left_running_folder", frozenset({"failed run that left services running", "run that reported nothing left"})),
        ("queue_timing_folder", frozenset({"queue time in the run folder"})),
    )

    def entries_in(self, run_id: str, state: str) -> Entries:
        return states(self.host.folder_name(run_id), self.host.record_text(run_id))[state][0]

    def names_of(self, state: str) -> list[str]:
        """The names of the entries that hold a ``record.json``, or a synthetic one when there is none."""
        found = [name for run_id in self.host.runs for name, text in self.entries_in(run_id, state).items() if text is not None]
        return found or ["19700101T000000Z_job_run"]

    def refused_in(self, stack: Any, name: str, state: str) -> set[str]:
        """The observations of the case ``name`` that fail when the entries of each of its runs are in ``state``."""
        self.host.runs.clear()
        with mock.patch.object(self.host, "entries", lambda run_id: self.entries_in(run_id, state)):
            getattr(self.runner, name)(stack)
        return {case for case, passed in self.verdicts(stack).items() if not passed}

    def test_every_case_that_reads_a_run_s_folder_counts_it_by_the_one_rule_in_both_forms(self) -> None:
        forms: tuple[tuple[str, Callable[[], Any], int], ...] = (("host", self.stack, 4), ("local", self.local_stack, len(self.FOLDER_CASES)))
        for form, stack, number in forms:
            for name, cases in self.FOLDER_CASES[:number]:
                for state, (_, counts) in states("19700101T000000Z_job_run", '{"run_id": "run"}').items():
                    with self.subTest(form=form, case=name, state=state):
                        self.assertEqual(set() if counts else cases, self.refused_in(stack(), name, state))

    def restarted(self, state: str, *changed: str, unseen: str = "no run") -> list[bool]:
        """The verdict of the restart case when the entries of the runs ``changed`` are in ``state`` and those of every other run are right. The stack launched
        run1 and run2, and Dagster's own schedule launched run3; all three ended before the restart. The folder listing leaves out the run ``unseen``."""
        self.host.runs.clear()
        stack = self.local_stack()
        stack.finished([stack.launch("ping_job"), stack.launch("ping_job")])
        self.host.launch({"selector": {"jobName": "prune_old_runs_job"}, "runConfigData": {}, "executionMetadata": {}})
        self.host.sleep(60)
        real = stack.compose_run
        stack.compose_run = lambda *words, **more: (0, "") if words[0] == "restart" else real(*words, **more)
        stack.recreate = lambda _: (0, "")
        # Every folder has the same hash before and after: only the rule of each run's folder is judged here.
        hashes = dict.fromkeys((name for name in self.names_of(state) if not name.endswith(f"_{unseen}")), "a" * 64)
        stack.wait_healthy, stack.folder_listing = lambda *_: True, lambda: hashes
        real_entries = self.host.entries
        with mock.patch.object(self.host, "entries", lambda run_id: self.entries_in(run_id, state) if run_id in changed else real_entries(run_id)):
            self.runner.restarts(stack)
        return list(self.verdicts(stack).values())

    def test_a_restart_leaves_each_ended_run_its_one_folder_by_the_one_rule(self) -> None:
        for state, (_, counts) in states("19700101T000000Z_job_run", '{"run_id": "run"}').items():
            for changed in ("run1", "run3"):
                with self.subTest(state=state, changed=changed):
                    self.assertEqual([counts], self.restarted(state, changed))

    def test_a_listing_of_the_ended_runs_that_is_not_whole_proves_no_restart(self) -> None:
        self.assertEqual([True], self.restarted("its folder"))
        for what, listed in {"a run twice": "run1", "a run with no ID": ""}.items():
            with self.subTest(what), mock.patch.object(self.host, "listed_ids", {"run3": listed}):
                self.assertEqual([False], self.restarted("its folder"))
        with mock.patch.object(self.host, "ended_records", list):
            self.assertEqual([False], self.restarted("its folder"), "no ended run at all")
        with mock.patch.object(self.host, "status", lambda run: "STARTED" if run["job"] == "prune_old_runs_job" else "SUCCESS"):
            self.assertEqual([True], self.restarted("its folder", unseen="run3"), "a run that goes on has no folder yet")
            self.host.filters = False
            self.assertEqual([False], self.restarted("its folder", unseen="run3"), "a listing that gives a run that goes on as an ended one")

    def test_a_listing_of_the_ended_runs_counts_only_with_each_of_its_pages(self) -> None:
        self.assertEqual([True], self.restarted("its folder"))
        self.assertGreaterEqual(self.host.pages, 2, "the ended runs are more than one page")
        self.assertEqual([False], self.restarted("two good records", "run3"), "the run of the second page has two folders")
        self.host.deleted = "run2"
        self.assertEqual([False], self.restarted("its folder"), "the run at the end of the first page was deleted, so the second page is missing")

    def test_a_listing_that_leaves_out_a_run_that_was_seen_ended_proves_no_restart(self) -> None:
        for run_id, unseen, seen in (
            ("run1", "run1", "Dagster answered the stack that its run ended"),
            ("run3", "no run", "the run has a folder before the restart"),
        ):
            for state in ("its folder", "two good records"):
                with self.subTest(seen, state=state), mock.patch.object(self.host, "unlisted", frozenset({run_id})):
                    self.assertEqual([False], self.restarted(state, run_id, unseen=unseen))

    def test_a_launch_that_the_answer_gives_an_earlier_run_is_no_launch(self) -> None:
        real = self.host.launch
        for form in (self.stack, self.local_stack):
            with self.subTest(form):
                stack = form()
                first = stack.launch("ping_job")
                answer = {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": first}}}
                with mock.patch.object(self.host, "launch", lambda params, answer=answer: (real(params), answer)[1]):
                    self.assertEqual("", stack.launch("lineage_proof_job"))
                self.assertEqual({first: "ping_job"}, stack.jobs)

    def test_the_cleanup_of_a_job_that_reported_nothing_counts_only_as_the_whole_sentence(self) -> None:
        real, case = self.host.folder, "what was left running"
        whole = "the job reported nothing about what it left running"
        for text in (whole, "the job reported nothing was stopped", f"{whole} but one service", ""):
            with self.subTest(text), mock.patch.object(self.host, "folder", lambda run_id, text=text: real(run_id) | {"cleanup": text}):
                stack = self.stack()
                self.runner.passing_folder(stack)
                self.assertIs(text == whole, self.verdicts(stack)[case])

    def test_a_graph_that_holds_an_asset_twice_shows_neither(self) -> None:
        check = {"__typename": "AssetChecks", "checks": [{"name": "another_check"}]}
        for name, case in (("lineage_proof_output", "sample asset graph"), ("lineage_proof_input", "sample input in the graph")):
            for planted in (False, True):
                with self.subTest(name, planted=planted):
                    node = {"assetKey": {"path": [name]}, "dependencyKeys": [{"path": ["another"]}], "assetChecksOrError": check}
                    self.host.first_nodes = [node] if planted else []
                    stack = self.stack()
                    self.runner.lineage(stack)
                    self.assertIs(not planted, self.verdicts(stack)[case])

    def test_the_record_of_a_run_that_the_stack_did_not_launch_is_not_read_as_its_own(self) -> None:
        self.stack().launch("ping_job")
        self.host.sleep(60)
        self.assertIsNone(self.stack().folder("run1"))

    def test_an_answer_that_names_another_run_or_schedule_than_the_one_asked_for_confirms_nothing(self) -> None:
        for kind, name, case in (
            ("Run", "passing_folder", "run folder of a passing run"),
            ("AssetCheckEvaluationEvent", "lineage", "sample job run"),
            ("Schedule", "daily_schedule", "daily schedule"),
        ):
            for planted in (False, True):
                with self.subTest(kind=kind, planted=planted):
                    self.host.named = {kind: "another"} if planted else {}
                    stack = self.stack()
                    getattr(self.runner, name)(stack)
                    self.assertIs(not planted, self.verdicts(stack)[case])


class Recorded:
    """The part of Dagster that the scripts of the local cases use: runs that are added and ended, and nothing else."""

    def __init__(self) -> None:
        self.runs: dict[str, SimpleNamespace] = {}
        self.ended: dict[str, float] = {}
        # The start of each run that Dagster gives one for: the scripts store runs that never started.
        self.starts: dict[str, float] = {}
        # A planted fault: Dagster gives every run, whatever job the filter names.
        self.filters = True
        # A planted fault: what Dagster's listing makes of the runs that it holds.
        self.listing: Callable[[list[Any]], list[Any]] = list
        numbers = itertools.count(1)

        def get_runs(asked: Any) -> list[Any]:
            return self.listing([run for run in self.runs.values() if not self.filters or run.job_name == asked.job_name])

        instance = SimpleNamespace(
            add_run=lambda run: self.runs.setdefault(run.run_id, run),
            get_runs=get_runs,
            get_run_records=lambda asked: [SimpleNamespace(dagster_run=run, start_time=self.starts.get(run.run_id)) for run in get_runs(asked)],
            report_dagster_event=self.report,
        )
        self.module = types.ModuleType("dagster")
        module: Any = self.module
        module.DagsterInstance = SimpleNamespace(get=lambda: contextlib.nullcontext(instance))
        module.DagsterRun = lambda job_name: SimpleNamespace(job_name=job_name, run_id=f"seeded{next(numbers)}")
        module.RunsFilter = lambda job_name: SimpleNamespace(job_name=job_name)
        module.DagsterEventType = SimpleNamespace(RUN_SUCCESS=SimpleNamespace(value="PIPELINE_SUCCESS"))
        module.DagsterEvent = lambda kind, job_name: SimpleNamespace(kind=kind, job_name=job_name)

    def report(self, event: Any, run_id: str, *, timestamp: float) -> None:
        if event.kind != "PIPELINE_SUCCESS" or event.job_name != self.runs[run_id].job_name:
            raise AssertionError("the event is no end of the run")
        self.ended[run_id] = timestamp


@unittest.skipUnless(present(NAME), ABSENT)
class ManyRunScripts(unittest.TestCase):
    """The scripts that the local cases run in the code location to store more ended runs than one page, against a stand-in of Dagster."""

    LIMIT = 5

    def setUp(self) -> None:
        self.runner: Any = import_runner(NAME)
        self.dagster = Recorded()
        self.folders = RunFolders(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="many_runs_"))))

    def script(self, text: str, *words: str) -> str:
        records = types.ModuleType("surgical_risk.run_records")
        vars(records).update(BATCH_LIMIT=self.LIMIT, RUNS_DIR=self.folders.runs)
        code, output = self.folders.python(text, *words, dagster=self.dagster.module, surgical_risk__run_records=records)
        self.assertEqual(0, code, output)
        return output

    def test_the_seeds_are_one_more_than_a_page_and_all_end_at_one_time(self) -> None:
        self.script(self.runner.ADD_RUNS, "job_a")
        self.assertEqual(({}, self.LIMIT + 1), (self.dagster.ended, len(self.dagster.runs)))
        self.script(self.runner.ADD_RUNS, "job_b")
        self.script(self.runner.END_RUNS, "job_a")
        self.assertEqual({run_id for run_id, run in self.dagster.runs.items() if run.job_name == "job_a"}, set(self.dagster.ended))
        self.assertEqual(1, len(set(self.dagster.ended.values())))

    def test_only_one_folder_for_each_of_more_runs_than_a_page_is_whole(self) -> None:
        def folders() -> str:
            return self.script(self.runner.RUNS_HAVE_FOLDERS, "job_a")

        self.assertNotEqual("whole\n", folders(), "no run at all")
        self.script(self.runner.ADD_RUNS, "job_a")
        first, *_, last = self.dagster.runs
        for run_id in self.dagster.runs:
            if run_id != last:
                self.place(run_id)
        self.assertNotEqual("whole\n", folders(), "one run has no folder")
        self.place(last)
        self.assertEqual("whole\n", folders())
        self.place(first, stamp="19700101T000001Z")
        self.assertNotEqual("whole\n", folders(), "a run has two folders")

    def place(self, run_id: str, stamp: str = "19700101T000000Z") -> Path:
        """The folder of the run with its record, as the code location writes it. Gives the record's path."""
        return self.folders.place(f"{stamp}_job_a_{run_id}", self.record_text(run_id))

    def record_text(self, run_id: str, started: str | None = None) -> str:
        return json.dumps({"run_id": run_id, "job_name": "job_a", "started_utc": started, "recorded_utc": "1970-01-01T00:00:00Z"})

    def test_each_of_the_runs_counts_by_the_one_rule_of_a_run_s_folder(self) -> None:
        """The run that is changed never started, so its folder has the time of its record, or it has the start that Dagster gives."""
        self.script(self.runner.ADD_RUNS, "job_a")
        first, *others = self.dagster.runs
        for started, stamp, text in ((None, "19700101T000000Z", None), (5.75, "19700101T000005Z", "1970-01-01T00:00:05Z")):
            self.dagster.starts = {} if started is None else {first: started}
            for state, (entries, counts) in states(f"{stamp}_job_a_{first}", self.record_text(first, text)).items():
                with self.subTest(started=started, state=state):
                    self.folders.hold(entries)
                    for run_id in others:
                        self.place(run_id)
                    self.assertEqual("whole\n" if counts else "part\n", self.script(self.runner.RUNS_HAVE_FOLDERS, "job_a"))

    def test_a_run_that_never_started_has_its_folder_only_under_the_whole_utc_time_of_its_record(self) -> None:
        self.script(self.runner.ADD_RUNS, "job_a")
        first, *others = self.dagster.runs
        whole = json.loads(self.record_text(first))
        without = {name: value for name, value in whole.items() if name != "recorded_utc"}
        cases: tuple[tuple[str, dict[str, Any], str, str], ...] = (
            ("its time", whole, "19700101T000000Z", "whole\n"),
            ("no time", without, "None", "part\n"),
            *(
                (repr(time_), {**without, "recorded_utc": time_}, str(time_).replace("-", "").replace(":", ""), "part\n")
                for time_ in (
                    None,
                    "",
                    0,
                    True,
                    "unknown",
                    "1970-01-01",
                    "1970-01-01T00:00:00",
                    "1970-01-01T00:00:00+00:00",
                    "1970-13-01T00:00:00Z",
                    "1970-1-1T0:0:0Z",
                )
            ),
        )
        for what, record, stamp, answer in cases:
            with self.subTest(what):
                self.folders.hold({f"{stamp}_job_a_{first}": json.dumps(record)})
                for run_id in others:
                    self.place(run_id)
                self.assertEqual(answer, self.script(self.runner.RUNS_HAVE_FOLDERS, "job_a"))

    def test_a_folder_whose_record_says_that_the_run_started_is_no_folder_of_a_run_that_never_did(self) -> None:
        self.script(self.runner.ADD_RUNS, "job_a")
        first, *others = self.dagster.runs
        for run_id in others:
            self.place(run_id)
        self.folders.place(f"19700101T000000Z_job_a_{first}", self.record_text(first, "1970-01-01T00:00:00Z"))
        self.assertEqual("part\n", self.script(self.runner.RUNS_HAVE_FOLDERS, "job_a"))

    def test_a_folder_counts_only_with_a_readable_record_that_names_its_run_and_job(self) -> None:
        self.script(self.runner.ADD_RUNS, "job_a")
        first, *others = self.dagster.runs
        records = {run_id: self.place(run_id) for run_id in (first, *others)}
        good = records[first].read_text()
        self.assertEqual("whole\n", self.script(self.runner.RUNS_HAVE_FOLDERS, "job_a"))
        for what, text in (
            ("an empty record", b""),
            ("a cut record", good[:-1].encode()),
            ("the record of another run", records[others[0]].read_bytes()),
            ("the record of another job", json.dumps({"run_id": first, "job_name": "job_b"}).encode()),
            ("a record that names nothing", b"{}"),
            ("a list", f"[{good}]".encode()),
            ("bytes that are no text", b"\xff\xfe"),
        ):
            with self.subTest(what):
                records[first].write_bytes(text)
                self.assertEqual("part\n", self.script(self.runner.RUNS_HAVE_FOLDERS, "job_a"))
        records[first].unlink()
        self.assertEqual("part\n", self.script(self.runner.RUNS_HAVE_FOLDERS, "job_a"), "a folder with no record")
        records[first].write_text(good)
        self.assertEqual("whole\n", self.script(self.runner.RUNS_HAVE_FOLDERS, "job_a"))

    def test_a_listing_that_repeats_a_run_or_gives_one_with_no_id_is_not_whole(self) -> None:
        self.script(self.runner.ADD_RUNS, "job_a")
        for run_id in ("", *self.dagster.runs):
            self.place(run_id)
        listings: dict[str, Callable[[list[Any]], list[Any]]] = {
            "one run twice and another one not": lambda runs: [*runs[:-1], runs[0]],
            "one run twice": lambda runs: [*runs, runs[0]],
            "a run with no ID": lambda runs: [*runs[:-1], SimpleNamespace(run_id="", job_name="job_a")],
        }
        for name in ("RUNS_ARE_STORED", "RUNS_HAVE_FOLDERS"):
            self.dagster.listing = list
            self.assertEqual("whole\n", self.script(getattr(self.runner, name), "job_a"))
            for what, listing in listings.items():
                with self.subTest(what, script=name):
                    self.dagster.listing = listing
                    self.assertEqual("part\n", self.script(getattr(self.runner, name), "job_a"))

    def test_runs_of_another_job_that_the_listing_gives_do_not_make_the_page_whole(self) -> None:
        self.script(self.runner.ADD_RUNS, "job_a")
        run_id, _ = self.dagster.runs.popitem()
        self.dagster.runs[run_id] = SimpleNamespace(run_id=run_id, job_name="job_b")
        self.dagster.filters = False
        for other in self.dagster.runs:
            self.place(other)
        for script in (self.runner.RUNS_ARE_STORED, self.runner.RUNS_HAVE_FOLDERS):
            self.assertEqual("part\n", self.script(script, "job_a"))

    def test_only_every_stored_run_is_whole(self) -> None:
        self.script(self.runner.ADD_RUNS, "job_a")
        self.assertEqual("whole\n", self.script(self.runner.RUNS_ARE_STORED, "job_a"))
        self.dagster.runs.popitem()
        self.assertNotEqual("whole\n", self.script(self.runner.RUNS_ARE_STORED, "job_a"))


@unittest.skipUnless(present(NAME), ABSENT)
class HostSource(unittest.TestCase):
    def test_the_request_that_launches_a_job_is_sent_only_by_the_one_launch(self) -> None:
        """``HostStack.launch`` is the guard, so no other line of the runner may send the launch request."""
        source = (ROOT / "tests" / "e2e" / f"{NAME}.py").read_text()
        users = [
            function.name
            for function in ast.walk(ast.parse(source))
            if isinstance(function, ast.FunctionDef) and any(isinstance(node, ast.Name) and node.id == "LAUNCH" for node in ast.walk(function))
        ]
        self.assertEqual((["launch"], 1), (users, source.count("launchRun(")))


if __name__ == "__main__":
    unittest.main()

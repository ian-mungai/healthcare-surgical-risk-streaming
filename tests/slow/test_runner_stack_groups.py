"""The group runner removes only what its own run registry proves, and a read that failed shows nothing.

The runner stays untracked, so each test skips when it is not on this machine. No Docker, SSH or Kubernetes runs here: the Docker engine is the stand-in of
``tests.fast.test_run_registry``.

Failure modes listed before the code:

1. Before its setup, or in its cleanup, the runner removes a container, volume or network that its run did not make, because it carries a project label that
   an earlier version of the runner used.
2. A listing or an inspect of a container fails, the service reads as absent, and a check that expects it to be absent passes.
3. Two failed reads of the always-on containers are equal, so "the same containers as before" passes with nothing read.
4. The command that shows the web server has no Docker socket fails for another cause, and its exit status alone passes the case.
5. A run that is given a case name it does not know runs no case and passes.
6. A start whose process never ran is taken as sent, so a container of the same name that something else made is claimed and removed.
7. The cleanup leaves what the run made, or the record says it is clean without a read-back.
8. A probe pod that was replaced by another object of the same name is deleted.
9. A command that was refused, and made nothing, leaves its entries so that a later command that does make them never proves them, and they stay behind.
10. A Compose or Make setting that the run's own environment inherited chooses the project of a command, so that ``make group-down`` of a local run stops the
    worker of an earlier project.
11. The containers of a job's group are marked as sent before the job's launch is on its way, so after a refused connection the run claims, and then
    removes, a container of that name that something else made.

Listed on Dec 2 2026, before the code of round 9:

12. A local listing of a service's containers that exits 0 with nothing on standard output and a diagnostic on standard error reads as no container.
13. A listing of a service's regular containers that answers an unrelated one-off container, whose inspection says healthy, makes the service healthy.
14. A run whose configuration lists are not whole starts containers (a one-off, ``up`` and ``exec``) before it reads them.

Listed on Dec 5 2026, before the test of round 2 of the error classes:

15. The unknown group case reads only the refusal line, so a typed or configured group name on another line of the output, Make's own lines too, passes.
16. The unknown group case passes with a second refusal line or with any other line beside Make's own report of the failed recipe.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
import shutil
import tempfile
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar
from unittest import mock

import yaml

from orchestration.surgical_risk.concurrency import JOB_GROUPS
from scripts import results
from scripts.process import run_command as launch
from scripts.project_config import ROOT
from scripts.stack import groups as groups_module
from scripts.stack import host_starter
from scripts.stack.groups import settings_from_environment
from scripts.stack.groups_k3s import SCALED
from tests.e2e import run_record
from tests.fast import data_cache, docker_gate, host_mode, inherited_workloads, local_secrets, run_minimal, run_registry
from tests.fast import test_group_resource as group_resource
from tests.fast.ansible_paths import group_variables
from tests.fast.dagster_state_support import launches_bytes
from tests.fast.gate_stand_in import bare, bare_words
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.inherited_support import asks_for_running, nothing_ran
from tests.fast.runner_import import ABSENT, import_runner, present
from tests.fast.test_launch_rules import POD_ABSENT, pod_list
from tests.fast.test_run_registry import UID_ONE, UID_TWO, Engine, Kube, cluster_document
from tests.slow.test_runner_stack_services import CODE_LOCATION_INPUTS, DAGSTER_LINES, GivenFiles, owners_given, present_images

PROBE_POD_IMAGE = str(group_variables()["k3s_helper_image"])
OLD_PROJECT = "p3_groups"
OLD_LABEL = f"com.docker.compose.project={OLD_PROJECT}"
FOREIGN = (("container", f"{OLD_PROJECT}-postgres-1"), ("volume", f"{OLD_PROJECT}_postgres_data"), ("network", f"{OLD_PROJECT}_default"))
SERVICE_ID = "a" * 64
RUN_HEX = "0a1b2c3d"
# A synthetic value of the probe service, which a job's events must not hold.
PROBE_VALUE = "synthetic_probe_value"
# The local run's project and the tag of its image, each of the run's token.
PROJECT = f"p3_groups_{RUN_HEX}"
IMAGE = f"p3_groups_{RUN_HEX}_code:probe"


# The runner's constants that these tests read, written out: an expectation that takes its value from the runner would follow a wrong change of it, so the
# change fails ``PinnedConstants``. Every constant that this file reads is here or in ``NOT_PINNED``.
PINNED: dict[str, Any] = {
    "CANCEL_HOLD_SECONDS": 240,
    "CODE_SERVICE": "dagster_code_location",
    "EVENTS_QUERY": '{ logsForRun(runId: "%s") { __typename ... on EventConnection { hasMore events { __typename ... on MessageEvent { runId message } '
    "... on ErrorEvent { error { message stack causes { message stack } } } } } } }",
    "FIGURES": "reserve 4096 MiB, supporting services 0 MiB, group 32 MiB, available 4100 MiB",
    "GROUP": "probe_group",
    "GROUP_HEALTHY_LINE": "the group's services are running and healthy while the step runs",
    "HOST_PROJECT": "surgical_risk",
    "IMAGE_PROBE_LINES": ("docker 29.10.2", "compose plugin", "user 10001", "holds compose.yml", "holds limits.yml", "holds services"),
    "INGESTION": "ingestion",
    "JOB": "group_probe_job",
    "LARGE_AVAILABLE_MIB": 30000,
    "LAUNCH": "mutation($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename ... on LaunchRunSuccess { run { runId } } } }",
    "LAUNCH_TAG": "stack_groups/launch",
    "LOCATION": "surgical_risk",
    "NOT_HEALTHY_LINE": "refused: group not healthy",
    "PLAIN_LIST": ("config", "--services"),
    "PLAIN_SERVICES": {"dagster_code_location", "dagster_daemon", "dagster_webserver", "postgres", "probe_shared"},
    "PROFILE_SERVICES": {"dagster_code_location", "dagster_daemon", "dagster_webserver", "postgres", "probe_shared", "probe_worker"},
    "REFUSED_CASE": "a name of the run's launch",
    "REPOSITORY": "__repository__",
    "RUN_DEADLINE_SECONDS": 300,
    "RUN_QUERY": '{ runOrError(runId: "%s") { __typename ... on Run { runId status startTime endTime tags { key value } } } }',
    "SHARED": "probe_shared",
    "SMALL_AVAILABLE_MIB": 4100,
    "SOCKET_GROUP_STAND_IN": "socket-group-not-read-yet",
    "STARTER_SECONDS": 480,
    "START_DEADLINE_SECONDS": 420,
    "STUCK": "probe_stuck",
    "STUCK_DEADLINE_SECONDS": 25,
    "STUCK_GROUP": "probe_stuck",
    "TAG_PREFIX": "surgical_risk/group",
    "UNKNOWN_GROUP_CODE": "unknown_group",
    "WAIT_CODE": "groups_waits_memory",
    "WAIT_FILE": "admission_wait.txt",
    "WAIT_LINE": "groups: waits: the group does not fit in the available memory and the wait for memory ended: stop a group that is not needed, or wait, "
    "and start it again",
    "WORKER": "probe_worker",
}
# The Compose texts that a stand-in reads as its input and the empty pair of streams that a stand-in answers: no expectation takes its value from them.
NOT_PINNED = {"LIMIT_ENTRIES", "NO_STREAMS", "SHARED_FILE", "STUCK_FILE", "WORKER_FILE"}
# The services of each group in the local run's own limits file, in name order: what a stop of the group names once the run has started them.
MEMBERS = {
    "probe_group": ("probe_worker",),
    "probe_stuck": ("probe_stuck",),
    "supporting": ("dagster_code_location", "dagster_daemon", "dagster_webserver", "postgres", "probe_shared"),
}

# The verdicts of the cases that run jobs, when everything holds, and the state of each service that they read, by the number of jobs before the read.
JOB_VERDICTS = dict.fromkeys(
    (
        "job that needs a group",
        "job that fails after starting a group",
        "service that never becomes healthy",
        "group that ran before the job",
        "service left running by a job",
    ),
    True,
)
# Each read of a container of the job cases by the number of jobs before it and its service, in order: the state and the moment of the start.
CONTAINER_READS: dict[tuple[int, str], list[str]] = {
    (0, "probe_worker"): ["exited 0"],
    (1, "probe_worker"): ["exited 1"],
    (2, "probe_worker"): ["exited 2"],
    (2, "probe_stuck"): ["absent"],
    (3, "probe_stuck"): ["exited 3"],
    (3, "probe_worker"): ["running 4"],
    (4, "probe_worker"): ["running 4", "exited 4"],
    (4, "probe_shared"): ["running 0", "exited 0"],
    (5, "probe_worker"): ["exited 5"],
    (5, "probe_shared"): ["running 5"],
}
# The complete list of the services of the local run's project without a profile.
WHOLE_PLAIN_LIST = "".join(f"{name}\n" for name in ("postgres", "dagster_code_location", "dagster_daemon", "dagster_webserver", "probe_shared"))


def record_of(runner: Any) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="test", slug="stack_groups", rerun="none", sources=(Path(str(runner.__file__)), Path(__file__)))


def done(code: int, out: str = "", err: str = "") -> SimpleNamespace:
    return SimpleNamespace(returncode=code, stdout=out, stderr=err)


def bare_groups(runner: Any, kind: str = "Groups") -> Any:
    """The runner's view of a stack with only what a case under test reads set on it."""
    groups = getattr(runner, kind).__new__(getattr(runner, kind))
    groups.record = record_of(runner)
    groups.log = []
    groups.service_lists = None
    # A compose folder that is not there: a case that reads the run's limits file then expects a line that no reply holds.
    groups.compose = Path(tempfile.gettempdir()) / f"no_compose_folder_{RUN_HEX}"
    groups.pod_names = {}
    groups.ledger = inherited_workloads.StartLedger()
    groups.launched, groups.cancels, groups.outstanding = set(), [], {}
    return groups


def over_an_empty_engine(case: unittest.TestCase, groups: Any) -> None:
    """The run's own registry and an engine that holds nothing, so each ``group_up`` and each ``job`` of a case that judges a reply runs whole: its names
    read free, then it sends its command. The services are the project's own and the ones that the runner adds. ``OneLaunchPath`` judges
    the free check itself."""
    runner: Any = import_runner("stack_groups")
    folder = Path(case.enterContext(tempfile.TemporaryDirectory(prefix="group_registry_")))
    texts = [path.read_text() for path in sorted((ROOT / "compose" / "services").glob("*.yml"))]
    services = {
        name: service
        for text in (*texts, runner.SHARED_FILE, runner.WORKER_FILE, runner.STUCK_FILE)
        for name, service in yaml.safe_load(text)["services"].items()
    }
    groups.registry, groups.reader, groups.project = run_registry.Registry(folder, RUN_HEX), Engine().apart, PROJECT
    groups.definitions = lambda: services
    # The groups of the run's limits file, whose services a stop names when the registry holds their launch (``Groups.started``).
    groups.members = lambda group: frozenset(MEMBERS[group])


class Commands:
    """The commands that the runner's real ``make`` and ``cli`` send through the Docker step gate, at the one process launcher (``run_command``). ``reply``
    answers each by its action, its group and whether it is the command itself (``direct``). A command with other words, another folder or without the run's own
    settings is an error. A stop names every service of its group (``MEMBERS``): the run started each one before it. The gate's own reads before a stop (what
    the project holds) reach ``engine``, which holds nothing."""

    def __init__(self, case: unittest.TestCase, runner: Any, reply: Callable[[str, str, bool], tuple[int, Any]]) -> None:
        self.runner, self.reply = runner, reply
        self.sent: list[tuple[str, str, str, int]] = []
        # Every step of the case in order, where a case hands its other stand-ins the same list.
        self.order: list[Any] = []
        self.compose, self.project, self.engine = Path(), "", Engine()
        case.enterContext(mock.patch.object(runner, "run_command", self.run))

    def serve(self, groups: Any) -> None:
        """The compose folder and the project of ``groups``, which each command must name."""
        self.compose, self.project = groups.compose, groups.project

    def run(self, program: str, words: list[str], *, env: dict[str, str], timeout: float, keep_newlines: bool, cwd: Path | None = None) -> SimpleNamespace:
        if program == "docker":
            return done(*self.engine.apart(bare_words(program, words)))
        direct = program == docker_gate.STARTERS["python"]
        action, group = words[2:4] if direct else (words[3].removeprefix("group-"), words[4].removeprefix("GROUP="))
        whole = ["-m", "scripts.stack.groups", action, group] if direct else ["--no-print-directory", "-C", str(ROOT), f"group-{action}", f"GROUP={group}"]
        if action == "down":
            whole += [word for name in MEMBERS[group] for word in ("--only", name)] if direct else [f"ONLY={' '.join(MEMBERS[group])}"]
        settings = {name: env.get(name, "") for name in ("STACK_COMPOSE_DIRECTORY", "OPERATOR_LOCAL_FOLDER", "COMPOSE_PROJECT_NAME")}
        own = {"STACK_COMPOSE_DIRECTORY": str(self.compose), "OPERATOR_LOCAL_FOLDER": str(self.compose.parent / "operator_local")}
        own["COMPOSE_PROJECT_NAME"] = self.project
        seen = (program, words, cwd, settings, timeout, keep_newlines)
        sent = (docker_gate.STARTERS["python" if direct else "make"], whole, ROOT if direct else None, own, self.runner.START_DEADLINE_SECONDS, True)
        if seen != sent:
            raise AssertionError(f"the command is not the group command of this run: {seen}")
        self.sent.append(("command" if direct else "make", action, group, int(env["STACK_TEST_AVAILABLE_MIB"])))
        self.order.append(self.sent[-1])
        code, streams = self.reply(action, group, direct)
        return done(code, streams.out, streams.err)


def launch_value(parameters: dict[str, Any]) -> str:
    """The value of the one tag that a launch sends, which is the launch's own: the runner's fixed key and a random value. Any other metadata is an error."""
    (tag,) = parameters["executionMetadata"]["tags"]
    if parameters["executionMetadata"] != {"tags": [{"key": PINNED["LAUNCH_TAG"], "value": tag["value"]}]} or not re.fullmatch(r"[0-9a-f]{32}", tag["value"]):
        raise AssertionError(f"the launch does not send one tag of its own: {parameters['executionMetadata']}")
    return str(tag["value"])


class Dagster:
    """The Dagster web server of a case: the real ``run_job`` launches over it, waits for the end of its run and reads its tags and events. ``runs`` are the
    status, the tags and the events of each run in turn, and the last one answers every later launch. A run is read as started, by the check of its launch and
    once more, before it is read as ended, and each launch is recorded as it was submitted. A run keeps the tag that its launch sent and gives it back, but the
    runs whose numbers are in ``earlier``: the answer to that launch names a run that something else launched before."""

    def __init__(self, runner: Any, *runs: tuple[str, dict[str, str], str], earlier: tuple[int, ...] = ()) -> None:
        self.runner, self.runs, self.earlier = runner, runs, earlier
        self.values: list[str] = []
        self.launched: list[tuple[str, bool, dict[str, Any]]] = []
        self.order: list[Any] = []
        self.deadlines: list[float] = []
        self.reads = 0

    def stack(self) -> SimpleNamespace:
        return SimpleNamespace(port=3000, target=SimpleNamespace(http=self.http), wait_for=self.wait_for)

    def wait_for(self, deadline_seconds: float, probe: Callable[[], object]) -> object:
        self.deadlines.append(deadline_seconds)
        return probe() or probe()

    def http(self, port: int, path: str, body: str) -> tuple[int, str]:
        request, runner = json.loads(body), self.runner
        if (port, path) != (3000, "/graphql"):
            raise AssertionError("the request is not for the web server's GraphQL endpoint")
        if request["query"] == runner.LAUNCH:
            parameters = request["variables"]["p"]
            settings = parameters["runConfigData"]
            group, fail = settings["resources"]["group"]["config"], settings["ops"]["group_probe"]["config"]["fail"]
            selector = {"repositoryLocationName": runner.LOCATION, "repositoryName": runner.REPOSITORY, "jobName": runner.JOB}
            whole = {"selector": selector, "runConfigData": {"resources": {"group": {"config": group}}, "ops": {"group_probe": {"config": {"fail": fail}}}}}
            if {name: value for name, value in parameters.items() if name != "executionMetadata"} != whole:
                raise AssertionError(f"the launch is not of the runner's job: {parameters}")
            self.values.append(launch_value(parameters))
            if len(set(self.values)) != len(self.values):
                raise AssertionError("two launches send the same tag")
            self.launched.append((group["group"], fail, {name: value for name, value in group.items() if name != "group"}))
            self.order.append(self.launched[-1])
            self.reads = 0
            return 200, json.dumps({"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": self.run_id}}}})
        status, tags, events = self.runs[min(len(self.launched), len(self.runs)) - 1]
        if request["query"] == runner.EVENTS_QUERY % self.run_id:
            return 200, events.replace(json.dumps(EVENT_RUN), json.dumps(self.run_id))
        if request["query"] != runner.RUN_QUERY % self.run_id:
            raise AssertionError("the request reads another run than the one that was launched")
        self.reads += 1
        found = {
            "status": status if self.reads > 2 else "STARTED",
            "startTime": 5.75,
            "endTime": 6.75,
            "tags": [{"key": key, "value": value} for key, value in {**tags, **self.own_tag}.items()],
        }
        return 200, json.dumps({"data": {"runOrError": {"__typename": "Run", "runId": self.run_id, **found}}})

    @property
    def own_tag(self) -> dict[str, str]:
        """The tag of the last launch, which its run holds, or none for a run that this launch did not start."""
        return {} if not self.values or len(self.values) in self.earlier else {PINNED["LAUNCH_TAG"]: self.values[-1]}

    @property
    def run_id(self) -> str:
        return f"synthetic_run_{len(self.launched)}"


def quiet_commands(case: unittest.TestCase, runner: Any) -> Commands:
    """The commands of a case that judges none of their replies: each exits 0 and says nothing."""
    return Commands(case, runner, lambda _action, _group, _direct: (0, runner.NO_STREAMS))


# The run of the events of these tests. The stand-in web server gives them the ID of the run that it launched.
EVENT_RUN = "synthetic_run"
# Each run of Dagster logs engine events, and one that reports no error is answered with a null error.
ENGINE_EVENT = {"__typename": "EngineEvent", "runId": EVENT_RUN, "message": "Executing steps in process (pid: 1)", "error": None}


def events_answer(*events: dict[str, Any]) -> str:
    """The text of a ``logsForRun`` answer that holds ``events`` after the engine event of every run."""
    return json.dumps({"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": [ENGINE_EVENT, *events]}}})


def log_event(message: str) -> dict[str, str]:
    return {"__typename": "LogMessageEvent", "runId": EVENT_RUN, "message": message}


def named(query: str, run_id: str) -> dict[str, str]:
    """The member ``runId`` of an answer about the run ``run_id``, when ``query`` asks for it, as GraphQL gives it."""
    return {"runId": run_id} if re.search(r"\brunId\b(?!:)", query) else {}


class Registry:
    """The run registry of a host case: what was added, created, ended and asked whether it is the run's own, in order."""

    def __init__(self) -> None:
        self.run = RUN_HEX
        self.events: list[tuple[Any, ...]] = []
        self.made: set[str] = set()
        self.identities: dict[str, str] = {}

    def add(self, kind: str, name: str) -> SimpleNamespace:
        self.events.append(("add", kind, name))
        return SimpleNamespace(kind=kind, name=name)

    def created(self, entry: SimpleNamespace, *, identity: str) -> None:
        self.events.append(("created", entry.name))
        self.made.add(entry.name)
        self.identities[entry.name] = identity

    def identity_of(self, entry: SimpleNamespace) -> str | None:
        return self.identities.get(entry.name)

    def end_creation(self, entry: SimpleNamespace, code: int, *, lost: int | None = None) -> None:
        self.events.append(("ended", entry.name, code, lost))

    def owns(self, entry: SimpleNamespace) -> bool:
        return entry.name in self.made


def verdicts(groups: Any) -> dict[str, bool]:
    return {item.case: item.passed for item in groups.record.observations}


@unittest.skipUnless(present("stack_groups"), ABSENT)
class PinnedConstants(unittest.TestCase):
    def test_each_constant_of_the_runner_that_an_expectation_reads_has_its_written_value(self) -> None:
        runner: Any = import_runner("stack_groups")
        self.assertEqual(PINNED, {name: getattr(runner, name) for name in PINNED})

    def test_no_constant_of_the_runner_is_read_here_without_a_written_value(self) -> None:
        read = set(re.findall(r"\brunner\.([A-Z][A-Z_]+)\b", Path(__file__).read_text()))
        self.assertEqual(set(), read - set(PINNED) - NOT_PINNED)


@unittest.skipUnless(present("stack_groups"), ABSENT)
class LocalRunBesideOtherResources(unittest.TestCase):
    """A whole local run on a computer that holds resources of the project name that the runner used before: it makes nothing of that name and removes none."""

    def run_local_mode(
        self, engine: Engine, arguments: tuple[str, ...] = (), *, builds: bool = False, up: str = "fails", lists: bool = True, differing: tuple[str, ...] = ()
    ) -> tuple[int, list[list[str]]]:
        """``main`` with a stand-in Docker. ``builds``: the image build makes its tag. ``up``: ``fails`` for every other Compose command, ``makes`` for an
        ``up`` whose process starts and makes PostgreSQL's resources, ``never starts`` for an ``up`` whose process cannot start while something else holds
        the names that it would use. ``lists``: both lists of services are whole; without it, their reads fail."""
        runner: Any = import_runner("stack_groups")
        dagster: Any = import_runner("stack_dagster")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stack_groups_test_"))).resolve()
        (folder / "compose").symlink_to(ROOT / "compose", target_is_directory=True)
        unstartable = folder / "unstartable"
        unstartable.write_text("#!/nonexistent/interpreter\n")
        unstartable.chmod(0o700)
        sent: list[list[str]] = []
        self.environments: list[tuple[list[str], dict[str, str]]] = []
        self.started_with: list[str] = []
        self.typed: list[str] = []
        self.limits: list[str] = []

        def command(program: str, words: list[str], **options: Any) -> SimpleNamespace:
            sent.append([program, *words])
            given = options.get("env")
            self.environments.append(([program, *words], dict(os.environ if given is None else given)))
            if program != "docker":
                return done(0)
            if asks_for_running(words):
                # The reads of what ran before the run (``inherited_workloads``): nothing did in this stand-in.
                return done(*nothing_ran(words)[:2])
            if words[0] == "info":
                return done(0, f"{10**12}\n")
            if words[0] == "build":
                if not builds:
                    return done(1)
                launch("true", [], timeout=30)
                engine.add("image", words[words.index("--tag") + 1], words[words.index("--label") + 1])
                return done(0)
            if words[0] == "run":
                return done(0, "".join(f"{line}\n" for line in runner.IMAGE_PROBE_LINES) if "--entrypoint" in words else "0\n")
            if words[0] == "compose" and "config" in words:
                return compose_services(words) if lists else done(1)
            if words[0] == "compose":
                if "exec" in words:
                    self.typed.append(str(options.get("input_text")))
                if "up" in words:
                    self.started_with.append(host_settings(words))
                    self.limits.append(next(Path(words[at + 1]).with_name("limits.yml") for at, word in enumerate(words) if word == "--env-file").read_text())
                if "up" not in words or up == "fails":
                    return done(1)
                project = words[words.index("--project-name") + 1]
                label = f"com.docker.compose.project={project}"
                held = (("container", f"{project}-postgres-1"), ("volume", f"{project}_postgres_data"), ("network", f"{project}_default"))
                if up == "makes":
                    launch("true", [], timeout=30)
                for kind, name in held:
                    engine.add(kind, name, label)
                if up == "never starts":
                    # The launcher finds this program and reaches Popen, which cannot start it.
                    launch(str(unstartable), [], timeout=30)
                return done(0)
            code, out = present_images(engine)(list(words))
            return done(code, out)

        self.given = GivenFiles(command)
        patches: list[Any] = [mock.patch.object(runner, "run_command", bare(self.given))]
        patches.append(mock.patch.object(dagster, "run_bytes", launches_bytes(bare(self.given))))
        patches += owners_given(*differing)
        patches += [mock.patch.object(runner, "ROOT", folder), mock.patch.object(run_record, "ROOT", folder)]
        # The stand-in root is no Git checkout. A runner of an earlier form reads no revision here.
        if hasattr(runner, "recorded_state"):
            patches.append(mock.patch.object(runner, "recorded_state", lambda _root: ("no commit", "")))
        self.runs = folder / "runs"
        with contextlib.ExitStack() as stack, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            for patch in patches:
                stack.enter_context(patch)
            with mock.patch("sys.argv", ["stack_groups", *arguments]):
                code = runner.main()
        return code, sent

    def test_the_run_removes_nothing_that_it_did_not_make_before_its_setup_or_in_its_cleanup(self) -> None:
        engine = Engine()
        for kind, name in FOREIGN:
            engine.add(kind, name, OLD_LABEL)
        code, sent = self.run_local_mode(engine)
        self.assertNotEqual(0, code)
        self.assertEqual(set(FOREIGN), set(engine.held), "every resource of the other project is still there")
        removals = [words for words in sent if words[0] == "docker" and (words[1] == "rm" or words[2:3] == ["rm"])]
        self.assertEqual([], [words for words in removals for _, name in FOREIGN if name in words])

    def record_of_the_run(self) -> dict[str, Any]:
        (path,) = self.runs.glob("*/record.json")
        found: dict[str, Any] = json.loads(path.read_text())
        return found

    def test_the_cleanup_removes_every_resource_that_the_run_made_and_reads_back_that_nothing_remains(self) -> None:
        engine = Engine()
        for kind, name in FOREIGN:
            engine.add(kind, name, OLD_LABEL)
        code, _ = self.run_local_mode(engine, builds=True, up="makes")
        self.assertNotEqual(0, code)
        kept = {key for key in engine.held if key not in FOREIGN}
        self.assertEqual({"image"}, {kind for kind, _ in kept}, "only the run's image tags are left of what the run made: a run removes none")
        self.assertEqual(set(FOREIGN), set(engine.held) - kept, "only what the run did not make is left")
        record = self.record_of_the_run()
        self.assertEqual(("fail", run_minimal.CLEAN), (record["outcome"], record["cleanup"]))
        self.assertIn("image build", [item["case"] for item in record["observations"] if item["passed"]])

    def test_what_appears_under_the_launch_unique_names_of_an_up_whose_process_never_started_is_the_runs_and_is_removed(self) -> None:
        """Design M4: the names of an ``up`` read free before it and are the run's alone, so whatever appears under them, also when the process could not
        start, is the run's: the one cleanup removes it by its exact name and reads back that nothing is left."""
        engine = Engine()
        code, _ = self.run_local_mode(engine, builds=True, up="never starts")
        self.assertNotEqual(0, code)
        self.assertEqual([], sorted(key for key in engine.held if key[0] != "image"))
        self.assertEqual(run_minimal.CLEAN, self.record_of_the_run()["cleanup"])

    def test_a_case_name_that_the_runner_does_not_know_is_refused_before_any_command(self) -> None:
        code, sent = self.run_local_mode(Engine(), ("profile",))
        self.assertEqual(2, code)
        self.assertEqual([], sent)

    def test_no_inherited_compose_or_make_setting_chooses_the_project_of_a_command_of_the_run(self) -> None:
        """Every command of the run, ``make`` and the group command line too, reads the run's own project, whatever the shell of the operator holds."""
        runner: Any = import_runner("stack_groups")
        inherited = {
            "COMPOSE_PROJECT_NAME": OLD_PROJECT,
            "COMPOSE_PROFILES": "probe_stuck",
            "COMPOSE_FILE": "/elsewhere/compose.yml",
            "COMPOSE_ENV_FILES": "/elsewhere/.env",
            "MAKEFLAGS": f" -- COMPOSE_PROJECT_NAME={OLD_PROJECT}",
            "MAKEOVERRIDES": f"COMPOSE_PROJECT_NAME={OLD_PROJECT}",
            "MFLAGS": "-e",
            "GNUMAKEFLAGS": "-e",
            "MAKEFILES": "/elsewhere/Makefile",
        }
        with mock.patch.dict(os.environ, inherited), mock.patch.object(runner, "start_base", return_value=True):
            self.run_local_mode(Engine(), ("profiles,make_commands,admission_from_make",), builds=True)
            kept = {name: os.environ.get(name) for name in inherited}
        self.assertEqual(inherited, kept, "the run leaves the environment of its caller as it was")
        labels = [word for words, _ in self.environments for word in words if word.startswith("label=com.docker.compose.project=")]
        # The names of the start guard's trial project are the run's too, and the cleanup reads both.
        project, trial = sorted({word.rsplit("=", 1)[1] for word in labels}, key=len)
        self.assertEqual(f"{project}-guardtrial", trial)
        self.assertTrue([words for words, _ in self.environments if words[:2] == ["docker", "compose"]], "a Compose command of the run itself is among them")
        # The gate's starters (round 7) start ``make`` and the group command line by their own paths.
        starters = (docker_gate.STARTERS["make"], docker_gate.STARTERS["python"])
        group_commands = [(words, env) for words, env in self.environments if words[0] in starters]
        self.assertEqual(set(starters), {words[0] for words, _ in group_commands})
        compose = [(words, env) for words, env in self.environments if words[:2] == ["docker", "compose"]]
        for words, env in compose + group_commands:
            with self.subTest(command=words[:4]):
                # A Compose command of the run names its project in its words and has the run's closed environment; a group command reads the project.
                own = {"COMPOSE_PROJECT_NAME": project} if (words, env) in group_commands else {}
                self.assertEqual(own, {name: value for name, value in env.items() if name.startswith("COMPOSE_")}, "no other Compose setting")
                if not own:
                    self.assertEqual(project, words[words.index("--project-name") + 1])
                self.assertEqual([], sorted({"MAKEFLAGS", "MAKEOVERRIDES", "MFLAGS", "GNUMAKEFLAGS", "MAKEFILES"} & set(env)))
        for words, env in group_commands:
            with self.subTest(group_command=words), mock.patch.dict(os.environ, env, clear=True):
                self.assertEqual(project, settings_from_environment(Path(env["STACK_COMPOSE_DIRECTORY"])).project)

    def test_a_run_reads_both_configuration_lists_before_it_starts_any_container_and_starts_none_when_they_fail(self) -> None:
        for arguments in ((), ("profiles",), ("make_commands",)):
            with self.subTest(arguments=arguments):
                _, sent = self.run_local_mode(Engine(), arguments, builds=True, up="makes", lists=False)
                reads = [index for index, words in enumerate(sent) if words[:2] == ["docker", "compose"] and "config" in words]
                starts = [words for words in sent if starts_a_container(words)]
                self.assertTrue(reads, "the lists are read")
                self.assertEqual([], starts, "a list that cannot be read starts no container")

    def test_both_lists_count_with_a_compose_that_applies_profiles_only_when_it_interpolates_and_every_start_reads_the_real_socket_group(self) -> None:
        _, sent = self.run_local_mode(Engine(), ("profiles",), builds=True, up="makes")
        failed = [item["case"] for item in self.record_of_the_run()["observations"] if not item["passed"]]
        self.assertNotIn("lists of services", failed)
        reads = [index for index, words in enumerate(sent) if words[:2] == ["docker", "compose"] and "config" in words]
        starts = [index for index, words in enumerate(sent) if starts_a_container(words)]
        self.assertEqual(2, len(reads), "both lists are read once")
        self.assertTrue(starts, "the run goes on past its lists")
        self.assertLess(max(reads), min(starts), "no container starts before both lists")
        self.assertTrue(self.started_with, "Compose starts the run's services")
        self.assertEqual([DAGSTER_LINES, "up"], self.given.steps[:2], "each secret file belongs to the user of its container before the first start")
        self.assertEqual({True}, set(self.given.mounted))
        self.assertEqual(list(local_secrets.CODE_LOCATION_STAND_INS), self.given.stand_ins)
        self.assertEqual(CODE_LOCATION_INPUTS, self.given.inputs)

    def test_the_database_account_gets_the_password_of_the_file_that_no_other_user_can_read(self) -> None:
        self.run_local_mode(Engine(), ("profiles",), builds=True, up="makes")
        password = self.given.texts["postgres/dagster.password"]
        self.assertTrue([True for text in self.typed if f"PASSWORD '{password}'" in text], "the account is made with the password that the services read")

    def test_the_limits_file_holds_the_group_of_each_declared_job_and_of_the_always_on_group_only_what_the_project_starts(self) -> None:
        # The code location takes the tags of its jobs from this file when it loads, and an absent group stops it (``ConcurrencyError``).
        self.run_local_mode(Engine(), ("profiles",), builds=True, up="makes")
        self.assertTrue(self.limits, "Compose starts the run's services")
        for text in self.limits:
            services = yaml.safe_load(text)["services"]
            self.assertLessEqual(set(JOB_GROUPS.values()), {entry["group"] for entry in services.values()})
            always_on = {name for name, entry in services.items() if entry["group"] == "supporting"}
            self.assertEqual({"postgres", "dagster_code_location", "dagster_daemon", "dagster_webserver", "probe_shared"}, always_on)

    def test_the_image_build_names_every_context_that_the_dockerfile_copies_from(self) -> None:
        _, sent = self.run_local_mode(Engine(), ("profiles",))
        (build,) = [words for words in sent if words[:2] == ["docker", "build"]]
        named = dict(build[index + 1].split("=", 1) for index, word in enumerate(build) if word == "--build-context")
        copied = set(re.findall(r"^COPY --from=(stack_\w+)", (ROOT / "orchestration" / "Dockerfile").read_text(), re.MULTILINE))
        self.assertEqual(copied, set(named))
        # The run's own copy of the compose folder holds the limits of its probes, so the image is built from it.
        self.assertNotIn(Path(named["stack_compose"]), (ROOT / "compose", self.runs.parent / "compose"))
        self.assertEqual("compose", Path(named["stack_compose"]).name)
        for settings in self.started_with:
            self.assertEqual(["DOCKER_SOCKET_GID=0"], [line for line in settings.splitlines() if line.startswith("DOCKER_SOCKET_GID=")])

    def test_a_secret_file_that_keeps_another_owner_starts_no_service(self) -> None:
        code, _ = self.run_local_mode(Engine(), ("profiles",), builds=True, up="makes", differing=("dagster",))
        self.assertEqual((1, [DAGSTER_LINES], []), (code, self.given.steps, self.started_with))
        self.assertIn("secret files", [item["case"] for item in self.record_of_the_run()["observations"] if not item["passed"]])

    def test_the_socket_group_replaces_exactly_one_stand_in_line_or_the_run_fails_and_the_settings_stay(self) -> None:
        runner: Any = import_runner("stack_groups")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="stack_groups_test_")))
        stand_in = f"DOCKER_SOCKET_GID={runner.SOCKET_GROUP_STAND_IN}\n"
        for label, text, passes in (
            ("one stand-in line", f"SECRETS_DIR=/s\n{stand_in}IMAGE_DAGSTER=t\n", True),
            ("no stand-in line", "SECRETS_DIR=/s\nIMAGE_DAGSTER=t\n", False),
            ("two stand-in lines", f"{stand_in}SECRETS_DIR=/s\n{stand_in}", False),
            ("a stand-in value inside a longer line", f"SECRETS_DIR=/s\nDOCKER_SOCKET_GID={runner.SOCKET_GROUP_STAND_IN}9\n", False),
        ):
            with self.subTest(label):
                groups = bare_groups(runner)
                groups.compose = folder
                data_cache.write_text(folder / "host.env", text)
                self.assertEqual(passes, runner.write_socket_group(groups, "993"))
                expected = text.replace(stand_in, "DOCKER_SOCKET_GID=993\n") if passes else text
                self.assertTrue(expected == (folder / "host.env").read_text(), "the host's settings are not the wanted ones")
                self.assertEqual({"the socket's group in the host settings": passes}, verdicts(groups))


def host_settings(words: list[str]) -> str:
    """The host settings file that a Compose command of the run reads, as it is when the command is sent."""
    files = [Path(words[index + 1]) for index, word in enumerate(words) if word == "--env-file"]
    return next(path for path in files if path.name == "host.env").read_text()


def named_profiles(words: list[str]) -> set[str]:
    """The profiles that a Compose command turns on, as Compose v5.8.1 does: those of its ``--profile`` flags, which replace the ``COMPOSE_PROFILES`` of the
    settings files, or without a flag those of that setting."""
    named = {words[index + 1] for index, word in enumerate(words) if word == "--profile"}
    if named:
        return named
    files = [Path(words[index + 1]) for index, word in enumerate(words) if word == "--env-file"]
    settings: dict[str, str] = {}
    for path in files:
        settings |= host_mode.read_env_file(path.read_text())
    return {name for name in settings.get("COMPOSE_PROFILES", "").split(",") if name}


def compose_services(words: list[str]) -> SimpleNamespace:
    """``config --services`` as Compose v5.8.1 answers it, from the project's own Compose files: it applies profiles only when it interpolates, so without
    interpolation it lists every service, profiled ones too, and with interpolation a variable that a service requires and the host settings do not set fails
    the read. A service with profiles is listed only when one of them is named."""
    root = Path(words[words.index("--file") + 1])
    services: dict[str, Any] = {}
    for entry in yaml.safe_load(root.read_text())["include"]:
        services |= yaml.safe_load((root.parent / entry).read_text())["services"]
    if "--no-interpolate" in words:
        return done(0, "".join(f"{name}\n" for name in sorted(services)))
    group = [line for line in host_settings(words).splitlines() if line.startswith("DOCKER_SOCKET_GID=")]
    if len(group) != 1 or group[0] == "DOCKER_SOCKET_GID=":
        return done(1, "", "error while interpolating services.dagster_code_location.group_add.[]: required variable DOCKER_SOCKET_GID is missing a value\n")
    named = named_profiles(words)
    listed = sorted(name for name, definition in services.items() if not definition.get("profiles") or named & set(definition["profiles"]))
    return done(0, "".join(f"{name}\n" for name in listed))


def starts_a_container(words: list[str]) -> bool:
    """Whether a command starts a container: a one-off ``docker run``, or a Compose ``up``, ``run`` or ``exec``."""
    return words[:2] == ["docker", "run"] or (words[:2] == ["docker", "compose"] and bool({"up", "run", "exec"} & set(words)))


@unittest.skipUnless(present("stack_groups"), ABSENT)
class ReadsThatFailed(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def test_the_profiles_case_fails_when_the_containers_cannot_be_listed(self) -> None:
        for code, passes in ((0, True), (1, False)):
            with self.subTest(listing_exit=code):
                groups = bare_groups(self.runner)

                def compose_run(*arguments: str, **_options: Any) -> tuple[int, str]:
                    if arguments == self.runner.PLAIN_LIST:
                        return 0, WHOLE_PLAIN_LIST
                    if arguments[:1] == ("--profile",):
                        return 0, WHOLE_PLAIN_LIST + "probe_worker\n"
                    return 0, ""

                groups.project = "p3_groups_0a1b2c3d"
                dagster = import_runner("stack_dagster")
                groups.stack = self.runner.GroupStack(dagster.Local(Path("/compose"), Path("/s"), groups.project, gate_record()), groups.record, [])
                groups.stack.compose_run = compose_run
                groups.stack.compose_streams = lambda *arguments: (*compose_run(*arguments), "")
                groups.compose_up = lambda _services, wait, *named: compose_run("up", "--detach", "--wait", "--wait-timeout", wait, *named)
                shared = {"found": f"{SERVICE_ID}\n"}

                def docker(_program: str, words: list[str], code: int = code, shared: dict[str, str] = shared, **_options: Any) -> SimpleNamespace:
                    if words[0] == "inspect":
                        return done(0, f"{SERVICE_ID}|p3_groups_0a1b2c3d|{self.runner.SHARED}|False|{SERVICE_ID} running 2026-01-01T00:00:00Z\n")
                    wanted = any(word.endswith(f"service={self.runner.SHARED}") for word in words)
                    return done(0, shared["found"]) if wanted else done(code)

                # The target's own commands go through its gate, whose launcher is the dagster runner's (round 7): both launchers are this stand-in.
                with mock.patch.object(self.runner, "run_command", bare(docker)), mock.patch.object(dagster, "run_command", bare(docker)):
                    self.runner.profiles(groups)
                self.assertEqual([passes], list(verdicts(groups).values()))

    def test_a_listing_or_inspect_of_the_host_that_failed_is_unreadable_and_never_absent(self) -> None:
        bound = f"{SERVICE_ID}|{self.runner.HOST_PROJECT}|probe_worker|False|"
        for answers, state in (
            ([(0, "")], "absent"),
            ([(255, "")], "unreadable"),
            ([(0, "a warning of the engine\n")], "unreadable"),
            ([(0, f"{SERVICE_ID}\n"), (1, "")], "unreadable"),
            ([(0, f"{SERVICE_ID}\n"), (0, f"{bound}{SERVICE_ID} exited 2026-01-01T00:00:00Z\n")], "exited"),
        ):
            with self.subTest(answers=answers):
                groups = bare_groups(self.runner, "HostGroups")
                replies = iter(answers)
                target = self.runner.GroupRemote.__new__(self.runner.GroupRemote)
                target.project, target.compose_directory = "", "/opt/platform/compose"
                target.streams = lambda _words, replies=replies, **_options: (*next(replies), "")
                groups.stack = self.runner.QuietStack(target, groups.record, [])
                found = groups.status("probe_worker")
                self.assertEqual(state, found)

    def local_groups(self, answer: Any) -> Any:
        """The runner's view of a local stack whose Docker commands ``answer`` gives, each with its exit code and two streams."""
        dagster: Any = import_runner("stack_dagster")
        groups = bare_groups(self.runner)
        groups.project = "p3_groups_0a1b2c3d"
        groups.stack = self.runner.GroupStack(dagster.Local(Path("/compose"), Path("/secrets"), groups.project, gate_record()), groups.record, groups.log)
        stack = contextlib.ExitStack()
        stack.enter_context(mock.patch.object(self.runner, "run_command", bare(lambda _program, words, **_options: answer(words))))
        stack.enter_context(mock.patch.object(dagster, "run_bytes", launches_bytes(bare(lambda _program, words, **_options: answer(words)))))
        self.patch = stack
        return groups

    def test_a_local_listing_that_wrote_a_diagnostic_is_unreadable_and_never_absent(self) -> None:
        for error, state in (("", "absent"), ("listing cut\n", "unreadable")):
            with self.subTest(error=error):
                groups = self.local_groups(lambda words, error=error: done(0, "", error))
                with self.patch:
                    self.assertEqual(state, groups.status("probe_worker"))

    def test_a_service_is_never_healthy_through_a_one_off_container_that_its_regular_listing_answered(self) -> None:
        for one_off, health in ((False, "healthy"), (True, "unreadable")):
            with self.subTest(one_off=one_off):

                def answer(words: list[str], one_off: bool = one_off) -> SimpleNamespace:
                    if words[0] == "ps":
                        return done(0, f"{SERVICE_ID}\n")
                    service = "dagster_webserver"
                    values = {
                        "{{.Id}}": SERVICE_ID,
                        '{{index .Config.Labels "com.docker.compose.project"}}': "p3_groups_0a1b2c3d",
                        '{{index .Config.Labels "com.docker.compose.service"}}': service,
                        '{{index .Config.Labels "com.docker.compose.oneoff"}}': str(one_off),
                        "{{.State.Health.Status}}": "healthy",
                    }
                    template = words[words.index("--format") + 1]
                    for field, value in values.items():
                        template = template.replace(field, value)
                    return done(0, template + "\n")

                groups = self.local_groups(answer)
                with self.patch:
                    self.assertEqual(health, groups.stack.health("dagster_webserver"))

    def after_make_commands(self, *faults: str) -> tuple[dict[str, bool], list[Any]]:
        """The verdicts of the whole ``make_commands`` and the commands that it sent, over a group command that starts and stops the one container of the test
        group as the real one does. ``faults`` names what goes wrong."""
        runner = self.runner
        world: dict[str, Any] = {"container": SERVICE_ID, "state": "exited" if "ran earlier" in faults else "absent", "start": 1}
        world["state"] = "running" if "ran before and is started again" in faults else world["state"]

        def reply(action: str, group: str, _direct: bool) -> tuple[int, Any]:
            if group != runner.GROUP:
                return 0, runner.Streams("", results.line("groups_up_nothing_to_start") if (action, group) == ("up", "supporting") else "")
            ran = world["state"] == "running" and not ("ran before and is started again" in faults and world["start"] == 1)
            if action == "up":
                world.update(start=world["start"] + ((not ran and "claims a start" not in faults) or "a second start restarts" in faults))
                world.update(state=world["state"] if "claims a start" in faults and not ran else "running")
                return 0, runner.Streams("groups: admission: held progress\n", results.line("groups_up_nothing_to_start" if ran else "groups_up_started"))
            if ran:
                world.update(state="exited", start=world["start"] + ("started again before the stop" in faults))
                world.update(container="d" * 64 if "another container is stopped" in faults else SERVICE_ID)
            return 0, runner.Streams("", results.line("groups_down_stopped" if ran else "groups_down_nothing_running"))

        def mark(service: str) -> str:
            if "unreadable" in faults:
                return "unreadable"
            if service != "probe_worker":
                return f"{'c' * 64} {'exited' if 'the always-on services never ran' in faults else 'running'} 0"
            return "absent" if world["state"] == "absent" else f"{world['container']} {world['state']} {world['start']}"

        groups = bare_groups(runner)
        groups.mark = mark
        commands = Commands(self, runner, reply)
        over_an_empty_engine(self, groups)
        commands.serve(groups)
        runner.make_commands(groups)
        self.assertFalse(run_minimal.form_problem(groups.record))
        judged = ("group-up starts the group", "group-up twice", "group-down stops the group and keeps the shared services", "group-down twice")
        return {case: passed for case, passed in verdicts(groups).items() if case in judged}, commands.sent

    def test_each_start_and_stop_of_the_group_command_is_judged_by_the_one_container_that_it_started(self) -> None:
        group, large = self.runner.GROUP, self.runner.LARGE_AVAILABLE_MIB
        up, again, down, _ = whole = (
            "group-up starts the group",
            "group-up twice",
            "group-down stops the group and keeps the shared services",
            "group-down twice",
        )
        for faults, failed in (
            ((), set[str]()),
            (("ran earlier",), set()),
            (("unreadable",), set(whole)),
            (("the always-on services never ran",), {up, again, down}),
            (("ran earlier", "claims a start"), {up, again, down}),
            (("ran before and is started again",), {up}),
            (("a second start restarts",), {again, down}),
            (("another container is stopped",), {down}),
            (("started again before the stop",), {down}),
        ):
            with self.subTest(faults):
                found, sent = self.after_make_commands(*faults)
                self.assertEqual(failed, {case for case, passed in found.items() if not passed})
                self.assertEqual(
                    [
                        ("make", "up", group, large),
                        ("make", "up", group, large),
                        ("make", "up", "supporting", large),
                        ("make", "down", group, large),
                        ("make", "down", group, large),
                        ("make", "down", "supporting", large),
                        ("command", "down", "supporting", large),
                        ("make", "up", "no_such_group", large),
                        ("command", "up", "no_such_group", large),
                    ],
                    sent,
                )

    def test_a_service_ran_since_a_mark_only_when_that_mark_shows_it_absent_exited_or_created_and_not_yet_started(self) -> None:
        after = f"{SERVICE_ID} running 2"
        other = "b" * 64
        for before, since in (
            ("absent", True),
            *((f"{container} {state} 1", True) for container in (SERVICE_ID, other) for state in ("exited", "created")),
            # A container that ran before the launch and was only started again, or one beside it, shows no start of the launch.
            *((f"{container} {state} 1", False) for container in (SERVICE_ID, other) for state in ("running", "restarting", "paused", "removing", "dead")),
            (f"{SERVICE_ID} exited 2", False),
            ("unreadable", False),
            ("exited", False),
            ("", False),
        ):
            with self.subTest(before=before):
                self.assertIs(since, self.runner.ran_since(before, after, "running"))
                self.assertIs(since, self.runner.ran_since(before, after.replace("running", "exited"), "exited"))
                self.assertFalse(self.runner.ran_since(before, after, "exited"))

    def test_the_socket_is_absent_elsewhere_only_when_the_container_itself_says_so(self) -> None:
        for answer, passes in (((0, "absent\n"), True), ((0, "present\n"), False), ((1, ""), False), ((1, "service is not running\n"), False)):
            with self.subTest(answer=answer):
                groups = bare_groups(self.runner)
                mounts = '[{"Destination": "/opt/dagster/instance/storage"}]'
                holder = '[{"Destination": "/var/run/docker.sock"}, {"Destination": "/opt/dagster/instance/storage"}]'

                def inspect(service: str, _template: str, mounts: str = mounts, holder: str = holder) -> tuple[int, str]:
                    if service == "postgres":
                        return 0, '[{"Destination": "/var/lib/postgresql"}]'
                    return 0, holder if service == "dagster_code_location" else mounts

                def compose_run(*arguments: str, answer: tuple[int, str] = answer, **_options: Any) -> tuple[int, str]:
                    return answer if "dagster_webserver" in arguments else (0, "10001\n29.10.2\n")

                groups.stack = SimpleNamespace(inspect=inspect, compose_run=compose_run)
                self.runner.socket_mount(groups)
                self.assertEqual(passes, verdicts(groups)["socket absent elsewhere"])
                self.assertFalse(run_minimal.form_problem(groups.record))


class LocalView(unittest.TestCase):
    """The runner's view of a local stack over a stand-in engine, for the cases of a class."""

    def view(self, engine: Engine, sent: list[str]) -> Any:
        """The runner's view of a local stack over the stand-in ``engine``: each command that would launch adds its kind to ``sent`` instead."""
        runner: Any = import_runner("stack_groups")
        dagster: Any = import_runner("stack_dagster")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_launch_")))
        (folder / "services").mkdir()
        (folder / "services" / "postgres.yml").write_text("services:\n  postgres:\n    image: postgres\n")
        (folder / "services" / "probe_shared.yml").write_text(runner.SHARED_FILE)
        (folder / "services" / "probe_worker.yml").write_text(runner.WORKER_FILE)
        groups = runner.Groups.__new__(runner.Groups)
        groups.registry, groups.compose, groups.project, groups.record = run_registry.Registry(folder, RUN_HEX), folder, PROJECT, record_of(runner)
        groups.cleaner = run_registry.Cleaner(groups.registry, engine)
        groups.reader = engine.apart
        groups.launched, groups.cancels, groups.outstanding = set(), [], {}
        groups.ledger = inherited_workloads.StartLedger()
        # Nothing of the project ran before this run (``Groups.read_before``).
        groups.inherited = inherited_workloads.Inherited(PROJECT, frozenset())
        groups.stack = dagster.Stack(dagster.Local(folder, folder, groups.project, groups.registry), groups.record, [])

        def compose_run(*words: str, **_options: Any) -> tuple[int, str]:
            sent.append(f"compose {words[0]}")
            return 0, ""

        groups.stack.compose_run = compose_run
        return groups


@unittest.skipUnless(present("stack_groups"), ABSENT)
class OneLaunchPath(LocalView):
    """Design M4: each command of the local run that can create a Docker name of the run (an ``up`` of the run's project, a group's ``up``, a job, the image
    build and the code location's recreate) launches through the one launch path. Each name that it can create reads free first; a name that something else
    holds launches nothing, marks nothing the run's and the record says so."""

    SUFFIX = "feedcbfb"

    def launches(self) -> dict[str, tuple[Callable[[Any], object], tuple[str, str], str]]:
        """Each launch of the local run: the call, the name that it can create, which the case lets something else hold, and what it sends."""
        runner: Any = import_runner("stack_groups")
        worker = ("container", f"{PROJECT}-{runner.WORKER}-1")
        return {
            "an up of the run's project": (lambda groups: groups.compose_up([runner.WORKER], "60", runner.WORKER), worker, "compose up"),
            "a group's up": (lambda groups: groups.group_up([runner.WORKER], runner.GROUP), worker, "make up"),
            "a group's up by the command itself": (lambda groups: groups.group_up([runner.WORKER], runner.GROUP, direct=True), worker, "command up"),
            "a job": (lambda groups: groups.job([runner.WORKER], runner.GROUP), worker, "job"),
            "the image build": (lambda groups: runner.build_image(groups, IMAGE), ("image", IMAGE), "build"),
            "the code location's recreate": (runner.recreate_code_location, ("container", f"{runner.CODE_SERVICE}-{RUN_HEX}-{self.SUFFIX}"), "compose up"),
        }

    def fixed_name(self, registry: run_registry.Registry, stem: str) -> str:
        """``run_registry.launch_name`` with the fixed suffix, so the case can hold the recreate's new name before it."""
        return f"{stem}-{registry.run}-{self.SUFFIX}"

    def test_each_launch_of_the_local_run_reads_its_names_free_first_and_launches_nothing_under_a_name_that_something_else_holds(self) -> None:
        runner: Any = import_runner("stack_groups")
        for label, (call, (kind, name), sends) in self.launches().items():
            for held in (False, True):
                with self.subTest(label, held_by_something_else=held):
                    engine, sent = Engine(), list[str]()
                    groups = self.view(engine, sent)
                    if held:
                        engine.add(kind, name, f"com.docker.compose.project={PROJECT}")
                    commands, dagster = quiet_commands(self, runner), Dagster(runner, ("SUCCESS", {}, ""))
                    commands.serve(groups)
                    if sends == "job":
                        groups.stack = dagster.stack()

                    def send(
                        program: str, words: list[str], sent: list[str] = sent, commands: Commands = commands, engine: Engine = engine, **options: Any
                    ) -> SimpleNamespace:
                        # A read of the gate's own reader (the recreate's, rule G2) is the engine's; any other Docker command is a launch, which fails.
                        if program == "docker" and (words[:1] == ["ps"] or words[1:2] in (["inspect"], ["ls"])):
                            code, out, err = engine.apart(list(words))
                            return SimpleNamespace(returncode=code, stdout=out, stderr=err)
                        if program == "docker":
                            sent.append(words[0])
                            return done(1)
                        return commands.run(program, words, **options)

                    with mock.patch.object(runner, "run_command", bare(send)), mock.patch.object(run_registry, "launch_name", self.fixed_name):
                        call(groups)
                    sent += [f"{kind} {action}" for kind, action, *_ in commands.sent] + ["job" for _ in dagster.launched]
                    self.assertEqual([], [found for found in commands.sent if found[2:] != (runner.GROUP, runner.LARGE_AVAILABLE_MIB)])
                    owned = {entry.name for entry in groups.registry.entries() if groups.registry.owns(entry)}
                    self.assertEqual([] if held else [sends], sent)
                    self.assertEqual(not held, name in owned)
                    self.assertEqual(held, verdicts(groups).get(runner.REFUSED_CASE) is False)
                    if held:
                        self.assertEqual(set(), owned, "a refused launch marks none of its names the run's")

    def test_a_job_is_submitted_with_its_group_failure_and_settings_and_its_end_tags_and_events_are_read(self) -> None:
        runner: Any = import_runner("stack_groups")
        groups, dagster = self.view(Engine(), []), Dagster(runner, ("FAILURE", {"synthetic_tag": "none"}, events_answer()))
        groups.stack = dagster.stack()
        found = groups.job([runner.WORKER], runner.GROUP, fail=True, resource={"start_deadline_seconds": 5})
        events = events_answer().replace('"synthetic_run"', '"synthetic_run_1"')
        self.assertEqual(("synthetic_run_1", "FAILURE", {"synthetic_tag": "none", "stack_groups/launch": dagster.values[0]}, events), found)
        self.assertEqual([(runner.GROUP, True, {"start_deadline_seconds": 5})], dagster.launched)
        self.assertEqual([runner.RUN_DEADLINE_SECONDS], dagster.deadlines)
        for label, answer, expected in (
            ("a launch that gave no run", (500, ""), ("", "no end", {}, "")),
            ("a run that never ends", None, ("synthetic_run_1", "no end", None, "")),
        ):
            with self.subTest(label):
                groups, dagster = self.view(Engine(), []), Dagster(runner, ("STARTED", {}, ""))
                groups.stack = dagster.stack()
                if answer is not None:
                    groups.stack.target.http = lambda *_request, answer=answer: answer
                run_id, status, tags, events = groups.job([runner.WORKER], runner.GROUP)
                self.assertEqual(expected, (run_id, status, None if dagster.own_tag and tags == dagster.own_tag else tags, events))

    def test_a_request_of_a_job_is_served_by_one_bounded_call_of_the_host_starter_and_no_request_starts_none(self) -> None:
        """The code location asks the host starter for its group: the run, which is the host, calls the starter while it waits for the job."""
        runner: Any = import_runner("stack_groups")
        groups = self.view(Engine(), [])
        ready = groups.compose.parent / "start_requests" / "ready"
        ready.mkdir(parents=True)
        self.addCleanup(shutil.rmtree, ready.parent)
        sent: list[tuple[dict[str, str], float]] = []
        order: list[str] = []

        def starter(*, declared: dict[str, str], timeout: float) -> None:
            sent.append((declared, timeout))
            order.append("starter")
            for request in ready.iterdir():
                request.unlink()

        def compose_run(*words: str, **_options: object) -> tuple[int, str]:
            order.append(" ".join(words))
            return 0, ""

        stack = groups.stack
        self.enterContext(mock.patch.object(stack, "compose_run", compose_run))
        gate = SimpleNamespace(starter=starter)
        with mock.patch.object(docker_gate, "gate", return_value=gate), mock.patch.object(runner.Groups, "finished", lambda _groups, run_id: run_id):
            self.assertEqual("synthetic_run", groups.served("synthetic_run"))
            (ready / ".0a1b2c3d.part").write_text("")
            self.assertEqual("synthetic_run", groups.served("synthetic_run"))
            self.assertEqual([], order)
            (ready / f"{'a' * 32}.json").write_text("{}")
            self.assertEqual("synthetic_run", groups.served("synthetic_run"))
            self.assertEqual(["starter"], order)
            self.assertEqual([(groups.environment(runner.LARGE_AVAILABLE_MIB), runner.STARTER_SECONDS)], sent)
            with self.subTest("the time that is left of the job's wait"):
                (ready / f"{'b' * 32}.json").write_text("{}")
                with stack.within(time.monotonic() + 5):
                    self.assertEqual("synthetic_run", groups.served("synthetic_run"))
                self.assertTrue(0 < sent[-1][1] <= 5, sent[-1][1])
            with self.subTest("no time is left"):
                (ready / f"{'c' * 32}.json").write_text("{}")
                with stack.within(time.monotonic() - 1), self.assertRaises(import_runner("stack_dagster").DeadlinePassed):
                    groups.served("synthetic_run")
                self.assertEqual(2, len(sent))

    def test_a_request_that_only_the_code_location_s_user_can_read_is_made_readable_by_that_user_first(self) -> None:
        """On Linux the request belongs to the container's user with mode 0600, and this computer's user is not root."""
        runner: Any = import_runner("stack_groups")
        groups = self.view(Engine(), [])
        ready = groups.compose.parent / "start_requests" / "ready"
        ready.mkdir(parents=True)
        self.addCleanup(shutil.rmtree, ready.parent)
        request = ready / f"{'a' * 32}.json"
        request.write_text("{}")
        for gives in (True, False):
            with self.subTest(gives=gives):
                request.chmod(0)
                order: list[Any] = []

                def compose_run(*words: str, gives: bool = gives, order: list[Any] = order, **_options: Any) -> tuple[int, str]:
                    order.append(words)
                    request.chmod(0o644 if gives else 0)
                    return 0, ""

                self.enterContext(mock.patch.object(groups.stack, "compose_run", compose_run))
                gate = SimpleNamespace(starter=lambda order=order, **_options: order.append("starter"))
                with mock.patch.object(docker_gate, "gate", return_value=gate), mock.patch.object(runner.Groups, "finished", lambda *_: None):
                    self.assertIsNone(groups.served("synthetic_run"))
                given = ("exec", "-T", runner.CODE_SERVICE, "sh", "-c", "chmod a+r /run/start/requests/ready/*.json")
                self.assertEqual([given, *(["starter"] if gives else [])], order)

    def test_the_result_folder_gets_the_socket_s_group_only_where_this_computer_s_user_is_in_it(self) -> None:
        runner: Any = import_runner("stack_groups")
        groups = self.view(Engine(), [])
        results = groups.compose.parent / "start_results"
        results.mkdir()
        self.addCleanup(results.rmdir)
        results.chmod(0o755)
        runner.give_results(groups, "4294967000")
        self.assertEqual(0o755, results.stat().st_mode & 0o7777)
        group = os.getgroups()[-1]
        runner.give_results(groups, str(group))
        self.assertEqual((group, 0o2755), (results.stat().st_gid, results.stat().st_mode & 0o7777))

    def test_a_refused_image_build_records_the_refusal_alone(self) -> None:
        """No build ran, so there is no build exit code and no failed build beside the refusal."""
        runner: Any = import_runner("stack_groups")
        engine, sent = Engine(), list[str]()
        groups = self.view(engine, sent)
        engine.add("image", IMAGE, f"com.docker.compose.project={PROJECT}")

        def command(_program: str, words: list[str], **_options: Any) -> SimpleNamespace:
            sent.append(words[0])
            return done(1)

        with mock.patch.object(runner, "run_command", command):
            self.assertFalse(runner.build_image(groups, IMAGE))
        self.assertEqual([], sent)
        self.assertEqual([runner.REFUSED_CASE], [item.case for item in groups.record.observations], "the refusal is not the one observation")


class CanceledRun(Dagster):
    """The web server of a run that is canceled, and the containers of the group beside it. Its step holds, as the launch asks, and logs that the group is
    healthy before the read ``healthy_at`` of its events. A cancel of the run that the server ``accepts`` ends it as CANCELED, and ``ends`` is the status of a
    run that ended by itself. ``faults`` names what goes wrong."""

    def __init__(
        self,
        runner: Any,
        *faults: str,
        healthy_at: int = 2,
        accepts: bool = True,
        ends: str = "",
        canceled_id: str = "synthetic_run",
        tags: dict[str, str] | None = None,
    ) -> None:
        super().__init__(runner)
        self.healthy_at, self.accepts, self.ends, self.canceled_id = healthy_at, accepts, ends, canceled_id
        self.tags, self.faults = {"synthetic_tag": "none"} if tags is None else tags, faults
        self.steps: list[str] = []
        self.canceled = False

    def wait_for(self, deadline_seconds: float, probe: Callable[[], object]) -> object:
        self.deadlines.append(deadline_seconds)
        return next((answer for answer in (probe() for _ in range(4)) if answer), None)

    def mark(self, service: str) -> str:
        """The mark of the container of ``service``: the group's own one is absent before the launch, runs until the cancel and is then stopped."""
        if service != "probe_worker":
            changed = self.canceled and "a service that ran before is another container" in self.faults
            stopped = "the others never ran" in self.faults or (self.canceled and "a service that ran before is stopped" in self.faults)
            read = "unreadable" if "the others are not read" in self.faults else f"{('b' if changed else 'c') * 64}"
            return read if read == "unreadable" else f"{read} {'exited' if stopped else 'running'} 2026-12-21T00:00:00Z"
        self.steps.append("mark")
        if "launch" not in self.steps:
            started = 5 if "the service ran before" in self.faults else 4 if "the service ran before and was started again" in self.faults else None
            return "absent" if started is None else f"{SERVICE_ID} running {started}"
        if not self.canceled:
            return f"{SERVICE_ID} {'exited' if 'the service ended by itself' in self.faults else 'running'} 5"
        if "the service still runs" in self.faults:
            return f"{SERVICE_ID} running 5"
        replaced, restarted = "the service was replaced" in self.faults, "the service was started again" in self.faults
        return f"{'d' * 64 if replaced else SERVICE_ID} exited {6 if restarted else 5}"

    def answer(self, query: str, variables: dict[str, Any]) -> dict[str, Any]:
        runner = self.runner
        if query == runner.LAUNCH:
            settings = {"resources": {"group": {"config": {"group": "probe_group"}}}, "ops": {"group_probe": {"config": {"fail": False, "seconds": 240}}}}
            if variables["p"]["runConfigData"] != settings:
                raise AssertionError("the launch does not hold the step of the runner's job")
            self.values.append(launch_value(variables["p"]))
            self.steps.append("launch")
            return {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "synthetic_run"}}}
        if query == runner.EVENTS_QUERY % "synthetic_run":
            healthy = self.steps.count("events") + 1 >= self.healthy_at
            self.steps.append("events")
            events = [ENGINE_EVENT, *([log_event(PINNED["GROUP_HEALTHY_LINE"])] if healthy else [])]
            return {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": events}}
        if query == runner.RUN_QUERY % "synthetic_run":
            status = self.ends or ("CANCELED" if self.canceled else "QUEUED" if "the run never started" in self.faults else "STARTED")
            tags = [{"key": key, "value": value} for key, value in {**self.tags, **self.own_tag}.items()]
            return {"runOrError": {"__typename": "Run", **named(query, "synthetic_run"), "status": status, "startTime": 5.75, "endTime": 6.75, "tags": tags}}
        if "terminateRun(" not in query or variables != {"id": "synthetic_run"}:
            raise AssertionError("the request is none of the case")
        self.steps.append("cancel")
        self.canceled = self.accepts
        if not self.accepts:
            return {"terminateRun": {"__typename": "TerminateRunFailure", "message": "synthetic"}}
        return {"terminateRun": {"__typename": "TerminateRunSuccess", "run": {"runId": self.canceled_id}}}

    def http(self, port: int, path: str, body: str) -> tuple[int, str]:
        request = json.loads(body)
        return 200, json.dumps({"data": self.answer(request["query"], request["variables"])})


@unittest.skipUnless(present("stack_groups"), ABSENT)
class CanceledJob(LocalView):
    """A job that is canceled while its group is up.

    Failure modes: the cancel is sent before the group is up, so the case shows nothing of a stop, although the step logs that the group is healthy later; a
    run that never started, that ended by itself or whose cancel was refused counts as canceled; the cancel is sent more than once; a run that is never
    healthy goes on after the case; the stopped container is not the one that ran when the cancel was sent, or it ended before the cancel; a service that ran
    before is stopped, or it never ran; the run's record says nothing of what is left."""

    CASE = "job that is canceled while its group is up"

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def canceled(self, **options: Any) -> tuple[str, list[str]]:
        groups, dagster = self.view(Engine(), []), CanceledRun(self.runner, **options)
        groups.stack, groups.mark = dagster.stack(), dagster.mark
        run_id, status, tags, _ = groups.job([self.runner.WORKER], self.runner.GROUP, cancel=True)
        self.assertEqual(("synthetic_run", {"synthetic_tag": "none", **dagster.own_tag}), (run_id, tags))
        self.assertEqual(1, len(dagster.own_tag))
        self.assertEqual({self.runner.RUN_DEADLINE_SECONDS}, set(dagster.deadlines))
        return status, dagster.steps[: dagster.steps.index("cancel") + 1] if "cancel" in dagster.steps else [*dagster.steps, "no cancel"]

    def test_the_run_is_canceled_once_its_step_saw_the_group_healthy_and_never_before(self) -> None:
        self.assertEqual(("CANCELED", ["launch", "events", "events", "mark", "cancel"]), self.canceled())

    def test_a_run_that_ended_by_itself_is_not_canceled(self) -> None:
        for status in ("SUCCESS", "FAILURE"):
            with self.subTest(status):
                self.assertEqual((status, ["launch", "events", "no cancel"]), self.canceled(ends=status))

    def test_a_run_whose_step_never_sees_the_group_healthy_is_canceled_too_so_that_it_does_not_go_on(self) -> None:
        self.assertEqual(("CANCELED", ["launch", *["events"] * 4, "mark", "cancel"]), self.canceled(healthy_at=99))

    def test_a_cancel_that_was_refused_or_names_another_run_gives_the_run_no_known_end(self) -> None:
        for options in ({"accepts": False}, {"canceled_id": "another_run"}):
            with self.subTest(**options):
                self.assertEqual("no end", self.canceled(**options)[0])

    LEFT = {"surgical_risk/group/probe_group/stopped": "probe_worker", "surgical_risk/group/probe_group/left_running": "none"}

    def case(self, *faults: str, record: dict[str, Any] | None = None, no_folder: bool = False, cancels: int = 1, **options: Any) -> bool:
        """The verdict of the case over the whole job, in which everything holds but ``faults``, the run's ``record`` and ``options`` of the web server. The
        runner's one sender of a cancel is called ``cancels`` times."""
        groups, dagster = self.view(Engine(), []), CanceledRun(self.runner, *faults, **{"tags": self.LEFT, **options})
        groups.stack, groups.mark = dagster.stack(), dagster.mark
        kept = None if no_folder else record or {"outcome": "canceled", "tags": self.LEFT}
        groups.folder_of = lambda run_id: {"synthetic_run": kept}[run_id]
        real = groups.cancel
        groups.cancel = lambda *given: [real(*given) for _ in range(cancels)][-1]
        self.runner.canceled_job(groups)
        self.assertEqual([self.CASE], list(verdicts(groups)))
        self.assertFalse(run_minimal.form_problem(groups.record))
        return verdicts(groups)[self.CASE]

    def test_the_case_needs_each_of_its_conditions(self) -> None:
        self.assertTrue(self.case())
        unknown = {"surgical_risk/group/probe_group/stopped": "none", "surgical_risk/group/probe_group/left_running": "unknown"}
        for label, options in (
            ("a run that succeeded by itself", {"ends": "SUCCESS"}),
            ("a run that was canceled by something else", {"ends": "CANCELED"}),
            ("a cancel that was refused", {"accepts": False}),
            ("a cancel that was accepted for another run", {"canceled_id": "another_run"}),
            ("a cancel that was sent twice", {"cancels": 2}),
            ("a step that never saw the group healthy", {"healthy_at": 99}),
            ("a step that saw the group healthy only after the cancel", {"healthy_at": 5}),
            ("the tags do not know what is left", {"tags": unknown}),
            ("the run has no folder", {"no_folder": True}),
            ("the record has another outcome", {"record": {"outcome": "fail", "tags": self.LEFT}}),
            ("the record does not know what is left", {"record": {"outcome": "canceled", "tags": unknown}}),
            ("the record says nothing of what is left", {"record": {"outcome": "canceled", "tags": {}}}),
        ):
            with self.subTest(label):
                self.assertFalse(self.case(**options))
        for fault in (
            "the run never started",
            "the service ran before",
            "the service ran before and was started again",
            "the service ended by itself",
            "the service still runs",
            "the service was replaced",
            "the service was started again",
            "the others never ran",
            "the others are not read",
            "a service that ran before is another container",
            "a service that ran before is stopped",
        ):
            with self.subTest(fault):
                self.assertFalse(self.case(fault))

    def test_the_folder_of_a_run_is_read_only_once_the_run_ended(self) -> None:
        groups = self.view(Engine(), [])
        for ends, read in (("", False), ("CANCELED", True)):
            asked: list[tuple[str, ...]] = []

            def compose_run(*words: str, asked: list[tuple[str, ...]] = asked, **_: Any) -> tuple[int, str]:
                asked.append(words)
                return 0, "{}"

            groups.stack = CanceledRun(self.runner, ends=ends).stack()
            groups.stack.compose_run = compose_run
            with self.subTest(ends=ends):
                self.assertIsNone(groups.folder_of("synthetic_run"))
                self.assertEqual(read, bool(asked))
        self.assertEqual(None, groups.folder_of(""), "a launch that gave no run has no folder")


class StarterWorld:
    """This computer as the host starter sees it: the worker's container, which the starter's own code starts and stops by the run's limits file when the
    runner sends the starter's command. ``faults`` names what goes wrong."""

    def __init__(self, compose: Path, faults: frozenset[str]) -> None:
        self.compose, self.faults, self.engine = compose, faults, Engine()
        self.state, self.starts = "running" if "ran before" in faults else "absent", 0
        self.codes: list[str] = []
        self.always_on = 0
        self.container, self.steady_reads = SERVICE_ID, 0

    def mark(self, service: str) -> str:
        if service != "probe_worker":
            return f"{'c' * 64} {'exited' if 'always-on container never ran' in self.faults else 'running'} {self.always_on}"
        if self.codes == ["done", "done"] and "ends by itself before the stop" in self.faults:
            # The read that judges the second start still sees it run.
            self.state, self.steady_reads = "exited" if self.steady_reads else self.state, self.steady_reads + 1
        return "absent" if self.state == "absent" else f"{self.container} {self.state} {self.starts}"

    def health(self, service: str) -> str:
        if service != "probe_worker":
            raise AssertionError("the case waits for the health of the group's service only")
        if "replaced before it is healthy" in self.faults:
            self.container = "d" * 64
        return "starting" if "never healthy" in self.faults else "healthy"

    def start(self, _settings: Any, _limits: Any, group: Any) -> None:
        if group.compose != ("probe_worker",):
            raise AssertionError("the start names more than the group's service")
        if "start fails" in self.faults:
            raise groups_module.GroupError("synthetic")
        if self.state != "running" or "second start restarts" in self.faults:
            self.state, self.starts = "running", self.starts + 1

    def stop(self, _settings: Any, _limits: Any, _group: Any, keep: Any) -> None:
        if tuple(keep):
            raise AssertionError("the stop keeps a service that the run started")
        if "always-on container changes" in self.faults:
            self.always_on += 1
        if self.state == "exited" and "second stop changes" in self.faults:
            self.starts += 1
        if self.state == "running":
            self.container = "d" * 64 if "another container is stopped" in self.faults else self.container
            self.starts += "started again before it is stopped" in self.faults
        self.state = "running" if "stop leaves it" in self.faults else "exited"

    def run(self, program: str, words: list[str], *, env: dict[str, str], timeout: float, keep_newlines: bool, cwd: Path | None = None) -> SimpleNamespace:
        """The one process launcher of the runner: the reads of the gate reach the engine, and any other command must be the host starter's own."""
        if program == "docker":
            return done(*self.engine.apart(bare_words(program, words)))
        requests, answers = (self.compose.parent / name for name in ("start_requests", "start_results"))
        whole = ["-m", "scripts.stack.host_starter", "--requests", str(requests), "--results", str(answers)]
        own = {"COMPOSE_PROJECT_NAME": PROJECT, "STACK_COMPOSE_DIRECTORY": str(self.compose)}
        if (program, words, cwd, {name: env.get(name) for name in own}) != (docker_gate.STARTERS["python"], whole, ROOT, own):
            raise AssertionError("the command is not the host starter's")
        settings = groups_module.Settings(compose_directory=self.compose, project=PROJECT)
        steps = host_starter.Steps(self.start, self.stop, lambda *_: self.refused_job())
        self.codes += host_starter.run_once(requests, answers, settings, steps)
        return done(0)

    def refused_job(self) -> Any:
        raise AssertionError("the case runs no one-off job")


@unittest.skipUnless(present("stack_groups"), ABSENT)
class StarterCommandCase(LocalView):
    """The test group started and stopped by the host starter's own command.

    Failure modes: the case calls make or the group command and never the starter; a request that failed counts as done; a service that is up but not healthy
    counts as started; a second start or stop changes the container; the stop reaches a service that the run did not start; a group that ran before is taken
    for the run's own start; the stopped container is another one than the start made, was started again, never ran, or ended by itself before the stop."""

    START, STOP = "start by the host starter's command, twice", "stop by the host starter's command, twice"

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def judged(self, *faults: str) -> tuple[dict[str, bool], StarterWorld]:
        groups = self.view(Engine(), [])
        folder = groups.compose
        groups.compose = folder / "compose"
        (groups.compose / "services").mkdir(parents=True)
        for path in (folder / "services").iterdir():
            path.rename(groups.compose / "services" / path.name)
        (groups.compose / "limits.yml").write_text((ROOT / "compose" / "limits.yml").read_text().rstrip("\n") + "\n" + self.runner.LIMIT_ENTRIES)
        requests, answers = folder / "start_requests", folder / "start_results"
        (requests / "ready").mkdir(parents=True)
        answers.mkdir()
        (groups.compose / "host.env").write_text(f"START_REQUESTS_ACCESS_DIR={requests}\nSTART_RESULTS_ACCESS_DIR={answers}\n")
        world = StarterWorld(groups.compose, frozenset(faults))
        groups.mark = world.mark
        groups.stack.sleep = lambda _seconds: None
        groups.stack.health = world.health
        groups.stack.wait_for = lambda _seconds, probe: probe() or probe()
        with mock.patch.object(self.runner, "run_command", world.run):
            self.runner.starter_command(groups)
        self.assertFalse(run_minimal.form_problem(groups.record))
        return verdicts(groups), world

    def test_the_group_is_started_healthy_and_stopped_by_the_starter_s_command_and_a_second_call_changes_nothing(self) -> None:
        found, world = self.judged()
        self.assertEqual({self.START: True, self.STOP: True}, found)
        self.assertEqual((["done"] * 4, "exited", 1), (world.codes, world.state, world.starts))

    def test_each_condition_of_the_two_verdicts_is_needed(self) -> None:
        for fault, failed in (
            ("ran before", {self.START}),
            # A service that never ran, or that is not the one that the first start made, was not stopped by the stop.
            ("start fails", {self.START, self.STOP}),
            ("never healthy", {self.START}),
            ("replaced before it is healthy", {self.START, self.STOP}),
            ("second start restarts", {self.START, self.STOP}),
            ("ends by itself before the stop", {self.STOP}),
            ("another container is stopped", {self.STOP}),
            ("started again before it is stopped", {self.STOP}),
            ("stop leaves it", {self.STOP}),
            ("second stop changes", {self.STOP}),
            ("always-on container changes", {self.STOP}),
            ("always-on container never ran", {self.START, self.STOP}),
        ):
            with self.subTest(fault):
                found, _ = self.judged(fault)
                self.assertEqual(failed, {case for case, passed in found.items() if not passed})

    def test_a_request_that_the_starter_never_answers_is_no_start_and_no_stop(self) -> None:
        with mock.patch.object(host_starter, "run_once", return_value=[]), mock.patch.object(self.runner, "STARTER_SECONDS", 0.2):
            self.assertEqual({self.START: False, self.STOP: False}, self.judged()[0])


@unittest.skipUnless(present("stack_groups"), ABSENT)
class AnswersThatHoldAnError(unittest.TestCase):
    """Rule E9: a GraphQL answer is read only by ``graphql_reply``: an ``errors`` member at any level, another type of the union, an event that is not complete
    and a key given twice credit nothing, in the launch, the run read and the events."""

    def groups(self, text: str, status: int = 200) -> Any:
        runner: Any = import_runner("stack_groups")
        groups = runner.Groups.__new__(runner.Groups)
        groups.launched, groups.outstanding, groups.ledger = set(), {}, inherited_workloads.StartLedger()
        groups.stack = SimpleNamespace(port=3000, target=SimpleNamespace(http=lambda port, path, body: (status, text)))
        return groups

    def test_a_whole_answer_is_read_and_one_that_holds_an_errors_member_beside_its_data_is_not(self) -> None:
        data = {"runOrError": {"__typename": "Run", "runId": "synthetic_run", "status": "SUCCESS", "startTime": 5.75, "endTime": 6.75, "tags": []}}
        self.assertEqual("SUCCESS", self.groups(json.dumps({"data": data})).finished("synthetic_run"))
        for label, document in (("a list", [{"message": "synthetic"}]), ("an empty list", []), ("null", None)):
            with self.subTest(label):
                self.assertIsNone(self.groups(json.dumps({"data": data, "errors": document})).finished("synthetic_run"))

    def test_a_launch_under_another_type_of_the_union_a_partial_run_and_a_repeated_key_are_no_answer(self) -> None:
        runner: Any = import_runner("stack_groups")
        launch = {"data": {"launchRun": {"__typename": "PythonError", "run": {"runId": "synthetic_run"}}}}
        self.assertEqual("", self.groups(json.dumps(launch)).launch(runner.GROUP))
        success = {"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "synthetic_run"}}}}
        self.assertEqual("synthetic_run", self.launching(json.dumps(success)).launch(runner.GROUP))
        twice = '{"data":{"launchRun":{"__typename":"PythonError"}},"data":' + json.dumps(success["data"]) + "}"
        self.assertEqual("", self.launching(twice).launch(runner.GROUP))
        self.assertEqual("", self.launching(json.dumps(launch)).launch(runner.GROUP))
        partial = {"data": {"runOrError": {"__typename": "Run", "runId": "synthetic_run", "status": "SUCCESS", "startTime": 5.75, "endTime": 6.75}}}
        self.assertIsNone(self.groups(json.dumps(partial)).finished("synthetic_run"))
        self.assertEqual("", self.groups(json.dumps(success), status=500).launch(runner.GROUP))

    LAUNCHED = json.dumps({"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": "synthetic_run"}}}})

    def launching(self, answer: str, held: Callable[[str], list[tuple[str, str]]] | None = None, *, run_id: str = "synthetic_run", status: int = 200) -> Any:
        """The view of a web server that answers each launch with ``answer`` and each question about a run with a succeeded run ``run_id``, with the HTTP status
        ``status``. The run holds the rows of tags that ``held`` gives for the value that the last launch sent: without it, the launch's own tag beside
        another. ``self.sent`` holds what each launch sent."""
        self.sent: list[dict[str, Any]] = []

        def http(_port: int, _path: str, body: str) -> tuple[int, str]:
            request = json.loads(body)
            if "launchRun" in request["query"]:
                self.sent.append(request["variables"]["p"].get("executionMetadata", {}))
                return 200, answer
            value = next((tag["value"] for tag in self.sent[-1].get("tags", [])), "")
            rows = [("synthetic_tag", "none"), ("stack_groups/launch", value)] if held is None else held(value)
            run = {"__typename": "Run", **named(request["query"], run_id), "status": "SUCCESS", "startTime": 5.75, "endTime": 6.75}
            return status, json.dumps({"data": {"runOrError": {**run, "tags": [{"key": key, "value": text} for key, text in rows]}}})

        groups = self.groups("")
        groups.stack.target.http = http
        return groups

    def test_a_launch_counts_only_when_the_run_that_the_answer_names_holds_the_launch_s_own_tag_once(self) -> None:
        """An answer that names a run of something else, an earlier one that succeeded above all, is no launch: that run cannot hold this launch's value."""
        runner: Any = import_runner("stack_groups")
        key, other = "stack_groups/launch", "0" * 32
        cases: tuple[tuple[str, Callable[[str], list[tuple[str, str]]], dict[str, Any], bool], ...] = (
            ("the launch's own tag", lambda value: [(key, value)], {}, True),
            ("the launch's own tag beside others", lambda value: [("synthetic_tag", other), (key, value), ("another_tag", value)], {}, True),
            ("an earlier run with no tag", lambda _: [], {}, False),
            ("an earlier run of another launch of this runner", lambda _: [(key, other)], {}, False),
            ("the value under another key", lambda value: [("synthetic_tag", value)], {}, False),
            ("the value as a part of another", lambda value: [(key, f"{value}0")], {}, False),
            ("the tag twice", lambda value: [(key, value), (key, value)], {}, False),
            ("the tag beside another value of its key", lambda value: [(key, other), (key, value)], {}, False),
            ("an answer about another run", lambda value: [(key, value)], {"run_id": "another_run"}, False),
            ("an answer that is not whole", lambda value: [(key, value)], {"status": 500}, False),
        )
        for label, held, options, counts in cases:
            with self.subTest(label):
                groups = self.launching(self.LAUNCHED, held, **options)
                self.assertEqual("synthetic_run" if counts else "", groups.launch(runner.GROUP))
                self.assertEqual({"synthetic_run"} if counts else set(), groups.launched)

    def test_each_launch_sends_one_tag_with_a_new_random_value(self) -> None:
        runner: Any = import_runner("stack_groups")
        groups = self.launching(self.LAUNCHED)
        for _ in range(3):
            groups.launch(runner.GROUP)
        values = [launch_value({"executionMetadata": sent}) for sent in self.sent]
        self.assertEqual((3, 3), (len(values), len(set(values))))

    def about(self, run_id: str, *event_runs: str) -> Any:
        """The view of a web server whose every answer is about the run ``run_id``, and whose events are those of ``event_runs`` in turn."""

        def http(_port: int, _path: str, body: str) -> tuple[int, str]:
            query = json.loads(body)["query"]
            if "logsForRun" in query:
                events = [{**ENGINE_EVENT, **named(query, item)} for item in event_runs]
                return 200, json.dumps({"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": events}}})
            run = {
                "__typename": "Run",
                **named(query, run_id),
                "status": "SUCCESS",
                "startTime": 5.75,
                "endTime": 6.75,
                "tags": [{"key": "synthetic_tag", "value": "none"}],
            }
            return 200, json.dumps({"data": {"runOrError": run}})

        groups = self.groups("")
        groups.stack.target.http = http
        return groups

    def test_an_answer_about_another_run_than_the_asked_one_is_no_answer(self) -> None:
        for given in ("synthetic_run", "another_run", "synthetic_run_2", ""):
            own = given == "synthetic_run"
            with self.subTest(given):
                groups = self.about(given, given, given)
                self.assertEqual("SUCCESS" if own else None, groups.finished("synthetic_run"))
                self.assertEqual({"synthetic_tag": "none"} if own else {}, groups.tags("synthetic_run"))
                self.assertIs(own, bool(groups.events("synthetic_run")))
        for label, runs in (("one event of another run", ("synthetic_run", "another_run")), ("no event at all", ())):
            with self.subTest(label):
                self.assertEqual("", self.about("synthetic_run", *runs).events("synthetic_run"))

    def test_a_launch_that_the_answer_gives_an_earlier_run_is_no_launch(self) -> None:
        runner: Any = import_runner("stack_groups")
        # The run holds the tag of each launch in turn, so only its ID, which the first launch gave, refuses the second.
        groups = self.launching(self.LAUNCHED)
        self.assertEqual(["synthetic_run", ""], [groups.launch(runner.GROUP), groups.launch(runner.GROUP)])

    def test_the_events_are_the_text_of_the_answer_and_an_incomplete_event_credits_nothing(self) -> None:
        runner: Any = import_runner("stack_groups")
        wait = runner.log_event("synthetic_run", runner.WAIT_LINE)
        whole = events_answer(wait)
        self.assertEqual(whole, self.groups(whole).events("synthetic_run"))
        for label, text in (
            ("an error union", json.dumps({"data": {"logsForRun": {"__typename": "PythonError", "events": [wait]}}})),
            ("a log event with no message", events_answer(wait, {"__typename": "LogMessageEvent", "runId": "synthetic_run"})),
            ("an errors member", json.dumps({"data": json.loads(whole)["data"], "errors": []})),
            ("a page that more events follow", whole.replace('"hasMore": false', '"hasMore": true')),
        ):
            with self.subTest(label):
                self.assertNotEqual(whole, text)
                self.assertFalse(runner.same_event(self.groups(text).events("synthetic_run"), wait))
        self.assertTrue(runner.same_event(whole, wait))


@unittest.skipUnless(present("stack_groups"), ABSENT)
class ProbePodsUnderHeldNames(unittest.TestCase):
    def test_a_probe_pod_whose_name_something_else_holds_is_never_created_and_the_record_says_so(self) -> None:
        """Design M4 (lead answer Q3 c): the probe pod's name reads free before its create, by the get of that name and by the namespace's listing."""
        runner: Any = import_runner("stack_groups")
        name = f"probe-job-succeeded-{RUN_HEX}-feedcbfb"
        absent = (1, "", POD_ABSENT.format(name=name))
        for label, get, listing in (("the get shows it", (0, "{}", ""), pod_list()), ("the listing shows it", absent, pod_list(name))):
            with self.subTest(label):
                groups = bare_groups(runner, "HostGroups")
                run = run_minimal.MinimalRun(groups.record, Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_held_"))), token=RUN_HEX)
                run.start()
                groups.registry, groups.pod_entries, groups.case_steps = run.registry, {}, run_minimal.Teardown(run)
                groups.cluster_apart = lambda words, get=get, listing=listing: get if words[:2] == ["get", "pod"] else (0, listing, "")
                groups.kubectl_out = mock.Mock(return_value=(0, ""))
                self.assertFalse(runner.create_pod(groups, name, "busybox", ("true",), True))
                groups.kubectl_out.assert_not_called()
                self.assertFalse(verdicts(groups)[runner.REFUSED_CASE])
                self.assertEqual([], [entry for entry in run.registry.entries() if run.registry.owns(entry)])


@unittest.skipUnless(present("stack_groups"), ABSENT)
class ProbePodsByTheirUid(unittest.TestCase):
    def test_a_pod_that_replaced_the_runs_probe_pod_under_its_name_is_never_deleted(self) -> None:
        runner: Any = import_runner("stack_groups")
        for replaced in (False, True):
            with self.subTest(replaced=replaced):
                registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_pods_"))), "0a1b2c3d")
                kube = Kube()
                groups = bare_groups(runner, "HostGroups")
                run = run_minimal.MinimalRun(groups.record, Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_steps_"))), token=RUN_HEX)
                run.start()
                groups.registry, groups.pod_entries, groups.case_steps = registry, {}, run_minimal.Teardown(run)
                groups.cleaner = run_registry.Cleaner(registry, lambda _words: (1, ""), cluster=kube)
                name = runner.pod_name(groups, "probe-job-succeeded")
                labels = {run_registry.RUN_LABEL: registry.run}

                def create(*words: str, name: str = name, kube: Kube = kube, labels: dict[str, str] = labels, **_options: Any) -> tuple[int, str]:
                    kube.add("pod", name, UID_ONE, labels)
                    return 0, json.dumps(cluster_document(name, "airbyte", UID_ONE, labels))

                groups.kubectl_out = create
                # The free check of the probe's name (``run_registry.pod_free``): no pod holds it yet.
                groups.cluster_apart = lambda words: (1, "", POD_ABSENT.format(name=words[2])) if words[:2] == ["get", "pod"] else (0, pod_list(), "")
                self.assertTrue(runner.create_pod(groups, name, "busybox", ("true",), True))
                if replaced:
                    kube.add("pod", name, UID_TWO, labels)
                self.assertEqual([not replaced], runner.delete_pods(groups, (name,)))
                self.assertEqual(0 if replaced else 1, len(kube.deletions()))

    # The two jobs of the sync pod cases as each is submitted: the start deadline of both and the stop deadline of each.
    SYNC_JOBS: ClassVar = [("ingestion", False, {"start_deadline_seconds": 900, "stop_deadline_seconds": seconds}) for seconds in (300, 30)]
    # Every step of the case: before each pod, the earlier one is deleted and the group is stopped. Once the last pod is deleted, two reads show the workloads.
    JOB_POD_STEPS: ClassVar = [
        ("delete",),
        ("stopped", "ingestion group stopped before the sync pod of 25 seconds"),
        ("create", "replication-job-probe-short-attempt-0", PROBE_POD_IMAGE, ("sleep", "25"), True),
        SYNC_JOBS[0],
        ("delete", "replication-job-probe-short-attempt-0"),
        ("stopped", "ingestion group stopped before the sync pod of 900 seconds"),
        ("create", "replication-job-probe-long-attempt-0", PROBE_POD_IMAGE, ("sleep", "900"), True),
        SYNC_JOBS[1],
        ("delete", "replication-job-probe-short-attempt-0", "replication-job-probe-long-attempt-0"),
        ("replicas of every workload",),
        ("replicas of every workload",),
    ]

    def over_dagster(self, runner: Any, groups: Any, *runs: tuple[str, dict[str, str], str]) -> Dagster:
        """A host view whose jobs run through the runner's real ``start_job`` and ``run_job`` over a stand-in web server that answers ``runs``."""
        dagster = Dagster(runner, *runs)
        groups.case_steps, groups.stack = SimpleNamespace(journal_failed=False), dagster.stack()
        return dagster

    def after_job_pod_case(
        self,
        *runs: tuple[str, dict[str, str], str],
        stops: int = 2,
        creates: tuple[bool, bool] = (True, True),
        removed: bool = True,
        zeros: tuple[bool, bool] = (True, True),
    ) -> tuple[list[bool], list[Any]]:
        """The verdicts and every step in order of the whole ``k3s_job_pod`` over jobs that end as ``runs``: the first ``stops`` stops before a pod hold,
        ``creates`` says which of the two pods is made, ``removed`` whether the deletion of each pod holds and ``zeros`` what each of the two reads of the
        workloads shows."""
        runner: Any = import_runner("stack_groups")
        groups = bare_groups(runner, "HostGroups")
        groups.record = mock.Mock()
        steps: list[Any] = []
        made, zero = iter(creates), iter(zeros)
        held = iter([True] * stops + [False])
        dagster = self.over_dagster(runner, groups, *runs)
        dagster.order = steps

        def create(_groups: Any, *pod: Any) -> bool:
            steps.append(("create", *pod))
            return next(made)

        def stopped(_groups: Any, case: str) -> bool:
            steps.append(("stopped", case))
            return next(held)

        def delete(_groups: Any, pods: tuple[str, ...]) -> list[bool]:
            steps.append(("delete", *pods))
            return [removed] * len(pods)

        def at_zero() -> bool:
            steps.append(("replicas of every workload",))
            return next(zero)

        groups.at_zero = at_zero
        with (
            mock.patch.object(runner, "stopped_before", stopped),
            mock.patch.object(runner, "delete_pods", delete),
            mock.patch.object(runner, "pod_name", side_effect=lambda _groups, base: base),
            mock.patch.object(runner, "create_pod", create),
        ):
            runner.k3s_job_pod(groups)
        return [bool(call.args[3]) for call in groups.record.check.call_args_list], steps

    def test_every_pod_of_a_sync_that_the_job_pod_case_makes_carries_the_job_pod_label(self) -> None:
        """The group commands count a pod of a sync by its label only, so an unlabelled probe would let the stop pass without waiting for it. Each pod is made
        after the earlier one is deleted and the group is stopped, and before the job that must wait for it."""
        verdict, steps = self.after_job_pod_case(("SUCCESS", {}, ""))
        self.assertEqual([True, False], verdict)
        self.assertEqual(self.JOB_POD_STEPS, steps)
        for stops, whole, verdict in ((0, self.JOB_POD_STEPS[:2], []), (1, self.JOB_POD_STEPS[:6], [True])):
            with self.subTest(stops=stops):
                self.assertEqual((verdict, whole), self.after_job_pod_case(("SUCCESS", {}, ""), stops=stops))

    def test_the_sync_pod_that_outlives_the_stop_passes_only_on_the_row_that_the_stop_step_then_logs(self) -> None:
        """The runner expected the row of the deletion of ended pods, which a stop that waits for a running pod never logs. The row that counts here is
        the one that the real stop step logs over a stand-in cluster with such a pod."""
        resource = group_resource.GroupResourceTest()
        resource.setUp()
        run, cluster = group_resource.Run(), group_resource.cluster_that_is(0)
        cluster.job_pod(group_resource.POD, "Running")
        with resource.held(cluster, run) as held, self.assertRaises(group_resource.StopFailure):
            resource.module.stop_service_group(run, held)
        (logged,) = run.errors
        other = (results.TABLE[code].advice for code in ("group_stop_incomplete", "k3s_pods_not_deleted"))
        tags, row = {"surgical_risk/group/ingestion/left_running": "unknown"}, events_answer(log_event(logged))
        ends, outlives = ("SUCCESS", dict[str, str](), ""), ("FAILURE", tags, row)
        for label, runs, created, passes in (
            ("the row of the real stop", (ends, outlives), (True, True), [True, True]),
            *((f"another row: {text}", (ends, ("FAILURE", tags, events_answer(log_event(text)))), (True, True), [True, False]) for text in other),
            ("the row twice", (ends, ("FAILURE", tags, events_answer(*[log_event(logged)] * 2))), (True, True), [True, False]),
            ("no row", (ends, ("FAILURE", tags, events_answer())), (True, True), [True, False]),
            ("the run that the pod outlives succeeds", (ends, ("SUCCESS", tags, row)), (True, True), [True, False]),
            ("what is left is not unknown", (ends, ("FAILURE", {}, row)), (True, True), [True, False]),
            ("the first run fails", (("FAILURE", {}, ""), outlives), (True, True), [False, True]),
            ("the first pod is not made", (ends, outlives), (False, True), [False, True]),
            ("the second pod is not made", (ends, outlives), (True, False), [True, False]),
        ):
            with self.subTest(label):
                self.assertEqual((passes, self.JOB_POD_STEPS), self.after_job_pod_case(*runs, creates=created))
        for label, ends_with, steps in (
            ("the deletion of the pod does not hold, so nothing is read", {"removed": False}, self.JOB_POD_STEPS[:-2]),
            ("a workload wants a replica at the first read", {"zeros": (False, True)}, self.JOB_POD_STEPS),
            ("a workload wants a replica at the second read", {"zeros": (True, False)}, self.JOB_POD_STEPS),
        ):
            with self.subTest(label):
                self.assertEqual(([True, False], steps), self.after_job_pod_case(ends, outlives, **ends_with))


@unittest.skipUnless(present("stack_groups"), ABSENT)
class UnknownGroupOutput(unittest.TestCase):
    """The unknown group case passes only on exactly one line of fixed advice and Make's own report of the failed recipe."""

    def test_the_unknown_group_case_passes_only_on_make_s_failure_and_the_one_row_of_the_command_run_directly(self) -> None:
        runner: Any = import_runner("stack_groups")
        row = results.line(runner.UNKNOWN_GROUP_CODE)
        status = results.TABLE[runner.UNKNOWN_GROUP_CODE].status
        report = "make: *** [group-up] Error 1\n"
        for label, made, direct, passes in (
            ("make fails and the command's row is whole", (2, runner.Streams("", row + report)), (status, runner.Streams("", row)), True),
            ("make's own report alone, with no row of the command, is no refusal", (2, runner.Streams("", report)), (status, runner.Streams("", row)), False),
            (
                "make reports a missing target while the command run directly refuses",
                (2, runner.Streams("", "make: *** No rule to make target 'group-up'.  Stop.\n")),
                (status, runner.Streams("", row)),
                False,
            ),
            ("make carries another row", (2, runner.Streams("", results.line("exited_1") + report)), (status, runner.Streams("", row)), False),
            ("make exits 0", (0, runner.Streams("", row)), (status, runner.Streams("", row)), False),
            (
                "the command's row beside another line",
                (2, runner.Streams("", row + report)),
                (status, runner.Streams("", f"the limits file holds {runner.GROUP}\n{row}")),
                False,
            ),
            ("the command's row twice", (2, runner.Streams("", row + report)), (status, runner.Streams("", row * 2)), False),
            ("the command's row without its line end", (2, runner.Streams("", row + report)), (status, runner.Streams("", row[:-1])), False),
            ("another row of the command", (2, runner.Streams("", row + report)), (1, runner.Streams("", results.line("exited_1"))), False),
            ("a product beside the refusal", (2, runner.Streams("", row + report)), (status, runner.Streams("synthetic_marker\n", row)), False),
        ):
            with self.subTest(label):
                groups = bare_groups(runner)
                groups.mark = lambda _service: "absent"

                def reply(_action: str, group: str, itself: bool, made: Any = made, direct: Any = direct) -> tuple[int, Any]:
                    return (direct if itself else made) if group == "no_such_group" else (0, runner.NO_STREAMS)

                over_an_empty_engine(self, groups)
                commands = Commands(self, runner, reply)
                commands.serve(groups)
                runner.make_commands(groups)
                self.assertEqual(passes, verdicts(groups)["group-up of an unknown group"])
                self.assertEqual([("make", "up", "no_such_group", 30000), ("command", "up", "no_such_group", 30000)], commands.sent[-2:])


@unittest.skipUnless(present("stack_groups"), ABSENT)
class SocketGroupProbe(unittest.TestCase):
    """The socket probe credited a cut number, a number beside a diagnostic and a number of a Docker that pulled a missing image (delta recheck of the error
    table, N4): the one-off runs only from the image on this computer (``--pull never``; a missing one is a refusal), and its reply is exit 0, exactly one
    whole numeric line and nothing on standard error."""

    def probe(self, code: int, out: str, err: str) -> tuple[str | None, list[str]]:
        runner: Any = import_runner("stack_groups")
        groups = bare_groups(runner)
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_socket_")))
        groups.registry = run_registry.Registry(folder, RUN_HEX)
        groups.reader = Engine().apart
        groups.project = f"synthetic-{RUN_HEX}"
        sent: list[str] = []

        def launch(program: str, words: list[str], **_options: Any) -> Any:
            sent.extend([program, *words])
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)

        with mock.patch.object(runner, "run_command", side_effect=launch):
            answer = runner.socket_group(groups)
        self.assertEqual({"the socket's group": answer is not None}, verdicts(groups))
        return answer, sent

    def test_the_one_off_never_pulls_its_image(self) -> None:
        _, sent = self.probe(0, "993\n", "")
        self.assertEqual(["docker", "--host", run_registry.CONTEXT.endpoint(), "run"], sent[:4])
        image = sent.index("alpine:3.20")
        self.assertIn(["--pull", "never"], [sent[index : index + 2] for index in range(4, image)])
        self.assertEqual(1, sum(isinstance(word, str) and word.startswith("--pull") for word in sent))

    def test_only_exit_0_one_whole_number_and_an_empty_standard_error_pass(self) -> None:
        self.assertEqual("993", self.probe(0, "993\n", "")[0])
        for label, reply in (
            ("a cut number", (0, "993", "")),
            ("a number beside a diagnostic", (0, "993\n", "synthetic Docker diagnostic\n")),
            ("a pull beside the number", (0, "993\n", "Unable to find image 'alpine:3.20' locally\n")),
            ("the image is missing", (125, "", "Unable to find image 'alpine:3.20' locally\n")),
            ("two numbers", (0, "993\n994\n", "")),
            ("a number with a blank line", (0, "993\n\n", "")),
            ("a number with spaces", (0, " 993\n", "")),
            ("a number that is not ASCII", (0, "\u0669\u0669\u0663\n", "")),
            ("no number", (0, "\n", "")),
            ("a failed one-off", (1, "993\n", "")),
        ):
            with self.subTest(label):
                self.assertIsNone(self.probe(*reply)[0])


@unittest.skipUnless(present("stack_groups"), ABSENT)
class WholeReplies(unittest.TestCase):
    """Lead rule E5: a wait passes only on exactly its one fixed line and exactly its one kept decision line, kept in the run's own folder; a job's step
    passes only on the fixed line of a real health check."""

    # The identity (device and inode number) of the folder that the host's create makes in these cases.
    IDENTITY = "64:1001"

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")
        scratch = tempfile.TemporaryDirectory(prefix="groups_whole_")
        self.addCleanup(scratch.cleanup)
        self.scratch = Path(scratch.name)
        # The run made and journaled its scratch folder, so a decision that its own command kept there is the run's to remove (``data_cache.remove_own``).
        data_cache.journal_folder(self.scratch)

    def local_groups(
        self,
        output: str,
        kept: str | None,
        *,
        before: str = f"{SERVICE_ID} exited 1",
        waited: str = f"{SERVICE_ID} exited 1",
        up: str = "groups_up_started",
        fits: str = f"{SERVICE_ID} running 2",
    ) -> Any:
        """The local stack of ``admission_from_make``: ``before`` is the mark of the group's service before the case, the start with too little memory says
        ``output`` and keeps ``kept``, ``waited`` is the mark of the group's service after it, and the start that fits ends with the row ``up`` and leaves the
        mark ``fits``."""
        groups = bare_groups(self.runner)
        groups.compose = self.scratch / "compose"

        marks = iter((before, waited, fits))

        def mark(service: str) -> str:
            self.commands.order.append(("mark of", service))
            return next(marks)

        def reply(action: str, _group: str, direct: bool) -> tuple[int, Any]:
            if not direct:
                return 0, self.runner.Streams("", results.line(up if action == "up" else "groups_down_stopped"))
            if kept is not None:
                groups.local.mkdir(parents=True, exist_ok=True)
                (groups.local / self.runner.WAIT_FILE).write_text(kept)
            return 75, self.runner.Streams("", output)

        groups.mark = mark
        over_an_empty_engine(self, groups)
        self.commands = Commands(self, self.runner, reply)
        self.commands.serve(groups)
        return groups

    def assert_wait_steps(self) -> None:
        """Every step of ``admission_from_make`` in order: the start with too little memory between the two reads of the service's container that judge it, the
        start that fits, the read of the container that runs since then, and its stop."""
        mark = ("mark of", "probe_worker")
        fits, stop = (("make", action, "probe_group", 30000) for action in ("up", "down"))
        self.assertEqual([mark, ("command", "up", "probe_group", 4100), mark, fits, mark, stop], self.commands.order)

    def test_the_wait_from_make_passes_only_on_its_whole_line_and_its_whole_kept_decision(self) -> None:
        line, decision = results.line(self.runner.WAIT_CODE), f"{self.runner.WAIT_CODE}\n"
        for label, output, kept, passes in (
            ("the whole line and decision", line, decision, True),
            ("an indented extra output line", line + "  Traceback (most recent call last):\n", decision, False),
            ("the line twice", line * 2, decision, False),
            ("no output", "", decision, False),
            ("an extra kept line", line, decision + "  a diagnostic\n", False),
            ("another kept code", line, "groups_waits_slot\n", False),
            ("the kept code without its line end", line, decision.rstrip("\n"), False),
            ("no kept decision", line, None, False),
        ):
            with self.subTest(label):
                groups = self.local_groups(output, kept)
                self.runner.admission_from_make(groups)
                self.assertEqual({"group that does not fit, from make": passes, "group that fits, from make": True}, verdicts(groups))
                self.assert_wait_steps()

    def test_the_cases_from_make_need_a_new_decision_a_stopped_service_and_a_start_that_started(self) -> None:
        line, decision = results.line(self.runner.WAIT_CODE), f"{self.runner.WAIT_CODE}\n"
        local = self.scratch / "operator_local"
        local.mkdir()
        cases: tuple[tuple[str, str | None, dict[str, str], bool, bool], ...] = (
            ("the decision is of an earlier run", None, {}, False, True),
            ("the service runs after the wait", decision, {"waited": f"{SERVICE_ID} running 2", "fits": f"{SERVICE_ID} running 3"}, False, True),
            ("the service was started and stopped", decision, {"waited": f"{SERVICE_ID} exited 2", "fits": f"{SERVICE_ID} running 3"}, False, True),
            ("the service is another container", decision, {"waited": f"{'b' * 64} exited 1"}, False, True),
            ("the service ran before and was started again", decision, dict.fromkeys(("before", "waited"), f"{SERVICE_ID} running 1"), False, False),
            ("the start that fits left the service stopped", decision, {"fits": f"{SERVICE_ID} exited 1"}, True, False),
            ("the start that fits had nothing to start", decision, {"up": "groups_up_nothing_to_start"}, True, False),
        )
        for label, kept, changed, waits, fits in cases:
            with self.subTest(label):
                (local / "admission_wait.txt").write_text(decision)
                groups = self.local_groups(line, kept, **changed)
                self.runner.admission_from_make(groups)
                self.assertEqual({"group that does not fit, from make": waits, "group that fits, from make": fits}, verdicts(groups))
                self.assert_wait_steps()

    def test_the_wait_from_make_keeps_its_decision_in_the_run_s_own_folder_and_never_in_runs_local(self) -> None:
        groups = self.local_groups(results.line(self.runner.WAIT_CODE), f"{self.runner.WAIT_CODE}\n")
        self.runner.admission_from_make(groups)
        self.assert_wait_steps()
        self.assertEqual(self.scratch / "operator_local", groups.local)

    def test_a_step_passes_only_on_the_fixed_line_of_its_health_check(self) -> None:
        healthy = self.runner.GROUP_HEALTHY_LINE
        stuck = self.runner.NOT_HEALTHY_LINE
        worker = self.runner.WORKER
        start = {"__typename": "ExecutionStepStartEvent", "runId": EVENT_RUN, "message": "Started execution of step"}
        for label, events, passes in (
            ("the fixed line", events_answer(start, log_event(healthy)), True),
            ("the fixed line after a word", events_answer(start, log_event(f"earlier: {healthy}")), False),
            ("the fixed line re-indented", events_answer(log_event(f"  {healthy}")), False),
            ("the fixed line in an event of another type", events_answer({**ENGINE_EVENT, "message": healthy}), False),
            ("the fixed line with an extra field", events_answer({**log_event(healthy), "error": None}), False),
            ("the old service state", events_answer(log_event(f"{worker}: state running, health healthy")), False),
            ("not an answer", f"{healthy}\n", False),
        ):
            with self.subTest(label):
                groups = self.after_job_cases({1: {"events": events}})
                self.assertEqual({**JOB_VERDICTS, "job that needs a group": passes}, verdicts(groups))
        for label, events, passes in (
            ("the fixed code", events_answer(log_event(stuck)), True),
            ("the fixed code and the probe's secret", events_answer(log_event(stuck), log_event(PROBE_VALUE)), False),
            ("the fixed code inside another message", events_answer(log_event(f"{stuck}; {self.runner.STUCK}")), False),
            ("the old state text", events_answer(log_event(f"{self.runner.STUCK}: state running, health starting")), False),
        ):
            with self.subTest(label):
                groups = self.after_job_cases({3: {"events": events}})
                self.assertEqual({**JOB_VERDICTS, "service that never becomes healthy": passes}, verdicts(groups))

    def test_the_events_hold_no_secret_only_in_a_whole_answer(self) -> None:
        stuck = events_answer(log_event(self.runner.NOT_HEALTHY_LINE))
        for label, events, holds in (("a whole answer", stuck, True), ("an empty text", "", False), ("a cut answer", stuck[:-1], False)):
            with self.subTest(label):
                (found,) = [
                    item for item in self.after_job_cases({3: {"events": events}}).record.observations if item.case == "service that never becomes healthy"
                ]
                self.assertIs(holds, found.values["flags"]["the events hold no secret"])

    def test_the_events_of_a_job_that_does_not_fit_hold_no_figure_only_in_a_whole_answer(self) -> None:
        whole = events_answer(ENGINE_EVENT, log_event(self.runner.WAIT_LINE))
        for label, events, waited, hidden in (
            ("a whole answer", whole, True, True),
            ("a figure in a whole answer", events_answer(log_event(self.runner.WAIT_LINE), log_event(self.runner.FIGURES)), True, False),
            ("a cut answer", whole[:-1], False, False),
            ("an empty text", "", False, False),
        ):
            with self.subTest(label):
                folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="groups_figures_"))).resolve()
                (folder / "host.env").write_text("SYNTHETIC=1\n")
                groups = bare_groups(self.runner)
                groups.compose, groups.stack = folder, SimpleNamespace(wait_for=lambda _seconds, probe: True)
                tags = {f"{self.runner.TAG_PREFIX}/{self.runner.GROUP}/left_running": "none"}
                groups.job = lambda *_, events=events, tags=tags, **__: ("synthetic_run", "FAILURE", tags, events)
                groups.mark = lambda _: "id exited start"
                with (
                    mock.patch.object(self.runner, "recreate_code_location", lambda _: 0),
                    mock.patch.object(self.runner.data_cache, "write_text", lambda path, text: path.write_text(text)),
                ):
                    self.runner.admission_in_job(groups)
                found: Any = groups.record.observations[-1]
                flags = found.values["flags"]
                self.assertEqual((waited, hidden), (flags["the job failed with the fixed advice of a wait"], flags["the events hold no figure"]))
                self.assertIs(waited and hidden, found.passed)

    def after_job_cases(
        self,
        jobs: dict[int, dict[str, Any]] | None = None,
        *,
        reads: dict[tuple[int, str], list[str]] | None = None,
        always_on: dict[int, str] | None = None,
        up: str = "groups_up_started",
        stops_shared: bool = True,
        made_shared: bool = True,
        earlier: tuple[int, ...] = (),
    ) -> Any:
        """The stack after the whole ``job_cases``, in which everything holds but what a case changes: ``jobs`` replaces parts of the answer of a job by its
        number, ``reads`` the reads of a container (``CONTAINER_READS``) and ``always_on`` the mark of the always-on containers by the number of jobs before the
        read, ``up`` the row of the group-up, ``stops_shared`` the answer of the stop of the shared service, ``made_shared`` whether the registry holds that
        service's container and ``earlier`` the numbers of the launches whose answer names a run that something else launched before.
        A read that the case does not make at its place is an error, and every step of the case is compared whole and in order."""
        group, stuck = "surgical_risk/group/probe_group", "surgical_risk/group/probe_stuck"
        stopped = {f"{group}/stopped": "probe_worker", f"{group}/left_running": "none"}
        answers: list[dict[str, Any]] = [
            {"status": "SUCCESS", "tags": stopped, "events": events_answer(log_event(PINNED["GROUP_HEALTHY_LINE"]))},
            {"status": "FAILURE", "tags": stopped, "events": events_answer(log_event("group_probe was asked to fail"))},
            {"status": "FAILURE", "tags": {f"{stuck}/left_running": "none"}, "events": events_answer(log_event(PINNED["NOT_HEALTHY_LINE"]))},
            {"status": "SUCCESS", "tags": {f"{group}/stopped": "none"}, "events": events_answer()},
            {"status": "SUCCESS", "tags": {f"{group}/stopped": "probe_worker", f"{group}/left_running": "probe_shared"}, "events": events_answer()},
        ]
        for number, changed in (jobs or {}).items():
            answers[number - 1].update(changed)
        read = {place: iter(found) for place, found in {**CONTAINER_READS, **(reads or {})}.items()}
        order: list[Any] = []
        groups = bare_groups(self.runner)
        groups.probe_secret = PROBE_VALUE
        over_an_empty_engine(self, groups)
        # Another container of the run comes first, so the case must find the shared service by its name.
        groups.registry.add("container", f"{PROJECT}-probe_other-1", f"{run_registry.COMPOSE_LABEL}={PROJECT}")
        shared = groups.registry.add("container", f"{PROJECT}-probe_shared-1", f"{run_registry.COMPOSE_LABEL}={PROJECT}")
        if not made_shared:
            entries = groups.registry.entries
            # The case looks for it among the containers; a job registers its names over every Docker kind, where one name is one entry.
            groups.registry.entries = lambda *kinds: [entry for entry in entries(*kinds) if kinds != ("container",) or entry.name != shared.name]
        dagster = Dagster(self.runner, *((answer["status"], answer["tags"], answer["events"]) for answer in answers), earlier=earlier)
        commands = Commands(self, self.runner, lambda action, _group, _direct: (0, self.runner.Streams("", results.line(up) if action == "up" else "")))
        commands.serve(groups)
        commands.order = dagster.order = order
        groups.stack = dagster.stack()
        register = groups.register

        def registered(services: Any) -> Any:
            order.append(("names of", *services))
            return register(services)

        def stop(entry: Any) -> bool:
            order.append(("stop", entry))
            return stops_shared

        def marks_of(services: tuple[str, ...]) -> dict[str, str]:
            order.append(("marks of", *services))
            if services == ("probe_worker",):
                return {service: container(service) for service in services}
            return {service: (always_on or {}).get(len(dagster.launched), f"{SERVICE_ID} running 2026-12-22T00:00:00Z") for service in services}

        def container(service: str) -> str:
            found = next(read[len(dagster.launched), service])
            return found if found == "absent" or len(found.split()) == 3 else f"{SERVICE_ID} {found}"

        def mark_of(service: str) -> str:
            order.append(("mark of", service))
            return container(service)

        groups.register, groups.cleaner, groups.marks, groups.mark = registered, SimpleNamespace(stop=stop), marks_of, mark_of
        self.runner.job_cases(groups)
        self.assertEqual([], [place for place, more in read.items() if next(more, None) is not None], "a read that the case did not make")
        supporting = ("marks of", "postgres", "dagster_code_location", "dagster_daemon", "dagster_webserver")
        names, worker, stuck_mark = ("names of", "probe_worker"), ("marks of", "probe_worker"), ("mark of", "probe_stuck")
        plain, state, shared_state = ("probe_group", False, dict[str, Any]()), ("mark of", "probe_worker"), ("mark of", "probe_shared")
        whole = [
            *(supporting, state, names, plain, state, supporting),
            *(names, ("probe_group", True, {}), state),
            *(stuck_mark, ("names of", "probe_stuck"), ("probe_stuck", False, {"start_deadline_seconds": 25}), stuck_mark),
            *(names, ("make", "up", "probe_group", 30000), worker, names, plain, worker),
            *(("make", "down", "probe_group", 30000), shared_state, *([("stop", shared)] if made_shared else []), shared_state, state),
            *(names, plain, shared_state, state),
        ]
        self.assertEqual(whole, order)
        return groups

    def test_each_verdict_of_the_job_cases_needs_each_of_its_conditions(self) -> None:
        """With every answer right, every case passes. Then one answer at a time is wrong, and exactly the case that reads it fails."""
        self.assertEqual(JOB_VERDICTS, verdicts(self.after_job_cases()))
        group, stuck = "surgical_risk/group/probe_group", "surgical_risk/group/probe_stuck"
        needs, fails, never, before, left = JOB_VERDICTS
        worker, shared, none = "probe_worker", "probe_shared", events_answer()

        def tags(stopped: str, running: str) -> dict[str, Any]:
            return {"tags": {f"{group}/stopped": stopped, f"{group}/left_running": running}}

        planted, held = log_event("group_probe was asked to fail"), log_event(PROBE_VALUE)
        # The mark after the first and the second job is also the mark before the next start of the service: one that still runs then fails that case too.
        both: tuple[tuple[str, tuple[str, str], dict[str, Any]], ...] = (
            ("the service still runs", (needs, fails), {"reads": {(1, worker): ["running 1"]}}),
            ("the service still runs after the planted failure", (fails, before), {"reads": {(2, worker): ["running 2"]}}),
        )
        for label, pair, changed in both:
            with self.subTest(label):
                self.assertEqual({**JOB_VERDICTS, **dict.fromkeys(pair, False)}, verdicts(self.after_job_cases(**changed)))
        faults: tuple[tuple[str, str, dict[str, Any]], ...] = (
            *((f"the answer to launch {number} names an earlier run", case, {"earlier": (number,)}) for number, case in enumerate(JOB_VERDICTS, start=1)),
            ("the service ran before the launch and was started again", needs, {"reads": {(0, worker): ["running 0"]}}),
            ("the stuck service ran before the launch and was started again", never, {"reads": {(2, "probe_stuck"): ["running 2"]}}),
            ("the group's service ran before the launch with the shared one", left, {"reads": {(4, worker): ["running 4", "running 4"]}}),
            ("the run failed", needs, {"jobs": {1: {"status": "FAILURE"}}}),
            ("the service did not start since the launch", needs, {"reads": {(1, worker): ["exited 0"]}}),
            ("the tags name no stopped service", needs, {"jobs": {1: tags("none", "none")}}),
            ("the tags name a service left running", needs, {"jobs": {1: tags(worker, shared)}}),
            ("an always-on container is another one", needs, {"always_on": {1: f"{'b' * 64} running 2026-12-22T00:00:01Z"}}),
            ("the run with the planted failure succeeded", fails, {"jobs": {2: {"status": "SUCCESS"}}}),
            ("the planted error is not in the events", fails, {"jobs": {2: {"events": none}}}),
            ("the planted error is there twice", fails, {"jobs": {2: {"events": events_answer(planted, planted)}}}),
            ("the service did not start since the launch that fails", fails, {"reads": {(2, worker): ["exited 1"]}}),
            ("the tags name no stopped service after the planted failure", fails, {"jobs": {2: tags("none", "none")}}),
            ("the tags name a service left running after the planted failure", fails, {"jobs": {2: tags(worker, shared)}}),
            ("the run with the stuck service succeeded", never, {"jobs": {3: {"status": "SUCCESS"}}}),
            ("the stuck service still runs", never, {"reads": {(3, "probe_stuck"): ["running 3"]}}),
            ("the stuck service never started", never, {"reads": {(3, "probe_stuck"): ["absent"]}}),
            ("the stuck service did not start since the launch", never, {"reads": {(2, "probe_stuck"): ["exited 3"]}}),
            ("what the stuck run left running is unknown", never, {"jobs": {3: {"tags": {f"{stuck}/left_running": "unknown"}}}}),
            ("the group was up already", before, {"up": "groups_up_nothing_to_start"}),
            ("the run beside the running group failed", before, {"jobs": {4: {"status": "FAILURE"}}}),
            ("the group-up did not start the service", before, {"reads": {(3, worker): ["exited 2"], (4, worker): ["exited 2", "exited 2"]}}),
            ("the service that ran before is another container", before, {"reads": {(4, worker): [f"{'b' * 64} running 4", "exited 4"]}}),
            ("the service that ran before was started again", before, {"reads": {(4, worker): ["running 5", "exited 4"]}}),
            ("the service that ran before was stopped", before, {"reads": {(4, worker): ["exited 4", "exited 4"]}}),
            ("the tags name the service that ran before as stopped", before, {"jobs": {4: tags(worker, "none")}}),
            ("the shared service was not stopped before the job", left, {"stops_shared": False}),
            ("the registry holds no container of the shared service", left, {"made_shared": False}),
            ("the shared service still runs before the job", left, {"reads": {(4, shared): ["running 0", "running 0"]}}),
            ("the shared service did not run before its stop", left, {"reads": {(4, shared): ["exited 0", "exited 0"]}}),
            ("another container than the shared one is stopped", left, {"reads": {(4, shared): ["running 0", f"{'b' * 64} exited 0"]}}),
            ("the run that starts the shared service failed", left, {"jobs": {5: {"status": "FAILURE"}}}),
            ("the shared service does not run after the job", left, {"reads": {(5, shared): ["exited 5"]}}),
            ("the shared service did not start since the launch", left, {"reads": {(5, shared): ["running 0"]}}),
            ("the group's service still runs after the job", left, {"reads": {(5, worker): ["running 5"]}}),
            ("the group's service did not start since the launch", left, {"reads": {(5, worker): ["exited 4"]}}),
            ("the tags name nothing left running", left, {"jobs": {5: tags(worker, "none")}}),
            ("the tags do not name the group's service", left, {"jobs": {5: tags("none", shared)}}),
        )
        for label, case, changed in faults:
            with self.subTest(label):
                self.assertEqual({**JOB_VERDICTS, case: False}, verdicts(self.after_job_cases(**changed)))
        events = events_answer(log_event(PINNED["NOT_HEALTHY_LINE"]), held)
        self.assertEqual({**JOB_VERDICTS, never: False}, verdicts(self.after_job_cases({3: {"events": events}})))

    def host_groups(self, output: str, kept: str, answers: dict[str, tuple[int, str, str]] | None = None) -> tuple[Any, list[tuple[str, ...]]]:
        """A host stack whose code-location container answers each command as a working one does. The three folder scripts are named ``make`` (it answers the
        folder's identity), ``held`` and ``remove`` (it removes only the identity that it is given); ``answers`` replaces the answer of a command by that name
        or by its first word."""
        groups = bare_groups(self.runner, "HostGroups")
        groups.registry = Registry()
        groups.case_steps = SimpleNamespace(journal_failed=False)
        groups.at_zero = lambda: True
        calls: list[tuple[str, ...]] = []
        there: set[str] = set()
        compose = ["docker", "compose", "--project-name", "synthetic"]
        self.host_starts: list[tuple[tuple[str, ...], dict[str, str], float]] = []
        scripts = self.runner.ingestion_host
        named = {scripts.MAKE_FOLDER_SCRIPT: "make", scripts.HELD_FOLDER_SCRIPT: "held", scripts.REMOVE_TREE_SCRIPT: "remove"}

        def remote(words: list[str], *, timeout: float) -> tuple[int, str, str]:
            """The host's shell: the real ``in_container`` sends each command here, with its settings in front of the service."""
            place = words.index(self.runner.CODE_SERVICE)
            if words[: len(compose) + 2] != [*compose, "exec", "-T"] or set(words[len(compose) + 2 : place : 2]) - {"-e"}:
                raise AssertionError(f"the command does not run in the code location of the stack: {words}")
            settings = dict(word.split("=", 1) for word in words[len(compose) + 3 : place : 2])
            arguments = tuple(words[place + 1 :])
            if arguments[:2] == ("python", "-c"):
                arguments = (named[arguments[2]], *arguments[3:])
            calls.append((*arguments, f"local={settings.get('OPERATOR_LOCAL_FOLDER')}"))
            if "up" in arguments:
                self.host_starts.append((arguments, settings, timeout))
            groups.registry.events.append(("command", arguments[0]))
            if answers and arguments[0] in answers:
                code, *text = answers[arguments[0]]
                return code, text[0], text[1]
            if arguments[0] == "make":
                there.add(arguments[1])
                return 0, self.IDENTITY, ""
            if arguments[0] == "remove":
                if arguments[2] != self.IDENTITY:
                    return 1, "", ""
                there.discard(arguments[1])
                return 0, "", ""
            if arguments[0] == "held":
                return 0, "folder" if arguments[1] in there else "absent", ""
            if arguments[:1] == ("cat",):
                if arguments != ("cat", "--", f"/opt/dagster/instance/groups_wait_{RUN_HEX}/admission_wait.txt"):
                    raise AssertionError(f"the decision is not read from the run's own folder: {arguments}")
                return 0, kept, ""
            if "up" in arguments:
                return 75, "", output
            return 0, "", ""

        groups.stack = SimpleNamespace(compose=compose, target=SimpleNamespace(streams=remote))
        return groups, calls

    def test_the_host_wait_folder_is_registered_before_it_is_made_and_removed_only_when_made_and_proved_gone(self) -> None:
        line, decision = results.line(self.runner.WAIT_CODE), f"{self.runner.WAIT_CODE}\n"
        folder = f"/opt/dagster/instance/groups_wait_{RUN_HEX}"
        groups, calls = self.host_groups(line, decision)
        self.runner.ingestion_wait(groups)
        self.assertTrue(verdicts(groups)["ingestion group that does not fit"])
        self.assertEqual([("add", "hostfolder", folder), ("command", "make"), ("created", folder)], groups.registry.events[:3])
        self.assertEqual(("make", folder, "local=None"), calls[0])
        self.assertIn(("remove", folder, self.IDENTITY, "local=None"), calls)
        self.assertEqual(("held", folder, "local=None"), calls[-1])
        for label, answers, removed in (
            ("a folder that was there before the run", {"make": (1, "", "")}, False),
            ("a create whose identity could not be read", {"make": (2, "", "")}, False),
            ("a create that failed after its identity", {"make": (1, self.IDENTITY, "")}, False),
            ("a create that answered no identity", {"make": (0, "", "")}, False),
            ("a create that answered more than its identity", {"make": (0, f"{self.IDENTITY}\n", "")}, False),
            ("a create that answered beside its identity", {"make": (0, self.IDENTITY, "a diagnostic\n")}, False),
            ("a lost create", {"make": (255, "", "")}, False),
            ("a removal that failed", {"remove": (1, "", "")}, True),
            ("a removal that answered beside its status", {"remove": (0, "", "a diagnostic\n")}, True),
            ("a read that shows the folder still there", {"held": (0, "folder", "")}, True),
            ("a read that is not clean", {"held": (0, "absent", "a diagnostic\n")}, True),
            ("a read of another word", {"held": (0, "absent\n", "")}, True),
            ("a read that failed", {"held": (1, "", "")}, True),
        ):
            with self.subTest(label):
                groups, calls = self.host_groups(line, decision, answers)
                self.runner.ingestion_wait(groups)
                self.assertFalse(verdicts(groups)["ingestion group that does not fit"])
                asked_to_remove = [call for call in calls if call[0] == "remove"]
                self.assertEqual(removed, bool(asked_to_remove))
                if not removed:
                    self.assertEqual([], [call for call in calls if call[0] != "make"])
                    # The registry holds the end of the create by its exit alone, with the exit of a lost connection beside it, and never the folder as made.
                    self.assertEqual([("add", "hostfolder", folder), ("command", "make"), ("ended", folder, answers["make"][0], 255)], groups.registry.events)
        # After a failed journal of the removals nothing is registered, made or started.
        groups, calls = self.host_groups(line, decision)
        groups.case_steps.journal_failed = True
        self.runner.ingestion_wait(groups)
        self.assertFalse(verdicts(groups)["ingestion group that does not fit"])
        self.assertEqual(([], []), (calls, groups.registry.events))
        # The removal asks the registry: a folder that it does not hold as made by this run, or whose answer is unknown, is never removed.
        for label, owned in (("a folder that the registry does not hold as the run's", False), ("a registry that cannot answer", None)):
            with self.subTest(label):
                groups, calls = self.host_groups(line, decision)
                groups.registry.owns = lambda _entry, owned=owned: owned
                self.runner.ingestion_wait(groups)
                self.assertFalse(verdicts(groups)["ingestion group that does not fit"])
                self.assertEqual([], [call for call in calls if call[0] == "remove"])

    def test_the_one_cleanup_removes_the_host_wait_folder_only_by_the_identity_that_its_create_read(self) -> None:
        """The shared cleaner asks this runner's adapter for the removal with the identity that the registry holds: the create's own identity removes the
        folder, and a registry that holds another one leaves the folder there."""
        for label, identity, removed in (("the identity of the create", self.IDENTITY, True), ("another identity", "64:1002", False)):
            with self.subTest(label):
                groups, calls = self.host_groups("", "")
                registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="group_wait_"))), RUN_HEX)
                folder = f"/opt/dagster/instance/groups_wait_{RUN_HEX}"
                entry = registry.add(run_registry.HOST_FOLDER, folder)
                groups.in_container("python", "-c", self.runner.ingestion_host.MAKE_FOLDER_SCRIPT, folder)
                registry.created(entry, identity=identity)
                cleaner = run_registry.Cleaner(registry, Engine(), host_folders=self.runner.ContainerFolders(lambda groups=groups: groups))
                self.assertEqual(removed, cleaner.delete_host_folder(entry))
                self.assertIn(("remove", folder, identity, "local=None"), calls)
                self.assertEqual(not removed, self.runner.wait_folder_held(groups, folder))

    def test_the_host_wait_passes_only_on_its_whole_line_and_its_whole_kept_code(self) -> None:
        line, decision = results.line(self.runner.WAIT_CODE), f"{self.runner.WAIT_CODE}\n"
        for label, output, kept, code, zero, passes in (
            ("the whole line and decision", line, decision, 0, True, True),
            ("an extra output line", line + "  a diagnostic\n", decision, 0, True, False),
            ("the line twice", line + line, decision, 0, True, False),
            ("an extra kept line", line, decision + "  a diagnostic\n", 0, True, False),
            ("another kept code", line, "groups_waits_slot\n", 0, True, False),
            ("no kept code", line, "", 0, True, False),
            ("the decision of a read that failed", line, decision, 1, True, False),
            ("a workload that still wants a replica", line, decision, 0, False, False),
        ):
            with self.subTest(label):
                groups, calls = self.host_groups(output, kept, {"cat": (code, kept, "")})

                def at_zero(calls: list[tuple[str, ...]] = calls, zero: bool = zero) -> bool:
                    calls.append(("replicas of every workload",))
                    return zero

                groups.at_zero = at_zero
                self.runner.ingestion_wait(groups)
                self.assertEqual(passes, verdicts(groups)["ingestion group that does not fit"])
                folder = f"/opt/dagster/instance/groups_wait_{RUN_HEX}"
                settings = {"STACK_TEST_AVAILABLE_MIB": "4100", "OPERATOR_LOCAL_FOLDER": folder}
                start = ("python", "-m", "scripts.stack.groups", "up", "ingestion", "--runner")
                self.assertEqual([(start, settings, 420)], self.host_starts)
                whole = [
                    ("make", folder, "local=None"),
                    (*start, f"local={folder}"),
                    ("cat", "--", f"{folder}/admission_wait.txt", "local=None"),
                    ("remove", folder, self.IDENTITY, "local=None"),
                    ("held", folder, "local=None"),
                    ("replicas of every workload",),
                ]
                self.assertEqual(whole, calls)


@unittest.skipUnless(present("stack_groups"), ABSENT)
class HealthyRepeatStart(unittest.TestCase):
    """A repeat start of a group whose workloads all run ends with the nothing-to-start row, whatever one-off reservations the admission counted, and
    the host runner credits that whole reply (review round 6)."""

    def test_a_repeat_start_with_one_off_reservations_ends_with_the_nothing_to_start_row_and_the_runner_credits_it(self) -> None:
        runner: Any = import_runner("stack_groups")
        limits = runner.load_limits()
        running = {
            name: groups_module.ServiceState(name, "running", "healthy", 0, False, 0) for name, entry in limits.services.items() if entry.group == "supporting"
        }
        k3s = mock.Mock()
        k3s.running.side_effect = lambda names: frozenset(names) & set(SCALED)
        settings = groups_module.Settings(compose_directory=ROOT / "compose", project="synthetic", available_mib=50_000, k3s=k3s)
        # Every scalable workload runs; the one-off job pods are absent, so the admission still counts their reservations.
        with (
            mock.patch.object(groups_module, "settings_from_environment", return_value=settings),
            mock.patch.object(groups_module, "read_states", return_value=running),
            contextlib.redirect_stdout(io.StringIO()) as out,
            contextlib.redirect_stderr(io.StringIO()) as err,
        ):
            code = groups_module.main(["up", "ingestion"])
        reply = runner.Streams(out.getvalue(), err.getvalue())
        self.assertTrue(runner.host_up_reply(reply, code, scaled=False), "the runner did not credit a healthy repeat start")
        self.assertEqual((0, results.line("groups_up_nothing_to_start")), (code, err.getvalue()))


if __name__ == "__main__":
    unittest.main()

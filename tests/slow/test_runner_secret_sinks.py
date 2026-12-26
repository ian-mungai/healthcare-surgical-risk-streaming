"""The secret sink runner removes only what its own run registry proves, saves a minimal record and passes no check on a read that failed.

The runner stays untracked, so each test skips when it is not on this machine. No Docker, Ansible, SSH or AWS runs here: the Docker engine is the stand-in of
``tests.fast.test_run_registry``.

Failure modes listed before the code:

1. A local run removes a container, volume or network by a listing of a label and not by the exact names that its own registry holds, or it makes a
   resource that no registry line named before.
2. A deploy that failed after its ``up`` made the project's resources leaves them (design M4: each name was read free right before the deploy, so what
   stands under it is the run's, and the one cleanup removes it by its exact name).
3. A name of the run is there before its setup, or a read of it shows a diagnostic beside an empty listing, and the run deploys all the same.
12. The read-back takes a diagnostic beside an empty listing (standard error that the run's one runner keeps apart) as a clean answer.
4. The saved record holds a value that a command or a service replied.
5. The bind case passes while no address of this computer could be read, so no other address was probed.
6. A workload's credential file is read as something else than its credentials, the run writes over it all the same, and the renewal case passes.
7. A workload that the host lists and the grants file does not name has its permitted call left out with no failed check, or a listed name of another form
   reaches a command.
8. A one-off container that the run starts on the host holds no name and label of the run, is not registered before it is started, or is taken as made or as
   gone after a call that gave no answer of its own.
9. An inherited Compose setting chooses the project of a command of the run.
10. A container listing that failed, or that names two containers for one service, answers which container a service's check reads.
13. The services mount the role's own secret files, which belong to the runner's user: on Linux no service can read them. Or a copy is given to its owner
    only after the first start, a deploy mounts another folder than the given one, or the search stops at a given copy that the runner cannot read.
14. The rotated password is written into a file that the container no longer mounts, so the case proves nothing; or the server keeps the rotated password.
15. The deploy asks for Grafana's password file while OpenBao, which keeps that password, is not started yet.
11. A secret that the search needs, the project key or a secret file of the host, is read as nothing with exit 0, and the search passes without it.
"""

from __future__ import annotations

import base64
import contextlib
import io
import json
import re
import tempfile
import time
import unittest
from collections.abc import Iterable
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock
from urllib.parse import quote

from scripts.process import run_command as launch
from scripts.project_config import ROOT
from tests.e2e import commit_guards, run_record
from tests.fast import (
    data_cache,
    inherited_workloads,
    local_secrets,
    proven_gate,
    run_minimal,
    run_registry,
    run_settings,
    test_workload_storage,
    workload_storage,
)
from tests.fast.runner_import import ABSENT, import_runner, present
from tests.fast.secret_inputs import NOT_SECRET
from tests.fast.temporary_folders import private_tempdir
from tests.fast.test_aistor_workload_grants import file_access
from tests.fast.test_postgres_accounts import accounts
from tests.fast.test_run_registry import Engine
from tests.fast.test_runner_secret_sinks_fixes import RENEWED, credentials
from tests.fast.test_workload_storage import aistor_answer, lets_through
from tests.fast.tool_reply import DeadlineStatus
from tests.slow.test_run_settings import owner_differences

RUN_HEX = "0a1b2c3d"
OTHER_PROJECT = "p2-sinks-ffffffff"
OTHER_LABEL = f"com.docker.compose.project={OTHER_PROJECT}"
FOREIGN = (("container", f"{OTHER_PROJECT}-postgres-1"), ("volume", f"{OTHER_PROJECT}_postgres_data"), ("network", f"{OTHER_PROJECT}_default"))
SERVICES = ("postgres", "openbao", "grafana", "nessie")
# The made-up password that the stand-in server holds as its own: an assertion names this constant, so no traceback prints the text.
ORIGINAL = "synthetic-original"
IMAGE_ID = "sha256:" + "c3" * 32


def done(code: int, out: str = "", err: str = "") -> SimpleNamespace:
    return SimpleNamespace(returncode=code, stdout=out, stderr=err)


def made_resources(project: str) -> list[tuple[str, str]]:
    containers = [("container", f"{project}-{service}-1") for service in SERVICES]
    volumes = [("volume", f"{project}_{service}_data") for service in SERVICES]
    return [*containers, *volumes, ("network", f"{project}_default")]


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class LocalRun(unittest.TestCase):
    """A whole local run against a stand-in computer: the deploy's playbooks fail after their first step, so the later cases fail, and the run still ends with
    its own teardown."""

    def run_local_mode(self, engine: Engine, *, asks_up: bool = True) -> int:
        private_tempdir(self)
        runner: Any = import_runner("secret_sinks")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="secret_sinks_test_"))).resolve()
        (folder / "compose").symlink_to(ROOT / "compose", target_is_directory=True)
        (folder / "ansible").symlink_to(ROOT / "ansible", target_is_directory=True)
        self.runs = folder / "runs"
        self.sent: list[list[str]] = []
        self.playbooks: list[dict[str, Any]] = []
        self.texts: list[str] = []
        self.lines_at_first_playbook: list[str] = []
        # What gives the secret files, starts services or needs OpenBao, in order; the given files with their owner, mode and text; each playbook's settings.
        self.events: list[str] = []
        self.given: dict[str, tuple[str, str, str]] = {}
        self.given_folder = Path("/no_folder_was_given")
        self.environments: list[dict[str, str]] = []
        # A diagnostic that each Docker read writes beside its reply: from the start (``warn_from``), or once the cleanup has sent a removal.
        self.warn_from = getattr(self, "warn_from", None)

        def command(program: str, words: list[str], **options: Any) -> SimpleNamespace:
            self.sent.append([program, *words])
            if program.endswith("ansible-playbook"):
                self.environments.append(dict(options["env"]))
                return self.playbook(engine, words, asks_up)
            if program != "docker":
                return done(1)
            if words[:2] == ["image", "inspect"]:
                return done(0, "null\n" if "Volumes" in words[3] else f"{IMAGE_ID}\n")
            if words[0] == "run" and words[words.index("--name") + 1].endswith("-secrets"):
                return self.give(words, str(options["input_text"]))
            if inherited_workloads.COUNT_FORMAT in words:
                # The count of the engine's containers, which the read of what ran before the run asks for (``inherited_workloads``): this engine holds none.
                return done(0, "0\n")
            if words[0] == "info":
                return done(0, f"{10**12}\n")
            if words[0] == "compose":
                return done(1)
            code, out = engine(list(words))
            removing = any(sent[:1] == ["docker"] and "rm" in sent[1:3] for sent in self.sent)
            reading = words[:1] == ["ps"] or "inspect" in words[:2] or "ls" in words[:2]
            warned = self.warn_from == "start" or (self.warn_from == "cleanup" and removing)
            return done(code, out, "WARNING: synthetic diagnostic\n" if warned and reading else "")

        patches: list[Any] = [mock.patch.object(module, "run_command", command) for module in (runner, proven_gate)]
        patches += [mock.patch.object(runner, "ROOT", folder), mock.patch.object(run_record, "ROOT", folder)]
        patches.append(mock.patch.object(runner, "HEALTH_DEADLINE_SECONDS", 0))
        # The stand-in one-off changes no owner: test_local_secrets proves the read of the owners.
        patches.append(mock.patch.object(local_secrets.LocalSecrets, "differing", lambda _: getattr(self, "differing", [])))
        # The run's scratch folders under the test's own root: a folder that a run keeps (rule M4.1(d)) is no other test's.
        patches.append(mock.patch.object(tempfile, "gettempdir", return_value=str(folder)))
        # Only the run's own token is fixed: the runner's markers come from the real generator.
        patches.append(mock.patch.object(run_minimal, "secrets", SimpleNamespace(token_hex=lambda _size=4: RUN_HEX)))
        # The stand-in root is no Git checkout. A runner of an earlier form reads no revision this way.
        if hasattr(runner, "recorded_state"):
            patches.append(mock.patch.object(runner, "recorded_state", lambda _root: ("no commit", "")))
        else:
            patches.append(mock.patch.object(commit_guards, "recorded_state", lambda _root: ("no commit", "")))
        with contextlib.ExitStack() as stack, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            for patch in patches:
                stack.enter_context(patch)
            with mock.patch("sys.argv", ["secret_sinks", "local"]):
                return int(runner.main())

    def give(self, words: list[str], lines: str) -> SimpleNamespace:
        """The one-off that gives the secret files: from then on this computer's user can read none of them, as on Linux."""
        self.given_folder = Path(words[words.index("--volume") + 1].removesuffix(f":{local_secrets.MOUNT}"))
        self.events.append("give")
        for owner, mode, relative in (line.split() for line in lines.splitlines()):
            self.given[relative] = (owner, mode, (self.given_folder / relative).read_text())
            (self.given_folder / relative).chmod(0)
        return done(0)

    def playbook(self, engine: Engine, words: list[str], asks_up: bool) -> SimpleNamespace:
        """One playbook: the role's Compose command is asked for an ``up`` when ``asks_up``, and the run's own resources are there after it. It exits
        ``self.deploy_code`` (0 when unset)."""
        values = json.loads(Path(words[words.index("--extra-vars") + 1].removeprefix("@")).read_text())
        text = Path(words[-1]).read_text()
        self.playbooks.append(values)
        self.texts.append(text)
        for found in re.finditer(r"tasks_from: (\w+)\.yml\n(?:      vars: (.*)\n)?", text):
            if found[1] == "start":
                self.events.append("start " + " ".join(json.loads(found[2])["compose_stack_start_services"]))
            elif found[1] in ("bootstrap", "grafana_password"):
                self.events.append(found[1])
            elif found[1] == "passwords":
                folder = Path(values["compose_stack_secrets_directory"])
                self.role_texts = {path.relative_to(folder).as_posix(): path.read_text() for path in folder.rglob("*") if path.is_file()}
                self.role_texts["openbao/unlock.env"] = Path(values["unlock_key_file"]).read_text()
        registry = next(self.runs.glob(f"*/{run_registry.REGISTRY_FILE}"), None)
        if len(self.playbooks) == 1:
            self.lines_at_first_playbook = [] if registry is None else registry.read_text().splitlines()
        if "tasks_from: start.yml" in text:
            command = values.get("compose_stack_command", [])
            if asks_up and command:
                note = Path(command[1]).with_name(Path(command[1]).name.removesuffix("_compose.sh") + ".compose_up")
                note.touch()
            project = values["compose_stack_project"]
            for kind, name in made_resources(project):
                engine.add(kind, name, f"com.docker.compose.project={project}")
        failed = getattr(self, "deploy_code", 0)
        # The recap as Ansible prints it, whole: a line that lacks a count is no recap (``tool_reply.recap_summary``).
        counts = {"ok": 1, "changed": 1, "unreachable": 0, "failed": int(failed != 0), "skipped": 0, "rescued": 0, "ignored": 0}
        recap = " ".join(f"{name}={count}".ljust(len(name) + 5) for name, count in counts.items())
        return done(failed, f"PLAY RECAP {'*' * 69}\n{'localhost':<26} : {recap}\n")

    def record(self) -> dict[str, Any]:
        (path,) = self.runs.glob("*/record.json")
        found: dict[str, Any] = json.loads(path.read_text())
        return found

    def foreign_engine(self) -> Engine:
        engine = Engine()
        for kind, name in FOREIGN:
            engine.add(kind, name, OTHER_LABEL)
        return engine

    def test_the_run_names_its_project_launch_unique_reads_each_name_free_before_the_deploy_and_removes_only_those(self) -> None:
        engine = self.foreign_engine()
        self.run_local_mode(engine)
        project = self.playbooks[0]["compose_stack_project"]
        self.assertRegex(project, rf"^p2-sinks-{RUN_HEX}-[0-9a-f]{{8}}$")
        registered = [json.loads(line) for line in self.lines_at_first_playbook]
        numbers = {line["name"]: line["number"] for line in registered if line["event"] == "add"}
        made = {name for _, name in made_resources(project)}
        self.assertLessEqual(made, set(numbers), "each name is registered before the deploy")
        free = {line["number"] for line in registered if line["event"] == "free"}
        self.assertLessEqual({numbers[name] for name in made}, free, "each name is read free and marked before the deploy")
        composed = [words for words in self.sent if words[:2] == ["docker", "compose"]]
        self.assertTrue(composed)
        self.assertEqual({project}, {words[words.index("--project-name") + 1] for words in composed})
        trial = {name for _, name in made_resources(f"{project}-guardtrial")}
        self.assertEqual(sorted(made | trial), sorted(engine.removed()), "the names of the project and of the guard's trial project, and no other")
        self.assertEqual({name for _, name in FOREIGN}, {name for _, name in engine.held})
        self.assertEqual(run_minimal.CLEAN, self.record()["cleanup"])

    def test_each_mounted_secret_file_is_given_with_the_hosts_owner_and_the_marker_before_the_first_start(self) -> None:
        self.run_local_mode(Engine())
        self.assertEqual(["give", "start postgres", "start openbao nessie", "bootstrap", "grafana_password", "start grafana"], self.events)
        plan = [
            *local_secrets.host_plan(self.given_folder, ("nessie",)),
            *local_secrets.service_plan(self.given_folder, ("grafana", "openbao", "openbao_unlock_key")),
        ]
        expected = {item.relative: (f"{item.owner[0]}:{item.owner[1]}", "0400", self.role_texts[item.relative]) for item in plan}
        self.assertEqual({name: row[:2] for name, row in expected.items()}, {name: row[:2] for name, row in self.given.items()})
        self.assertTrue(expected == self.given, "a given file does not hold the text of its role")
        self.assertIn("secret files", [item["case"] for item in self.record()["observations"] if item["passed"]])

    def test_every_playbook_mounts_the_given_folder_and_the_role_keeps_its_own(self) -> None:
        self.run_local_mode(Engine())
        self.assertGreaterEqual(len(self.playbooks), 5)
        settings = {"SECRETS_DIR": str(self.given_folder), "OPENBAO_UNLOCK_KEY_FILE": str(self.given_folder / "openbao" / "unlock.env")}
        for environment, values, text in zip(self.environments, self.playbooks, self.texts, strict=True):
            self.assertEqual(set(), environment.keys() & run_settings.compose_names(ROOT / "compose"), "the start reads the scratch host.env alone")
            self.assertNotEqual(str(self.given_folder), values["compose_stack_secrets_directory"])
            if "tasks_from: render_environment.yml" in text:
                render = text.index("tasks_from: render_environment.yml")
                (put,) = re.finditer(r"~ run_settings_lines(?:.*\n)+?        run_settings_lines: !unsafe (.*)\n", text)
                self.assertTrue(render < put.start() < text.index("tasks_from: start.yml"), "the run's lines stand before the first start")
                found = dict(line.split("=", 1) for line in json.loads(put[1]).splitlines())
                self.assertTrue(found.pop("GRAFANA_HOST_PORT").isdigit() and found.pop("NESSIE_HOST_PORT").isdigit())
                self.assertEqual(settings, found)
                self.assertEqual(1, text.count("tasks_from: render_environment.yml"))
        self.assertEqual(1, sum("tasks_from: render_environment.yml" in text for text in self.texts), "a later render would put the role's lines last")

    def test_the_start_checks_each_mounted_file_against_the_owner_that_the_run_gave_it(self) -> None:
        self.run_local_mode(Engine())
        for values in self.playbooks:
            self.assertEqual({}, owner_differences(self.given_owners(), ("postgres", "openbao", "grafana", "nessie"), values))

    def given_owners(self) -> dict[str, str]:
        return {relative: owner for relative, (owner, _, _) in self.given.items()}

    def test_a_secret_file_that_keeps_another_owner_starts_no_deploy(self) -> None:
        self.differing = ["grafana"]
        self.assertNotEqual(0, self.run_local_mode(Engine()))
        self.assertEqual((["give"], []), (self.events, self.playbooks))
        self.assertIn("secret files", [item["case"] for item in self.record()["observations"] if not item["passed"]])

    def test_what_a_failed_deploy_made_under_the_run_s_names_is_removed_by_exact_name_and_read_back_clean(self) -> None:
        engine = self.foreign_engine()
        self.deploy_code = 2
        self.assertNotEqual(0, self.run_local_mode(engine))
        project = self.playbooks[0]["compose_stack_project"]
        both = [*made_resources(project), *made_resources(f"{project}-guardtrial")]
        self.assertEqual(sorted(name for _, name in both), sorted(engine.removed()))
        self.assertEqual({name for _, name in FOREIGN}, {name for _, name in engine.held})
        self.assertEqual(run_minimal.CLEAN, self.record()["cleanup"])

    def test_a_taken_project_name_starts_no_deploy_and_removes_nothing(self) -> None:
        taken = f"p2-sinks-{RUN_HEX}-0badc0de"
        engine = Engine()
        engine.add("volume", f"{taken}_postgres_data", "owner=another")
        with mock.patch.object(run_registry, "launch_name", lambda _run, _stem: taken):
            self.assertNotEqual(0, self.run_local_mode(engine))
        self.assertEqual(([], []), (self.playbooks, engine.removed()))
        self.assertIn(("volume", f"{taken}_postgres_data"), engine.held)
        record = self.record()
        self.assertIn('"refused, not launched": true', json.dumps(record["observations"]), "the record does not say the deploy was refused (lead answer d)")
        self.assertEqual(run_minimal.CLEAN, record["cleanup"], "a refused launch's taken names are no left resource (lead answer d)")

    def test_a_diagnostic_beside_an_empty_name_listing_starts_no_deploy(self) -> None:
        self.warn_from = "start"
        engine = Engine()
        self.assertNotEqual(0, self.run_local_mode(engine))
        self.assertEqual(([], []), (self.playbooks, engine.removed()))

    def test_a_diagnostic_beside_an_empty_read_back_reply_is_no_clean_answer(self) -> None:
        """Reviewer case: each read of the cleanup and the read-back writes a diagnostic beside its reply; the run's one runner keeps it apart, and the
        read-back does not take the empty reply beside it as clean."""
        self.warn_from = "cleanup"
        engine = self.foreign_engine()
        self.assertNotEqual(0, self.run_local_mode(engine))
        self.assertTrue(self.playbooks)
        self.assertNotEqual(run_minimal.CLEAN, self.record()["cleanup"])

    def test_the_saved_record_is_in_the_minimal_form_and_holds_no_value_that_the_run_read_or_made(self) -> None:
        engine = Engine()
        self.run_local_mode(engine)
        record = self.record()
        cases = [item["case"] for item in record["observations"]]
        self.assertNotIn(run_minimal.FORM_CASE, cases)
        self.assertIn("preflight", cases)
        # The verdict on the commands and the markers is taken after the cleanup's own commands.
        self.assertIn("no command failed and no marker found", cases)
        self.assertTrue(all("values" in item for item in record["observations"]), "an observation of the record has no values")
        self.assertEqual([], record["commands"])
        written = json.dumps(record)
        for value in (RUN_HEX, "p2-sinks-", str(10**12), "secret_sinks_test_"):
            self.assertTrue(value not in written, "a name or a value of the run is in its saved record or log")
        (log,) = self.runs.glob("*/log.txt")
        self.assertTrue(RUN_HEX not in log.read_text(), "a name or a value of the run is in its saved record or log")


def sinks_record(runner: Any) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="test", slug="secret_sinks", rerun="none", sources=(Path(str(runner.__file__)), Path(__file__)))


def cases_of(record: Any) -> dict[str, bool]:
    found: dict[str, bool] = {}
    for item in record.observations:
        found[item.case] = item.passed and found.get(item.case, True)
    return found


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class GivenCopies(unittest.TestCase):
    """What the local run does with files that belong to the services' users: the planted fault changes the server and no file, and the search skips the given
    copies alone."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("secret_sinks")
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="sinks_given_"))).resolve()
        self.record = run_minimal.MinimalRecord(feature="test", slug="secret_sinks", rerun="none", sources=())
        self.stack = self.runner.Stack(self.runner.Local(self.folder, "p2-sinks-ab12cd34", {}), self.record, [])
        self.held = ORIGINAL
        self.calls: list[str] = []
        self.accepts = True
        self.accepts_once = False
        # The exits of the password changes whose reply is lost although the server took the password, by their number.
        self.lost: set[int] = set()
        self.engine = Engine()
        self.searches: list[tuple[list[str], str]] = []
        self.found = (0, f"{self.runner.VOLUME_SEARCH_END}\n")
        # What the same provisioning gives once the fault is taken back, and what each provisioning was given besides its name.
        self.control: tuple[int, str, tuple[int, int, int]] = (0, "", (0, 0, 0))
        self.given: dict[str, tuple[Any, ...]] = {}

    def compose(self, name: str, args: list[str], **options: Any) -> tuple[int, str]:
        """The server: a login with the held password may give the administrator another one."""
        lines = str(options.get("stdin") or "").splitlines()
        statement = re.fullmatch(r"alter role postgres password '([^']+)';", lines[1]) if len(lines) == 2 else None
        passwords = [*lines[:1], *([statement[1]] if statement is not None else [])]
        self.assertFalse(any(password in word for word in args for password in passwords), "a password is in a command line")
        if statement is None or lines[0] != self.held or not self.accepts:
            return 1, ""
        self.calls.append("changed")
        self.held = statement[1]
        self.accepts = not self.accepts_once
        return int(self.calls.count("changed") in self.lost), ""

    def assert_own_password(self) -> None:
        self.assertTrue(self.held == ORIGINAL, "the server does not hold its own password")

    def planted(
        self,
        output: str = "service postgres: psql exited with 2 (reason: refused)",
        error: BaseException | None = None,
        recap: tuple[int, int, int] = (0, 0, 1),
    ) -> tuple[bool, str]:
        password = self.folder / "secrets" / "postgres" / "postgres.password"
        data_cache.make_folder(password.parent, parents=True)
        data_cache.write_text(password, f"{ORIGINAL}\n")
        password.chmod(0o400)
        seen: list[tuple[str, str]] = []

        def steps(_stack: Any, _scratch: Path, name: str, *given: Any, **__: Any) -> tuple[int, str, tuple[int, int, int]]:
            seen.append((name, self.held))
            self.calls.append(name)
            self.given[name] = given
            if error is not None:
                raise error
            if name == "rotated_again" and self.held == ORIGINAL:
                return self.control
            return 1, output if self.held != ORIGINAL else "another failure", recap

        with (
            mock.patch.object(self.runner, "run_steps", steps),
            mock.patch.object(self.runner.Stack, "execute", lambda _, *words, **options: self.compose(*words, **options)),
            mock.patch.object(self.runner.Stack, "stop", side_effect=inherited_workloads.InheritedStop("synthetic")),
            contextlib.nullcontext() if error is None else self.assertRaises(type(error)),
        ):
            self.runner.planted_faults(self.stack, self.folder, {}, {}, {})
        self.assertTrue(password.read_text() == f"{ORIGINAL}\n", "the role's file was changed")
        found = [item.passed for item in self.record.observations if item.case == "rotated admin password"]
        return bool(found and found[0]), seen[0][1] if seen else ""

    def test_the_server_gets_another_password_for_the_failed_provisioning_and_its_own_again_after_it(self) -> None:
        passed, during = self.planted()
        self.assertTrue(passed)
        self.assertFalse(during in ("", ORIGINAL), "the server kept its own password or had none during the provisioning")
        self.assertTrue(during in [marker.value for marker in self.stack.markers], "the password during the provisioning is no marker of the run")
        self.assertEqual(["changed", "rotated", "changed", "rotated_again"], self.calls)
        self.assert_own_password()
        self.assertEqual(self.given["rotated"], self.given["rotated_again"])

    CONTROLS = (
        ("the control fails too, as for a permission error", (1, "service postgres: psql exited with 2 (reason: refused)", (0, 0, 1))),
        ("the control ends well with a failed task", (0, "", (0, 0, 1))),
        ("the control ends well and lost the host", (0, "", (0, 1, 0))),
        ("the control has no recap", (0, "", (-1, -1, -1))),
        ("the control passes its deadline", (DeadlineStatus(124), "", (0, 0, 0))),
    )

    def test_a_refusal_counts_only_when_the_same_provisioning_passes_with_the_password_restored(self) -> None:
        """ "(reason: refused)" also stands for a permission error, which the password does not change (review 3, C2)."""
        for label, control in self.CONTROLS:
            with self.subTest(label):
                self.setUp()
                self.control = control
                self.assertFalse(self.planted()[0])

    def test_a_server_that_did_not_take_the_other_password_passes_nothing(self) -> None:
        self.accepts = False
        self.assertFalse(self.planted()[0])

    def test_a_change_whose_reply_is_lost_passes_nothing_and_the_server_still_gets_its_own_password_again(self) -> None:
        for number in (1, 2):
            with self.subTest(change=number):
                self.setUp()
                self.lost = {number}
                self.assertFalse(self.planted()[0])
                self.assert_own_password()

    def test_a_server_that_does_not_get_its_own_password_back_passes_nothing(self) -> None:
        self.accepts_once = True
        self.assertFalse(self.planted()[0])

    def test_the_real_accounts_step_names_a_refused_password_as_the_check_reads_it_and_no_other_failure_passes(self) -> None:
        def answer(error: str, _command: list[str], _text: str) -> tuple[int, str, str]:
            return 2, "", error

        for error, passes in (("psql: error: FATAL:  password authentication failed for user", True), ("could not connect to server", False)):
            with self.subTest(error=error):
                self.setUp()
                step = accounts.Server(partial(answer, error), ["docker"])
                with self.assertRaises(accounts.AccountError) as raised:
                    step.psql("select 1", {})
                self.assertEqual(passes, self.planted(output=str(raised.exception))[0])

    def test_a_refusal_with_no_recap_of_one_failed_task_passes_nothing(self) -> None:
        for recap in ((-1, -1, -1), (0, 0, 0), (0, 1, 0)):
            with self.subTest(recap=recap):
                self.setUp()
                self.assertFalse(self.planted(recap=recap)[0])

    def stopped(
        self,
        reply: tuple[int, str, tuple[int, int, int]],
        *,
        stop: int = 0,
        states: tuple[str, str] = ("exited", "exited"),
        listing: int = 0,
        start: int = 0,
        healthy: bool = True,
    ) -> bool:
        """The verdict of the stopped-server case: the provisioning gives ``reply``, and the two listings around it show PostgreSQL in ``states``. The start
        after it exits with ``start`` and the server is then ``healthy`` or not."""
        password = self.folder / "secrets" / "postgres" / "postgres.password"
        data_cache.make_folder(password.parent, parents=True)
        data_cache.write_text(password, f"{ORIGINAL}\n")
        shown = iter(states)

        def execute(_: Any, name: str, args: list[str], **options: Any) -> tuple[int, str]:
            if "ps" in args:
                return listing, f"postgres {'b' * 64} {next(shown)}\nopenbao {'a' * 64} running\n"
            if "start" in args:
                self.calls.append("start")
                return start, ""
            return self.compose(name, args, **options)

        def steps(_stack: Any, _scratch: Path, name: str, *given: Any, **__: Any) -> tuple[int, str, tuple[int, int, int]]:
            self.calls.append(name)
            self.given[name] = given
            if name.endswith("_again"):
                return self.control
            return reply if name == "stopped" else (2, "(reason: refused)", (0, 0, 1))

        def wait_healthy(*_: Any) -> bool:
            self.calls.append("healthy")
            return healthy

        with (
            mock.patch.object(self.runner, "run_steps", steps),
            mock.patch.object(self.runner.Stack, "execute", execute),
            mock.patch.object(self.runner.Stack, "stop", return_value=(stop, "")),
            mock.patch.object(self.runner.Stack, "wait_healthy", wait_healthy),
        ):
            self.runner.planted_faults(self.stack, self.folder, {}, {}, {})
        (found,) = [item.passed for item in self.record.observations if item.case == "stopped server"]
        return bool(found)

    def test_the_stopped_server_case_passes_only_when_the_provisioning_failed_because_the_server_was_stopped(self) -> None:
        """Exit code 2 with empty output and no recap passed (review 2 of the local Docker change, F3)."""
        server = accounts.Server(lambda *_: (1, "", 'service "postgres" is not running'), ["docker"])
        with self.assertRaises(accounts.AccountError) as raised:
            server.psql("select 1", {})
        named, one = f"fatal: [localhost]: {raised.exception}\n", (0, 0, 1)
        self.assertTrue(self.stopped((2, named, one)))
        self.assertEqual(["stopped", "start", "healthy", "stopped_again"], self.calls[-4:])
        self.assertEqual(self.given["stopped"], self.given["stopped_again"])
        for label, control in self.CONTROLS:
            with self.subTest(label):
                self.setUp()
                self.control = control
                self.assertFalse(self.stopped((2, named, one)))
        for label, reply, options in (
            ("empty output and no recap", (2, "", (-1, -1, -1)), {}),
            ("no recap", (2, named, (-1, -1, -1)), {}),
            ("no failed task", (2, named, (0, 0, 0)), {}),
            ("the host was lost", (2, named, (0, 1, 0)), {}),
            ("another failure", (2, "another failure\n", one), {}),
            ("another reason", (2, "service postgres: psql exited with 2 (reason: refused)\n", one), {}),
            ("a provisioning that ended well", (0, named, one), {}),
            ("a deadline", (DeadlineStatus(124), named, one), {}),
            ("the stop failed", (2, named, one), {"stop": 1}),
            ("the server ran before it", (2, named, one), {"states": ("running", "exited")}),
            ("the server ran after it", (2, named, one), {"states": ("exited", "running")}),
            ("the listing failed", (2, named, one), {"listing": 1}),
            ("the start failed", (2, named, one), {"start": 1}),
            ("the server is not healthy again", (2, named, one), {"healthy": False}),
        ):
            with self.subTest(label):
                self.setUp()
                self.assertFalse(self.stopped(reply, **cast("Any", options)))

    def test_the_server_gets_its_own_password_again_when_the_provisioning_raises(self) -> None:
        self.planted(error=KeyboardInterrupt())
        self.assert_own_password()

    def search(self, given: frozenset[Path]) -> bool:
        project = self.stack.target.project
        seen = [
            self.runner.Observed(name, f"{number}" * 64, state, "2000-01-01T00:00:00Z", 0, "none", (f"{project}_{name}_data",))
            for number, (name, state) in enumerate(self.running.items())
        ]
        service, change = self.replaced
        readings = iter((seen, [one._replace(**change) if one.service == service else one for one in seen]))
        self.reads.clear()

        def observe(_: Any) -> Any:
            self.reads.append("containers")
            return self.runner.Observation(True, True, tuple(next(readings)), 1)

        def final_server(_: Any) -> tuple[bool, int, str, str]:
            self.reads.append("final server")
            return True, 0, "", ""

        with (
            mock.patch.object(self.runner, "observe", observe),
            mock.patch.object(self.runner, "local_sources", lambda *_: [(self.runner.CONTAINER_LIST, lambda: self.runner.Proof(True, True, True))]),
            mock.patch.object(self.runner, "read_final_server", final_server),
            mock.patch.object(self.runner.Local, "capture", lambda _, words, **options: self.docker(words, options["stdin"])),
        ):
            registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="sinks_run_"))), "ab12cd34")
            for one in seen:
                registry.add("volume", one.volumes[0], f"{run_registry.COMPOSE_LABEL}={project}")
            self.runner.sink_search(self.stack, registry, self.folder, dict(self.stack.allowed), self.placed, given)
        (found,) = [item.passed for item in self.record.observations if item.case == "no marker outside its file"]
        return bool(found)

    def markers(self) -> Path:
        copy = self.folder / "mounted_secrets" / "postgres" / "postgres.password"
        copy.parent.mkdir(parents=True)
        own = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="sinks_own_"))) / "postgres.password"
        own.write_text("synthetic-marker-value-0000-of-this-test\n")
        self.placed = {"postgres/postgres.password": (own, own.read_text())}
        self.running = dict.fromkeys(self.runner.LOCAL_SERVICES, "running")
        self.replaced: tuple[str, dict[str, Any]] = ("", {})
        self.reads: list[str] = []
        for number in range(10):
            self.stack.remember(f"synthetic {number}", f"synthetic-marker-value-{number:04d}-of-this-test")
        copy.write_text("synthetic-marker-value-0000-of-this-test")
        copy.chmod(0)
        return copy

    def docker(self, words: list[str], stdin: str | None) -> tuple[int, str, str]:
        """The engine of the volume search: every name is free, the image declares one volume and the one-off gives the exit and the names that a test sets."""
        self.assertEqual("docker", words[0])
        if words[1:3] == ["image", "inspect"]:
            return 0, '{"/var/lib/postgresql":{}}', ""
        if words[1] != "run":
            return self.engine.apart(words[1:])
        self.searches.append((words[1:], stdin or ""))
        return self.found[0], self.found[1], ""

    def test_a_placed_file_that_lost_its_marker_and_a_service_that_does_not_run_each_fail_by_name(self) -> None:
        marker, service = "marker in its file: postgres/postgres.password", "required service: grafana"

        def verdicts() -> dict[str, bool]:
            self.record.observations.clear()
            self.search(frozenset({copy}))
            return {item.case: item.passed for item in self.record.observations}

        copy = self.markers()
        found = verdicts()
        self.assertEqual((True, True, True), (found[marker], found[service], found["no marker outside its file"]))
        own, text = self.placed["postgres/postgres.password"]
        for label, left in (("another value", "another value\n"), ("no line break", text.strip()), ("empty", ""), ("no file", None)):
            own.unlink(missing_ok=True)
            if left is not None:
                own.write_text(left)
            with self.subTest(label):
                found = verdicts()
                self.assertEqual((False, True, False), (found[marker], found[service], found["no marker outside its file"]))
        own.write_text(text)
        for state in ("exited", None):
            self.running = {name: "running" for name in self.runner.LOCAL_SERVICES if name != "grafana"} | ({} if state is None else {"grafana": state})
            with self.subTest(state=state):
                found = verdicts()
                self.assertEqual((True, False), (found[marker], found[service]))

    def test_the_containers_are_read_once_more_after_the_last_read_of_a_service_and_must_be_the_judged_ones(self) -> None:
        """The read of the final server names a service, so the one reading that was judged is closed by a second one after it."""
        copy = self.markers()

        def failed_services() -> set[str]:
            self.record.observations.clear()
            self.search(frozenset({copy}))
            return {item.case for item in self.record.observations if not item.passed and item.case.startswith("required service")}

        self.assertEqual(set(), failed_services())
        self.assertEqual(["containers", "final server", "containers"], self.reads)
        for label, change in (
            ("another container", {"identifier": "f" * 64}),
            ("a later start", {"started": "2000-01-02T00:00:00Z"}),
            ("a restart", {"restarts": 1}),
        ):
            with self.subTest(label):
                self.replaced = ("grafana", change)
                self.assertEqual({"required service: grafana"}, failed_services())

    def test_one_root_container_searches_every_data_volume_and_only_reads_them(self) -> None:
        self.assertTrue(self.search(frozenset({self.markers()})))
        ((words, patterns),) = self.searches
        mounts = [words[index + 1] for index, word in enumerate(words) if word == "--volume"]
        names = [f"p2-sinks-ab12cd34_{service}_data" for service in self.running]
        self.assertEqual([f"{name}:/searched/{name}:ro" for name in names], mounts)
        self.assertEqual(["/var/lib/postgresql"], [words[index + 1] for index, word in enumerate(words) if word == "--tmpfs"])
        self.assertLessEqual({"--rm", "none", "0:0", "com.docker.compose.project=p2-sinks-ab12cd34", self.runner.ONE_OFF_IMAGE}, set(words))
        for marker in self.stack.markers:
            self.assertTrue(any(re.fullmatch(line, marker.value) for line in patterns.splitlines()), "a marker is not among the patterns")
            self.assertFalse(any(marker.value in word for word in words), "a marker is in the command line")
        self.assertTrue(all(patterns.splitlines()), "an empty pattern is in every file")

    def test_the_real_search_finds_a_marker_that_json_writes_with_numeric_escapes(self) -> None:
        """JSON can write any character as ``\\u`` and four hex digits: a search of fixed text did not find such a marker in a volume (review 3, C7)."""
        value = "synthetic.JK+l*m[n]^o$p(q)|{r}?s\\t/u-_Z9"
        copy = self.markers()
        self.stack.remember("synthetic with every special character", value)
        self.assertTrue(self.search(frozenset({copy})))
        ((_, patterns),) = self.searches

        def escaped(text: str, digits: str = "04x") -> str:
            return "".join(f"\\u{ord(character):{digits}}" for character in text)

        held = {
            "plain": value,
            "first": escaped(value[0]) + value[1:],
            "last": value[:-1] + escaped(value[-1]),
            "lower": escaped(value),
            "upper": escaped(value, "04X"),
            "mixed": "".join(escaped(character) if number % 2 else character for number, character in enumerate(value)),
            "percent": quote(value, safe=""),
            "hex": value.encode().hex(),
            "base64": base64.b64encode(value.encode()).decode(),
            "slash": value.replace("/", "\\/"),
        }
        clean = {
            "another": value.replace(".", "x"),
            "cut": value[:-1],
            "other_escape": escaped(value[0]).replace("\\u", "\\x") + value[1:],
            "other_code": "\\u0100" + value[1:],
            "empty": "",
        }
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="searched_"))).resolve()
        for name, text in {**held, **clean}.items():
            (folder / name).write_bytes(b'\x00\xff synthetic {"a": "' + text.encode() + b'"}\n')
        script = self.runner.VOLUME_SEARCH.replace("/searched", str(folder))
        done = launch("/bin/sh", ["-c", script], input_text=patterns, timeout=60, env={"PATH": "/usr/bin:/bin"}, keep_newlines=True)
        lines = done.stdout.splitlines()
        self.assertEqual((0, "", self.runner.VOLUME_SEARCH_END), (done.returncode, done.stderr, lines[-1]))
        self.assertEqual(sorted(held), sorted(Path(line).name for line in lines[:-1]))

    def test_the_lookups_of_a_free_name_before_a_one_off_are_no_failed_command_of_the_run(self) -> None:
        self.search(frozenset({self.markers()}))
        self.assertIn("inspect", [word for command in self.engine.commands for word in command])
        self.assertEqual([], self.stack.failures)
        # The one-off that gives the secret files reads its own name through this Docker (``local_secrets.LocalSecrets.give``).
        with mock.patch.object(self.runner.Local, "capture", lambda _, words, **options: self.docker(words, options["stdin"])):
            code, _, error = self.runner.searched_docker(self.stack)(run_registry.inspect_words("container", "p2-sinks-ab12cd34-secrets"), "")
        self.assertEqual((1, True), (code, error.startswith("Error response from daemon: No such container")))
        self.assertEqual([], self.stack.failures)

    def test_a_marker_in_a_volume_or_a_volume_that_was_not_read_passes_nothing(self) -> None:
        copy = self.markers()
        end = self.runner.VOLUME_SEARCH_END
        hit = "/searched/grafana_data/grafana.db\n"
        for found in ((0, f"{hit}{end}\n"), (1, ""), (124, ""), (0, ""), (0, "cut"), (0, hit), (0, end), (0, f"{end}\n{end}\n"), (0, f"another text\n{end}\n")):
            with self.subTest(found=found):
                self.record.observations.clear()
                self.found = found
                self.engine = Engine()
                self.assertFalse(self.search(frozenset({copy})))
                written: list[Any] = list(self.record.observations)
                reads = [item for item in written if "the read was made" in item.values.get("flags", {})]
                named = [item.case for item in reads if not item.passed]
                self.assertEqual([] if found[1].startswith(hit) and end in found[1] else ["data volumes"], named)
                self.assertIn("data volumes", [item.case for item in reads], "the search of the volumes has no observation of its own")

    def test_the_search_skips_a_given_copy_that_it_cannot_read(self) -> None:
        self.assertTrue(self.search(frozenset({self.markers()})))

    def test_the_search_still_finds_a_marker_in_any_other_file_beside_the_copies(self) -> None:
        copy = self.markers()
        copy.with_name("other").write_text("synthetic-marker-value-0001-of-this-test")
        self.assertFalse(self.search(frozenset({copy})))


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class ReadsThatFail(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("secret_sinks")

    def test_the_bind_case_fails_when_no_address_of_this_computer_can_be_read(self) -> None:
        for label, address_reply, passes in (
            ("both reads fail", (1, ""), False),
            ("only the loopback address is listed", (0, "1: lo    inet 127.0.0.1/8 scope host lo\\       valid_lft forever preferred_lft forever\n"), True),
        ):
            with self.subTest(label=label):
                record = sinks_record(self.runner)

                def execute(_name: str, _args: list[str], reply: tuple[int, str] = address_reply, **_options: Any) -> tuple[int, str]:
                    return reply

                def execute_streams(_name: str, _args: list[str], reply: tuple[int, str] = address_reply, **_options: Any) -> tuple[int, str, str]:
                    return reply[0], reply[1], ""

                def docker(*_arguments: str) -> tuple[int, str]:
                    return 0, json.dumps({"5432/tcp": [{"HostIp": "127.0.0.1", "HostPort": "58000"}]})

                stack = SimpleNamespace(
                    record=record, execute=execute, execute_streams=execute_streams, containers=lambda: {"postgres": "a" * 64}, docker=docker, log=[]
                )
                with mock.patch.object(self.runner, "probe_port", lambda address, _port: address == "127.0.0.1"):
                    self.runner.binds_case(stack, {"postgres": 58000})
                self.assertEqual([passes], [item.passed for item in record.observations])


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class ListingsAndSecretReads(unittest.TestCase):
    def stack(self, reply: tuple[int, str, str]) -> Any:
        """A stack whose every command answers ``reply``."""
        self.runner: Any = import_runner("secret_sinks")
        stack = self.runner.Stack(cast("Any", self.runner.Scripted(reply)), sinks_record(self.runner), [])
        stack.local_capture = stack.target.capture
        return stack

    def test_a_listing_that_failed_or_names_two_containers_of_a_service_names_no_container_for_it(self) -> None:
        one, two = "a" * 64, "b" * 64
        for label, reply, found in (
            ("a whole listing", (0, f"postgres {one} running\n", ""), {"postgres": one}),
            ("a failed listing with rows", (1, f"postgres {one} running\n", ""), {}),
            ("a line of another form", (0, f"postgres {one} running\nand more words than three\n", ""), {}),
            ("two containers of one service", (0, f"postgres {one} running\npostgres {two} running\nnessie {one} running\n", ""), {"nessie": one}),
        ):
            with self.subTest(listing=label):
                self.assertEqual(found, self.stack(reply).containers())

    def test_a_project_key_that_reads_as_nothing_fails_the_run(self) -> None:
        for label, reply, failed in (
            ("both values", json.dumps({"AccessKeyId": "synthetic-key-id-value", "SecretAccessKey": "synthetic-secret-value"}), False),
            ("no secret", json.dumps({"AccessKeyId": "synthetic-key-id-value"}), True),
            ("not JSON", "an error of another form", True),
            ("blank", "", True),
        ):
            with self.subTest(reply=label):
                stack = self.stack((0, reply, ""))
                self.runner.learn_project_key(stack, "profile")
                self.assertEqual(failed, bool(stack.failures))

    def test_a_secret_file_of_the_host_that_reads_as_nothing_fails_the_run(self) -> None:
        for label, content, failed in (("held", "synthetic-secret-value\n", False), ("empty", "\n", True)):
            with self.subTest(file=label):
                stack = self.stack((0, "", ""))
                files = {"/opt/platform/secrets/one.password": content, "/opt/platform/.env": "OPENBAO_UNLOCK_KEY=synthetic-unlock-value\n"}
                stack.target.run = lambda _args: (0, f"/opt/platform/secrets/one.password\n\n{self.runner.VOLUME_SEARCH_END}\n")
                stack.target.read_text = files.__getitem__
                self.runner.HostValues(stack).secret_files()
                self.assertEqual(failed, bool(stack.failures))

    def held_files(self, paths: Iterable[str]) -> dict[str, str]:
        """What ``secret_files`` keeps of a host that holds ``paths`` below its secrets folder, each with a value of its own."""
        stack = self.stack((0, "", ""))
        folder = stack.target.secrets_directory = "/opt/platform/secrets"
        files = {f"{folder}/{path}": f"synthetic-value-of-{path}\n" for path in paths}
        stack.target.run = lambda _args: (0, "\n".join(files) + f"\n\n{self.runner.VOLUME_SEARCH_END}\n")
        stack.target.read_text = {**files, "/opt/platform/.env": "OPENBAO_UNLOCK_KEY=synthetic-unlock-value\n"}.__getitem__
        found: dict[str, str] = self.runner.HostValues(stack).secret_files()
        self.assertEqual([], stack.failures)
        whole = found.pop("/opt/platform/.env") == "OPENBAO_UNLOCK_KEY=synthetic-unlock-value\n"
        self.assertTrue(whole, "the unlock file is not kept as its whole text")
        return {path.removeprefix(f"{folder}/"): value for path, value in found.items()}

    def test_every_file_that_holds_no_secret_is_left_out_of_the_secrets_of_the_host(self) -> None:
        """``aistor_state/state`` holds the word ``started``, too short for the scanner: a sweep that takes it for a secret ends with an error."""
        import_runner("secret_sinks")
        self.assertIn("aistor_state/state", NOT_SECRET)
        self.assertEqual(["grafana/admin.password"], list(self.held_files([*NOT_SECRET, "grafana/admin.password"])))

    def test_a_secret_with_the_last_name_of_a_file_that_holds_none_is_kept(self) -> None:
        planted = [f"other/{path}" for path in NOT_SECRET] + [f"other/{path.rsplit('/', 1)[-1]}" for path in NOT_SECRET] + ["aistor_state/other"]
        self.assertEqual(sorted(planted), sorted(self.held_files([*NOT_SECRET, *planted])))

    def test_a_listing_of_the_host_s_secret_files_that_did_not_finish_fails_the_run(self) -> None:
        """A value that the runner never learned is one that no later search looks for."""
        names, end = "/opt/platform/secrets/one.password\n", f"\n{import_runner('secret_sinks').VOLUME_SEARCH_END}\n"
        for label, reply, failed in (
            ("whole", (0, names + end), False),
            ("cut after a name", (0, names), True),
            ("cut to nothing", (0, ""), True),
            ("failed", (1, names + end), True),
        ):
            with self.subTest(listing=label):
                stack = self.stack((0, "", ""))
                files = {"/opt/platform/secrets/one.password": "synthetic-secret-value\n", "/opt/platform/.env": "OPENBAO_UNLOCK_KEY=synthetic-unlock-value\n"}
                stack.target.run = lambda _args, reply=reply: reply
                stack.target.read_text = files.__getitem__
                self.runner.HostValues(stack).secret_files()
                self.assertEqual(failed, bool(stack.failures))


POSTGRES_ID, OPENBAO_ID = "b" * 64, "a" * 64


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class ReadsToTheirEnd(unittest.TestCase):
    """Every read that proves an absence shows that it finished (review 2 of the local Docker change, F2): a reply with exit code 0 that stops early proves
    nothing."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("secret_sinks")
        self.end = f"\n{self.runner.VOLUME_SEARCH_END}\n"
        self.cut = ""
        self.model: dict[str, object] = {}
        self.states: dict[str, str] = {}
        self.replies: dict[str, tuple[str, bool]] = {
            "ls /dev/shm": ("", True),
            "/proc/1/comm": ("server postgres postgres\nPOSTGRES_PASSWORD_FILE=/run/secrets/x\n", True),
            "PGPASSFILE": ("PGPASSFILE=/dev/shm/pgpass.x\n", True),
            "environ": ("HOME=/root\n", True),
            "cmdline": ("server --option\n", True),
        }

    def capture(self, args: list[str], **_: Any) -> tuple[int, str, str]:
        """The local stack's commands. The read whose words hold ``cut`` gives its whole text but the last two characters."""
        joined = " ".join(args)
        services = ("grafana", "nessie", "openbao", "postgres")
        identifiers = {service: character * 64 for service, character in zip(services, "dcab", strict=True)}
        if "ps" in args:
            text = "".join(f"{service} {identifier} {self.states.get(service, 'running')}\n" for service, identifier in identifiers.items())
        elif args[:2] == ["docker", "inspect"]:
            states = {identifier: self.states.get(service, "running") for service, identifier in identifiers.items()}
            facts = {"RestartCount": 0, "Config": {"Env": ["A=b"]}, "Mounts": []}
            text = json.dumps([{"Id": one, **facts, "State": {"Status": states.get(one), "StartedAt": "2000-01-01T00:00:00Z"}} for one in args[2:]]) + "\n"
        elif "config" in args:
            text = json.dumps({"services": {service: self.model.get(service, {"image": "x"}) for service in services}}) + "\n"
            text = text if "json" in args else "services: {}\n"
        elif "logs" in args:
            text = "a line of a log\n"
        elif self.runner.OWNER_LIST in args:
            text = "1 0:0\n" + self.end
        else:
            text = next(reply for fragment, (reply, _) in self.replies.items() if fragment in joined) + (self.end if "the search ended" in joined else "")
        return 0, text[:-2] if self.cut and self.cut in joined else text, "<1>\n"

    def stack(self) -> Any:
        stack = self.runner.Stack(self.runner.Local(Path("/nonexistent"), "p2-sinks-none", {}), sinks_record(self.runner), [])
        stack.target.capture = self.capture
        return stack

    def collected(self, stack: Any) -> tuple[dict[str, bool], list[str]]:
        """Whether each read of the local sinks gave text, by its label, and the labels of the reads that failed, from the observations of the record."""
        sources = self.runner.local_sources(stack, self.runner.observe(stack))
        with self.runner.Reads(stack) as reads:
            reads.run(sources)
        rows = [item for item in stack.record.observations if "the read was made" in item.values.get("flags", {})]
        return {item.case: item.values["flags"]["it gave text"] for item in rows}, [item.case for item in rows if not item.passed]

    def test_a_listing_that_was_cut_is_no_proof_that_the_password_file_is_gone(self) -> None:
        for cut, passes in (("", True), ("ls /dev/shm", False), ("PGPASSFILE", False)):
            with self.subTest(cut=cut):
                self.cut = cut
                stack = self.stack()
                self.runner.provisioning_environment_case(stack)
                self.assertEqual([passes], [item.passed for item in stack.record.observations])
        self.cut = ""
        for listed in ("pgp", "pgpass.x\n"):
            with self.subTest(listed=listed), mock.patch.object(self, "end", "" if listed == "pgp" else self.end):
                self.replies["ls /dev/shm"] = (listed, True)
                stack = self.stack()
                self.runner.provisioning_environment_case(stack)
                self.assertEqual([False], [item.passed for item in stack.record.observations])

    def test_a_server_environment_that_was_cut_is_not_read(self) -> None:
        self.assertEqual((True, 0), self.runner.read_final_server(self.stack())[:2])
        self.cut = "/proc/1/comm"
        self.assertFalse(self.runner.read_final_server(self.stack())[0])

    def test_each_sink_that_was_cut_is_a_failed_read(self) -> None:
        sizes, failed = self.collected(self.stack())
        self.assertEqual([], failed)
        self.assertTrue(all(sizes.values()))
        for cut, label in (
            ("docker inspect", "docker inspect"),
            (" config", "compose config"),
            ("docker logs", "logs of postgres"),
            ("cmdline", "command lines of postgres"),
            ("environ", "environment of postgres"),
            ("ls -nd", "environment of postgres"),
            (" ps ", "container list"),
        ):
            with self.subTest(cut=cut):
                self.cut = cut
                self.assertIn(label, self.collected(self.stack())[1])

    def test_a_listing_in_which_a_service_has_only_a_stopped_container_is_a_failed_read(self) -> None:
        for service in self.runner.LOCAL_SERVICES:
            with self.subTest(service=service):
                self.states = {service: "exited"}
                self.assertEqual(["container list"], self.collected(self.stack())[1])

    def test_a_model_without_a_whole_definition_of_each_service_is_a_failed_read(self) -> None:
        for service in self.runner.LOCAL_SERVICES:
            for defined in cast("tuple[object, ...]", ({}, None)):
                with self.subTest(service=service, defined=defined):
                    self.model = {service: defined}
                    self.assertEqual(["compose config"], self.collected(self.stack())[1])

    def test_an_empty_log_and_an_inspection_of_other_containers_are_failed_reads(self) -> None:
        def answers(args: list[str], **options: Any) -> tuple[int, str, str]:
            if args == ["docker", "logs", "c" * 64]:
                return 0, "", ""
            if args[:2] == ["docker", "inspect"]:
                return self.capture(args[:-1], **options)
            return self.capture(args, **options)

        stack = self.stack()
        stack.target.capture = answers
        failed = self.collected(stack)[1]
        self.assertEqual(["docker inspect", "logs of nessie"], failed, "each fails by its own label, and no other service does")

    def test_a_service_whose_processes_give_no_text_is_a_failed_read_by_its_own_label(self) -> None:
        self.replies["environ"] = ("", True)
        expected = [f"environment of {service}" for service in ("grafana", "nessie", "openbao", "postgres")]
        self.assertEqual(expected, sorted(self.collected(self.stack())[1]))

    def test_the_real_scripts_do_not_report_a_process_that_runs_a_program_and_gave_nothing(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="sinks_empty_"))).resolve()
        for number, content in (("1", b"A=1\0B=2\0"), ("2", b"")):
            (folder / number).mkdir()
            for name in ("environ", "cmdline"):
                (folder / number / name).write_bytes(content)
        owner = f"{(folder / '1').stat().st_uid}:{(folder / '1').stat().st_gid}"
        scripts: dict[str, tuple[str, list[str]]] = {
            script: (script, ["", str(folder)]) for script in (self.runner.ENVIRONMENT_READ, self.runner.COMMAND_LINE_READ)
        }
        scripts |= {script: (script, [owner, str(folder), "1", "2"]) for script in self.runner.RETRY_SCRIPTS.values()}
        scripts |= {script: (script, [str(folder), "1", "2"]) for script in (self.runner.HOST_ENVIRONMENT_READ, self.runner.HOST_COMMAND_LINE_READ)}
        self.assertEqual(6, len(scripts))
        for program in (False, True):
            if program:
                (folder / "2" / "exe").write_text("a program")
            for script, arguments in scripts.values():
                with self.subTest(program=program, script=script):
                    found = launch("sh", ["-c", script, "sh", *arguments], timeout=30, keep_newlines=True)
                    self.assertEqual((int(program), not program), (found.returncode, found.stdout.endswith(self.end)))
                    self.assertEqual("<1>\n" if program else "<1>\n<2>\n", found.stderr)
                    self.assertTrue(found.stdout.startswith(("A=1\nB=2\n", "A=1 B=2 \n")))

    def test_the_real_scripts_print_the_last_line_only_after_a_whole_read(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="sinks_ended_"))).resolve()
        for number in ("1", "2"):
            (folder / number).mkdir()
            (folder / number / "environ").write_bytes(b"HOME=/root")
            (folder / number / "cmdline").write_bytes(b"server\0")
        for script in (self.runner.OWNER_LIST, self.runner.ENVIRONMENT_READ, self.runner.COMMAND_LINE_READ):
            found = launch("sh", ["-c", script, "sh", "", str(folder)], timeout=30, keep_newlines=True)
            self.assertEqual((0, True), (found.returncode, found.stdout.endswith(self.end)))
        (folder / "2" / "environ").unlink()
        (folder / "2" / "environ").mkdir()
        found = launch("sh", ["-c", self.runner.ENVIRONMENT_READ, "sh", "", str(folder)], timeout=30, keep_newlines=True)
        self.assertEqual((1, False), (found.returncode, self.runner.VOLUME_SEARCH_END in found.stdout))


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class OwnOfflineCases(unittest.TestCase):
    """The cases of the runner's ``files`` mode, which need no Docker, SSH or AWS: each one holds, and what they observe is in the minimal form."""

    def test_every_offline_case_holds_and_stays_in_the_minimal_form(self) -> None:
        runner: Any = import_runner("secret_sinks")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="secret_sinks_test_"))).resolve()
        record = runner.regression_record()
        stack = runner.Stack(runner.Local(folder, runner.PREFIX + "none", {}), record, [])
        # The pauses between two attempts of a process read are left out.
        self.enterContext(mock.patch.object(runner, "time", SimpleNamespace(sleep=lambda _seconds: None, monotonic=time.monotonic)))
        runner.inventory_case(stack, "local")
        runner.aistor_key_case(stack, folder)
        runner.configuration_case(stack, folder)
        runner.read_judgement_case(stack)
        runner.stream_regressions(stack)
        runner.process_read_regressions(stack, folder)
        for case in (
            runner.capture_failure_regressions,
            runner.aistor_key_regression,
            runner.login_regression,
            runner.final_zero_hit_regressions,
            runner.files_check_regression,
            runner.fail_closed_regressions,
            runner.http_regressions,
            runner.late_marker_regression,
            runner.per_read_regressions,
            runner.guard_case,
        ):
            case(stack)
        runner.files_check(record, stack, folder)
        runner.finish(stack)
        self.assertEqual([], [(item.case, item.observed) for item in record.observations if not item.passed])
        self.assertGreater(len(record.observations), 20)
        record.revision = "no commit"
        self.assertFalse(run_minimal.form_problem(record))


class Host:
    """The live host for the workload cases: it holds one credential file, answers each command and keeps what was sent."""

    name = "live host"
    compose_directory = "/nonexistent/compose"
    project = "p2-sinks-none"

    def __init__(
        self,
        credentials: str,
        *,
        run_reply: tuple[int, str] | None = None,
        runs: Path | None = None,
        sessions: dict[str, str] | None = None,
        grants: dict[str, dict[str, list[str]]] | None = None,
    ) -> None:
        self.file = credentials
        self.grants = GRANTS if grants is None else grants
        # The delete markers that AIStor holds, by key, and the calls whose answer is lost after AIStor took them, by the verb of the call.
        self.markers: dict[str, list[str]] = {}
        self.lost = ""
        self.registry_at_delete: list[str] = []
        # The workload whose session each workload's credential folder holds, when it is not its own.
        self.sessions = sessions or {}
        self.sent: list[list[str]] = []
        self.written: list[str] = []
        self.run_reply = run_reply
        self.runs = runs
        self.registry_at_run: list[str] = []
        self.shortened: list[str] = []
        self.temporaries: list[Any] = []
        self.staged = ""
        # The renewal case acts only on a run whose command names the unit (``RENEW_FLAG``).
        self.renew_service = "workload-credentials.service"

    def run(self, args: list[str], *, stdin: str | None = None, **_options: Any) -> tuple[int, str]:
        self.sent.append(list(args))
        if args[:2] == ["sh", "-c"] and args[3:4] == ["sh"]:
            self.written.append(str(stdin))
            self.staged = str(stdin)
            return 0, "7:11\n"
        if args[:2] == ["python3", "-c"]:
            if "os.rename" in args[2]:
                self.file = self.staged
            return 0, ""
        if args[:2] == ["systemctl", "start"]:
            self.file = RENEWED
        return 0, ""

    def capture(self, args: list[str], **_options: Any) -> tuple[int, str, str]:
        """A command through the run's one runner: AIStor answers a one-off by the grants of the session that its folder holds, and no name of a one-off is
        there before its launch."""
        self.sent.append(list(args))
        if args[:2] == ["docker", "run"]:
            if self.runs is not None:
                self.registry_at_run.append(next(self.runs.glob(f"*/{run_registry.REGISTRY_FILE}")).read_text())
            if self.run_reply is not None:
                return *self.run_reply, ""
            mount = next(word for word in args if word.startswith("/run/workload_access/"))
            holder = mount.removeprefix("/run/workload_access/").partition(":")[0]
            program = args[args.index(IMAGE) + 1 :]
            if program[1] == "delete-object" and self.runs is not None:
                self.registry_at_delete.append(next(self.runs.glob(f"*/{run_registry.REGISTRY_FILE}")).read_text())
            answer = aistor_answer(program, "bucket", self.grants[self.sessions.get(holder, holder)], self.markers)
            return (255, "", "ssh: connection reset\n") if program[1] == self.lost else answer
        if args[2:3] == ["inspect"]:
            return 1, "", f"Error response from daemon: No such {args[1]}: {args[-1]}\n"
        return 0, "", ""

    def read_text(self, path: str) -> str:
        return self.staged if ".renewal." in path else self.file


WORKLOAD = {"name": "bronze", "gid": 10001}
GRANTS = file_access()
LISTED = [{"name": name, "gid": 10001 + number} for number, name in enumerate(sorted(GRANTS))]
IMAGE = "image@sha256:" + "a" * 64
HELD = credentials()


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class WorkloadCases(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("secret_sinks")
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="secret_sinks_test_"))).resolve()

    def started(self) -> Any:
        run = run_minimal.MinimalRun(sinks_record(self.runner), self.folder / "runs", token=RUN_HEX)
        run.start()
        return run

    def aws_cases(self, run: Any, host: Host, workloads: list[dict[str, Any]], grants: dict[str, Any]) -> None:
        self.runner.Stack(host, run.record, run.log)
        with mock.patch.object(self.runner, "committed_reference", lambda _name: IMAGE):
            self.runner.workload_storage_cases(run, host, workloads, "bucket", grants)

    def access_checks(self, host: Host, name: str = "bronze", grants: dict[str, dict[str, list[str]]] | None = None) -> dict[str, bool]:
        """The storage checks of one workload whose credential file is bound to it, and the binding of its fields in the record."""
        run = self.started()
        self.runner.Stack(host, run.record, run.log)
        held = GRANTS if grants is None else grants
        listed = [item for item in LISTED if item["name"] in held]
        self.runner.workload_access_case(run, host, {"name": name, "gid": 10001}, listed, IMAGE, "bucket", held)
        self.assertFalse(run_minimal.form_problem(run.record))
        return cases_of(run.record)

    def test_a_workload_with_no_permitted_call_or_with_no_refused_call_of_a_mode_fails_that_case_and_its_identity(self) -> None:
        """With no call that was let through nothing shows that the session works at all, so a list of no calls is no proof."""
        for label, access, case in (
            ("nothing to list", {"warehouse/bronze": ["write"]}, "workload permitted call"),
            ("no delete that only another workload holds", {**GRANTS["bronze"], "records_input": ["delete"]}, "workload refused delete"),
        ):
            changed = {**{name: held for name, held in GRANTS.items() if name in ("silver", "replay", "records")}, "bronze": access}
            if case == "workload refused delete":
                changed = {name: {prefix: [mode for mode in modes if mode != "delete"] for prefix, modes in held.items()} for name, held in changed.items()}
                changed["bronze"] = access
            with self.subTest(label):
                self.setUp()
                checks = self.access_checks(Host(HELD, grants=changed), grants=changed)
                self.assertEqual((False, False), (checks.get(case), checks["workload identity"]), checks)

    def marked_delete(self, host: Host) -> tuple[Any, dict[str, bool], bool]:
        """The orchestrator's cases, whose refused delete names a key alone, with the run's one cleanup after them: the run, its checks and whether the
        read-back is clean."""
        run = self.started()
        stack = self.runner.Stack(host, run.record, run.log)
        grants = {name: GRANTS[name] for name in GRANTS}
        with mock.patch.object(self.runner, "committed_reference", lambda _name: IMAGE):
            self.runner.workload_storage_cases(run, host, [item for item in LISTED if item["name"] in ("orchestrator", "bronze")], "bucket", grants)
        for entry in run.registry.entries("object"):
            self.runner.sinks_cleaner(stack, run.registry).remove(entry)
        clean = self.runner.sinks_cleaner(stack, run.registry).objects_clear(()) and not [
            entry for entry in run.registry.unresolved() if entry.kind == "object"
        ]
        self.assertFalse(run_minimal.form_problem(run.record))
        return run, cases_of(run.record), clean

    def marked_host(self, **options: Any) -> Host:
        return Host(credentials(Workload="orchestrator"), runs=self.folder / "runs", **options)

    def test_a_delete_that_names_a_key_alone_is_registered_before_it_is_sent_and_a_refused_one_reads_back_clean(self) -> None:
        host = self.marked_host()
        run, _, clean = self.marked_delete(host)
        (entry,) = run.registry.entries("object")
        self.assertRegex(entry.name, rf"^warehouse/bronze/workload_probe_{RUN_HEX}$")
        self.assertEqual([True], [f'"name": "{entry.name}"' in text for text in host.registry_at_delete if "object" in text])
        self.assertEqual((True, {}, None), (clean, host.markers, run.registry.version_of(entry)))

    def test_a_delete_that_a_wrong_session_was_let_through_is_settled_by_its_marker_and_fails_the_case_and_the_cleanup(self) -> None:
        """The session of bronze deletes in its own folder. Its delete leaves a marker, which that session has no grant to remove: the run knows the marker,
        asks for exactly that version and says that it is still there."""
        host = self.marked_host(sessions={"orchestrator": "bronze"})
        run, _, clean = self.marked_delete(host)
        (entry,) = run.registry.entries("object")
        self.assertEqual({entry.name: ["syntheticMarker0"]}, host.markers)
        self.assertEqual("syntheticMarker0", run.registry.version_of(entry))
        removal = self.one_off_runs(host)[-2]
        self.assertEqual(["--key", entry.name, "--version-id", "syntheticMarker0"], removal[-4:])
        self.assertFalse(clean)
        refused = [item.passed for item in run.record.observations if item.case == "workload refused delete"]
        self.assertIn(False, refused)

    def test_a_marker_that_the_session_may_remove_is_removed_and_the_listing_after_it_proves_that(self) -> None:
        host = self.marked_host(sessions={"orchestrator": "wide"}, grants={**GRANTS, "wide": GRANTS["bronze"]})
        real = lets_through
        with mock.patch.object(test_workload_storage, "lets_through", lambda access, program: "delete-object" in program or real(access, program)):
            run, _, clean = self.marked_delete(host)
        (entry,) = run.registry.entries("object")
        self.assertEqual(("syntheticMarker0", []), (run.registry.version_of(entry), host.markers[entry.name]))
        self.assertTrue(clean)

    def test_a_delete_whose_answer_was_lost_or_whose_listing_failed_is_never_clean(self) -> None:
        for lost in ("delete-object", "list-object-versions"):
            with self.subTest(lost=lost):
                self.setUp()
                host = self.marked_host()
                host.lost = lost
                run, _, clean = self.marked_delete(host)
                sent = [args for args in self.one_off_runs(host) if "delete-object" in args and "--version-id" not in args]
                # With no listing before it the delete is never sent, so there is nothing to clean.
                self.assertEqual((1, False) if lost == "delete-object" else (0, True), (len(sent), clean))
                self.assertIn(False, [item.passed for item in run.record.observations if item.case == "workload refused delete"])

    def test_each_workloads_own_session_passes_every_check_of_its_access(self) -> None:
        for name in GRANTS:
            with self.subTest(name):
                self.setUp()
                checks = self.access_checks(Host(credentials(Workload=name)), name)
                self.assertEqual({True}, set(checks.values()), checks)
                self.assertEqual(
                    {
                        "workload permitted call",
                        "workload refused read",
                        "workload refused write",
                        "workload refused delete",
                        "workload identity",
                    },
                    set(checks),
                )

    def test_another_workloads_session_in_the_folder_fails_the_identity(self) -> None:
        for name, other in (("bronze", "silver"), ("silver", "bronze"), ("replay", "ingestion_check"), ("trino", "maintenance"), ("orchestrator", "replay")):
            with self.subTest(name, session=other):
                self.setUp()
                self.assertFalse(self.access_checks(Host(credentials(Workload=name), sessions={name: other}), name)["workload identity"])

    def test_a_credential_file_that_is_bound_to_another_workload_or_to_none_fails_the_identity(self) -> None:
        for label, held in (("another workload", credentials(Workload="silver")), ("no binding", credentials(Issuer=None, Workload=None)), ("no document", "")):
            with self.subTest(label):
                self.setUp()
                self.assertFalse(self.access_checks(Host(held))["workload identity"])

    def test_the_sessions_that_the_limit_names_are_the_ones_that_no_call_tells_apart(self) -> None:
        alike = {name: workload_storage.proof_plan(name, GRANTS).alike for name in GRANTS}
        self.assertEqual({name: others for name, others in alike.items() if others}, self.runner.ALIKE_SESSIONS)
        for name, others in self.runner.ALIKE_SESSIONS.items():
            for word in (name, *others):
                self.assertIn(word, self.runner.IDENTITY_LIMIT)

    def test_every_storage_call_names_aistor_and_a_call_that_does_not_never_starts(self) -> None:
        host = Host(HELD)
        self.access_checks(host)
        for words in self.one_off_runs(host):
            workload_storage.require_aistor(words, host.project, "bronze", IMAGE)
        self.setUp()
        host = Host(HELD)
        whole = workload_storage.access_words

        def no_endpoint(project: str, workload: str) -> list[str]:
            words = whole(project, workload)
            at = words.index("AWS_ENDPOINT_URL_S3=http://aistor:9000")
            return [*words[: at - 1], *words[at + 1 :]]

        with mock.patch.object(self.runner, "access_words", no_endpoint), self.assertRaises(workload_storage.StorageRefused):
            self.access_checks(host)
        self.assertEqual([], self.one_off_runs(host))

    def test_a_credential_file_that_is_not_read_as_credentials_is_never_written_over_and_fails_the_renewal(self) -> None:
        for label, held in (("not JSON", "cat: input/output error"), ("blank", ""), ("no access key", json.dumps({"Expiration": "2000-01-01T00:00:00Z"}))):
            with self.subTest(label=label):
                self.setUp()
                run, host = self.started(), Host(held)
                self.aws_cases(run, host, [WORKLOAD], GRANTS)
                self.assertEqual([], host.written)
                self.assertEqual([], [args for args in host.sent if args[:2] == ["systemctl", "start"]])
                self.assertFalse(cases_of(run.record)[self.runner.RENEWAL_CASE])

    def test_a_whole_credential_file_is_renewed(self) -> None:
        run, host = self.started(), Host(HELD)
        self.aws_cases(run, host, [WORKLOAD], GRANTS)
        self.assertEqual(1, len(host.written))
        self.assertTrue(cases_of(run.record)[self.runner.RENEWAL_CASE])
        self.assertFalse(run_minimal.form_problem(run.record))

    def test_a_listed_workload_that_the_grants_file_does_not_name_or_that_has_another_form_fails_and_reaches_no_command(self) -> None:
        for label, listed in (
            ("not in the grants file", [{"name": "stranger", "gid": 10009}]),
            ("a name of another form", [{"name": "bronze; reboot", "gid": 10001}]),
            ("a group of another form", [{"name": "bronze", "gid": "10001 --privileged"}]),
            ("no name", [{"gid": 10001}]),
            ("not a mapping", ["bronze"]),
            ("nothing listed", []),
            ("not a list", "bronze"),
        ):
            with self.subTest(label=label):
                self.assertEqual([], self.runner.known_workloads(listed, {"bronze": GRANTS["bronze"]}))
        self.assertEqual([WORKLOAD], self.runner.known_workloads([WORKLOAD], {"bronze": GRANTS["bronze"]}))
        self.assertEqual([], self.runner.known_workloads([WORKLOAD], GRANTS), "the host lists fewer workloads than the grants file")

    def one_off_runs(self, host: Host) -> list[list[str]]:
        return [args for args in host.sent if args[:2] == ["docker", "run"]]

    def test_each_one_off_on_the_host_has_a_launch_unique_name_read_free_and_marked_before_it_starts(self) -> None:
        run = self.started()
        host = Host(HELD, runs=self.folder / "runs")
        self.aws_cases(run, host, [WORKLOAD], GRANTS)
        sent = self.one_off_runs(host)
        self.assertGreaterEqual(len(sent), 4)
        names = [args[args.index("--name") + 1] for args in sent]
        self.assertEqual(len(names), len(set(names)))
        self.assertTrue(all(re.fullmatch(rf"secret_sinks-{RUN_HEX}-[0-9a-f]{{8}}", name) for name in names), names)
        self.assertTrue(all(args[args.index("--label") + 1] == f"{run_registry.RUN_LABEL}={RUN_HEX}" and "--rm" in args for args in sent))
        for name, lines in zip(names, host.registry_at_run, strict=True):
            written = [json.loads(line) for line in lines.splitlines()]
            (number,) = [line["number"] for line in written if line["event"] == "add" and line["name"] == name]
            self.assertTrue({"event": "free", "number": number} in written, "the name is marked free before its launch")
            read = [args for args in host.sent[: host.sent.index(sent[names.index(name)])] if name in " ".join(args)]
            self.assertTrue(read, "the name is read before its launch")

    def test_a_one_off_is_the_run_s_by_its_free_mark_and_stays_pending_only_when_a_signal_cut_its_answer(self) -> None:
        for label, reply in (
            ("exit 0", (0, "{}")),
            ("its own exit", (254, "")),
            ("a lost call", (255, "")),
            ("a deadline", (124, "")),
            ("a signal", (-15, "")),
        ):
            with self.subTest(label=label):
                self.setUp()
                run = self.started()
                host = Host(HELD, run_reply=reply)
                self.aws_cases(run, host, [WORKLOAD], GRANTS)
                entries = run.registry.entries("container")
                self.assertTrue(entries)
                self.assertEqual({True}, {run.registry.cleared(entry) for entry in entries})
                # Rule M4.2 (the launch ledger): a client that a signal ended lost its answer, so its launch stays unsettled until the cleanup sees its name
                # there and proves it gone.
                self.assertEqual(entries if reply[0] < 0 else [], run.registry.unresolved())

    def test_a_one_off_that_raises_is_the_run_s_to_remove_by_its_name(self) -> None:
        run = self.started()
        host = Host(HELD)
        answer = host.capture

        def broken(args: list[str], **options: Any) -> tuple[int, str, str]:
            if args[:2] == ["docker", "run"]:
                raise RuntimeError("synthetic error after the launch")
            return answer(args, **options)

        with mock.patch.object(host, "capture", broken), self.assertRaises(RuntimeError):
            self.aws_cases(run, host, [WORKLOAD], GRANTS)
        (entry,) = run.registry.entries("container")
        self.assertEqual((True, []), (run.registry.cleared(entry), run.registry.unresolved()))


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class CommandsOfTheHostModes(unittest.TestCase):
    def test_the_text_of_the_runner_gives_the_whole_command_of_each_host_mode_that_starts_the_ingestion_group(self) -> None:
        runner: Any = import_runner("secret_sinks")
        text = str(runner.__doc__)
        given = set(re.findall(r"``(\.venv/bin/python -m tests\.e2e\.secret_sinks host (?:sweep|workload)[^`]*)``", text))
        self.assertEqual({runner.MANAGED_RERUNS["host sweep"], runner.RENEW_RERUNS[True]}, given)
        self.assertRegex(" ".join(text.split()), r"--start-and-stop-group ingestion.*which the owner allows before each run")


@unittest.skipUnless(present("secret_sinks"), ABSENT)
class StartOfTheIngestionGroup(unittest.TestCase):
    """The record says that the group is left running only once the start's process was admitted to run, and goes on saying so when its reply is lost."""

    def limits_after(self, start: str) -> list[str]:
        runner: Any = import_runner("secret_sinks")
        record = sinks_record(runner)

        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="secret_sinks_test_"))).resolve()
        broken = folder / "broken"
        broken.write_bytes(b"\x00 no program of any form\n")
        broken.chmod(0o700)

        class Target:
            name, compose_directory, secrets_directory, project = "live host", "c", "s", "p"
            ports: dict[str, int] = {}

            def capture(self, args: list[str], **_options: Any) -> tuple[int, str, str]:
                if "scripts.stack.groups" not in args:
                    return 0, json.dumps({"status": "ok", "workloads": []}) + "\n", ""
                if start == "no program":
                    launch("no-such-program-of-this-test", [], timeout=30)
                if start == "admitted and cannot start":
                    launch(str(broken), [], timeout=30)
                if start in ("started and stopped", "started and answered"):
                    launch("true", [], timeout=30)
                if start == "started and answered":
                    return 0, "", ""
                raise KeyboardInterrupt

        stack = runner.Stack(cast("Any", Target()), record, [])
        with contextlib.suppress(KeyboardInterrupt):
            runner.start_ingestion_group(stack, record, True)
        return [limit for limit in record.limits if limit == runner.GROUP_LEFT_LIMIT]

    def test_the_limit_follows_the_start_of_the_process(self) -> None:
        for start, count in (
            ("stopped before it started", 0),
            ("no program", 0),
            ("admitted and cannot start", 0),
            ("started and stopped", 1),
            ("started and answered", 1),
        ):
            with self.subTest(start=start):
                self.assertEqual(count, len(self.limits_after(start)))


if __name__ == "__main__":
    unittest.main()

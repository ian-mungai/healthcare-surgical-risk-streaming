"""The steps of the phase 5 host runner (``tests/e2e/bronze_host.py``) that change something: what the run made and may delete, what the cleanup proves, how the
private trunk is tagged, what is saved before a pass is printed, and the order of the stages.

The runner stays untracked, so each test skips when it is not on this machine. No host, no Docker and no AWS access are used: a stand-in for Nessie's API
(``tests/fast/nessie_stand_in.py``, with the delete call and the page forms of the real server) and a stand-in for the host's command line replace them.

Failure modes covered here:

- The cleanup deletes a branch or a folder that the run did not make: a branch of the run's name that was there before the job, a folder that existed, a
  branch that was replaced or moved after the run last took its head, or a container of another run that carries the same label.
- The run's token is taken while a container, folder, branch or tag already carries it, or a container of the run is not recorded at launch.
- The cleanup says a run left nothing behind when it could not look: a failed ``docker ps`` is taken for an empty list, a failed check of the folder is taken
  for a folder that is gone, a list of references that Nessie pages is read in its first page only (the parameter is ``page-token``), or a page that says there
  are more pages and gives no token is taken for the end.
- The containers are still running, or their state is unknown, while branches and the folder are removed, or a bucket check starts one after the last
  inventory.
- The private trunk is tagged without a check of the checked hash and of the four snapshot IDs (an extra Bronze table included), the default-branch rule of the
  shared tag step refuses it, a tag that existed before the run is adopted, the tag is not in the registry before it is posted, or a tag that the run did not
  verify is kept without failing the run.
- A launch whose SSH call timed out or failed is not pending, so both inventories read empty while its container is still starting and the cleanup deletes the
  branches and the folder under it; the wait for it has no fixed deadline, ends before the last attempt's deadline, or ends with a launch unresolved and the
  record still passes; an interrupt that cuts the stamp of the end of the launch's call leaves the old start time, so the wait ends at once.
- A cleanup takes a pending replay container as the run's because a listing shows its name with the run's label, and removes it and reads back clean; or a
  client that a signal ended is taken as the answer of the creation.
- A case file is read before the whole run's object versions are confirmed, or before the Spark workload's own access is proved.
- The rerun of publish, the second full run or the run of the kept values passes although its report of the checks is not a complete passing one.
"""

from __future__ import annotations

import contextlib
import io
import json
import re
import runpy
import shlex
import shutil
import tempfile
import unittest
from collections.abc import Callable, Collection, Iterator
from dataclasses import asdict
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock
from urllib.parse import parse_qs, unquote, urlsplit

from scripts import cleanup_engine
from scripts.ingestion.manifest import ManifestRef
from scripts.sample.candidates import CANDIDATES_FILE, is_development_candidate, read_candidates
from scripts.stack import spark_slot
from scripts.stack.nessie import NessieConflict, NessieError, Reference
from scripts.stack.spark_slot import SLOT_NAME
from scripts.stack.tags import NotOnTrunk, tag_and_record
from tests.e2e import run_record
from tests.fast import run_data, run_minimal, run_registry
from tests.fast.launch_stand_in import launched
from tests.fast.nessie_stand_in import HASH_ONE, HASH_TWO, METADATA, NAMESPACE_ENTRY, StandIn, table_entry
from tests.fast.runner_import import import_runner
from tests.fast.spark_engine import separate_runs
from tests.fast.test_outcome_acceptance import bronze_run
from tests.fast.test_run_registry import inspect_reply
from tests.fast.test_runner_bronze_host import UNPASSED, checks_document, listed_failure

HASH = "a" * 64
CHECKED = "c" * 64
REFERENCE = json.dumps({"bucket": "b", "key": "manifests/x/" + HASH + ".json", "sha256": HASH, "version_id": "v1"})
TABLES = ("numeric_observations", "waveform_seconds", "tracks", "string_events")
SNAPSHOTS = {f"bronze.{name}": 100 + number for number, name in enumerate(TABLES)}
SUFFIX = "ab12cd"
GONE = "gone"


PREFIX = f"p5h_{SUFFIX}"
TRUNK = f"{PREFIX}_trunk"


def runner() -> ModuleType:
    return import_runner("bronze_host")


class HostNessie(StandIn):
    """The stand-in with the delete call, and with an option to take an unknown page parameter as the real server does: it ignores it."""

    def __init__(self, events: list[str]) -> None:
        super().__init__()
        self.events = events
        self.ignores_unknown = False
        self.no_token = False
        # The answer to a read of one reference, as a (type, hash) pair, or GONE for status 404: ``read_as`` for every read of the name, ``read_once`` for the
        # next read of the name only (a list, used in order).
        # An item of ``read_once`` that is None is the true answer. ``read_raw`` is the exact body of every read of one reference.
        self.read_as: dict[str, tuple[str, str] | str] = {}
        self.read_once: dict[str, list[tuple[str, str] | str | None]] = {}
        self.read_raw: dict[str, bytes] = {}

    def page(self, items: list[Any], query: dict[str, list[str]], name: str) -> dict[str, Any]:
        page = super().page(items, query, name)
        if self.no_token and page["hasMore"]:
            page["token"] = None
        return page

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        self.events.append(f"nessie {method}")
        if self.ignores_unknown:
            target = re.sub(r"([?&])pageToken=[^&]*&?", r"\1", target).rstrip("?&")
        if method == "DELETE":
            self.calls.append((method, target))
            name, _, at = unquote(urlsplit(target).path).removeprefix("/api/v2/trees/").partition("@")
            if name not in self.references:
                return self.answer(404, {"errorCode": "REFERENCE_NOT_FOUND", "message": "not found"})
            wanted = parse_qs(urlsplit(target).query).get("type", [""])[0]
            if wanted and self.references[name][0] != wanted:
                return self.answer(400, {"errorCode": "BAD_REQUEST", "message": "wrong kind"})
            if self.references[name][1] != at:
                return self.answer(409, {"errorCode": "REFERENCE_CONFLICT", "message": "moved"})
            del self.references[name]
            return self.answer(200, {})
        status, raw = super().send(method, target, payload)
        return self.named(method, target, status, raw)

    def named(self, method: str, target: str, status: int, raw: bytes) -> tuple[int, bytes]:
        """The answer of the real server's forms: a read of one reference may be made to answer as a tag, with a hash that is not a hash, with status 404 or
        with a body of the test's own (``read_as``, ``read_once`` and ``read_raw``)."""
        path = unquote(urlsplit(target).path).removeprefix("/api/v2")
        if method != "GET" or not path.startswith("/trees/") or path.endswith(("/entries", "/history")):
            return status, raw
        if status != 200:
            return status, raw
        name = path[len("/trees/") :]
        if "/" in name or name not in self.references:
            return status, raw
        if name in self.read_raw:
            return 200, self.read_raw[name]
        queued = self.read_once.get(name)
        answer = queued.pop(0) if queued else self.read_as.get(name)
        if answer is None:
            return status, raw
        if isinstance(answer, str):
            return self.answer(404, {"errorCode": "REFERENCE_NOT_FOUND", "message": f"Named reference '{name}' not found"})
        kind, value = answer
        return self.answer(200, {"reference": {"type": kind, "name": name, "hash": value}})

    def add_trunk(self, snapshots: dict[str, int | None] | None = None) -> None:
        """A private trunk at ``CHECKED`` that holds the four Bronze tables at the given snapshot IDs."""
        held = SNAPSHOTS if snapshots is None else snapshots
        self.history.add(CHECKED)
        self.references[TRUNK] = ("BRANCH", CHECKED)
        self.logs[TRUNK] = [CHECKED, HASH_TWO, HASH_ONE]
        self.entries_at[CHECKED] = [
            {"type": "NAMESPACE", "name": {"elements": ["bronze"]}, "content": {"type": "NAMESPACE", "id": "n2", "elements": ["bronze"]}},
            *[table_entry(name.split("."), snapshot, METADATA) for name, snapshot in held.items()],
        ]


def launch_of(args: list[str]) -> str:
    """The name of the launch that a container's command records: the value of its launch label (a Spark container's Docker name is the one slot's name)."""
    (value,) = [word.split("=", 1)[1] for word in args if word.startswith("p5h_launch=")]
    return value


class FakeTarget:
    """The host's command line as the runner sees it: it answers each command that the cleanup, the folder and the listing use."""

    compose_directory = "/opt/platform/compose"
    secrets_directory = "/opt/platform/secrets"
    project = "platform"

    def __init__(self, events: list[str]) -> None:
        self.events = events
        self.calls: list[list[str]] = []
        self.containers: dict[str, str] = {}
        self.launches: list[str] = []
        self.hang = False
        self.timeouts = 0
        self.start_after = 0
        self.starting: list[list[Any]] = []
        self.folders: set[str] = set()
        self.files: dict[str, str] = {}
        self.replies: dict[str, str] = {}
        self.ps_code = 0
        self.ps_codes: list[int] = []
        # The launches whose container is a Spark one-off, which holds the one slot's name.
        self.spark: set[str] = set()
        self.rm_code = 0
        self.presence_code = 0
        self.remove_code = 0
        self.mkdir_code = 0
        # A mkdir that fails with ``mkdir_code`` after it made the folder, and a folder that another actor makes just before the run's mkdir.
        self.mkdir_takes_effect = False
        self.folder_appears = False

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 180.0) -> tuple[int, str, str]:
        self.calls.append(list(args))
        self.events.append("target " + " ".join(args[:3]))
        self.advance()
        head = args[0]
        engine = self.engine(args)
        if engine is not None:
            return engine
        if head == "docker" and "run" in args and "--name" in args:
            # The SSH process that sends a launch starts here, so the launch counts as pending (``HostStack.launch``).
            launched()
            name = launch_of(args)
            self.launches.append(name)
            if SLOT_NAME in args:
                self.spark.add(name)
            if self.timeouts:
                self.timeouts -= 1
                self.starting.append([name, self.start_after])
                return 255, "", "TimeoutExpired"
            if self.hang:
                self.containers[f"{len(self.launches):064x}"] = name
        if head == "mkdir":
            path = args[-1]
            if self.folder_appears:
                self.folders.add(path)
            if self.mkdir_code:
                if self.mkdir_takes_effect:
                    self.folders.add(path)
                return self.mkdir_code, "", ""
            if "-p" not in args and path in self.folders:
                return 1, "", "File exists"
            self.folders.add(path)
            return 0, "", ""
        if head == "sh" and args[1] == "-c":
            if self.presence_code:
                return self.presence_code, "", ""
            path = shlex.split(args[2])[3]
            return 0, "present\n" if path in self.folders else "absent\n", ""
        if head == "rm":
            if self.remove_code == 0:
                self.folders.discard(args[-1])
            return self.remove_code, "", ""
        if args[:3] == ["docker", "ps", "-a"]:
            self.ps_code = self.ps_codes.pop(0) if self.ps_codes else self.ps_code
            listing = "\n".join(f"{identifier} {name}" for identifier, name in self.containers.items())
            return (self.ps_code, listing, "") if self.ps_code == 0 else (self.ps_code, "", "ssh: timeout")
        if args[:3] == ["docker", "rm", "-f"]:
            if self.rm_code == 0:
                self.containers = {identifier: name for identifier, name in self.containers.items() if identifier not in args}
            return self.rm_code, "", ""
        if head == "docker" and args[1] == "run":
            for script, reply in self.replies.items():
                if script in args:
                    return 0, reply, ""
            return 0, 'LISTING {"digest": "' + "d" * 64 + '", "listed": true}\n', ""
        if head == "cat":
            return 0, self.files.get(args[-1], ""), ""
        return 0, "", ""

    def engine(self, args: list[str]) -> tuple[int, str, str] | None:
        """The calls of the shared cleaner, its read-back and the Spark slot's own removal, or None for any other command."""
        if args[:3] == ["docker", "container", "inspect"]:
            found = args[-1] in self.containers.values() and args[-1] not in self.spark
            return (0, inspect_reply(args[1:], {run_registry.RUN_LABEL: SUFFIX}), "") if found else (1, "", "No such container")
        if args[:3] == ["docker", "ps", "--all"] and "--filter" not in args:
            # The names of every container of the host: a Spark one-off holds the one slot's name.
            return 0, "\n".join(SLOT_NAME if name in self.spark else name for name in self.containers.values()), ""
        if args[:3] == ["docker", "ps", "--all"]:
            wanted = args[args.index("--filter") + 1]
            names = [name for name in self.containers.values() if name.startswith("p5h_")]
            if wanted.startswith("name="):
                names = [name for name in names if wanted == f"name=^/{name}$" and name not in self.spark]
            # Docker ends each listed name with its line break, the last one too.
            return 0, "".join(f"{name}\n" for name in names), ""
        if args[:3] == ["docker", "rm", "--force"]:
            if self.rm_code == 0:
                self.containers = {identifier: name for identifier, name in self.containers.items() if name != args[-1]}
            return self.rm_code, "", ""
        if args[:3] == ["docker", "container", "ls"]:
            held = [identifier for identifier, name in self.containers.items() if name in self.spark]
            return 0, "".join(f"{identifier}|running|{runner().RUN_OWNER}\n" for identifier in held[:1]), ""
        if args[:3] in (["docker", "container", "stop"], ["docker", "container", "rm"]):
            if self.rm_code == 0 and args[2] == "rm":
                self.containers.pop(args[-1], None)
            return self.rm_code, "", ""
        return None

    def advance(self) -> None:
        """A launch whose call timed out starts its container some commands later, as a slow host does."""
        for item in list(self.starting):
            item[1] -= 1
            if item[1] <= 0:
                self.starting.remove(item)
                self.containers[f"{len(self.launches) + 100 + len(self.containers):064x}"] = item[0]
                self.events.append("container started late")

    def finish_starting(self) -> None:
        """The host goes on after the run ended: every container that was still starting is there now."""
        for item in list(self.starting):
            item[1] = 1
        self.advance()

    def write_text(self, path: str, text: str) -> None:
        self.run(["tee", path], stdin=text)


class FakeClock:
    """The clock and the sleep of the stack's wait: a sleep only moves the clock, so no test waits."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.slept: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


class Hosted(unittest.TestCase):
    """A run on the stand-ins, with the folder made, the start of main read and the listing of the bucket kept."""

    def setUp(self) -> None:
        separate_runs(self)
        self.module = runner()
        patcher = mock.patch.object(self.module.HostStack, "health", return_value="healthy")
        patcher.start()
        self.addCleanup(patcher.stop)
        self.events: list[str] = []
        self.nessie = HostNessie(self.events)
        self.target = FakeTarget(self.events)
        record = run_minimal.MinimalRecord(feature="test", slug="bronze_host", rerun="test", sources=(Path(str(self.module.__file__)),))
        self.run_folder = Path(tempfile.mkdtemp(prefix="bronze_host_test_run_"))
        self.addCleanup(shutil.rmtree, self.run_folder, ignore_errors=True)
        self.registry = run_registry.Registry(self.run_folder, SUFFIX)
        stack = self.module.HostStack(self.target, record, self.registry)
        stack.region = "eu-west-1"
        self.time = FakeClock()
        stack.clock, stack.sleep = self.time.clock, self.time.sleep
        # The run's teardown and the slot take the same clock as the stack, as they do on the host (``time.monotonic``).
        engine_time = SimpleNamespace(monotonic=self.time.clock, sleep=self.time.sleep)
        for module in (cleanup_engine, spark_slot):
            self.enterContext(mock.patch.object(module, "time", engine_time))
        pinned = mock.patch.object(self.module, "committed_reference", lambda _: "image@sha256:" + HASH)
        pinned.start()
        self.addCleanup(pinned.stop)
        self.host = self.module.HostRun(stack, self.nessie, record, self.registry, ManifestRef.from_json(REFERENCE), None)
        self.host.main_before = HASH_TWO
        self.host.main_entries_before = [("catalog_proof",), ("catalog_proof", "numbers")]
        self.host.listing_before = "d" * 64
        # The steps of the last cleanup that ran, in order.
        self.ran: list[str] = []
        # The admission's real check on a stand-in table: the release's cases, with the development candidates as its development set.
        candidates = read_candidates(CANDIDATES_FILE)
        development = frozenset(item.case for item in candidates if is_development_candidate(item))
        table = mock.patch.object(run_data, "pinned_cases", lambda _path: (frozenset(range(1, 6389)), development))
        table.start()
        self.addCleanup(table.stop)

    def cleaned(self) -> tuple[bool, str]:
        """The teardown's steps and then the read-back, as ``run_minimal`` takes them: whether every check and the read-back held, and the names of those that
        did not."""
        failed: list[str] = []
        ran = self.ran

        def take(name: str, action: Any, check: bool) -> bool:
            ran.append(name)
            try:
                held = action() is True
            except Exception:
                held = False
            if check and not held:
                failed.append(name)
            return held

        steps = SimpleNamespace(check=lambda name, action: take(name, action, True), remove=lambda name, action: take(name, action, False))
        self.module.remove_everything(self.host, steps)
        take(run_minimal.READ_BACK, lambda: self.module.HostCleaner(self.host.stack, self.nessie).read_back(self.host.kept), True)
        return not failed, ", ".join(failed)

    def branches(self) -> list[str]:
        """The branches whose head the run took."""
        return [entry.name for entry in self.registry.entries("branch") if self.registry.hash_of(entry) is not None]

    def made_folder(self) -> None:
        self.assertEqual("", self.host.stack.reserve())

    def launched(self, name: str | None = None, *, identifier: str = "0123456789ab" * 5 + "cdef") -> str:
        """A container that this run launched, whose launch answered 0, and that is still there: its name is recorded in the stack, the registry holds the
        proof of its creation, and the host lists it."""
        name = name or self.host.stack.launch_name()
        if name not in self.host.stack.launched:
            self.host.stack.launched.append(name)
        if name not in [entry.name for entry in self.registry.entries("container")]:
            self.registry.created(self.registry.add("container", name))
        self.target.containers[identifier] = name
        return name

    def references(self) -> list[str]:
        return sorted(self.nessie.references)


class Ownership(Hosted):
    def test_a_name_that_exists_before_the_job_is_refused(self) -> None:
        self.nessie.references[f"{PREFIX}_a"] = ("BRANCH", HASH_ONE)
        with self.assertRaises(self.module.Refusal) as caught:
            self.host.fresh("a")
        self.assertEqual("name_taken", caught.exception.code)

    def test_a_fresh_name_is_not_the_runs_until_the_job_names_the_hash_that_nessie_holds(self) -> None:
        name = self.host.fresh("a")
        self.assertEqual(f"{PREFIX}_a", name)
        self.assertEqual([], self.branches())
        self.assertFalse(self.host.adopt(name, CHECKED, code=0))
        self.nessie.references[name] = ("BRANCH", HASH_ONE)
        self.assertFalse(self.host.adopt(name, CHECKED, code=0))
        self.assertFalse(self.host.adopt(name, None, code=0))
        self.assertEqual([], self.branches())
        self.assertTrue(self.host.adopt(name, HASH_ONE, code=0))
        self.assertEqual(([name], HASH_ONE), (self.branches(), self.host.head_of(name)))

    def test_a_reply_of_a_job_that_a_signal_or_a_lost_connection_ended_adopts_nothing(self) -> None:
        # The reply names the hash that Nessie holds, but a signal exit or an SSH exit 255 is no answer of the job: the branch stays unresolved.
        for code in (-15, -9, 255):
            with self.subTest(code=code):
                self.setUp()
                name = self.host.fresh("a")
                self.nessie.references[name] = ("BRANCH", HASH_ONE)
                self.assertFalse(self.host.adopt(name, HASH_ONE, code=code))
                self.assertEqual([], self.branches())
                self.assertTrue(self.host.adopt(name, HASH_ONE, code=1))

    def test_a_name_that_was_not_checked_as_free_is_never_adopted(self) -> None:
        self.nessie.references[f"{PREFIX}_a"] = ("BRANCH", HASH_ONE)
        self.assertFalse(self.host.adopt(f"{PREFIX}_a", HASH_ONE, code=0))
        self.assertEqual([], self.registry.entries("branch"))

    def test_a_branch_that_a_job_did_not_make_is_not_deleted_and_the_cleanup_reports_it(self) -> None:
        self.made_folder()
        planted = f"{PREFIX}_a"
        self.nessie.references[planted] = ("BRANCH", HASH_ONE)
        self.host.fresh("b")
        passed, text = self.cleaned()
        self.assertIn(planted, self.references())
        self.assertFalse(passed)
        self.assertIn(run_minimal.READ_BACK, text)

    def test_a_branch_that_exists_when_the_run_creates_it_is_a_conflict_and_not_the_runs(self) -> None:
        self.nessie.references[f"{PREFIX}_kept"] = ("BRANCH", HASH_ONE)
        with self.assertRaises(NessieConflict):
            self.host.branch("kept", "main")
        self.assertEqual([], self.branches())

    def test_a_branch_that_the_run_creates_is_the_runs(self) -> None:
        name = self.host.branch("kept", "main")
        self.assertEqual([name], self.branches())
        self.assertIn(name, self.references())

    def test_the_folder_is_made_without_parents_and_an_existing_one_is_refused_before_any_make(self) -> None:
        self.target.folders.add(self.host.stack.folder)
        self.assertEqual("folder_exists", self.host.stack.reserve())
        self.assertFalse(self.host.stack.folder_made)
        self.assertFalse([call for call in self.target.calls if call[0] == "mkdir"])

    def test_the_folder_of_a_free_token_is_made_without_parents(self) -> None:
        self.assertEqual("", self.host.stack.reserve())
        made = [call for call in self.target.calls if call[0] == "mkdir"]
        self.assertTrue(made)
        self.assertTrue(all("-p" not in call for call in made))

    def test_a_folder_that_appears_after_the_check_is_refused_by_the_make_and_is_not_the_runs(self) -> None:
        original = self.target.run

        def racing(args: list[str], **options: Any) -> tuple[int, str, str]:
            if args[0] == "mkdir":
                self.target.folders.add(args[-1])
            return original(args, **options)

        self.target.run = racing  # type: ignore[method-assign]
        self.assertEqual("folder_not_made", self.host.stack.reserve())
        self.assertFalse(self.host.stack.folder_made)

    def test_a_folder_that_the_run_did_not_make_is_not_removed(self) -> None:
        self.target.folders.add(self.host.stack.folder)
        self.host.stack.reserve()
        self.cleaned()
        self.assertIn(self.host.stack.folder, self.target.folders)
        self.assertFalse([call for call in self.target.calls if call[0] == "rm"])

    def test_a_failed_make_is_not_a_folder_of_the_run(self) -> None:
        self.target.mkdir_code = 255
        self.assertEqual("folder_not_made", self.host.stack.reserve())
        self.assertFalse(self.host.stack.folder_made)


class CleanupProof(Hosted):
    def test_a_main_that_nessie_answers_as_a_tag_is_not_proved_unmoved_and_one_with_a_hash_that_is_not_a_hash_is_refused(self) -> None:
        self.assertTrue(self.module.prove_main(self.host))
        self.nessie.read_as["main"] = ("TAG", HASH_TWO)
        self.assertFalse(self.module.prove_main(self.host))
        self.host.main_before = "invalid"
        self.nessie.read_as["main"] = ("BRANCH", "invalid")
        with self.assertRaises(NessieError):
            self.module.prove_main(self.host)

    def setUp(self) -> None:
        super().setUp()
        self.made_folder()
        self.host.branch("trunk", "main")
        self.host.branch("b", "main")
        self.launched()

    def test_everything_that_the_run_made_is_removed_and_proved(self) -> None:
        passed, text = self.cleaned()
        self.assertTrue(passed, text)
        self.assertEqual([], [name for name in self.references() if name.startswith(PREFIX)])
        self.assertEqual({}, self.target.containers)
        self.assertNotIn(self.host.stack.folder, self.target.folders)

    def test_the_containers_are_stopped_and_checked_before_a_branch_or_the_folder_is_removed(self) -> None:
        self.cleaned()
        removed = next(number for number, event in enumerate(self.events) if event.startswith("target docker rm"))
        deleted = next(number for number, event in enumerate(self.events) if event == "nessie DELETE")
        folder = next(number for number, event in enumerate(self.events) if event.startswith("target rm"))
        listed_after = [number for number, event in enumerate(self.events) if event.startswith("target docker ps") and number > removed]
        self.assertTrue(listed_after)
        self.assertLess(listed_after[0], deleted)
        self.assertLess(removed, deleted)
        self.assertLess(removed, folder)

    def test_a_failed_container_listing_is_a_failure_and_not_an_empty_list(self) -> None:
        self.target.ps_code = 255
        passed, text = self.cleaned()
        self.assertFalse(passed)
        self.assertIn(self.module.STEP_CONTAINERS, text)

    def test_a_container_that_cannot_be_removed_is_a_failure(self) -> None:
        self.target.rm_code = 1
        passed, text = self.cleaned()
        self.assertFalse(passed)
        self.assertIn(self.module.STEP_CONTAINERS, text)

    def test_a_failed_check_of_the_folder_is_a_failure_and_not_a_folder_that_is_gone(self) -> None:
        self.target.presence_code = 255
        passed, text = self.cleaned()
        self.assertFalse(passed)
        self.assertIn(self.module.STEP_FOLDER, text)

    def test_a_folder_that_cannot_be_removed_is_a_failure(self) -> None:
        self.target.remove_code = 1
        passed, _ = self.cleaned()
        self.assertFalse(passed)

    def test_a_reference_of_the_run_on_a_later_page_is_found(self) -> None:
        self.nessie.ignores_unknown = True
        for name in ("a1", "a2"):
            self.nessie.references[name] = ("BRANCH", HASH_ONE)
        stray = f"{PREFIX}_zz"
        self.nessie.references[stray] = ("BRANCH", HASH_ONE)
        passed, text = self.cleaned()
        self.assertFalse(passed)
        self.assertEqual(run_minimal.READ_BACK, text)

    def test_every_page_of_the_references_is_read_with_the_servers_page_parameter(self) -> None:
        self.nessie.ignores_unknown = True
        for name in ("a1", "a2", "a3"):
            self.nessie.references[name] = ("BRANCH", HASH_ONE)
        self.assertEqual(sorted(self.nessie.references), sorted(self.host.references()))

    def test_a_page_that_says_there_are_more_and_gives_no_token_is_a_failure(self) -> None:
        self.nessie.no_token = True
        for name in ("a1", "a2", "a3"):
            self.nessie.references[name] = ("BRANCH", HASH_ONE)
        passed, text = self.cleaned()
        self.assertFalse(passed)
        self.assertIn(run_minimal.READ_BACK, text)

    def test_a_branch_that_cannot_be_deleted_is_a_failure(self) -> None:
        with mock.patch.object(self.nessie, "delete_reference", side_effect=NessieError("refused", status=500)):
            passed, text = self.cleaned()
        self.assertFalse(passed)
        self.assertEqual(run_minimal.READ_BACK, text)

    def test_a_bucket_listing_that_cannot_be_read_is_a_failure(self) -> None:
        self.host.listing_before = ""
        passed, _ = self.cleaned()
        self.assertFalse(passed)

    def test_a_bucket_listing_that_changed_is_a_failure(self) -> None:
        self.host.listing_before = "e" * 64
        passed, _ = self.cleaned()
        self.assertFalse(passed)

    def test_a_cleanup_step_that_stops_does_not_skip_the_proofs_after_it(self) -> None:
        self.target.ps_code = 255
        _, text = self.cleaned()
        self.assertTrue({self.module.STEP_TAG, self.module.STEP_MAIN, self.module.STEP_SERVICES} <= set(self.ran))
        self.assertNotIn(self.module.STEP_MAIN, text)

    def test_a_verified_tag_that_is_missing_is_a_failure(self) -> None:
        entry = self.host.claim("tag", self.host.tag)
        self.registry.confirm(entry, CHECKED)
        self.host.kept.append(entry)
        passed, text = self.cleaned()
        self.assertFalse(passed)
        self.assertIn(self.module.STEP_TAG, text)


class Reservation(Hosted):
    """The run's token is reserved exclusively before anything starts, and the run removes only what it recorded."""

    def test_a_container_that_carries_the_token_refuses_the_reservation_and_nothing_is_made(self) -> None:
        self.target.containers["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"] = "someone_else"
        self.assertEqual("containers_in_use", self.host.reserve())
        self.assertEqual(set(), self.target.folders)
        self.assertFalse([call for call in self.target.calls if call[0] == "mkdir"])

    def test_a_failed_container_listing_refuses_the_reservation(self) -> None:
        self.target.ps_code = 255
        self.assertEqual("containers_unknown", self.host.reserve())
        self.assertFalse([call for call in self.target.calls if call[0] == "mkdir"])

    def test_a_folder_that_exists_refuses_the_reservation(self) -> None:
        self.target.folders.add(self.host.stack.folder)
        self.assertEqual("folder_exists", self.host.reserve())
        self.assertFalse([call for call in self.target.calls if call[0] == "mkdir"])

    def test_a_folder_that_cannot_be_checked_refuses_the_reservation(self) -> None:
        self.target.presence_code = 255
        self.assertEqual("folder_unknown", self.host.reserve())

    def test_a_branch_or_tag_that_carries_the_token_refuses_the_reservation_before_the_folder(self) -> None:
        for name in (f"{PREFIX}_x", f"run-{PREFIX}"):
            with self.subTest(name=name):
                self.nessie.references[name] = ("BRANCH", HASH_ONE)
                self.assertEqual("references_in_use", self.host.reserve())
                self.assertEqual(set(), self.target.folders)
                del self.nessie.references[name]

    def test_a_mkdir_that_took_effect_and_answered_255_leaves_the_folder_to_the_run_s_cleanup_and_never_a_clean_answer_with_it_there(self) -> None:
        self.target.mkdir_code, self.target.mkdir_takes_effect = 255, True
        self.assertEqual("folder_not_made", self.host.reserve())
        self.target.remove_code = 1
        passed, text = self.cleaned()
        self.assertFalse(passed, text)
        self.assertIn(run_minimal.READ_BACK, text)
        self.target.remove_code = 0
        self.ran.clear()
        _, text = self.cleaned()
        self.assertNotIn(self.host.stack.folder, self.target.folders)
        # The listing of the bucket needs the out folder of a whole reservation, so its step still fails; the folder and the read-back hold.
        self.assertEqual(self.module.STEP_LISTING, text)

    def test_a_full_disk_after_a_refused_mkdir_gives_no_right_to_remove_the_folder_that_is_there(self) -> None:
        self.target.mkdir_code, self.target.folder_appears = 1, True
        real = run_registry.append_line

        def full_after_the_entry(path: Path, document: dict[str, object]) -> None:
            if path.name == run_registry.REGISTRY_FILE and document.get("event") != "add":
                raise OSError("No space left on device")
            real(path, document)

        with mock.patch.object(run_registry, "append_line", full_after_the_entry), contextlib.suppress(OSError):
            self.host.reserve()
        self.cleaned()
        self.assertIn(self.host.stack.folder, self.target.folders)
        self.assertFalse([call for call in self.target.calls if call[0] == "rm"])

    def test_a_stop_as_the_host_refuses_a_mkdir_gives_no_right_to_remove_the_folder_that_is_there(self) -> None:
        self.target.mkdir_code, self.target.folder_appears = 1, True
        original = self.target.run

        def stopped_after_the_answer(args: list[str], **options: Any) -> tuple[int, str, str]:
            answer = original(args, **options)
            if args[0] == "mkdir":
                raise KeyboardInterrupt
            return answer

        self.target.run = stopped_after_the_answer  # type: ignore[method-assign]
        with self.assertRaises(KeyboardInterrupt):
            self.host.reserve()
        self.target.run = original  # type: ignore[method-assign]
        self.cleaned()
        self.assertIn(self.host.stack.folder, self.target.folders)
        self.assertFalse([call for call in self.target.calls if call[0] == "rm"])

    def test_a_mkdir_that_answered_255_and_left_no_folder_gives_no_right_to_remove_one_that_appears_later(self) -> None:
        self.target.mkdir_code = 255
        self.assertEqual("folder_not_made", self.host.reserve())
        self.target.folders.add(self.host.stack.folder)
        passed, text = self.cleaned()
        self.assertIn(self.host.stack.folder, self.target.folders)
        self.assertFalse([call for call in self.target.calls if call[0] == "rm"])
        self.assertFalse(passed, text)
        self.assertIn(run_minimal.READ_BACK, text)

    def test_a_mkdir_that_the_host_refused_gives_no_right_to_remove_the_folder_that_is_there(self) -> None:
        self.target.mkdir_code, self.target.folder_appears = 1, True
        self.assertEqual("folder_not_made", self.host.reserve())
        passed, text = self.cleaned()
        self.assertIn(self.host.stack.folder, self.target.folders)
        self.assertFalse([call for call in self.target.calls if call[0] == "rm"])
        (entry,) = self.registry.entries("folder")
        self.assertFalse(self.registry.owns(entry))
        self.assertFalse(passed, text)
        self.assertIn(run_minimal.READ_BACK, text)

    def test_the_folder_is_made_last_after_the_containers_the_folders_and_the_references_were_checked(self) -> None:
        self.assertEqual("", self.host.reserve())
        self.assertIn(self.host.stack.folder, self.target.folders)
        checked = next(number for number, event in enumerate(self.events) if event.startswith("target docker ps"))
        listed = next(number for number, event in enumerate(self.events) if event == "nessie GET")
        made = next(number for number, event in enumerate(self.events) if event.startswith("target mkdir"))
        self.assertLess(listed, made)
        self.assertLess(checked, made)

    def test_a_run_refused_for_its_folder_removes_no_container_of_another_run(self) -> None:
        self.target.containers["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"] = "other_runs_job"
        self.target.folders.add(self.host.stack.folder)
        self.assertEqual("containers_in_use", self.host.reserve())
        passed, text = self.cleaned()
        self.assertIn("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", self.target.containers)
        self.assertFalse([call for call in self.target.calls if call[:2] == ["docker", "rm"]])
        self.assertIn(self.host.stack.folder, self.target.folders)
        self.assertFalse([call for call in self.target.calls if call[0] == "tee" or call[:2] == ["docker", "run"]])
        self.assertFalse(passed)
        self.assertIn(self.module.STEP_CONTAINERS, text)
        self.assertNotIn("other_runs_job", text)

    def test_only_a_container_that_the_run_launched_is_removed(self) -> None:
        self.made_folder()
        mine = self.launched(identifier="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        self.target.containers["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"] = "other_runs_job"
        passed, text = self.cleaned()
        self.assertNotIn("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", self.target.containers)
        self.assertEqual({"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb": "other_runs_job"}, self.target.containers)
        removed = [call for call in self.target.calls if call[:2] == ["docker", "rm"]]
        self.assertIn(["docker", "rm", "--force", "--volumes", mine], removed)
        registered = {entry.name for entry in self.registry.entries("container")}
        self.assertEqual([], [call for call in removed if call[-1] not in registered], "a removal named something the run did not register")
        self.assertFalse(passed)
        self.assertIn(self.module.STEP_CONTAINERS, text)
        self.assertNotIn("other_runs_job", text)
        self.assertTrue(mine)

    def test_a_replay_launch_that_answered_255_after_its_create_is_removed_by_its_exact_name(self) -> None:
        """Reviewer case (design M4): the replay container's launch-unique name was read free right before its launch, so what stands under that name after
        an exit 255 is the run's; the one cleanup removes it by that exact name and reads it back absent."""
        self.made_folder()
        self.target.timeouts, self.target.start_after = 1, 1
        self.assertEqual(255, self.host.stack.replay(["/out/y.py"], replay_access=False)[0])
        (entry,) = self.registry.entries("container")
        self.target.finish_starting()
        self.assertIn(entry.name, self.target.containers.values())
        self.cleaned()
        self.assertNotIn(entry.name, self.target.containers.values())
        self.assertIn(["docker", "rm", "--force", "--volumes", entry.name], self.target.calls)

    def test_a_replay_launch_runs_under_a_launch_unique_name_that_a_read_showed_free(self) -> None:
        self.made_folder()
        self.host.stack.replay(["/out/y.py"], replay_access=False)
        (entry,) = self.registry.entries("container")
        self.assertRegex(entry.name, rf"^p5h_c1-{SUFFIX}-[0-9a-f]{{8}}$")
        self.assertTrue(self.registry.cleared(entry))
        sent = next(index for index, call in enumerate(self.target.calls) if call[:2] == ["docker", "run"] and entry.name in call)
        self.assertIn(["docker", "container", "inspect", "--format", "{{json .Config.Labels}}", entry.name], self.target.calls[:sent])

    def test_the_name_of_a_launch_is_recorded_before_the_command_is_sent_and_is_in_it(self) -> None:
        seen: list[tuple[list[str], list[str]]] = []
        original = self.target.run

        def spy(args: list[str], **options: Any) -> tuple[int, str, str]:
            if "--name" in args:
                seen.append((list(self.host.stack.launched), args))
            return original(args, **options)

        self.target.run = spy  # type: ignore[method-assign]
        self.host.stack.spark(["/out/x.py"])
        self.host.stack.replay(["/out/y.py"], replay_access=False)
        self.assertEqual(2, len(seen))
        for number, (recorded, args) in enumerate(seen, start=1):
            name = launch_of(args)
            self.assertEqual(number, len(recorded))
            self.assertEqual(name, recorded[-1])
            self.assertRegex(name, rf"^p5h_c{number}-{SUFFIX}-[0-9a-f]{{8}}$", "a launch-unique name (design M4)")
        self.assertEqual(2, len(set(self.host.stack.launched)))


class JobReceipts(Hosted):
    """A job that moved a branch of the run is taken at its new head only when it printed its own fixed line, exactly."""

    def setUp(self) -> None:
        super().setUp()
        self.made_folder()
        self.moved = "7" * 64
        self.nessie.history.add(self.moved)
        self.nessie.entries_at[self.moved] = [NAMESPACE_ENTRY]

    def printing(self, text: str) -> Any:
        """A Spark one-off that moves the branches that it writes to and prints ``text``, with exit 0."""

        def spark(arguments: list[str], **_: Any) -> tuple[int, str, str, float]:
            if arguments[0] == "/out/helper.py":
                self.nessie.references[arguments[arguments.index("--branch") + 1]] = ("BRANCH", self.moved)
            if arguments[0] == "/out/plant.py":
                for name in json.loads(arguments[1]):
                    self.nessie.references[name] = ("BRANCH", self.moved)
            return 0, text, "", 0.0

        return spark

    def test_a_clinical_edit_that_printed_no_edited_line_does_not_replace_the_head(self) -> None:
        for text in ("", "not edited\n", "edited rows\n", "edited\nedited\n"):
            with self.subTest(text=text):
                self.setUp()
                source = self.host.branch("cl_a", "main")
                with mock.patch.object(self.host.stack, "spark", side_effect=self.printing(text)):
                    planted, code, edited = self.module.plant_clinical(self.host, "null_key_clinical", source, "delete from t")
                self.assertEqual((0, False), (code, edited))
                self.assertEqual(HASH_TWO, self.host.head_of(planted))

    def test_a_clinical_fault_whose_edit_printed_no_edited_line_fails_its_case(self) -> None:
        for text, failing in (("edited\n", []), ("", list(self.module.CLINICAL_FAULT_CASES.values()))):
            with self.subTest(text=text):
                self.setUp()
                self.assertEqual(failing, self.clinical_failures(text))

    def clinical_failures(self, edit_text: str, lie: str = "") -> list[str]:
        """The failed checks of the clinical and laboratory stage with the job and its checks stood in, each helper edit printing ``edit_text``. ``lie`` is
        "write/tag" or "write/maintag" (right after the run took the written branch, Nessie answers the branch, or main, once as a tag at the hash that it
        holds) or "verify/tag" or "verify/maintag" (the same, once, right after the first planted fault's verify)."""
        module, host = self.module, self.host
        control = f"{PREFIX}_cl_a"
        kind, _, subject = lie.partition("/")
        tag_of = {"tag": control, "maintag": "main"}.get(subject, "")
        host.source_hash = HASH_ONE
        host.cases = [908]
        written = "6" * 64
        self.nessie.history.add(written)
        self.nessie.entries_at[written] = [NAMESPACE_ENTRY]

        def answer_once_as_a_tag() -> None:
            held = self.nessie.references[tag_of][1] if tag_of else ""
            if tag_of:
                self.nessie.read_once[tag_of] = [("TAG", held)]

        real_adopt = host.adopt

        def adopt(name: str, reported: object, *, code: int) -> bool:
            made: bool = real_adopt(name, reported, code=code)
            if kind == "write":
                answer_once_as_a_tag()
            return made

        def sealed_job(run: Any, command: str, branch: str, extra: list[str]) -> tuple[int, dict[str, Any], float]:
            if command == "write":
                self.nessie.references[branch] = ("BRANCH", written)
                tables = {name: {"bronze_snapshot_id": 5, "source_snapshot_id": 5} for name in module.clinical_lab.TABLE_NAMES}
                return 0, {"passed": True, "source_hash": HASH_ONE, "branch_hash": written, "tables": tables}, 0.0
            fault = next((name for name in module.CLINICAL_FAULTS if branch.endswith(f"_cl_{name}")), "")
            if kind == "verify" and fault == next(iter(module.CLINICAL_FAULTS)):
                answer_once_as_a_tag()
            return (1 if fault else 0), {"fault": fault, "passed": not fault}, 0.0

        def failed_checks(result: dict[str, Any]) -> set[Any]:
            fault = result.get("fault")
            return set(module.clinical_lab.FAULTS[fault][1]) if fault else set()

        with (
            mock.patch.object(host, "adopt", adopt),
            mock.patch.object(module, "sealed_job", sealed_job),
            mock.patch.object(module, "verify_problem", return_value=None),
            mock.patch.object(module.clinical_lab, "failed_checks", failed_checks),
            mock.patch.object(host, "snapshot", return_value=5),
            mock.patch.object(host.stack, "spark", side_effect=self.printing(edit_text)),
        ):
            module.stage_clinical(host)
        return [item.case for item in host.record.observations if not item.passed]

    def test_planted_rows_whose_line_is_not_the_exact_receipt_confirm_no_head(self) -> None:
        for text in ("PLANT []\n", "PLANT nothing\n", "PLANT\n", ""):
            with self.subTest(text=text):
                self.setUp()
                self.host.trunk = self.host.branch("trunk", "main")
                self.host.start_hash = HASH_TWO
                source = self.host.branch("a", "main")
                with mock.patch.object(self.host.stack, "spark", side_effect=self.printing(text)):
                    self.module.plant_rows(self.host, source, HASH_TWO)
                self.assertEqual(HASH_TWO, self.host.head_of(self.host.name("kept")))
                self.assertEqual(["planted rows"], [item.case for item in self.host.record.observations if not item.passed])

    def test_a_clinical_branch_or_main_that_nessie_answers_as_a_tag_at_its_hash_fails_the_case_that_reads_it(self) -> None:
        write = "clinical and laboratory: write on a private branch"
        first_fault = self.module.CLINICAL_FAULT_CASES[next(iter(self.module.CLINICAL_FAULTS))]
        for lie, failing in (("write/tag", [write]), ("write/maintag", [write]), ("verify/tag", [first_fault]), ("verify/maintag", [first_fault])):
            with self.subTest(lie=lie):
                self.setUp()
                self.assertEqual(failing, self.clinical_failures("edited\n", lie))

    def test_the_kept_counts_of_a_program_that_failed_are_not_used(self) -> None:
        self.host.trunk = self.host.branch("trunk", "main")
        self.host.start_hash = HASH_TWO
        source = self.host.branch("a", "main")
        printed: list[int] = []

        def spark(arguments: list[str], **_: Any) -> tuple[int, str, str, float]:
            if arguments[0] == "/out/plant.py":
                return 0, "PLANT " + json.dumps(sorted(json.loads(arguments[1]))) + "\n", "", 0.0
            if arguments[0] == "/out/kept.py":
                printed.append(1)
                return 1, "KEPT " + json.dumps(dict.fromkeys(("high", "nan", "negative", "wave"), len(printed))) + "\n", "", 0.0
            return 0, "", "", 0.0

        published = {
            "passed": True,
            "checked_hash": HASH_TWO,
            "publication": {"status": "published", "published_hash": HASH_TWO, "blocked_by": []},
            "checks": checks_document(),
        }
        with (
            mock.patch.object(self.host.stack, "spark", side_effect=spark),
            mock.patch.object(self.host.stack, "publish_job", return_value=(0, published)),
            mock.patch.object(self.host, "published"),
        ):
            self.module.plant_rows(self.host, source, HASH_TWO)
        self.assertEqual(2, len(printed))
        kept = "published values that are noisy or outside any physiological range"
        self.assertEqual([False], [item.passed for item in self.host.record.observations if item.case == kept])


class UnvalidatedReplies(Hosted):
    """A reply of the sealed job is judged in memory: nothing of one that is not in its closed form is written to disk."""

    def test_no_file_ever_holds_a_result_that_was_not_validated(self) -> None:
        self.made_folder()
        marker = "".join(("reply", "-5c1d"))
        written: list[str] = []
        real = Path.write_text

        def spy(path: Path, data: str, *arguments: Any, **options: Any) -> int:
            written.append(data)
            return real(path, data, *arguments, **options)

        original = self.target.run

        def run(args: list[str], **options: Any) -> tuple[int, str, str]:
            if args[0] == "cat":
                return 0, json.dumps({"job": marker}), ""
            return original(args, **options)

        self.target.run = run  # type: ignore[method-assign]
        with (
            mock.patch.object(Path, "write_text", spy),
            mock.patch.object(self.host.stack, "spark", return_value=(0, "", "", 0.0)),
            self.assertRaises(RuntimeError),
        ):
            self.module.sealed_job(self.host, "write", f"{PREFIX}_cl_a", [])
        self.assertEqual([], [data for data in written if marker in data])
        self.assertEqual([], [path for path in self.run_folder.rglob("*") if path.is_file() and marker in path.read_text()])


class UncheckedTransfers(Hosted):
    """A file that the run reads from the host is parsed only when the transfer that brought it exited 0, whatever its output holds."""

    def transfers_end_255(self, name: str, output: str) -> None:
        """The ``cat`` of a file whose name ends in ``name`` brings ``output`` and then loses its connection."""
        original = self.target.run

        def run(args: list[str], **options: Any) -> tuple[int, str, str]:
            if args[0] == "cat" and args[-1].endswith(name):
                self.target.calls.append(list(args))
                return 255, output, "ssh: connection reset"
            return original(args, **options)

        self.target.run = run  # type: ignore[method-assign]

    def test_a_passing_result_from_a_transfer_that_exited_255_is_never_parsed(self) -> None:
        self.made_folder()
        status, document = bronze_run("write")
        self.assertEqual((0, True), (status, document["passed"]))
        self.host.source_hash = document["source_hash"]
        parsed: list[str] = []
        real = self.module.read_result_text

        def spy(text: str) -> Any:
            parsed.append(text)
            return real(text)

        with mock.patch.object(self.host.stack, "spark", return_value=(0, "", "", 0.0)), mock.patch.object(self.module, "read_result_text", spy):
            self.target.files[""] = ""
            original = self.target.run

            def whole(args: list[str], **options: Any) -> tuple[int, str, str]:
                return (0, json.dumps(document), "") if args[0] == "cat" else original(args, **options)

            self.target.run = whole  # type: ignore[method-assign]
            self.assertEqual((0, document), self.module.sealed_job(self.host, "write", document["branch"], [])[:2])
            parsed.clear()
            self.target.run = original  # type: ignore[method-assign]
            self.transfers_end_255("result.json", json.dumps(document))
            with self.assertRaises(RuntimeError):
                self.module.sealed_job(self.host, "write", document["branch"], [])
        self.assertEqual([], parsed)

    def test_the_bound_versions_of_a_transfer_that_exited_255_are_not_used(self) -> None:
        self.host.cases = [908, 1147]
        self.target.replies["download"] = 'FETCH {"problem": null, "cases": [908, 1147]}\n'
        self.made_folder()
        self.transfers_end_255("versions.json", json.dumps({"0908": ["v1", HASH], "1147": ["v2", HASH]}))
        self.assertNotEqual("", self.module.stage_download(self.host))
        self.assertEqual({}, self.host.versions)

    def test_the_settings_and_the_configuration_of_a_read_that_failed_are_not_used(self) -> None:
        settings = "AWS_REGION=eu-west-1\n"
        configuration = json.dumps({"warehouse": "s3://bucket-x/warehouse/"})
        for failing, flag in (("host.env", "region set"), ("config", "warehouse location set")):
            with self.subTest(failing=failing):
                self.setUp()
                self.made_folder()
                self.host.stack.region = ""

                def read(arguments: tuple[str, ...], failing: str = failing) -> tuple[int, str]:
                    return (1 if failing == "config" else 0), configuration

                if failing == "host.env":
                    self.transfers_end_255("host.env", settings)
                else:
                    self.target.files[f"{self.module.REMOTE_COMPOSE}/host.env"] = settings
                with (
                    mock.patch.object(self.host.stack, "compose_out", side_effect=lambda *words, **_: read(words)),
                    mock.patch.object(self.module, "configured_warehouse_location", return_value="s3://bucket-x/warehouse/"),
                    mock.patch.object(self.module.proof, "spark_image_state", return_value=(True, True)),
                ):
                    self.assertFalse(self.module.stage_stack(self.host))
                self.assertFalse(self.host.record.observations[-1].values["flags"][flag])


class CompareAndDelete(Hosted):
    """A branch is deleted only at the head that the run last confirmed, so a replacement of that name is never removed."""

    def setUp(self) -> None:
        super().setUp()
        self.made_folder()

    def deletes(self) -> list[str]:
        return [target for method, target in self.nessie.calls if method == "DELETE"]

    def test_a_branch_recreated_at_another_hash_is_kept_and_reported(self) -> None:
        name = self.host.branch("kept", "main")
        self.nessie.references[name] = ("BRANCH", HASH_ONE)
        passed, text = self.cleaned()
        self.assertEqual(("BRANCH", HASH_ONE), self.nessie.references[name])
        self.assertFalse(passed)
        self.assertIn(run_minimal.READ_BACK, text)

    def test_the_delete_names_the_hash_that_the_run_last_took_and_a_moved_branch_gets_no_delete(self) -> None:
        kept = self.host.branch("kept", "main")
        self.nessie.references[kept] = ("BRANCH", HASH_ONE)
        other = self.host.branch("base_b", "main")
        self.cleaned()
        self.assertTrue(any(f"{other}@{HASH_TWO}" in target for target in self.deletes()))
        self.assertFalse(any(kept in target for target in self.deletes()))

    def test_a_branch_that_the_run_moved_and_confirmed_is_deleted(self) -> None:
        name = self.host.branch("kept", "main")
        self.nessie.references[name] = ("BRANCH", HASH_ONE)
        self.host.confirm(name)
        passed, text = self.cleaned()
        self.assertNotIn(name, self.nessie.references)
        self.assertTrue(passed, text)

    def test_a_branch_that_a_job_made_is_confirmed_at_the_hash_that_nessie_holds(self) -> None:
        name = self.host.fresh("a")
        self.nessie.references[name] = ("BRANCH", HASH_ONE)
        self.assertTrue(self.host.adopt(name, HASH_ONE, code=0))
        self.assertEqual(HASH_ONE, self.host.head_of(name))

    def test_a_branch_that_the_run_did_not_make_cannot_be_confirmed(self) -> None:
        with self.assertRaises(ValueError):
            self.host.confirm("main")

    def test_a_head_is_taken_from_a_publication_only_when_it_published_and_names_a_hash(self) -> None:
        name = self.host.branch("kept", "main")
        self.host.published(name, {"publication": {"status": "blocked", "published_hash": HASH_ONE}})
        with self.assertRaises(NessieError):
            self.host.published(name, {"publication": {"status": "published", "published_hash": "not a hash"}})
        self.assertEqual(HASH_TWO, self.host.head_of(name))
        self.host.published(name, {"publication": {"status": "published", "published_hash": HASH_ONE}})
        self.assertEqual(HASH_ONE, self.host.head_of(name))

    def test_a_tag_that_took_the_place_of_a_branch_is_not_deleted(self) -> None:
        name = self.host.branch("kept", "main")
        self.nessie.references[name] = ("TAG", HASH_TWO)
        passed, _ = self.cleaned()
        self.assertEqual(("TAG", HASH_TWO), self.nessie.references[name])
        self.assertFalse(passed)

    def test_a_branch_that_is_already_gone_is_not_a_failure(self) -> None:
        name = self.host.branch("kept", "main")
        del self.nessie.references[name]
        passed, text = self.cleaned()
        self.assertTrue(passed, text)

    def publishing(self, moved: Collection[str]) -> Any:
        """A stand-in for a publication: the base moves, and the reply names the hash that it published."""
        new = "7" * 64

        def publish(branch: str, base: str, **_: Any) -> tuple[int, dict[str, Any]]:
            if base not in moved:
                return 0, {}
            self.nessie.references[base] = ("BRANCH", new)
            return 0, {"publication": {"status": "published", "published_hash": new, "blocked_by": []}}

        return publish

    def moving_spark(self, moved: Collection[str]) -> Any:
        """A stand-in for the Spark container: the plant program and each publish move the branches that they write to, as the real jobs do."""
        new = "7" * 64
        self.nessie.history.add(new)
        self.nessie.entries_at[new] = [NAMESPACE_ENTRY]

        def spark(arguments: list[str], **options: Any) -> tuple[int, str, str, float]:
            if arguments[0] == "/out/plant.py":
                for name in json.loads(arguments[1]):
                    self.nessie.references[name] = ("BRANCH", new)
                return 0, "PLANT " + json.dumps(sorted(json.loads(arguments[1]))) + "\n", "", 0.0
            if arguments[0] == "/out/helper.py":
                self.nessie.references[arguments[arguments.index("--branch") + 1]] = ("BRANCH", new)
                return 0, "edited\n", "", 0.0
            return 0, "", "", 0.0

        return spark

    def test_every_branch_that_the_planted_rows_move_is_confirmed_and_deleted(self) -> None:
        self.host.trunk = self.host.branch("trunk", "main")
        self.host.start_hash = HASH_TWO
        source = self.host.branch("a", "main")
        with (
            mock.patch.object(self.host.stack, "spark", side_effect=self.moving_spark(set())),
            mock.patch.object(self.host.stack, "publish_job", side_effect=self.publishing({f"{PREFIX}_base_kept", *(f"{PREFIX}_base_p{n}" for n in range(7))})),
        ):
            self.module.plant_rows(self.host, source, HASH_TWO)
        self.assertGreater(len(self.branches()), 8)
        passed, text = self.cleaned()
        self.assertEqual([], [name for name in self.nessie.references if name.startswith(PREFIX)], text)
        self.assertTrue(passed, text)

    def test_the_control_and_the_second_run_confirm_the_heads_that_their_jobs_move(self) -> None:
        """The decode stage on stand-ins of the jobs: the first publishes to the trunk, the second makes a branch and publishes to a base."""
        self.assertEqual([], self.decoded())
        self.assertEqual([f"run-{PREFIX}"], [entry.name for entry in self.host.kept])
        self.assertEqual(CHECKED, self.nessie.references[TRUNK][1])
        passed, text = self.cleaned()
        self.assertEqual([], [name for name in self.nessie.references if name.startswith(PREFIX)], text)
        self.assertTrue(passed, text)
        self.assertEqual(("TAG", CHECKED), self.nessie.references[f"run-{PREFIX}"])

    def decoded(self, spoiled: str = "", change: Callable[[dict[str, Any]], object] | None = None, blocked: str = "", lie: str = "") -> list[str]:
        """The decode stage with each job and program stood in, every reply in the form that the real job writes: the first run, the rerun of publish, the
        second run, the kept values and each planted fault. ``change`` spoils the report of the checks of the one publication named by ``spoiled``
        ("first", "second", "rerun" or "kept"), whose every other fact stays that of a passing one. ``blocked`` names the one publication whose list of
        blockers names the key guard, whose every other fact stays that of a passing one. ``lie`` is "<publication>/<kind>" for one publication ("first",
        "second", "rerun" or "kept"): kind "head" has Nessie hold the written or verified branch at another hash than the one that the reply reports as
        checked and published, "checked" or "published" changes that one hash of the reply alone, kind "destination" (not for "rerun", whose trunk its own
        case reads) has Nessie hold the branch that the publication moved at another hash than the published one, kind "tag" has Nessie answer a tag at the
        published hash for the name of that branch. "first/maintag" has Nessie answer main as a tag at its hash from the start, "plant/maintag" from the first
        planted fault's publication on, and "plant/invalid" and "plant/gone" have the first planted base answer as a branch at a hash that is not a hash and
        as absent. Every other fact stays that of a passing one, and in a passing reply the checked hash, the published hash and the head of the branch in
        Nessie are one hash. Returns the cases that failed."""
        self.nessie.add_trunk()
        self.nessie.references[TRUNK] = ("BRANCH", HASH_TWO)
        self.host.claim("branch", TRUNK)
        self.host.take(TRUNK, HASH_TWO)
        self.host.trunk, self.host.start_hash = TRUNK, HASH_TWO
        self.host.cases = [908, 1147]
        made_by_job = CHECKED
        elsewhere = "8" * 64
        self.nessie.history.add(elsewhere)
        self.nessie.entries_at[elsewhere] = [NAMESPACE_ENTRY]
        self.publish_calls: list[str] = []
        planted_base = f"{PREFIX}_base_p0"
        if lie == "first/maintag":
            self.nessie.read_as["main"] = ("TAG", HASH_TWO)
        if lie == "plant/invalid":
            self.nessie.read_as[planted_base] = ("BRANCH", "invalid")
        if lie == "plant/gone":
            self.nessie.read_as[planted_base] = GONE

        def lies(which: str, kind: str) -> bool:
            return lie == f"{which}/{kind}"

        tables = {name: {"snapshot_id": SNAPSHOTS[f"bronze.{name}"], "rows": 1, "checksum": "x"} for name in TABLES}

        def report(which: str) -> dict[str, Any]:
            document = checks_document()
            if change is not None and which == spoiled:
                change(document)
            return document

        def decode_job(arguments: list[str], environment: dict[str, str] | None = None) -> tuple[int, dict[str, Any], float]:
            branch, base = (arguments[arguments.index(flag) + 1] for flag in ("--branch", "--base"))
            which = "second" if base == f"{PREFIX}_base_b" else "first"
            if which == "second" and rerun_at:
                self.trunk_reads_of_the_rerun.append(trunk_reads_since(rerun_at[0]))
            written = elsewhere if lies(which, "head") else made_by_job
            self.nessie.references[branch] = ("BRANCH", written)
            self.nessie.references[base] = ("TAG" if lies(which, "tag") else "BRANCH", elsewhere if lies(which, "destination") else CHECKED)
            asked = int(arguments[arguments.index("--parallelism") + 1])
            result = {
                "passed": True,
                "checked_hash": elsewhere if lies(which, "checked") else CHECKED,
                "branch_hash": written,
                "publication": {
                    "status": "published",
                    "published_hash": elsewhere if lies(which, "published") else CHECKED,
                    "snapshots": SNAPSHOTS,
                    "blocked_by": ["key"] if blocked == which else [],
                },
                "checks": report(which),
                "tables": tables,
                "parallelism": asked,
            }
            return 0, result, 0.0

        publish_moved = self.publishing({f"{PREFIX}_base_kept"})
        self.trunk_reads_of_the_rerun: list[int] = []
        rerun_at: list[int] = []

        def trunk_reads_since(start: int) -> int:
            return len(
                [target for method, target in self.nessie.calls[start:] if method == "GET" and unquote(urlsplit(target).path) == f"/api/v2/trees/{TRUNK}"]
            )

        def publish_job(branch: str, base: str, **_: Any) -> tuple[int, dict[str, Any]]:
            self.publish_calls.append(base)
            if base == TRUNK:
                rerun_at.append(len(self.nessie.calls))
                if lies("rerun", "head"):
                    self.nessie.references[branch] = ("BRANCH", elsewhere)
                unchanged = {
                    "status": "unchanged",
                    "published_hash": elsewhere if lies("rerun", "published") else CHECKED,
                    "blocked_by": ["key"] if blocked == "rerun" else [],
                }
                checked = elsewhere if lies("rerun", "checked") else CHECKED
                return 0, {"passed": True, "checked_hash": checked, "publication": unchanged, "checks": report("rerun")}
            if base == f"{PREFIX}_base_kept":
                code, reply = publish_moved(branch, base)
                head = self.nessie.references[branch][1]
                if lies("kept", "head"):
                    self.nessie.references[branch] = ("BRANCH", elsewhere)
                if lies("kept", "destination"):
                    self.nessie.references[base] = ("BRANCH", elsewhere)
                if lies("kept", "tag"):
                    self.nessie.references[base] = ("TAG", self.nessie.references[base][1])
                if blocked == "kept":
                    reply["publication"]["blocked_by"] = ["key"]
                if lies("kept", "published"):
                    reply["publication"]["published_hash"] = elsewhere
                checked = elsewhere if lies("kept", "checked") else head
                return code, {**reply, "passed": True, "checked_hash": checked, "checks": report("kept")}
            _, _, guard, table, check = self.module.PLANTED[int(base.removeprefix(f"{PREFIX}_base_p"))]
            if lie == "plant/maintag":
                self.nessie.read_as["main"] = ("TAG", HASH_TWO)
            stopped = {"status": "blocked", "published_hash": None, "blocked_by": [guard]}
            return 1, {"passed": False, "publication": stopped, "checks": checks_document(failed={(table, check)})}

        moving = self.moving_spark(set())

        def spark(arguments: list[str], **options: Any) -> tuple[int, str, str, float]:
            if arguments[0] == "/out/kept.py":
                counted = 2 if arguments[1] == f"{PREFIX}_base_kept" else 1
                return 0, "KEPT " + json.dumps(dict.fromkeys(("high", "nan", "negative", "wave"), counted)) + "\n", "", 0.0
            return moving(arguments, **options)  # type: ignore[no-any-return]

        equal = self.module.compare_tables(*[{name: f'["k"]\t{HASH}\n' for name in TABLES}] * 2)
        with (
            mock.patch.object(self.host.stack, "decode_job", side_effect=decode_job),
            mock.patch.object(self.host.stack, "spark", side_effect=spark),
            mock.patch.object(self.host.stack, "replay", return_value=(0, "", "")),
            mock.patch.object(self.host.stack, "compared", return_value=equal),
            mock.patch.object(self.host.stack, "publish_job", side_effect=publish_job),
            mock.patch.object(self.host, "snapshot", side_effect=lambda reference, table: SNAPSHOTS[table]),
        ):
            self.module.stage_decode(self.host)
        return [item.case for item in self.host.record.observations if not item.passed]

    def test_a_publication_whose_checks_are_not_a_complete_passing_report_fails_its_case(self) -> None:
        cases = {
            "rerun": "a rerun of publish on the published branch",
            "second": "idempotence: a second full run",
            "kept": "published values that are noisy or outside any physiological range",
        }
        for which, case in cases.items():
            for label, _, change in UNPASSED:
                with self.subTest(publication=which, report=label):
                    self.setUp()
                    self.assertEqual([case], self.decoded(which, change))

    def test_a_publication_that_names_a_blocking_guard_fails_its_case(self) -> None:
        cases = {
            "rerun": "a rerun of publish on the published branch",
            "second": "idempotence: a second full run",
            "kept": "published values that are noisy or outside any physiological range",
        }
        for which, case in cases.items():
            with self.subTest(publication=which):
                self.setUp()
                self.assertEqual([case], self.decoded(blocked=which))
        self.setUp()
        self.assertEqual(
            [
                "the control stopped at: the publication names a guard that blocked it",
                "write --publish on the fixed sample, from the bucket through the manifest",
            ],
            self.decoded(blocked="first"),
        )

    def test_a_publication_whose_hashes_are_not_one_hash_with_the_branch_head_that_the_run_read_fails_its_case(self) -> None:
        cases = {
            "rerun": "a rerun of publish on the published branch",
            "second": "idempotence: a second full run",
            "kept": "published values that are noisy or outside any physiological range",
        }
        for which, case in cases.items():
            for kind in ("head", "checked", "published", *(("destination", "tag") if which != "rerun" else ())):
                with self.subTest(publication=which, differs=kind):
                    self.setUp()
                    self.assertEqual([case], self.decoded(lie=f"{which}/{kind}"))
        first = "write --publish on the fixed sample, from the bucket through the manifest"
        for kind, stop in (
            ("head", "the control stopped at: the checked hash is not the head of the branch"),
            ("checked", "the control stopped at: the published hash"),
            ("published", "the control stopped at: the published hash"),
            ("destination", "the control stopped at: the base's hash"),
            ("tag", "the control stopped at: the base's hash"),
        ):
            with self.subTest(publication="first", differs=kind):
                self.setUp()
                self.assertEqual([stop, first], self.decoded(lie=f"first/{kind}"))

    def test_a_main_that_nessie_answers_as_a_tag_at_its_hash_stops_the_control(self) -> None:
        first = "write --publish on the fixed sample, from the bucket through the manifest"
        self.assertEqual(["the control stopped at: main moved", first], self.decoded(lie="first/maintag"))

    def test_a_main_that_nessie_answers_as_a_tag_after_the_control_fails_every_planted_fault(self) -> None:
        self.assertEqual([label for label, *_ in self.module.PLANTED], self.decoded(lie="plant/maintag"))

    def test_a_planted_base_that_nessie_answers_as_a_branch_at_a_hash_that_is_not_a_hash_stops_the_run(self) -> None:
        with self.assertRaises(NessieError):
            self.decoded(lie="plant/invalid")
        self.assertNotIn(f"{PREFIX}_base_p0", self.publish_calls)

    def test_a_planted_base_that_is_absent_at_its_first_read_is_not_published_to(self) -> None:
        self.assertEqual([self.module.PLANTED[0][0]], self.decoded(lie="plant/gone"))
        self.assertNotIn(f"{PREFIX}_base_p0", self.publish_calls)
        self.assertIn(f"{PREFIX}_base_p1", self.publish_calls)

    def test_the_rerun_of_publish_reads_the_trunk_once_and_uses_that_head_for_its_whole_proof(self) -> None:
        self.assertEqual([], self.decoded())
        self.assertEqual([1], self.trunk_reads_of_the_rerun)

    def test_a_failed_check_of_the_first_run_stops_the_decode_stage_at_its_case(self) -> None:
        failed = self.decoded("first", lambda document: document["failed"].append(listed_failure("tracks", "key unique")))
        self.assertEqual(["the control stopped at: a check failed", "write --publish on the fixed sample, from the bucket through the manifest"], failed)

    def test_a_planted_clinical_branch_that_the_edit_moved_is_confirmed_and_deleted(self) -> None:
        source = self.host.branch("cl_a", "main")
        with mock.patch.object(self.host.stack, "spark", side_effect=self.moving_spark(set())):
            planted, code, edited = self.module.plant_clinical(self.host, "null_key_clinical", source, "delete from t")
        self.assertEqual((f"{PREFIX}_cl_null_key_clinical", 0, True), (planted, code, edited))
        passed, text = self.cleaned()
        self.assertEqual([], [name for name in self.nessie.references if name.startswith(PREFIX)], text)
        self.assertTrue(passed, text)


class CleanupOrder(Hosted):
    """Containers first and proved gone, after every step that starts one; branches and the folder only then."""

    def setUp(self) -> None:
        super().setUp()
        self.made_folder()
        self.host.branch("trunk", "main")
        self.launched()

    def kept(self) -> None:
        self.assertEqual([f"{PREFIX}_trunk"], [name for name in self.references() if name.startswith(PREFIX)])
        self.assertFalse([target for method, target in self.nessie.calls if method == "DELETE"])
        self.assertIn(self.host.stack.folder, self.target.folders)
        self.assertFalse([call for call in self.target.calls if call[0] == "rm"])

    def test_the_bucket_check_runs_before_the_last_inventory_and_its_container_is_removed(self) -> None:
        self.target.hang = True
        passed, text = self.cleaned()
        last_launch = max(number for number, event in enumerate(self.events) if event.startswith("target docker run"))
        last_inventory = max(number for number, event in enumerate(self.events) if event.startswith("target docker ps"))
        self.assertLess(last_launch, last_inventory)
        self.assertEqual({}, self.target.containers)
        self.assertTrue(passed, text)

    def test_a_container_started_after_the_last_inventory_is_removed_and_the_cleanup_fails(self) -> None:
        self.target.hang = True

        def late(run: Any) -> bool:
            run.stack.replay(["/out/x.py"], replay_access=False)
            return True

        with mock.patch.object(self.module, "prove_services", late):
            passed, text = self.cleaned()
        self.assertEqual({}, self.target.containers)
        self.assertFalse(passed)
        self.assertIn(self.module.STEP_LATE, text)

    def test_a_late_container_keeps_the_branches_and_the_folder_when_it_cannot_be_removed(self) -> None:
        self.target.hang = True

        def late(run: Any) -> bool:
            run.stack.replay(["/out/x.py"], replay_access=False)
            self.target.rm_code = 1
            return True

        with mock.patch.object(self.module, "prove_services", late):
            passed, _ = self.cleaned()
        self.assertFalse(passed)
        self.assertTrue(self.target.containers)

    def test_an_unknown_container_state_keeps_the_branches_and_the_folder_and_says_so(self) -> None:
        self.target.ps_code = 255
        passed, text = self.cleaned()
        self.kept()
        self.assertFalse(passed)
        self.assertIn(self.module.STEP_CONTAINERS, text)

    def test_a_container_that_cannot_be_removed_keeps_the_branches_and_the_folder(self) -> None:
        self.target.rm_code = 1
        passed, text = self.cleaned()
        self.kept()
        self.assertFalse(passed)
        self.assertIn(self.module.STEP_FOLDER, text)

    def test_a_failed_listing_after_the_removal_keeps_the_branches_and_the_folder(self) -> None:
        self.target.ps_codes = [0, 255]
        passed, text = self.cleaned()
        self.kept()
        self.assertFalse(passed)
        self.assertIn(self.module.STEP_CONTAINERS, text)

    def test_a_container_of_another_run_with_the_label_fails_the_cleanup_and_is_left(self) -> None:
        self.target.containers["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"] = "other_runs_job"
        passed, text = self.cleaned()
        self.assertFalse(passed)
        self.assertIn(self.module.STEP_CONTAINERS, text)
        self.assertNotIn("other_runs_job", text)
        self.assertEqual({"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb": "other_runs_job"}, self.target.containers)
        self.assertEqual([], [name for name in self.references() if name.startswith(PREFIX)])


class PendingLaunch(Hosted):
    """A launch whose SSH call timed out, failed or was ended by a signal is pending: the container may still be starting, so the cleanup waits and looks again
    by the run's label before the branches and the folder go. A replay container's launch-unique name was read free right before its launch (design M4), so
    a pending one is the run's by that mark and the cleanup removes it by its exact name, never from its labels; a Spark slot container is removed by the
    slot's own removal, by this process's owner label."""

    def setUp(self) -> None:
        super().setUp()
        self.made_folder()
        self.host.branch("trunk", "main")
        self.kept_names = [f"{PREFIX}_trunk"]

    def timed_out(self, *, start_after: int = 10**6) -> str:
        self.target.timeouts, self.target.start_after = 1, start_after
        code = self.host.stack.replay(["/out/x.py"], replay_access=False)[0]
        self.assertEqual(255, code)
        return str(self.host.stack.launched[-1])

    def assert_kept(self, text: str) -> None:
        self.assertEqual(self.kept_names, [name for name in self.references() if name.startswith(PREFIX)])
        self.assertFalse([target for method, target in self.nessie.calls if method == "DELETE"])
        self.assertIn(self.host.stack.folder, self.target.folders)
        self.assertFalse([call for call in self.target.calls if call[0] == "rm"])
        self.assertIn(self.module.STEP_FOLDER, text)

    def spark_timed_out(self, *, start_after: int) -> str:
        self.target.timeouts, self.target.start_after = 1, start_after
        self.assertEqual(255, self.host.stack.spark(["/out/x.py"], environment={"JOB_DEADLINE_SECONDS": "2100"})[0])
        return str(self.host.stack.launched[-1])

    def assert_removed_by_name(self, name: str) -> None:
        """The pending replay container ``name``: the run's by its free mark (design M4), removed by its exact name and no other target, and gone."""
        (entry,) = [entry for entry in self.registry.entries("container") if entry.name == name]
        self.assertTrue(self.registry.cleared(entry), "the name was not read free before its launch")
        removals = [call for call in self.target.calls if call[:2] in (["docker", "rm"], ["docker", "stop"])]
        self.assertIn(["docker", "rm", "--force", "--volumes", name], removals)
        registered = {entry.name for entry in self.registry.entries("container")}
        self.assertEqual([], [call for call in removals if call[-1] not in registered], "a removal named something the run did not register")
        self.assertNotIn(name, self.target.containers.values())

    def test_a_pending_container_that_starts_after_both_inventories_is_removed_by_its_exact_name(self) -> None:
        name = self.timed_out(start_after=8)
        passed, text = self.cleaned()
        self.assertIn("container started late", self.events, "the cleanup ended before the container started: it did not wait for the pending launch")
        self.assert_removed_by_name(name)
        self.assertTrue(passed, text)

    def test_a_pending_container_that_the_first_listing_shows_is_removed_by_its_exact_name(self) -> None:
        name = self.timed_out(start_after=1)
        passed, text = self.cleaned()
        self.assert_removed_by_name(name)
        self.assertTrue(passed, text)

    def test_a_replay_launch_whose_own_answer_proved_no_creation_is_removed_by_its_exact_name_when_it_is_there(self) -> None:
        original = self.target.run
        launches: list[str] = []

        def refused(args: list[str], **options: Any) -> tuple[int, str, str]:
            code, out, err = original(args, **options)
            if "--name" in args and "run" in args and not launches:
                launches.append(launch_of(args))
                self.target.containers["eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"] = launches[0]
                return 125, "", "docker: Error response from daemon"
            return code, out, err

        self.target.run = refused  # type: ignore[method-assign]
        self.assertEqual(125, self.host.stack.replay(["/out/x.py"], replay_access=False)[0])
        name = str(self.host.stack.launched[-1])
        passed, text = self.cleaned()
        self.assert_removed_by_name(name)
        self.assertTrue(passed, text)

    def test_a_replay_launch_whose_client_a_signal_ended_stays_pending_and_no_later_container_starts(self) -> None:
        original = self.target.run
        for code in (-15, -9, -2):
            with self.subTest(code=code):

                def signalled(args: list[str], code: int = code, **options: Any) -> tuple[int, str, str]:
                    answered = original(args, **options)
                    return (code, "", "") if "--name" in args and "run" in args else answered

                self.target.run = signalled  # type: ignore[method-assign]
                self.host.stack.cleaning = True
                self.assertEqual(code, self.host.stack.replay(["/out/x.py"], replay_access=False)[0])
                name = str(self.host.stack.launched[-1])
                self.assertIn(name, self.host.stack.pending, "a signal exit was taken as the answer of the creation")
                (entry,) = [entry for entry in self.registry.entries("container") if entry.name == name]
                self.assertFalse(self.registry.ended(entry), "a signal exit ended the creation")
                self.assertTrue(self.registry.cleared(entry), "the name was not read free before its launch, so the cleanup cannot remove it by name")
                self.host.stack.cleaning = False
                with self.assertRaises(self.module.HostError):
                    self.host.stack.replay(["/out/x.py"], replay_access=False)

    def test_the_wait_ends_at_a_fixed_deadline_after_the_last_launch_attempt(self) -> None:
        self.timed_out()
        self.time.now += 50
        self.host.stack.cleaning = True
        last = self.timed_out()
        attempted = self.time.now
        with mock.patch.object(self.module, "PENDING_POLL_SECONDS", 7):
            passed, text = self.cleaned()
        # Neither container ever appeared; each name was read free before its launch, so the clean read of its absence settles it (design M4).
        self.assertTrue(passed, text)
        self.assertEqual(attempted + self.module.PENDING_SETTLE_SECONDS, self.time.now)
        self.assertNotIn(last, self.host.stack.pending)

    def test_a_pending_launch_that_cannot_be_resolved_keeps_the_branches_and_the_folder(self) -> None:
        name = self.timed_out()
        self.target.ps_code = 255
        passed, text = self.cleaned()
        self.assertFalse(passed)
        self.assert_kept(text)
        self.assertIn(name, self.host.stack.pending)

    def test_a_late_spark_container_that_cannot_be_removed_keeps_the_branches_and_the_folder(self) -> None:
        name = self.spark_timed_out(start_after=8)
        self.target.rm_code = 1
        passed, text = self.cleaned()
        self.assertFalse(passed)
        self.assert_kept(text)
        self.assertIn(name, self.host.stack.pending)

    def test_a_launch_that_exits_by_itself_is_not_pending_and_the_cleanup_does_not_wait(self) -> None:
        original = self.target.run
        failed: list[str] = []

        def failing(args: list[str], **options: Any) -> tuple[int, str, str]:
            code, out, err = original(args, **options)
            if "--name" in args and not failed:
                failed.append(launch_of(args))
                return 1, out, err
            return code, out, err

        self.target.run = failing  # type: ignore[method-assign]
        self.assertEqual(1, self.host.stack.replay(["/out/x.py"], replay_access=False)[0])
        self.assertEqual({}, self.host.stack.pending)
        passed, text = self.cleaned()
        self.assertTrue(passed, text)
        self.assertEqual([], self.time.slept)

    def test_a_launch_that_an_interrupt_cut_short_is_pending_only_once_its_process_started(self) -> None:
        for started in (True, False):
            with self.subTest(process_started=started):
                self.setUp()

                original = self.target.run

                def interrupted(
                    args: list[str], started: bool = started, original: Callable[..., tuple[int, str, str]] = original, **options: Any
                ) -> tuple[int, str, str]:
                    if "--name" not in args:
                        return original(args, **options)
                    if started:
                        launched()
                    raise KeyboardInterrupt

                self.target.run = interrupted  # type: ignore[method-assign]
                with self.assertRaises(KeyboardInterrupt):
                    self.host.stack.replay(["/out/x.py"], replay_access=False)
                self.assertEqual([self.host.stack.launched[-1]] if started else [], list(self.host.stack.pending))

    def test_a_launch_is_pending_once_its_process_started_and_a_confirmed_exit_clears_it(self) -> None:
        original = self.target.run
        seen: list[bool] = []

        def watching(args: list[str], **options: Any) -> tuple[int, str, str]:
            if "--name" in args and "run" in args:
                launched()
                seen.append(launch_of(args) in self.host.stack.pending)
            return original(args, **options)

        self.target.run = watching  # type: ignore[method-assign]
        self.assertEqual(0, self.host.stack.replay(["/out/x.py"], replay_access=False)[0])
        self.assertEqual([True], seen, "the launch was not registered as pending once its process started")
        self.assertEqual({}, self.host.stack.pending, "a confirmed exit did not clear the pending launch")

    def test_an_interrupt_right_after_the_ssh_call_returned_255_leaves_the_launch_pending(self) -> None:
        original = self.target.run
        returned: list[bool] = []

        def after_return(args: list[str], **options: Any) -> tuple[int, str, str]:
            result = original(args, **options)
            if "--name" in args and "run" in args:
                returned.append(True)
            return result

        def interrupted() -> float:
            if returned:
                raise KeyboardInterrupt
            return self.time.clock()

        self.target.timeouts, self.target.start_after = 1, 10**6
        self.target.run = after_return  # type: ignore[method-assign]
        self.host.stack.clock = interrupted
        with self.assertRaises(KeyboardInterrupt):
            self.host.stack.replay(["/out/x.py"], replay_access=False)
        self.assertEqual([self.host.stack.launched[-1]], list(self.host.stack.pending), "an interrupt after the 255 left no pending launch")

    def interrupted_at_the_end_stamp(self, *, start_after: int) -> str:
        """A job that ran 2400 seconds and whose SSH call timed out (255); one interrupt then hits the clock read that stamps the end of the call."""
        original = self.target.run
        returned: list[bool] = []

        def slow(args: list[str], **options: Any) -> tuple[int, str, str]:
            if "--name" in args and "run" in args and not returned:
                self.time.now += 2400
                result = original(args, **options)
                returned.append(True)
                return result
            return original(args, **options)

        def interrupted() -> float:
            if returned and not self.stamp_works:
                raise KeyboardInterrupt
            return self.time.clock()

        self.stamp_works = False
        self.target.timeouts, self.target.start_after = 1, start_after
        self.target.run = slow  # type: ignore[method-assign]
        self.host.stack.clock = interrupted
        with self.assertRaises(KeyboardInterrupt):
            self.host.stack.replay(["/out/x.py"], replay_access=False)
        self.stamp_works = True
        return str(self.host.stack.launched[-1])

    def test_an_interrupt_at_the_end_stamp_of_a_launch_still_gets_a_full_settlement_window_from_the_start_of_the_cleanup(self) -> None:
        name = self.interrupted_at_the_end_stamp(start_after=8)
        self.assertEqual([name], list(self.host.stack.pending))
        cleanup_started = self.time.now
        passed, text = self.cleaned()
        self.assertIn("container started late", self.events, "the cleanup did not wait: the unknown end of the call was taken as the start of the call")
        # Design M4: the late container is removed by its exact name and the clear listing after it ends the wait before the window from the cleanup's start.
        self.assertLessEqual(self.time.now, cleanup_started + self.module.PENDING_SETTLE_SECONDS)
        self.assert_removed_by_name(name)
        self.assertTrue(passed, text)

    def test_a_launch_with_no_end_stamp_is_waited_for_until_the_start_of_the_cleanup_plus_the_settlement_time(self) -> None:
        self.interrupted_at_the_end_stamp(start_after=10**6)
        cleanup_started = self.time.now
        with mock.patch.object(self.module, "PENDING_POLL_SECONDS", 7):
            passed, text = self.cleaned()
        self.assertEqual(cleanup_started + self.module.PENDING_SETTLE_SECONDS, self.time.now)
        # Rule M4.2 (the launch ledger): a cut launch whose container no read showed is not settled by an empty listing, so the containers are not
        # confirmed gone, the run's folder stays and the read-back is inconclusive.
        self.assertEqual([1], self.host.stack.registry.unsettled_launches())
        self.assertFalse(self.host.containers_confirmed())
        self.assertIn(self.host.stack.folder, self.target.folders)
        self.assertFalse(any(args[:2] == ["rm", "-rf"] for args in self.target.calls), "the run's folder was asked to go")
        self.assertFalse(passed)
        self.assertIn(run_minimal.READ_BACK, text)

    def test_a_launch_with_an_end_stamp_keeps_its_deadline_from_that_stamp_while_another_has_none(self) -> None:
        self.timed_out()
        stamped = self.time.now
        self.host.stack.cleaning = True
        self.interrupted_at_the_end_stamp(start_after=10**6)
        cleanup_started = self.time.now
        self.assertGreater(cleanup_started, stamped + self.module.PENDING_SETTLE_SECONDS)
        self.cleaned()
        self.assertEqual(cleanup_started + self.module.PENDING_SETTLE_SECONDS, self.time.now)

    def past_the_deadline_inventory_fails(self, *, calls_that_work: int) -> tuple[bool, str, str]:
        """A pending launch that never appears; each ``docker ps`` after the settlement deadline, beyond ``calls_that_work`` of them, cannot start ``ssh``."""
        name = self.timed_out()
        deadline = max(self.host.stack.ended.values()) + self.module.PENDING_SETTLE_SECONDS
        original = self.target.run
        late: list[int] = []

        def broken(args: list[str], **options: Any) -> tuple[int, str, str]:
            if args[:3] == ["docker", "ps", "-a"] and self.time.now >= deadline:
                late.append(1)
                if len(late) > calls_that_work:
                    raise FileNotFoundError(2, "No such file or directory", "ssh")
            return original(args, **options)

        self.target.run = broken  # type: ignore[method-assign]
        passed, text = self.cleaned()
        return passed, text, name

    def test_an_ssh_that_cannot_start_in_the_final_inventory_keeps_everything_and_leaves_the_launch_pending(self) -> None:
        passed, text, name = self.past_the_deadline_inventory_fails(calls_that_work=0)
        self.assertFalse(passed)
        self.assert_kept(text)
        self.assertIn(name, self.host.stack.pending)

    def test_an_ssh_that_cannot_start_in_the_inventory_after_the_removal_keeps_everything_and_leaves_the_launch_pending(self) -> None:
        passed, text, name = self.past_the_deadline_inventory_fails(calls_that_work=1)
        self.assertFalse(passed)
        self.assert_kept(text)
        self.assertIn(name, self.host.stack.pending)

    def test_the_time_of_a_pending_launch_is_the_end_of_its_call_not_its_start(self) -> None:
        original = self.target.run

        def slow(args: list[str], **options: Any) -> tuple[int, str, str]:
            if "--name" in args and "run" in args:
                self.time.now += 2400
            return original(args, **options)

        self.target.timeouts, self.target.start_after = 1, 10**6
        self.target.run = slow  # type: ignore[method-assign]
        self.host.stack.replay(["/out/x.py"], replay_access=False)
        self.assertEqual({self.host.stack.launched[-1]: self.time.now}, self.host.stack.ended)

    def test_every_call_of_the_settlement_is_capped_by_the_time_that_remains(self) -> None:
        self.spark_timed_out(start_after=8)
        original = self.target.run
        deadline = max(self.host.stack.ended.values()) + self.module.PENDING_SETTLE_SECONDS
        calls: list[tuple[str, float, float]] = []

        def timed(args: list[str], **options: Any) -> tuple[int, str, str]:
            calls.append((" ".join(args[:3]), options.get("timeout", 180.0), deadline - self.time.now))
            return original(args, **options)

        self.target.run = timed  # type: ignore[method-assign]
        self.module.settle_pending(self.host)
        self.assertTrue([call for call in calls if call[0].startswith("docker ps")])
        self.assertTrue([call for call in calls if call[0] == "docker container rm"], "no removal was made, so the cap of a removal is not tested")
        for call, timeout, remaining in calls:
            self.assertGreater(remaining, 0, f"{call} was sent after the settlement time ended")
            self.assertLessEqual(timeout, remaining, f"{call} may run for {timeout} seconds with {remaining} seconds left")

    def test_the_last_poll_of_the_settlement_does_not_run_past_the_deadline(self) -> None:
        self.timed_out()
        original = self.target.run
        deadline = max(self.host.stack.ended.values()) + self.module.PENDING_SETTLE_SECONDS
        ends: list[float] = []

        def timed(args: list[str], **options: Any) -> tuple[int, str, str]:
            ends.append(self.time.now + options.get("timeout", 180.0))
            return original(args, **options)

        self.target.run = timed  # type: ignore[method-assign]
        with mock.patch.object(self.module, "PENDING_POLL_SECONDS", 7):
            self.module.settle_pending(self.host)
        self.assertLessEqual(max(ends), deadline)

    def test_a_final_inventory_that_cannot_confirm_the_cleanup_keeps_everything_and_leaves_it_pending(self) -> None:
        name = self.timed_out(start_after=1)
        self.target.ps_codes = [0, 0, 255, 255, 255]
        self.target.ps_code = 255
        passed, text = self.cleaned()
        self.assertFalse(passed)
        self.assert_kept(text)
        self.assertIn(name, self.host.stack.pending)

    def test_a_timed_out_spark_launch_is_recorded_under_its_container_name_not_an_environment_key(self) -> None:
        self.target.timeouts, self.target.start_after = 1, 10**6
        code = self.host.stack.spark(["/out/x.py"], environment={"JOB_DEADLINE_SECONDS": "2100", "OTHER": "1"})[0]
        self.assertEqual(255, code)
        real = self.host.stack.launched[0]
        self.assertEqual(1, len(self.host.stack.launched))
        self.assertRegex(real, rf"^p5h_c1-{SUFFIX}-[0-9a-f]{{8}}$")
        self.assertEqual([real], list(self.host.stack.pending))
        self.assertEqual([real], self.target.launches)

    def test_a_timed_out_spark_launch_that_starts_late_is_found_and_removed_by_its_name(self) -> None:
        self.target.timeouts, self.target.start_after = 1, 8
        self.assertEqual(255, self.host.stack.spark(["/out/x.py"], environment={"JOB_DEADLINE_SECONDS": "2100"})[0])
        passed, text = self.cleaned()
        self.assertIn("container started late", self.events)
        self.assertTrue(passed, text)
        self.assertEqual({}, self.target.containers)
        self.assertEqual({}, self.host.stack.pending)
        self.assertLess(sum(self.time.slept), self.module.PENDING_SETTLE_SECONDS, "the wait did not end when the launch's own container was seen and removed")


class AcceptedLimits(unittest.TestCase):
    """The limits that the owner accepted are in the runner's docstring and in every record that the runner writes."""

    def setUp(self) -> None:
        self.module = runner()

    def recorded(self) -> list[str]:
        scratch = Path(tempfile.mkdtemp(prefix="bronze_host_test_limits_"))
        self.addCleanup(shutil.rmtree, scratch, ignore_errors=True)
        reference = scratch / "reference.json"
        reference.write_text(REFERENCE)
        with (
            mock.patch("sys.argv", ["bronze_host", "--manifest-reference", str(reference), "--clinical-table", str(reference)]),
            mock.patch.object(run_record, "ROOT", scratch),
            mock.patch.object(self.module, "ROOT", scratch),
            mock.patch.object(self.module, "recorded_state", lambda _: ("a" * 40, "b" * 64)),
            mock.patch.object(self.module.proof, "Remote", lambda: SimpleNamespace()),
            mock.patch.object(self.module.proof, "ExecNessie", lambda _: SimpleNamespace()),
            mock.patch.object(self.module, "run_host", return_value=""),
            mock.patch.object(self.module, "remove_everything", lambda *_: None),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            self.module.main()
        (record,) = (scratch / "runs").glob("*/record.json")
        return list(json.loads(record.read_text())["limits"])

    def test_the_record_names_the_two_accepted_limits_and_the_wait_of_the_pending_launches(self) -> None:
        limits = " ".join(self.recorded())
        self.assertIn("replaced by another actor during a failed clinical edit", limits)
        self.assertIn("reuses the same token after the first run released it", limits)
        self.assertIn("delayed container", limits)
        self.assertIn(f"{self.module.PENDING_SETTLE_SECONDS} seconds", limits)

    def test_the_record_states_the_ledger_rule_for_a_replay_launch_that_lost_its_answer(self) -> None:
        """Round 2 recheck, Low: the late-container case proves that such a container is removed by its exact name once a read showed it, so no limit of the
        record says that it is never removed."""
        limits = " ".join(self.recorded())
        self.assertNotIn("never removed", limits)
        self.assertIn("replay launch that lost its answer stays unsettled until a read shows its container", limits)

    def test_the_removal_of_launched_containers_states_the_ledger_rule(self) -> None:
        text = " ".join((self.module.remove_launched.__doc__ or "").split())
        self.assertNotIn("a pending one is never proved here, so it is left", text)
        self.assertIn("launch ledger", text)

    def test_the_docstring_names_the_accepted_limits_and_the_pending_launches(self) -> None:
        text = " ".join((self.module.__doc__ or "").split())
        self.assertIn("replaced by another actor during a failed clinical edit", text)
        self.assertIn("reuses the same token after the first run released it", text)
        self.assertIn("pending", text)


class TagProof(Hosted):
    """The cleanup keeps only the tag that the run verified, at the hash that its creation answered."""

    def setUp(self) -> None:
        super().setUp()
        self.made_folder()
        self.nessie.add_trunk()
        self.host.claim("branch", TRUNK)
        self.host.take(TRUNK, CHECKED)
        self.host.trunk = TRUNK
        self.tag = f"run-{PREFIX}"
        self.host.tag_trunk(TRUNK, CHECKED, SNAPSHOTS)

    def test_the_verified_tag_is_proved(self) -> None:
        self.assertTrue(self.module.prove_tag(self.host))

    def test_a_tag_at_another_hash_is_a_failure(self) -> None:
        self.nessie.references[self.tag] = ("TAG", HASH_ONE)
        self.assertFalse(self.module.prove_tag(self.host))

    def test_a_branch_of_the_tags_name_is_a_failure(self) -> None:
        self.nessie.references[self.tag] = ("BRANCH", CHECKED)
        self.assertFalse(self.module.prove_tag(self.host))

    def test_a_verified_tag_that_is_gone_is_a_failure(self) -> None:
        del self.nessie.references[self.tag]
        self.assertFalse(self.module.prove_tag(self.host))

    def test_a_tag_that_the_run_did_not_verify_is_a_failure_and_no_tag_is_not(self) -> None:
        self.host.kept.clear()
        self.assertFalse(self.module.prove_tag(self.host))
        del self.nessie.references[self.tag]
        self.assertTrue(self.module.prove_tag(self.host))

    def test_the_cleanup_keeps_an_unverified_tag_fails_for_it_and_still_deletes_the_branches(self) -> None:
        self.host.kept.clear()
        passed, text = self.cleaned()
        self.assertFalse(passed)
        self.assertEqual({self.module.STEP_TAG, run_minimal.READ_BACK}, set(text.split(", ")))
        self.assertIn(self.tag, self.nessie.references)
        self.assertNotIn(TRUNK, self.nessie.references)

    def test_a_final_listing_that_shows_the_kept_tag_as_a_branch_or_at_another_hash_fails_the_read_back(self) -> None:
        passed, text = self.cleaned()
        self.assertTrue(passed, text)

        def read_back() -> bool:
            answer: bool = self.module.HostCleaner(self.host.stack, self.nessie).read_back(self.host.kept)
            return answer

        for held in (("BRANCH", CHECKED), ("TAG", HASH_ONE)):
            with self.subTest(held=held):
                self.nessie.references[self.tag] = held
                self.assertFalse(read_back())
        self.nessie.references[self.tag] = ("TAG", CHECKED)
        self.assertTrue(read_back())

    def test_the_cleanup_passes_with_the_verified_tag_left_in_place(self) -> None:
        passed, text = self.cleaned()
        self.assertTrue(passed, text)
        self.assertEqual(("TAG", CHECKED), self.nessie.references[self.tag])


class Entries(Hosted):
    def setUp(self) -> None:
        super().setUp()
        self.nessie.entries_at[HASH_TWO] = [
            NAMESPACE_ENTRY,
            table_entry(["catalog_proof", "numbers"], 222, METADATA),
            table_entry(["catalog_proof", "more"], 5, METADATA),
        ]

    def test_the_entry_keys_of_every_page_are_read_as_their_components(self) -> None:
        self.assertEqual([("catalog_proof",), ("catalog_proof", "more"), ("catalog_proof", "numbers")], self.module.entry_keys(self.nessie, "main", HASH_TWO))

    def test_a_bronze_table_on_a_later_page_of_a_base_is_found(self) -> None:
        name = self.host.branch("base_b", "main")
        at = self.nessie.reference(name).hash
        self.nessie.entries_at[HASH_TWO] = [
            NAMESPACE_ENTRY,
            table_entry(["a", "a"], 1, METADATA),
            table_entry(["b", "b"], 2, METADATA),
            table_entry(["bronze", "tracks"], 3, METADATA),
        ]
        self.assertFalse(self.host.unchanged(name, at))

    def test_a_key_of_one_component_that_reads_as_a_bronze_name_makes_a_base_changed(self) -> None:
        name = self.host.branch("base_b", "main")
        at = self.nessie.reference(name).hash
        self.nessie.entries_at[HASH_TWO] = [NAMESPACE_ENTRY, table_entry(["bronze.tracks"], 3, METADATA)]
        self.assertFalse(self.host.unchanged(name, at))

    def test_a_base_that_a_tag_of_the_same_name_replaced_is_not_unchanged(self) -> None:
        name = self.host.branch("base_b", "main")
        at = self.nessie.reference(name).hash
        self.nessie.references[name] = ("TAG", at)
        self.assertFalse(self.host.unchanged(name, at))

    def test_a_base_that_nessie_answers_as_a_branch_at_a_hash_that_is_not_a_hash_is_refused(self) -> None:
        name = self.host.branch("base_b", "main")
        self.nessie.read_as[name] = ("BRANCH", "invalid")
        with self.assertRaises(NessieError):
            self.module.branch_head(self.nessie, name)
        with self.assertRaises(NessieError):
            self.host.unchanged(name, "invalid")

    def test_a_listing_page_that_names_another_reference_than_the_one_asked_for_is_refused(self) -> None:
        name = self.host.branch("base_b", "main")
        at = self.nessie.reference(name).hash
        self.nessie.entries_at[at] = []
        for label, named in (("tag", ("TAG", name, at)), ("name", ("BRANCH", "other", at)), ("hash", ("BRANCH", name, HASH_ONE))):
            with self.subTest(named=label):
                self.nessie.listed_as[name] = named
                with self.assertRaises(NessieError):
                    self.host.unchanged(name, at)

    def test_the_listing_of_a_base_is_asked_at_the_hash_that_was_read(self) -> None:
        name = self.host.branch("base_b", "main")
        at = self.nessie.reference(name).hash
        self.assertTrue(self.host.unchanged(name, at))
        self.assertIn(("GET", f"/api/v2/trees/{name}@{at}/entries"), [(method, unquote(urlsplit(target).path)) for method, target in self.nessie.calls])

    def test_an_entry_with_no_name_or_an_empty_name_component_is_refused(self) -> None:
        name = self.host.branch("base_b", "main")
        at = self.nessie.reference(name).hash
        for elements in (["", "tracks"], ["bronze", ""], [""], []):
            with self.subTest(elements=elements):
                self.nessie.entries_at[at] = [table_entry(elements, 1, METADATA)]
                with self.assertRaises(NessieError):
                    self.host.unchanged(name, at)

    def test_a_reference_reply_with_a_repeated_key_is_refused(self) -> None:
        self.nessie.read_raw["main"] = f'{{"reference": {{"type": "TAG", "type": "BRANCH", "name": "main", "hash": "{HASH_TWO}"}}}}'.encode()
        with self.assertRaises(NessieError):
            self.module.branch_head(self.nessie, "main")
        with self.assertRaises(NessieError):
            self.module.prove_main(self.host)

    def test_the_snapshot_of_a_table_is_read_at_a_branch_and_a_hash_and_the_reply_names_both(self) -> None:
        name = self.host.branch("base_b", "main")
        at = self.nessie.reference(name).hash
        self.assertEqual(222, self.host.snapshot(f"{name}@{at}", "catalog_proof.numbers"))
        self.assertIsNone(self.host.snapshot(name, "catalog_proof.numbers"))
        for label, named in (("tag", ("TAG", name, at)), ("name", ("BRANCH", "other", at)), ("hash", ("BRANCH", name, HASH_ONE))):
            with self.subTest(named=label):
                self.nessie.listed_as[name] = named
                self.assertIsNone(self.host.snapshot(f"{name}@{at}", "catalog_proof.numbers"))

    def test_a_snapshot_id_that_is_not_a_json_integer_is_no_snapshot_id(self) -> None:
        name = self.host.branch("base_b", "main")
        at = self.nessie.reference(name).hash
        for value in (222.0, 222.5, "222", True):
            with self.subTest(value=value):
                entry = table_entry(["catalog_proof", "numbers"], 222, METADATA)
                entry["content"]["snapshotId"] = value
                self.nessie.entries_at[at] = [NAMESPACE_ENTRY, entry]
                self.assertIsNone(self.host.snapshot(f"{name}@{at}", "catalog_proof.numbers"))

    def test_a_base_without_a_bronze_table_at_its_hash_is_unchanged(self) -> None:
        name = self.host.branch("base_b", "main")
        self.assertTrue(self.host.unchanged(name, self.nessie.reference(name).hash))

    def test_a_base_that_holds_only_the_bronze_namespace_is_unchanged(self) -> None:
        name = self.host.branch("base_b", "main")
        at = self.nessie.reference(name).hash
        bronze = {"type": "NAMESPACE", "name": {"elements": ["bronze"]}, "content": {"type": "NAMESPACE", "id": "n2", "elements": ["bronze"]}}
        self.nessie.entries_at[at] = [NAMESPACE_ENTRY, bronze, table_entry(["catalog_proof", "numbers"], 222, METADATA)]
        self.assertTrue(self.host.unchanged(name, at))

    def test_a_base_that_holds_a_namespace_whose_dotted_name_reads_as_a_bronze_table_is_not_unchanged(self) -> None:
        name = self.host.branch("base_b", "main")
        at = self.nessie.reference(name).hash
        dotted = {"type": "NAMESPACE", "name": {"elements": ["bronze.tracks"]}, "content": {"type": "NAMESPACE", "id": "n3", "elements": ["bronze.tracks"]}}
        self.nessie.entries_at[at] = [NAMESPACE_ENTRY, dotted]
        self.assertFalse(self.host.unchanged(name, at))

    def test_a_table_entry_that_is_a_view_or_whose_content_is_another_type_has_no_snapshot_id(self) -> None:
        name = self.host.branch("base_b", "main")
        at = self.nessie.reference(name).hash
        for outer, inner in (("ICEBERG_VIEW", "ICEBERG_VIEW"), ("ICEBERG_TABLE", "ICEBERG_VIEW"), ("NAMESPACE", "ICEBERG_TABLE")):
            with self.subTest(outer=outer, content=inner):
                entry = table_entry(["catalog_proof", "numbers"], 222, METADATA)
                entry["type"], entry["content"]["type"] = outer, inner
                self.nessie.entries_at[at] = [NAMESPACE_ENTRY, entry]
                self.assertIsNone(self.host.snapshot(f"{name}@{at}", "catalog_proof.numbers"))


class PrivateTrunk(Hosted):
    def setUp(self) -> None:
        super().setUp()
        self.nessie.add_trunk()
        self.tag_name = f"run-{PREFIX}"

    def tag(self, *, trunk: str = TRUNK, checked_hash: str = CHECKED, snapshots: Any = SNAPSHOTS) -> None:
        self.host.tag_trunk(trunk, checked_hash, snapshots)

    def refused(self, code: str, **changes: Any) -> None:
        with self.assertRaises(self.module.TagProblem) as caught:
            self.tag(**changes)
        self.assertEqual(code, caught.exception.code)
        self.assertEqual([], self.host.kept)

    def test_the_shared_step_refuses_a_trunk_that_is_not_the_default_branch(self) -> None:
        with self.assertRaises(NotOnTrunk):
            tag_and_record(self.nessie, PREFIX, CHECKED, self.run_folder, trunk=TRUNK)
        self.assertEqual([], self.nessie.writes())

    def test_the_private_trunk_is_tagged_at_the_checked_hash_and_the_run_keeps_the_tag(self) -> None:
        self.tag()
        self.assertEqual(("TAG", CHECKED), (self.nessie.reference(self.tag_name).kind, self.nessie.reference(self.tag_name).hash))
        self.assertEqual([self.tag_name], [entry.name for entry in self.host.kept])
        self.assertEqual(CHECKED, self.registry.hash_of(self.host.kept[0]))

    def test_the_run_folder_holds_no_tag_record_and_its_registry_no_snapshot_id(self) -> None:
        self.tag()
        self.assertEqual({"registry.jsonl"}, {path.name for path in self.run_folder.iterdir()})
        held = (self.run_folder / "registry.jsonl").read_text()
        for snapshot in SNAPSHOTS.values():
            self.assertNotIn(f": {snapshot}", held)

    def test_an_inventory_that_names_another_reference_than_the_trunk_at_the_checked_hash_is_refused_before_any_write(self) -> None:
        for label, named in (("tag", ("TAG", TRUNK, CHECKED)), ("name", ("BRANCH", "other", CHECKED)), ("hash", ("BRANCH", TRUNK, HASH_ONE))):
            with self.subTest(named=label):
                self.setUp()
                self.nessie.listed_as[TRUNK] = named
                with self.assertRaises(NessieError):
                    self.tag()
                self.assertEqual(([], []), (self.nessie.writes(), self.registry.entries("tag")))

    def test_the_trunk_is_read_once_for_the_tag_and_no_later_read_is_used(self) -> None:
        self.nessie.read_once[TRUNK] = [None, ("BRANCH", "invalid")]
        self.tag()
        reads = [target for method, target in self.nessie.calls if method == "GET" and unquote(urlsplit(target).path) == f"/api/v2/trees/{TRUNK}"]
        self.assertEqual(1, len(reads))
        self.assertEqual([self.tag_name], [entry.name for entry in self.host.kept])

    def test_a_trunk_that_is_not_at_the_checked_hash_is_refused_before_any_write(self) -> None:
        self.nessie.references[TRUNK] = ("BRANCH", HASH_TWO)
        self.refused("trunk_hash")
        self.assertEqual(([], []), (self.nessie.writes(), self.registry.entries("tag")))

    def test_a_snapshot_id_that_differs_from_the_jobs_is_refused_before_any_write(self) -> None:
        self.refused("snapshots", snapshots={**SNAPSHOTS, "bronze.tracks": 999})
        self.assertEqual([], self.nessie.writes())

    def test_a_table_that_the_trunk_lacks_is_refused_before_any_write(self) -> None:
        self.nessie.add_trunk({name: snapshot for name, snapshot in SNAPSHOTS.items() if name != "bronze.tracks"})
        self.refused("snapshots")
        self.assertEqual([], self.nessie.writes())

    def test_a_table_with_no_snapshot_is_refused(self) -> None:
        self.nessie.add_trunk({**SNAPSHOTS, "bronze.tracks": None})
        with self.assertRaises(self.module.TagProblem):
            self.tag(snapshots={**SNAPSHOTS, "bronze.tracks": None})
        self.assertEqual([], self.nessie.writes())

    def test_a_job_that_names_fewer_than_four_tables_is_refused(self) -> None:
        self.refused("snapshots", snapshots={name: snapshot for name, snapshot in SNAPSHOTS.items() if name != "bronze.tracks"})

    def test_the_checked_hash_is_proved_by_the_log_of_the_trunk_read_at_the_verified_head(self) -> None:
        self.tag()
        logs = [unquote(urlsplit(target).path) for _, target in self.nessie.calls if "/history" in target]
        self.assertEqual([f"/api/v2/trees/{TRUNK}@{CHECKED}/history"], logs)
        self.assertEqual([self.tag_name], [entry.name for entry in self.host.kept])

    def test_a_trunk_whose_log_from_the_verified_head_does_not_start_at_that_head_is_refused_before_any_write(self) -> None:
        changes: tuple[tuple[str, Callable[[], object]], ...] = (
            ("an empty log", lambda: self.nessie.logs.__setitem__(TRUNK, [])),
            ("a continuation that leaves the head", lambda: setattr(self.nessie, "jump_log", self.nessie.logs["side"])),
        )
        for label, change in changes:
            with self.subTest(log=label):
                self.setUp()
                change()
                with self.assertRaises((NessieError, self.module.TagProblem)):
                    self.tag()
                self.assertEqual(([], []), (self.nessie.writes(), self.registry.entries("tag")))

    def test_an_inventory_entry_that_is_not_a_complete_table_of_its_own_key_is_refused_before_any_write(self) -> None:
        tracks = table_entry(["bronze", "tracks"], SNAPSHOTS["bronze.tracks"], METADATA)
        changes: tuple[tuple[str, Callable[[list[Any]], object]], ...] = (
            ("empty namespace name", lambda entries: entries.append({"type": "NAMESPACE", "name": {"elements": [""]}})),
            ("untyped extra entry", lambda entries: entries.append({"name": {"elements": ["bronze", "extra"]}})),
            ("conflicting duplicate table", lambda entries: entries.insert(1, table_entry(["bronze", "tracks"], 999, METADATA))),
            (
                "one-component dotted key",
                lambda entries: entries.__setitem__(entries.index(tracks), table_entry(["bronze.tracks"], SNAPSHOTS["bronze.tracks"], METADATA)),
            ),
        )
        for label, change in changes:
            with self.subTest(change=label):
                self.setUp()
                change(self.nessie.entries_at[CHECKED])
                with self.assertRaises((NessieError, self.module.TagProblem)):
                    self.tag()
                self.assertEqual(([], []), (self.nessie.writes(), self.registry.entries("tag")))

    def test_a_tag_of_the_run_at_another_hash_is_refused_and_never_moved(self) -> None:
        self.nessie.references[self.tag_name] = ("TAG", HASH_ONE)
        self.refused("tag_not_the_runs")
        self.assertEqual(("TAG", HASH_ONE), self.nessie.references[self.tag_name])
        self.assertEqual([], self.nessie.writes())

    def test_a_tag_at_the_same_hash_is_not_adopted(self) -> None:
        self.nessie.references[self.tag_name] = ("TAG", CHECKED)
        self.refused("tag_not_the_runs")
        self.assertEqual(([], []), (self.nessie.writes(), self.registry.entries("tag")))

    def test_a_tag_that_appears_while_the_step_makes_it_is_not_adopted(self) -> None:
        original = self.nessie.create_reference

        def raced(kind: str, name: str, source: Any) -> Any:
            self.nessie.references[name] = (kind, source.hash)
            return original(kind, name, source)

        with mock.patch.object(self.nessie, "create_reference", side_effect=raced):
            self.refused("tag_not_the_runs")
        self.assertIsNone(self.registry.hash_of(self.host.entries[self.tag_name]))

    def test_an_extra_bronze_entry_of_a_namespace_type_that_holds_a_table_is_refused_before_any_write(self) -> None:
        extra = table_entry(["bronze", "extra"], 7, METADATA)
        extra["type"] = "NAMESPACE"
        self.nessie.entries_at[CHECKED].append(extra)
        with self.assertRaises((NessieError, self.module.TagProblem)):
            self.tag()
        self.assertEqual(([], []), (self.nessie.writes(), self.registry.entries("tag")))

    def test_an_extra_bronze_table_on_the_trunk_is_refused_before_any_write(self) -> None:
        self.nessie.entries_at[CHECKED].append(table_entry(["bronze", "extra"], 7, METADATA))
        self.refused("bronze_tables")
        self.assertEqual([], self.nessie.writes())

    def test_an_interrupt_right_after_the_post_is_accepted_leaves_the_tag_registered_with_no_hash_and_the_cleanup_keeps_it(self) -> None:
        original = self.nessie.create_reference

        def accepted_then_interrupted(kind: str, name: str, source: Any) -> Any:
            original(kind, name, source)
            raise KeyboardInterrupt

        with mock.patch.object(self.nessie, "create_reference", side_effect=accepted_then_interrupted), self.assertRaises(KeyboardInterrupt):
            self.tag()
        self.assertEqual(("TAG", CHECKED), self.nessie.references[self.tag_name])
        self.assertEqual(([self.tag_name], []), ([entry.name for entry in self.registry.entries("tag")], self.host.kept))
        self.assertIsNone(self.registry.hash_of(self.host.entries[self.tag_name]))
        self.assertFalse(self.module.HostCleaner(self.host.stack, self.nessie).read_back(self.host.kept))

    def test_a_failed_read_of_the_tag_after_the_post_keeps_no_verified_tag(self) -> None:
        original = self.nessie.reference

        def moved(name: str) -> Any:
            result = original(name)
            return Reference("TAG", name, HASH_ONE) if name == self.tag_name and result.kind == "TAG" else result

        with mock.patch.object(self.nessie, "reference", side_effect=moved):
            self.refused("tag_not_at_hash")

    def test_a_second_tag_step_adopts_no_tag(self) -> None:
        self.tag()
        self.host.kept.clear()
        self.refused("tag_not_the_runs")
        self.assertEqual(1, len([call for call in self.nessie.writes() if call[0] == "POST"]))


class Stages(Hosted):
    def stage_names(self) -> Iterator[str]:
        yield from ("stage_reserve", "stage_stack", "stage_admission", "stage_access", "stage_download", "stage_trunk", "stage_decode", "stage_clinical")

    def run_with(self, results: dict[str, Any]) -> tuple[list[str], str]:
        order: list[str] = []
        patches = []
        for name in self.stage_names():

            def record(run: Any, name: str = name) -> Any:
                order.append(name)
                return results.get(name)

            patches.append(mock.patch.object(self.module, name, side_effect=record))
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            self.host.source_hash = HASH
            blocked = self.module.run_host(self.host)
        return order, blocked

    def test_the_stages_run_in_the_order_that_proves_each_access_before_the_next_read(self) -> None:
        order, blocked = self.run_with({"stage_reserve": True, "stage_stack": True, "stage_admission": "", "stage_access": True, "stage_download": ""})
        self.assertEqual("", blocked)
        self.assertEqual(
            ["stage_reserve", "stage_stack", "stage_admission", "stage_access", "stage_download", "stage_trunk", "stage_decode", "stage_clinical"], order
        )

    def test_nothing_else_runs_when_the_token_cannot_be_reserved(self) -> None:
        order, blocked = self.run_with({"stage_reserve": False})
        self.assertEqual("", blocked)
        self.assertEqual(["stage_reserve"], order)

    def test_the_reservation_is_recorded_as_a_failed_observation_with_its_code(self) -> None:
        self.target.containers["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"] = "someone_else"
        self.assertFalse(self.module.stage_reserve(self.host))
        failed = [item.case for item in self.host.record.observations if not item.passed]
        self.assertEqual([self.module.RESERVE_STOPS["containers_in_use"], "the run's token is reserved"], failed)

    def test_a_reserved_token_is_recorded_as_a_passed_observation(self) -> None:
        self.assertTrue(self.module.stage_reserve(self.host))
        self.assertTrue(all(item.passed for item in self.host.record.observations))
        self.assertIn(self.host.stack.folder, self.target.folders)

    def test_the_spark_access_is_proved_before_any_case_file_is_downloaded(self) -> None:
        order, blocked = self.run_with({"stage_reserve": True, "stage_stack": True, "stage_admission": "", "stage_access": False})
        self.assertIn("cannot read the manifest", blocked)
        self.assertEqual(["stage_reserve", "stage_stack", "stage_admission", "stage_access"], order)

    def test_an_admission_refusal_stops_before_the_access_probe_and_the_download(self) -> None:
        order, blocked = self.run_with({"stage_reserve": True, "stage_stack": True, "stage_admission": "no usable passed manifest"})
        self.assertIn("no usable passed manifest", blocked)
        self.assertEqual(["stage_reserve", "stage_stack", "stage_admission"], order)

    def selection(self) -> list[int]:
        return sorted(item.case for item in read_candidates(CANDIDATES_FILE) if is_development_candidate(item))

    def admission(self, reply: dict[str, Any]) -> tuple[str, str]:
        """The reason that the admission gives for ``reply``, and every text that the run keeps or prints after it."""
        self.target.replies["admit"] = "FETCH " + json.dumps(reply) + "\n"
        self.made_folder()
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            blocked = self.module.stage_admission(self.host)
        return blocked, blocked + printed.getvalue() + json.dumps(asdict(self.host.record))

    def test_the_admission_reads_names_and_versions_only_and_never_downloads(self) -> None:
        self.assertEqual("", self.admission({"problem": None, "cases": self.selection()})[0])
        self.assertEqual(self.selection(), self.host.cases)
        self.assertEqual((run_record.ADMIT_CASE, True), (self.host.record.observations[-1].case, self.host.record.observations[-1].passed))
        asked = [call for call in self.target.calls if call[:2] == ["docker", "run"]]
        self.assertTrue(asked)
        self.assertTrue(all("download" not in call for call in asked))
        self.assertTrue(all("admit" in call for call in asked))

    def test_a_refusal_of_the_gate_or_the_sample_blocks_the_run_and_says_only_that_the_manifest_did_not_pass(self) -> None:
        blocked, kept = self.admission({"problem": "gate_refused"})
        self.assertIn("no usable passed manifest", blocked)
        self.assertEqual([], self.host.cases)
        self.assertFalse(self.host.record.observations[-1].passed)
        self.assertNotIn("gate_refused", kept)

    def test_every_case_of_the_manifest_must_be_in_the_verified_development_set_each_once_and_none_is_kept(self) -> None:
        marker = 763846271
        selection = self.selection()
        held_out = sorted(item.case for item in read_candidates(CANDIDATES_FILE) if not is_development_candidate(item))[0]
        for label, cases in (
            ("a case of the release outside the set", [*selection, held_out]),
            ("a case that is no case of the release", [*selection[1:], marker]),
            ("a case twice", [selection[0], *selection]),
            ("no case", []),
        ):
            with self.subTest(label):
                self.setUp()
                blocked, kept = self.admission({"problem": None, "cases": cases})
                self.assertNotEqual("", blocked)
                self.assertEqual([], self.host.cases)
                self.assertFalse(self.host.record.observations[-1].passed)
                self.assertNotIn(str(marker), kept)
                self.assertNotIn(str(selection[-1]), self.host.record.observations[-1].observed + blocked)
        self.setUp()
        self.assertEqual("", self.admission({"problem": None, "cases": selection[1:]})[0], "a manifest of some of the development cases is admitted")

    def test_a_refusal_word_that_is_not_one_of_the_fetch_program_s_codes_is_refused_and_never_kept(self) -> None:
        blocked, kept = self.admission({"problem": "synthetic_sealed_value"})
        self.assertNotEqual("", blocked)
        self.assertNotIn("synthetic_sealed_value", kept)

    def test_the_download_keeps_no_value_of_the_reply_or_of_the_version_file_in_the_record_the_commands_or_the_log(self) -> None:
        marker = "763846271"
        self.host.cases = [908, 1147]
        self.target.replies["download"] = 'FETCH {"problem": null, "cases": [908, 1147]}\n'
        self.target.files[f"{self.host.stack.out}/versions.json"] = json.dumps({"0908": [marker, HASH], "7638": ["v2", HASH]})
        self.made_folder()
        self.assertNotEqual("", self.module.stage_download(self.host))
        self.host.stack.replay(["-c", "program", "/out/cases", "/out/library", json.dumps(self.host.versions)], replay_access=False)
        kept = json.dumps(asdict(self.host.record))
        self.assertNotIn(marker, kept)
        self.assertNotIn("7638", kept)
        self.assertNotIn("1147", self.host.record.observations[-1].observed)

    def test_the_download_reads_the_bound_versions_and_checks_the_cases_again(self) -> None:
        self.host.cases = [908, 1147]
        self.target.replies["download"] = 'FETCH {"problem": null, "cases": [908, 1147]}\n'
        self.target.files[f"{self.host.stack.out}/versions.json"] = json.dumps({"0908": ["v1", HASH], "1147": ["v2", HASH]})
        self.made_folder()
        self.assertEqual("", self.module.stage_download(self.host))
        self.assertEqual(["0908", "1147"], sorted(self.host.versions))

    def test_a_download_that_binds_other_cases_than_the_admitted_ones_is_refused(self) -> None:
        self.host.cases = [908, 1147]
        self.target.replies["download"] = 'FETCH {"problem": null, "cases": [908]}\n'
        self.made_folder()
        self.assertNotEqual("", self.module.stage_download(self.host))


class Container(unittest.TestCase):
    """The code that runs in the replay container, run here against stand-ins of the store and the gate."""

    DEVELOPMENT = {908, 1147}
    KEYS = ["vitaldb/1.0.0/clinical_data.csv", "vitaldb/1.0.0/vital_files/0908.vital", "vitaldb/1.0.0/vital_files/1147.vital"]

    def setUp(self) -> None:
        self.module = runner()
        self.entries = [SimpleNamespace(source_key=key, key="landing/" + key, version_id=f"v{number}", sha256="0" * 64) for number, key in enumerate(self.KEYS)]
        self.manifest = SimpleNamespace(status="passed", entries=self.entries)
        self.reads: list[str] = []
        self.store = SimpleNamespace(bucket="b")
        reading = mock.patch("scripts.ingestion.manifest.read_manifest", side_effect=lambda store, reference: self.manifest)
        reading.start()
        self.addCleanup(reading.stop)
        self.gate = mock.patch("scripts.ingestion.gate.verify_before_read", side_effect=self.verified)
        self.gate_called = self.gate.start()
        self.addCleanup(self.gate.stop)
        self.refuse = False

    def verified(self, store: Any, reference: Any, keys: Any) -> tuple[Any, ...]:
        from scripts.ingestion.gate import GateRefused
        from scripts.ingestion.notice import Code, Notice

        self.assertEqual([], self.reads)
        if self.refuse:
            raise GateRefused(Notice(Code.GATE_REFUSED))
        return tuple(entry for entry in self.entries if entry.source_key in keys)

    def test_the_gate_is_asked_for_every_required_object_version_before_any_read(self) -> None:
        problem, entries = self.module.admit(self.store, "reference", self.DEVELOPMENT)
        self.assertIsNone(problem)
        self.assertEqual(1, self.gate_called.call_count)
        self.assertEqual(sorted(self.KEYS), sorted(self.gate_called.call_args.args[2]))
        self.assertEqual(3, len(entries))

    def test_a_gate_refusal_is_a_problem_and_nothing_is_read(self) -> None:
        self.refuse = True
        self.assertEqual(("gate_refused", []), self.module.admit(self.store, "reference", self.DEVELOPMENT))
        self.assertEqual([], self.reads)

    def test_a_manifest_that_is_not_the_fixed_sample_is_refused_before_the_gate(self) -> None:
        self.manifest.entries = self.entries[:2]
        self.assertEqual(("case_set", []), self.module.admit(self.store, "reference", self.DEVELOPMENT))
        self.assertEqual(0, self.gate_called.call_count)

    def test_a_manifest_that_did_not_pass_is_refused_before_the_gate(self) -> None:
        self.manifest.status = "failed"
        self.assertEqual(("manifest_not_passed", []), self.module.admit(self.store, "reference", self.DEVELOPMENT))
        self.assertEqual(0, self.gate_called.call_count)

    def test_the_download_reads_each_bound_version_and_checks_its_digest(self) -> None:
        import hashlib

        payload = {"v1": b"one", "v2": b"two"}
        for entry in self.entries[1:]:
            entry.sha256 = hashlib.sha256(payload[entry.version_id]).hexdigest()
        reads = self.reads

        class Store:
            def list_versions(self, key: str) -> list[Any]:
                return [SimpleNamespace(key=entry.key, version_id=entry.version_id) for entry in entries if entry.key == key]

            def iter_version(self, version: Any) -> Iterator[bytes]:
                reads.append(version.version_id)
                yield payload[version.version_id]

        entries = self.entries
        folder = Path(tempfile.mkdtemp(prefix="bronze_host_test_cases_"))
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        problem, versions = self.module.download(Store(), self.entries, str(folder))
        self.assertIsNone(problem)
        self.assertEqual(["v1", "v2"], reads)
        self.assertEqual({"0908": ["v1", self.entries[1].sha256], "1147": ["v2", self.entries[2].sha256]}, versions)
        self.assertEqual(b"one", (folder / "cases" / "0908.vital").read_bytes())

    def test_a_download_with_another_digest_is_refused(self) -> None:
        class Store:
            def list_versions(self, key: str) -> list[Any]:
                return [SimpleNamespace(key=entry.key, version_id=entry.version_id) for entry in entries if entry.key == key]

            def iter_version(self, version: Any) -> Iterator[bytes]:
                yield b"other"

        entries = self.entries
        folder = Path(tempfile.mkdtemp(prefix="bronze_host_test_cases_"))
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        self.assertEqual("case_sha256", self.module.download(Store(), self.entries, str(folder))[0])

    @staticmethod
    def script(folder: Path, name: str, text: str) -> str:
        (folder / name).write_text(text)
        return str(folder / name)

    def run_fetch(self, mode: str, store: Any) -> tuple[str, Path]:
        """The fetch script as the replay container runs it, with the container's folder replaced by a scratch folder and the bucket by ``store``."""
        folder = Path(tempfile.mkdtemp(prefix="bronze_host_test_fetch_"))
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        (folder / "reference.json").write_text(REFERENCE)
        (folder / "admitted.json").write_text(json.dumps(sorted(self.DEVELOPMENT)))
        stub = SimpleNamespace(S3ReadStore=lambda bucket, region: store)
        out = io.StringIO()
        with (
            mock.patch.dict("sys.modules", {"casefile.s3_store": stub}),
            mock.patch.dict("os.environ", {"AWS_REGION": "eu-west-1"}),
            mock.patch("sys.argv", ["fetch.py", mode]),
            contextlib.redirect_stdout(out),
            contextlib.suppress(SystemExit),
        ):
            runpy.run_path(self.script(folder, "fetch.py", self.module.FETCH.replace("/out", str(folder))))
        return out.getvalue(), folder

    def test_the_fetch_script_in_admit_mode_names_the_cases_and_downloads_nothing(self) -> None:
        reads = self.reads

        class Store:
            def iter_version(self, version: Any) -> Iterator[bytes]:
                reads.append(version.version_id)
                yield b""

        said, folder = self.run_fetch("admit", Store())
        self.assertEqual('FETCH {"problem": null, "cases": [908, 1147]}', said.strip())
        self.assertEqual([], self.reads)
        self.assertFalse((folder / "cases").exists())

    def test_the_fetch_script_in_download_mode_reads_the_bound_versions_and_binds_them(self) -> None:
        import hashlib

        entries = self.entries
        for entry in entries[1:]:
            entry.sha256 = hashlib.sha256(b"x" + entry.version_id.encode()).hexdigest()

        class Store:
            def list_versions(self, key: str) -> list[Any]:
                return [SimpleNamespace(key=entry.key, version_id=entry.version_id) for entry in entries if entry.key == key]

            def iter_version(self, version: Any) -> Iterator[bytes]:
                yield b"x" + version.version_id.encode()

        said, folder = self.run_fetch("download", Store())
        self.assertEqual('FETCH {"problem": null, "cases": [908, 1147]}', said.strip())
        self.assertEqual({"0908": ["v1", entries[1].sha256], "1147": ["v2", entries[2].sha256]}, json.loads((folder / "versions.json").read_text()))

    def test_the_fetch_script_refuses_a_gate_refusal_in_both_modes_before_any_read(self) -> None:
        self.refuse = True
        for mode in ("admit", "download"):
            with self.subTest(mode=mode):
                said, folder = self.run_fetch(mode, SimpleNamespace())
                self.assertEqual('FETCH {"problem": "gate_refused"}', said.strip())
                self.assertFalse((folder / "versions.json").exists())

    def test_the_container_copy_of_the_comparison_finds_what_the_runner_finds(self) -> None:
        folder = Path(tempfile.mkdtemp(prefix="bronze_host_test_shared_"))
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        namespace = runpy.run_path(self.script(folder, "shared.py", "import hashlib, json, os, re, sys\n" + self.module.SHARED))
        left = {"tracks": '["k1"]\tA\n["k1"]\tB\n'}
        right = {"tracks": '["k1"]\tB\n["k1"]\tB\n'}
        self.assertEqual(self.module.compare_tables(left, right), namespace["compare_tables"](left, right))
        self.assertEqual("case_set", namespace["sample_problem"]("passed", self.KEYS[:2], self.DEVELOPMENT))

    def test_the_scripts_that_run_in_the_containers_compile(self) -> None:
        for name in ("FETCH", "LISTING", "ACCESS", "COMPARE", "PLANT", "KEPT_COUNT"):
            with self.subTest(name=name):
                compile(getattr(self.module, name), name, "exec")


if __name__ == "__main__":
    unittest.main()

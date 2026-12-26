"""Offline cases of the run registry, its one shared cleaner, the read-back by run label and the teardown journal (``tests.fast.run_registry``). Docker and
Nessie are stand-ins that hold resources with their labels, types and hashes, so no case needs Docker, a server or AWS.

Failure mode listed before the code: a cluster list that is not whole (a continue token, a count of remaining items, no metadata object) is read as every
object, so an empty first page reads the run's objects as gone and the read-back as clean."""

from __future__ import annotations

import contextlib
import errno
import json
import os
import re
import shutil
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock
from urllib.parse import parse_qs

from scripts.project_config import ROOT
from scripts.stack.nessie import NessieError, Reference
from scripts.stack.spark_slot import OWNER_LABEL, SLOT_NAME
from tests.e2e import run_record
from tests.fast import container_reply, data_cache, local_secrets, proven_gate, run_minimal, run_registry
from tests.fast.inherited_support import asks_for_running, nothing_ran
from tests.fast.test_record_catalog import Client as NessieClientOf
from tests.fast.test_record_catalog import Server as NessieServer

RUN_HEX = "0a1b2c3d"
PROJECT = f"p6-split-{RUN_HEX}"
COMPOSE = f"com.docker.compose.project={PROJECT}"
HASH_ONE = "1" * 64
# One field of a format of ``docker inspect``, as the cleaner's formats ask for them (``run_registry.LABEL_FORMAT``).
FORMAT_FIELD = re.compile(r"\{\{json (\.[A-Za-z.]+)\}\}")


def engine_resource(kind: str, name: str, labels: dict[str, str]) -> dict[str, Any]:
    """A Docker resource as the engine describes it: a container's name with its leading "/", an image's tags, a volume's or a network's name, and labels."""
    named: dict[str, Any] = {"Name": f"/{name}"} if kind == "container" else {"RepoTags": [name]} if kind == "image" else {"Name": name}
    return named | ({"Config": {"Labels": labels}} if kind in ("container", "image") else {"Labels": labels})


def inspected(resource: dict[str, Any], form: str) -> str:
    """What ``docker <kind> inspect --format <form>`` prints for ``resource``: each ``{{json .Path}}`` of the format is the JSON of that field."""

    def field(match: re.Match[str]) -> str:
        value: Any = resource
        for part in match.group(1).strip(".").split("."):
            value = value.get(part) if isinstance(value, dict) else None
        return json.dumps(value)

    return FORMAT_FIELD.sub(field, form) + "\n"


def inspect_reply(words: list[str], labels: dict[str, str]) -> str:
    """The engine's reply to the cleaner's ``<kind> inspect --format <form> <name>`` for a resource of that kind and name that holds ``labels``."""
    return inspected(engine_resource(words[0], words[-1], labels), words[words.index("--format") + 1])


HASH_TWO = "2" * 64


class Engine:
    """A Docker engine of named resources with labels. It answers the cleaner's inspect, listing, stop and removal commands, and records each command."""

    def __init__(self) -> None:
        self.held: dict[tuple[str, str], dict[str, str]] = {}
        self.running: set[str] = set()
        self.commands: list[list[str]] = []
        self.broken_listing = False
        self.garbled_listing: str | None = None
        self.removal_code = 0
        # Names that a listing shows twice, and a listing cut before the line break of its last name.
        self.listed_twice: set[str] = set()
        self.cut_listing = False

    def add(self, kind: str, name: str, label: str, *, running: bool = False) -> None:
        key, _, value = label.partition("=")
        self.held[(kind, name)] = {key: value}
        if running:
            self.running.add(name)

    def __call__(self, words: list[str]) -> tuple[int, str]:
        self.commands.append(list(words))
        if asks_for_running(words):
            # The reads of the running workloads that a runner makes before its start (``inherited_workloads``): this engine holds named resources, and nothing
            # ran before the run.
            return nothing_ran(words)[:2]
        if self.garbled_listing is not None and (words[0] == "ps" or words[1:2] == ["ls"]):
            return 0, self.garbled_listing
        if words[0] in ("container", "volume", "network", "image") and words[1] == "inspect":
            labels = self.held.get((words[0], words[-1]))
            return (1, "") if labels is None else (0, inspect_reply(words, labels))
        if words[0] == "ps" or words[1:2] == ["ls"]:
            if self.broken_listing:
                return 1, ""
            kind = "container" if words[0] == "ps" else words[0]
            filters = [words[index + 1] for index, word in enumerate(words) if word == "--filter"]
            found = []
            for (held_kind, name), labels in self.held.items():
                if held_kind != kind:
                    continue
                if all(self.matches(item, name, labels) for item in filters):
                    found += [name] * (2 if name in self.listed_twice else 1)
            listed = "".join(f"{name}\n" for name in found)
            return 0, listed.removesuffix("\n") if self.cut_listing else listed
        if words[0] == "stop":
            self.running.discard(words[-1])
            return 0, ""
        kind = "container" if words[0] == "rm" else words[0]
        if self.removal_code == 0:
            self.held.pop((kind, words[-1]), None)
            self.running.discard(words[-1])
        return self.removal_code, ""

    def apart(self, words: list[str]) -> tuple[int, str, str]:
        """The reply with standard error apart, as the engine writes it: an inspect of a name that it does not hold says so there (Docker's missing-name
        diagnostic), beside its failed exit. ``run_registry.TwoStreams(engine.apart)`` is the engine through the runners' shared adapter."""
        code, out = self(words)
        missing = code != 0 and words[1:2] == ["inspect"]
        return code, out, f"Error response from daemon: No such {words[0]}: {words[-1]}\n" if missing else ""

    def matches(self, item: str, name: str, labels: dict[str, str]) -> bool:
        key, _, value = item.partition("=")
        if key == "label":
            label_key, _, label_value = value.partition("=")
            return labels.get(label_key) == label_value
        if key == "status":
            return name in self.running
        if key == "reference":
            return value == name
        if key == "name":
            # A container by its anchored name; a volume or a network by its plain name, as ``run_registry.listing_words`` writes each.
            return value in (f"^/{name}$", name)
        raise AssertionError(f"unknown filter {item}")

    def removed(self) -> list[str]:
        return [words[-1] for words in self.commands if words[0] == "rm" or words[1:2] == ["rm"]]


# What ``docker compose up <service>`` starts, with the services that it waits for, and the named volumes that each of them mounts, written here from
# compose/services/*.yml and not read from the code under test.
UP_STARTS = {"postgres": ("postgres",), "nessie": ("postgres", "nessie"), "trino": ("postgres", "nessie", "trino")}
MOUNTS = {"postgres": ("postgres_data",), "nessie": ("nessie_data",), "trino": ("trino_data", "lake_warehouse", "workload_access_trino")}


def up_makes(arguments: list[str]) -> set[tuple[str, str]]:
    """The kind and name of each resource that the ``up`` of one service can make for its project. The service is the command's last word."""
    project = arguments[arguments.index("--project-name") + 1]
    started = UP_STARTS[arguments[-1]]
    made = {("network", f"{project}_default"), *(("container", f"{project}-{service}-1") for service in started)}
    return made | {("volume", f"{project}_{volume}") for service in started for volume in MOUNTS[service]}


def slot_one_off(words: list[str]) -> str | None:
    """The owner label's value of a Compose one-off that takes the Spark slot, else None."""
    if "run" not in words or SLOT_NAME not in words:
        return None
    return next((word.split("=", 1)[1] for word in words if word.startswith(f"{OWNER_LABEL}=")), None)


class SlotEngine(Engine):
    """The engine stand-in that also holds the one Spark slot's container, as a real engine does: a one-off that takes the slot leaves its container, with the
    owner of its launch, until a removal of its ID. ``made_by`` makes it."""

    def __init__(self) -> None:
        super().__init__()
        self.slot_owner: str | None = None
        self.slot_id = ""
        self.slot_removed: list[str] = []
        self.slot_made: list[str] = []

    def hold_slot(self, owner: str) -> None:
        self.slot_made.append(f"{len(self.slot_made) + 1:064x}")
        self.slot_id, self.slot_owner = self.slot_made[-1], owner

    def slot_command(self, words: list[str]) -> bool:
        """Whether ``words`` reads the slot or stops or removes a container that the slot held."""
        if words[:2] == ["container", "ls"]:
            return f"name=^/{SLOT_NAME}$" in words
        return words[:2] in (["container", "stop"], ["container", "rm"]) and words[-1] in self.slot_made

    def __call__(self, words: list[str]) -> tuple[int, str]:
        if not self.slot_command(words):
            return super().__call__(words)
        self.commands.append(list(words))
        if words[1] == "ls":
            return 0, "" if self.slot_owner is None else f"{self.slot_id}|exited|{self.slot_owner}\n"
        if words[1] == "rm" and words[-1] == self.slot_id and self.slot_owner is not None:
            self.slot_owner = None
            self.slot_removed.append(words[-1])
        return 0, ""


def made_by(engine: Engine, arguments: list[str], runs: Path, failed: bool, lazy: tuple[str, ...] = ()) -> None:
    """What a stood-in Docker command of a local run leaves on ``engine``: a build its image tag, a volume's create its volume, and the ``up`` of a service,
    also one that fails, the registered containers, volumes and network that this ``up`` can make (``up_makes``). A ``run --rm`` leaves nothing, and any
    other command that fails makes nothing. ``up`` leaves out each name that holds a word of ``lazy``, as Compose leaves out what only a later one-off
    mounts. On a ``SlotEngine``, a one-off that takes the Spark slot leaves its container there, also when it fails."""
    if isinstance(engine, SlotEngine) and (owner := slot_one_off(arguments)) is not None:
        engine.hold_slot(owner)
    if "up" in arguments:
        wanted = up_makes(arguments)
        (path,) = runs.glob(f"*/{run_registry.REGISTRY_FILE}")
        for line in run_registry.read_lines(path):
            if line["event"] == "add" and (line["kind"], line["name"]) in wanted and not any(word in line["name"] for word in lazy):
                engine.add(line["kind"], line["name"], line["label"])
    elif not failed and arguments[:1] == ["build"]:
        engine.add("image", arguments[arguments.index("--tag") + 1], arguments[arguments.index("--label") + 1])
    elif not failed and arguments[:2] == ["volume", "create"]:
        engine.add("volume", arguments[-1], arguments[arguments.index("--label") + 1])


class Catalog:
    """A Nessie of references by name, with the listing, read and delete calls that the cleaner uses."""

    def __init__(self) -> None:
        self.held: dict[str, tuple[str, str]] = {}
        self.deleted: list[tuple[str, str]] = []
        self.broken_listing = False

    def reference(self, name: str) -> Reference:
        if name not in self.held:
            raise NessieError("not found", status=404, error_code="REFERENCE_NOT_FOUND")
        kind, head = self.held[name]
        return Reference(kind, name, head)

    def delete_reference(self, name: str, hash_value: str, kind: str | None = None) -> None:
        held = self.held[name]
        if held != (kind, hash_value):
            raise NessieError("conflict", status=409)
        self.deleted.append((name, hash_value))
        del self.held[name]

    def request(self, method: str, path: str, body: Any = None, query: Any = None) -> Any:
        if self.broken_listing or method != "GET" or path != "/trees":
            raise NessieError("listing failed", status=500)
        names = sorted(self.held)
        start = int((query or {}).get("page-token", "0"))
        page = names[start : start + 1]
        more = start + 1 < len(names)
        return {
            "references": [{"type": self.held[n][0], "name": n, "hash": self.held[n][1]} for n in page],
            "hasMore": more,
            **({"token": str(start + 1)} if more else {}),
        }


@contextlib.contextmanager
def one_short_write(matches: Callable[[bytes], bool]) -> Iterator[list[bytes]]:
    """The first line that ``matches`` is written in part, and the next write of that line fails, as a disk that fills does; every other write is whole. Gives
    the line that was cut."""
    real = os.write
    cut: list[bytes] = []
    failing: list[int] = []

    def write(descriptor: int, data: Any) -> int:
        if failing == [descriptor]:
            failing.clear()
            raise OSError(errno.ENOSPC, "No space left on device")
        if not cut and matches(bytes(data)):
            cut.append(bytes(data))
            failing.append(descriptor)
            return real(descriptor, data[: len(data) // 2])
        return real(descriptor, data)

    with mock.patch.object(os, "write", write):
        yield cut


class RegistryCase(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.folder = Path(self.temporary.name)
        self.registry = run_registry.Registry(self.folder, RUN_HEX)
        self.engine = Engine()
        self.catalog = Catalog()
        self.cleaner = run_registry.Cleaner(self.registry, self.engine, nessie=self.catalog)

    def lines(self) -> list[dict[str, Any]]:
        return [json.loads(line) for line in (self.folder / run_registry.REGISTRY_FILE).read_text().splitlines()]

    def made(self, kind: str, name: str, label: str | None = None) -> run_registry.Entry:
        """A registered entry whose creation is proved. A folder that is there, and a folder on a host, are proved with their identity."""
        entry = self.registry.add(kind, name, label)
        if kind == "hostfolder":
            self.registry.created(entry, identity=HOST_IDENTITY)
        elif kind == "folder" and run_registry.folder_identity(Path(name)) is not None:
            self.registry.created(entry, identity=run_registry.folder_identity(Path(name)))
        else:
            self.registry.created(entry)
        return entry


class WriteFaults(RegistryCase):
    """A registry line that is not written whole is never passed over: the call fails with an error that no handler of a command's errors takes for an answer,
    and nothing is written after the part that was cut."""

    def test_a_proof_that_is_written_in_part_fails_the_call_and_no_line_follows_it(self) -> None:
        entry = self.registry.add("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.add("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.registry.sending(entry)
        with one_short_write(lambda line: b'"event": "created"' in line) as cut, self.assertRaises(Exception) as raised:
            self.cleaner.prove(entry)
        self.assertEqual(1, len(cut))
        self.assertNotIsInstance(raised.exception, run_registry.NO_ANSWER, "a handler of no answer could take the failed write for one")
        self.assertEqual((False, [entry]), (self.registry.owns(entry), self.registry.unresolved()))
        after = (self.folder / run_registry.REGISTRY_FILE).read_bytes()
        later: dict[str, Callable[[], object]] = {
            "a retried proof": lambda: self.cleaner.prove(entry),
            "a new entry": lambda: self.registry.add("branch", f"proof_{RUN_HEX}"),
            "a proof": lambda: self.registry.created(entry),
        }
        for label, write in later.items():
            with self.subTest(label):
                refused = False
                try:
                    write()
                except Exception:
                    refused = True
                self.assertTrue(refused, "the registry took another line")
        self.assertEqual(after, (self.folder / run_registry.REGISTRY_FILE).read_bytes(), "a line was written after the part that was cut")

    def test_a_first_line_that_is_written_in_part_fails_with_the_same_error(self) -> None:
        folder = self.folder / "another"
        folder.mkdir()
        with one_short_write(lambda line: b'"event": "run"' in line) as cut, self.assertRaises(Exception) as raised:
            run_registry.Registry(folder, RUN_HEX)
        self.assertEqual(1, len(cut))
        self.assertNotIsInstance(raised.exception, run_registry.NO_ANSWER, "a handler of no answer could take the failed write for one")


class Registering(RegistryCase):
    def test_an_entry_is_on_disk_before_the_create_command_runs(self) -> None:
        seen: list[list[str]] = []

        def create(words: list[str]) -> None:
            seen.append([line["name"] for line in self.lines() if line["event"] == "add"])

        self.registry.add("volume", f"{PROJECT}_lake_warehouse", COMPOSE)
        create(["volume", "create"])
        self.assertEqual([[f"{PROJECT}_lake_warehouse"]], seen)

    def test_a_name_or_a_label_without_the_run_token_is_refused(self) -> None:
        for name, label in (("surgical-risk-spark:4.1.4", None), (f"{PROJECT}-nessie-1", "com.docker.compose.project=surgical_risk")):
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.registry.add("container", name, label)
        self.assertEqual([], [line for line in self.lines() if line["event"] == "add"])

    def test_an_unknown_kind_is_refused(self) -> None:
        with self.assertRaises(ValueError):
            self.registry.add("pod", f"x-{RUN_HEX}")

    def test_a_hash_is_kept_only_for_a_reference_and_only_in_the_form_of_a_hash(self) -> None:
        branch = self.registry.add("branch", f"proof_{RUN_HEX}")
        volume = self.registry.add("volume", f"v_{RUN_HEX}")
        for entry, value in ((branch, "main"), (volume, HASH_ONE), (branch, HASH_ONE.upper().replace("1", "G"))):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.registry.confirm(entry, value)
        self.assertIsNone(self.registry.hash_of(branch))

    def test_a_loaded_registry_gives_the_same_entries_and_hashes(self) -> None:
        branch = self.registry.add("branch", f"proof_{RUN_HEX}")
        self.registry.confirm(branch, HASH_ONE)
        self.registry.confirm(branch, HASH_TWO)
        loaded = run_registry.Registry.load(self.folder / run_registry.REGISTRY_FILE)
        self.assertEqual(self.registry.entries(), loaded.entries())
        self.assertEqual(HASH_TWO, loaded.hash_of(loaded.entries()[0]))

    def test_a_loaded_registry_gives_the_same_proofs_and_pending_entries(self) -> None:
        made = self.made("volume", f"{PROJECT}_kafka_data", COMPOSE)
        probe = self.registry.add("object", f"warehouse/probe_{RUN_HEX}")
        self.registry.created(probe, "v1.AbC_9")
        refused = self.registry.add("object", f"warehouse/refused_{RUN_HEX}")
        self.registry.end_creation(refused, 254)
        self.registry.add("network", f"{PROJECT}_default", COMPOSE)
        loaded = run_registry.Registry.load(self.folder / run_registry.REGISTRY_FILE)
        found = loaded.entries()
        self.assertEqual([True, True, False, False], [loaded.owns(entry) for entry in found])
        self.assertEqual([None, "v1.AbC_9", None, None], [loaded.version_of(entry) for entry in found])
        self.assertEqual([False, False, True, False], [loaded.ended(entry) for entry in found])
        self.assertEqual([f"{PROJECT}_default"], [entry.name for entry in loaded.unresolved()])
        self.assertEqual([made.name, probe.name], [entry.name for entry in found[:2]])

    def test_only_a_one_off_that_exited_0_is_proved_and_a_lost_connection_leaves_it_pending(self) -> None:
        for number, (code, lost, wanted) in enumerate(
            ((0, None, (True, False)), (1, None, (False, True)), (255, 255, (False, False)), (255, None, (False, True)))
        ):
            with self.subTest(code=code, lost=lost):
                entry = self.registry.add("container", f"{PROJECT}-run-{number}", COMPOSE)
                self.registry.one_off_returned(entry, code, lost=lost)
                self.assertEqual(wanted, (self.registry.owns(entry), self.registry.ended(entry)))

    def test_a_proof_that_does_not_fit_its_kind_is_refused_and_gives_no_right(self) -> None:
        volume = self.registry.add("volume", f"{PROJECT}_kafka_data", COMPOSE)
        probe = self.registry.add("object", f"warehouse/probe_{RUN_HEX}")
        branch = self.registry.add("branch", f"proof_{RUN_HEX}")
        for entry, version in ((volume, "v1"), (probe, None), (probe, "None"), (probe, "null"), (probe, "-v1"), (probe, "a b"), (branch, None), (branch, "v1")):
            with self.subTest(kind=entry.kind, version=version), self.assertRaises(ValueError):
                self.registry.created(entry, version)
        self.assertEqual([False, False, False], [self.registry.owns(entry) for entry in (volume, probe, branch)])
        self.assertEqual(["daemon", "add", "add", "add"], [line["event"] for line in self.lines()[1:]])

    def test_a_resource_that_no_sent_command_could_have_created_is_never_proved_by_its_labels(self) -> None:
        entry = self.registry.add("container", f"{PROJECT}-trino-1", COMPOSE)
        self.engine.add("container", f"{PROJECT}-trino-1", COMPOSE)
        self.assertFalse(self.cleaner.prove(entry), "a resource was claimed with no command sent that could have created it")
        self.cleaner.prove_pending()
        self.assertEqual((False, [entry]), (self.registry.owns(entry), self.registry.unresolved()))
        self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual([], self.engine.removed())
        self.registry.sending(entry)
        self.assertTrue(self.cleaner.prove(entry))

    def test_only_an_entry_of_the_registry_is_marked_as_one_that_a_command_can_create(self) -> None:
        entry = self.registry.add("container", f"{PROJECT}-trino-1", COMPOSE)
        copied = run_registry.Entry(entry.number, entry.kind, entry.name, entry.label)
        with self.assertRaises(ValueError):
            self.registry.sending(copied)

    def test_the_undo_of_a_launch_takes_back_only_its_own_mark_of_an_entry_that_another_launch_marked_too(self) -> None:
        entry = self.registry.add("volume", f"{PROJECT}_state", COMPOSE)
        for order in ("first undone", "second undone"):
            with self.subTest(order=order):
                first, second = self.registry.sending(entry), self.registry.sending(entry)
                (first if order == "first undone" else second)()
                self.assertTrue(self.registry.sent(entry), "a launch's undo took back the mark of another launch that started")
                (second if order == "first undone" else first)()
                self.assertFalse(self.registry.sent(entry))
                first()
                self.assertFalse(self.registry.sent(entry))

    def test_a_create_whose_answer_proves_nothing_keeps_its_marks_and_a_later_read_of_its_label_proves_it(self) -> None:
        """Docker's exit code alone does not prove that a create was refused (a container that Docker made can still fail to start, exit 125): the marks
        stay, so the teardown's read of the run's label on the exact name proves and removes what the create made, and an engine without it proves nothing."""
        for settle in ("end_creation", "one_off_returned"):
            for there in (True, False):
                with self.subTest(settle=settle, there=there):
                    entry = self.registry.add("container", f"{PROJECT}-{settle}-{there}", COMPOSE)
                    if there:
                        self.engine.add("container", entry.name, COMPOSE)
                    self.registry.sending(entry)
                    self.registry.sending(entry)
                    getattr(self.registry, settle)(entry, 125)
                    self.assertTrue(self.registry.sent(entry), "a create whose answer proves nothing lost its mark")
                    self.assertEqual(there, self.cleaner.prove(entry))
                    self.assertEqual(there, self.cleaner.remove(entry))
        self.assertEqual([f"{PROJECT}-end_creation-True", f"{PROJECT}-one_off_returned-True"], self.engine.removed())

    def test_a_sealed_registry_takes_no_entry_and_no_mark(self) -> None:
        """The read-back seals the registry first: nothing that the run would launch then can be added or marked, and the registry stays whole."""
        entry = self.registry.add("container", f"{PROJECT}-sealed", COMPOSE)
        self.registry.seal()
        with self.assertRaises(run_registry.RegistrySealed):
            self.registry.add("container", f"{PROJECT}-late", COMPOSE)
        with self.assertRaises(run_registry.RegistrySealed):
            self.registry.sending(entry)
        self.assertEqual((False, [entry], True), (self.registry.sent(entry), self.registry.entries(), self.registry.whole()))

    def sent_by(self, services: tuple[str, ...], *, one_off: bool = False) -> set[str]:
        """The names that are proved after ``sending_compose`` of ``services``, in a project whose every registered resource the engine holds."""
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="sent_")))
        registry = run_registry.Registry(folder, RUN_HEX)
        volumes = ("postgres_data", "nessie_data", "trino_data", "lake_warehouse", "workload_access_trino", "spark_maintenance_scratch")
        engine = Engine()
        for entry in run_registry.register_compose(registry, PROJECT, ("postgres", "nessie", "trino"), (*volumes, "workload_access_maintenance")):
            engine.add(entry.kind, entry.name, entry.label)
        run_registry.sending_compose(registry, ROOT / "compose", PROJECT, services, one_off=one_off)
        cleaner = run_registry.Cleaner(registry, engine)
        cleaner.prove_pending()
        return {entry.name for entry in registry.entries() if registry.owns(entry)}

    def test_an_up_can_create_its_service_what_it_waits_for_their_volumes_and_the_network_and_nothing_else(self) -> None:
        network = f"{PROJECT}_default"
        self.assertEqual({network, f"{PROJECT}-postgres-1", f"{PROJECT}_postgres_data"}, self.sent_by(("postgres",)))
        nessie = {network, f"{PROJECT}-postgres-1", f"{PROJECT}_postgres_data", f"{PROJECT}-nessie-1", f"{PROJECT}_nessie_data"}
        self.assertEqual(nessie, self.sent_by(("nessie",)))
        trino = {f"{PROJECT}-trino-1", f"{PROJECT}_trino_data", f"{PROJECT}_lake_warehouse", f"{PROJECT}_workload_access_trino"}
        self.assertEqual(nessie | trino, self.sent_by(("trino",)))

    def test_a_one_off_can_create_only_the_volumes_of_its_own_service_and_the_network(self) -> None:
        expected = {f"{PROJECT}_default", f"{PROJECT}_spark_maintenance_scratch", f"{PROJECT}_lake_warehouse", f"{PROJECT}_workload_access_maintenance"}
        self.assertEqual(expected, self.sent_by(("spark_maintenance",), one_off=True))

    def test_the_names_of_a_run_are_unused_only_when_each_whole_listing_shows_none_that_holds_its_token(self) -> None:
        self.engine.add("container", "surgical_risk-trino-1", "com.docker.compose.project=surgical_risk")
        self.assertTrue(run_registry.names_unused(self.engine, RUN_HEX))
        for kind, name in (
            ("container", f"{PROJECT}-trino-1"),
            ("volume", f"{PROJECT}_postgres_data"),
            ("network", f"{PROJECT}_default"),
            ("image", f"surgical-risk-spark:p6-split-{RUN_HEX}"),
        ):
            with self.subTest(kind=kind):
                # With no label at all: the name alone refuses the start.
                self.engine.held[(kind, name)] = {}
                self.assertFalse(run_registry.names_unused(self.engine, RUN_HEX))
                del self.engine.held[(kind, name)]
        self.engine.broken_listing = True
        self.assertFalse(run_registry.names_unused(self.engine, RUN_HEX), "a listing that failed was taken for one that shows nothing")
        self.assertEqual([], self.engine.removed())

    def test_a_listing_that_exited_0_in_another_form_is_no_answer(self) -> None:
        # An engine reply that is not one name per line could hide a name of the run: the start is refused, and no sweep or read-back takes it as empty.
        for garbled in ("{not a listing}\n", "two words\n", "name\n\x00\n", "a|b\n"):
            with self.subTest(form=repr(garbled)[:12]):
                self.engine.garbled_listing = garbled
                self.assertFalse(run_registry.names_unused(self.engine, RUN_HEX))
                self.assertIsNone(run_registry.listed_names("volume", 0, garbled))
        self.engine.garbled_listing = None
        self.assertEqual(["a-b_c.1"], run_registry.listed_names("volume", 0, "a-b_c.1\n\n"))
        self.assertEqual(["repo/x:tag", "<none>:<none>"], run_registry.listed_names("image", 0, "repo/x:tag\n<none>:<none>\n"))
        self.assertIsNone(run_registry.listed_names("volume", 1, "a\n"))

    def test_a_listing_splits_on_newlines_only_and_takes_every_image_reference_of_the_docker_grammar(self) -> None:
        # str.splitlines also splits on a vertical tab or a form feed, which would turn one line of another form into two names.
        for garbled in ("one_volume\x0bsecond_volume\n", "one\x0csecond\n", "one\x1csecond\n"):
            with self.subTest(form=repr(garbled)[:8]):
                self.assertIsNone(run_registry.listed_names("volume", 0, garbled))
        images = ("[fd00::1]:5000/team/app:v1", "Registry.Example.com/app:latest", "localhost:5000/a/b_c:1.0", "repo/x:<none>", "<none>:<none>", "a__b:t")
        self.assertEqual(list(images), run_registry.listed_names("image", 0, "".join(f"{image}\n" for image in images)))
        for wrong in ("repo//x:tag", "repo/X:tag", "repo/x:", "/x:tag", "repo/x:-tag"):
            with self.subTest(image=wrong):
                self.assertIsNone(run_registry.listed_names("image", 0, f"{wrong}\n"))

    def test_a_signal_exit_of_a_create_command_ends_no_creation(self) -> None:
        for number, (code, lost) in enumerate(((-15, 255), (-9, 255), (-2, None), (255, 255))):
            with self.subTest(code=code, lost=lost):
                entry = self.registry.add("container", f"{PROJECT}-run-{number}", COMPOSE)
                self.registry.one_off_returned(entry, code, lost=lost)
                self.assertFalse(self.registry.owns(entry) or self.registry.ended(entry), "a signal or a lost connection was taken as an answer")
                self.assertIn(entry, self.registry.unresolved())

    def test_a_docker_resource_is_proved_only_while_the_engine_holds_its_name_with_its_label(self) -> None:
        entry = self.registry.add("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.registry.sending(entry)
        self.assertFalse(self.cleaner.prove(entry))
        self.engine.add("container", f"{PROJECT}-nessie-1", "com.docker.compose.project=surgical_risk")
        self.assertFalse(self.cleaner.prove(entry))
        self.engine.add("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.broken_listing = True
        self.assertTrue(self.cleaner.prove(entry))
        self.assertTrue(self.registry.owns(entry))
        for kind, name in (("folder", str(self.folder / f"scratch_{RUN_HEX}")), ("object", f"warehouse/probe_{RUN_HEX}")):
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                self.cleaner.prove(self.registry.add(kind, name))

    def test_a_registry_with_a_line_that_is_not_whole_is_refused(self) -> None:
        self.registry.add("branch", f"proof_{RUN_HEX}")
        path = self.folder / run_registry.REGISTRY_FILE
        for extra in ('{"event": "add"', json.dumps({"event": "add", "number": 2, "kind": "branch", "name": "main", "label": f"surgical-risk.run={RUN_HEX}"})):
            with self.subTest(extra=extra):
                original = path.read_text()
                path.write_text(original + extra + "\n")
                with self.assertRaises(ValueError):
                    run_registry.Registry.load(path)
                path.write_text(original)


class LaunchedEntries(RegistryCase):
    """Round 3, rule a: what a run may stop is what its own launch ledger recorded that it started, by exact name (``Registry.launched``)."""

    def test_an_entry_is_launched_only_when_a_launch_line_of_the_ledger_names_it(self) -> None:
        named = self.registry.add("container", f"p_{RUN_HEX}-worker-1")
        other = self.registry.add("container", f"p_{RUN_HEX}-helper-1")
        self.assertEqual((False, False), (self.registry.launched(named), self.registry.launched(other)))
        self.registry.launch_sent([named])
        self.assertEqual((True, False), (self.registry.launched(named), self.registry.launched(other)))

    def test_a_launch_that_ended_lost_or_returned_stays_in_the_ledger(self) -> None:
        entry = self.registry.add("container", f"p_{RUN_HEX}-worker-1")
        launch = self.registry.launch_sent([entry])
        self.registry.launch_ended(launch, run_registry.LOST)
        self.assertTrue(self.registry.launched(entry))

    def test_a_registry_that_is_loaded_again_holds_the_same_launches(self) -> None:
        named = self.registry.add("container", f"p_{RUN_HEX}-worker-1")
        other = self.registry.add("container", f"p_{RUN_HEX}-helper-1")
        self.registry.launch_sent([named])
        loaded = run_registry.Registry.load(self.folder / run_registry.REGISTRY_FILE)
        entries = {entry.name: entry for entry in loaded.entries("container")}
        self.assertEqual((True, False), (loaded.launched(entries[named.name]), loaded.launched(entries[other.name])))

    def test_an_entry_of_another_registry_is_refused(self) -> None:
        entry = self.registry.add("container", f"p_{RUN_HEX}-worker-1")
        with tempfile.TemporaryDirectory() as folder:
            another = run_registry.Registry(Path(folder), RUN_HEX)
            with self.assertRaises(ValueError):
                another.launched(entry)


class Threads(RegistryCase):
    """The replay runner's two submits at once register from two threads: each registry write is one whole step of the file and of the entries."""

    def at_once(self, *calls: Callable[[], object]) -> None:
        errors: list[BaseException] = []

        def run(call: Callable[[], object]) -> None:
            try:
                call()
            except BaseException as error:  # a failure in a thread is raised by the test below
                errors.append(error)

        threads = [threading.Thread(target=run, args=(call,)) for call in calls]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        self.assertEqual(([], [False] * len(threads)), (errors, [thread.is_alive() for thread in threads]))

    def test_two_adds_at_once_get_two_entry_numbers_and_the_registry_loads(self) -> None:
        real = run_registry.append_line
        together = threading.Barrier(2)

        def held(path: Path, document: dict[str, object]) -> None:
            # Both adds are let into their write at once, when nothing keeps the second out; the wait of a lone add ends by itself.
            with contextlib.suppress(threading.BrokenBarrierError):
                together.wait(timeout=1)
            real(path, document)

        names = [f"{PROJECT}-run-{number}" for number in (1, 2)]
        with mock.patch.object(run_registry, "append_line", held):
            self.at_once(*(lambda name=name: self.registry.add("container", name, COMPOSE) for name in names))
        self.assertEqual([1, 2], sorted(entry.number for entry in self.registry.entries()))
        loaded = run_registry.Registry.load(self.folder / run_registry.REGISTRY_FILE)
        self.assertEqual(self.registry.entries(), loaded.entries())

    def test_proofs_ends_and_hashes_written_at_once_stay_whole_lines(self) -> None:
        made = self.registry.add("container", f"{PROJECT}-run-1", COMPOSE)
        ended = self.registry.add("container", f"{PROJECT}-run-2", COMPOSE)
        branch = self.registry.add("branch", f"proof_{RUN_HEX}")
        real = os.write

        def byte_by_byte(descriptor: int, data: Any) -> int:
            # A write that takes one byte at a time, so that a second writer's bytes land between them when nothing keeps it out.
            time.sleep(0.0002)
            return real(descriptor, data[:1])

        with mock.patch.object(os, "write", byte_by_byte):
            self.at_once(lambda: self.registry.created(made), lambda: self.registry.end_creation(ended, 1), lambda: self.registry.confirm(branch, HASH_ONE))
        loaded = run_registry.Registry.load(self.folder / run_registry.REGISTRY_FILE)
        found = loaded.entries()
        self.assertEqual((True, True, HASH_ONE), (loaded.owns(found[0]), loaded.ended(found[1]), loaded.hash_of(found[2])))


class Removing(RegistryCase):
    def test_a_resource_of_the_same_name_with_another_label_is_never_removed(self) -> None:
        entry = self.made("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.add("container", f"{PROJECT}-nessie-1", "com.docker.compose.project=surgical_risk")
        self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual([], self.engine.removed())

    def test_a_resource_that_the_run_did_not_register_is_never_removed_and_fails_the_read_back(self) -> None:
        mine = self.made("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.add("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.add("container", f"{PROJECT}-other-1", COMPOSE)
        self.assertTrue(self.cleaner.remove(mine))
        self.assertFalse(self.cleaner.read_back())
        self.assertEqual([f"{PROJECT}-nessie-1"], self.engine.removed())

    def test_only_an_entry_of_the_cleaner_s_own_registry_is_taken(self) -> None:
        self.registry.add("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.add("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.add("container", f"{PROJECT}-other-1", COMPOSE)
        # An entry made by hand, equal to the registered one or naming another resource under its number.
        for name in (f"{PROJECT}-nessie-1", f"{PROJECT}-other-1"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.cleaner.remove(run_registry.Entry(1, "container", name, COMPOSE))
        with self.assertRaises((TypeError, ValueError, AttributeError)):
            self.cleaner.remove(json.loads(json.dumps(f"{PROJECT}-nessie-1")))
        self.assertEqual([], self.engine.removed())

    def test_each_kind_of_docker_resource_is_removed_by_its_exact_name(self) -> None:
        names = {"container": f"{PROJECT}-kafka-1", "volume": f"{PROJECT}_kafka_data", "network": f"{PROJECT}_default"}
        for kind, name in names.items():
            entry = self.made(kind, name, COMPOSE)
            self.engine.add(kind, name, COMPOSE)
            self.assertTrue(self.cleaner.remove(entry), kind)
        self.assertEqual(sorted(names.values()), sorted(self.engine.removed()))
        self.assertTrue(self.cleaner.read_back())

    def test_an_image_tag_is_never_removed_and_the_read_back_does_not_read_it(self) -> None:
        """Owner decision B (Dec 15 2026): a run removes no image tag. The cleaner refuses the request, sends nothing, and the read-back reads no image."""
        name, label = f"replay_{RUN_HEX}:test", f"{run_registry.RUN_LABEL}={RUN_HEX}"
        entry = self.made("image", name, label)
        self.engine.add("image", name, label)
        sent = len(self.engine.commands)
        with self.assertRaises(ValueError):
            self.cleaner.remove(entry)
        self.assertTrue(self.cleaner.read_back())
        self.assertEqual([], self.engine.removed())
        self.assertEqual([], [words for words in self.engine.commands[sent:] if "image" in words], "a command of the cleanup is about an image")

    def test_a_resource_that_is_already_gone_needs_no_removal(self) -> None:
        entry = self.made("container", f"{PROJECT}-run-1", COMPOSE)
        self.assertTrue(self.cleaner.remove(entry))
        self.assertEqual([], self.engine.removed())

    def test_a_reference_is_deleted_only_with_its_type_and_the_hash_that_the_run_confirmed(self) -> None:
        cases = {
            "no hash": (None, ("BRANCH", HASH_ONE), False),
            "moved": (HASH_ONE, ("BRANCH", HASH_TWO), False),
            "other type": (HASH_ONE, ("TAG", HASH_ONE), False),
            "equal": (HASH_ONE, ("BRANCH", HASH_ONE), True),
        }
        for index, (case, (confirmed, live, deleted)) in enumerate(cases.items()):
            with self.subTest(case=case):
                name = f"proof_{index}_{RUN_HEX}"
                entry = self.registry.add("branch", name)
                if confirmed:
                    self.registry.confirm(entry, confirmed)
                self.catalog.held[name] = live
                self.assertEqual(deleted, self.cleaner.remove(entry))
                self.assertEqual(deleted, name not in self.catalog.held)

    def in_a_run(self, step: Callable[[Path], None]) -> None:
        """``step`` in the body of a started run, given the registered scratch folder that the run's own placement made and admitted."""

        def body(placement: data_cache.Placement) -> int:
            self.registry.placement = placement
            step(run_registry.scratch_folder(self.registry, "scratch"))
            return 0

        self.assertEqual(0, data_cache.started(body, ROOT / "runs"))

    def test_a_folder_is_removed_only_when_it_is_the_registered_folder_that_its_run_placed(self) -> None:
        def step(path: Path) -> None:
            (path / "kept.txt").write_text("x")
            self.assertTrue(self.cleaner.remove(self.registry.entries("folder")[0]))
            self.assertFalse(os.path.lexists(path))
            self.assertTrue(self.cleaner.read_back())

        self.in_a_run(step)

    def test_a_link_in_the_place_of_a_folder_is_not_followed(self) -> None:
        target = self.folder / "target"
        target.mkdir()

        def step(path: Path) -> None:
            path.rmdir()
            path.symlink_to(target)
            self.addCleanup(path.unlink, missing_ok=True)
            self.assertFalse(self.cleaner.remove(self.registry.entries("folder")[0]))
            self.assertTrue(target.is_dir())

        self.in_a_run(step)

    def test_an_unproved_container_is_neither_stopped_nor_removed_and_its_proof_holds_after_a_load(self) -> None:
        name = f"{PROJECT}-nessie-1"
        entry = self.registry.add("container", name, COMPOSE)
        self.engine.add("container", name, COMPOSE, running=True)
        self.assertEqual((False, False), (self.cleaner.stop(entry), self.cleaner.remove(entry)))
        self.assertEqual(({name}, []), (self.engine.running, self.engine.removed()))
        self.assertFalse(self.cleaner.read_back())
        self.registry.created(entry)
        loaded = run_registry.Registry.load(self.folder / run_registry.REGISTRY_FILE)
        held = run_registry.Cleaner(loaded, self.engine)
        self.assertEqual((True, True), (held.stop(loaded.entries()[0]), held.remove(loaded.entries()[0])))
        self.assertEqual((set(), [name]), (self.engine.running, self.engine.removed()))

    def test_a_proof_of_a_number_that_names_no_entry_refuses_the_loaded_registry(self) -> None:
        path = self.folder / run_registry.REGISTRY_FILE
        path.write_text(path.read_text() + json.dumps({"event": "created", "number": 1}) + "\n")
        with self.assertRaises(ValueError):
            run_registry.Registry.load(path)

    def test_a_stop_takes_only_the_registered_container_with_its_label(self) -> None:
        entry = self.made("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.add("container", f"{PROJECT}-nessie-1", COMPOSE, running=True)
        self.assertTrue(self.cleaner.stop(entry))
        self.assertEqual(set(), self.engine.running)


class CatalogData(RegistryCase):
    """The volume of the files that a catalog's tags name goes only after the catalog's own volume is gone or every tag is."""

    def cleaner_with_tag(self, catalog: Any) -> tuple[Engine, run_registry.Cleaner, run_registry.Entry]:
        label = f"{run_registry.COMPOSE_LABEL}={PROJECT}"
        engine = Engine()
        rocks = self.registry.add("volume", f"{PROJECT}_nessie_rocks", label)
        lake = self.registry.add("volume", f"{PROJECT}_lake_warehouse", label)
        for entry in (rocks, lake):
            engine.add("volume", entry.name, label)
            self.registry.created(entry)
        self.registry.confirm(self.registry.add("tag", f"stream_features_{RUN_HEX}"), HASH_ONE)
        return engine, run_registry.Cleaner(self.registry, engine, nessie=catalog, own_catalog=rocks, catalog_data=lake), lake

    def test_a_tag_that_the_catalog_still_holds_or_cannot_answer_for_keeps_the_data(self) -> None:
        held = Catalog()
        held.held[f"stream_features_{RUN_HEX}"] = ("TAG", HASH_ONE)
        refusing = SimpleNamespace(reference=mock.Mock(side_effect=NessieError("refused", status=500)))
        for case, catalog in (("held", held), ("no answer", refusing), ("no client", None)):
            with self.subTest(case):
                self.setUp()
                engine, cleaner, lake = self.cleaner_with_tag(catalog)
                self.assertFalse(cleaner.remove(lake))
                self.assertEqual([], engine.removed())

    def test_one_tag_that_is_gone_releases_nothing_while_another_tag_is_there(self) -> None:
        catalog = Catalog()
        catalog.held[f"stream_second_{RUN_HEX}"] = ("TAG", HASH_TWO)
        engine, cleaner, lake = self.cleaner_with_tag(catalog)
        self.registry.confirm(self.registry.add("tag", f"stream_second_{RUN_HEX}"), HASH_TWO)
        self.assertFalse(cleaner.remove(lake))
        self.assertEqual([], engine.removed())

    def test_a_tag_read_through_the_nessie_client_is_gone_only_on_one_decoded_reference_not_found(self) -> None:
        name = f"stream_features_{RUN_HEX}"
        for label, body, released in (
            ("control: one REFERENCE_NOT_FOUND", b'{"errorCode":"REFERENCE_NOT_FOUND","message":"x"}', True),
            ("an errorCode named twice with two values", b'{"errorCode":"CONTENT_NOT_FOUND","message":"x","errorCode":"REFERENCE_NOT_FOUND"}', False),
            ("REFERENCE_NOT_FOUND named twice", b'{"errorCode":"REFERENCE_NOT_FOUND","errorCode":"REFERENCE_NOT_FOUND","message":"x"}', False),
        ):
            with self.subTest(label):
                self.setUp()
                server = NessieServer()
                server.fail, server.fail_body = (f"/trees/{name}", 404), body
                engine, cleaner, lake = self.cleaner_with_tag(NessieClientOf(server))
                self.assertEqual(released, cleaner.remove(lake))
                self.assertEqual([lake.name] if released else [], engine.removed())

    def test_the_data_goes_when_a_read_says_that_every_tag_is_gone(self) -> None:
        engine, cleaner, lake = self.cleaner_with_tag(Catalog())
        self.assertTrue(cleaner.remove(lake))
        self.assertEqual([lake.name], engine.removed())

    def test_the_data_goes_when_the_catalog_volume_is_gone_and_stays_when_the_engine_cannot_say(self) -> None:
        engine, cleaner, lake = self.cleaner_with_tag(None)
        del engine.held[("volume", f"{PROJECT}_nessie_rocks")]
        engine.broken_listing = True
        self.assertFalse(cleaner.remove(lake))
        engine.broken_listing = False
        self.assertTrue(cleaner.remove(lake))
        self.assertEqual([lake.name], engine.removed())


UID_ONE = "00000000-1111-2222-3333-444444444444"
UID_TWO = "55555555-6666-7777-8888-999999999999"
RUN_LABEL = f"surgical-risk.run={RUN_HEX}"
PROBE = f"airbyte/probe-{RUN_HEX}"


# The kind and the API version (group/version) of the objects of each cluster kind, as the API writes them.
OBJECT_TYPES = {
    "pod": ("Pod", "v1"),
    "namespace": ("Namespace", "v1"),
    "configmap": ("ConfigMap", "v1"),
    "serviceaccount": ("ServiceAccount", "v1"),
    "job": ("Job", "batch/v1"),
    "deployment": ("Deployment", "apps/v1"),
}


def cluster_document(name: str, namespace: str, uid: str, labels: dict[str, str], kind: str = "pod") -> dict[str, Any]:
    metadata: dict[str, Any] = {"name": name, "uid": uid, "labels": dict(labels)}
    if namespace:
        metadata["namespace"] = namespace
    object_kind, version = OBJECT_TYPES[kind]
    return {"apiVersion": version, "kind": object_kind, "metadata": metadata}


# The API path of one object of each kind, as the cluster serves it.
API_PATHS = {
    "pod": r"/api/v1/namespaces/(?P<namespace>[^/]+)/pods/(?P<name>[^/?]+)",
    "configmap": r"/api/v1/namespaces/(?P<namespace>[^/]+)/configmaps/(?P<name>[^/?]+)",
    "serviceaccount": r"/api/v1/namespaces/(?P<namespace>[^/]+)/serviceaccounts/(?P<name>[^/?]+)",
    "job": r"/apis/batch/v1/namespaces/(?P<namespace>[^/]+)/jobs/(?P<name>[^/?]+)",
    "deployment": r"/apis/apps/v1/namespaces/(?P<namespace>[^/]+)/deployments/(?P<name>[^/?]+)",
    "namespace": r"/api/v1/namespaces/(?P<name>[^/?]+)",
}


def raw_target(path: str) -> tuple[str, str, str]:
    """The kind, namespace (empty for a namespace) and name of the object of an API path."""
    ((kind, found),) = [(kind, found) for kind, form in API_PATHS.items() if (found := re.fullmatch(form, path))]
    return kind, found.groupdict().get("namespace", ""), found["name"]


class Kube:
    """A cluster of objects by kind, namespace and name. It answers ``get`` with a field or label selector as a JSON list, ``delete`` by exact name, which
    deletes whatever holds the name, ``delete --raw`` with the delete options of its standard input, whose UID precondition it applies in the same step as the
    deletion, and ``wait --for=delete``. ``before_delete`` runs once, when a deletion reaches the cluster, before it is applied."""

    def __init__(self) -> None:
        self.held: dict[tuple[str, str, str], tuple[str, dict[str, str]]] = {}
        self.commands: list[list[str]] = []
        self.bodies: list[str] = []
        self.reply: str | None = None
        self.code = 0
        # What a raw deletion that the cluster applies answers in place of the deleted object, as the API writes it.
        self.delete_reply: Any = None
        self.delete_removes = True
        self.wait_code = 0
        self.before_delete: Callable[[], None] | None = None
        # The list as the API writes it at a raw path: its header, a kind that replaces the list's own, and whether the list holds what it should.
        self.header: Any = {"resourceVersion": "1"}
        self.list_kind: str | None = None
        self.list_version: str | None = None
        self.shows_items = True
        # A raw list that leaves the labels out of each object it selected, or that answers a read by name with every object of the kind.
        self.strips_labels = False
        self.ignores_field_selector = False

    def raw_list(self, path: str) -> str:
        """A raw read of a collection (``kubectl get --raw``): the objects of its kind, in its namespace or in all, that its field or label selector picks."""
        address, _, query = path.partition("?")
        parts = address.strip("/").split("/")
        plural = parts[-1]
        kind = next(name for name, (_, collection) in run_registry.CLUSTER_COLLECTIONS.items() if collection == plural)
        namespace = parts[parts.index("namespaces") + 1] if "namespaces" in parts[:-1] else None
        asked = {key: values[0] for key, values in parse_qs(query).items()}
        items = []
        for (held_kind, held_namespace, name), (uid, labels) in self.held.items():
            if held_kind != kind or (namespace is not None and held_namespace != namespace):
                continue
            if "fieldSelector" in asked and asked["fieldSelector"] != f"metadata.name={name}" and not self.ignores_field_selector:
                continue
            if "labelSelector" in asked:
                key, _, value = asked["labelSelector"].partition("=")
                if labels.get(key) != value:
                    continue
            document = cluster_document(name, held_namespace, uid, {} if self.strips_labels else labels)
            items.append({key: value for key, value in document.items() if key not in ("kind", "apiVersion")})
        list_kind = self.list_kind or f"{OBJECT_TYPES[kind][0]}List"
        version = self.list_version or OBJECT_TYPES[kind][1]
        return json.dumps({"apiVersion": version, "kind": list_kind, "metadata": self.header, "items": items if self.shows_items else []})

    def deleted(self, words: list[str], stdin: str | None) -> tuple[int, str]:
        if self.before_delete is not None:
            change, self.before_delete = self.before_delete, None
            change()
        if words[1] == "--raw":
            if words[3:] != ["-f", "-"] or stdin is None:
                raise AssertionError("a raw deletion reads its options from standard input")
            self.bodies.append(stdin)
            key = raw_target(words[2])
            wanted = json.loads(stdin).get("preconditions", {}).get("uid")
            if key in self.held and wanted is not None and self.held[key][0] != wanted:
                return 1, ""
        else:
            namespace = words[words.index("--namespace") + 1] if "--namespace" in words else ""
            key = (words[1], namespace, words[2])
        held = self.held.get(key)
        reply = "" if held is None else json.dumps(cluster_document(key[2], key[1], held[0], held[1], key[0]))
        if self.delete_reply is not None:
            reply = json.dumps(self.delete_reply)
        if self.delete_removes:
            self.held.pop(key, None)
        return self.code, reply if self.code == 0 else ""

    def add(self, kind: str, name: str, uid: str, labels: dict[str, str], namespace: str = "airbyte") -> None:
        self.held[(kind, namespace, name)] = (uid, labels)

    def __call__(self, words: list[str], stdin: str | None = None) -> tuple[int, str]:
        self.commands.append(list(words))
        verb, kind = words[0], words[1]
        namespace = words[words.index("--namespace") + 1] if "--namespace" in words else ""
        if verb == "delete":
            return self.deleted(words, stdin)
        if verb == "wait":
            kind, _, name = words[2].partition("/")
            return (self.wait_code or int((kind, namespace, name) in self.held)), ""
        if self.reply is not None or self.code != 0:
            return self.code, self.reply or ""
        if words[:2] == ["get", "--raw"]:
            return 0, self.raw_list(words[2])
        everywhere = "--all-namespaces" in words
        items = []
        for (held_kind, held_namespace, name), (uid, labels) in self.held.items():
            if held_kind != kind or not (everywhere or held_namespace == namespace):
                continue
            if "--field-selector" in words and words[words.index("--field-selector") + 1] != f"metadata.name={name}":
                continue
            if "--selector" in words:
                key, _, value = words[words.index("--selector") + 1].partition("=")
                if labels.get(key) != value:
                    continue
            items.append(cluster_document(name, held_namespace, uid, labels))
        # What kubectl writes of the API's list, which an earlier cleaner read: a List whose header is gone.
        return 0, json.dumps({"apiVersion": "v1", "kind": "List", "items": items if self.shows_items else [], "metadata": {}})

    def deletions(self) -> list[list[str]]:
        return [words for words in self.commands if words[0] == "delete"]


class ClusterProbe(RegistryCase):
    """The run's probe pod, created with the run label and proved by the UID that its creation reply names: shared by the cluster cases."""

    def labels(self) -> dict[str, str]:
        return {run_registry.RUN_LABEL: RUN_HEX}

    def probe(self, registry: run_registry.Registry, uid: str = UID_ONE, name: str = PROBE) -> run_registry.Entry:
        entry = registry.add("pod", name)
        namespace, _, short = name.partition("/")
        reply = json.dumps(cluster_document(short, namespace, uid, self.labels()))
        self.assertTrue(run_registry.cluster_created(registry, entry, 0, reply))
        return entry


class ClusterObjects(ClusterProbe):
    """Kubernetes objects (pods, namespaces, config maps, service accounts, jobs and deployments): registered by namespace and name before the create,
    proved only by the UID that the create answered, removed only after a read that shows the same name, namespace, UID and run label."""

    def test_a_cluster_object_is_registered_by_its_namespace_and_name_with_the_run_label(self) -> None:
        registry = self.registry
        for kind in ("pod", "configmap", "serviceaccount", "job", "deployment"):
            self.assertEqual(RUN_LABEL, registry.add(kind, f"airbyte/{kind}-{RUN_HEX}").label)
        registry.add("namespace", f"probe-{RUN_HEX}")
        refused: list[tuple[str, str, str | None]] = [
            ("pod", f"probe-{RUN_HEX}", None),
            ("pod", f"ns-{RUN_HEX}/probe", None),
            ("pod", f"airbyte/Probe-{RUN_HEX}", None),
            ("pod", f"airbyte/probe-{RUN_HEX}/other", None),
            ("pod", f"/probe-{RUN_HEX}", None),
            ("pod", PROBE, COMPOSE),
            ("pod", PROBE, f"surgical-risk.run=x{RUN_HEX}"),
            ("namespace", f"airbyte/probe-{RUN_HEX}", None),
        ]
        for kind, name, label in refused:
            with self.subTest(kind=kind, name=name, label=label), self.assertRaises(ValueError):
                registry.add(kind, name, label)
        self.assertTrue(registry.whole())

    def test_a_cluster_object_is_proved_only_by_the_uid_that_its_create_answered_with_its_name_namespace_and_label(self) -> None:
        registry = self.registry
        entry = registry.add("pod", PROBE)
        good = cluster_document(f"probe-{RUN_HEX}", "airbyte", UID_ONE, self.labels())
        text = json.dumps(good)
        refused = {
            "a failed create": (1, text),
            "a signal exit": (-9, text),
            "another name": (0, text.replace(f"probe-{RUN_HEX}", "probe-other")),
            "another namespace": (0, text.replace('"airbyte"', '"default"')),
            "no run label": (0, json.dumps(cluster_document(f"probe-{RUN_HEX}", "airbyte", UID_ONE, {}))),
            "a UID of another form": (0, text.replace(UID_ONE, "uid")),
            "no JSON": (0, "pod/probe created"),
            "a field named twice": (0, text.replace('"uid":', f'"uid": "{UID_TWO}", "uid":')),
        }
        for label, (code, out) in refused.items():
            with self.subTest(reply=label):
                self.assertFalse(run_registry.cluster_created(registry, entry, code, out))
                self.assertFalse(registry.owns(entry))
        with self.assertRaises(ValueError):
            registry.created(entry)
        with self.assertRaises(ValueError):
            registry.created_in_cluster(entry, "uid")
        self.assertTrue(run_registry.cluster_created(registry, entry, 0, text))
        self.assertTrue(registry.owns(entry))
        self.assertTrue(registry.whole())
        loaded = run_registry.Registry.load(registry.path)
        self.assertTrue(loaded.owns(loaded.entries("pod")[0]))

    def test_only_a_proved_object_that_reads_back_the_same_is_deleted(self) -> None:
        registry = self.registry
        entry = self.probe(registry)
        cases: dict[str, tuple[str, dict[str, str]]] = {
            "another UID": (UID_TWO, self.labels()),
            "another label": (UID_ONE, {run_registry.RUN_LABEL: "ffffffff"}),
        }
        for label, held in cases.items():
            with self.subTest(label):
                cluster = Kube()
                cluster.add("pod", f"probe-{RUN_HEX}", *held)
                self.assertFalse(run_registry.Cleaner(registry, Engine(), cluster=cluster).remove(entry))
                self.assertEqual([], cluster.deletions())
        for label, change in (("a failed read", {"code": 1}), ("a reply of another form", {"reply": '{"items": []}'})):
            with self.subTest(label):
                cluster = Kube()
                cluster.add("pod", f"probe-{RUN_HEX}", UID_ONE, self.labels())
                for name, value in change.items():
                    setattr(cluster, name, value)
                self.assertFalse(run_registry.Cleaner(registry, Engine(), cluster=cluster).remove(entry))
                self.assertEqual([], cluster.deletions())
        pending = registry.add("pod", f"airbyte/pending-{RUN_HEX}")
        cluster = Kube()
        cluster.add("pod", f"pending-{RUN_HEX}", UID_TWO, self.labels())
        self.assertFalse(run_registry.Cleaner(registry, Engine(), cluster=cluster).remove(pending))
        self.assertEqual([], cluster.commands)
        cluster = Kube()
        cleaner = run_registry.Cleaner(registry, Engine(), cluster=cluster)
        self.assertTrue(cleaner.remove(entry), "nothing of the name is there")
        self.assertEqual([], cluster.deletions())
        cluster.add("pod", f"probe-{RUN_HEX}", UID_ONE, self.labels())
        self.assertTrue(cleaner.remove(entry))
        self.assertEqual([["delete", "--raw", f"/api/v1/namespaces/airbyte/pods/probe-{RUN_HEX}", "-f", "-"]], cluster.deletions())
        self.assertEqual({}, cluster.held)

    def test_an_object_that_takes_the_name_between_the_read_and_the_delete_stays(self) -> None:
        """The deletion carries the proved UID as its precondition, so the cluster refuses it for any other object, whatever the read before it showed."""
        registry = self.registry
        entry = self.probe(registry)
        cluster = Kube()
        cluster.add("pod", f"probe-{RUN_HEX}", UID_ONE, self.labels())
        cluster.before_delete = lambda: cluster.add("pod", f"probe-{RUN_HEX}", UID_TWO, self.labels())
        self.assertFalse(run_registry.Cleaner(registry, Engine(), cluster=cluster).remove(entry))
        self.assertEqual({("pod", "airbyte", f"probe-{RUN_HEX}"): (UID_TWO, self.labels())}, cluster.held)

    def test_every_cluster_kind_is_deleted_at_its_own_path_with_the_uid_precondition_and_waited_for(self) -> None:
        for kind in run_registry.CLUSTER_KINDS:
            with self.subTest(kind=kind):
                self.setUp()
                namespace = "" if kind == "namespace" else "airbyte"
                short = f"{kind}-{RUN_HEX}"
                entry = self.registry.add(kind, f"{namespace}/{short}" if namespace else short)
                reply = json.dumps(cluster_document(short, namespace, UID_ONE, self.labels(), kind))
                self.assertTrue(run_registry.cluster_created(self.registry, entry, 0, reply))
                cluster = Kube()
                cluster.add(kind, short, UID_ONE, self.labels(), namespace=namespace)
                self.assertTrue(run_registry.Cleaner(self.registry, Engine(), cluster=cluster).remove(entry))
                self.assertEqual({}, cluster.held)
                ((_, flag, path, *_),) = cluster.deletions()
                self.assertEqual(("--raw", (kind, namespace, short)), (flag, raw_target(path)))
                expected = {"apiVersion": "v1", "kind": "DeleteOptions", "propagationPolicy": "Background", "preconditions": {"uid": UID_ONE}}
                self.assertEqual([expected], [json.loads(body) for body in cluster.bodies])
                scope = ["--namespace", namespace] if namespace else []
                self.assertEqual(["wait", "--for=delete", f"{kind}/{short}", *scope, "--timeout=120s"], cluster.commands[-1])

    def test_a_refused_deletion_or_an_object_that_does_not_go_in_time_is_no_removal(self) -> None:
        registry = self.registry
        entry = self.probe(registry)
        for label, change in (("the cluster refuses", {"delete_removes": False, "code": 0, "wait_code": 1}), ("the wait ends first", {"wait_code": 1})):
            with self.subTest(label):
                cluster = Kube()
                cluster.add("pod", f"probe-{RUN_HEX}", UID_ONE, self.labels())
                for name, value in change.items():
                    setattr(cluster, name, value)
                self.assertFalse(run_registry.Cleaner(registry, Engine(), cluster=cluster).remove(entry))
        cluster = Kube()
        cluster.add("pod", f"probe-{RUN_HEX}", UID_ONE, self.labels())
        cluster.before_delete = lambda: setattr(cluster, "code", 1)
        self.assertFalse(run_registry.Cleaner(registry, Engine(), cluster=cluster).remove(entry), "a deletion that exits 1 is no removal")
        self.assertEqual(["delete"], [words[0] for words in cluster.commands if words[0] in ("delete", "wait")], "nothing is waited for after it")

    def test_a_namespace_is_read_and_deleted_with_no_namespace_word(self) -> None:
        registry = self.registry
        entry = registry.add("namespace", f"probe-{RUN_HEX}")
        self.assertTrue(
            run_registry.cluster_created(registry, entry, 0, json.dumps(cluster_document(f"probe-{RUN_HEX}", "", UID_ONE, self.labels(), "namespace")))
        )
        cluster = Kube()
        cluster.add("namespace", f"probe-{RUN_HEX}", UID_ONE, self.labels(), namespace="")
        self.assertTrue(run_registry.Cleaner(registry, Engine(), cluster=cluster).remove(entry))
        self.assertEqual({}, cluster.held)
        self.assertTrue(all("--namespace" not in words for words in cluster.commands))

    def test_the_read_back_lists_every_cluster_kind_by_the_run_label_everywhere_and_each_registered_name(self) -> None:
        registry = self.registry
        entry = self.probe(registry)
        cluster = Kube()
        cleaner = run_registry.Cleaner(registry, Engine(), cluster=cluster)
        self.assertTrue(cleaner.read_back())
        labelled = [words[2] for words in cluster.commands if words[:2] == ["get", "--raw"] and "labelSelector=" in words[2]]
        self.assertTrue(all("/namespaces/" not in path for path in labelled), "every kind is listed in every namespace")
        collections = {path.partition("?")[0].rsplit("/", 1)[1] for path in labelled}
        self.assertEqual({collection for _, collection in run_registry.CLUSTER_COLLECTIONS.values()}, collections)
        left: dict[str, tuple[str, str, str, dict[str, str], str]] = {
            "an object of the run's label in another namespace": ("configmap", "made-by-a-job", UID_TWO, self.labels(), "default"),
            "a registered name without the label": ("pod", f"probe-{RUN_HEX}", UID_TWO, {}, "airbyte"),
        }
        for label, (kind, name, uid, labels, namespace) in left.items():
            with self.subTest(label):
                cluster.held = {}
                cluster.add(kind, name, uid, labels, namespace=namespace)
                self.assertFalse(cleaner.read_back())
        cluster.held = {}
        cluster.code = 1
        self.assertFalse(cleaner.read_back())
        cluster.code = 0
        cluster.add("pod", f"probe-{RUN_HEX}", UID_ONE, self.labels())
        self.assertTrue(cleaner.read_back(keep=[entry]), "a kept object that is there with its UID")
        cluster.held = {}
        self.assertFalse(cleaner.read_back(keep=[entry]), "a kept object that is not there")
        cluster.add("pod", f"probe-{RUN_HEX}", UID_TWO, self.labels())
        self.assertFalse(cleaner.read_back(keep=[entry]), "a kept object with another UID")
        cluster.held = {}
        registry.add("pod", f"airbyte/pending-{RUN_HEX}")
        self.assertFalse(cleaner.read_back(), "a pending entry is never clean")

    def test_a_list_that_is_not_the_whole_list_of_its_kind_is_no_answer_for_the_removal_or_the_read_back(self) -> None:
        """A shard, a list of another kind or one whose header is not a whole list's can leave out a registered object: the removal claims nothing and the
        read-back is not clean, and the object stays."""
        for label, change in (
            ("an empty shard that leaves the pod out", {"header": {"resourceVersion": "1", "shardInfo": {"selector": "x"}}, "shows_items": False}),
            ("an empty list of another kind", {"list_kind": "DeploymentList", "shows_items": False}),
            ("an empty list whose header is null", {"header": None, "shows_items": False}),
            ("an empty first page", {"header": {"resourceVersion": "1", "continue": "next"}, "shows_items": False}),
            ("an empty list whose version is a number", {"header": {"resourceVersion": 1}, "shows_items": False}),
            ("an empty list whose version is empty", {"header": {"resourceVersion": ""}, "shows_items": False}),
            ("an empty list whose header has no version", {"header": {}, "shows_items": False}),
            ("an empty list with an empty continue text", {"header": {"resourceVersion": "1", "continue": ""}, "shows_items": False}),
            ("an empty list that counts no item left", {"header": {"resourceVersion": "1", "remainingItemCount": 0}, "shows_items": False}),
        ):
            with self.subTest(label):
                self.setUp()
                entry = self.probe(self.registry)
                cluster = Kube()
                cluster.add("pod", f"probe-{RUN_HEX}", UID_ONE, self.labels())
                for name, value in change.items():
                    setattr(cluster, name, value)
                cleaner = run_registry.Cleaner(self.registry, Engine(), cluster=cluster)
                self.assertFalse(cleaner.remove(entry))
                self.assertFalse(cleaner.read_back())
                self.assertEqual([], cluster.deletions())
                self.assertIn(("pod", "airbyte", f"probe-{RUN_HEX}"), cluster.held)

    def test_a_list_counts_only_when_every_object_of_it_is_of_the_selector_that_was_asked_for(self) -> None:
        """A kept object with its proved UID that the run-label listing shows without the run label is no answer, and a read by name that answers with
        another name is none either: the read-back is not clean and nothing is deleted."""
        entry = self.probe(self.registry)
        cluster = Kube()
        cluster.add("pod", f"probe-{RUN_HEX}", UID_ONE, self.labels())
        cleaner = run_registry.Cleaner(self.registry, Engine(), cluster=cluster)
        self.assertTrue(cleaner.read_back(keep=[entry]), "the kept pod with its UID and the run label")
        cluster.strips_labels = True
        self.assertFalse(cleaner.read_back(keep=[entry]), "the kept pod listed by the run label without that label")
        self.assertFalse(cleaner.remove(entry))
        self.assertEqual([], cluster.deletions())
        cluster.strips_labels = False
        cluster.add("pod", f"other-{RUN_HEX}", UID_TWO, {})
        cluster.ignores_field_selector = True
        self.assertFalse(cleaner.remove(entry), "a read by name that answers with an object of another name")
        self.assertEqual([], cluster.deletions())
        self.assertIn(("pod", "airbyte", f"probe-{RUN_HEX}"), cluster.held)

    def test_a_list_that_is_not_whole_is_no_answer_and_never_reads_clean_or_gone(self) -> None:
        registry = self.registry
        entry = self.probe(registry)
        cluster = Kube()
        cleaner = run_registry.Cleaner(registry, Engine(), cluster=cluster)
        self.assertTrue(cleaner.read_back(), "control: a whole empty list")
        whole = {"apiVersion": "v1", "kind": "PodList", "items": []}
        partial: dict[str, dict[str, Any]] = {
            "a continue token and items to come": {**whole, "metadata": {"resourceVersion": "1", "continue": "eyJ2IjoibmV4dCJ9", "remainingItemCount": 3}},
            "a continue token only": {**whole, "metadata": {"resourceVersion": "1", "continue": "eyJ2IjoibmV4dCJ9"}},
            "items to come only": {**whole, "metadata": {"resourceVersion": "1", "remainingItemCount": 3}},
            "a continue token that is no text": {**whole, "metadata": {"resourceVersion": "1", "continue": 7}},
            "no metadata": whole,
            "metadata that is no object": {**whole, "metadata": "x"},
            "another kind": {**whole, "kind": "List", "metadata": {"resourceVersion": "1"}},
        }
        for label, document in partial.items():
            with self.subTest(label):
                cluster.reply = json.dumps(document)
                self.assertIsNone(cleaner.cluster_items("pod", None, {"labelSelector": f"{run_registry.RUN_LABEL}={RUN_HEX}"}))
                self.assertFalse(cleaner.read_back())
                self.assertFalse(cleaner.remove(entry), "a partial list is no proof that the object is gone")
        self.assertEqual([], cluster.deletions())

    def test_a_cluster_object_with_no_cluster_to_ask_is_never_removed_or_read_clean(self) -> None:
        registry = self.registry
        entry = self.probe(registry)
        cleaner = run_registry.Cleaner(registry, Engine())
        self.assertFalse(cleaner.remove(entry))
        self.assertFalse(cleaner.read_back())


class BoundClusterReplies(ClusterProbe):
    """A creation reply and a list count only when the one shared reader binds them to the request: the kind and the exact API version of the object or the
    list that was asked for, and no UID twice. A local Docker read counts only with nothing on standard error."""

    def test_a_creation_reply_of_another_kind_or_api_version_never_proves_the_pod(self) -> None:
        good = cluster_document(f"probe-{RUN_HEX}", "airbyte", UID_ONE, self.labels())
        for label, reply in (
            ("a Job with the pod's name, namespace, label and a UID", {**good, "apiVersion": "batch/v1", "kind": "Job"}),
            ("a Pod of API version v2", {**good, "apiVersion": "v2"}),
            ("no kind and no API version", {"metadata": good["metadata"]}),
        ):
            with self.subTest(reply=label):
                self.setUp()
                entry = self.registry.add("pod", PROBE)
                self.assertFalse(run_registry.cluster_created(self.registry, entry, 0, json.dumps(reply)))
                self.assertFalse(self.registry.owns(entry))

    def test_an_empty_list_of_another_api_version_is_no_removal_and_no_clean_read_back(self) -> None:
        for version in ("v2", "apps/v1"):
            with self.subTest(version=version):
                self.setUp()
                entry = self.probe(self.registry)
                cluster = Kube()
                cluster.add("pod", f"probe-{RUN_HEX}", UID_ONE, self.labels())
                cluster.list_version, cluster.shows_items = version, False
                cleaner = run_registry.Cleaner(self.registry, Engine(), cluster=cluster)
                self.assertFalse(cleaner.remove(entry))
                self.assertFalse(cleaner.read_back())
                self.assertEqual([], cluster.deletions())

    def test_a_list_that_holds_one_uid_twice_is_no_answer(self) -> None:
        entry = self.probe(self.registry)
        cluster = Kube()
        cluster.add("pod", f"probe-{RUN_HEX}", UID_ONE, self.labels())
        cluster.add("pod", f"twin-{RUN_HEX}", UID_ONE, self.labels())
        cleaner = run_registry.Cleaner(self.registry, Engine(), cluster=cluster)
        self.assertIsNone(cleaner.cluster_items("pod", None, {"labelSelector": f"{run_registry.RUN_LABEL}={RUN_HEX}"}))
        self.assertFalse(cleaner.read_back(keep=[entry]))

    def test_a_local_docker_read_with_a_diagnostic_on_standard_error_is_no_answer(self) -> None:
        cut = mock.Mock(return_value=SimpleNamespace(returncode=0, stdout="", stderr="listing cut\n"))
        with mock.patch.object(proven_gate, "run_command", cut):
            code, out = run_registry.local_docker(5)(["ps", "--all", "--format", "{{.Names}}"])
        self.assertIsNone(run_registry.listed_names("container", code, out))
        clean = mock.Mock(return_value=SimpleNamespace(returncode=0, stdout="", stderr=""))
        with mock.patch.object(proven_gate, "run_command", clean):
            self.assertEqual([], run_registry.listed_names("container", *run_registry.local_docker(5)(["ps"])))

    def test_the_local_docker_sends_each_command_to_the_run_s_one_docker_target(self) -> None:
        clean = mock.Mock(return_value=SimpleNamespace(returncode=0, stdout="", stderr=""))
        with mock.patch.object(proven_gate, "run_command", clean), mock.patch.object(run_registry, "docker_env", return_value={"SYNTHETIC": "target"}):
            run_registry.local_docker(5)(["ps"])
        self.assertEqual({"SYNTHETIC": "target"}, clean.call_args.kwargs.get("env"))

    def test_a_runner_s_own_reader_keeps_the_error_text_of_each_command(self) -> None:
        warned = mock.Mock(return_value=SimpleNamespace(returncode=1, stdout="", stderr="synthetic warning\n"))
        self.assertEqual((1, "", "synthetic warning\n"), run_registry.command_reader(warned, 5)(["container", "inspect", "synthetic"]))
        # Rule M4.1(a): each read goes to the run's one resolved Docker target.
        self.assertEqual([mock.call("docker", ["container", "inspect", "synthetic"], timeout=5, env=run_registry.docker_env())], warned.call_args_list)


class OwnershipEvidence(unittest.TestCase):
    """Lead rule E6(2): only an inspect of the exact name, which exits 0 with no error text and whose whole reply (one JSON object ending in a line break)
    holds the run's label, proves that the run owns a Docker resource. The type is the inspect's own (``container inspect``), and a name that Docker could
    read as an ID prefix (hex only) is never proved. Anything else is no proof, and no absence either: the mark stays and nothing is removed."""

    def setUp(self) -> None:
        self.registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="ownership_"))), RUN_HEX)
        self.labels = json.dumps({"surgical-risk.run": RUN_HEX}) + "\n"

    def local(self, inspect: tuple[int, str, str], listing: tuple[int, str, str] = (0, "", "")) -> mock.Mock:
        """``run_command`` of the local adapter: the inspect gives ``inspect``, each listing ``listing`` and any other command fails."""

        def run(program: str, words: list[str], **_: Any) -> SimpleNamespace:
            code, out, err = inspect if words[1:2] == ["inspect"] else listing if words[:1] == ["ps"] or words[1:2] == ["ls"] else (1, "", "")
            return SimpleNamespace(returncode=code, stdout=out, stderr=err)

        return mock.Mock(side_effect=run)

    def labelled(self, name: str, inspect: tuple[int, str, str], listing: tuple[int, str, str] = (0, "", "")) -> tuple[bool | None, bool]:
        """What the local cleaner's read of ``name`` says (True: the run's, None: absent, False: no answer) and whether a sent entry of it is proved."""
        entry = self.registry.add("container", name)
        self.registry.sending(entry)
        # The engine's reply names the resource beside its labels: the bare labels of a case stand for that whole reply.
        code, out, err = inspect
        for labels in re.findall(r"^\{\"surgical-risk\.run\": \"\w+\"\}", out):
            out = out.replace(labels, json.dumps({"Name": f"/{name}", "Labels": json.loads(labels)}))
        with mock.patch.object(proven_gate, "run_command", self.local((code, out, err), listing)):
            cleaner = run_registry.Cleaner(self.registry, run_registry.local_docker(5))
            return cleaner.labelled(entry), cleaner.prove(entry)

    def test_a_whole_reply_with_the_run_s_label_exit_0_and_no_error_text_proves_the_owner(self) -> None:
        self.assertEqual((True, True), self.labelled(f"probe-{RUN_HEX}-whole", (0, self.labels, "")))

    def test_any_other_reply_of_a_present_name_is_no_proof_and_no_absence(self) -> None:
        cases = {
            "an error text beside the label": (0, self.labels, "synthetic incomplete read\n"),
            "a reply with no line break": (0, self.labels.rstrip("\n"), ""),
            "a cut reply": (0, self.labels[:12], ""),
            "the label with a failed exit": (1, self.labels, ""),
            "another run's label": (0, json.dumps({"surgical-risk.run": "ffffffff"}) + "\n", ""),
        }
        for number, (case, inspect) in enumerate(cases.items()):
            with self.subTest(case=case):
                self.assertEqual((False, False), self.labelled(f"probe-{RUN_HEX}-{number}", inspect))

    def test_a_name_that_docker_could_read_as_an_id_prefix_is_never_proved(self) -> None:
        self.assertEqual((False, False), self.labelled("0a1b2c3d", (0, self.labels, "")))

    def test_a_missing_name_diagnostic_beside_a_clean_empty_listing_is_absent(self) -> None:
        missing = (1, "", f"Error response from daemon: No such container: probe-{RUN_HEX}-gone\n")
        self.assertEqual((None, False), self.labelled(f"probe-{RUN_HEX}-gone", missing))

    def test_a_listing_with_an_error_text_is_no_absence(self) -> None:
        self.assertEqual((False, False), self.labelled(f"probe-{RUN_HEX}-warned", (1, "", ""), (0, "", "synthetic listing stopped early\n")))

    def test_a_removed_resource_reads_back_gone_beside_docker_s_missing_name_diagnostic(self) -> None:
        engine = Engine()
        cleaner = run_registry.Cleaner(self.registry, run_registry.TwoStreams(engine.apart))
        entry = self.registry.add("container", f"probe-{RUN_HEX}-removed")
        engine.add(entry.kind, entry.name, entry.label)
        self.registry.created(entry)
        self.assertEqual((True, True, None, True), (cleaner.labelled(entry), cleaner.remove(entry), cleaner.labelled(entry), cleaner.read_back()))

    def test_the_local_reader_gives_each_command_s_error_text_apart(self) -> None:
        with mock.patch.object(proven_gate, "run_command", self.local((0, self.labels, "synthetic warning\n"))):
            self.assertEqual((0, self.labels, "synthetic warning\n"), run_registry.local_reader(5)(["container", "inspect", "synthetic"]))


class WholeRepliesOfTheCleaner(ClusterProbe):
    """A deletion counts as the run's only when its answer is the run's object or the API's Status of success about it, and a Docker listing counts only
    when it is whole: each name once and the last name ended by its line break."""

    def test_a_deletion_answered_with_another_object_is_never_the_runs_deletion(self) -> None:
        good = cluster_document(f"probe-{RUN_HEX}", "airbyte", UID_ONE, self.labels())
        success = {"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Success", "code": 200}
        for label, reply, removed in (
            ("the run's pod", None, True),
            ("a Status of success about the pod", success | {"details": {"name": f"probe-{RUN_HEX}", "kind": "pods", "uid": UID_ONE}}, True),
            ("a Secret of the pod's name", {**good, "kind": "Secret"}, False),
            ("the pod of another UID", cluster_document(f"probe-{RUN_HEX}", "airbyte", UID_TWO, self.labels()), False),
            ("another pod", cluster_document(f"other-{RUN_HEX}", "airbyte", UID_ONE, self.labels()), False),
            ("a Status of success about another pod", success | {"details": {"name": f"other-{RUN_HEX}", "kind": "pods", "uid": UID_ONE}}, False),
            ("a Status of failure", {**success, "status": "Failure", "code": 409, "reason": "Conflict"}, False),
            ("no reply", "", False),
        ):
            with self.subTest(reply=label):
                self.setUp()
                entry = self.probe(self.registry)
                cluster = Kube()
                cluster.add("pod", f"probe-{RUN_HEX}", UID_ONE, self.labels())
                cluster.delete_reply = reply
                self.assertEqual(removed, run_registry.Cleaner(self.registry, Engine(), cluster=cluster).remove(entry))
                self.assertEqual(1, len(cluster.deletions()))

    def test_a_kept_container_that_a_listing_shows_twice_is_no_clean_read_back(self) -> None:
        container = self.made("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.add("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.assertTrue(self.cleaner.read_back(keep=[container]))
        self.engine.listed_twice.add(f"{PROJECT}-nessie-1")
        self.assertFalse(self.cleaner.read_back(keep=[container]))

    def test_a_listing_cut_before_its_last_line_break_is_no_answer(self) -> None:
        container = self.made("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.add("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.cut_listing = True
        self.assertFalse(self.cleaner.read_back(keep=[container]))
        self.assertIsNone(run_registry.listed_names("container", 0, f"{PROJECT}-nessie-1"))
        self.assertEqual([], run_registry.listed_names("container", 0, ""))


HOST_IDENTITY = "2049:7001"
OTHER_IDENTITY = "2049:7002"


class HostFolderStandIn:
    """The folders of a host as the cleaner's adapter reaches them: ``held(path)`` says whether a real folder of exactly that path is there, or ``None``
    when the host did not answer so, and ``delete(path, identity)`` removes that one tree in one step, only while the folder at the path has that identity
    (a device and an inode number) and refuses any other. ``before_delete`` runs between the cleaner's read and that step, as a swap of the folder would."""

    def __init__(self) -> None:
        self.folders: set[str] = set()
        self.identities: dict[str, str] = {}
        self.deleted: list[str] = []
        self.answers = True
        self.delete_succeeds = True
        self.before_delete: Callable[[], None] | None = None

    def held(self, path: str) -> bool | None:
        return path in self.folders if self.answers else None

    def replace(self, path: str) -> None:
        """Another folder takes the place of the one at ``path``: it has another identity and the original is no longer there."""
        self.folders.add(path)
        self.identities[path] = OTHER_IDENTITY

    def delete(self, path: str, identity: str) -> bool:
        if self.before_delete is not None:
            self.before_delete()
        if path in self.folders and self.identities.get(path, HOST_IDENTITY) != identity:
            return False
        self.deleted.append(path)
        if self.delete_succeeds:
            self.folders.discard(path)
        return self.delete_succeeds


STAGED = f"/staging/planted_{RUN_HEX}_fault"


class HostFolders(RegistryCase):
    """A folder that the run makes on a host or in a container there, which this computer cannot reach as a path: registered by its whole path, whose last
    part holds the run's token, proved only by the run's own exclusive create of it, and removed and read back through an adapter."""

    def setUp(self) -> None:
        super().setUp()
        self.hosts = HostFolderStandIn()
        self.cleaner = run_registry.Cleaner(self.registry, self.engine, host_folders=self.hosts)

    def made_on_host(self, path: str = STAGED) -> run_registry.Entry:
        entry = self.made("hostfolder", path)
        self.hosts.folders.add(path)
        return entry

    def test_a_host_folder_is_proved_only_with_the_identity_that_its_exclusive_create_read(self) -> None:
        entry = self.registry.add("hostfolder", STAGED)
        for label, identity in (("none", None), ("a word", "folder"), ("a path", STAGED), ("one number", "2049"), ("signs", "-1:7"), ("a space", "1 :2")):
            with self.subTest(identity=label), self.assertRaises(ValueError):
                self.registry.created(entry, identity=identity)
            self.assertEqual([entry], self.registry.unresolved())
        self.registry.created(entry, identity=HOST_IDENTITY)
        self.assertEqual((HOST_IDENTITY, []), (self.registry.identity_of(entry), self.registry.unresolved()))

    def test_only_a_folder_has_an_identity(self) -> None:
        for kind, name in (("volume", f"{PROJECT}_postgres_data"), ("object", f"warehouse/probe_{RUN_HEX}"), ("topic", f"replay_events_{RUN_HEX}")):
            entry = self.registry.add(kind, name, COMPOSE if kind == "volume" else None)
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                self.registry.created(entry, "a-version" if kind == "object" else None, identity=HOST_IDENTITY)

    def test_the_removal_asks_the_host_for_the_identity_that_was_proved_and_nothing_else(self) -> None:
        entry = self.made_on_host()
        with mock.patch.object(self.hosts, "delete", wraps=self.hosts.delete) as asked:
            self.assertTrue(self.cleaner.remove(entry))
        self.assertEqual([mock.call(STAGED, HOST_IDENTITY)], asked.call_args_list)

    def test_the_identity_that_is_asked_is_the_one_that_this_run_proved_whatever_it_is(self) -> None:
        entry = self.registry.add("hostfolder", STAGED)
        self.registry.created(entry, identity="2049:7009")
        self.hosts.folders.add(STAGED)
        self.hosts.identities[STAGED] = "2049:7009"
        self.assertTrue(self.cleaner.remove(entry))
        self.assertEqual([STAGED], self.hosts.deleted)

    def test_a_folder_that_took_the_place_of_the_original_is_never_removed_and_the_run_is_not_clean(self) -> None:
        entry = self.made_on_host()
        self.hosts.replace(STAGED)
        self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual(([], True), (self.hosts.deleted, STAGED in self.hosts.folders))
        self.assertFalse(self.cleaner.read_back())

    def test_a_folder_that_takes_the_place_between_the_read_and_the_removal_is_never_removed_and_the_run_is_not_clean(self) -> None:
        entry = self.made_on_host()
        self.hosts.before_delete = lambda: self.hosts.replace(STAGED)
        self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual(([], True), (self.hosts.deleted, STAGED in self.hosts.folders))
        self.assertFalse(self.cleaner.read_back())
        # The run is no cleaner when the replacement goes: the original is not at its path either, and nothing says that it was removed.
        self.hosts.before_delete = None
        self.assertFalse(self.cleaner.remove(entry))

    def test_a_host_folder_is_registered_by_a_whole_plain_path_whose_last_part_holds_the_token_with_the_run_label(self) -> None:
        self.assertEqual(RUN_LABEL, self.registry.add("hostfolder", STAGED).label)
        refused: list[tuple[str, str | None]] = [
            (f"/staging/{RUN_HEX}/planted", None),
            ("/staging/planted_fault", None),
            (f"staging/planted_{RUN_HEX}", None),
            (f"{STAGED}/", None),
            (f"/staging/../planted_{RUN_HEX}", None),
            (f"/staging//planted_{RUN_HEX}", None),
            (f"{STAGED}\nmore", None),
            (STAGED, COMPOSE),
        ]
        for path, label in refused:
            with self.subTest(path=path, label=label), self.assertRaises(ValueError):
                self.registry.add("hostfolder", path, label)
        self.assertEqual(1, len(self.registry.entries("hostfolder")))

    def test_a_pending_host_folder_is_never_removed_and_is_not_clean(self) -> None:
        entry = self.registry.add("hostfolder", STAGED)
        self.hosts.folders.add(STAGED)
        self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual([], self.hosts.deleted)
        self.assertEqual([entry], self.registry.unresolved())
        self.assertFalse(self.cleaner.read_back())
        self.hosts.folders.clear()
        self.assertFalse(self.cleaner.read_back())

    def test_only_a_create_that_succeeded_proves_it_and_one_that_was_refused_leaves_it_to_the_read_back(self) -> None:
        entry = self.registry.add("hostfolder", STAGED)
        with self.assertRaises(ValueError):
            self.registry.created(entry, "a-version")
        self.registry.end_creation(entry, -9)
        self.assertEqual([entry], self.registry.unresolved())
        self.registry.end_creation(entry, 1)
        self.assertEqual(([], False), (self.registry.unresolved(), self.registry.owns(entry)))
        # The create was refused because something is at that path: it is never removed, and the run is not clean while it is there.
        self.hosts.folders.add(STAGED)
        self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual([], self.hosts.deleted)
        self.assertFalse(self.cleaner.read_back())
        self.hosts.folders.clear()
        self.assertTrue(self.cleaner.read_back())

    def test_an_owned_host_folder_is_removed_through_the_adapter_and_read_back(self) -> None:
        entry = self.made_on_host()
        self.assertFalse(self.cleaner.read_back())
        self.assertTrue(self.cleaner.remove(entry))
        self.assertEqual([STAGED], self.hosts.deleted)
        self.assertTrue(self.cleaner.read_back())
        # What is already gone is not removed again.
        self.assertTrue(self.cleaner.remove(entry))
        self.assertEqual([STAGED], self.hosts.deleted)

    def test_a_host_that_does_not_say_whether_the_folder_is_there_removes_nothing_and_is_not_clean(self) -> None:
        entry = self.made_on_host()
        self.hosts.answers = False
        self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual([], self.hosts.deleted)
        self.hosts.folders.clear()
        self.assertFalse(self.cleaner.read_back())

    def test_a_removal_that_fails_or_removes_nothing_is_not_clean(self) -> None:
        entry = self.made_on_host()
        self.hosts.delete_succeeds = False
        self.assertFalse(self.cleaner.remove(entry))
        self.assertFalse(self.cleaner.read_back())

    def test_with_no_adapter_nothing_is_removed_and_nothing_reads_back_clean(self) -> None:
        entry = self.made_on_host()
        cleaner = run_registry.Cleaner(self.registry, self.engine)
        self.assertFalse(cleaner.remove(entry))
        self.assertFalse(cleaner.read_back())

    def test_a_kept_host_folder_must_be_there(self) -> None:
        entry = self.made_on_host()
        self.assertTrue(self.cleaner.read_back([entry]))
        self.hosts.folders.clear()
        self.assertFalse(self.cleaner.read_back([entry]))

    def test_an_adapter_whose_call_gets_no_answer_is_no_proof(self) -> None:
        entry = self.made_on_host()

        with mock.patch.object(self.hosts, "held", side_effect=TimeoutError("the host did not answer")):
            self.assertFalse(self.cleaner.remove(entry))
            self.assertFalse(self.cleaner.read_back())
        self.assertEqual([], self.hosts.deleted)

    def test_the_file_loads_back_with_the_proof(self) -> None:
        entry = self.made_on_host()
        self.assertTrue(self.registry.whole())
        loaded = run_registry.Registry.load(self.folder / run_registry.REGISTRY_FILE)
        (again,) = loaded.entries("hostfolder")
        self.assertEqual((entry.name, True, HOST_IDENTITY), (again.name, loaded.owns(again), loaded.identity_of(again)))


class FolderIdentity(RegistryCase):
    """A folder on this computer is the run's to remove only while it is the directory that the run's own ``mkdir`` made: the identity that is read right
    after that create (device and inode) is on disk with the proof. The removal never acts on a name that another actor can replace after the check: it moves
    the folder by a rename that refuses an existing name into a staging folder that the run made (mode 0700, registered before it was made, its identity
    recorded), under a name that cannot exist yet, and reads and removes it there."""

    def made_folder(self) -> tuple[run_registry.Entry, Path]:
        path = run_registry.scratch_folder(self.registry, "scratch", within=self.folder)
        (entry,) = self.registry.entries("folder")
        return entry, path

    def staging(self) -> Path:
        """The staging folder beside the run's folders, in the folder as the run's placement resolved it."""
        return self.folder.resolve() / f"{run_registry.STAGING}{RUN_HEX}"

    def swap(self, path: Path, kept: Path) -> None:
        """Another directory takes the place of the one at ``path``, whose original goes to ``kept``."""
        path.rename(kept)
        path.mkdir()
        (path / "theirs.txt").write_text("kept")

    def leftovers(self) -> list[str]:
        return sorted(item.name for item in self.folder.iterdir() if item.name != run_registry.REGISTRY_FILE)

    def test_a_scratch_folder_is_proved_with_the_identity_of_the_directory_that_was_made_and_the_file_loads_back_with_it(self) -> None:
        entry, path = self.made_folder()
        found = path.lstat()
        self.assertEqual(f"{found.st_dev}:{found.st_ino}", self.registry.identity_of(entry))
        self.assertTrue(self.registry.whole())
        loaded = run_registry.Registry.load(self.folder / run_registry.REGISTRY_FILE)
        self.assertEqual(self.registry.identity_of(entry), loaded.identity_of(loaded.entries("folder")[0]))

    def test_a_folder_that_is_proved_without_an_identity_is_never_removed_here(self) -> None:
        path = self.folder / f"scratch_{RUN_HEX}"
        path.mkdir()
        (path / "theirs.txt").write_text("kept")
        entry = self.registry.add("folder", str(path))
        self.registry.created(entry)
        self.assertEqual(None, self.registry.identity_of(entry))
        self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual("kept", (path / "theirs.txt").read_text())
        self.assertFalse(self.cleaner.read_back())

    def test_only_a_well_formed_identity_of_a_folder_is_taken(self) -> None:
        path = self.folder / f"scratch_{RUN_HEX}"
        entry = self.registry.add("folder", str(path))
        for identity in ("", "folder", "1", "1:", ":2", "-1:2", "1:2:3", "1 :2"):
            with self.subTest(identity=identity), self.assertRaises(ValueError):
                self.registry.created(entry, identity=identity)
        self.assertEqual([entry], self.registry.unresolved())

    def test_the_directory_that_the_run_made_is_removed_with_its_staging_folder_and_reads_back_as_gone(self) -> None:
        entry, path = self.made_folder()
        (path / "inner").mkdir()
        (path / "inner" / "file.txt").write_text("x")
        self.assertTrue(self.cleaner.remove(entry))
        self.assertEqual([], self.leftovers())
        self.assertTrue(self.cleaner.read_back())
        self.assertTrue(self.cleaner.remove(entry), "what is already gone is not removed again")

    def test_the_staging_folder_is_registered_before_it_is_made_is_private_and_has_its_identity_recorded(self) -> None:
        entry, path = self.made_folder()
        seen: list[tuple[bool, list[str]]] = []
        real = run_registry.rename_noreplace

        def looking(source: Path, target: Path) -> None:
            staging = self.staging()
            seen.append((staging.is_dir(), [line["name"] for line in self.lines() if line["event"] == "add"]))
            self.assertEqual(0o700, staging.stat().st_mode & 0o777)
            real(source, target)

        with mock.patch.object(run_registry, "rename_noreplace", looking):
            self.assertTrue(self.cleaner.remove(entry))
        ((made, names),) = seen
        self.assertTrue(made)
        self.assertIn(str(self.staging()), names)
        (staging_entry,) = [item for item in self.registry.entries("folder") if item.name == str(self.staging())]
        self.assertTrue(self.registry.owns(staging_entry))
        self.assertIsNotNone(self.registry.identity_of(staging_entry))
        self.assertTrue(self.registry.whole())

    def test_the_move_goes_to_a_name_that_cannot_exist_yet_and_never_onto_an_existing_name(self) -> None:
        entry, path = self.made_folder()
        taken = self.staging() / f"{path.name}_{entry.number}"
        real = run_registry.rename_noreplace
        calls: list[Path] = []

        def appears(source: Path, target: Path) -> None:
            calls.append(target)
            target.mkdir()
            (target / "theirs.txt").write_text("kept")
            real(source, target)

        with mock.patch.object(run_registry, "rename_noreplace", appears):
            self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual([taken], calls)
        self.assertTrue(path.is_dir(), "the registered folder stays where it was")
        self.assertEqual("kept", (taken / "theirs.txt").read_text(), "what held the name is not replaced")
        self.assertFalse(self.cleaner.read_back())

    def test_a_removal_with_no_rename_that_refuses_an_existing_name_moves_and_removes_nothing(self) -> None:
        entry, path = self.made_folder()
        (path / "inner.txt").write_text("kept")
        with mock.patch.object(run_registry, "rename_noreplace", side_effect=OSError(errno.ENOSYS, "no such rename")):
            self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual("kept", (path / "inner.txt").read_text())
        self.assertFalse(self.cleaner.read_back())

    def test_with_no_rename_that_refuses_an_existing_name_the_rename_moves_nothing_and_says_so(self) -> None:
        source, target = self.folder / "source", self.folder / "target"
        source.mkdir()
        (source / "inside.txt").write_text("x")
        for platform in ("linux", "darwin", "other"):
            with (
                self.subTest(platform=platform),
                mock.patch("ctypes.CDLL", lambda *_, **__: SimpleNamespace()),
                mock.patch.object(sys, "platform", platform),
            ):
                with self.assertRaises(OSError) as refused:
                    run_registry.rename_noreplace(source, target)
                self.assertEqual(errno.ENOSYS, refused.exception.errno)
                self.assertEqual("x", (source / "inside.txt").read_text())
                self.assertFalse(target.exists())

    def test_a_folder_beside_a_kept_one_that_is_not_the_staging_folder_is_not_clean_while_it_is_there(self) -> None:
        run_registry.scratch_folder(self.registry, "kept", within=self.folder)
        run_registry.scratch_folder(self.registry, "other", within=self.folder)
        kept = next(entry for entry in self.registry.entries("folder") if Path(entry.name).name.startswith("kept"))
        self.assertFalse(self.cleaner.read_back(keep=[kept]), "a registered folder that is still there and neither kept nor the staging folder")

    def test_the_rename_refuses_a_name_that_anything_holds_and_moves_to_a_free_one(self) -> None:
        source, taken, free = self.folder / "source", self.folder / "taken", self.folder / "free"
        source.mkdir()
        (source / "inside.txt").write_text("x")
        for label, make in (("a file", lambda: taken.write_text("theirs")), ("an empty folder", taken.mkdir)):
            with self.subTest(taken=label):
                make()
                with self.assertRaises(FileExistsError):
                    run_registry.rename_noreplace(source, taken)
                self.assertTrue((source / "inside.txt").exists())
                if taken.is_dir():
                    taken.rmdir()
                else:
                    taken.unlink()
        run_registry.rename_noreplace(source, free)
        self.assertEqual("x", (free / "inside.txt").read_text())
        self.assertFalse(source.exists())

    def test_a_directory_that_took_the_place_of_the_folder_is_never_removed_and_the_run_is_not_clean(self) -> None:
        entry, path = self.made_folder()
        kept = self.folder / "original"
        self.swap(path, kept)
        with mock.patch.object(run_registry, "rename_noreplace", wraps=run_registry.rename_noreplace) as moved:
            self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual([], moved.call_args_list, "a directory that is not the original is not even moved")
        self.assertEqual("kept", (path / "theirs.txt").read_text())
        self.assertTrue(kept.is_dir())
        self.assertFalse(self.cleaner.read_back())

    def test_a_directory_that_takes_the_place_between_the_check_and_the_move_is_put_back_and_never_removed(self) -> None:
        entry, path = self.made_folder()
        kept = self.folder / "original"
        real = run_registry.rename_noreplace
        swapped: list[bool] = []

        def swapped_before_the_move(source: Path, target: Path) -> None:
            if source == path and not swapped:
                swapped.append(True)
                self.swap(path, kept)
            real(source, target)

        with mock.patch.object(run_registry, "rename_noreplace", swapped_before_the_move):
            self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual("kept", (path / "theirs.txt").read_text())
        self.assertTrue(kept.is_dir())
        self.assertEqual([], [item.name for item in self.staging().iterdir()])
        self.assertFalse(self.cleaner.read_back())

    def test_a_replacement_that_cannot_be_put_back_because_the_name_is_taken_again_is_kept_and_the_run_is_not_clean(self) -> None:
        entry, path = self.made_folder()
        kept = self.folder / "original"
        real = run_registry.rename_noreplace
        calls: list[Path] = []

        def swapped_then_taken(source: Path, target: Path) -> None:
            calls.append(source)
            if len(calls) == 1:
                self.swap(path, kept)
                real(source, target)
                path.mkdir()
                (path / "third.txt").write_text("kept")
                return
            real(source, target)

        with mock.patch.object(run_registry, "rename_noreplace", swapped_then_taken):
            self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual("kept", (path / "third.txt").read_text())
        self.assertEqual("kept", (self.staging() / f"{path.name}_{entry.number}" / "theirs.txt").read_text())
        self.assertFalse(self.cleaner.read_back())

    def test_a_removal_that_a_stop_cut_after_the_move_is_finished_by_the_next_one_and_is_not_clean_before(self) -> None:
        entry, path = self.made_folder()
        with mock.patch.object(shutil, "rmtree", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            self.cleaner.remove(entry)
        staged = self.staging() / f"{path.name}_{entry.number}"
        self.assertTrue(staged.is_dir())
        self.assertFalse(os.path.lexists(path))
        self.assertFalse(self.cleaner.read_back(), "the original is still on disk, under the name that it was moved to")
        self.assertTrue(self.cleaner.remove(entry))
        self.assertEqual([], self.leftovers())
        self.assertTrue(self.cleaner.read_back())

    def test_a_move_that_fails_leaves_the_folder_where_it_was_and_no_staged_name(self) -> None:
        entry, path = self.made_folder()
        with mock.patch.object(run_registry, "rename_noreplace", side_effect=PermissionError("no")):
            self.assertFalse(self.cleaner.remove(entry))
        self.assertTrue(path.is_dir())
        self.assertEqual([], [item.name for item in self.staging().iterdir()])

    def test_a_folder_that_an_earlier_form_of_the_removal_left_is_finished_and_one_that_is_not_the_original_is_not_touched(self) -> None:
        for form in (".removing", ".removing{number}"):
            with self.subTest(form=form):
                self.setUp()
                entry, path = self.made_folder()
                old = path.with_name(path.name + form.format(number=entry.number))
                path.rename(old)
                (old / "inside.txt").write_text("x")
                self.assertFalse(self.cleaner.read_back(), "the folder is still there under the older name")
                self.assertTrue(self.cleaner.remove(entry))
                self.assertFalse(os.path.lexists(old))
                self.assertEqual([], self.leftovers())
                self.assertTrue(self.cleaner.read_back())

                self.setUp()
                entry, path = self.made_folder()
                other = path.with_name(path.name + form.format(number=entry.number))
                other.mkdir()
                (other / "theirs.txt").write_text("kept")
                self.assertFalse(self.cleaner.read_back())
                self.assertFalse(self.cleaner.remove(entry))
                self.assertEqual("kept", (other / "theirs.txt").read_text())
                self.assertTrue(path.is_dir())
                self.assertFalse(self.cleaner.read_back())

    def test_the_staging_folder_stays_while_another_registered_folder_is_in_the_directory_and_goes_with_the_last(self) -> None:
        first, first_path = self.made_folder()
        second_path = run_registry.scratch_folder(self.registry, "another", within=self.folder)
        second = self.registry.entries("folder")[1]
        self.assertTrue(self.cleaner.remove(second))
        self.assertTrue(self.staging().is_dir())
        self.assertTrue(first_path.is_dir())
        self.assertFalse(second_path.exists())
        self.assertTrue(self.cleaner.remove(first))
        self.assertEqual([], self.leftovers())
        self.assertTrue(self.cleaner.read_back())

    def test_a_kept_folder_keeps_the_staging_folder_of_its_directory_and_the_read_back_holds_with_both(self) -> None:
        kept, kept_path = self.made_folder()
        other_path = run_registry.scratch_folder(self.registry, "other", within=self.folder)
        other = self.registry.entries("folder")[1]
        self.assertTrue(self.cleaner.remove(other))
        self.assertFalse(other_path.exists())
        self.assertTrue(self.staging().is_dir())
        self.assertTrue(self.cleaner.read_back([kept]))
        self.assertFalse(self.cleaner.read_back())
        self.assertTrue(kept_path.is_dir())

    def test_every_registered_folder_is_removed_in_the_order_of_a_run_and_the_staging_folder_is_not_removed_before_the_last(self) -> None:
        run_registry.scratch_folder(self.registry, "one", within=self.folder)
        run_registry.scratch_folder(self.registry, "two", within=self.folder)
        steps = mock.Mock()
        steps.remove.side_effect = lambda step, action: action()
        run_minimal.remove_registered(steps, self.cleaner, ("folder",))
        self.assertEqual([], self.leftovers())
        self.assertTrue(self.cleaner.read_back())

    def test_a_staging_folder_that_was_never_made_leaves_its_entry_pending_and_the_folder_where_it_was(self) -> None:
        entry, path = self.made_folder()
        with mock.patch.object(os, "mkdir", side_effect=OSError(errno.EACCES, "no")):
            self.assertFalse(self.cleaner.remove(entry))
        self.assertTrue(path.is_dir())
        self.assertEqual(1, len([item for item in self.registry.unresolved() if item.name == str(self.staging())]))
        self.assertFalse(self.cleaner.read_back())


class ReadingBack(RegistryCase):
    def test_an_empty_registry_needs_no_command(self) -> None:
        self.assertTrue(self.cleaner.read_back())
        self.assertEqual([], self.engine.commands)

    def test_a_listing_that_fails_is_no_answer(self) -> None:
        self.registry.add("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.broken_listing = True
        self.assertFalse(self.cleaner.read_back())

    def test_a_removal_that_exits_zero_and_leaves_the_resource_fails_the_read_back(self) -> None:
        entry = self.made("volume", f"{PROJECT}_kafka_data", COMPOSE)
        self.engine.add("volume", f"{PROJECT}_kafka_data", COMPOSE)

        def lying(words: list[str]) -> tuple[int, str]:
            return (0, "") if words[1:2] == ["rm"] else self.engine(words)

        cleaner = run_registry.Cleaner(self.registry, lying)
        self.assertTrue(cleaner.remove(entry))
        self.assertFalse(cleaner.read_back())

    def test_kept_resources_must_be_there_and_must_not_run(self) -> None:
        container = self.made("container", f"{PROJECT}-nessie-1", COMPOSE)
        volume = self.made("volume", f"{PROJECT}_nessie_rocks", COMPOSE)
        self.engine.add("container", f"{PROJECT}-nessie-1", COMPOSE)
        self.engine.add("volume", f"{PROJECT}_nessie_rocks", COMPOSE)
        self.assertTrue(self.cleaner.read_back(keep=[container, volume]))
        self.engine.running.add(f"{PROJECT}-nessie-1")
        self.assertFalse(self.cleaner.read_back(keep=[container, volume]))
        self.engine.running.clear()
        del self.engine.held[("volume", f"{PROJECT}_nessie_rocks")]
        self.assertFalse(self.cleaner.read_back(keep=[container, volume]))

    def test_a_folder_that_is_left_fails_the_read_back(self) -> None:
        path = self.folder / f"scratch_{RUN_HEX}"
        self.registry.add("folder", str(path))
        path.mkdir()
        self.assertFalse(self.cleaner.read_back())

    def test_a_reference_that_holds_the_token_on_any_page_fails_the_read_back(self) -> None:
        self.registry.confirm(self.registry.add("branch", f"proof_{RUN_HEX}"), HASH_ONE)
        self.catalog.held = {"main": ("BRANCH", HASH_ONE), "z_other": ("BRANCH", HASH_ONE)}
        self.assertTrue(self.cleaner.read_back())
        self.catalog.held[f"zz_{RUN_HEX}"] = ("BRANCH", HASH_ONE)
        self.assertFalse(self.cleaner.read_back())

    def test_a_kept_reference_that_the_listing_shows_as_another_type_or_at_another_hash_fails_the_read_back(self) -> None:
        tag = self.registry.add("tag", f"run-{RUN_HEX}")
        self.registry.confirm(tag, HASH_ONE)
        for held, expected in (
            (("TAG", HASH_ONE), True),
            (("BRANCH", HASH_ONE), False),
            (("TAG", HASH_TWO), False),
            (("TAG", "invalid"), False),
            (("OTHER", HASH_ONE), False),
        ):
            with self.subTest(held=held):
                self.catalog.held = {"main": ("BRANCH", HASH_TWO), tag.name: held}
                self.assertEqual(expected, self.cleaner.read_back(keep=[tag]))

    def test_a_listing_with_an_item_that_is_no_reference_is_no_answer(self) -> None:
        self.registry.add("branch", f"proof_{RUN_HEX}")
        self.catalog.held = {"main": ("BRANCH", "invalid")}
        self.assertFalse(self.cleaner.read_back())

    def test_a_reference_listing_that_fails_is_no_answer(self) -> None:
        self.registry.add("branch", f"proof_{RUN_HEX}")
        self.catalog.broken_listing = True
        self.assertFalse(self.cleaner.read_back())

    def test_a_reference_with_no_catalog_to_read_is_no_answer(self) -> None:
        self.registry.add("branch", f"proof_{RUN_HEX}")
        self.assertFalse(run_registry.Cleaner(self.registry, self.engine).read_back())

    def test_a_container_that_the_teardown_could_not_confirm_gone_fails_the_read_back_although_it_is_gone_by_then(self) -> None:
        entry = self.registry.add("container", f"reader-{RUN_HEX}", f"{run_registry.RUN_LABEL}={RUN_HEX}")
        self.registry.created(entry)
        self.assertTrue(self.cleaner.read_back())
        self.registry.unsettle(entry)
        self.assertFalse(self.cleaner.read_back())

    def test_a_container_that_is_there_or_whose_launch_has_not_returned_is_not_confirmed_gone(self) -> None:
        label = f"{run_registry.RUN_LABEL}={RUN_HEX}"
        present, launching = (self.registry.add("container", f"{role}-{RUN_HEX}", label) for role in ("present", "launching"))
        self.registry.created(present)
        self.assertTrue(self.cleaner.confirm_gone())
        self.engine.add("container", present.name, label)
        self.assertFalse(self.cleaner.confirm_gone())
        self.assertEqual([present], self.registry.not_gone())
        self.assertTrue(self.cleaner.confirm_gone(keep=(present,)))
        del self.engine.held[("container", present.name)]
        self.registry.created(launching)
        with self.registry.launching([launching]):
            self.assertFalse(self.cleaner.confirm_gone())
        self.assertEqual([present, launching], self.registry.not_gone())

    def test_a_volume_that_holds_no_name_of_the_run_fails_the_read_back_of_names_that_were_each_marked_free(self) -> None:
        self.registry.clear(self.registry.add("container", f"reader-{RUN_HEX}", f"{run_registry.RUN_LABEL}={RUN_HEX}"))
        self.registry.volumes_before = frozenset({"e" * 64})
        self.engine.held[("volume", "e" * 64)] = {}
        self.assertTrue(self.cleaner.docker_clear(()))
        self.engine.held[("volume", "f" * 64)] = {}
        self.assertFalse(self.cleaner.docker_clear(()))
        self.assertTrue(self.registry.new_volumes)

    def read_back_launching(self, answer: int, *, made: bool) -> tuple[bool, str]:
        """The read-back of a run whose one probe object is read by a one-off that the read itself launches, marked before it runs: the one-off answers
        ``answer`` (``LOST`` for a lost answer) and, with ``made``, the engine still holds it with the run's name and label. Returns the verdict and the
        one-off's name."""
        names: list[str] = []
        label = f"{run_registry.RUN_LABEL}={RUN_HEX}"

        def held(_: str) -> bool | None:
            entry = self.registry.add("container", f"read-{RUN_HEX}-{len(names) + 1}", label)
            names.append(entry.name)
            self.registry.sending(entry)
            if made:
                self.engine.add("container", entry.name, label, running=True)
            self.registry.one_off_returned(entry, answer, lost=run_registry.LOST_EXIT)
            return False if answer == 0 else None

        self.registry.created(self.registry.add(run_registry.OBJECT, f"probe_{RUN_HEX}"), "version-1")
        cleaner = run_registry.Cleaner(self.registry, self.engine, objects=SimpleNamespace(held=held))
        return cleaner.read_back(), names[0]

    def test_a_one_off_that_the_read_back_launched_and_whose_answer_was_lost_is_removed_by_its_name_and_label_before_the_verdict(self) -> None:
        verdict, name = self.read_back_launching(run_registry.LOST_EXIT, made=True)
        self.assertFalse(verdict)
        self.assertIn(name, self.engine.removed())
        self.assertNotIn(("container", name), self.engine.held)

    def test_a_read_back_one_off_that_is_not_there_is_removed_by_nothing_and_its_lost_answer_fails_the_verdict(self) -> None:
        verdict, name = self.read_back_launching(run_registry.LOST_EXIT, made=False)
        self.assertFalse(verdict)
        self.assertEqual([], self.engine.removed())

    def test_a_read_back_one_off_that_answered_and_left_nothing_reads_back_clean(self) -> None:
        self.assertTrue(self.read_back_launching(0, made=False)[0])

    def test_a_read_back_one_off_whose_removal_is_not_confirmed_fails_the_verdict_and_is_unsettled(self) -> None:
        self.engine.removal_code = 1
        verdict, name = self.read_back_launching(run_registry.LOST_EXIT, made=True)
        self.assertFalse(verdict)
        self.assertEqual([name], [entry.name for entry in self.registry.not_gone()])


class Broker:
    """The topics of a broker that the run did not make, with the listing and the deletion that the cleaner uses."""

    def __init__(self, *names: str) -> None:
        self.held = set(names)
        self.deleted: list[str] = []
        self.broken_listing = False

    def names(self) -> set[str] | None:
        return None if self.broken_listing else set(self.held)

    def delete(self, name: str) -> bool:
        self.deleted.append(name)
        self.held.discard(name)
        return True


class Topics(RegistryCase):
    def setUp(self) -> None:
        super().setUp()
        self.mine = f"replay_events_p8h_{RUN_HEX}_control"
        self.broker = Broker("replay_events", "feature_ready")
        self.cleaner = run_registry.Cleaner(self.registry, self.engine, topics=self.broker)

    def proven_topic(self) -> run_registry.Entry:
        entry = self.registry.add("topic", self.mine)
        self.registry.created(entry)
        return entry

    def test_a_registered_topic_is_deleted_by_its_exact_name_and_the_read_back_lists_by_the_token(self) -> None:
        entry = self.proven_topic()
        self.broker.held.add(self.mine)
        self.assertFalse(self.cleaner.read_back())
        self.assertTrue(self.cleaner.remove(entry))
        self.assertEqual([self.mine], self.broker.deleted)
        self.assertTrue(self.cleaner.read_back())
        self.assertEqual({"replay_events", "feature_ready"}, self.broker.held)

    def test_a_topic_that_is_not_there_needs_no_deletion(self) -> None:
        self.assertTrue(self.cleaner.remove(self.proven_topic()))
        self.assertEqual([], self.broker.deleted)

    def test_a_topic_is_never_deleted_without_the_proof_that_the_run_made_it_also_after_a_load(self) -> None:
        entry = self.registry.add("topic", self.mine)
        self.broker.held.add(self.mine)
        self.assertFalse(self.cleaner.remove(entry))
        loaded = run_registry.Registry.load(self.folder / run_registry.REGISTRY_FILE)
        self.assertFalse(run_registry.Cleaner(loaded, self.engine, topics=self.broker).remove(loaded.entries("topic")[0]))
        self.assertEqual([], self.broker.deleted)
        self.assertFalse(self.cleaner.read_back())

    def test_a_listing_that_fails_or_no_broker_is_no_answer(self) -> None:
        entry = self.proven_topic()
        self.broker.broken_listing = True
        self.assertFalse(self.cleaner.remove(entry))
        self.assertFalse(self.cleaner.read_back())
        self.assertFalse(run_registry.Cleaner(self.registry, self.engine).read_back())
        self.assertEqual([], self.broker.deleted)


class Helpers(RegistryCase):
    def test_a_compose_project_registers_each_service_container_volume_and_its_network_before_any_command(self) -> None:
        entries = run_registry.register_compose(self.registry, PROJECT, ("postgres", "nessie"), ("postgres_data",))
        names = [(entry.kind, entry.name, entry.label) for entry in entries]
        self.assertEqual(
            [
                ("container", f"{PROJECT}-postgres-1", COMPOSE),
                ("container", f"{PROJECT}-nessie-1", COMPOSE),
                ("volume", f"{PROJECT}_postgres_data", COMPOSE),
                ("network", f"{PROJECT}_default", COMPOSE),
            ],
            names,
        )
        self.assertEqual([], self.engine.commands)

    def test_a_guarded_compose_project_registers_the_same_names_of_its_trial_project(self) -> None:
        entries = run_registry.register_compose(self.registry, PROJECT, ("postgres",), ("lake",), guarded=True)
        trial = f"{PROJECT}-guardtrial"
        self.assertEqual((PROJECT, trial), run_registry.guarded_projects(PROJECT))
        expected = [
            (kind, f"{project}{name}", f"{run_registry.COMPOSE_LABEL}={project}")
            for project in (PROJECT, trial)
            for kind, name in (("container", "-postgres-1"), ("volume", "_lake"), ("network", "_default"))
        ]
        self.assertEqual(expected, [(entry.kind, entry.name, entry.label) for entry in entries])

    def test_a_guarded_project_with_a_name_of_its_trial_project_taken_registers_nothing(self) -> None:
        self.registry.add("volume", f"{PROJECT}-guardtrial_lake", COMPOSE)
        with self.assertRaises(ValueError):
            run_registry.register_compose(self.registry, PROJECT, ("nessie",), ("lake",), guarded=True)
        self.assertEqual(1, len(self.registry.entries()))
        self.assertIsNone(self.registry.waits_of(PROJECT))

    def test_a_scratch_folder_is_registered_before_it_is_made_and_a_taken_path_is_not_taken(self) -> None:
        path = run_registry.scratch_folder(self.registry, "split", within=self.folder)
        self.assertTrue(path.is_dir())
        self.assertEqual([str(path)], [entry.name for entry in self.registry.entries("folder")])
        with self.assertRaises(FileExistsError):
            run_registry.scratch_folder(self.registry, "split", within=self.folder)

    def test_a_folder_whose_path_holds_other_characters_is_registered(self) -> None:
        entry = self.registry.add("folder", f"/synthetic/folders/3x+y_z/T/split_{RUN_HEX}")
        self.assertEqual("folder", entry.kind)

    def test_references_of_a_catalog_in_a_registered_volume_go_with_that_volume(self) -> None:
        volume = self.made("volume", f"{PROJECT}_postgres_data", COMPOSE)
        self.registry.add("branch", f"p6_trunk_{RUN_HEX}")
        cleaner = run_registry.Cleaner(self.registry, self.engine, own_catalog=volume)
        self.engine.add("volume", f"{PROJECT}_postgres_data", COMPOSE)
        self.assertFalse(cleaner.read_back())
        self.engine.held.clear()
        self.assertTrue(cleaner.read_back())
        self.assertFalse(cleaner.read_back(keep=[volume]))

    def test_references_of_a_kept_catalog_volume_are_kept_only_when_each_is_named_as_kept(self) -> None:
        volume = self.made("volume", f"{PROJECT}_postgres_data", COMPOSE)
        branch = self.registry.add("branch", f"p6_trunk_{RUN_HEX}")
        tag = self.registry.add("tag", f"p6_tag_{RUN_HEX}")
        cleaner = run_registry.Cleaner(self.registry, self.engine, own_catalog=volume)
        self.engine.add("volume", f"{PROJECT}_postgres_data", COMPOSE)
        self.assertTrue(cleaner.read_back(keep=[volume, branch, tag]))
        self.assertFalse(cleaner.read_back(keep=[volume, branch]))
        self.engine.held.clear()
        self.assertFalse(cleaner.read_back(keep=[volume, branch, tag]))

    def test_a_catalog_volume_must_be_an_entry_of_the_registry(self) -> None:
        other = run_registry.Entry(1, "volume", f"{PROJECT}_postgres_data", COMPOSE)
        with self.assertRaises(ValueError):
            run_registry.Cleaner(self.registry, self.engine, own_catalog=other)


class StrictJson(RegistryCase):
    """Fix round 8 item 3 and rule S7: each JSON read of the runners' shared helpers takes a key twice as no document, never as its last value."""

    def test_a_registry_line_with_a_key_twice_is_not_read(self) -> None:
        path = self.folder / "lines.jsonl"
        path.write_text('{"kind": "volume", "name": "a"}\n')
        self.assertEqual([{"kind": "volume", "name": "a"}], run_registry.read_lines(path))
        path.write_text('{"kind": "volume", "name": "a", "name": "b"}\n')
        with self.assertRaises(ValueError):
            run_registry.read_lines(path)

    def test_a_label_twice_in_an_inspection_is_no_label(self) -> None:
        entry = self.registry.add("volume", f"{PROJECT}_v")
        key, value = run_registry.labels_of(entry)
        for label, out, expected in (
            ("once", json.dumps({"Name": entry.name, "Labels": {key: value}}) + "\n", True),
            ("twice, the last the run's", f'{{"Name": "{entry.name}", "Labels": {{"{key}": "other", "{key}": "{value}"}}}}\n', False),
            ("the name twice, the last the run's", f'{{"Name": "other", "Name": "{entry.name}", "Labels": {{"{key}": "{value}"}}}}\n', False),
        ):
            with self.subTest(labels=label):

                def docker(words: list[str], out: str = out) -> tuple[int, str]:
                    return 0, out

                cleaner = run_registry.Cleaner(self.registry, docker)
                self.assertIs(expected, cleaner.labelled(entry))

    def test_a_binding_with_a_key_twice_is_a_binding_that_cannot_be_read(self) -> None:
        path = self.folder / "binding.json"
        path.write_text('{"bucket": "a"}\n')
        self.assertEqual({"bucket": "a"}, run_record.read_binding(path))
        path.write_text('{"bucket": "a", "bucket": "b"}\n')
        self.assertEqual({}, run_record.read_binding(path))

    def test_an_inspection_with_a_key_twice_describes_no_container(self) -> None:
        found = "ab" * 32
        self.assertTrue(container_reply.describes(json.dumps([{"Id": found, "Config": {"Env": []}}]) + "\n", found))
        self.assertFalse(container_reply.describes(f'[{{"Id": "other", "Id": "{found}", "Config": {{"Env": []}}}}]\n', found))

    def test_image_volumes_with_a_path_twice_are_refused(self) -> None:
        self.assertEqual(["/data"], local_secrets.image_volumes("i", lambda words, _: (0, '{"/data": {}}\n', "")))
        with self.assertRaises(local_secrets.LocalSecretsError):
            local_secrets.image_volumes("i", lambda words, _: (0, '{"/data": {}, "/data": {}}\n', ""))


class KeptRuns(unittest.TestCase):
    """The registry of an earlier run, found under the folder of runs by the run's token, for its later teardown."""

    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.runs = Path(temporary.name)

    def made(self, folder: str, token: str) -> Path:
        path = self.runs / folder
        path.mkdir()
        run_registry.Registry(path, token).add("volume", f"p_{token}_lake")
        return path / run_registry.REGISTRY_FILE

    def test_the_one_registry_of_the_runner_and_token_is_found(self) -> None:
        wanted = self.made("20261128T000000Z_stream_x_full_a", RUN_HEX)
        self.made("20261128T000000Z_stream_x_full_b", "9" * 8)
        self.made("20261128T000000Z_other_full_c", RUN_HEX)
        self.assertEqual(wanted, run_registry.kept_registry(self.runs, "stream_x", RUN_HEX).path)

    def test_none_two_or_a_broken_registry_is_refused(self) -> None:
        with self.assertRaises(LookupError):
            run_registry.kept_registry(self.runs, "stream_x", RUN_HEX)
        broken = self.made("20261128T000000Z_stream_x_full_a", RUN_HEX)
        broken.write_text(broken.read_text() + "{")
        with self.assertRaises(LookupError):
            run_registry.kept_registry(self.runs, "stream_x", RUN_HEX)
        self.made("20261128T000000Z_stream_x_full_b", RUN_HEX)
        self.made("20261128T000000Z_stream_x_full_c", RUN_HEX)
        with self.assertRaises(LookupError):
            run_registry.kept_registry(self.runs, "stream_x", RUN_HEX)


class DagsterLaunchProof(RegistryCase):
    """A Dagster launch is resolved only by the run (``end_creation``) and never proved as created: nothing makes it the run's to remove, and a registry
    file that says otherwise is refused, so a reload never reads a launch back as clean without its ended event."""

    def test_a_launch_is_never_recorded_as_created(self) -> None:
        entry = self.registry.add(run_registry.DAGSTER_LAUNCH, f"{RUN_HEX}-1")
        with self.assertRaises(ValueError):
            self.registry.created(entry)
        self.assertEqual(([entry], []), (self.registry.unresolved(), [line for line in self.lines() if line["event"] == "created"]))

    def test_a_registry_file_that_proves_a_launch_created_is_refused_on_reload(self) -> None:
        self.registry.add(run_registry.DAGSTER_LAUNCH, f"{RUN_HEX}-1")
        path = self.folder / run_registry.REGISTRY_FILE
        with path.open("a", encoding="utf-8") as written:
            written.write(json.dumps({"event": "created", "number": 1}) + "\n")
        with self.assertRaises(ValueError):
            run_registry.Registry.load(path)

    def test_control_an_ended_launch_reloads_as_resolved(self) -> None:
        entry = self.registry.add(run_registry.DAGSTER_LAUNCH, f"{RUN_HEX}-1")
        self.registry.end_creation(entry, 0)
        self.assertEqual([], run_registry.Registry.load(self.folder / run_registry.REGISTRY_FILE).unresolved())


class Journaling(unittest.TestCase):
    def test_each_line_is_on_disk_when_the_call_returns(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            journal = run_registry.Journal(Path(folder), {"remove the containers", "restore"})
            journal.append("remove the containers", True)
            path = Path(folder) / run_registry.JOURNAL_FILE
            self.assertEqual([{"step": "remove the containers", "ok": True, "check": False}], [json.loads(line) for line in path.read_text().splitlines()])
            journal.append("restore", False, check=True)
            self.assertEqual([("remove the containers", True, False), ("restore", False, True)], journal.read())

    def test_a_step_name_that_the_source_does_not_write_or_a_value_that_is_not_true_or_false_is_refused(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            journal = run_registry.Journal(Path(folder), {"restore"})
            for step, ok in json.loads('[["removed p6_trunk_0a1b2c3d", true], ["restore", 1]]'):
                with self.subTest(step=step), self.assertRaises(ValueError):
                    journal.append(step, ok)
            self.assertEqual([], journal.read())


class NoKeptDagsterEvidence(RegistryCase):
    """Clean slate (owner, Dec 4 2026): the registry keeps no evidence of a Dagster run and no hold of the run's token, so nothing reads one for recovery. A
    launch entry is written before the launch and ended once its runs are credited final, for the command's own read-back alone."""

    def test_a_registry_with_launch_entries_loads_and_an_ended_launch_is_resolved(self) -> None:
        path = self.folder / "plain" / run_registry.REGISTRY_FILE
        path.parent.mkdir()
        label = f"{run_registry.RUN_LABEL}={RUN_HEX}"
        lines = [
            {"event": "run", "token": RUN_HEX},
            {"event": "add", "number": 1, "kind": run_registry.DAGSTER_LAUNCH, "name": f"{RUN_HEX}-1", "label": label},
            {"event": "add", "number": 2, "kind": "container", "name": f"c-{RUN_HEX}", "label": label},
            {"event": "created", "number": 2},
            {"event": "ended", "number": 1},
        ]
        path.write_text("".join(json.dumps(line, sort_keys=True) + "\n" for line in lines))
        self.assertEqual([], run_registry.Registry.load(path).unresolved())

    def test_a_line_of_the_removed_evidence_or_hold_format_refuses_the_file(self) -> None:
        self.registry.add(run_registry.DAGSTER_LAUNCH, f"{RUN_HEX}-1")
        for name, line in (
            ("evidence of a run", {"event": "dagsterrun", "number": 1, "run": "r-1", "state": "doubt"}),
            ("a request", {"event": "dagsterrequest", "number": 1, "request": 1, "state": "pending"}),
            ("a hold of the token", {"event": "tokenhold", "source": "airbyte"}),
        ):
            with self.subTest(name):
                path = self.folder / name.replace(" ", "_") / run_registry.REGISTRY_FILE
                path.parent.mkdir()
                path.write_text((self.folder / run_registry.REGISTRY_FILE).read_text() + json.dumps(line) + "\n")
                with self.assertRaises(ValueError):
                    run_registry.Registry.load(path)

    def test_the_registry_offers_no_kept_evidence_or_hold(self) -> None:
        for name in ("dagster_run", "dagster_runs", "dagster_request", "dagster_pending", "hold_token", "token_holds"):
            with self.subTest(name):
                self.assertFalse(hasattr(run_registry.Registry, name))


class ExactImageListing(unittest.TestCase):
    """Round 11, finding 1: the listing that shows an image tag there is of that one exact name, so a reply that names anything beside it shows nothing."""

    TAG = "surgical-risk-test:0a1b2c3d"

    def labels(self, listed: str) -> dict[str, str] | None:
        def read(words: list[str]) -> tuple[int, str, str]:
            return (0, "null\n", "") if words[1] == "inspect" else (0, listed, "")

        return run_registry.present_labels(read, "image", self.TAG)

    def test_the_listing_of_the_name_alone_shows_the_tag(self) -> None:
        self.assertEqual({}, self.labels(f"{self.TAG}\n"))

    def test_a_listing_that_names_another_tag_beside_it_shows_nothing(self) -> None:
        other = "surgical-risk-test:4e5f6a7b"
        for listed in (f"{self.TAG}\n{other}\n", f"{other}\n{self.TAG}\n", f"{self.TAG}\n<none>:<none>\n", f"{other}\n", ""):
            with self.subTest(listed=listed), self.assertRaises(ValueError):
                self.labels(listed)


if __name__ == "__main__":
    unittest.main()

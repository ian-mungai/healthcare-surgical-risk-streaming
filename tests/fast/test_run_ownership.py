"""Offline cases of what the run registry and its shared cleaner may remove and may call gone (``tests.fast.run_registry``): a creation that was refused, a
line that was written in part, a listing of references that ends too early, a resource that is there under a registered name with no run label, and an S3 probe
object. Docker, Nessie and S3 are stand-ins, so no case needs a server or AWS."""

from __future__ import annotations

import errno
import os
import signal
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

from tests.fast import docker_gate, run_minimal, run_registry
from tests.fast.test_run_minimal import MinimalCase, held
from tests.fast.test_run_registry import COMPOSE, HASH_ONE, PROJECT, RUN_HEX, UID_ONE, Broker, Catalog, HostFolderStandIn, Kube, RegistryCase


class FirstPageOnly(Catalog):
    """A catalog whose first page names a following page and says nothing that is exactly true or false about more pages."""

    def __init__(self, more: dict[str, object]) -> None:
        super().__init__()
        self.more = more

    def request(self, method: str, path: str, body: Any = None, query: Any = None) -> Any:
        page = super().request(method, path, body, query)
        if (query or {}).get("page-token"):
            return page
        return {"references": page["references"], "token": page["token"], **self.more}


class ReferenceListing(RegistryCase):
    def test_a_page_whose_has_more_is_not_exactly_true_or_false_is_no_answer(self) -> None:
        self.registry.add("branch", f"proof_{RUN_HEX}")
        unclear: tuple[dict[str, object], ...] = ({}, {"hasMore": "false"}, {"hasMore": None}, {"hasMore": 0})
        for more in unclear:
            with self.subTest(more=more):
                catalog = FirstPageOnly(more)
                # The branch whose deletion failed is on the second page.
                catalog.held = {"main": ("BRANCH", HASH_ONE), f"proof_{RUN_HEX}": ("BRANCH", HASH_ONE)}
                self.assertFalse(run_registry.Cleaner(self.registry, self.engine, nessie=catalog).read_back())


def full_disk_after_the_entry() -> Callable[[Path, dict[str, object]], None]:
    """An ``append_line`` that writes each new entry and then finds the disk full for every later line of the registry."""
    real = run_registry.append_line

    def append(path: Path, document: dict[str, object]) -> None:
        if path.name == run_registry.REGISTRY_FILE and document.get("event") != "add":
            raise OSError(errno.ENOSPC, "No space left on device")
        real(path, document)

    return append


# One resource of each kind that the registry holds, as it would be recorded before its creation.
OF_EACH_KIND = {
    "container": f"{PROJECT}-nessie-1",
    "volume": f"{PROJECT}_lake_warehouse",
    "network": f"{PROJECT}_default",
    "image": f"surgical-risk-spark:p2-{RUN_HEX}",
    "folder": "",
    "object": f"warehouse/raw_records/probe_{RUN_HEX}",
    "branch": f"proof_{RUN_HEX}",
    "tag": f"proof_tag_{RUN_HEX}",
    "topic": f"replay_events_p8h_{RUN_HEX}_control",
    "pod": f"airbyte/probe-{RUN_HEX}",
    "namespace": f"probe-{RUN_HEX}",
    "configmap": f"airbyte/configmap-{RUN_HEX}",
    "serviceaccount": f"airbyte/serviceaccount-{RUN_HEX}",
    "job": f"airbyte/job-{RUN_HEX}",
    "deployment": f"airbyte/deployment-{RUN_HEX}",
    "hostfolder": f"/staging/planted_{RUN_HEX}_fault",
    "dagsterlaunch": f"{RUN_HEX}-1",
}


class PendingEntries(RegistryCase):
    """An entry that is written before its creation gives no right to remove anything: only a confirmation written after positive proof of the creation does."""

    def setUp(self) -> None:
        super().setUp()
        self.bucket = Objects()
        self.broker = Broker("replay_events")
        self.cluster = Kube()
        self.hosts = HostFolderStandIn()
        self.cleaner = run_registry.Cleaner(
            self.registry, self.engine, nessie=self.catalog, objects=self.bucket, topics=self.broker, cluster=self.cluster, host_folders=self.hosts
        )

    def there(self, kind: str) -> run_registry.Entry:
        """A pending entry of ``kind`` whose resource is there, with the run's label where the kind holds one."""
        name = OF_EACH_KIND[kind]
        if kind == "folder":
            (self.folder / f"scratch_{RUN_HEX}").mkdir()
            name = str(self.folder / f"scratch_{RUN_HEX}")
        label = COMPOSE if kind in run_registry.DOCKER_KINDS else None
        entry = self.registry.add(kind, name, label)
        if kind in run_registry.DOCKER_KINDS:
            self.engine.add(kind, name, COMPOSE, running=kind == "container")
        elif kind == "object":
            self.bucket.objects.add(name)
        elif kind == "topic":
            self.broker.held.add(name)
        elif kind in run_registry.REFERENCE_KINDS:
            self.catalog.held[name] = (run_registry.REFERENCE_KINDS[kind], HASH_ONE)
        elif kind == "hostfolder":
            self.hosts.folders.add(name)
        elif kind in run_registry.CLUSTER_KINDS:
            namespace, _, short = name.rpartition("/")
            self.cluster.add(kind, short, UID_ONE, {run_registry.RUN_LABEL: RUN_HEX}, namespace=namespace)
        return entry

    def test_a_pending_image_entry_is_never_removed_and_never_unresolved(self) -> None:
        """Owner decision B: a run removes no image tag, so one that it registered and never launched is neither removed nor left unresolved."""
        entry = self.there("image")
        with self.assertRaises(ValueError):
            self.cleaner.remove(entry)
        with self.assertRaises(ValueError):
            run_minimal.remove_registered(mock.Mock(), self.cleaner, ("image",))
        self.assertEqual([], self.engine.removed())
        self.assertEqual([], self.registry.unresolved())
        self.assertTrue(self.cleaner.read_back())

    def test_a_pending_entry_of_any_kind_is_never_removed_and_is_not_clean(self) -> None:
        for kind in set(run_registry.KINDS) - set(run_registry.KEPT_DOCKER_KINDS):
            with self.subTest(kind=kind):
                self.setUp()
                entry = self.there(kind)
                self.assertFalse(self.cleaner.remove(entry))
                steps = mock.Mock()
                steps.remove.side_effect = lambda step, action: action()
                if kind != run_registry.DAGSTER_LAUNCH:
                    run_minimal.remove_registered(steps, self.cleaner, (kind,))
                self.assertEqual([], self.engine.removed())
                self.assertEqual([], self.bucket.deleted)
                self.assertEqual([], self.catalog.deleted)
                self.assertEqual([], self.broker.deleted)
                self.assertEqual([], self.cluster.deletions())
                self.assertEqual([], self.hosts.deleted)
                if kind == "folder":
                    self.assertTrue(Path(entry.name).is_dir())
                self.assertFalse(self.cleaner.read_back())

    def test_a_pending_entry_whose_resource_is_not_there_reads_back_as_unresolved(self) -> None:
        for kind in set(run_registry.KINDS) - set(run_registry.KEPT_DOCKER_KINDS):
            with self.subTest(kind=kind):
                self.setUp()
                name = OF_EACH_KIND[kind] or str(self.folder / f"scratch_{RUN_HEX}")
                self.registry.add(kind, name, COMPOSE if kind in run_registry.DOCKER_KINDS else None)
                self.assertFalse(self.cleaner.read_back())

    def test_every_kind_has_its_own_unresolved_text_and_every_kind_that_a_run_removes_its_removal_step(self) -> None:
        self.assertEqual(set(run_registry.KINDS), set(run_minimal.UNRESOLVED))
        self.assertEqual(
            set(run_registry.KINDS) - {"folder", run_registry.DAGSTER_LAUNCH, *run_registry.KEPT_DOCKER_KINDS}, set(run_minimal.REMOVAL_STEPS) - {"folder"}
        )
        self.assertTrue(set(run_registry.CLUSTER_KINDS) <= set(run_minimal.REMOVAL_STEPS))
        self.assertEqual(len(run_minimal.REMOVAL_STEPS), len(set(run_minimal.REMOVAL_STEPS.values())))
        self.assertEqual(len(run_minimal.UNRESOLVED), len(set(run_minimal.UNRESOLVED.values())))

    def test_a_pending_container_is_not_stopped(self) -> None:
        entry = self.there("container")
        self.assertFalse(self.cleaner.stop(entry))
        self.assertEqual({entry.name}, self.engine.running)

    def test_a_full_disk_after_the_entry_never_gives_the_right_to_remove_a_folder_that_was_there(self) -> None:
        path = self.folder / f"scratch_{RUN_HEX}"
        path.mkdir()
        (path / "theirs.txt").write_text("kept")
        with mock.patch.object(run_registry, "append_line", full_disk_after_the_entry()):
            with self.assertRaises(OSError):
                run_registry.scratch_folder(self.registry, "scratch", within=self.folder)
            (entry,) = self.registry.entries("folder")
            self.assertFalse(self.cleaner.remove(entry))
        self.assertEqual("kept", (path / "theirs.txt").read_text())

    def test_a_full_disk_after_a_creation_leaves_what_was_made_and_says_so(self) -> None:
        path = self.folder / f"scratch_{RUN_HEX}"
        with mock.patch.object(run_registry, "append_line", full_disk_after_the_entry()), self.assertRaises(run_registry.RegistryWriteError):
            run_registry.scratch_folder(self.registry, "scratch", within=self.folder)
        (entry,) = self.registry.entries("folder")
        self.assertTrue(path.is_dir())
        self.assertFalse(self.cleaner.remove(entry))
        self.assertTrue(path.is_dir())
        self.assertFalse(self.cleaner.read_back())


class PendingEntriesInARun(MinimalCase):
    def cleaned(self, run: run_minimal.MinimalRun) -> run_registry.Cleaner:
        return run_registry.Cleaner(run.registry, lambda words: (0, ""))

    def test_a_real_sigterm_as_a_folder_s_creation_is_refused_leaves_the_folder_that_was_there(self) -> None:
        within = self.runs / "scratch_parent"
        within.mkdir()
        made: list[Path] = []
        real = Path.mkdir

        def refused_as_a_stop_arrives(path: Path, *arguments: Any, **options: Any) -> None:
            if path.parent != within:
                real(path, *arguments, **options)
                return
            os.kill(os.getpid(), signal.SIGTERM)
            raise FileExistsError(path)

        def steps(run: run_minimal.MinimalRun) -> None:
            held(run)
            theirs = within / f"scratch_{run.token}"
            theirs.mkdir()
            (theirs / "theirs.txt").write_text("kept")
            made.append(theirs)
            with mock.patch.object(Path, "mkdir", refused_as_a_stop_arrives):
                run_registry.scratch_folder(run.registry, "scratch", within=within)

        ran = self.run_it(
            steps,
            lambda run, done: run_minimal.remove_registered(done, self.cleaned(run), ("folder",)),
            read_back=lambda: True,
        )
        self.assertEqual("blocked: interrupted", ran.saved["outcome"], ran.console)
        self.assertEqual("kept", (made[0] / "theirs.txt").read_text())

    def test_the_record_names_each_unresolved_entry_by_its_kind_alone_and_only_the_gate_report_names_it(self) -> None:
        """The observations name an unresolved entry by its kind alone; its name reaches the record and the log only as the Docker step gate's report line of
        a name possibly left behind (rule G4, which moved the name from nowhere to that one line)."""
        names: list[tuple[str, str]] = []

        def steps(run: run_minimal.MinimalRun) -> None:
            held(run)
            names.append(("volume", run.registry.add("volume", f"p6-split-{run.token}_postgres_data").name))
            names.append(("container", run.registry.add("container", f"p6-split-{run.token}-postgres-1").name))

        ran = self.run_it(steps, read_back=lambda: True)
        self.assertEqual("fail", ran.saved["outcome"], ran.console)
        failing = [item["case"] for item in ran.saved["observations"] if not item["passed"]]
        for kind in ("volume", "container"):
            self.assertEqual(1, len([case for case in failing if f"registered {kind}" in case]), failing)
        report = [f"{docker_gate.LEFT_PREFIX}{kind} {name}" for kind, name in names]
        self.assertEqual(sorted(report), sorted(ran.saved["gate_report"]))
        texts = ran.texts()
        for line in report:
            texts = texts.replace(line, "")
        self.assertEqual([], [name for _, name in names if name in texts])


class RefusedCreation(RegistryCase):
    def test_a_folder_that_was_there_before_its_creation_is_never_removed(self) -> None:
        path = self.folder / f"scratch_{RUN_HEX}"
        path.mkdir()
        (path / "theirs.txt").write_text("kept")
        with self.assertRaises(FileExistsError):
            run_registry.scratch_folder(self.registry, "scratch", within=self.folder)
        (entry,) = self.registry.entries("folder")
        self.assertFalse(self.cleaner.remove(entry))
        loaded = run_registry.Registry.load(self.folder / run_registry.REGISTRY_FILE)
        self.assertFalse(run_registry.Cleaner(loaded, self.engine).remove(loaded.entries("folder")[0]))
        self.assertEqual("kept", (path / "theirs.txt").read_text())
        self.assertFalse(self.cleaner.read_back())

    def test_a_removal_step_holds_when_all_that_is_left_of_its_kind_was_refused(self) -> None:
        refused = self.registry.add("object", f"warehouse/probe_{RUN_HEX}")
        self.registry.end_creation(refused, 254)
        steps = mock.Mock()
        taken: list[object] = []
        steps.remove.side_effect = lambda step, action: taken.append(action())
        run_minimal.remove_registered(steps, run_registry.Cleaner(self.registry, self.engine), ("object",))
        self.assertEqual([True], taken)

    def test_a_folder_that_could_not_be_made_gives_no_right_to_remove_one(self) -> None:
        with mock.patch.object(Path, "mkdir", side_effect=PermissionError), self.assertRaises(PermissionError):
            run_registry.scratch_folder(self.registry, "scratch", within=self.folder)
        (entry,) = self.registry.entries("folder")
        path = self.folder / f"scratch_{RUN_HEX}"
        path.mkdir()
        self.assertFalse(self.cleaner.remove(entry))
        self.assertTrue(path.is_dir())


def short_writer(size: int) -> Callable[[int, bytes], int]:
    real = os.write

    def write(descriptor: int, data: bytes) -> int:
        return real(descriptor, bytes(data[:size]))

    return write


class ShortWrites(RegistryCase):
    def test_a_registry_line_that_is_written_in_parts_is_whole_when_the_call_returns(self) -> None:
        with mock.patch.object(os, "write", short_writer(7)):
            entry = self.registry.add("volume", f"{PROJECT}_kafka_data", COMPOSE)
            journal = run_registry.Journal(self.folder, {"restore"})
            journal.append("restore", True)
        loaded = run_registry.Registry.load(self.folder / run_registry.REGISTRY_FILE)
        self.assertEqual([entry], loaded.entries())
        self.assertEqual([("restore", True, False)], journal.read())

    def test_a_write_that_takes_no_byte_fails_the_call_so_that_nothing_is_made(self) -> None:
        journal = run_registry.Journal(self.folder, {"restore"})
        with mock.patch.object(os, "write", lambda *_: 0):
            with self.assertRaises(run_registry.RegistryWriteError):
                self.registry.add("volume", f"{PROJECT}_kafka_data", COMPOSE)
            with self.assertRaises(OSError):
                journal.append("restore", True)
        self.assertEqual([], self.registry.entries())


class ReadBackByName(RegistryCase):
    def test_a_resource_under_a_registered_name_with_no_run_label_is_not_clean(self) -> None:
        for kind, name in (
            ("container", f"{PROJECT}-nessie-1"),
            ("volume", f"{PROJECT}_lake_warehouse"),
            ("network", f"{PROJECT}_default"),
        ):
            with self.subTest(kind=kind):
                self.engine.held.clear()
                entry = self.made(kind, name, COMPOSE)
                # A create that named no label, as the engine does for a volume that a mount names and that does not exist.
                self.engine.add(kind, name, "other=label")
                self.assertFalse(self.cleaner.remove(entry))
                self.assertFalse(self.cleaner.read_back())
                self.engine.held.clear()
                self.assertTrue(self.cleaner.read_back())

    def test_a_listing_of_names_that_fails_is_no_answer(self) -> None:
        self.registry.add("volume", f"{PROJECT}_kafka_data", COMPOSE)

        def only_filtered(words: list[str]) -> tuple[int, str]:
            return (1, "") if words[1:2] == ["ls"] and "--filter" not in words else self.engine(words)

        self.assertFalse(run_registry.Cleaner(self.registry, only_filtered).read_back())


class Objects:
    """The probe objects of a bucket: whether one is held, or ``None`` when it cannot be listed, and the removal of one."""

    def __init__(self) -> None:
        self.objects: set[str] = set()
        self.deleted: list[str] = []
        self.broken_listing = False

    def held(self, name: str) -> bool | None:
        return None if self.broken_listing else name in self.objects

    def delete(self, name: str) -> bool:
        self.deleted.append(name)
        self.objects.discard(name)
        return True


class ProbeObjects(RegistryCase):
    def setUp(self) -> None:
        super().setUp()
        self.key = f"warehouse/raw_records/probe_{RUN_HEX}"
        self.bucket = Objects()
        self.cleaner = run_registry.Cleaner(self.registry, self.engine, objects=self.bucket)

    def written(self) -> run_registry.Entry:
        """The registered probe key, whose write returned a version."""
        entry = self.registry.add("object", self.key)
        self.registry.created(entry, "v1")
        return entry

    def test_a_registered_object_that_is_there_fails_the_read_back_until_it_is_removed_by_its_exact_key(self) -> None:
        entry = self.written()
        self.bucket.objects |= {self.key, "warehouse/theirs"}
        self.assertFalse(self.cleaner.read_back())
        self.assertTrue(self.cleaner.remove(entry))
        self.assertEqual([self.key], self.bucket.deleted)
        self.assertTrue(self.cleaner.read_back())
        self.assertEqual({"warehouse/theirs"}, self.bucket.objects)

    def test_an_object_that_is_not_there_needs_no_removal(self) -> None:
        self.assertTrue(self.cleaner.remove(self.written()))
        self.assertEqual([], self.bucket.deleted)
        self.assertTrue(self.cleaner.read_back())

    def test_a_listing_that_fails_or_no_bucket_is_no_answer(self) -> None:
        entry = self.written()
        self.bucket.broken_listing = True
        self.assertFalse(self.cleaner.remove(entry))
        self.assertFalse(self.cleaner.read_back())
        unreachable = run_registry.Cleaner(self.registry, self.engine)
        self.assertFalse(unreachable.remove(entry))
        self.assertFalse(unreachable.read_back())
        self.assertEqual([], self.bucket.deleted)

    def test_an_object_whose_name_holds_no_run_token_is_refused(self) -> None:
        with self.assertRaises(ValueError):
            self.registry.add("object", "warehouse/raw_records/theirs")

    def test_the_teardown_has_a_fixed_step_that_removes_the_registered_objects(self) -> None:
        self.written()
        self.bucket.objects.add(self.key)
        taken: list[str] = []
        steps = mock.Mock()

        def remove(step: str, action: Callable[[], object]) -> object:
            taken.append(step)
            return action()

        steps.remove.side_effect = remove
        run_minimal.remove_registered(steps, self.cleaner, ("object",))
        self.assertEqual([run_minimal.REMOVAL_STEPS["object"]], taken)
        self.assertEqual([self.key], self.bucket.deleted)


if __name__ == "__main__":
    unittest.main()

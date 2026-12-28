"""The rules of the Docker read-back and of its plants, read against a stand-in engine, so they run on a machine with no Docker.

``tests/slow/test_docker_read_back.py`` and ``tests/slow/test_stop_rule_docker.py`` prove the read-back and the five stop cases on the real engine of the
VM. Here the engine is ``tests/slow/docker_stand_in.py``, which models the behaviours of Docker that the rules depend on, and each rule is read on the replies
that the real engine cannot be made to give (a listing that exits 0 and writes a diagnostic, a row that is cut) and on the state that a real engine must not
be put in (a volume of the same name that is not the test's).

Failure modes covered here, each read on its own:

- A listing that exits 0 with an empty answer and a diagnostic on standard error, a row that is cut, a blank row, a row of another form, a failed command or a
  timeout is read as a clean listing. Closed: a listing counts only when it is whole.
- The failure text holds a value of the engine (an exit value, a resource name).
- The case passes with no registry, with a cut registry header, with a null token, with an empty or missing owner note, or while a name of the registry, or
  a resource with the run's Compose project label, is still there.
- A plant removes a volume or a network that is not its own, removes by a name instead of the ID that its create command answered, or removes what it has
  not proven its own by an inspect of its label.
- A plant is made with no proof that its name is free.
- A removal exits 0 and removes nothing, and the plant passes. An ownership inspect that exits 0 and writes a diagnostic authorizes a removal.
- The case reads another run folder's registry, or one whose token is not written as text, and passes. The image listing leaves out an untagged image that a
  child image is built on, rejects a valid row (a digest-only one, an IPv6 registry host) or accepts a row that is not of the grammar, and a dropped image
  survivor goes unseen.
- The failure text of a stop case holds the child's exit status, its saved outcome or a name of the engine.
- The stand-in is not Docker: it lists a stopped container with no ``--all``, hides no untagged image that has a child, or refuses an import to a tag that is
  taken.
- The hosted engine holds no image, so the planted containers fail, or the test pulls one from the network.
"""

from __future__ import annotations

import re
import tarfile
import tempfile
import traceback
import unittest
from collections.abc import Callable
from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import patch

from scripts.process import TimeoutExpired
from scripts.stack.spark_slot import OWNER_LABEL, SLOT_NAME
from tests.fast import run_registry
from tests.slow import docker_read_back as readback
from tests.slow import test_docker_read_back as plants
from tests.slow import test_stop_rule_docker as moved
from tests.slow.docker_stand_in import StandInEngine, reply

RUN = "abcd0123"
OWNER = "a" * 32
CONTAINER_ID = "f" * 64
CASE = "test_a_stop_during_the_steps_of_any_runner_is_cleaned_up_and_saved_as_interrupted"
MARKER = "synthetic_marker_name"
FULL_ID = re.compile(r"(?:sha256:)?[0-9a-f]{64}")


def messages(result: unittest.TestResult) -> str:
    return "".join(text for _, text in result.failures + result.errors)


def is_slot(words: list[str]) -> bool:
    return any(SLOT_NAME in part for part in words)


def lists(kind: str, *, filtered: bool = True) -> Callable[[list[str]], bool]:
    """The commands that list ``kind`` (with a filter, as the read-back and the plants do)."""

    def matches(words: list[str]) -> bool:
        return words[0] == kind and "ls" in words and (not filtered or "--filter" in words) and not is_slot(words)

    return matches


class StandIn(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = StandInEngine()
        self.enterContext(patch.object(readback, "run_command", side_effect=self.engine))


class StandInFidelity(StandIn):
    """The stand-in answers as Docker does where the read-back depends on it."""

    def ask(self, *words: str) -> str:
        return self.engine("docker", list(words)).stdout

    def empty_archive(self) -> str:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        archive = folder / "empty.tar"
        with tarfile.open(archive, "w"):
            pass
        return str(archive)

    def test_a_stopped_container_is_listed_only_with_all(self) -> None:
        self.engine.add("container", "synthetic-stopped", state="exited")
        self.engine.add("container", "synthetic-running", state="running")
        names = "{{.Names}}"
        self.assertEqual("synthetic-running\n", self.ask("container", "ls", "--format", names))
        self.assertEqual({"synthetic-stopped", "synthetic-running"}, set(self.ask("container", "ls", "--all", "--format", names).split()))

    def test_an_untagged_image_with_a_child_is_listed_only_with_all(self) -> None:
        self.engine.add("image", "<none>:<none>", {run_registry.RUN_LABEL: RUN}, intermediate=True)
        self.engine.add("image", "synthetic:tag")
        names = "{{.Repository}}:{{.Tag}}"
        self.assertEqual("synthetic:tag\n", self.ask("image", "ls", "--format", names))
        self.assertEqual({"synthetic:tag", "<none>:<none>"}, set(self.ask("image", "ls", "--all", "--format", names).split()))

    def test_an_import_replaces_an_existing_tag_and_leaves_the_old_image_untagged(self) -> None:
        old = self.engine.add("image", "synthetic:plant")
        made = self.ask("image", "import", self.empty_archive(), "synthetic:plant")
        self.assertTrue(made.startswith("sha256:") and made != f"sha256:{old}\n")
        names = "{{.Repository}}:{{.Tag}}"
        self.assertEqual({"synthetic:plant", "<none>:<none>"}, set(self.ask("image", "ls", "--all", "--format", names).split()))
        self.assertEqual(old, next(ident for ident, found in self.engine.objects["image"].items() if found["name"] == "<none>:<none>"))

    def test_image_and_container_IDs_are_listed_whole_as_docker_lists_them(self) -> None:
        image = self.engine.add("image", "synthetic:tag")
        container = self.engine.add("container", "synthetic-box", state="exited")
        self.assertEqual(f"sha256:{image}\n", self.ask("image", "ls", "--all", "--no-trunc", "--format", "{{.ID}}"))
        self.assertEqual(f"{container}\n", self.ask("container", "ls", "--all", "--no-trunc", "--format", "{{.ID}}"))


class WholeListings(StandIn):
    def when(self, matches: Callable[[list[str]], bool], out: str = "", err: str = "", code: int = 0) -> None:
        self.engine.faults.append(lambda words: reply(words, out, err, code) if matches(words) else None)

    def time_out_when(self, matches: Callable[[list[str]], bool]) -> None:
        self.engine.faults.append(lambda words: TimeoutExpired("docker", 60) if matches(words) else None)

    def test_a_listing_that_exits_zero_with_a_diagnostic_and_no_rows_fails_every_listing(self) -> None:
        listings = {
            "container": lists("container"),
            "volume": lists("volume"),
            "network": lists("network"),
            "image": lists("image"),
            "slot": is_slot,
        }
        for name, matches in listings.items():
            with self.subTest(listing=name):
                self.engine.faults.clear()
                self.when(matches, err="synthetic diagnostic: listing incomplete\n")
                with self.assertRaises(readback.ReadBackFailed):
                    readback.read_back([RUN], OWNER)

    def test_a_row_that_is_cut_or_not_of_its_form_fails_every_listing(self) -> None:
        volumes = lists("volume", filtered=False)
        slot = is_slot
        slot_row = f"{CONTAINER_ID}|created|{OWNER}\n"
        bad = {
            "a name with no line break": (volumes, "a_name"),
            "a blank row": (volumes, "\n"),
            "a row of two words": (volumes, "two words\n"),
            "a second blank row": (volumes, "a_name\n\n"),
            "a slot row cut inside the owner": (slot, slot_row[:-2]),
            "a slot row of a short owner with its line break": (slot, f"{CONTAINER_ID}|created|{OWNER[:-1]}\n"),
            "a slot row with a short ID": (slot, f"{CONTAINER_ID[:-1]}|created|{OWNER}\n"),
            "a slot row with no state": (slot, f"{CONTAINER_ID}||{OWNER}\n"),
            "two slot rows": (slot, slot_row * 2),
        }
        for label, (matches, text) in bad.items():
            with self.subTest(row=label):
                self.engine.faults.clear()
                self.when(matches, text)
                with self.assertRaises(readback.ReadBackFailed):
                    readback.read_back([RUN], OWNER)

    def test_a_failed_command_and_a_timeout_fail_every_listing(self) -> None:
        for result in ("exit", "timeout"):
            for listing in ("volume", "network", "image", "container"):
                with self.subTest(result=result, listing=listing):
                    self.engine.faults.clear()
                    matches = lists(listing)
                    if result == "exit":
                        self.when(matches, code=1)
                    else:
                        self.time_out_when(matches)
                    with self.assertRaises(readback.ReadBackFailed):
                        readback.read_back([RUN], OWNER)

    def test_the_failure_text_holds_no_value_of_the_engine(self) -> None:
        for matches in (lists("volume"), is_slot):
            self.engine.faults.clear()
            self.when(matches, f"{MARKER}\n", f"{MARKER} refused\n", 23)
            with self.assertRaises(readback.ReadBackFailed) as caught:
                readback.read_back([RUN], OWNER)
            for value in (MARKER, "23", RUN, OWNER):
                self.assertNotIn(value, str(caught.exception))

    def test_a_whole_listing_finds_the_labelled_objects_and_the_slot_of_the_owner(self) -> None:
        self.engine.add("volume", "synthetic-volume", {run_registry.RUN_LABEL: RUN})
        self.engine.add("container", SLOT_NAME, {OWNER_LABEL: OWNER})
        self.assertEqual(["volume synthetic-volume", f"spark slot {SLOT_NAME}"], readback.read_back([RUN], OWNER))

    def test_the_slot_of_another_owner_and_other_runs_objects_are_not_the_runs(self) -> None:
        self.engine.add("volume", "synthetic-volume", {run_registry.RUN_LABEL: "1234abcd"})
        self.engine.add("container", SLOT_NAME, {OWNER_LABEL: "b" * 32})
        self.assertEqual([], readback.read_back([RUN], OWNER))


class ImageListing(StandIn):
    def registry(self, *images: str) -> run_registry.Registry:
        made = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory())), RUN)
        for name in images:
            made.add("image", name)
        return made

    def found(self, *images: str) -> list[str]:
        return readback.read_back([RUN], OWNER, registries=[self.registry(*images)])

    def test_every_image_survivor_of_the_run_is_found(self) -> None:
        self.engine.add("image", "synthetic:labelled", {run_registry.RUN_LABEL: RUN})
        self.engine.add("image", f"synthetic:{RUN}")
        self.assertEqual(["image synthetic:labelled", f"image synthetic:{RUN}"], self.found(f"synthetic:{RUN}"))

    def test_an_untagged_image_with_a_child_that_carries_the_run_label_is_found(self) -> None:
        self.engine.add("image", "<none>:<none>", {run_registry.RUN_LABEL: RUN}, intermediate=True)
        self.assertEqual(["image <none>:<none>"], readback.read_back([RUN], OWNER))

    def test_an_image_listing_asks_for_every_image(self) -> None:
        self.found(f"synthetic:{RUN}")
        listings = [words for words in self.engine.sent if words[:2] == ["image", "ls"]]
        self.assertEqual(2, len(listings))
        self.assertTrue(all("--all" in words for words in listings))

    def test_every_image_row_of_the_docker_reference_grammar_is_read(self) -> None:
        rows = ("base:<none>", "<none>:<none>", "[2001:db8::1]:5000/team/img:tag", "Registry.Example.com:5000/team/img:1.0", "team/img_a.b-c:v1")
        for row in rows:
            with self.subTest(row=row):
                self.engine.objects["image"].clear()
                self.engine.add("image", row, {run_registry.RUN_LABEL: RUN})
                self.assertEqual([f"image {row}"], self.found(f"synthetic:{RUN}"))

    def test_an_image_row_that_is_not_of_the_grammar_is_no_answer_when_the_run_label_lists_it(self) -> None:
        for row in ("repo//x:tag", "repo:", ":tag", "repo:tag:", "repo x:tag"):
            with self.subTest(row=row):
                self.engine.objects["image"].clear()
                self.engine.add("image", row, {run_registry.RUN_LABEL: RUN})
                with self.assertRaises(readback.ReadBackFailed):
                    self.found(f"synthetic:{RUN}")

    def test_an_image_row_that_is_not_of_the_grammar_and_not_the_runs_is_never_parsed(self) -> None:
        for row in ("repo//x:tag", "repo:", ":tag", "repo:tag:", "repo x:tag"):
            with self.subTest(row=row):
                self.engine.objects["image"].clear()
                self.engine.add("image", row)
                self.assertEqual([], self.found(f"synthetic:{RUN}"))


class CaseAuthority(StandIn):
    def root(self, *, registry: str = "complete", owner: str | None = OWNER, compose: bool = False) -> Path:
        root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        record = root / "runs" / "synthetic"
        record.mkdir(parents=True)
        (record / "record.json").write_text('{"outcome":"blocked: interrupted"}\n')
        if owner is not None:
            (root / "spark_owner").write_text(owner)
        if registry == "complete":
            made = run_registry.Registry(record, RUN)
            if compose:
                run_registry.register_compose(made, f"synthetic-{RUN}", (), ())
        elif registry == "cut":
            (record / "registry.jsonl").write_text('{"event": "run", "token": "' + RUN + '"}')
        elif registry == "null":
            (record / "registry.jsonl").write_text('{"event": "run", "token": null}\n')
        return root

    def result(self, root: Path, code: int = 1) -> unittest.TestResult:
        with (
            patch.object(moved, "DOCKER_CASES", [("synthetic-runner", "SIGINT")]),
            patch.object(moved, "present", return_value=True),
            patch.object(moved.Children, "child", return_value=(root, reply([], "", "", code))),
        ):
            result = unittest.TestResult()
            moved.Children(CASE).run(result)
        return result

    def test_a_complete_registry_and_owner_with_nothing_left_passes(self) -> None:
        self.assertTrue(self.result(self.root()).wasSuccessful())

    def test_missing_or_partial_authority_fails_the_case(self) -> None:
        roots: dict[str, Callable[[], Path]] = {
            "no registry": lambda: self.root(registry="missing"),
            "a cut header": lambda: self.root(registry="cut"),
            "a null token": lambda: self.root(registry="null"),
            "no owner note": lambda: self.root(owner=None),
            "an empty owner note": lambda: self.root(owner=""),
            "a cut owner note": lambda: self.root(owner=OWNER[:-1]),
        }
        for label, root in roots.items():
            with self.subTest(authority=label):
                self.assertFalse(self.result(root()).wasSuccessful())

    def test_an_empty_owner_note_does_not_hide_an_occupied_slot(self) -> None:
        self.engine.add("container", SLOT_NAME, {OWNER_LABEL: OWNER})
        result = self.result(self.root(owner=""))
        self.assertFalse(result.wasSuccessful())
        self.assertEqual([], result.skipped)

    def test_a_compose_network_of_the_registry_fails_the_case_by_its_name_and_by_its_label(self) -> None:
        project = f"synthetic-{RUN}"
        for labels in ({run_registry.COMPOSE_LABEL: project}, {}):
            with self.subTest(labelled=bool(labels)):
                self.engine.objects["network"].clear()
                self.engine.add("network", f"{project}_default", labels)
                result = self.result(self.root(compose=True))
                self.assertFalse(result.wasSuccessful())
                self.assertNotIn(project, "".join(text for _, text in result.failures + result.errors))

    def test_a_compose_project_label_without_the_registered_name_fails_the_case(self) -> None:
        project = f"synthetic-{RUN}"
        self.engine.add("volume", "another_name", {run_registry.COMPOSE_LABEL: project})
        self.assertFalse(self.result(self.root(compose=True)).wasSuccessful())

    def test_a_registry_of_another_run_folder_is_not_the_interrupted_runs_and_the_case_fails(self) -> None:
        root = self.root(registry="missing")
        other = root / "runs" / "other"
        other.mkdir()
        run_registry.Registry(other, "1234abcd")
        self.engine.add("volume", "a_leftover", {run_registry.RUN_LABEL: RUN})
        result = self.result(root)
        self.assertFalse(result.wasSuccessful())
        self.assertIn(readback.NO_AUTHORITY, messages(result))

    def test_a_registry_token_that_is_not_the_recorded_text_fails_the_case(self) -> None:
        for token in ("12345678", "null", "true", "[1]"):
            with self.subTest(token=token):
                root = self.root(registry="missing")
                (root / "runs" / "synthetic" / "registry.jsonl").write_text('{"event": "run", "token": ' + token + "}\n")
                self.engine.add("volume", "a_leftover", {run_registry.RUN_LABEL: RUN})
                result = self.result(root)
                self.assertFalse(result.wasSuccessful())
                self.assertIn(readback.NO_AUTHORITY, messages(result))

    def test_the_failure_of_the_case_holds_no_exit_status_and_no_saved_outcome(self) -> None:
        root = self.root()
        first = self.result(root, code=7919)
        self.assertFalse(first.wasSuccessful())
        self.assertNotIn("7919", messages(first))
        (root / "runs" / "synthetic" / "record.json").write_text('{"outcome": "synthetic_unexpected_outcome"}\n')
        second = self.result(root)
        self.assertFalse(second.wasSuccessful())
        self.assertNotIn("synthetic_unexpected_outcome", messages(second))

    def test_the_failure_of_the_case_holds_no_name_of_the_engine(self) -> None:
        self.engine.add("volume", MARKER, {run_registry.RUN_LABEL: RUN})
        result = self.result(self.root())
        self.assertFalse(result.wasSuccessful())
        self.assertNotIn(MARKER, "".join(text for _, text in result.failures + result.errors))


class OwnPlants(StandIn):
    def plant(self, name: str, token: str = "c" * 16) -> unittest.TestResult:
        result = unittest.TestResult()
        with patch("secrets.token_hex", return_value=token):
            plants.Plants(name).run(result)
        return result

    def test_a_volume_of_the_same_name_that_is_not_the_tests_is_never_removed(self) -> None:
        token = "c" * 16
        self.engine.add("volume", f"stop_rule_plant_{token}", {"synthetic": "foreign"})
        result = self.plant("test_a_planted_volume_with_the_run_label_fails_the_read_back", token)
        self.assertFalse(result.wasSuccessful())
        self.assertEqual([f"stop_rule_plant_{token}"], self.engine.names("volume"))
        self.assertEqual([], [words for words in self.engine.removals() if words[0] == "volume"])

    def test_a_network_of_the_same_name_that_is_not_the_tests_is_never_removed(self) -> None:
        token = "c" * 16
        self.engine.add("network", f"stop_rule_plant_{token}", {"synthetic": "foreign"})
        result = self.plant("test_a_planted_network_with_the_run_label_fails_the_read_back", token)
        self.assertFalse(result.wasSuccessful())
        self.assertEqual([f"stop_rule_plant_{token}"], self.engine.names("network"))
        self.assertEqual([], self.engine.removals())

    def test_a_network_is_removed_by_the_ID_that_its_create_answered(self) -> None:
        result = self.plant("test_a_planted_network_with_the_run_label_fails_the_read_back")
        self.assertTrue(result.wasSuccessful(), result.failures + result.errors)
        removals = [words for words in self.engine.removals() if words[0] == "network"]
        self.assertEqual(1, len(removals))
        self.assertRegex(removals[0][-1], FULL_ID)
        self.assertEqual([], self.engine.names("network"))

    def test_a_plant_that_cannot_prove_its_label_removes_nothing_and_fails(self) -> None:
        for name, kind in (
            ("test_a_planted_volume_with_the_run_label_fails_the_read_back", "volume"),
            ("test_a_planted_network_with_the_run_label_fails_the_read_back", "network"),
        ):
            with self.subTest(plant=kind):
                self.engine.sent.clear()
                self.engine.faults[:] = [lambda w: reply(w, "another_run\n") if "inspect" in w else None]
                result = self.plant(name)
                self.assertFalse(result.wasSuccessful())
                self.assertEqual([], self.engine.removals())
                self.assertEqual(1, len(self.engine.names(kind)))
                self.engine.objects[kind].clear()

    def test_a_plant_whose_name_is_not_proven_free_creates_nothing(self) -> None:
        self.engine.faults.append(
            lambda w: reply(w, "", "synthetic diagnostic: listing incomplete\n") if w[0] == "volume" and "ls" in w and "--filter" in w else None
        )
        result = self.plant("test_a_planted_volume_with_the_run_label_fails_the_read_back")
        self.assertFalse(result.wasSuccessful())
        self.assertEqual([], [words for words in self.engine.sent if "create" in words[:2]])

    def test_a_failed_create_gives_a_fixed_text(self) -> None:
        self.engine.faults.append(lambda w: reply(w, "", f"{MARKER}\n", 3) if w[:2] == ["volume", "create"] else None)
        result = self.plant("test_a_planted_volume_with_the_run_label_fails_the_read_back")
        self.assertFalse(result.wasSuccessful())
        text = "".join(text for _, text in result.failures + result.errors)
        self.assertNotIn(MARKER, text)
        self.assertNotIn("exited 3", text)
        self.assertIn(f"AssertionError: {plants.COMMAND_FAILED}\n", text)

    def test_the_planted_containers_use_an_image_the_test_made_and_pull_nothing(self) -> None:
        other = self.engine.add("image", "synthetic_other:latest")
        for name in (
            "test_a_planted_container_with_the_run_label_fails_the_read_back",
            "test_a_container_of_the_run_owner_in_the_spark_slot_fails_the_read_back",
            "test_a_container_of_another_owner_in_the_spark_slot_is_not_the_runs",
        ):
            with self.subTest(plant=name):
                result = self.plant(name)
                self.assertTrue(result.wasSuccessful(), result.failures + result.errors)
        sent = self.engine.sent
        self.assertEqual(3, len([words for words in sent if words[:2] == ["image", "import"]]))
        self.assertFalse([words for words in sent if "pull" in words or "load" in words or "build" in words])
        self.assertTrue(all(words[-2] != other and words[-2] != "synthetic_other:latest" for words in sent if words[:2] == ["container", "create"]))
        self.assertEqual({other}, set(self.engine.objects["image"]))
        self.assertEqual([], self.engine.names("container"))
        removals = [words for words in self.engine.removals() if words[0] == "image"]
        self.assertEqual(3, len(removals))
        self.assertTrue(all(FULL_ID.fullmatch(words[-1]) for words in removals))


class Removals(StandIn):
    PLANTS = (
        ("volume", "test_a_planted_volume_with_the_run_label_fails_the_read_back"),
        ("network", "test_a_planted_network_with_the_run_label_fails_the_read_back"),
        ("container", "test_a_planted_container_with_the_run_label_fails_the_read_back"),
        ("image", "test_a_planted_container_with_the_run_label_fails_the_read_back"),
        ("container", "test_a_container_of_the_run_owner_in_the_spark_slot_fails_the_read_back"),
        ("container", "test_a_container_of_another_owner_in_the_spark_slot_is_not_the_runs"),
    )

    def plant(self, name: str) -> unittest.TestResult:
        for kind in self.engine.objects:
            self.engine.objects[kind].clear()
        self.engine.sent.clear()
        result = unittest.TestResult()
        with patch("secrets.token_hex", return_value="c" * 16):
            plants.Plants(name).run(result)
        return result

    def removal_that_does_nothing(self, kind: str) -> Callable[[list[str]], CompletedProcess[str] | None]:
        return lambda words: reply(words, words[-1] + "\n") if words[:2] == [kind, "rm"] else None

    def inspect_with_noise(self, noise: str) -> Callable[[list[str]], CompletedProcess[str] | None]:
        return lambda words: reply(words, self.engine.answer(words).stdout, noise) if "inspect" in words else None

    def test_a_removal_that_exits_zero_and_removes_nothing_fails_the_plant(self) -> None:
        for kind, name in self.PLANTS:
            with self.subTest(kind=kind, plant=name):
                self.engine.faults[:] = [self.removal_that_does_nothing(kind)]
                result = self.plant(name)
                self.assertFalse(result.wasSuccessful())
                self.assertIn(plants.STILL_THERE, messages(result))

    def test_a_removal_that_removes_it_passes_the_plant(self) -> None:
        for kind, name in self.PLANTS:
            with self.subTest(kind=kind, plant=name):
                self.engine.faults.clear()
                result = self.plant(name)
                self.assertTrue(result.wasSuccessful(), messages(result))
                self.assertEqual({kind: {} for kind in self.engine.objects}, self.engine.objects)

    def test_an_ownership_inspect_that_is_not_whole_removes_nothing_and_fails_the_plant(self) -> None:
        for name in dict.fromkeys(name for _, name in self.PLANTS):
            for noise in ("synthetic diagnostic\n", "\n"):
                with self.subTest(plant=name, noise=noise):
                    self.engine.faults[:] = [self.inspect_with_noise(noise)]
                    result = self.plant(name)
                    self.assertFalse(result.wasSuccessful())
                    self.assertIn(plants.NOT_OWN, messages(result))
                    self.assertEqual([], self.engine.removals())

    def test_the_failure_of_a_clean_control_and_of_a_slot_plant_holds_no_name_of_the_engine(self) -> None:
        for name in ("test_a_clean_engine_gives_an_empty_read_back", "test_a_container_of_another_owner_in_the_spark_slot_is_not_the_runs"):
            with self.subTest(plant=name):
                self.engine.faults.clear()
                for kind in self.engine.objects:
                    self.engine.objects[kind].clear()
                self.engine.add("volume", MARKER, {run_registry.RUN_LABEL: "c" * 16})
                result = unittest.TestResult()
                with patch("secrets.token_hex", return_value="c" * 16):
                    plants.Plants(name).run(result)
                self.assertFalse(result.wasSuccessful())
                self.assertNotIn(MARKER, messages(result))


class ClosedForms(StandIn):
    """SC-B4.2: a container state is one of Docker's documented states, and any other value refuses the read-back."""

    STATES = ("created", "restarting", "running", "removing", "paused", "exited", "dead")

    def test_every_documented_state_of_the_slot_container_is_read(self) -> None:
        for state in self.STATES:
            with self.subTest(state=state):
                self.engine.objects["container"].clear()
                self.engine.add("container", SLOT_NAME, {OWNER_LABEL: OWNER}, state=state)
                self.assertEqual([f"spark slot {SLOT_NAME}"], readback.read_back([RUN], OWNER))

    def test_a_state_that_is_not_documented_refuses_the_read_back_whoever_owns_the_container(self) -> None:
        for state in ("unfinished", "Running", "up", "running ", "exit", "0", "created|", "paused2"):
            for label in (OWNER, "", "b" * 32):
                with self.subTest(state=state, owner=label):
                    self.engine.objects["container"].clear()
                    self.engine.add("container", SLOT_NAME, {OWNER_LABEL: label} if label else {}, state=state)
                    with self.assertRaises(readback.ReadBackFailed):
                        readback.read_back([RUN], OWNER)

    def test_a_slot_row_with_a_state_that_is_not_documented_is_no_answer(self) -> None:
        self.engine.faults.append(lambda words: reply(words, f"{CONTAINER_ID}|unfinished|\n") if is_slot(words) else None)
        with self.assertRaises(readback.ReadBackFailed):
            readback.read_back([RUN], OWNER)


class FilteredReadBack(StandIn):
    """SC-B4.1: every listing asks the engine for exactly the run's objects, so an unrelated object never reaches the parser."""

    NAMES = {
        "container": f"synthetic_container_{RUN}",
        "volume": f"synthetic_volume_{RUN}",
        "network": f"synthetic_network_{RUN}",
        "image": f"synthetic_image:{RUN}",
    }

    def registry(self, **names: str) -> run_registry.Registry:
        made = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory())), RUN)
        for kind, name in names.items():
            made.add(kind, name)
        return made

    def test_unrelated_objects_of_any_name_never_reach_the_parser(self) -> None:
        held = self.registry(**self.NAMES)
        for kind in self.NAMES:
            for name in ("unrelated demo", "Unrelated:odd", "a\tb", "<odd>", "x" * 600):
                self.engine.add(kind, name)
        self.assertEqual([], readback.read_back([RUN], OWNER, registries=[held]))
        listings = [words for words in self.engine.sent if words[1:2] == ["ls"]]
        self.assertTrue(listings)
        self.assertTrue(all("--filter" in words for words in listings), listings)

    def test_each_registered_name_is_one_exact_filter_and_no_name_is_listed_unfiltered(self) -> None:
        held = self.registry(**self.NAMES)
        readback.read_back([RUN], OWNER, registries=[held])
        filters = {
            kind: [words[index + 1] for words in self.engine.sent if words[0] == kind and "ls" in words for index, w in enumerate(words) if w == "--filter"]
            for kind in self.NAMES
        }
        self.assertIn(f"name=^/synthetic_container_{RUN}$", filters["container"])
        self.assertIn(f"name=^synthetic_volume_{RUN}$", filters["volume"])
        self.assertIn(f"name=^synthetic_network_{RUN}$", filters["network"])
        self.assertIn(f"reference=synthetic_image:{RUN}", filters["image"])
        self.assertIn(f"label={run_registry.RUN_LABEL}={RUN}", filters["volume"])

    def test_a_dot_in_a_registered_name_matches_only_a_dot(self) -> None:
        held = self.registry(network=f"synthetic.{RUN}.net")
        self.engine.add("network", f"syntheticX{RUN}Xnet")
        self.assertEqual([], readback.read_back([RUN], OWNER, registries=[held]))
        self.engine.add("network", f"synthetic.{RUN}.net")
        self.assertEqual([f"network synthetic.{RUN}.net"], readback.read_back([RUN], OWNER, registries=[held]))

    def test_a_tagless_registered_image_is_found_under_any_of_its_tags(self) -> None:
        held = self.registry(image=f"synthetic_untagged_{RUN}")
        self.engine.add("image", f"synthetic_untagged_{RUN}:latest")
        self.engine.add("image", f"synthetic_untagged_{RUN}x:latest")
        self.assertEqual([f"image synthetic_untagged_{RUN}:latest"], readback.read_back([RUN], OWNER, registries=[held]))

    def test_the_listing_by_ID_of_a_plant_is_filtered_by_its_label_and_never_parses_other_objects(self) -> None:
        for kind in self.NAMES:
            with self.subTest(kind=kind):
                self.engine.sent.clear()
                made = self.engine.add(kind, f"plant_{kind}", {"synthetic.key": "value"})
                ident = ("sha256:" if kind == "image" else "") + made
                self.engine.add(kind, "unrelated demo")
                self.assertFalse(readback.absent(self.engine_docker(), kind, ident, "synthetic.key=value"))
                self.assertTrue(readback.absent(self.engine_docker(), kind, "0" * 64, "synthetic.key=value"))
                listings = [words for words in self.engine.sent if "ls" in words]
                self.assertTrue(all(words[words.index("--filter") + 1] == "label=synthetic.key=value" for words in listings), listings)

    def engine_docker(self) -> readback.Docker:
        return readback.engine()

    @staticmethod
    def wrong_name_for(kind: str) -> Callable[[list[str]], CompletedProcess[str] | None]:
        def fault(words: list[str]) -> CompletedProcess[str] | None:
            exact = words[0] == kind and not is_slot(words) and any(w.startswith(("name=^", "reference=")) for w in words)
            return reply(words, "another_name\n") if exact else None

        return fault

    def test_a_row_that_is_not_the_filtered_name_is_no_answer(self) -> None:
        held = self.registry(**self.NAMES)
        for kind in self.NAMES:
            with self.subTest(kind=kind):
                self.engine.faults[:] = [self.wrong_name_for(kind)]
                with self.assertRaises(readback.ReadBackFailed):
                    readback.read_back([RUN], OWNER, registries=[held])


class StandInStrictness(StandIn):
    """SC-B4.3: the stand-in is a test of the parser only. It refuses every template, filter or argument that it does not model, refuses an inspect template
    whose label field is not the resource type's, and refuses to remove an image that a container references."""

    def refused(self, *words: str) -> None:
        with self.assertRaises(AssertionError):
            self.engine("docker", list(words))

    def test_a_swapped_inspect_template_is_refused(self) -> None:
        for kind, wrong in (("container", ".Labels"), ("image", ".Labels"), ("volume", ".Config.Labels"), ("network", ".Config.Labels")):
            with self.subTest(kind=kind):
                ident = self.engine.add(kind, "synthetic_object", {"k": "v"})
                self.refused(kind, "inspect", "--format", "{{index " + wrong + ' "k"}}', ident)

    def test_the_inspect_template_of_each_type_reads_its_label(self) -> None:
        for kind, field in (("container", ".Config.Labels"), ("image", ".Config.Labels"), ("volume", ".Labels"), ("network", ".Labels")):
            with self.subTest(kind=kind):
                ident = self.engine.add(kind, f"synthetic_{kind}", {"k": "v"})
                done = self.engine("docker", [kind, "inspect", "--format", "{{index " + field + ' "k"}}', ident])
                self.assertEqual("v\n", done.stdout)

    def test_an_image_that_a_container_references_is_not_removed(self) -> None:
        image = self.engine.add("image", "synthetic_image:plant")
        made = self.engine("docker", ["container", "create", "--pull=never", "--name", "synthetic_box", image, "/bin/true"])
        self.assertEqual(0, made.returncode)
        refused = self.engine("docker", ["image", "rm", image])
        self.assertEqual(1, refused.returncode)
        self.assertIn(image, self.engine.objects["image"])
        self.engine("docker", ["container", "rm", "--force", made.stdout.strip()])
        self.assertEqual(0, self.engine("docker", ["image", "rm", image]).returncode)
        self.assertEqual({}, self.engine.objects["image"])

    def test_a_command_template_filter_or_argument_that_is_not_modelled_is_refused(self) -> None:
        template = "{{.Driver}}"
        for words in (
            ("version", "--format", "{{.Client.Version}}"),
            ("version",),
            ("volume", "ls", "--all", "--format", "{{.Name}}"),
            ("volume", "ls", "--no-trunc", "--format", "{{.Name}}"),
            ("network", "ls", "--all", "--format", "{{.Name}}"),
            ("volume", "ls", "--format", template),
            ("container", "ls", "--all", "--format", template),
            ("image", "ls", "--all", "--format", template),
            ("volume", "ls", "--format", "{{.Name}}", "--quiet"),
            ("volume", "ls", "--format", "{{.Name}}", "--filter", "dangling=true"),
            ("volume", "ls", "--format", "{{.Name}}", "--filter", "reference=x"),
            ("image", "ls", "--format", "{{.Repository}}:{{.Tag}}", "--filter", "name=x"),
            ("image", "ls", "--format", "{{.Repository}}:{{.Tag}}", "--filter", "reference=x*"),
            ("container", "ls", "--format", "{{.Names}}", "--filter", "status=exited"),
            ("container", "ls", "--format", "{{.Names}}", "--size"),
            ("volume", "ls"),
            ("volume", "create", "--driver", "local", "synthetic_volume"),
            ("volume", "create", "--label", "k=v"),
            ("network", "create", "--internal", "synthetic_network"),
            ("container", "create", "--bogus", "--pull=never", "--name", "synthetic_box", "synthetic_image:plant", "/bin/true"),
            ("image", "import", "--message", "m", "empty.tar", "synthetic_image:plant"),
            ("container", "rm", "--volumes", "x"),
            ("volume", "rm", "--force", "x"),
            ("image", "rm", "--force", "x"),
            ("container", "inspect", "x"),
            ("system", "prune"),
            ("ps", "--all"),
        ):
            with self.subTest(words=words):
                self.refused(*words)


class CannotStart(unittest.TestCase):
    """SC-B4.4: a docker command that cannot start fails with one fixed text: no path and no operating system error number."""

    def failure_text(self, caught: BaseException) -> str:
        return "".join(traceback.format_exception(caught))

    def assert_fixed(self, caught: BaseException) -> None:
        text = self.failure_text(caught)
        self.assertIsInstance(caught, readback.EngineRefused)
        self.assertEqual(readback.REFUSAL, str(caught))
        for part in ("Errno", "errno", "/docker", "Exec format", "Permission", "synthetic_path"):
            self.assertNotIn(part, text)

    def test_an_error_that_stops_a_command_from_starting_gives_the_fixed_text(self) -> None:
        for error in (
            OSError(8, "Exec format error", "/synthetic_path/docker"),
            PermissionError(13, "Permission denied", "/synthetic_path/docker"),
            FileNotFoundError(2, "No such file or directory", "/synthetic_path/docker"),
            OSError(7, "Argument list too long", "/synthetic_path/docker"),
            ValueError("embedded null byte /synthetic_path/docker"),
        ):
            with self.subTest(error=type(error).__name__), patch.object(readback, "run_command", side_effect=error):
                with self.assertRaises(readback.EngineRefused) as caught:
                    readback.engine()(["version"])
                self.assert_fixed(caught.exception)

    def test_a_docker_file_that_is_not_a_program_gives_the_fixed_text(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="synthetic_path_")))
        program = folder / "docker"
        program.write_bytes(b"\x00\x01\x02 not a program\n")
        program.chmod(0o755)
        for call in (
            lambda: readback.engine({"PATH": str(folder)})(["version"]),
            lambda: readback.require_engine(readback.engine({"PATH": str(folder)})),
            lambda: readback.read_back([RUN], OWNER, {"PATH": str(folder)}),
        ):
            with self.assertRaises(readback.EngineRefused) as caught:
                call()
            self.assert_fixed(caught.exception)


class EveryPlant(plants.Plants):
    """Every plant of the real engine's test module, on the stand-in: each passes and the engine is as empty at its end as it was at its start."""

    def setUp(self) -> None:
        self.engine = StandInEngine()
        self.enterContext(patch.object(readback, "run_command", side_effect=self.engine))
        self.addCleanup(self.assert_engine_empty)
        super().setUp()

    def assert_engine_empty(self) -> None:
        self.assertEqual({kind: {} for kind in self.engine.objects}, self.engine.objects)


if __name__ == "__main__":
    unittest.main()

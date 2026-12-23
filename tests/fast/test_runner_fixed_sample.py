"""The fixed sample runner records no case of a test patient, no count that mixes test and development and no output of a child, passing or failing.

The runner stays untracked, so each test skips when it is not on this machine. The publisher's bucket, the checksum list, the child commands and the run folder
are stand-ins: the runner's own ``main`` runs on them and the folder that it wrote is read back.

Failure modes covered here:

- A candidate of a test patient is missing from the publisher's checksum list, and the record named its case ID and the count of all candidates, which mixes
  test and development candidates. The record holds only a flag for the match of the checksums and one for the match of the sizes.
- A child command failed and the log copied its output, which can hold a case or a checksum. The log keeps the words of the command, its exit code and nothing
  of its streams.
- A step raised, and the blocked reason held the text of the error. The reason is one fixed text of the minimal form.
- The temporary folder that holds the publisher's files was made with no trace in the run folder, so a stop could leave it behind with no record of it. It
  carries the run's token, is in the run registry before it is made, and the cleanup answer is a read-back of it.
"""

from __future__ import annotations

import contextlib
import io
import json
import re
import shutil
import tempfile
import unittest
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from subprocess import CalledProcessError, CompletedProcess, TimeoutExpired
from typing import Any
from unittest import mock

from scripts import results
from scripts.sample.candidates import (
    CANDIDATES_FILE,
    RELEASE_FILE,
    Candidate,
    difference_problems,
    format_candidates,
    listing_problems,
    read_candidates,
)
from scripts.sample.publisher import RELEASE_PREFIX
from scripts.sample.split import patient_part
from tests.e2e import run_record
from tests.fast import run_minimal, run_registry
from tests.fast.test_runner_gold_sealed import runner

PATIENTS = 6090
SENTINEL = "CHILD-OUTPUT-SENTINEL"
HEX_RUN = re.compile(r"[0-9a-f]{40,}")
PLANTED_ERROR_CASE = "424242"


def whole(number: int | str) -> re.Pattern[str]:
    """A number as a whole number: not part of a longer run of digits."""
    return re.compile(rf"(?<![0-9]){number}(?![0-9])")


@dataclass
class World:
    """What the stand-in bucket and the stand-in child commands do. A case in ``unlisted`` is left out of the publisher's checksum list, a case in ``resized``
    is listed with another size, and ``raises`` is an error that the bucket's listing raises."""

    unlisted: set[int] = field(default_factory=set)
    resized: set[int] = field(default_factory=set)
    raises: Exception | None = None
    command_raises: Exception | None = None
    check_exit: int = 0
    planted_names_the_pin: bool = False
    builds: list[str] = field(default_factory=list)
    tracked: list[Candidate] = field(default_factory=lambda: read_candidates(CANDIDATES_FILE))
    commands: list[list[str]] = field(default_factory=list)

    def run_command(self, program: str, arguments: Sequence[str], **_: Any) -> CompletedProcess[str]:
        words = list(arguments)
        self.commands.append([program, *words])
        if self.command_raises is not None:
            raise self.command_raises
        # Each reply is whole, as the result table ends the command (rule E9): its product, then its one row. A refusal is its row alone; a reply of any other
        # form carries the child's own text (``SENTINEL``, a case and a checksum), which the record must never keep.
        text = f"{SENTINEL} case {self.tracked[0].case} {self.tracked[0].sha256}\n"
        passed, pin = results.line("exited_0"), results.line("notice_pinned_digest")
        if "build" in words:
            if "--release" in words:
                return CompletedProcess(words, 1, "", pin)
            Path(words[words.index("--output") + 1]).write_text(self.builds.pop(0) if self.builds else CANDIDATES_FILE.read_text())
            return CompletedProcess(
                words, 0, f"wrote {len(self.tracked)} candidates; the checksum list, the clinical table and the track list match their pins\n", passed
            )
        if "--candidates" in words:
            # The row of the first problem that the command's own checks find in the planted file, so that the runner is held to the row that exists; a second
            # row (the pin problem) makes the reply no whole reply.
            planted = read_candidates(Path(words[words.index("--candidates") + 1]))
            listed = {item.key: item.sha256 for item in self.tracked}, {item.key: item.size_bytes for item in self.tracked}
            found = listing_problems(planted, *listed) + difference_problems(planted, self.tracked)
            rows = results.line(f"notice_{found[0].code.name.lower()}") if found else passed
            return CompletedProcess(words, 1 if found else 0, "", rows + (pin if self.planted_names_the_pin else ""))
        if "--release" in words:
            return CompletedProcess(words, 1, "", pin)
        if self.check_exit != 0:
            return CompletedProcess(words, self.check_exit, text, f"{text}{results.line(results.BY_STATUS[self.check_exit])}")
        checked = f"{len(self.tracked)} tracked candidates equal the rebuild and match the pinned checksum list (seed 7)\n"
        return CompletedProcess(words, 0, checked, passed)

    def download_key(self, key: str, target: Path) -> None:
        if self.raises is not None:
            raise self.raises
        if key.endswith("SHA256SUMS.txt"):
            lines = [f"{item.sha256}  {item.key.removeprefix(RELEASE_PREFIX)}" for item in self.tracked if item.case not in self.unlisted]
            target.write_text("\n".join(lines) + "\n")
        else:
            target.write_text("subjectid\n" + "\n".join(str(patient) for patient in range(1, PATIENTS + 1)) + "\n")

    def list_release(self) -> dict[str, int]:
        return {item.key: item.size_bytes + (1 if item.case in self.resized else 0) for item in self.tracked}


@dataclass
class Saved:
    code: int
    record: dict[str, Any]
    text: str
    printed: str
    entries: list[run_registry.Entry] = field(default_factory=list)
    journal: list[dict[str, Any]] = field(default_factory=list)
    names: set[str] = field(default_factory=set)

    def observation(self, case: str) -> dict[str, Any]:
        found = [item for item in self.record["observations"] if item["case"] == case]
        if len(found) != 1:
            raise AssertionError(f"{len(found)} observations for {case}")
        item: dict[str, Any] = found[0]
        return item


class FixedSampleRecords(unittest.TestCase):
    def setUp(self) -> None:
        self.module = runner("fixed_sample")
        self.release = json.loads(RELEASE_FILE.read_text())
        self.tracked = read_candidates(CANDIDATES_FILE)
        self.test_cases = [item.case for item in self.tracked if patient_part(item.patient) == "test"]
        self.assertGreater(len(self.test_cases), 0)

    @contextlib.contextmanager
    def stood_in(self, world: World) -> Iterator[Path]:
        with tempfile.TemporaryDirectory(prefix="fixed_sample_test_") as folder:
            patches: list[Any] = [
                mock.patch.object(run_record, "ROOT", Path(folder)),
                mock.patch.object(self.module, "ROOT", Path(folder)),
                mock.patch.object(self.module, "run_command", world.run_command),
                mock.patch.object(self.module, "download_key", world.download_key),
                mock.patch.object(self.module, "list_release", world.list_release),
                mock.patch.object(self.module, "file_sha256", lambda path: self.release["checksum_list"]["sha256"]),
                # The revision form of the minimal record with no commit, so that no stand-in hash reads as a checksum in the record.
                mock.patch.object(self.module, "recorded_state", lambda root: ("no commit", "")),
                # The tool check gives whether each program's whole version reply passed: a flag, true or false.
                mock.patch.object(self.module, "tool_version", lambda program: True),
            ]
            with contextlib.ExitStack() as stack:
                for patch in patches:
                    stack.enter_context(patch)
                yield Path(folder)

    def saved(self, world: World | None = None) -> Saved:
        world = world or World()
        out = io.StringIO()
        with self.stood_in(world) as folder, contextlib.redirect_stdout(out):
            code = self.module.main()
            runs = sorted((folder / "runs").iterdir())
            self.assertEqual(1, len(runs))
            record = json.loads((runs[0] / "record.json").read_text())
            text = (runs[0] / "record.json").read_text() + (runs[0] / "log.txt").read_text()
            names = {path.name for path in runs[0].iterdir()}
            registry_path, journal_path = runs[0] / run_registry.REGISTRY_FILE, runs[0] / run_registry.JOURNAL_FILE
            entries = run_registry.Registry.load(registry_path).entries() if registry_path.is_file() else []
            journal = run_registry.read_lines(journal_path) if journal_path.is_file() else []
        printed = "\n".join(line for line in out.getvalue().splitlines() if line.startswith(("PASS", "FAIL")))
        return Saved(code, record, text + "\n" + printed, printed, entries, journal, names)

    def assert_no_leak(self, saved: Saved, world: World) -> None:
        for case in self.test_cases:
            self.assertIsNone(whole(case).search(saved.text), "a case of a test patient is in the record, its log or its printed lines")
        for item in self.tracked:
            self.assertNotIn(item.sha256, saved.text, "a candidate's checksum is in the record")
        self.assertIsNone(HEX_RUN.search(saved.text), "a checksum is in the record")
        self.assertNotIn(SENTINEL, saved.text, "the output of a child command is in the record")
        self.assertNotIn(self.release["checksum_list"]["sha256"], saved.text, "the pinned checksum is in the record")

    def test_a_passing_run_passes_and_records_no_case_checksum_or_output(self) -> None:
        world = World()
        saved = self.saved(world)
        self.assertEqual(0, saved.code, saved.printed)
        self.assertEqual("pass", saved.record["outcome"])
        self.assertGreaterEqual(len(saved.record["observations"]), 8)
        self.assert_no_leak(saved, world)

    def test_the_planted_checksum_change_is_found_in_the_message_that_check_prints(self) -> None:
        observed = self.saved().observation("planted change of one candidate's checksum")
        self.assertTrue(observed["passed"], observed["observed"])

    def test_a_planted_check_that_also_names_a_pin_problem_does_not_pass(self) -> None:
        saved = self.saved(World(planted_names_the_pin=True))
        self.assertEqual(1, saved.code)
        self.assertFalse(saved.observation("planted change of one candidate's checksum")["passed"])

    def test_the_planted_checksum_observation_says_what_the_message_identifies(self) -> None:
        observed = self.saved().observation("planted change of one candidate's checksum")
        self.assertEqual(
            "check is refused and its whole reply is the one row notice_listing_checksum: a checksum that the publisher's list does not give, and no pin "
            "problem",
            observed["expected"],
        )
        self.assertEqual("its whole reply is the row of a checksum that the list does not give: True, check exit: 1", observed["observed"])

    def changed_text(self, case: int, **values: Any) -> str:
        return format_candidates([replace(item, **values) if item.case == case else item for item in self.tracked])

    def flipped(self, case: int) -> str:
        """The tracked file with the arterial flag of one row the other way."""
        return self.changed_text(case, arterial_waveform=not next(item.arterial_waveform for item in self.tracked if item.case == case))

    def test_a_rebuild_that_differs_only_in_the_web_flag_of_a_test_row_passes(self) -> None:
        for position, case in enumerate(self.test_cases):
            with self.subTest(position=position):
                text = self.flipped(case)
                world = World(builds=[text, text])
                saved = self.saved(world)
                observed = saved.observation("rebuild from the publisher's files")
                self.assertTrue(observed["passed"], observed["observed"])
                self.assertEqual(0, saved.code, saved.printed)
                self.assert_no_leak(saved, world)

    def test_control_another_difference_of_a_rebuild_still_fails_it(self) -> None:
        development = next(item.case for item in self.tracked if item.case not in self.test_cases)
        flipped = self.flipped(self.test_cases[0])
        cases = {
            "the flag of a development row": [self.flipped(development)] * 2,
            "another field of a test row": [self.changed_text(self.test_cases[0], slot="other")] * 2,
            "a row left out": [format_candidates(self.tracked[1:])] * 2,
            "no candidate file": ["not a candidate file\n"] * 2,
            "two builds that differ in a test row's flag": [flipped, CANDIDATES_FILE.read_text()],
        }
        for name, builds in cases.items():
            with self.subTest(name):
                saved = self.saved(World(builds=list(builds)))
                self.assertEqual(1, saved.code)
                self.assertFalse(saved.observation("rebuild from the publisher's files")["passed"])

    def test_the_run_holds_the_tracked_file_to_the_spark_job_s_checksum_gate(self) -> None:
        self.assertTrue(self.saved().observation("the Spark job's checksum gate")["passed"])
        with tempfile.TemporaryDirectory(prefix="fixed_sample_gate_") as folder:
            changed = Path(folder) / "candidates.tsv"
            changed.write_text(self.flipped(self.test_cases[0]))
            with mock.patch.object(self.module, "CANDIDATES_FILE", changed):
                saved = self.saved()
        self.assertEqual(1, saved.code)
        self.assertFalse(saved.observation("the Spark job's checksum gate")["passed"])
        self.assertTrue(saved.observation("rebuild from the publisher's files")["passed"])

    def test_a_test_candidate_missing_from_the_list_fails_the_run_and_the_record_names_no_case_and_no_count(self) -> None:
        for case in self.test_cases:
            with self.subTest(missing="a test candidate"):
                world = World(unlisted={case})
                saved = self.saved(world)
                self.assertEqual(1, saved.code)
                observed = saved.observation("candidates against the checksum list")
                self.assertFalse(observed["passed"])
                self.assertIsNone(re.search(r"[0-9]", observed["observed"]), "the observation holds a number: a case or a count that mixes the sets")
                self.assert_no_leak(saved, world)

    def test_a_test_candidate_of_another_size_fails_the_run_and_the_record_names_no_case_and_no_count(self) -> None:
        for case in self.test_cases:
            with self.subTest(resized="a test candidate"):
                world = World(resized={case})
                saved = self.saved(world)
                self.assertEqual(1, saved.code)
                self.assertFalse(saved.observation("candidates against the checksum list")["passed"])
                self.assertIsNone(re.search(r"[0-9]", saved.observation("candidates against the checksum list")["observed"]))
                self.assert_no_leak(saved, world)

    def flags_of(self, saved: Saved) -> dict[str, str]:
        """The flags of the observation of the candidates against the list, by phrase."""
        observed = saved.observation("candidates against the checksum list")["observed"]
        return {part.rsplit(": ", 1)[0]: part.rsplit(": ", 1)[1] for part in observed.split(", ")}

    def test_the_observation_holds_a_flag_for_the_checksums_and_one_for_the_sizes(self) -> None:
        checksums, sizes = "every candidate's key and checksum is in the list", "every size is the listed one"
        self.assertEqual({checksums: "False", sizes: "True"}, self.flags_of(self.saved(World(unlisted={self.test_cases[0]}))))
        self.assertEqual({checksums: "True", sizes: "False"}, self.flags_of(self.saved(World(resized={self.test_cases[0]}))))
        self.assertEqual({checksums: "True", sizes: "True"}, self.flags_of(self.saved(World())))

    def test_a_failed_child_command_leaves_no_output_in_the_record_and_its_log(self) -> None:
        world = World(check_exit=1)
        saved = self.saved(world)
        self.assertEqual(1, saved.code)
        self.assertFalse(saved.observation("check of the tracked files")["passed"])
        self.assertIn("check exit: 1", saved.observation("check of the tracked files")["observed"])
        self.assert_no_leak(saved, world)

    def test_no_expectation_names_a_case_a_checksum_or_a_number_of_candidates(self) -> None:
        saved = self.saved(World())
        for item in saved.record["observations"]:
            for candidate in self.tracked:
                self.assertIsNone(whole(candidate.case).search(item["expected"]), "an expectation names a case")
            self.assertIsNone(HEX_RUN.search(item["expected"]), "an expectation holds a checksum")
            self.assertIsNone(whole(len(self.tracked)).search(item["expected"]), "an expectation holds the number of candidates")

    def test_a_step_that_raises_blocks_the_run_with_the_one_fixed_reason(self) -> None:
        for error in (ValueError(f"case {PLANTED_ERROR_CASE}"), KeyError(PLANTED_ERROR_CASE), OSError(f"cannot read {PLANTED_ERROR_CASE}")):
            with self.subTest(error=type(error).__name__):
                world = World(raises=error)
                saved = self.saved(world)
                self.assertEqual(1, saved.code)
                self.assertEqual(f"blocked: {run_minimal.BLOCKED_STEP}", saved.record["outcome"])
                self.assertNotIn(PLANTED_ERROR_CASE, saved.text)

    def test_a_child_command_that_times_out_or_fails_with_output_blocks_the_run_and_keeps_nothing_of_the_error(self) -> None:
        for label, world in (
            ("a download that times out", World(raises=TimeoutExpired("aws", 600))),
            ("a download that fails with output", World(raises=CalledProcessError(2, ["aws", PLANTED_ERROR_CASE], SENTINEL, SENTINEL))),
            ("a candidate command that times out", World(command_raises=TimeoutExpired("python", 600))),
            ("a candidate command that fails with output", World(command_raises=CalledProcessError(2, ["python", PLANTED_ERROR_CASE], SENTINEL, SENTINEL))),
        ):
            with self.subTest(label):
                saved = self.saved(world)
                self.assertEqual(1, saved.code)
                self.assertEqual(f"blocked: {run_minimal.BLOCKED_STEP}", saved.record["outcome"])
                self.assertNotIn(PLANTED_ERROR_CASE, saved.text)
                self.assertNotIn(SENTINEL, saved.text)

    def test_the_temporary_folder_is_registered_with_the_run_token_removed_and_read_back(self) -> None:
        saved = self.saved(World())
        # The temporary folder and the staging folder that its removal moved it into.
        folder, staging = [entry for entry in saved.entries if entry.kind == "folder"]
        self.assertEqual(2, len(saved.entries))
        self.assertIn(folder.label.removeprefix(f"{run_registry.RUN_LABEL}="), folder.name)
        self.assertEqual(Path(folder.name).parent / f"{run_registry.STAGING}{folder.label.removeprefix(f'{run_registry.RUN_LABEL}=')}", Path(staging.name))
        self.assertEqual([False, False], [Path(entry.name).exists() for entry in (folder, staging)])
        self.assertEqual(run_minimal.CLEAN, saved.record["cleanup"])
        self.assertEqual({"record.json", "retention.json", "log.txt", "fixed_sample.py.txt", "registry.jsonl", "journal.jsonl"}, saved.names)
        self.assertEqual(
            [run_minimal.REMOVAL_STEPS["folder"], run_minimal.READ_BACK], [line["step"] for line in saved.journal], "each teardown step is in the journal"
        )

    def test_a_temporary_folder_that_cannot_be_removed_is_not_called_clean_and_fails_the_run(self) -> None:
        remove = shutil.rmtree
        left: list[str] = []

        def refused(path: Any, *args: Any, **kwargs: Any) -> None:
            if "fixed_sample_run_" in str(path):
                left.append(str(path))
                return
            remove(path, *args, **kwargs)

        with mock.patch.object(shutil, "rmtree", refused):
            saved = self.saved(World())
        for path in left:
            self.addCleanup(remove, path, True)
        self.assertEqual(1, len(left))
        self.assertEqual(1, saved.code)
        self.assertEqual((run_minimal.LEFT, "fail"), (saved.record["cleanup"], saved.record["outcome"]))

    def test_the_runner_keeps_the_minimal_form_in_its_source(self) -> None:
        self.assertEqual([], run_minimal.source_problems(Path(str(self.module.__file__)).read_text()))


if __name__ == "__main__":
    unittest.main()

"""One row for each key of a pin: the shared pin reader ``one_row_per_key`` and the shared helpers that read pins through it (card "Other runners: first or
last pin row wins").

Failure modes covered here:
- A pin names one key in two rows and a reader keyed by that key keeps the last row (a dict comprehension) or the first (``next``), so a row that nobody
  reviewed decides the run.
- The refusal of a second row names a value of the pin (a case, a patient, a checksum) instead of its role and the row's place.
- The refusal has no row of the closed result table, so the output boundary ends it with the row of its class and the reason is lost.
- ``plan_case_problems`` judges a replay plan by whichever of two rows of one case came last.
- ``development_roster`` binds a case file to whichever of two rows of one case, patient and checksum came last, so its size is the second row's.
- ``run_data.pinned_clinical`` reads the release pin's tables by a filter of its own, so a key twice elsewhere in the pin passes (round 3, Sol).

Every value is synthetic: case numbers above 9,000,000 and patients that the frozen split rule puts in development.
"""

from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from unittest import mock

from scripts import held_output, results
from scripts.ingestion.notice import Code, Subject
from scripts.sample import candidates
from scripts.sample.candidates import Candidate, VerifiedTracks
from scripts.sample.publisher import CLINICAL_KEY
from scripts.sample.split import is_development
from tests.fast import run_data

DEVELOPMENT_PATIENTS = [patient for patient in range(9_100_000, 9_100_400) if is_development(patient)][:3]
SHA_A, SHA_B = "a" * 64, "b" * 64


def row(case: int, patient: int, sha256: str, *, size: int = 100, arterial: bool = False) -> Candidate:
    return Candidate(case, patient, candidates.case_key(case), size, sha256, arterial, "short_development")


def pin_code(error: BaseException) -> str | None:
    """The code name of the first notice of a closed error, or None for any other error."""
    notices = getattr(error, "notices", ())
    return notices[0].code.name if notices else None


class SharedReader(unittest.TestCase):
    def test_rows_with_distinct_keys_are_given_by_their_key_in_order(self) -> None:
        from scripts.ingestion.closed import one_row_per_key

        rows = [("x", 1), ("y", 2), ("z", 3)]
        found = one_row_per_key(rows, lambda item: item[0], Subject.CANDIDATE_FILE)
        self.assertEqual({"x": ("x", 1), "y": ("y", 2), "z": ("z", 3)}, found)
        self.assertEqual(["x", "y", "z"], list(found))

    def test_a_second_row_for_a_key_is_refused_so_neither_the_first_nor_the_last_wins(self) -> None:
        from scripts.ingestion.closed import PinRowError, one_row_per_key

        for rows in ([("x", 1), ("x", 2)], [("x", 1), ("y", 2), ("x", 1)]):
            with self.subTest(rows=rows):
                with self.assertRaises(PinRowError) as caught:
                    one_row_per_key(rows, lambda item: item[0], Subject.VERIFIED_FILE)
                self.assertEqual("PIN_KEY_TWICE", pin_code(caught.exception))
                self.assertIsInstance(caught.exception, ValueError)

    def test_the_refusal_names_the_pin_by_its_role_and_the_row_by_its_place_only(self) -> None:
        from scripts.ingestion.closed import PinRowError, one_row_per_key

        marker = "synthetic_marker_80431"
        with self.assertRaises(PinRowError) as caught:
            one_row_per_key([(marker, SHA_A), (marker, SHA_B)], lambda item: item[0], Subject.CANDIDATE_FILE)
        text = str(caught.exception)
        self.assertIn(Subject.CANDIDATE_FILE.value, text)
        for value in (marker, SHA_A, SHA_B):
            self.assertNotIn(value, text)

    def test_the_refusal_ends_a_command_with_its_own_row_of_the_result_table(self) -> None:
        from scripts.ingestion.closed import PinRowError, one_row_per_key

        with self.assertRaises(PinRowError) as caught:
            one_row_per_key([1, 1], lambda item: item, Subject.CANDIDATE_FILE)
        self.assertEqual("notice_pin_key_twice", held_output.describe(caught.exception))
        self.assertEqual(1, results.TABLE["notice_pin_key_twice"].status)
        self.assertIn("PIN_KEY_TWICE", Code.__members__)


class PlanCases(unittest.TestCase):
    def setUp(self) -> None:
        self.first, self.second = DEVELOPMENT_PATIENTS[:2]
        self.rows = [row(9_000_001, self.first, SHA_A, arterial=True), row(9_000_002, self.second, SHA_B)]
        self.verified = [VerifiedTracks(9_000_001, SHA_A, True), VerifiedTracks(9_000_002, SHA_B, False)]

    def test_control_a_plan_of_one_row_for_each_case_stands(self) -> None:
        self.assertEqual([], candidates.plan_case_problems((9_000_001, 9_000_002), self.rows, verified=self.verified))

    def test_a_second_row_of_a_plan_case_is_refused_whichever_row_comes_last(self) -> None:
        # The second row disagrees with the verified file; the first agrees. A last-row reader refuses the plan for the flag, a first-row reader passes it.
        for rows in (
            [*self.rows, replace(self.rows[0], arterial_waveform=False)],
            [replace(self.rows[0], arterial_waveform=False), *self.rows],
        ):
            with self.subTest(order=[item.arterial_waveform for item in rows]):
                with self.assertRaises(ValueError) as caught:
                    candidates.plan_case_problems((9_000_001, 9_000_002), rows, verified=self.verified)
                self.assertEqual("PIN_KEY_TWICE", pin_code(caught.exception))

    def test_a_second_row_of_a_case_outside_the_plan_is_refused_too(self) -> None:
        rows = [*self.rows, row(9_000_003, self.first, SHA_A), row(9_000_003, self.first, SHA_B)]
        with self.assertRaises(ValueError) as caught:
            candidates.plan_case_problems((9_000_001, 9_000_002), rows, verified=self.verified)
        self.assertEqual("PIN_KEY_TWICE", pin_code(caught.exception))


class DevelopmentRoster(unittest.TestCase):
    """A synthetic tracked candidate file with its pin in the place of the tracked ones."""

    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="pin_rows_")
        self.addCleanup(folder.cleanup)
        self.file = Path(folder.name).resolve() / "candidates.tsv"
        patched = mock.patch.object(candidates, "CANDIDATES_FILE", self.file)
        patched.start()
        self.addCleanup(patched.stop)

    def roster_of(self, rows: list[Candidate]) -> dict[tuple[int, int, str], int]:
        self.file.write_text(candidates.format_candidates(rows))
        with mock.patch.object(candidates, "FIXED_SAMPLE_SHA256", hashlib.sha256(self.file.read_bytes()).hexdigest()):
            return candidates.development_roster()

    def test_control_one_row_for_each_case_gives_each_size(self) -> None:
        patient = DEVELOPMENT_PATIENTS[0]
        self.assertEqual({(9_000_011, patient, SHA_A): 100}, self.roster_of([row(9_000_011, patient, SHA_A)]))

    def test_two_rows_of_one_case_are_refused_and_no_size_is_taken_from_either(self) -> None:
        patient = DEVELOPMENT_PATIENTS[0]
        for second in (row(9_000_011, patient, SHA_A, size=200), row(9_000_011, DEVELOPMENT_PATIENTS[1], SHA_B)):
            with self.subTest(same_checksum=second.sha256 == SHA_A):
                with self.assertRaises(ValueError) as caught:
                    self.roster_of([row(9_000_011, patient, SHA_A), second])
                self.assertEqual("PIN_KEY_TWICE", pin_code(caught.exception))


class ClinicalPin(unittest.TestCase):
    """Round 3 (Sol, Dec 16, card scope): ``run_data.pinned_clinical`` read the release pin's tables by a filter of its own, not the shared reader."""

    def pinned(self, tables: Sequence[object]) -> tuple[int, str]:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="clinical_pin_")))
        release = folder / "release.json"
        release.write_text(json.dumps({"tables": tables}))
        with mock.patch.object(run_data, "RELEASE_FILE", release):
            return run_data.pinned_clinical()

    def entry(self, key: str, sha256: str = SHA_A, size: int = 100) -> dict[str, object]:
        return {"key": key, "size_bytes": size, "sha256": sha256}

    def test_control_one_row_for_each_key_gives_the_clinical_pin(self) -> None:
        self.assertEqual((100, SHA_A), self.pinned([self.entry(CLINICAL_KEY), self.entry("synthetic/other.csv", SHA_B)]))

    def test_a_second_row_of_any_key_refuses_the_pin_so_neither_row_wins(self) -> None:
        for label, tables in (
            ("the clinical key twice", [self.entry(CLINICAL_KEY), self.entry(CLINICAL_KEY, SHA_B, 200)]),
            ("another key twice", [self.entry(CLINICAL_KEY), self.entry("synthetic/other.csv"), self.entry("synthetic/other.csv", SHA_B)]),
            ("a row that is not an object", [self.entry(CLINICAL_KEY), "synthetic/other.csv"]),
        ):
            with self.subTest(label):
                with self.assertRaises(run_data.DataRefused) as raised:
                    self.pinned(tables)
                self.assertEqual(run_data.CLINICAL_UNVERIFIED, str(raised.exception))


if __name__ == "__main__":
    unittest.main()

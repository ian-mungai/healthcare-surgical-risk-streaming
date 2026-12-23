"""The control of the streaming runners compares rows on both sides of each rule that its coverage check names.

The parity proof of the project standard uses a duplicate source reading and an invalid-second boundary. A comparison whose windows hold only invalid arterial
seconds agrees on nothing but their absence: it passed while no arterial second of a real recording was valid. So inside the compared windows there must be a
valid arterial second and an invalid one, and a reading that repeats a time of its track and one that does not.

Failure modes covered here:

- The check passes when every compared arterial second is invalid, or when none is.
- The check passes when no compared reading repeats a time, or when every one does.
- A second or a reading that no compared window holds counts as covered.
- A repeated reading or a second is counted once for each window that holds it.

Synthetic recordings only, judged by the probe's own code (``tests/e2e/stream_stack/batch_oracle.py``). The runners are untracked, so the tests run only
where they are on disk.
"""

from __future__ import annotations

import unittest
from array import array
from collections.abc import Collection, Sequence
from pathlib import Path
from types import ModuleType
from typing import Any

from features.sampling import ANONYMISED_START
from replay.events.recording import CaseRecording, CaseTimes, NumericTrack, WaveformRecord, WaveformTrack
from tests.fast.runner_import import import_runner, present, safe_execute

ORACLE = Path(__file__).resolve().parents[1] / "e2e" / "stream_stack" / "batch_oracle.py"
SECOND = 1_000_000
CUTOFF_S = 1_000
# The newest 900 complete seconds at the cutoff are the seconds 100 to 999, and a reading at a time after 100 s and at most 1,000 s is inside.
INSIDE_S, OUTSIDE_S = 500, 50
HEART_RATE = "Solar8000/HR"
GOOD, BAD = (80.0, 100.0, 80.0, 100.0), (250.0, 250.0, 250.0, 250.0)
REQUIRED = ("valid_arterial_seconds_compared", "invalid_arterial_seconds_compared", "duplicate_readings_compared", "single_readings_compared")


def recording(valid: Collection[int] = (), invalid: Collection[int] = (), readings: Sequence[int] = ()) -> CaseRecording:
    """A case with a 4 Hz arterial packet for each named second, good or out of range, each starting 100 microseconds after its second, and one heart rate
    reading at each of the named times in seconds. A time named twice is a repeated reading."""
    packets = sorted([(second, GOOD) for second in valid] + [(second, BAD) for second in invalid])
    records = tuple(WaveformRecord(ANONYMISED_START + second + 0.0001, array("d", samples)) for second, samples in packets)
    waves = (WaveformTrack("SNUADC/ART", "mmHg", 4.0, 1.0, 0.0, 1, records),) if records else ()
    heart = (NumericTrack(HEART_RATE, "/min", tuple((time * SECOND, 60.0) for time in sorted(readings))),)
    return CaseRecording(CaseTimes(101, 30 * SECOND, 1_100 * SECOND, 1_200 * SECOND), numeric=heart, waveforms=waves)


@unittest.skipUnless(ORACLE.is_file() and present("stream_features"), "the temporary streaming runners are not in this checkout")
class Coverage(unittest.TestCase):
    def setUp(self) -> None:
        self.oracle: ModuleType = safe_execute(ORACLE, "batch_oracle_under_test")
        self.runner: ModuleType = import_runner("stream_features")

    def covered(self, made: CaseRecording, cutoffs: Sequence[int] = (CUTOFF_S * SECOND,)) -> dict[str, Any]:
        found: dict[str, Any] = self.oracle.coverage(made, list(cutoffs))
        return found

    def passes(self, made: CaseRecording) -> bool:
        return bool(self.runner.coverage_ok(self.covered(made), rows_match=True))

    def both(self, **changes: Any) -> CaseRecording:
        sides: dict[str, Any] = {"valid": (INSIDE_S,), "invalid": (INSIDE_S + 1,), "readings": (INSIDE_S, INSIDE_S, INSIDE_S + 10)}
        return recording(**{**sides, **changes})

    def test_control_both_sides_of_both_rules_inside_a_compared_window_pass(self) -> None:
        self.assertEqual([1, 1, 1, 1], [self.covered(self.both())[name] for name in REQUIRED])
        self.assertTrue(self.passes(self.both()))

    def test_each_missing_side_fails_the_check(self) -> None:
        cases = {
            "every compared arterial second is invalid": self.both(valid=()),
            "no compared arterial second is invalid": self.both(invalid=()),
            "no compared reading repeats a time": self.both(readings=(INSIDE_S, INSIDE_S + 10)),
            "every compared reading repeats a time": self.both(readings=(INSIDE_S, INSIDE_S)),
        }
        for label, made in cases.items():
            with self.subTest(label):
                self.assertFalse(self.passes(made))

    def test_a_side_that_only_a_time_outside_every_window_holds_does_not_count(self) -> None:
        cases = {
            "valid": self.both(valid=(OUTSIDE_S,)),
            "invalid": self.both(invalid=(OUTSIDE_S,)),
            "repeated": self.both(readings=(OUTSIDE_S, OUTSIDE_S, INSIDE_S + 10)),
            "single": self.both(readings=(INSIDE_S, INSIDE_S, OUTSIDE_S)),
        }
        for label, made in cases.items():
            with self.subTest(label):
                self.assertFalse(self.passes(made))

    def test_a_second_or_a_reading_that_two_windows_hold_counts_once(self) -> None:
        found = self.covered(self.both(), (CUTOFF_S * SECOND, (CUTOFF_S + 60) * SECOND))
        self.assertEqual([1, 1, 1, 1], [found[name] for name in REQUIRED])

    def test_the_runner_sums_and_requires_every_side(self) -> None:
        self.assertTrue(set(REQUIRED) <= set(self.runner.COVERAGE_NAMES))
        full = {name: 1 for name in self.runner.COVERAGE_NAMES}
        self.assertTrue(self.runner.coverage_ok(full, rows_match=True))
        self.assertFalse(self.runner.coverage_ok(full, rows_match=False))
        for name in REQUIRED:
            with self.subTest(name):
                self.assertFalse(self.runner.coverage_ok({**full, name: 0}, rows_match=True))


if __name__ == "__main__":
    unittest.main()

"""A waveform second is complete when it holds one sample for each hertz and its first sample lies less than one sample period after the second boundary.

A recording's packet clock does not start on a whole second, so the first sample of a second is almost never at offset 0. Analysis row 4 of the project
standard makes a second invalid when it is missing, out of range, flat or jumps, and asks for no sample at offset 0.

Synthetic input only. A 500 Hz track of float samples holds a plausible pulse (60 to 120 mmHg at 1.2 Hz), cut into seconds by the product's own function
(``features.sampling.packet_pieces``, which Bronze and the replay call) and judged by the streaming job's own function (``spark.streaming.signals``). The
two cases differ only in the packet's start: exactly on a second, or 446 microseconds after it (under one sample period of 2,000 microseconds).

Failure modes covered here:

- A complete second whose first sample lies inside the first sample period is judged ``incomplete``, so no arterial second of a real recording is valid.
- A second whose first sample lies a whole sample period or more after the boundary, or before it (Silver passes -1 for a null offset), passes as complete.
- A rate whose period is not a whole number of microseconds is compared as a rounded period, so an offset past the period passes or one inside it fails.
- The extent of a complete second that starts after offset 0 is empty, so the flat rule never finds 20 complete seconds.
- The feature window refuses a second that the signal rule calls valid, so every row of a real recording becomes a feature error, or accepts one a
  period late, whose last sample could lie after the cutoff.
"""

from __future__ import annotations

import math
import unittest

from features.eligibility import warning_eligibility
from features.model import FeatureInputError, WaveformSecond, WaveformWindow, WindowInput
from features.row import build_row
from features.sampling import ANONYMISED_START, packet_pieces
from features.signal_validity import EMPTY_EXTENT, INCOMPLETE, Extent, Verdict, second_extent, waveform_verdict
from spark.streaming.signals import ArtSecond, art_second, physical_samples

RATE = 500
SECONDS = 60


def judged(start_offset_seconds: float) -> dict[str, int]:
    """The causes of the whole seconds (exactly one sample for each hertz) of the synthetic track."""
    samples = [90.0 + 30.0 * math.sin(2 * math.pi * 1.2 * index / RATE) for index in range(RATE * SECONDS)]
    held: dict[int, ArtSecond] = {}
    causes: dict[str, int] = {}
    for piece in packet_pieces(ANONYMISED_START + start_offset_seconds, len(samples), float(RATE), ANONYMISED_START):
        second = physical_samples(samples[piece.first : piece.end], 1, 1.0, 0.0)
        held[piece.second] = art_second(piece.second, second, float(RATE), piece.offset_us, held)
        if len(second) == RATE:
            cause = held[piece.second].cause or "valid"
            causes[cause] = causes.get(cause, 0) + 1
    return causes


class ArterialPacketOffset(unittest.TestCase):
    def test_control_a_track_that_starts_on_the_second_has_valid_seconds(self) -> None:
        self.assertEqual({"valid": SECONDS}, judged(0.0))

    def test_a_track_that_starts_within_one_sample_period_of_the_second_has_valid_seconds(self) -> None:
        causes = judged(0.000446)
        self.assertEqual(["valid"], sorted(causes), causes)


def pulse(count: int) -> tuple[float, ...]:
    """``count`` samples that alternate between 80 and 100 mmHg: complete, in range, not flat and with no jump."""
    return tuple(80.0 if index % 2 == 0 else 100.0 for index in range(count))


class OnePeriod(unittest.TestCase):
    """The boundary, for a period of a whole number of microseconds (4 Hz: 250,000) and for one that is not (128 Hz: 7,812.5)."""

    CASES = ((4, (0, 1, 7, 249_999), (250_000, 250_001, 999_999, -1)), (128, (0, 7_812), (7_813, -1)), (500, (0, 446, 1_999), (2_000, -1)))

    def test_an_offset_below_one_sample_period_is_complete_and_any_other_is_incomplete(self) -> None:
        for rate, inside, outside in self.CASES:
            for offset in inside:
                with self.subTest(rate=rate, offset=offset):
                    self.assertTrue(waveform_verdict("SNUADC/ART", pulse(rate), rate, offset, None).valid)
                    self.assertEqual(Extent(1, 80.0, 100.0), second_extent(pulse(rate), rate, offset))
            for offset in outside:
                with self.subTest(rate=rate, offset=offset):
                    self.assertEqual(Verdict(False, INCOMPLETE), waveform_verdict("SNUADC/ART", pulse(rate), rate, offset, None))
                    self.assertEqual(EMPTY_EXTENT, second_extent(pulse(rate), rate, offset))

    def test_an_offset_inside_the_period_does_not_excuse_a_wrong_count(self) -> None:
        for count in (3, 5):
            with self.subTest(count=count):
                self.assertEqual(Verdict(False, INCOMPLETE), waveform_verdict("SNUADC/ART", pulse(count), 4, 7, None))


class FeatureWindow(unittest.TestCase):
    CUTOFF_US = 1_000_000_000

    def window(self, offset_us: int) -> WaveformWindow:
        newest = self.CUTOFF_US // 1_000_000 - 1
        return WaveformWindow(4.0, tuple(WaveformSecond(second, pulse(4), True, offset_us) for second in range(newest - 19, newest + 1)))

    def test_a_row_and_its_eligibility_use_valid_seconds_that_start_inside_the_first_period(self) -> None:
        on_boundary = build_row(WindowInput(self.CUTOFF_US, {}, {"SNUADC/ART": self.window(0)}, {}))
        late = build_row(WindowInput(self.CUTOFF_US, {}, {"SNUADC/ART": self.window(249_999)}, {}))
        self.assertEqual(20, late.values["snuadc_art__valid_seconds"])
        self.assertEqual((on_boundary.values, on_boundary.latest_reading_us), (late.values, late.latest_reading_us))
        self.assertLess(late.latest_reading_us or 0, self.CUTOFF_US)
        self.assertNotIn("waveform_invalid_second", warning_eligibility(self.CUTOFF_US, (), self.window(249_999)).reasons)

    def test_a_valid_second_that_starts_a_period_or_more_late_or_early_is_refused(self) -> None:
        for offset in (250_000, -1):
            with self.subTest(offset=offset), self.assertRaisesRegex(FeatureInputError, "whole second"):
                build_row(WindowInput(self.CUTOFF_US, {}, {"SNUADC/ART": self.window(offset)}, {}))


if __name__ == "__main__":
    unittest.main()

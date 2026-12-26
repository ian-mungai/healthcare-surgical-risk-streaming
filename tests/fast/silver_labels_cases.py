"""The synthetic hand cases of the Silver labels run (``tests/e2e/silver_labels.py``): each case with the labels that a person worked out from the plan's rules,
the measure of ``icu_days`` made by hand, the numbers of the synthetic cases and patients and the numbers that a plant appends. They are kept out of the runner,
so that neither its record nor the copy of its script that the record folder holds names a case or says how many cases a set holds. No row of a published file
is here.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from scripts.sample.split import patient_part

DAY, HOUR = 86_400, 3_600
ANESTART = 1_000_000
OPSTART = ANESTART + 600
OPEND = ANESTART + 6 * HOUR


@dataclass(frozen=True)
class HandCase:
    """One synthetic case, with the labels that a person worked out from the plan's rules. ``kidney`` is the label, the reason, the absolute rise and the
    relative
    rise; ``spot`` is a few columns of the stored row that the rule must give."""

    name: str
    icu_days: float | None
    labs: tuple[tuple[int, float], ...]
    kidney: tuple[str, str, bool | None, bool | None]
    icu: tuple[str, str]
    spot: dict[str, Any] = field(default_factory=dict)
    preop_cr: float | None = None


def pre(seconds: int) -> int:
    return ANESTART - seconds


def post(seconds: int) -> int:
    return OPEND + seconds


ELIGIBLE = "eligible"
DEVELOPMENT_CASES = (
    HandCase(
        "positive by the absolute rule",
        0,
        ((pre(HOUR), 1.0), (post(10 * HOUR), 1.3)),
        ("positive", ELIGIBLE, True, False),
        ("negative", "recorded"),
        {"baseline_value": 1.0, "earlier_value": 1.0, "later_value": 1.3, "later_time_s": post(10 * HOUR)},
    ),
    HandCase(
        "positive by the relative rule",
        3,
        ((pre(20 * DAY), 1.0), (post(5 * DAY), 1.5)),
        ("positive", ELIGIBLE, False, True),
        ("positive", "recorded"),
        {"relative_value": 1.5, "relative_time_s": post(5 * DAY)},
    ),
    HandCase(
        "follow-up on day one only",
        None,
        ((pre(HOUR), 1.0), (post(DAY), 1.1)),
        ("negative", ELIGIBLE, False, False),
        ("unknown", "missing"),
        {"earlier_value": 1.0, "later_value": 1.1, "absolute_rise": False},
    ),
    HandCase("follow-up on day five only", -1, ((pre(HOUR), 1.0), (post(5 * DAY), 1.1)), ("negative", ELIGIBLE, False, False), ("unknown", "invalid")),
    HandCase(
        "an undated baseline only",
        1,
        ((post(HOUR), 5.0),),
        ("unknown", "no_baseline", None, None),
        ("positive", "recorded"),
        {"baseline_value": None, "early_results": 1},
        preop_cr=1.0,
    ),
    HandCase(
        "an observed negative",
        0,
        ((pre(2 * DAY), 1.0), (post(DAY), 1.0), (post(4 * DAY), 1.2)),
        ("negative", ELIGIBLE, False, False),
        ("negative", "recorded"),
        {"early_results": 1, "late_results": 1},
    ),
    HandCase(
        "a rise outside its follow-up window", 2, ((pre(HOUR), 1.0), (post(3 * DAY), 1.45)), ("negative", ELIGIBLE, False, False), ("positive", "recorded")
    ),
    HandCase("no follow-up result", 7, ((pre(HOUR), 1.0),), ("unknown", "no_followup_result", None, None), ("positive", "recorded")),
    HandCase("a baseline older than 30 days", 0, ((pre(31 * DAY), 1.0), (post(HOUR), 1.0)), ("unknown", "no_baseline", None, None), ("negative", "recorded")),
    HandCase(
        "a rise that a float cannot decide",
        None,
        ((pre(HOUR), 0.9), (post(HOUR), 1.2)),
        ("positive", ELIGIBLE, True, False),
        ("unknown", "missing"),
        {"earlier_value": 0.9, "later_value": 1.2},
    ),
    HandCase("no laboratory result at all", 1, (), ("unknown", "no_baseline_and_no_followup_result", None, None), ("positive", "recorded")),
    HandCase(
        "a result after day 7 that changes nothing",
        0,
        ((pre(2 * DAY), 1.0), (post(DAY), 1.0), (post(4 * DAY), 1.2), (post(8 * DAY), 9.9)),
        ("negative", ELIGIBLE, False, False),
        ("negative", "recorded"),
        {"latest_time_s": post(4 * DAY), "late_results": 1},
    ),
    HandCase(
        "half a day of intensive care",
        0.5,
        ((pre(HOUR), 1.0), (post(HOUR), 1.1), (post(3 * DAY), 1.2)),
        ("negative", ELIGIBLE, False, False),
        ("positive", "recorded"),
        {"early_highest_value": 1.1, "followup_highest_value": 1.2, "followup_highest_time_s": post(3 * DAY)},
    ),
)
HELD_OUT_CASES = (
    HandCase("held 1", 0, ((pre(HOUR), 1.0), (post(10 * HOUR), 1.3)), ("positive", ELIGIBLE, True, False), ("negative", "recorded")),
    HandCase("held 2", 4, ((pre(HOUR), 1.0),), ("unknown", "no_followup_result", None, None), ("positive", "recorded")),
    HandCase("held 3", None, ((pre(2 * DAY), 1.0), (post(DAY), 1.0)), ("negative", ELIGIBLE, False, False), ("unknown", "missing")),
    HandCase("held 4", 2, ((pre(20 * DAY), 1.0), (post(5 * DAY), 2.0)), ("positive", ELIGIBLE, False, True), ("positive", "recorded")),
    HandCase("held 5", -3, (), ("unknown", "no_baseline_and_no_followup_result", None, None), ("unknown", "invalid")),
)
# The measure of the development values, made by hand: [0, 3, None, -1, 1, 0, 2, 7, 0, None, 1, 0, 0.5] gives ten recorded values 0 0 0 0 0.5 1 1 2 3 7, whose
# nearest ranks (ceil(percent * 10 / 100)) are 1, 1, 3, 5, 8, 9 and 10.
HAND_MEASURE = {
    "cases": 13.0,
    "missing": 2.0,
    "invalid": 1.0,
    "recorded": 10.0,
    "zero": 4.0,
    "above_zero": 6.0,
    "fractional": 1.0,
    "min": 0.0,
    "p5": 0.0,
    "p10": 0.0,
    "p25": 0.0,
    "p50": 0.5,
    "p75": 2.0,
    "p90": 3.0,
    "p95": 7.0,
    "max": 7.0,
}
DEVELOPMENT_BASE, HELD_OUT_BASE = 7_000_000, 7_100_000


def patients(count_development: int, count_held_out: int) -> tuple[list[int], list[int]]:
    """The first patient numbers, from 1000, that the one split rule puts in a development set and in the test set."""
    development: list[int] = []
    held_out: list[int] = []
    number = 1000
    while len(development) < count_development or len(held_out) < count_held_out:
        bucket = development if patient_part(number) != "test" else held_out
        wanted = count_development if bucket is development else count_held_out
        if len(bucket) < wanted:
            bucket.append(number)
        number += 1
    return development, held_out


def case_rows() -> list[dict[str, Any]]:
    """The rows of the synthetic ``silver.cases``: case number, patient, times, ``icu_days``, ``preop_cr`` and the laboratory results."""
    development, held_out = patients(len(DEVELOPMENT_CASES), len(HELD_OUT_CASES))
    rows = []
    for index, (case, patient) in enumerate([*zip(DEVELOPMENT_CASES, development, strict=True), *zip(HELD_OUT_CASES, held_out, strict=True)]):
        base = DEVELOPMENT_BASE if index < len(DEVELOPMENT_CASES) else HELD_OUT_BASE - len(DEVELOPMENT_CASES)
        rows.append(
            {
                "caseid": base + index + 1,
                "subjectid": str(patient),
                "anestart": ANESTART,
                "opstart": OPSTART,
                "opend": OPEND,
                "icu_days": case.icu_days,
                "preop_cr": case.preop_cr,
                "labs": [list(item) for item in case.labs],
            }
        )
    return rows


def development_ids() -> list[int]:
    return [row["caseid"] for row in case_rows()[: len(DEVELOPMENT_CASES)]]


def held_out_ids() -> list[int]:
    return [row["caseid"] for row in case_rows()[len(DEVELOPMENT_CASES) :]]


# The synthetic numbers that the plant of a case with no split row appends.
NEW_CASE, NEW_SUBJECT = 9_999_999, "99999999"

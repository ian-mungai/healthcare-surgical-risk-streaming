"""The Silver runners' own copy of the signal rule and the planted seconds of ``tests/e2e/silver_signals.py`` agree with the product on a second's start.

The two runners (``silver_signals``, ``silver_hypotension``) judge every Bronze second with code of their own inside the program that they send to Spark, and
``silver_signals`` plants arterial seconds with hand-derived verdicts. Both need a Spark stack to run, so this test reads their rule out of that program and
judges the planted seconds with the product's functions.

Failure modes covered here:

- A runner's own rule still asks for a first sample at offset 0 (or accepts any offset), so its comparison with Silver fails on real recordings or passes a
  second that starts a whole period late.
- A planted second keeps a verdict of the old rule, so the Spark run fails on the plant.
- The plant has no second on one side of the boundary, so the Spark run proves nothing about it.

The runners are untracked, so the tests run only where they are on disk. Nothing starts.
"""

from __future__ import annotations

import ast
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any

from features.signal_validity import ARTERIAL_WAVEFORM, FLAT_WINDOW_SECONDS, INCOMPLETE, combine_extents, second_extent, waveform_verdict
from tests.fast.runner_import import import_runner, present, safe_execute

RULE_NAMES = ("present", "whole", "starts_on_time", "complete", "oracle_cause")
# (rate, offset in microseconds, whether four samples at 4 hertz, or 128 at 128 hertz, are a complete second)
STARTS = ((4, 0, True), (4, 7, True), (4, 249_999, True), (4, 250_000, False), (4, -1, False), (128, 7_812, True), (128, 7_813, False))


def stand_in_rule(module: ModuleType) -> dict[str, Any]:
    """The rule functions of the program that the runner sends to Spark, built from its source."""
    tree = ast.parse(module.STAND_IN)
    chosen: list[ast.stmt] = [
        node
        for node in tree.body
        if (isinstance(node, ast.FunctionDef) and node.name in RULE_NAMES)
        or (isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == "INFINITY" for target in node.targets))
    ]
    source = "from fractions import Fraction\n\n" + ast.unparse(ast.Module(body=chosen, type_ignores=[])) + "\n"
    with tempfile.TemporaryDirectory(prefix="stand_in_rule_") as folder:
        path = Path(folder) / f"{module.__name__.rpartition('.')[2]}_rule.py"
        path.write_text(source)
        return vars(safe_execute(path, path.stem))


def pulse(count: int) -> list[float]:
    return [80.0 if index % 2 == 0 else 100.0 for index in range(count)]


@unittest.skipUnless(present("silver_signals") and present("silver_hypotension"), "the temporary Silver runners are not in this checkout")
class RunnerRule(unittest.TestCase):
    def test_each_runners_own_rule_calls_a_second_complete_exactly_where_the_product_does(self) -> None:
        calls: dict[str, Callable[[list[float], int, int], str | None]] = {}
        signals = stand_in_rule(import_runner("silver_signals"))
        hypotension = stand_in_rule(import_runner("silver_hypotension"))
        calls["silver_signals"] = lambda samples, rate, offset: signals["oracle_cause"](ARTERIAL_WAVEFORM, samples, rate, offset, None, None)
        calls["silver_hypotension"] = lambda samples, rate, offset: hypotension["oracle_cause"](samples, rate, offset, None, None)
        for rate, offset, complete in STARTS:
            product = waveform_verdict(ARTERIAL_WAVEFORM, pulse(rate), rate, offset, None).cause
            self.assertEqual(complete, product != INCOMPLETE, (rate, offset))
            for name, cause in calls.items():
                with self.subTest(runner=name, rate=rate, offset=offset):
                    self.assertEqual(None if complete else INCOMPLETE, cause(pulse(rate), rate, offset))
                    rule = signals if name == "silver_signals" else hypotension
                    self.assertEqual(complete, rule["complete"](pulse(rate), rate, offset))


@unittest.skipUnless(present("silver_signals"), "the temporary Silver runner is not in this checkout")
class PlantedSeconds(unittest.TestCase):
    RATE = 4

    def setUp(self) -> None:
        self.module = import_runner("silver_signals")
        self.planted = {second: (samples, offset) for second, samples, offset in self.module.WAVEFORM_PLANT}

    def test_the_product_gives_every_planted_second_the_verdict_that_the_runner_expects(self) -> None:
        found: dict[int, tuple[bool, str | None]] = {}
        for second, (samples, offset) in self.planted.items():
            before = self.planted.get(second - 1)
            earlier = (self.planted.get(index) for index in range(second - FLAT_WINDOW_SECONDS + 1, second))
            prior = combine_extents(second_extent(item[0], self.RATE, item[1]) for item in earlier if item is not None)
            verdict = waveform_verdict(ARTERIAL_WAVEFORM, samples, self.RATE, offset, None if before is None else before[0][-1], prior)
            found[second] = (verdict.valid, verdict.cause)
        expected = self.module.WAVEFORM_EXPECTED
        self.assertEqual(expected, {second: found[second] for second in expected})

    def test_the_plant_holds_a_late_start_on_each_side_of_the_boundary(self) -> None:
        late = {offset: self.module.WAVEFORM_EXPECTED[second] for second, (samples, offset) in self.planted.items() if offset > 0 and len(samples) == self.RATE}
        self.assertEqual({249_999: (True, None), 250_000: (False, INCOMPLETE)}, late)


if __name__ == "__main__":
    unittest.main()

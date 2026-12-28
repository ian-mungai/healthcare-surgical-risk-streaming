"""The control plan of the streaming runners (``tests/e2e/stream_features.py`` and ``stream_host.py``) holds a case that can pass its coverage check.

The control compares each stream row with its batch value and requires that a compared window holds a reading that repeats a time of its track, and that one
holds an arterial second judged invalid. Both come from the real recordings: the control plants neither.

Failure modes covered here:

- A control plan with no case whose recording can exercise both passes the plan check, and the run fails only after the whole replay (on the host, after
  the batch started).
- The plan check trusts the candidate file's arterial flag. A flag that is true for a case whose pinned recording has no ``SNUADC/ART``, as case 1147's was,
  accepts a plan that no recording of it can serve. The test plants that flag in its own list of candidates, so it holds after the tracked flag is corrected.
- The full and the iteration control play different cases, so a development run proves nothing about the full control.
- The host runner accepts a plan that the local runner refuses, and starts its batch.
- The local batch probe runs in an image without the replay's decoder, so the local runner stops before the coverage check, and no local run can show
  whether the control passes it.
- The local probe reads other feature code than the checkout's.

The runners are untracked, so the tests run only where they are on disk. Nothing starts: no Docker, no download.
"""

from __future__ import annotations

import contextlib
import io
import tempfile
import unittest
from contextlib import AbstractContextManager
from dataclasses import replace
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

from scripts.sample.candidates import CANDIDATES_FILE, read_candidates
from scripts.stack.yaml_text import load_yaml
from tests.e2e.run_record import Record
from tests.fast import run_registry
from tests.fast.runner_import import import_runner, present

ROOT = Path(__file__).resolve().parents[2]
LOCAL_STACK = ROOT / "tests" / "e2e" / "stream_stack" / "compose.yml"
HOST_OVERLAY = ROOT / "tests" / "e2e" / "stream_stack" / "compose.host.yml"

# Of the nine development candidates, the only one whose pinned recording holds both SNUADC/ART and a repeated reading inside a compared window.
PARITY_CASE = 4016
# The control before this rule: each case is a development case and the candidate file flagged one as arterial, but none of the three recordings has the track.
WITHOUT_PARITY_CASE = (908, 1147, 5754)
# Its recording has no SNUADC/ART, and the candidate file flagged it as arterial when this rule was made.
STALE_FLAG_CASE = 1147


@unittest.skipUnless(present("stream_features") and present("stream_host"), "the temporary streaming runners are not in this checkout")
class ControlPlan(unittest.TestCase):
    def setUp(self) -> None:
        self.local: ModuleType = import_runner("stream_features")
        self.host: ModuleType = import_runner("stream_host")

    def old_plan(self) -> object:
        return self.local.Plans(WITHOUT_PARITY_CASE, 5400, (908, 1147), 3000)

    def candidates_with_flags(self, flagged: set[int]) -> AbstractContextManager[Any]:
        """The tracked candidates, read by the plan check with the arterial flag of the old plan's cases set to this test's own: true for ``flagged`` only."""
        rows = [
            replace(item, arterial_waveform=item.case in flagged) if item.case in WITHOUT_PARITY_CASE else item for item in read_candidates(CANDIDATES_FILE)
        ]
        return mock.patch.dict(self.local.plan_problems.__globals__, read_candidates=lambda path: rows)

    def test_a_plan_that_only_the_arterial_flag_accepts_is_refused_by_the_case_that_it_lacks(self) -> None:
        # Since the verified track file, the plan check itself refuses the stale flag, and the control check also names the missing parity case.
        with self.candidates_with_flags({STALE_FLAG_CASE}):
            plan = self.local.plan_problems(self.old_plan())
            found = self.local.control_plan_problems(self.old_plan())
        self.assertTrue(any(f"case {STALE_FLAG_CASE}: its SNUADC/ART flag disagrees" in problem for problem in plan), plan)
        self.assertTrue(any(str(PARITY_CASE) in problem for problem in found), found)

    def test_control_without_the_stale_flag_the_plan_check_itself_refuses_the_old_plan(self) -> None:
        with self.candidates_with_flags(set()):
            self.assertEqual(1, len(self.local.plan_problems(self.old_plan())))

    def test_the_full_and_the_iteration_control_play_the_same_cases_with_the_parity_case(self) -> None:
        full, iteration = self.local.STREAM_FULL, self.local.STREAM_ITERATION
        self.assertIn(PARITY_CASE, full.control_cases)
        self.assertEqual((full.control_cases, full.control_window), (iteration.control_cases, iteration.control_window))
        self.assertEqual([], self.local.control_plan_problems(full))
        self.assertEqual([], self.local.control_plan_problems(iteration))

    def test_the_plan_check_fails_when_a_control_lacks_the_parity_case(self) -> None:
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            self.assertEqual(0, self.local.check_plans())
        with mock.patch.object(self.local, "STREAM_FULL", self.old_plan()), contextlib.redirect_stdout(printed):
            self.assertEqual(1, self.local.check_plans())

    def test_the_host_runner_starts_no_batch_for_a_plan_without_the_parity_case(self) -> None:
        errors = io.StringIO()
        with (
            mock.patch.object(self.host, "STREAM_FULL", self.old_plan()),
            mock.patch.object(self.host, "play") as batch,
            contextlib.redirect_stderr(errors),
        ):
            code = self.host.main(["--landed-cache", "unused"])
        self.assertEqual(1, code)
        batch.assert_not_called()
        self.assertIn(str(PARITY_CASE), errors.getvalue())

    def test_the_host_runner_runs_the_batch_with_the_streaming_full_plan(self) -> None:
        with mock.patch.object(self.host, "run_batch", return_value=0) as batch:
            self.assertEqual(0, self.host.main(["--landed-cache", "unused"]))
        self.assertIs(self.local.STREAM_FULL, batch.call_args.args[1])


@unittest.skipUnless(
    present("stream_features") and LOCAL_STACK.is_file() and HOST_OVERLAY.is_file(), "the temporary streaming runners are not in this checkout"
)
class LocalBatchProbe(unittest.TestCase):
    def service(self, file: Path) -> dict[str, Any]:
        document: Any = load_yaml(file.read_text())
        service: dict[str, Any] = document["services"]["batch"]
        return service

    def test_the_local_batch_probe_runs_as_the_host_one_does_in_the_image_that_holds_the_decoder(self) -> None:
        local, host = self.service(LOCAL_STACK), self.service(HOST_OVERLAY)
        for key in ("image", "user", "entrypoint", "command", "environment"):
            self.assertEqual(host[key], local[key], key)
        self.assertIn("${FEATURES_DIR:?name the feature code folder}:/opt/replay/app/features:ro", local["volumes"])
        self.assertIn("COPY replay /opt/replay/app/replay\n", (ROOT / "replay" / "Dockerfile").read_text())

    def test_the_local_stack_mounts_the_checkouts_feature_code(self) -> None:
        module = import_runner("stream_features")
        record = Record(feature="stand-in", slug="stand_in", rerun="none")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="plan_stack_"))), "0a1b2c3d")
        stack = module.StreamStack(record, registry, "replay:test", "spark:test", Path("/unused/landed"), Path("/unused/run"))
        self.assertEqual(str(ROOT / "features"), stack.env.get("FEATURES_DIR"))


if __name__ == "__main__":
    unittest.main()

"""The secret sinks runner's renewal case acts on the deployed credential file and its renewal service only when its command names the service, and it
restores and proves the file before any verdict.

The runner stays untracked, so each test skips when it is not on this machine. The host is a stand-in: no SSH or systemd runs here.

Failure modes, listed on Dec 16 2026 before the code (round 3, owed from round 2, Q3; Sol: Medium; owner rule of Nov 28 2026: "runs can delete or stop
anything they did not create with authorization from me. they have to ask first"):

- The case shortens a deployed workload's credential file and starts its renewal service, which no run created, although the command did not name it.
- A flag that names another unit, a flag with no value, the flag twice or the flag on another mode starts the case all the same.
- The case's verdict is recorded before the file is restored and proved fresh, so a run that leaves the file short records its verdict first.
- A failed restore, or an error in it, names no fix that the operator can make by hand.
"""

from __future__ import annotations

import contextlib
import io
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from tests.fast import run_minimal
from tests.fast.runner_import import import_runner

FLAG = "--renew-service=workload-credentials.service"
FRESH = {"Version": 1, "Expiration": "2099-01-01T00:00:00Z", "AccessKeyId": "AKIASYNTHETICFIRST00"}


class FakeTarget:
    """The host as the renewal case calls it: one credential file, the staging script and the renewal service, all as stand-ins."""

    def __init__(self, *, renews: bool = True, raising: str = "") -> None:
        self.renews, self.raising = renews, raising
        self.document: dict[str, Any] = dict(FRESH)
        self.sent: list[str] = []
        self.shortened: list[str] = []
        self.temporaries: list[Any] = []
        self.renew_service = ""
        self.staged = ""

    def read_text(self, path: str) -> str:
        self.sent.append("read")
        if ".renewal." in path:
            return self.staged
        return repr(self.document)

    def run(self, words: list[str], **options: Any) -> tuple[int, str]:
        step = " ".join(words[:2])
        self.sent.append(step)
        if self.raising and step.startswith(self.raising):
            raise OSError("a launcher error")
        if words[:2] == ["sh", "-c"]:
            self.staged = str(options.get("stdin", ""))
            return 0, "11:22\n"
        if words[:2] == ["python3", "-c"] and len(words) == 6:
            self.document = {**self.document, "Expiration": "2026-01-01T00:02:00Z"}
            return 0, ""
        if words[:2] == ["systemctl", "start"] and self.renews:
            self.document = {**FRESH, "AccessKeyId": f"AKIASYNTHETIC{len(self.sent):07d}"}
        return 0, ""


def runner() -> Any:
    module = import_runner("secret_sinks")
    if not hasattr(module, "renewal_case"):
        raise unittest.SkipTest("this checkout's secret sinks runner has no renewal case")
    return module


class RenewalNeedsTheFlag(unittest.TestCase):
    def setUp(self) -> None:
        self.module = runner()
        self.enterContext(mock.patch.object(self.module, "parse_json", lambda text: eval(text)))  # noqa: S307 - the stand-in's own repr of a dict
        self.enterContext(mock.patch.object(self.module, "whole_credentials", lambda document, _name: set(document) == set(FRESH)))
        self.enterContext(
            mock.patch.object(self.module, "fresh_credentials", lambda document, _name: set(document) == set(FRESH) and document["Expiration"] > "2050")
        )

    def case(self, target: FakeTarget) -> tuple[Any, str]:
        record = run_minimal.MinimalRecord("fast test", "secret_sinks", "none", sources=(Path(__file__), Path(str(self.module.__file__))))
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed), contextlib.suppress(OSError):
            self.module.renewal_case(record, target, "synthetic")
        return record, printed.getvalue()

    def test_without_the_flag_the_case_changes_nothing_and_fails(self) -> None:
        for named in ("", "workload-credentials", "other.service"):
            with self.subTest(named=named):
                target = FakeTarget()
                target.renew_service = named
                record, _ = self.case(target)
                self.assertEqual([], [step for step in target.sent if step != "read"], "no write and no start of the deployed service")
                self.assertEqual([(self.module.RENEWAL_REFUSED, False)], [(item.case, item.passed) for item in record.observations])
                self.assertIn(FLAG, record.observations[0].expected)
                self.assert_saved_form(record)

    def test_control_with_the_flag_the_restore_is_proved_first_and_then_the_verdict_passes(self) -> None:
        target = FakeTarget()
        target.renew_service = self.module.RENEW_SERVICE
        record, _ = self.case(target)
        cases = [item.case for item in record.observations]
        self.assertEqual([self.module.RENEWAL_RESTORED, self.module.RENEWAL_CASE], cases)
        self.assertTrue(all(item.passed for item in record.observations))
        self.assert_saved_form(record)

    def assert_saved_form(self, record: Any) -> None:
        """Every text that the case puts in the record is a literal of the sources, so the record is saved and not withheld (``form_problem``)."""
        literals = run_minimal.literals_of(record.sources)
        self.assertEqual([], [text for item in record.observations for text in (item.case, item.step, item.expected) if text not in literals])

    def test_the_rerun_command_with_the_flag_is_a_literal_that_names_the_flag(self) -> None:
        literals = run_minimal.literals_of((Path(str(self.module.__file__)),))
        for managed, command in self.module.RENEW_RERUNS.items():
            with self.subTest(managed=managed):
                self.assertIn(command, literals)
                self.assertTrue(command.endswith(" " + FLAG))
                self.assertEqual(managed, "--start-and-stop-group ingestion" in command)

    def test_a_restore_that_fails_or_raises_names_the_manual_fix_before_the_verdict(self) -> None:
        for label, target in (("the service renews nothing", FakeTarget(renews=False)), ("a launcher error", FakeTarget(raising="systemctl start"))):
            with self.subTest(label):
                target.renew_service = self.module.RENEW_SERVICE
                record, printed = self.case(target)
                (restore,) = [item for item in record.observations if item.case == self.module.RENEWAL_RESTORED]
                self.assertFalse(restore.passed)
                self.assertIn(self.module.RENEW_FIX, restore.expected)
                self.assertIn(self.module.RENEW_FIX, printed)
                self.assertEqual(self.module.RENEWAL_RESTORED, record.observations[0].case)
                self.assert_saved_form(record)

    def test_the_command_line_takes_the_flag_only_with_the_exact_unit_and_only_on_the_workload_mode(self) -> None:
        self.assertEqual((["host", "workload"], self.module.RENEW_SERVICE), self.module.renew_flag(["host", "workload", FLAG]))
        self.assertEqual((["host", "workload"], ""), self.module.renew_flag(["host", "workload"]))
        for arguments in (
            ["host", "workload", "--renew-service=other.service"],
            ["host", "workload", "--renew-service"],
            ["host", "workload", "--renew-service", "workload-credentials.service"],
            ["host", "workload", FLAG, FLAG],
        ):
            with self.subTest(arguments=arguments):
                self.assertIsNone(self.module.renew_flag(arguments))
        for arguments in (["host", "sweep", FLAG], ["local", FLAG]):
            with self.subTest(arguments=arguments), mock.patch("sys.argv", ["secret_sinks", *arguments]), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(2, self.module.main())


if __name__ == "__main__":
    unittest.main()

"""Every end-to-end runner saves its run folder through ``tests.fast.run_save.save_run``, also the runners that end with ``Record.close`` or ``close_after``
and the two that keep an evidence folder of their own, and a run that saw nothing fails before its cleanup adds observations of its own.

The ignored runners skip when they are not on this machine. No Docker, host, AWS or Spark runs: each step is a stand-in.

Failure modes covered here:

- ``Record.close`` wrote the log and the record and read nothing back, so a log that was never written gave a passing record.
- A run that made no observation passed because its cleanup added a passing observation of its own before the record was saved.
- The Bronze host runner wrote ``record.json`` before the evidence of the run, and wrote a record before the host was touched.
- A save into a folder that holds a run's evidence removed that folder when the record could not be written, or left an earlier record beside the new evidence.
"""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from tests.e2e import run_record
from tests.e2e.run_record import Record
from tests.fast import data_cache, run_minimal, run_save
from tests.fast.runner_import import import_runner, present

SEEN = "the run made an observation"
RUNNERS = (
    "bronze_host",
    "environment_plan",
    "ingestion_check",
    "silver_patient_split",
    "state_bootstrap",
)


def passing() -> Record:
    record = Record(feature="a trial run", slug="trial", rerun="none")
    record.expect("a passing step", "control", "it holds", "it held", True)
    return record


def empty() -> Record:
    return Record(feature="a run that saw nothing", slug="empty", rerun="none")


@contextlib.contextmanager
def dropped(name: str) -> Iterator[None]:
    """Every write of ``name`` reports success and writes nothing, whichever call writes it."""
    real = data_cache.write_new

    def write(path: Path, text: str, mode: int = 0o644) -> None:
        if path.name != name:
            real(path, text, mode)

    with mock.patch.object(data_cache, "write_new", write):
        yield


class Saving(unittest.TestCase):
    def setUp(self) -> None:
        for name in RUNNERS:
            if present(name):
                import_runner(name)
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="legacy_saves_")))
        for target in (run_record, run_save):
            self.enterContext(mock.patch.object(target, "ROOT", self.root))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        self.enterContext(contextlib.redirect_stderr(io.StringIO()))

    def stored(self, folder: Path | None = None) -> dict[str, Any]:
        found = [folder / "record.json"] if folder else sorted((self.root / "runs").rglob("record.json"))
        self.assertEqual(1, len(found), [str(path) for path in self.root.rglob("*")])
        return dict(json.loads(found[0].read_text()))

    def assert_saw_nothing(self, record: Record) -> None:
        """The first observation of the record is the failing one that says the run saw nothing, so no cleanup observation hid it."""
        self.assertTrue(record.observations, "nothing was observed at all")
        self.assertEqual((SEEN, False), (record.observations[0].case, record.observations[0].passed), [item.case for item in record.observations])
        self.assertEqual(1, [item.case for item in record.observations].count(SEEN))


class CloseThroughTheSharedSave(Saving):
    def test_a_log_that_was_never_written_gives_a_failing_record_and_a_nonzero_exit(self) -> None:
        closes: tuple[tuple[str, Callable[[Record], int]], ...] = (
            ("close", lambda item: item.close(["evidence"])),
            ("close_after", lambda item: item.close_after(lambda: None, ["evidence"])),
        )
        for name, close in closes:
            with self.subTest(name), dropped("log.txt"):
                record = passing()
                self.assertEqual(1, close(record))
                self.assertEqual("fail", record.outcome)

    def test_close_gives_the_same_files_as_before_and_passes(self) -> None:
        self.assertEqual(0, passing().close(["a log line"]))
        folder = next((self.root / "runs").iterdir())
        self.assertEqual({"log.txt", "record.json", "retention.json"}, {path.name for path in folder.iterdir()})
        self.assertIn("the run folder is saved and scanned", [item["case"] for item in self.stored()["observations"]])

    def test_a_run_with_no_scan_claims_no_scan_of_its_label(self) -> None:
        self.assertEqual(0, passing().close(["a log line"]))
        (label,) = [item for item in self.stored()["observations"] if item["case"] == "the retention label is written"]
        self.assertEqual("the label is written and read back before the record", label["expected"])
        self.assertNotIn("no line holds one", label["observed"])
        self.assertIn("written and read back", label["observed"])

    def test_a_cleanup_that_adds_the_only_observation_of_the_run_cannot_make_it_pass(self) -> None:
        record = empty()

        def cleanup() -> None:
            record.expect("cleanup", "stop", "it is clean", "clean", True)

        code = record.close_after(cleanup, [])
        self.assertEqual((1, "fail"), (code, self.stored()["outcome"]))
        self.assert_saw_nothing(record)

    def test_the_shared_cleanup_steps_check_for_a_run_observation_first(self) -> None:
        steps: list[tuple[str, Callable[[Record], Any]]] = [
            ("clean_up", lambda item: run_record.clean_up(item, [("removed", "it is gone", "gone", lambda: True)])),
            ("cleanup_step", lambda item: run_record.cleanup_step(item, "removed", "it is gone", "gone", lambda: True)),
            ("remove_scratch", lambda item: run_record.remove_scratch(item, self.root / "scratch")),
        ]
        for name, step in steps:
            with self.subTest(name):
                record = empty()
                step(record)
                self.assert_saw_nothing(record)

    def test_a_record_with_a_run_observation_gets_none_of_this_kind(self) -> None:
        record = passing()
        run_record.clean_up(record, [("removed", "it is gone", "gone", lambda: True)])
        self.assertNotIn(SEEN, [item.case for item in record.observations])


def declared() -> dict[str, run_save.Declaration]:
    """The declaration of the evidence that the test's folder holds."""
    return {"inventory.json": run_save.same_text('{"kept": true}\n')}


class ExistingFolder(Saving):
    def evidence(self) -> Path:
        folder = self.root / "runs" / "evidence_x"
        folder.mkdir(parents=True)
        (folder / "inventory.json").write_text('{"kept": true}\n')
        return folder

    def test_an_earlier_verdict_in_the_given_folder_refuses_the_save_and_is_never_replaced(self) -> None:
        folder = self.evidence()
        (folder / "record.json").write_text('{"outcome": "pass"}\n')
        errors = io.StringIO()
        with contextlib.redirect_stderr(errors):
            code = run_save.save_run(passing(), ["a log line"], {"notes.json": lambda: "{}\n"}, folder=folder, evidence=declared())
        self.assertEqual(1, code)
        self.assertEqual({"inventory.json", "record.json"}, {path.name for path in folder.iterdir()})
        self.assertEqual('{"outcome": "pass"}\n', (folder / "record.json").read_text())
        self.assertIn(data_cache.PRESENT, errors.getvalue())
        self.assertIn(folder.name, errors.getvalue())

    def test_the_run_is_saved_into_the_folder_that_it_is_given_and_its_evidence_stays(self) -> None:
        folder = self.evidence()
        self.assertEqual(0, run_save.save_run(passing(), ["a log line"], {"notes.json": lambda: "{}\n"}, folder=folder, evidence=declared()))
        self.assertEqual({"inventory.json", "log.txt", "notes.json", "record.json", "retention.json"}, {path.name for path in folder.iterdir()})
        self.assertEqual("pass", self.stored(folder)["outcome"])
        self.assertEqual([folder], list((self.root / "runs").iterdir()))

    def test_a_record_that_cannot_be_written_keeps_the_folder_and_its_evidence_and_leaves_no_record(self) -> None:
        folder = self.evidence()

        def write(path: Path, text: str) -> None:
            if path.name.startswith("record.json"):
                raise OSError("planted write failure")
            path.write_text(text)

        self.assertEqual(1, run_save.save_run(passing(), [], {}, folder=folder, write=write, evidence=declared()))
        self.assertTrue((folder / "inventory.json").is_file())
        self.assertEqual([], sorted(folder.glob("record.json*")), "an earlier pass or a part file is left")

    def test_a_failed_attachment_gives_a_failing_record_in_the_folder(self) -> None:
        folder = self.evidence()

        def unreadable() -> str:
            raise OSError("planted read failure")

        self.assertEqual(1, run_save.save_run(passing(), [], {"notes.json": unreadable}, folder=folder, evidence=declared()))
        self.assertEqual("fail", self.stored(folder)["outcome"])
        self.assertTrue((folder / "inventory.json").is_file())

    def test_a_scan_judges_what_the_save_writes_into_a_given_folder_and_a_hit_keeps_no_file_of_a_folder_that_the_run_placed(self) -> None:
        marker = "763846271"
        record = passing()
        record.expect("a read", "control", "it holds", f"row {marker}", True)
        notes = {"notes.json": lambda: "{}\n"}

        def scan(texts: Iterable[str]) -> int:
            return sum(marker in text for text in texts)

        evidence = {**declared(), "kept.txt": run_save.same_text(f"row {marker}\n")}
        runs = self.root / "runs"
        made: list[Path] = []

        def body(placement: data_cache.Placement) -> int:
            folder = run_save.new_folder(record, runs, placement=placement)
            made.append(folder)
            run_save.write_text(folder / "inventory.json", '{"kept": true}\n')
            run_save.write_text(folder / "kept.txt", f"row {marker}\n")
            data_cache.make_folder(folder / "inside")
            run_save.write_text(folder / "inside" / "other.txt", f"row {marker}")
            return run_save.save_run(record, ["a log line"], notes, folder=folder, runs=runs, scan=scan, evidence=evidence)

        self.assertEqual(1, data_cache.started(body, runs))
        (folder,) = made
        self.assertEqual({"record.json", "retention.json"}, {path.name for path in folder.iterdir()})
        self.assertEqual("fail", self.stored(folder)["outcome"])
        self.assertFalse([name for name in ("record.json", "retention.json") if marker in (folder / name).read_text()])

    def test_a_scan_hit_in_a_given_folder_that_the_run_did_not_place_keeps_its_evidence(self) -> None:
        marker = "763846271"
        record = passing()
        record.expect("a read", "control", "it holds", f"row {marker}", True)
        folder = self.evidence()
        (folder / "kept.txt").write_text(f"row {marker}\n")

        def scan(texts: Iterable[str]) -> int:
            return sum(marker in text for text in texts)

        evidence = {**declared(), "kept.txt": run_save.same_text(f"row {marker}\n")}
        self.assertEqual(1, run_save.save_run(record, ["a log line"], {"notes.json": lambda: "{}\n"}, folder=folder, scan=scan, evidence=evidence))
        self.assertEqual({"inventory.json", "kept.txt", "record.json", "retention.json"}, {path.name for path in folder.iterdir()})
        self.assertFalse([name for name in ("record.json", "retention.json") if marker in (folder / name).read_text()])

    def test_a_clean_scan_saves_a_given_folder_whole(self) -> None:
        folder = self.evidence()
        self.assertEqual(0, run_save.save_run(passing(), ["a log line"], {}, folder=folder, scan=lambda _: 0, evidence=declared()))
        self.assertEqual({"inventory.json", "log.txt", "record.json", "retention.json"}, {path.name for path in folder.iterdir()})


class CleanupAddsNoRunObservation(Saving):
    """Each runner's cleanup starts with the check for a run observation: its own cleanup observations never stand for the run's."""

    def work(self, name: str) -> Path:
        folder = self.root / name
        folder.mkdir(exist_ok=True)
        return folder

    def local(self, name: str, stubs: dict[str, Any], arguments: Callable[[Record], tuple[Any, ...]]) -> Record:
        """``run_local`` of a runner whose preflight stops it before it observes anything, with its Docker clean-up calls stood in."""
        module = import_runner(name)
        record = empty()
        quiet = SimpleNamespace(returncode=0, stdout="", stderr="")
        with contextlib.ExitStack() as patches:
            for attribute, value in stubs.items():
                patches.enter_context(mock.patch.object(module, attribute, value, create=False))
            if hasattr(module, "run_command"):
                patches.enter_context(mock.patch.object(module, "run_command", lambda *_, **__: quiet))
            module.run_local(*arguments(record))
        return record

    def no_preflight(self) -> dict[str, Any]:
        return {"preflight": lambda *_, **__: False, "remove_project": lambda *_: True}

    def test_the_runners_with_a_local_run(self) -> None:
        cases: dict[str, tuple[dict[str, Any], Callable[[Record], tuple[Any, ...]]]] = {}
        for name, (stubs, arguments) in cases.items():
            with self.subTest(name):
                self.assert_saw_nothing(self.local(name, stubs, arguments))

    def test_the_removals_of_the_test_buckets(self) -> None:
        for name, arguments in (("state_bootstrap", ()), ("ingestion_check", ()), ("environment_plan", ([],))):
            with self.subTest(name):
                module: ModuleType = import_runner(name)
                record = empty()
                refused = module.AwsError("refused")
                with contextlib.suppress(Exception):
                    module.remove_test_bucket(SimpleNamespace(call=mock.Mock(side_effect=refused)), "bucket", *arguments, record)
                self.assert_saw_nothing(record)

    def test_the_teardown_of_the_ingestion_run_checks_for_a_run_observation_first(self) -> None:
        module = import_runner("ingestion_host")
        record = module.new_record(module.RERUN)
        run = module.new_run(record, self.root / "minimal", "0a1b2c3d")
        run.start()
        # The capability structure: the gate alone holds the host, whose raw copy transport answers the cleanup's cancel.
        host = SimpleNamespace(_raw_copy_call=lambda *_, **__: (0, {"job": 1, "status": "cancelled"}, "ok"))
        context = SimpleNamespace(
            record=record,
            token=run.token,
            evidence=module.CommandGate(secret="0" * 64, host=host),
            owned_jobs=[1],
            running_samplers=[],
            spark_job_sent=False,
            planted=None,
            stop_ingestion=False,
            target_verified=False,
            may_manage_group=False,
        )
        module.tear_down(run, context, module.GatedTeardown(run_minimal.Teardown(run), context.evidence))
        self.assert_saw_nothing(record)
        # Round 27 (review of aec183d6, Low 2): the teardown's cancel of the owned job goes through the gate to its host, as in the runner.
        self.assertEqual((True, [1]), (context.evidence.clean, sorted(context.evidence.ended_jobs)))


if __name__ == "__main__":
    unittest.main()

"""The two paged reads of Dagster's ended runs: the sensor that writes the run folders and the daily job that removes old runs.

Dagster is stood in (``test_operator_output.op_module``) and ``Storage`` answers ``get_run_records`` as the run storage of Dagster 1.13.31 does
(``sql_run_storage.py``): the time filters are strict, ``cursor`` is a run ID and gives the runs that were stored after that run, and a cursor whose run was
deleted gives no run at all. The real storage is proven by ``tests/e2e/stack_jobs_records.py``.

Failure modes listed before the code:

1. More ended runs than one page share the sensor's window, or one update time: each tick reads the same page and never reaches the runs after it.
2. The cursor moves past a run that has no folder: a folder that could not be written, a run that ended while the pages were read under an earlier place in
   the storage, or a page that a deleted run cut short.
3. One tick reads or writes without a bound.
4. A run whose tag is written long after its end stays past its age.
5. A page of runs that are not due ends the removal while a later page holds due ones, or the removal reads after a run that it has just removed.
6. A run is removed before its folder is there, also when Dagster answers with no run for an ID of its own list or the write leaves no folder.
7. The clock is set back after a tick, so a run ends before the time that the cursor holds and is outside the window.
8. The window is so wide that a tick is without a bound, or that the pass over it never ends while runs go on ending.
9. One run that cannot be removed keeps the runs after it, or the job ends as passed with it.
10. The pass over the pages is cut at its bound, and the job says that every old run is removed.
11. An entry that ends in the run's ID but holds no record of it (a file, an empty folder, a broken record) counts as its record: the sensor writes none, or
    the job removes the run.
12. The rule for a record makes a tick read the record of every stored folder.
13. One folder that cannot be written or read stops the other runs of the page.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import shutil
import tempfile
import unittest
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from orchestration.surgical_risk.run_folder import write_record
from scripts import results
from tests.fast.test_operator_output import OpContext, OpFailure, op_module

DAY = 86400.0
NOW = 1_800_000_000.0
PAGE = 500
# The start in the name of a folder that the stand-in and the real writer give a run, and that of an entry which was there before.
WRITTEN, EARLIER = "20270115T080000Z", "20270101T000000Z"
# Each content of a record.json that is no record of the run "odd" of the ping job.
UNUSABLE_RECORDS = {
    "an empty record": b"",
    "a cut record": b'{"run_id": "odd", "job_name": "ping_job"',
    "bytes that are no text": b"\xff\xfe",
    "a list": b'[{"run_id": "odd", "job_name": "ping_job"}]',
    "the record of another run": b'{"run_id": "odd0", "job_name": "ping_job"}',
    "the record of another job": b'{"run_id": "odd", "job_name": "another_job"}',
}
UNUSABLE = ("a file", "an empty folder", *UNUSABLE_RECORDS)


@dataclass
class Stored:
    place: int
    run_id: str
    created: float
    ended: float | None
    updated: float
    status: str = "SUCCESS"

    def record(self) -> SimpleNamespace:
        run = SimpleNamespace(run_id=self.run_id, job_name="ping_job", status=SimpleNamespace(value=self.status))
        return SimpleNamespace(dagster_run=run, update_timestamp=datetime.fromtimestamp(self.updated, UTC), end_time=self.ended)


@dataclass
class Storage:
    """The runs with their places in the storage, which only grow. ``reads`` holds how many records each read gave; ``between`` runs after each."""

    runs: list[Stored] = field(default_factory=list)
    places: dict[str, int] = field(default_factory=dict)
    reads: list[int] = field(default_factory=list)
    calls: list[tuple[str, str]] = field(default_factory=list)
    between: Callable[[], None] = lambda: None

    def __post_init__(self) -> None:
        self.compute_log_manager = SimpleNamespace(delete_logs=lambda prefix: self.calls.append(("logs", prefix[0])))

    def add(self, run_id: str, *, created: float, ended: float | None, updated: float | None = None, status: str = "SUCCESS") -> None:
        self.places[run_id] = len(self.places)
        self.runs.append(Stored(self.places[run_id], run_id, created, ended, updated if updated is not None else ended or created, status))

    def get_run_by_id(self, run_id: str) -> Any:
        return next((run.record().dagster_run for run in self.runs if run.run_id == run_id), None)

    def delete_run(self, run_id: str) -> None:
        self.calls.append(("run", run_id))
        self.runs = [run for run in self.runs if run.run_id != run_id]

    def get_run_records(
        self, filters: Any, limit: int | None = None, order_by: str | None = None, ascending: bool = False, cursor: str | None = None
    ) -> list[SimpleNamespace]:
        def passes(run: Stored) -> bool:
            bounds = {name: getattr(filters, name, None) for name in ("updated_after", "updated_before", "created_before")}
            stamps = {name: None if bound is None else bound.timestamp() for name, bound in bounds.items()}
            return (
                run.ended is not None
                and (stamps["updated_after"] is None or run.updated > stamps["updated_after"])
                and (stamps["updated_before"] is None or run.updated < stamps["updated_before"])
                and (stamps["created_before"] is None or run.created < stamps["created_before"])
            )

        found = [run for run in self.runs if passes(run)]
        if cursor:
            held = any(run.run_id == cursor for run in self.runs)
            found = [run for run in found if held and (run.place > self.places[cursor]) is ascending]
        found.sort(key=lambda run: run.updated if order_by == "update_timestamp" else run.place, reverse=not ascending)
        page = found[:limit]
        self.reads.append(len(page))
        self.between()
        return [run.record() for run in page]


class Chance:
    """The choices of one generated history: the same seed gives the same history on every machine."""

    def __init__(self, seed: int) -> None:
        self.seed, self.drawn = seed, 0

    def next(self) -> float:
        self.drawn += 1
        return int.from_bytes(hashlib.sha256(f"{self.seed}/{self.drawn}".encode()).digest()[:6]) / 2**48

    def choice[T](self, items: Sequence[T]) -> T:
        return items[int(self.next() * len(items))]


class Base(unittest.TestCase):
    def setUp(self) -> None:
        self.folders = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="run_paging_"))).resolve()
        self.storage = Storage()
        self.refused: set[str] = set()

    def write(self, _instance: object, run: Any, *_: object) -> None:
        if run.run_id in self.refused:
            raise OSError("the run folders are read-only")
        self.storage.calls.append(("folder", run.run_id))
        self.place(run.run_id)

    def write_really(self, _instance: object, run: Any, *_: object) -> None:
        """The write of ``run_folder.py`` itself, with the least that its record needs."""
        write_record(self.folders, {"run_id": run.run_id, "job_name": run.job_name, "started_utc": "2027-01-15T08:00:00Z"})

    def place(self, run_id: str, stamp: str = WRITTEN) -> Path:
        folder = self.folders / f"{stamp}_ping_job_{run_id}"
        folder.mkdir()
        (folder / "record.json").write_text(json.dumps({"run_id": run_id, "job_name": "ping_job"}))
        return folder

    def written(self) -> set[str]:
        return {path.name.rsplit("_", 1)[-1] for path in self.folders.iterdir()}

    def plant(self, what: str, run_id: str, stamp: str = EARLIER) -> Path:
        """An entry that ends in the run's ID and holds no record of it."""
        entry = self.folders / f"{stamp}_ping_job_{run_id}"
        if what == "a file":
            entry.write_text("synthetic")
            return entry
        entry.mkdir()
        if what in UNUSABLE_RECORDS:
            (entry / "record.json").write_bytes(UNUSABLE_RECORDS[what])
        return entry

    def clear(self) -> None:
        for path in self.folders.iterdir():
            path.unlink() if path.is_file() else shutil.rmtree(path)

    def content(self, entry: Path) -> dict[str, bytes]:
        return {".": entry.read_bytes()} if entry.is_file() else {path.name: path.read_bytes() for path in entry.iterdir()}

    def recorded(self, run_id: str) -> list[str]:
        """The names of the folders that hold the run's own record."""
        texts = {path.parent.name: path.read_bytes() for path in self.folders.glob(f"*_{run_id}/record.json")}
        wanted = {"run_id": run_id, "job_name": "ping_job"}
        return [name for name, text in sorted(texts.items()) if text not in UNUSABLE_RECORDS.values() and wanted.items() <= json.loads(text).items()]

    @contextlib.contextmanager
    def reads(self, unreadable: str = "") -> Iterator[list[str]]:
        """The folders whose record is read, by name. The record of the run ``unreadable`` cannot be read."""
        real, seen = Path.read_text, list[str]()

        def read_text(path: Path, *arguments: Any, **options: Any) -> str:
            if path.name == "record.json":
                seen.append(path.parent.name)
                if unreadable and path.parent.name.endswith(f"_{unreadable}"):
                    raise PermissionError("the record cannot be read")
            return real(path, *arguments, **options)

        with mock.patch.object(Path, "read_text", read_text):
            yield seen


class RunFolderSensor(Base):
    def setUp(self) -> None:
        super().setUp()
        self.module = op_module("run_records")
        self.enterContext(mock.patch.object(self.module, "RUNS_DIR", self.folders))
        self.enterContext(mock.patch.object(self.module, "write_run_folder", self.write))
        self.cursor: str | None = None

    def tick(self) -> None:
        """One tick as Dagster runs it: a tick that fails keeps the cursor as it was."""
        kept: list[str] = []
        self.module.run_folders(SimpleNamespace(cursor=self.cursor, instance=self.storage, update_cursor=kept.append))
        self.cursor = kept[-1] if kept else self.cursor

    def ticks(self, number: int) -> None:
        for _ in range(number):
            self.tick()

    def test_more_runs_than_one_page_that_share_one_time_each_get_their_folder_in_bounded_ticks(self) -> None:
        limit = self.module.BATCH_LIMIT
        names = [f"run{number}" for number in range(2 * limit + 3)]
        for name in names:
            self.storage.add(name, created=NOW - 60, ended=NOW)
        for _ in range(4):
            before = len(self.written())
            self.storage.reads.clear()
            self.tick()
            self.assertLessEqual(len(self.written()) - before, limit)
            self.assertLessEqual(sum(self.storage.reads), limit + 1)
        self.assertEqual(set(names), self.written())
        self.storage.add("later", created=NOW, ended=NOW + 1)
        self.ticks(5)
        self.assertIn("later", self.written())

    def test_the_cursor_of_the_earlier_form_is_read_on(self) -> None:
        self.storage.add("handled", created=NOW - 7300, ended=NOW - 7200)
        self.storage.add("new", created=NOW - 30, ended=NOW)
        self.cursor = str(NOW - 30)
        self.tick()
        self.assertEqual({"new"}, self.written())

    def test_a_run_that_ends_after_the_clock_was_set_back_by_less_than_an_hour_gets_its_folder(self) -> None:
        for back in (3.0, 600.0, 3590.0):
            with self.subTest(back=back):
                self.storage, self.cursor = Storage(), None
                self.storage.add(f"before{back:.0f}", created=NOW - 60, ended=NOW)
                self.tick()
                self.storage.add(f"after{back:.0f}", created=NOW - back - 1, ended=NOW - back)
                self.tick()
                self.assertIn(f"after{back:.0f}", self.written())

    def test_the_text_of_the_module_says_which_clock_steps_the_window_covers(self) -> None:
        """The bound that the text gives an operator is the bound that the code keeps: a run that ends below it has no folder from the sensor."""
        self.assertEqual(3600, self.module.OVERLAP_SECONDS)
        self.assertIn("less than one hour", " ".join(str(self.module.__doc__).split()))
        self.storage.add("before", created=NOW - 60, ended=NOW)
        self.tick()
        self.storage.add("after", created=NOW - 3700, ended=NOW - 3601)
        self.ticks(3)
        self.assertEqual({"before"}, self.written())

    def test_the_pass_over_the_window_ends_while_runs_go_on_ending(self) -> None:
        """The window holds more than two pages, and each tick more runs end, fewer than a page: no tick reads more than its bound, each run has its folder
        after the ticks of two passes, and the time of the cursor goes on."""
        limit = 10
        with mock.patch.object(self.module, "BATCH_LIMIT", limit):
            for number in range(5 * limit):
                self.storage.add(f"early{number}", created=NOW - 3000, ended=NOW - 2900 + number)
            handled, clock, ended_at = [], NOW, {}
            for step in range(60):
                clock += 5
                for number in range(limit // 2):
                    self.storage.add(f"run{step}x{number}", created=clock - 1, ended=clock)
                    ended_at[f"run{step}x{number}"] = step
                self.storage.reads.clear()
                self.tick()
                self.assertLessEqual(sum(self.storage.reads), limit + 1)
                handled.append(self.module.read_cursor(self.cursor)[0])
                late = {name for name, at in ended_at.items() if step - at > 40} - self.written()
                self.assertEqual(set(), late, "a run waits longer than the ticks of its pass")
        self.assertEqual(sorted(handled), handled)
        self.assertGreater(len(set(handled)), 2, "no pass came to its end while runs went on ending")

    def test_a_folder_that_cannot_be_written_fails_each_tick_and_is_written_later(self) -> None:
        with mock.patch.object(self.module, "BATCH_LIMIT", 2):
            for number in range(5):
                self.storage.add(f"run{number}", created=NOW, ended=NOW + number)
            self.tick()
            self.refused = {"run3"}
            for _ in range(3):
                with self.assertRaises(OSError):
                    self.tick()
            self.assertNotIn("run4", self.written())
            self.refused = set()
            self.ticks(3)
        self.assertEqual({f"run{number}" for number in range(5)}, self.written())

    def test_an_entry_that_holds_no_record_of_the_run_is_not_its_folder(self) -> None:
        for what in UNUSABLE:
            with self.subTest(what), mock.patch.object(self.module, "write_run_folder", self.write_really):
                self.clear()
                self.storage, self.cursor = Storage(), None
                self.storage.add("odd", created=NOW - 60, ended=NOW)
                entry = self.plant(what, "odd")
                before = self.content(entry)
                self.ticks(3)
                self.assertEqual(([f"{WRITTEN}_ping_job_odd"], before), (self.recorded("odd"), self.content(entry)))

    def test_an_entry_with_the_very_name_of_the_folder_is_filled_or_fails_each_tick_until_it_is_moved_away(self) -> None:
        with mock.patch.object(self.module, "write_run_folder", self.write_really):
            self.storage.add("empty", created=NOW - 60, ended=NOW)
            self.plant("an empty folder", "empty", WRITTEN)
            self.tick()
            self.assertEqual([f"{WRITTEN}_ping_job_empty"], self.recorded("empty"))
            for what in ("a file", "a cut record"):
                with self.subTest(what):
                    self.storage.add("odd", created=NOW - 60, ended=NOW + 5)
                    entry = self.plant(what, "odd", WRITTEN)
                    before = self.content(entry)
                    for _ in range(2):
                        with self.assertRaises(OSError):
                            self.tick()
                    self.assertEqual(before, self.content(entry))
                    entry.unlink() if entry.is_file() else shutil.rmtree(entry)
                    self.tick()
                    self.assertEqual([f"{WRITTEN}_ping_job_odd"], self.recorded("odd"))
                    shutil.rmtree(entry)
                    self.storage.delete_run("odd")

    def test_a_folder_that_cannot_be_written_or_read_fails_the_tick_after_the_other_runs_of_the_page(self) -> None:
        for what in ("written", "read"):
            with self.subTest(what):
                self.storage, self.cursor, others = Storage(), None, {f"{what}{number}" for number in (0, 2)}
                for number in range(3):
                    self.storage.add(f"{what}{number}", created=NOW - 60, ended=NOW)
                if what == "read":
                    self.place("read1")
                self.refused = {"written1"}
                with self.reads(unreadable="read1"), self.assertRaises(OSError):
                    self.tick()
                self.assertLessEqual(others, self.written())
                self.assertIsNone(self.cursor)

    def test_a_tick_reads_only_the_records_of_the_runs_of_its_page(self) -> None:
        for number in range(20):
            self.place(f"stored{number}")
        with mock.patch.object(self.module, "BATCH_LIMIT", 2):
            for number in range(3):
                self.storage.add(f"stored{number}", created=NOW - 60, ended=NOW)
            for page in (["stored0", "stored1"], ["stored2"]):
                with self.reads() as seen:
                    self.tick()
                self.assertEqual([f"{WRITTEN}_ping_job_{name}" for name in page], seen)

    def test_a_run_that_ends_while_the_pages_are_read_is_not_passed(self) -> None:
        """The run has an early place in the storage and ends after the page that covers this place was read, before a later page is."""
        with mock.patch.object(self.module, "BATCH_LIMIT", 2):
            self.storage.add("long", created=NOW - 900, ended=None)
            for number in range(4):
                self.storage.add(f"run{number}", created=NOW - 60, ended=NOW)
            self.tick()
            self.storage.runs[0].ended = self.storage.runs[0].updated = NOW + 100
            self.storage.add("last", created=NOW, ended=NOW + 200)
            self.ticks(8)
        self.assertEqual({"long", "last", *(f"run{number}" for number in range(4))}, self.written())

    def test_a_deleted_run_at_the_place_of_the_last_page_hides_no_later_run(self) -> None:
        with mock.patch.object(self.module, "BATCH_LIMIT", 2):
            for number in range(5):
                self.storage.add(f"run{number}", created=NOW - 60, ended=NOW)
            self.tick()
            self.storage.delete_run("run1")
            self.storage.add("later", created=NOW, ended=NOW + 500)
            self.ticks(8)
        self.assertEqual({"later", *(f"run{number}" for number in range(5))}, self.written())

    def test_generated_histories_leave_no_ended_run_without_its_folder(self) -> None:
        """Runs that share times, end in another order than they were stored, end between the reads of one tick or after the clock was set back, get late
        tags, and are deleted once they have a folder, with ticks that fail. While it goes on no tick exceeds its bound; when it is quiet again every run
        has its folder."""
        for seed in range(150):
            with self.subTest(seed=seed), mock.patch.object(self.module, "BATCH_LIMIT", 3):
                self.play(Chance(seed))
                self.assertEqual({run.run_id for run in self.storage.runs}, self.written() & {run.run_id for run in self.storage.runs})

    def play(self, chance: Chance) -> None:
        clock, self.storage, self.cursor = NOW, Storage(), None
        self.clear()

        def end_one() -> None:
            live = [run for run in self.storage.runs if run.ended is None]
            if live and chance.next() < 0.4:
                run = chance.choice(live)
                run.ended = run.updated = clock

        for step in range(30):
            # The steps back of one history add up to less than the hour that the window covers.
            clock += chance.choice((0.0, 0.0, 1.0, 5.0, -110.0))
            for number in range(chance.choice((0, 1, 2, 3))):
                self.storage.add(f"run{step}x{number}", created=clock, ended=chance.choice((None, clock)))
            end_one()
            ended = [run for run in self.storage.runs if run.ended is not None]
            if ended and chance.next() < 0.2:
                chance.choice(ended).updated = clock
            for run in ended:
                if run.run_id in self.written() and chance.next() < 0.1:
                    self.storage.delete_run(run.run_id)
            self.refused = {run.run_id for run in ended if chance.next() < 0.05}
            self.storage.reads.clear()
            self.storage.between = end_one
            with contextlib.suppress(OSError):
                self.tick()
            self.assertLessEqual(sum(self.storage.reads), 4)
        self.refused, self.storage.between = set(), lambda: None
        for run in self.storage.runs:
            if run.ended is None:
                run.ended = run.updated = clock + 10
        self.ticks(3 * len(self.storage.runs) + 9)


class PruneJob(Base):
    def setUp(self) -> None:
        super().setUp()
        self.module = op_module("housekeeping")
        self.enterContext(mock.patch.object(self.module, "RUNS_DIR", self.folders))
        self.enterContext(mock.patch.object(self.module, "write_run_folder", self.write))

    def prune(self) -> Any:
        context: Any = OpContext()
        context.instance = self.storage
        self.context = context
        self.module.prune_old_runs(context, SimpleNamespace(now=NOW))
        return context

    def refused_with(self, code: str) -> list[str]:
        """Run the job, which must fail with exactly the row ``code``, and give its log lines. None of them says that the old runs are removed."""
        with self.assertRaises(OpFailure) as raised:
            self.prune()
        self.assertEqual(code, results.code_of(raised.exception.description))
        lines = [str(call.args[0]) for call in self.context.log.mock_calls]
        self.assertEqual([], [line for line in lines if line.startswith("the runs that ended more than")])
        return lines

    def left(self) -> list[str]:
        return [run.run_id for run in self.storage.runs]

    def test_an_old_run_goes_whose_tag_was_written_yesterday(self) -> None:
        self.storage.add("tagged", created=NOW - 41 * DAY, ended=NOW - 40 * DAY, updated=NOW - DAY)
        self.storage.add("young", created=NOW - 30 * DAY - 60, ended=NOW - 30 * DAY)
        self.prune()
        self.assertEqual((["young"], [("folder", "tagged"), ("logs", "tagged"), ("run", "tagged")]), (self.left(), self.storage.calls))

    def test_pages_of_runs_that_are_not_due_do_not_end_the_removal(self) -> None:
        """Runs that were launched long ago and ended a day ago fill the first two pages, and due runs come after them, among more that are not due."""
        for number in range(2 * PAGE):
            self.storage.add(f"waited{number}", created=NOW - 60 * DAY, ended=NOW - DAY)
        for number in range(PAGE + 2):
            self.storage.add(f"old{number}", created=NOW - 50 * DAY, ended=NOW - 45 * DAY)
        self.storage.add("last", created=NOW - 40 * DAY, ended=NOW - DAY)
        self.prune()
        self.assertEqual([*(f"waited{number}" for number in range(2 * PAGE)), "last"], self.left())
        self.assertLessEqual(max(self.storage.reads), PAGE)

    def test_a_run_whose_folder_cannot_be_written_stays_and_the_job_fails(self) -> None:
        self.due("first", "old", "last")
        self.refused = {"old"}
        self.refused_with("run_without_folder")
        self.assertEqual((["old"], self.removed("first", "last")), (self.left(), self.storage.calls))
        self.refused = set()
        self.prune()
        self.assertEqual([], self.left())

    def test_a_run_whose_record_cannot_be_read_stays_and_the_others_go(self) -> None:
        self.due("first", "old", "last")
        self.place("old")
        with self.reads(unreadable="old"):
            self.refused_with("run_without_folder")
        self.assertEqual((["old"], self.removed("first", "last")), (self.left(), self.storage.calls))

    def test_a_run_goes_only_after_a_record_of_its_own_is_beside_an_entry_that_holds_none(self) -> None:
        for what in UNUSABLE:
            with self.subTest(what), mock.patch.object(self.module, "write_run_folder", self.write_really):
                self.clear()
                self.storage = Storage()
                self.due("odd")
                entry = self.plant(what, "odd")
                before = self.content(entry)
                self.prune()
                self.assertEqual(([], [f"{WRITTEN}_ping_job_odd"], before), (self.left(), self.recorded("odd"), self.content(entry)))

    def test_a_run_whose_folder_name_is_taken_or_that_has_two_records_stays_and_the_others_go(self) -> None:
        for what in ("a file", "a cut record", "two records"):
            with self.subTest(what), mock.patch.object(self.module, "write_run_folder", self.write_really):
                self.clear()
                self.storage = Storage()
                self.due("first", "odd", "last")
                if what == "two records":
                    self.place("odd", EARLIER)
                    self.place("odd")
                else:
                    self.plant(what, "odd", WRITTEN)
                self.refused_with("run_without_folder")
                self.assertEqual((["odd"], {"first", "last"}), (self.left(), {name for kind, name in self.storage.calls if kind == "run"}))

    def due(self, *names: str) -> None:
        for name in names:
            self.storage.add(name, created=NOW - 50 * DAY, ended=NOW - 45 * DAY)

    def removed(self, *names: str) -> list[tuple[str, str]]:
        return [(kind, name) for name in names for kind in ("folder", "logs", "run")]

    def test_a_run_that_dagster_lists_and_then_does_not_give_keeps_all_that_it_has_and_the_others_go(self) -> None:
        self.due("first", "lost", "last")
        real = self.storage.get_run_by_id
        with mock.patch.object(self.storage, "get_run_by_id", lambda run_id: None if run_id == "lost" else real(run_id)):
            self.refused_with("run_without_folder")
        self.assertEqual((["lost"], self.removed("first", "last")), (self.left(), self.storage.calls))

    def test_a_run_that_is_gone_between_the_list_and_its_lookup_loses_no_log_file_and_the_others_go(self) -> None:
        self.due("first", "gone", "last")

        def another_hand() -> None:
            self.storage.runs = [run for run in self.storage.runs if run.run_id != "gone"]

        self.storage.between = another_hand
        self.refused_with("run_without_folder")
        self.assertEqual(([], self.removed("first", "last")), (self.left(), self.storage.calls))

    def test_a_write_that_leaves_no_folder_keeps_the_run_and_the_others_go(self) -> None:
        self.due("first", "lost", "last")
        with mock.patch.object(self.module, "write_run_folder", lambda instance, run: None if run.run_id == "lost" else self.write(instance, run)):
            self.refused_with("run_without_folder")
        self.assertEqual((["lost"], self.removed("first", "last")), (self.left(), self.storage.calls))

    def test_a_page_of_runs_that_get_no_folder_hides_no_due_run_after_it(self) -> None:
        lost = [f"lost{number}" for number in range(PAGE)]
        self.due(*lost, "last")
        with mock.patch.object(self.module, "write_run_folder", lambda instance, run: None if run.run_id in lost else self.write(instance, run)):
            self.refused_with("run_without_folder")
        self.assertEqual((lost, self.removed("last")), (self.left(), self.storage.calls))

    def test_a_pass_that_its_bound_cuts_fails_with_its_own_words_and_the_next_days_go_on(self) -> None:
        names = [f"old{number}" for number in range(2 * PAGE + 3)]
        self.due(*names)
        with mock.patch.object(self.module, "MAX_BATCHES", 1):
            for left in (PAGE + 3, 3):
                self.refused_with("prune_pass_not_ended")
                self.assertEqual(left, len(self.left()))
        self.prune()
        self.assertEqual([], self.left())

    def test_runs_that_are_not_due_before_the_bound_hide_a_due_run_only_until_they_are_due(self) -> None:
        """The job starts at the first stored run each day. What fills its pages ended, so it is due itself at the latest 30 days after its end."""
        for number in range(PAGE):
            self.storage.add(f"waited{number}", created=NOW - 60 * DAY, ended=NOW - DAY)
        self.due("old")
        with mock.patch.object(self.module, "MAX_BATCHES", 1):
            self.refused_with("prune_pass_not_ended")
            self.assertIn("old", self.left())
        with mock.patch.object(self.module, "MAX_BATCHES", 2), mock.patch(f"{__name__}.NOW", NOW + 30 * DAY):
            self.prune()
        self.assertEqual([], self.left())

    def test_a_cut_pass_with_a_run_that_has_no_folder_says_both(self) -> None:
        self.due("lost", *(f"old{number}" for number in range(PAGE)))
        with (
            mock.patch.object(self.module, "MAX_BATCHES", 1),
            mock.patch.object(self.module, "write_run_folder", lambda instance, run: None if run.run_id == "lost" else self.write(instance, run)),
        ):
            lines = self.refused_with("prune_pass_not_ended")
        self.assertIn(results.TABLE["run_without_folder"].advice, lines)

    def test_a_run_that_another_hand_deletes_between_two_pages_hides_no_due_run(self) -> None:
        for number in range(PAGE):
            self.storage.add(f"waited{number}", created=NOW - 60 * DAY, ended=NOW - DAY)
        self.storage.add("old", created=NOW - 50 * DAY, ended=NOW - 45 * DAY)
        self.storage.between = lambda: self.storage.delete_run(f"waited{PAGE - 1}") if len(self.storage.reads) == 1 else None
        self.prune()
        self.assertNotIn("old", self.left())


if __name__ == "__main__":
    unittest.main()

"""The rules of the record load's Spark job (``spark/record_load.py``), which need no Spark: the plan, the verified sources, the CSV text and the order.

Failure modes covered here, each with a passing control:

- A plan that is not of its closed form (a field missing, unknown, mistyped or named twice; other tables or another order; a branch that is not a scratch
  branch of the run, the load branch included; a copy key that is not the read key of the run, the table and the SHA-256; a bad hash, size or version ID) is
  refused before any read.
- A copy whose exact version is gone, or whose size or SHA-256 differs from the plan, is refused before any write. So is a track list that cannot be read, or is
  not the pinned size and SHA-256.
- Text that is not CSV with one field for each header column (not UTF-8, bad quoting, a short or long row, an empty or repeated column name, no header, a
  track list with other columns) is refused before any write. Every value stays the published string.
- The load branch that is missing, a tag, or not at the recorded head, also after the session is opened, is refused with nothing written.
- No refusal holds a value, a row count or a column of the data.
- The checks' reader reads the same file otherwise than the job: Spark's CSV reader turns a quoted CRLF into a line feed unless it is told the file's record
  ending, so it must be given the ending of the header line. This case holds the reader's settings; the two real readers are compared on this fixture in Spark
  by the offline proof (``tests/e2e/record_load.py``).
"""

from __future__ import annotations

import hashlib
import importlib
import json
import sys
import tempfile
import unittest
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.ingestion.record_copy import Copied
from scripts.ingestion.record_definitions import TABLES, read_key
from spark import record_load as rules
from spark import table_checks as table_rules
from tests.fast.memory_store import MemoryStore

checks: Any = importlib.import_module("spark.jobs.table_checks")
RUN = "run_20261127_ab12cd34"
# The job writes on the scratch branch of its attempt, never on the load branch.
BRANCH = f"scratch_{RUN}_0123abcd"
BASE = "a" * 64
CLINICAL = '﻿caseid,subjectid,note\n0001,00042," padded "\n0002,00042,\n0003,00043,"a ""quoted"", comma\nand line"\n'.encode()
LAB = "caseid,dt,name,result\n0001,10,cr,0.9\n0001,10,cr,0.9\n0002,-5,Na+,µ\n".encode()
TRACKS = b"caseid,tname,tid\n1,SNUADC/ART,00aa\n2,Solar8000/HR,00bb\n"
HELD_OUT_VALUE = "9137-held-out-value"


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class Sources:
    """The two copies at their read keys in a stand-in bucket, and the track list as its address would give it."""

    def __init__(self, clinical: bytes = CLINICAL, lab: bytes = LAB, tracks: bytes = TRACKS) -> None:
        self.store = MemoryStore()
        self.tracks = tracks
        self.pin_size, self.pin_sha256 = len(tracks), sha(tracks)
        copies = []
        for table, data in (("clinical_data", clinical), ("lab_data", lab)):
            key = read_key(RUN, next(item for item in TABLES if item.name == table), sha(data))
            version = self.store.put_object(key, data)
            copies.append(Copied(table, f"vitaldb/1.0.0/{table}.csv", key, version.version_id, sha(data), len(data)))
        self.copies = tuple(copies)

    def text(self) -> str:
        return rules.plan_text(RUN, BRANCH, BASE, self.store.bucket, self.copies)

    def plan(self) -> rules.LoadPlan:
        return rules.parse_plan(self.text())


def replace_bytes(store: MemoryStore, key: str, version_id: str, data: bytes) -> None:
    """Plant other bytes under one version ID, which a real bucket never does: the job must still refuse what it reads."""
    store.history[key] = [replace(item, data=data) if item.version.version_id == version_id else item for item in store.history[key]]


class Writer:
    """The lake as the job writes it: each call in order."""

    application_id = "local-1700000000000"

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.written: dict[str, tuple[list[str], list[list[str]]]] = {}
        self.closed = False

    def prepare(self) -> None:
        self.calls.append("prepare")

    def write(self, table: str, data: Any) -> None:
        self.calls.append(f"write {table}")
        self.written[table] = data

    def close(self) -> None:
        self.closed = True


class Job:
    """One run of the job's order over the stand-ins. ``heads`` are the answers of the branch reads in turn, the last one repeated."""

    def __init__(self, sources: Sources | None = None, heads: tuple[tuple[str, str] | None, ...] = (("BRANCH", BASE),)) -> None:
        self.sources = sources or Sources()
        self.heads = list(heads)
        self.writer = Writer()
        self.opened = 0
        self.log: list[str] = []

    def reference(self, name: str) -> tuple[str, str] | None:
        self.log.append(f"reference {name}")
        return self.heads.pop(0) if len(self.heads) > 1 else self.heads[0]

    def open_writer(self, branch: str) -> Writer:
        self.opened += 1
        self.log.append(f"open {branch}")
        return self.writer

    def fetch(self) -> bytes:
        self.log.append("fetch track list")
        return self.sources.tracks

    def run(self) -> str:
        return rules.load_tables(
            self.sources.plan(),
            store=self.sources.store,
            fetch_track_list=self.fetch,
            track_size=self.sources.pin_size,
            track_sha256=self.sources.pin_sha256,
            prepare_table=lambda header, columns: (header, columns),
            reference=self.reference,
            open_writer=self.open_writer,
        )


class PlanTest(unittest.TestCase):
    def test_control_the_plan_that_the_controller_writes_is_read_back_whole(self) -> None:
        sources = Sources()
        plan = sources.plan()
        self.assertEqual((RUN, BRANCH, BASE, sources.store.bucket), (plan.run_id, plan.branch, plan.base_hash, plan.bucket))
        self.assertEqual(
            [(copy.table, copy.key, copy.version_id, copy.sha256, copy.size) for copy in sources.copies],
            [(copy.table, copy.key, copy.version_id, copy.sha256, copy.size) for copy in plan.copies],
        )

    def test_every_change_to_the_closed_form_is_refused(self) -> None:
        good = json.loads(Sources().text())
        edits: dict[str, Callable[[dict[str, Any]], object]] = {
            "another format": lambda plan: plan.update(format="record_load_plan_0"),
            "a field added": lambda plan: plan.update(extra=1),
            "a field missing": lambda plan: plan.pop("base_hash"),
            "a run ID that is not a plain name": lambda plan: plan.update(run_id="../x", branch="load_../x"),
            "the default branch": lambda plan: plan.update(branch="main"),
            "another run's branch": lambda plan: plan.update(branch="scratch_other_0123abcd"),
            "the load branch of the run": lambda plan: plan.update(branch=f"load_{RUN}"),
            "a scratch branch without its eight hex digits": lambda plan: plan.update(branch=f"scratch_{RUN}_0123abc"),
            "a scratch branch of a longer run ID": lambda plan: plan.update(branch=f"scratch_{RUN}_x_0123abcd"),
            "a base hash that is not 64 hex digits": lambda plan: plan.update(base_hash="A" * 64),
            "a bucket that is not a name": lambda plan: plan.update(bucket="a/b"),
            "one copy": lambda plan: plan["copies"].pop(),
            "the tables in another order": lambda plan: plan["copies"].reverse(),
            "a third copy": lambda plan: plan["copies"].append(dict(plan["copies"][0])),
            "a copy field added": lambda plan: plan["copies"][0].update(extra=1),
            "a key outside the run's read prefix": lambda plan: plan["copies"][0].update(key="landing/x/clinical_data.csv"),
            "a key of another table": lambda plan: plan["copies"][0].update(key=plan["copies"][1]["key"]),
            "a SHA-256 that its key does not carry": lambda plan: plan["copies"][0].update(sha256="b" * 64),
            "a null version ID": lambda plan: plan["copies"][0].update(version_id="null"),
            "an empty version ID": lambda plan: plan["copies"][0].update(version_id=""),
            "a size of zero": lambda plan: plan["copies"][0].update(size=0),
            "a size that is true": lambda plan: plan["copies"][0].update(size=True),
            "a size above the limit": lambda plan: plan["copies"][0].update(size=rules.SOURCE_LIMIT_BYTES + 1),
        }
        for label, edit in edits.items():
            with self.subTest(label):
                document = json.loads(json.dumps(good))
                edit(document)
                with self.assertRaises(rules.RecordRulesError):
                    rules.parse_plan(json.dumps(document))
        for label, text in (("not JSON", "{"), ("a list", "[]"), ("a name twice", Sources().text().replace('"run_id"', '"bucket": "x", "run_id"'))):
            with self.subTest(label), self.assertRaises(rules.RecordRulesError):
                rules.parse_plan(text)


class ResultTest(unittest.TestCase):
    def test_control_the_result_line_names_the_writer_and_is_read_back(self) -> None:
        plan = Sources().plan()
        self.assertEqual("local-1", rules.parse_result(f"noise\n{rules.result_line(plan, 'local-1')}\n", plan))

    def test_no_line_two_lines_or_a_result_of_another_plan_is_refused(self) -> None:
        plan = Sources().plan()
        line = rules.result_line(plan, "local-1")
        cases = {
            "no line": "",
            "two lines": f"{line}\n{line}\n",
            "another run": line.replace(RUN, "run_other"),
            "another base": line.replace(BASE, "b" * 64),
            "no writer": rules.result_line(plan, ""),
            "a writer with a blank": rules.result_line(plan, "a b"),
            "not JSON": f"{rules.RESULT_PREFIX}{{",
        }
        for label, stdout in cases.items():
            with self.subTest(label), self.assertRaises(rules.RecordRulesError):
                rules.parse_result(stdout, plan)


class ParseTest(unittest.TestCase):
    def table(self, data: bytes) -> tuple[list[str], list[list[str]]]:
        return rules.parse_table("lab_data", data)

    def test_every_value_stays_the_published_string(self) -> None:
        header, columns = rules.parse_table("clinical_data", CLINICAL)
        self.assertEqual(["caseid", "subjectid", "note"], header, "the byte order mark is not part of the first name")
        self.assertEqual([["0001", "0002", "0003"], ["00042", "00042", "00043"], [" padded ", "", 'a "quoted", comma\nand line']], columns)
        self.assertEqual([["0001", "0001", "0002"], ["10", "10", "-5"], ["cr", "cr", "Na+"], ["0.9", "0.9", "µ"]], self.table(LAB)[1])

    def test_a_quoted_empty_field_a_crlf_ending_and_a_blank_last_line_are_read_as_the_checks_read_them(self) -> None:
        self.assertEqual((["a", "b"], [["1"], [""]]), self.table(b'a,b\r\n1,""\r\n\r\n'))

    def test_a_table_with_no_row_has_empty_columns(self) -> None:
        self.assertEqual((["a", "b"], [[], []]), self.table(b"a,b\n"))

    def test_text_that_is_not_a_csv_table_is_refused_and_the_message_holds_no_value(self) -> None:
        cases = {
            "not UTF-8": b"a,b\n1," + HELD_OUT_VALUE.encode() + b"\xff\n",
            "a short row": f"a,b\n{HELD_OUT_VALUE}\n".encode(),
            "a long row": f"a,b\n1,2,{HELD_OUT_VALUE}\n".encode(),
            "an open quote": f'a,b\n1,"{HELD_OUT_VALUE}\n'.encode(),
            "text after a closing quote": f'a,b\n1,"x"{HELD_OUT_VALUE}\n'.encode(),
            "no header": b"",
            "an empty column name": f"a,\n1,{HELD_OUT_VALUE}\n".encode(),
            "a repeated column name": f"a,a\n1,{HELD_OUT_VALUE}\n".encode(),
        }
        for label, data in cases.items():
            with self.subTest(label):
                with self.assertRaises(rules.SourceDiffers) as raised:
                    self.table(data)
                self.assertNotIn(HELD_OUT_VALUE, str(raised.exception))
                self.assertIsNone(raised.exception.__cause__)
                self.assertTrue(raised.exception.__suppress_context__ or raised.exception.__context__ is None)


# A quoted CRLF, a lone quoted line feed and a lone quoted carriage return, in a file whose records end in CRLF.
QUOTED_BREAKS = b'caseid,note,tail\r\n0001,"AA\r\nBB","x\ny"\r\n0002,"CC\rDD",""\r\n'


class CheckerReaderTest(unittest.TestCase):
    def reader_options(self, data: bytes) -> dict[str, str]:
        """The options that the checks give Spark's CSV reader for a staged file, with Spark itself stood in for."""
        session = mock.MagicMock()
        reader = session.read.format.return_value.schema.return_value
        reader.option.return_value = reader
        spark = mock.MagicMock()
        with (
            tempfile.TemporaryDirectory() as scratch,
            mock.patch.dict(sys.modules, {"pyspark": spark, "pyspark.sql": spark.sql, "pyspark.sql.types": spark.sql.types}),
        ):
            path = Path(scratch) / "staged.csv"
            path.write_bytes(data)
            entry = table_rules.PlanTable("clinical_data", 1, path.name, hashlib.sha256(data).hexdigest(), len(data))
            verified = checks.verified_staged_file(path, entry)
            if verified is None:
                self.fail("the staged file is the plan's file")
            checks.source_frame(session, path, checks.staged_columns(verified), checks.record_ending(verified))
        return {call.args[0]: call.args[1] for call in reader.option.call_args_list}

    def test_the_job_keeps_a_quoted_crlf_as_the_file_publishes_it(self) -> None:
        header, columns = rules.parse_table("clinical_data", QUOTED_BREAKS)
        self.assertEqual(
            (["caseid", "note", "tail"], [["0001", "0002"], ["AA\r\nBB", "CC\rDD"], ["x\ny", ""]]), (header, columns), "the control: the job's side"
        )

    def test_the_checks_tell_spark_the_record_ending_of_the_header_line_so_a_quoted_crlf_is_kept(self) -> None:
        for data, ending in (
            (QUOTED_BREAKS, "\r\n"),
            (b'\xef\xbb\xbfa,b\r\n1,"x\r\n"\r\n', "\r\n"),
            (b'a,b\n1,"x\r\ny"\n', "\n"),
            (b'a,b\r1,"x\r\ny"\r', "\r"),
        ):
            with self.subTest(ending=ending, data=data[:12]):
                self.assertEqual(ending, self.reader_options(data).get("lineSep"))

    def test_a_header_with_no_record_ending_names_none(self) -> None:
        options = self.reader_options(b"a,b")
        self.assertNotIn("lineSep", options)
        self.assertEqual("true", options["multiLine"])


class OrderTest(unittest.TestCase):
    def test_control_every_source_is_verified_before_the_branch_is_read_and_the_three_tables_are_written_in_order(self) -> None:
        job = Job()
        self.assertEqual(Writer.application_id, job.run())
        self.assertEqual(["fetch track list", f"reference {BRANCH}", f"open {BRANCH}", f"reference {BRANCH}"], job.log)
        self.assertEqual(["prepare", "write clinical_data", "write lab_data", "write track_list"], job.writer.calls)
        self.assertEqual(["caseid", "tname", "tid"], job.writer.written["track_list"][0])
        self.assertTrue(job.writer.closed)

    def refused_before_any_write(self, job: Job, expected: type[Exception]) -> None:
        with self.assertRaises(expected):
            job.run()
        self.assertEqual([], job.writer.calls, "nothing was written")

    def test_a_copy_whose_exact_version_is_gone_is_refused(self) -> None:
        job = Job()
        gone = job.sources.copies[1]
        job.sources.store.remove_version(gone.key, gone.version_id)
        job.sources.store.put_object(gone.key, LAB)
        self.refused_before_any_write(job, rules.SourceDiffers)
        self.assertEqual(0, job.opened, "no session was opened")

    def test_only_the_planned_version_is_read_even_when_a_newer_one_holds_the_right_bytes_or_other_bytes_are_current(self) -> None:
        job = Job()
        job.sources.store.put_object(job.sources.copies[0].key, b"caseid\n9\n")
        self.assertEqual(Writer.application_id, job.run())
        self.assertEqual(["0001", "0002", "0003"], job.writer.written["clinical_data"][1][0])

    def test_a_copy_whose_bytes_or_size_differ_from_the_plan_is_refused(self) -> None:
        for label, other in (("same length", CLINICAL[:-2] + b"!\n"), ("longer", CLINICAL + b"x"), ("shorter", CLINICAL[:-1])):
            with self.subTest(label):
                job = Job()
                copy = job.sources.copies[0]
                replace_bytes(job.sources.store, copy.key, copy.version_id, other)
                self.refused_before_any_write(job, rules.SourceDiffers)

    def test_a_track_list_that_is_not_the_pinned_one_or_cannot_be_read_is_refused(self) -> None:
        for label, tracks in (("same length", TRACKS.replace(b"00bb", b"00bc")), ("longer", TRACKS + b"3,x,y\n"), ("empty", b"")):
            with self.subTest(label):
                job = Job()
                job.sources.tracks = tracks
                self.refused_before_any_write(job, rules.SourceDiffers)

        def unreachable() -> bytes:
            raise OSError(HELD_OUT_VALUE)

        job = Job()
        job.fetch = unreachable  # type: ignore[method-assign]
        with self.assertRaises(rules.SourceDiffers) as raised:
            job.run()
        self.assertNotIn(HELD_OUT_VALUE, str(raised.exception))
        self.assertEqual([], job.writer.calls)

    def test_a_pinned_track_list_with_other_columns_is_refused(self) -> None:
        self.refused_before_any_write(Job(Sources(tracks=b"caseid,name,tid\n1,x,y\n")), rules.SourceDiffers)

    def test_a_last_table_that_does_not_parse_is_refused_before_the_first_write(self) -> None:
        self.refused_before_any_write(Job(Sources(tracks=b"caseid,tname,tid\n1,x\n")), rules.SourceDiffers)

    def test_a_branch_that_is_missing_a_tag_or_away_from_the_recorded_head_is_refused_with_nothing_written_and_no_session(self) -> None:
        for label, head in (("missing", None), ("a tag", ("TAG", BASE)), ("moved", ("BRANCH", "b" * 64))):
            with self.subTest(label):
                job = Job(heads=(head,))
                self.refused_before_any_write(job, rules.BranchNotAtBase)
                self.assertEqual(0, job.opened)

    def test_a_branch_that_moves_while_the_session_starts_is_refused_with_nothing_written(self) -> None:
        job = Job(heads=(("BRANCH", BASE), ("BRANCH", "b" * 64)))
        self.refused_before_any_write(job, rules.BranchNotAtBase)
        self.assertTrue(job.writer.closed)

    def test_the_session_is_closed_when_a_write_fails(self) -> None:
        job = Job()

        def fail(table: str, data: Any) -> None:
            raise RuntimeError("write failed")

        job.writer.write = fail  # type: ignore[method-assign]
        with self.assertRaisesRegex(RuntimeError, "write failed"):
            job.run()
        self.assertTrue(job.writer.closed)


if __name__ == "__main__":
    unittest.main()

"""Every entry point that takes a path refuses a recording before it reads it: a recording given as the file itself, through a link or through a second name,
and a pipe at the path is refused without a wait.

Isolation is needed because a recording never enters the repository and the entry points must be judged by what they read, which their output does not show. The
stand-in recording is a synthetic case file, built from the file format. A case reads it through the command or function that takes the path, and watches that
no file object is ever made over its contents: only the check of its first two bytes may read from it.

Failure modes covered here:

- The patient split job reads and hashes a recording given as ``--fixed-sample``, or waits on a pipe before its deadline starts.
- ``--selection``, ``--checksum-list``, ``--pairings``, ``--result``, ``--reference``, ``--job``, ``--log``, ``--samples``, ``--file``, ``--manifest-reference``
  or the replay's manifest reference reads a recording before it refuses it, follows a link to it or waits on a pipe.
- A text input over its role's size limit is read before it is refused.
- ``fetch_list`` reads and hashes a file at ``--output`` that is not its own: a recording, a link or a second name.
- A release pin is read through a link or a second name, or a pipe at its path is waited on.
- The table checks job reads its plan or hashes a staged file through a link or a second name, or hashes a recording staged under a table's name.
- An input that is no UTF-8 text ends in a traceback, or a staged file of the plan's size with other bytes passes.
- A file that changes its size after the check of the opened file is read past that size or taken as read: a manifest reference that grew past its limit
  reserves its run ID, which the worker then refuses and a corrected submit cannot take.
- The table checks job holds a whole staged file in memory to hash it, or reads a staged file that its plan declares larger than any table.
- A staged file replaced after its hash was checked gives the column names, or Spark reads a file that is no longer the verified one and the job still prints a
  result.
- ``publish --selection`` or the probe's ``sample --reference`` reads its input without the guard.
- ``fetch_list`` reads, downloads, makes a folder or writes through a linked folder on the way to ``--output``, also when a ``..`` after a link makes the
  normalized path look real, or reads the release pin before it refuses such a path.
- A read under the guard takes more from the file than one byte over the size that was judged, because it is buffered.
- A staged file's header is read again after its digest, or a result is given for a staged file that is no longer the verified one, whatever the check found.
- A staged file changes after its own table's checks ended, during a later table's checks, while the session stops or while the result is built, and the
  job still prints the combined result.
- A header line ending in a carriage return and a line feed is counted without one of its two bytes, so a line one byte over the limit is taken.
- An error while the Spark session starts ends in a traceback that shows its message, or is reported as a plan that cannot be read.
- The check of a text input's first two bytes takes more from a file than one byte over a judged size shorter than those two bytes.
- A staged file whose header is no UTF-8 text, holds no column names or is over its limit ends in a traceback that shows its bytes.
- A malformed staged row or any other Spark error reaches the job's log or its standard error with the row's text: a read that fails on the row, a log level
  that lets Spark log the error, or an uncaught error whose message quotes it. What real Spark writes is checked by a local run outside this module.
"""

from __future__ import annotations

import builtins
import contextlib
import hashlib
import importlib
import io
import json
import os
import stat
import sys
import tempfile
import time
import tracemalloc
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from replay.service import serve
from scripts import results
from scripts.held_output import notice_row
from scripts.ingestion import cli, connection, copy_cost, copy_probe, fetch_list, record_run, selection, staging_peak, table_checks, track_list
from scripts.ingestion.closed import ClosedInputError
from scripts.ingestion.notice import Code, Notice, Subject, render
from scripts.sample import candidates
from scripts.sample.candidates import CANDIDATES_FILE, INPUT_FILE_LIMIT_BYTES, RELEASE_FILE
from scripts.sample.publisher import PublisherError
from spark import split_table
from spark import table_checks as rules
from spark.jobs import patient_split
from spark.settings import SettingsError
from tests.fast.fake_vitaldb import installed
from tests.fast.ingestion_support import landed_set, pin_the_synthetic_list, tracked_pin
from tests.fast.test_ingestion_cli import Workspace
from tests.fast.test_verified_tracks import ARTERIAL_FILE, deadline
from tests.fast.whole_reply import reply_row

# The two Spark jobs import pyspark inside their functions, which the development environment does not hold, so they are loaded untyped.
bronze_decode: Any = importlib.import_module("spark.jobs.bronze_decode")
table_checks_job: Any = importlib.import_module("spark.jobs.table_checks")
# A stand-in recording: a synthetic case file, gzip-compressed as every case file of the release is, and smaller than every role's size limit.
RECORDING = ARTERIAL_FILE
KINDS = ("the recording itself", "a link to it", "a second name of it", "a pipe")
PIN_KINDS = ("a link to the pin", "a second name of the pin", "a pipe", "a link to a recording", "the recording itself")


def setUpModule() -> None:
    pin_the_synthetic_list()


def outcome(command: Callable[..., int], *arguments: object) -> tuple[int, str, str]:
    output, errors = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
        code = command(*arguments)
    return code, output.getvalue(), errors.getvalue()


def cannot_read(subject: Subject) -> str:
    return render(Notice(Code.CANNOT_READ, subject=subject)) + "\n"


def shown_cannot_read(subject: Subject) -> str:
    """The line that a command ends with when it cannot read ``subject``: the row of the notice in the result table (``held_output.notice_row``)."""
    return results.line(str(notice_row(Notice(Code.CANNOT_READ, subject=subject))))


@contextlib.contextmanager
def watched_contents(target: Path) -> Iterator[list[str]]:
    """What reads the contents of the file at ``target``: each file object made over it, by any name, each ``os.read`` that takes bytes of it and each
    ``os.pread`` of more than two bytes of it."""
    inode = os.stat(target).st_ino
    seen: list[str] = []
    real_open, real_pread, real_read = io.open, os.pread, os.read

    def opened(file: Any, *arguments: Any, **named: Any) -> Any:
        handle = real_open(file, *arguments, **named)
        if os.fstat(handle.fileno()).st_ino == inode:
            seen.append("a file object")
        return handle

    def pread(descriptor: int, size: int, offset: int) -> bytes:
        if os.fstat(descriptor).st_ino == inode and offset + size > 2:
            seen.append(f"{size} bytes at {offset}")
        return real_pread(descriptor, size, offset)

    def read(descriptor: int, size: int) -> bytes:
        data = real_read(descriptor, size)
        if data and os.fstat(descriptor).st_ino == inode:
            seen.append("a read")
        return data

    with (
        mock.patch.object(io, "open", opened),
        mock.patch.object(builtins, "open", opened),
        mock.patch.object(os, "pread", pread),
        mock.patch.object(os, "read", read),
    ):
        yield seen


@contextlib.contextmanager
def offsets_at_close(target: Path) -> Iterator[list[int]]:
    """How far into the file at ``target`` each descriptor of it had been read when it was closed: the position that the reads on the descriptor itself left,
    whatever a buffer above it handed on."""
    inode = os.stat(target).st_ino
    found: list[int] = []
    real_close = os.close

    def close(descriptor: int) -> None:
        status = os.fstat(descriptor)
        if status.st_ino == inode and stat.S_ISREG(status.st_mode):
            found.append(os.lseek(descriptor, 0, os.SEEK_CUR))
        real_close(descriptor)

    with mock.patch.object(os, "close", close):
        yield found


@contextlib.contextmanager
def grows_after_the_check(target: Path, extra: bytes) -> Iterator[None]:
    """Append ``extra`` to the file at ``target`` right after the check of the opened file, once: the size that was judged is then not the size that is read."""
    inode = os.stat(target).st_ino
    real_fstat = os.fstat
    grown: list[bool] = []

    def fstat(descriptor: int) -> os.stat_result:
        status = real_fstat(descriptor)
        if status.st_ino == inode and not grown:
            grown.append(True)
            with target.open("ab") as handle:
                handle.write(extra)
        return status

    with mock.patch.object(os, "fstat", fstat):
        yield


def peak_bytes(call: Callable[[], object]) -> int:
    """The most memory that Python held at one time during ``call``, above what it held before."""
    tracemalloc.start()
    try:
        before, _ = tracemalloc.get_traced_memory()
        tracemalloc.reset_peak()
        call()
        return tracemalloc.get_traced_memory()[1] - before
    finally:
        tracemalloc.stop()


class Entries(unittest.TestCase):
    """A folder with a stand-in recording, and each kind of path that must be refused before anything of it is read."""

    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="input_guards_")
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name).resolve()
        self.recording = self.folder / "stand_in.vital"
        self.recording.write_bytes(RECORDING)

    def entry(self, kind: str, name: str, target: Path | None = None) -> Path:
        """A path of ``kind`` under ``name``: to the stand-in recording, or to ``target``."""
        source = self.recording if target is None else target
        path = self.folder / name
        if kind.startswith("a link"):
            path.symlink_to(source)
        elif kind.startswith("a second name"):
            os.link(source, path)
        elif kind == "a pipe":
            os.mkfifo(path)
        else:
            path.write_bytes(source.read_bytes())
        return path

    @contextlib.contextmanager
    def refused_path(self, kind: str, name: str, target: Path | None = None) -> Iterator[tuple[Path, list[str]]]:
        """One kind of path under ``name`` in a subtest of its own, with a deadline and a watch on the contents of what it leads to (the stand-in recording
        unless ``target`` is given). The path is removed afterwards."""
        with self.subTest(kind):
            path = self.entry(kind, name, target)
            watched = path if kind == "the recording itself" else (target or self.recording)
            try:
                with deadline(), watched_contents(watched) as seen:
                    yield path, seen
            finally:
                path.unlink()


class WatchControl(Entries):
    def test_control_the_watch_sees_a_read_of_the_recording_by_any_name(self) -> None:
        for kind in ("the recording itself", "a link to it", "a second name of it"):
            with self.subTest(kind):
                path = self.entry(kind, "seen")
                with watched_contents(path if kind == "the recording itself" else self.recording) as seen:
                    path.read_bytes()
                self.assertEqual(["a file object"], seen)
                path.unlink()


class FixedSample(Entries):
    ENVIRONMENT = {"NESSIE_URI": "http://nessie:19120/api/v2", "WAREHOUSE_LOCATION": "file:///warehouse/"}

    def verify(self, path: Path) -> tuple[int, str, str]:
        result = self.folder / "result.json"
        with mock.patch.dict(os.environ, self.ENVIRONMENT), mock.patch.object(patient_split, "build_session", side_effect=AssertionError("a session")):
            found = outcome(patient_split.main, ["verify", "--branch", "b", "--fixed-sample", str(path), "--result", str(result)])
        result.unlink(missing_ok=True)
        return found

    def test_the_job_refuses_such_a_fixed_sample_before_it_hashes_it(self) -> None:
        hashes = mock.Mock(side_effect=AssertionError("the fixed sample was hashed"))
        for kind in KINDS:
            with self.refused_path(kind, "sample.tsv") as (path, seen):
                with mock.patch.object(split_table, "hashlib", SimpleNamespace(sha256=hashes)):
                    found = self.verify(path)
                self.assertEqual(((1, "", "patient_split: sample_file: failed\n"), []), (found, seen))

    def test_the_reader_refuses_the_tracked_file_through_a_link_or_a_second_name(self) -> None:
        copy = self.folder / "tracked_copy.tsv"
        copy.write_bytes(CANDIDATES_FILE.read_bytes())
        for kind in ("a link to it", "a second name of it"):
            with self.refused_path(kind, "sample.tsv", copy) as (path, seen):
                with self.assertRaises(split_table.PatientSplitError) as caught:
                    split_table.read_fixed_sample(path)
                self.assertEqual((["sample_file: failed"], []), (caught.exception.problems, seen))

    def test_control_the_tracked_file_of_its_own_is_read(self) -> None:
        self.assertEqual(split_table.FIXED_SAMPLE_ROWS, len(split_table.read_fixed_sample(CANDIDATES_FILE)))


class CandidateCommand(Entries):
    def test_a_recording_given_as_a_candidate_file_is_refused_from_its_first_two_bytes(self) -> None:
        for kind in KINDS:
            with self.refused_path(kind, "candidates.tsv") as (path, seen):
                found = outcome(candidates.main, ["check", "--candidates", str(path)])
                self.assertEqual(((1, "", "cannot read the candidate file\n"), []), (found, seen))


class Connection(Entries):
    def test_a_selection_that_is_no_text_file_of_its_own_is_refused(self) -> None:
        for kind in KINDS:
            with self.refused_path(kind, "selection.json") as (path, seen):
                found = outcome(connection.main, ["selection", "--selection", str(path)])
                self.assertEqual(((1, "", "cannot read the selection file\n"), []), (found, seen))


class IngestionCommands(Entries):
    """Each input of ``scripts.ingestion.cli`` in turn is the refused path, and the others are the real files of a synthetic release."""

    def setUp(self) -> None:
        super().setUp()
        self.work = Workspace(str(self.folder), landed_set())
        self.assertEqual((0, 0), (self.work.check()[0], self.work.publish()[0]))
        self.work.result.rename(self.folder / "passed_result.json")
        self.work.reference.rename(self.folder / "published_reference.json")

    def refused_input(self, name: str, subject: Subject, arguments: Callable[[Path], list[str]]) -> None:
        for kind in KINDS:
            with self.refused_path(kind, name) as (path, seen):
                found = self.work.run(*arguments(path))
                self.assertEqual(((1, "", shown_cannot_read(subject)), []), (found, seen))

    def check_arguments(self, **replaced: Path) -> list[str]:
        inputs = {"selection": self.work.selection, "checksum-list": self.work.checksum_list, "pairings": self.work.pairings} | {
            key.replace("_", "-"): path for key, path in replaced.items()
        }
        return ["check", *[word for key, path in inputs.items() for word in (f"--{key}", str(path))], "--result", str(self.folder / "new_result.json")]

    def test_the_selection(self) -> None:
        self.refused_input("given_selection", Subject.SELECTION, lambda path: self.check_arguments(selection=path))

    def test_the_checksum_list(self) -> None:
        self.refused_input("given_list", Subject.CHECKSUM_LIST, lambda path: self.check_arguments(checksum_list=path))

    def test_the_pairing_records(self) -> None:
        self.refused_input("given_pairings", Subject.PAIRINGS, lambda path: self.check_arguments(pairings=path))

    def test_the_check_result(self) -> None:
        def arguments(path: Path) -> list[str]:
            return ["publish", "--selection", str(self.work.selection), "--result", str(path), "--reference", str(self.folder / "new_reference.json")]

        self.refused_input("given_result", Subject.RESULT, arguments)

    def test_the_manifest_reference(self) -> None:
        self.refused_input("given_reference", Subject.REFERENCE, lambda path: ["verify", "--reference", str(path)])

    def test_the_selection_of_publish(self) -> None:
        def arguments(path: Path) -> list[str]:
            result = self.folder / "passed_result.json"
            return ["publish", "--selection", str(path), "--result", str(result), "--reference", str(self.folder / "new_reference.json")]

        self.refused_input("given_publish_selection", Subject.SELECTION, arguments)


class SizeLimits(unittest.TestCase):
    # The most that each role's input may hold. The full release's largest files are far under each: its selection is about 180 KB, its pairing records about
    # 1.3 MB and its check result about 3.1 MB.
    LIMITS = {
        Subject.SELECTION: 512 * 1024,
        Subject.CHECKSUM_LIST: 1024 * 1024,
        Subject.PAIRINGS: 4 * 1024 * 1024,
        Subject.RESULT: 8 * 1024 * 1024,
        Subject.REFERENCE: INPUT_FILE_LIMIT_BYTES,
        Subject.JOB_RECORD: INPUT_FILE_LIMIT_BYTES,
        Subject.JOB_LOG: 16 * 1024 * 1024,
        Subject.STAGING_SAMPLES: 16 * 1024 * 1024,
    }

    def test_each_role_s_input_is_read_at_its_limit_and_refused_one_byte_over_it_before_it_is_opened(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="input_limits_")))
        for role, limit in self.LIMITS.items():
            with self.subTest(role=role.name):
                path = folder / role.name
                path.write_bytes(b" " * limit)
                self.assertEqual(limit, len(cli.read_input(path, role)))
                path.write_bytes(b" " * (limit + 1))
                with watched_contents(path) as seen, self.assertRaises(cli.InputError) as caught:
                    cli.read_input(path, role)
                self.assertEqual((cannot_read(role), []), (f"{caught.exception}\n", seen))
                path.unlink()


class OneFileReaders(Entries):
    """Each entry point that reads one text input of its own, with an uncompressed file that is over its role's limit or is no UTF-8 text."""

    def readers(self) -> dict[str, tuple[int, Callable[[Path], Any]]]:
        def staged(path: Path) -> object:
            return TableChecksJob("staged_check").staged_check(path)

        def decode(path: Path) -> object:
            with mock.patch.object(bronze_decode, "start_deadline"):
                return outcome(bronze_decode.main, ["--branch", "b", "--manifest-reference", str(path)])

        def plan(path: Path) -> object:
            with mock.patch.object(table_checks_job, "start_deadline"), mock.patch.object(table_checks_job, "build_session", side_effect=AssertionError):
                return outcome(table_checks_job.main, ["--staging", str(path.parent)])

        def replay_inputs(path: Path) -> object:
            with installed():
                inputs = importlib.import_module("replay.service.inputs")
                with self.assertRaises(inputs.InputError), mock.patch.object(inputs, "open_store", side_effect=AssertionError("a store")):
                    inputs.verify_inputs(SimpleNamespace(manifest_reference=str(path)))
            return None

        def submitted(path: Path) -> object:
            with self.assertRaises(serve.SubmitError):
                serve.read_submission(path, io.BytesIO(b"{}"))
            return None

        def fixed_sample(path: Path) -> object:
            with self.assertRaises(split_table.PatientSplitError):
                split_table.read_fixed_sample(path)
            return None

        cost = ["--region", "us-west-2", "--since", "2026-11-26T00:00:00Z", "--output", str(self.folder / "cost.json")]
        return {
            "the fixed sample": (INPUT_FILE_LIMIT_BYTES, fixed_sample),
            "the selection of the connection": (512 * 1024, lambda path: outcome(connection.main, ["selection", "--selection", str(path)])),
            "the copy cost's result": (8 * 1024 * 1024, lambda path: outcome(copy_cost.main, ["--result", str(path), *cost])),
            "the record load's reference": (
                INPUT_FILE_LIMIT_BYTES,
                lambda path: outcome(record_run.main, ["load", "--run-id", "run_one", "--reference", str(path)], {}),
            ),
            "the decoder's reference": (INPUT_FILE_LIMIT_BYTES, decode),
            "the replay's inputs": (INPUT_FILE_LIMIT_BYTES, replay_inputs),
            "the table checks plan": (INPUT_FILE_LIMIT_BYTES, plan),
            "a staged file of another size than its plan's": (len(RECORDING), staged),
            "the submitted reference": (INPUT_FILE_LIMIT_BYTES, submitted),
        }

    def test_a_file_one_byte_over_its_limit_is_refused_before_it_is_opened(self) -> None:
        for number, (name, (limit, read)) in enumerate(self.readers().items()):
            with self.subTest(name):
                folder = self.folder / f"over_{number}"
                folder.mkdir()
                path = folder / ("plan.json" if name == "the table checks plan" else "lab_data.csv")
                path.write_bytes(b" " * (limit + 1))
                with watched_contents(path) as seen:
                    read(path)
                self.assertEqual([], seen)

    def test_bytes_that_are_no_utf_8_text_are_refused_with_fixed_text_and_no_traceback(self) -> None:
        for number, (name, (_, read)) in enumerate(self.readers().items()):
            if name in ("a staged file of another size than its plan's", "the submitted reference", "the fixed sample"):
                continue
            with self.subTest(name):
                folder = self.folder / f"binary_{number}"
                folder.mkdir()
                path = folder / ("plan.json" if name == "the table checks plan" else "input")
                path.write_bytes(b"\xff\xfe not text")
                found = read(path)
                if found is not None:
                    self.assertNotEqual(0, found[0])
                    self.assertNotIn("not text", found[2])


class ProbeAndSamplerCommands(Entries):
    def test_the_probe_s_job_record_and_log_and_its_reference(self) -> None:
        record, log = self.folder / "job_record.json", self.folder / "job.log"
        record.write_text(json.dumps({"status": "succeeded", "rowsSynced": 1, "bytesSynced": 1}))
        log.write_text("done\n")
        cases: dict[str, tuple[Subject, Callable[[Path], list[str]]]] = {
            "the job record": (Subject.JOB_RECORD, lambda path: ["job", "--job", str(path), "--log", str(log)]),
            "the job log": (Subject.JOB_LOG, lambda path: ["job", "--job", str(record), "--log", str(path)]),
            "the reference": (Subject.REFERENCE, lambda path: ["landed", "--reference", str(path)]),
        }
        for name, (subject, arguments) in cases.items():
            for kind in KINDS:
                with self.refused_path(kind, f"given_{subject.name}") as (path, seen):
                    found = outcome(copy_probe.main, arguments(path))
                    self.assertEqual(((1, "", shown_cannot_read(subject)), []), (found, seen), name)

    def test_the_reference_of_the_probe_s_sample_is_refused_before_any_store_is_made(self) -> None:
        output = self.folder / "platform_sample.json"
        for kind in KINDS:
            with self.refused_path(kind, "sample_reference.json") as (path, seen):
                with mock.patch.object(copy_probe, "store_of", side_effect=AssertionError("a store")):
                    found = outcome(copy_probe.main, ["sample", "--reference", str(path), "--output", str(output)])
                self.assertEqual(((1, "", shown_cannot_read(Subject.REFERENCE)), [], False), (found, seen, output.exists()))

    def test_the_staging_samples(self) -> None:
        for kind in KINDS:
            with self.refused_path(kind, "samples.jsonl") as (path, seen):
                found = outcome(staging_peak.main, ["peak", "--samples", str(path), "--output", str(self.folder / "peak.json")])
                self.assertEqual(((1, "", "cannot read an input\n"), []), (found, seen))

    def test_the_copy_cost_s_check_result(self) -> None:
        for kind in KINDS:
            with self.refused_path(kind, "result.json") as (path, seen):
                arguments = ["--result", str(path), "--region", "us-west-2", "--since", "2026-11-26T00:00:00Z", "--output", str(self.folder / "cost.json")]
                found = outcome(copy_cost.main, arguments)
                self.assertEqual(((1, "", "the check result cannot be read\n"), []), (found, seen))

    def test_the_record_load_s_reference(self) -> None:
        for kind in KINDS:
            with self.refused_path(kind, "reference.json") as (path, seen):
                found = outcome(record_run.main, ["load", "--run-id", "run_one", "--reference", str(path)], {})
                # The one row of the refusal of this kind of path (its class's fixed text), and nothing else.
                self.assertEqual(((1, ""), True, []), (found[:2], reply_row(found[1], found[2], found[0]) in REFERENCE_REFUSALS, seen))


REFERENCE_REFUSALS = ("not_a_regular_file_with_one", "a_compressed_file_is_no_text")


class TrackListFile(Entries):
    def test_a_track_list_that_is_no_text_file_of_its_own_is_refused(self) -> None:
        for kind in KINDS:
            with self.refused_path(kind, "track_list.csv") as (path, seen):
                found = outcome(track_list.main, ["check", "--file", str(path)])
                self.assertEqual(((1, "", "the file cannot be read as CSV text\n"), []), (found, seen))

    def test_a_track_list_over_64_mib_is_refused_before_it_is_opened(self) -> None:
        path = self.folder / "track_list.csv"
        with path.open("wb") as handle:
            handle.truncate(64 * 1024 * 1024 + 1)
        with watched_contents(path) as seen:
            problems = track_list.file_problems(path, track_list.pinned_track_list())
        self.assertEqual((["the file cannot be read as CSV text"], []), (problems, seen))


class BronzeDecodeReference(Entries):
    def test_the_decoder_refuses_a_manifest_reference_that_is_no_text_file_of_its_own(self) -> None:
        for kind in KINDS:
            with self.refused_path(kind, "reference.json") as (path, seen):
                with mock.patch.object(bronze_decode, "start_deadline"):
                    found = outcome(bronze_decode.main, ["--branch", "b", "--manifest-reference", str(path)])
                self.assertEqual(((1, "", "bronze_decode: the manifest cannot be trusted\n"), []), (found, seen))


class ReplayReference(Entries):
    def test_submit_refuses_a_manifest_reference_file_that_is_no_text_file_of_its_own(self) -> None:
        for kind in KINDS:
            with self.refused_path(kind, "reference.json") as (path, seen):
                with self.assertRaises(serve.SubmitError) as caught:
                    serve.read_submission(path, io.BytesIO(b"{}"))
                self.assertEqual(("the manifest reference file cannot be read", []), (str(caught.exception), seen))

    def test_the_replay_s_inputs_refuse_such_a_reference_before_any_store_is_opened(self) -> None:
        with installed():
            inputs = importlib.import_module("replay.service.inputs")
            for kind in KINDS:
                with self.refused_path(kind, "reference.json") as (path, seen):
                    with mock.patch.object(inputs, "open_store", side_effect=AssertionError("a store")), self.assertRaises(inputs.InputError) as caught:
                        inputs.verify_inputs(SimpleNamespace(manifest_reference=str(path)))
                    self.assertEqual(("the manifest reference cannot be read", []), (str(caught.exception), seen))


class FetchedListOutput(Entries):
    def refused_output(self, path: Path) -> tuple[int, str, str]:
        with tracked_pin(), mock.patch.object(fetch_list, "download_key", side_effect=AssertionError("the publisher was read")):
            return outcome(fetch_list.main, ["--output", str(path)])

    def test_a_file_at_the_output_that_is_not_the_command_s_own_is_refused_before_it_is_read(self) -> None:
        expected = (1, "", render(Notice(Code.OUTPUT_EXISTS)) + "\n")
        for kind in KINDS:
            with self.refused_path(kind, "SHA256SUMS.txt") as (path, seen):
                self.assertEqual((expected, []), (self.refused_output(path), seen))

    def test_an_uncompressed_file_of_another_size_at_the_output_is_refused_before_it_is_read(self) -> None:
        path = self.folder / "SHA256SUMS.txt"
        path.write_bytes(b"another file\n")
        with watched_contents(path) as seen:
            found = self.refused_output(path)
        self.assertEqual(((1, "", render(Notice(Code.OUTPUT_EXISTS)) + "\n"), []), (found, seen))
        self.assertEqual(b"another file\n", path.read_bytes())

    def test_a_recording_of_exactly_the_pinned_size_at_the_output_is_refused_from_its_first_two_bytes(self) -> None:
        size = fetch_list.tracked_list_pin().size_bytes
        path = self.folder / "SHA256SUMS.txt"
        path.write_bytes((RECORDING + bytes(size))[:size])
        with watched_contents(path) as seen:
            found = self.refused_output(path)
        self.assertEqual(((1, "", render(Notice(Code.OUTPUT_EXISTS)) + "\n"), []), (found, seen))
        self.assertEqual(size, path.stat().st_size)

    def test_a_linked_folder_on_the_way_to_the_output_is_refused_before_anything_is_read_downloaded_or_made(self) -> None:
        data = b"0" * 64 + b" vital_files/0001.vital\n"
        pin = fetch_list.ListPin("vitaldb/1.0.0/SHA256SUMS.txt", len(data), hashlib.sha256(data).hexdigest())
        real = self.folder / "real"
        (real / "below").mkdir(parents=True)
        for held in (real / "SHA256SUMS.txt", real / "below" / "SHA256SUMS.txt"):
            held.write_bytes(data)
        linked = self.folder / "linked"
        linked.symlink_to(real)
        (real / "inner").symlink_to(real / "below")
        (self.folder / "away" / "deep").mkdir(parents=True)
        (self.folder / "to_deep").symlink_to(self.folder / "away" / "deep")
        (self.folder / "dangling").symlink_to(self.folder / "nowhere")
        before = sorted(str(item.relative_to(self.folder)) for item in self.folder.rglob("*"))
        outputs = {
            "the list in a linked folder": linked / "SHA256SUMS.txt",
            "the list below a linked folder": linked / "below" / "SHA256SUMS.txt",
            "a linked folder below a real one": real / "inner" / "SHA256SUMS.txt",
            "no list in a linked folder": linked / "absent.txt",
            "missing folders below a linked folder": linked / "new" / "SHA256SUMS.txt",
            "a step back out of a link": self.folder / "to_deep" / ".." / "SHA256SUMS.txt",
            "a step back out of a link to a folder beside it": real / "inner" / ".." / "SHA256SUMS.txt",
            "a missing folder, a step back and a linked folder": self.folder / "missing" / ".." / "linked" / "absent.txt",
            "a link that leads nowhere": self.folder / "dangling" / "SHA256SUMS.txt",
        }
        for name, path in outputs.items():
            with self.subTest(name):
                with (
                    mock.patch.object(fetch_list, "tracked_list_pin", return_value=pin),
                    mock.patch.object(fetch_list, "download_key", side_effect=AssertionError("the publisher was read")),
                    watched_contents(real / "SHA256SUMS.txt") as seen,
                    watched_contents(real / "below" / "SHA256SUMS.txt") as seen_below,
                ):
                    found = outcome(fetch_list.main, ["--output", str(path)])
                expected = (1, "", "a folder on the way to an output path is a link; name the output by the real path of its folder\n")
                self.assertEqual((expected, [], []), (found, seen, seen_below))
                self.assertEqual(before, sorted(str(item.relative_to(self.folder)) for item in self.folder.rglob("*")))

    def test_a_linked_output_is_refused_before_the_release_pin_or_the_list_is_read(self) -> None:
        real = self.folder / "real"
        (real / "below").mkdir(parents=True)
        listed = real / "SHA256SUMS.txt"
        listed.write_bytes(b"0" * 64 + b" vital_files/0001.vital\n")
        pin_copy = self.folder / "release.json"
        pin_copy.write_bytes(RELEASE_FILE.read_bytes())
        (self.folder / "linked").symlink_to(real)
        (real / "inner").symlink_to(real / "below")
        (self.folder / "to_list").symlink_to(listed)
        linked = "a folder on the way to an output path is a link; name the output by the real path of its folder\n"
        outputs = {
            "in a linked folder": (self.folder / "linked" / "SHA256SUMS.txt", linked),
            "a step back out of a link to a folder beside it": (real / "inner" / ".." / "SHA256SUMS.txt", linked),
            "a link at the output itself": (self.folder / "to_list", render(Notice(Code.OUTPUT_EXISTS)) + "\n"),
        }
        for name, (path, text) in outputs.items():
            with self.subTest(name):
                with (
                    mock.patch.object(fetch_list, "RELEASE_FILE", pin_copy),
                    mock.patch.object(fetch_list, "download_key", side_effect=AssertionError("the publisher was read")),
                    watched_contents(pin_copy) as pin_seen,
                    watched_contents(listed) as list_seen,
                ):
                    found = outcome(fetch_list.main, ["--output", str(path)])
                self.assertEqual(((1, "", text), [], []), (found, pin_seen, list_seen))

    def test_the_fetch_itself_refuses_a_step_back_out_of_a_link_before_it_reads_the_list(self) -> None:
        data = b"0" * 64 + b" vital_files/0001.vital\n"
        pin = fetch_list.ListPin("vitaldb/1.0.0/SHA256SUMS.txt", len(data), hashlib.sha256(data).hexdigest())
        real = self.folder / "real"
        (real / "below").mkdir(parents=True)
        (real / "SHA256SUMS.txt").write_bytes(data)
        (real / "inner").symlink_to(real / "below")
        never = mock.Mock(side_effect=AssertionError("the publisher was read"))
        with watched_contents(real / "SHA256SUMS.txt") as seen, self.assertRaises(ClosedInputError) as caught:
            fetch_list.fetch_checksum_list(real / "inner" / ".." / "SHA256SUMS.txt", pin, never)
        self.assertEqual(([Notice(Code.OUTPUT_LINKED)], []), (list(caught.exception.notices), seen))

    def test_control_a_step_back_between_real_folders_reads_the_list_there(self) -> None:
        data = b"0" * 64 + b" vital_files/0001.vital\n"
        pin = fetch_list.ListPin("vitaldb/1.0.0/SHA256SUMS.txt", len(data), hashlib.sha256(data).hexdigest())
        (self.folder / "real" / "below").mkdir(parents=True)
        (self.folder / "real" / "SHA256SUMS.txt").write_bytes(data)
        with (
            mock.patch.object(fetch_list, "tracked_list_pin", return_value=pin),
            mock.patch.object(fetch_list, "download_key", side_effect=AssertionError("the publisher was read")),
        ):
            found = outcome(fetch_list.main, ["--output", str(self.folder / "real" / "below" / ".." / "SHA256SUMS.txt")])
        self.assertEqual((0, render(Notice(Code.LIST_PRESENT)) + "\n", "the command finished\n"), found)

    def test_control_the_pinned_list_under_real_folders_is_read_and_not_downloaded_again(self) -> None:
        data = b"0" * 64 + b" vital_files/0001.vital\n"
        pin = fetch_list.ListPin("vitaldb/1.0.0/SHA256SUMS.txt", len(data), hashlib.sha256(data).hexdigest())
        (self.folder / "real").mkdir()
        (self.folder / "real" / "SHA256SUMS.txt").write_bytes(data)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(self.folder)
        for name, path in {"an absolute path": self.folder / "real" / "SHA256SUMS.txt", "a relative path": Path("real/SHA256SUMS.txt")}.items():
            with self.subTest(name):
                with (
                    mock.patch.object(fetch_list, "tracked_list_pin", return_value=pin),
                    mock.patch.object(fetch_list, "download_key", side_effect=AssertionError("the publisher was read")),
                    watched_contents(self.folder / "real" / "SHA256SUMS.txt") as seen,
                ):
                    found = outcome(fetch_list.main, ["--output", str(path)])
                self.assertEqual(((0, render(Notice(Code.LIST_PRESENT)) + "\n", "the command finished\n"), ["a read"]), (found, seen))

    def test_a_link_or_a_second_name_of_the_pinned_list_is_not_taken_for_the_list(self) -> None:
        data = b"0" * 64 + b" vital_files/0001.vital\n"
        pin = fetch_list.ListPin("vitaldb/1.0.0/SHA256SUMS.txt", len(data), hashlib.sha256(data).hexdigest())
        held = self.folder / "held.txt"
        held.write_bytes(data)
        self.assertTrue(fetch_list.holds_pinned_list(held, pin))
        for kind in ("a link to it", "a second name of it"):
            with self.refused_path(kind, "output.txt", held) as (path, seen):
                self.assertEqual((False, []), (fetch_list.holds_pinned_list(path, pin), seen))


class ReleasePins(Entries):
    """Each reader of the tracked release pin, with the pin replaced by a link or a second name of a true copy of it, by a pipe or by a link to a recording."""

    def setUp(self) -> None:
        super().setUp()
        self.copy = self.folder / "pin_copy.json"
        self.copy.write_bytes(RELEASE_FILE.read_bytes())

    def assert_refused(self, module: ModuleType, call: Callable[[], object], error: type[Exception], text: str) -> None:
        for kind in PIN_KINDS:
            target = self.recording if "recording" in kind else self.copy
            with self.refused_path(kind, "release.json", target) as (path, seen), mock.patch.object(module, "RELEASE_FILE", path):
                with self.assertRaises(error) as caught:
                    call()
                self.assertEqual((text, []), (str(caught.exception), seen))

    def test_a_true_pin_of_one_byte_over_64_kib_is_refused_by_each_reader_before_it_is_opened(self) -> None:
        padded = self.folder / "release.json"
        data = self.copy.read_bytes()
        padded.write_bytes(data + b" " * (INPUT_FILE_LIMIT_BYTES + 1 - len(data)))
        with tracked_pin():
            read_selection_pin = selection.pinned_values.__wrapped__
        readers: dict[str, tuple[ModuleType, Callable[[], object], type[Exception]]] = {
            "selection": (selection, read_selection_pin, selection.SelectionError),
            "fetch_list": (fetch_list, fetch_list.tracked_list_pin, PublisherError),
            "copy_probe": (copy_probe, copy_probe.tracked_pins, copy_probe.ProbeRefused),
            "track_list": (track_list, track_list.pinned_track_list, track_list.TrackListPinError),
            "table_checks": (table_checks, lambda: table_checks.read_track_pin(padded), table_checks.TableChecksError),
        }
        for name, (module, call, error) in readers.items():
            with self.subTest(name), mock.patch.object(module, "RELEASE_FILE", padded), watched_contents(padded) as seen:
                with self.assertRaises(error):
                    call()
                self.assertEqual([], seen)

    def test_the_selection_s_pin(self) -> None:
        with tracked_pin():
            self.assert_refused(selection, selection.pinned_values.__wrapped__, selection.SelectionError, render(Notice(Code.PIN_UNREADABLE)))

    def test_the_fetched_list_s_pin(self) -> None:
        self.assert_refused(fetch_list, fetch_list.tracked_list_pin, PublisherError, render(Notice(Code.PIN_UNREADABLE)))

    def test_the_copy_probe_s_pin(self) -> None:
        self.assert_refused(copy_probe, copy_probe.tracked_pins, copy_probe.ProbeRefused, render(Notice(Code.PIN_UNREADABLE)))

    def test_the_track_list_s_pin(self) -> None:
        self.assert_refused(track_list, track_list.pinned_track_list, track_list.TrackListPinError, "the tracked release pin cannot be read")

    def test_the_table_checks_pin(self) -> None:
        for kind in PIN_KINDS:
            target = self.recording if "recording" in kind else self.copy
            with self.refused_path(kind, "release.json", target) as (path, seen):
                with self.assertRaises(table_checks.TableChecksError) as caught:
                    table_checks.read_track_pin(path)
                self.assertEqual(("the release file cannot be used for the track list's pin: OSError", []), (str(caught.exception), seen))

    def test_control_the_tracked_pin_is_read_by_each_reader(self) -> None:
        self.assertEqual(fetch_list.tracked_list_pin().sha256, json.loads(self.copy.read_text())["checksum_list"]["sha256"])
        self.assertEqual(track_list.pinned_track_list().rows, table_checks.read_track_pin().rows)
        with tracked_pin():
            self.assertEqual("1.0.0", selection.pinned_values.__wrapped__()[0])
        self.assertEqual(2, len(copy_probe.tracked_pins().tables))


class TableChecksJob(Entries):
    def test_a_plan_that_is_no_text_file_of_its_own_is_refused_before_any_session(self) -> None:
        job: Any = table_checks_job
        for kind in KINDS:
            with self.subTest(kind):
                staging = self.folder / f"staging_{KINDS.index(kind)}"
                staging.mkdir()
                path = self.entry(kind, f"{staging.name}/plan.json")
                watched = path if kind == "the recording itself" else self.recording
                with (
                    deadline(),
                    watched_contents(watched) as seen,
                    mock.patch.object(job, "start_deadline"),
                    mock.patch.object(job, "build_session", side_effect=AssertionError("a session")),
                ):
                    code, output, errors = outcome(job.main, ["--staging", str(staging)])
                self.assertEqual((2, ""), (code, output))
                self.assertIn("the plan cannot be read", errors)
                self.assertEqual([], seen)
                path.unlink()

    def staged_check(self, path: Path, planned: bytes = RECORDING) -> rules.TableResult:
        return self.staged_entry_check(path, rules.PlanTable("lab_data", 1, path.name, hashlib.sha256(planned).hexdigest(), len(planned)))

    def staged_entry_check(self, path: Path, entry: rules.PlanTable) -> rules.TableResult:
        job: Any = table_checks_job
        errors, sql = ModuleType("pyspark.errors"), ModuleType("pyspark.sql")
        errors.AnalysisException = type("AnalysisException", (Exception,), {})  # type: ignore[attr-defined]
        sql.functions = mock.MagicMock()  # type: ignore[attr-defined]
        plan = rules.Plan("run", "load", "b" * 64, rules.EMPTY_FORM, (entry,))
        with (
            mock.patch.dict(sys.modules, {"pyspark": ModuleType("pyspark"), "pyspark.errors": errors, "pyspark.sql": sql}),
            mock.patch.object(job, "snapshot_of", side_effect=AssertionError("the staged file passed")),
        ):
            result: rules.TableResult = job.check_table(mock.Mock(), path.parent, plan, entry, [])
            return result

    def test_a_staged_text_file_with_the_plan_s_bytes_passes_and_other_bytes_of_that_size_differ(self) -> None:
        path, planned = self.folder / "lab_data.csv", b"caseid,value\n1,2\n"
        path.write_bytes(planned)
        with self.assertRaisesRegex(AssertionError, "the staged file passed"):
            self.staged_check(path, planned)
        path.write_bytes(planned.replace(b"2", b"3"))
        self.assertEqual(["bytes_differ"], [check.detail for check in self.staged_check(path, planned).checks])

    def test_a_staged_file_that_is_no_text_file_of_its_own_differs_and_is_not_hashed(self) -> None:
        for kind in KINDS:
            with self.refused_path(kind, "lab_data.csv") as (path, seen):
                result = self.staged_check(path)
                self.assertEqual(({"staged file": "bytes_differ"}, []), ({check.name: check.detail for check in result.checks}, seen))

    def test_a_staged_file_is_hashed_a_block_at_a_time(self) -> None:
        size = 32 * 1024 * 1024
        path = self.folder / "lab_data.csv"
        path.write_bytes(b"caseid,value\n" + b"1,2\n" * ((size - 13) // 4))
        planned = path.read_bytes()
        entry = rules.PlanTable("lab_data", 1, path.name, hashlib.sha256(planned).hexdigest(), len(planned))
        del planned

        def check() -> None:
            with self.assertRaisesRegex(AssertionError, "the staged file passed"):
                self.staged_entry_check(path, entry)

        self.assertLess(peak_bytes(check), 8 * 1024 * 1024)

    def test_a_staged_file_that_grows_after_its_check_differs_and_is_read_one_byte_past_the_plan_s_size_at_most(self) -> None:
        path, planned = self.folder / "lab_data.csv", b"caseid,value\n1,2\n"
        path.write_bytes(planned)
        hashed: list[int] = []

        def counted(first: bytes = b"") -> SimpleNamespace:
            digest = hashlib.sha256()

            def update(block: bytes) -> None:
                hashed.append(len(block))
                digest.update(block)

            update(first)
            return SimpleNamespace(update=update, hexdigest=digest.hexdigest)

        with mock.patch.object(table_checks_job, "hashlib", SimpleNamespace(sha256=counted)), grows_after_the_check(path, bytes(4 * 1024 * 1024)):
            result = self.staged_check(path, planned)
        self.assertEqual((["bytes_differ"], len(planned) + 1), ([check.detail for check in result.checks], sum(hashed)))

    def test_no_read_of_the_staged_hasher_takes_more_from_the_file_than_one_byte_over_the_plan_s_size(self) -> None:
        path, planned = self.folder / "lab_data.csv", b"caseid,value\n1,2\n"
        path.write_bytes(planned)
        with grows_after_the_check(path, bytes(1024 * 1024)), offsets_at_close(path) as offsets:
            result = self.staged_check(path, planned)
        self.assertEqual((["bytes_differ"], [len(planned) + 1]), ([check.detail for check in result.checks], offsets))


class GrowingInputs(Entries):
    """A file that changes its size between the check of the opened file and the read of it."""

    def test_the_guarded_reader_takes_at_most_one_byte_over_the_size_it_checked_and_refuses_the_file(self) -> None:
        path = self.folder / "input.txt"
        readers: dict[str, Callable[[], bytes]] = {
            "a limit": lambda: candidates.read_own_file(path, limit_bytes=INPUT_FILE_LIMIT_BYTES),
            "a pinned size": lambda: candidates.read_own_file(path, size_bytes=100),
        }
        grown = bytes(32 * 1024 * 1024)
        for name, reader in readers.items():
            with self.subTest(name):
                path.write_bytes(b" " * 100)

                def read(reader: Callable[[], bytes] = reader) -> None:
                    with grows_after_the_check(path, grown), self.assertRaises(OSError):
                        reader()

                self.assertLess(peak_bytes(read), 1024 * 1024)

    def test_no_read_of_the_guarded_reader_takes_more_from_the_file_than_one_byte_over_the_checked_size(self) -> None:
        path = self.folder / "input.txt"
        readers: dict[str, Callable[[], bytes]] = {
            "a limit": lambda: candidates.read_own_file(path, limit_bytes=INPUT_FILE_LIMIT_BYTES),
            "a pinned size, as text": lambda: candidates.read_own_file(path, size_bytes=100, text=True),
        }
        for name, reader in readers.items():
            with self.subTest(name):
                path.write_bytes(b" " * 100)
                with grows_after_the_check(path, bytes(1024 * 1024)), offsets_at_close(path) as offsets, self.assertRaises(OSError):
                    reader()
                self.assertEqual([101], offsets)

    def test_a_read_that_returns_fewer_bytes_than_asked_is_continued(self) -> None:
        path, data = self.folder / "input.txt", bytes(range(100))
        path.write_bytes(data)
        real_read = os.read
        with mock.patch.object(os, "read", lambda descriptor, size: real_read(descriptor, min(size, 7))):
            self.assertEqual(data, candidates.read_own_file(path, limit_bytes=INPUT_FILE_LIMIT_BYTES))

    def test_a_text_input_shorter_than_the_gzip_signature_is_not_probed_so_a_file_that_grows_gives_one_byte_over_its_checked_size_at_most(self) -> None:
        path = self.folder / "input.txt"
        real_pread, real_read = os.pread, os.read
        for size in (0, 1):
            with self.subTest(size=size):
                path.write_bytes(b" " * size)
                taken: list[int] = []

                def pread(descriptor: int, count: int, offset: int, taken: list[int] = taken) -> bytes:
                    data = real_pread(descriptor, count, offset)
                    taken.append(len(data))
                    return data

                def read(descriptor: int, count: int, taken: list[int] = taken) -> bytes:
                    data = real_read(descriptor, count)
                    taken.append(len(data))
                    return data

                patched = mock.patch.object(os, "pread", pread), mock.patch.object(os, "read", read)
                with grows_after_the_check(path, bytes(1024)), patched[0], patched[1], self.assertRaisesRegex(OSError, "changed its size"):
                    candidates.read_own_file(path, limit_bytes=INPUT_FILE_LIMIT_BYTES, text=True)
                self.assertEqual(size + 1, sum(taken))

    def test_control_a_text_input_shorter_than_the_gzip_signature_is_read_and_one_of_the_signature_alone_is_refused(self) -> None:
        path = self.folder / "input.txt"
        for data in (b"", candidates.GZIP_SIGN[:1]):
            path.write_bytes(data)
            self.assertEqual(data, candidates.read_own_file(path, limit_bytes=INPUT_FILE_LIMIT_BYTES, text=True))
        path.write_bytes(candidates.GZIP_SIGN)
        with self.assertRaisesRegex(OSError, "a compressed file is no text input"):
            candidates.read_own_file(path, limit_bytes=INPUT_FILE_LIMIT_BYTES, text=True)

    def test_a_file_that_shrinks_after_its_check_is_refused(self) -> None:
        path = self.folder / "input.txt"
        path.write_bytes(b" " * 100)
        real_pread = os.pread

        def pread(descriptor: int, size: int, offset: int) -> bytes:
            os.truncate(path, 50)
            return real_pread(descriptor, size, offset)

        with mock.patch.object(os, "pread", pread), self.assertRaises(OSError):
            candidates.read_own_file(path, limit_bytes=INPUT_FILE_LIMIT_BYTES, text=True)

    def test_a_reference_that_grows_past_its_limit_after_its_check_reserves_and_queues_nothing_and_a_corrected_submit_is_taken(self) -> None:
        document = {"bucket": "example-bucket", "key": "manifests/probe_set/" + "a" * 64 + ".json", "version_id": "v1", "sha256": "a" * 64}
        corrected = json.dumps(document).encode()
        reference = self.folder / "reference.json"
        reference.write_bytes(corrected + b" " * (INPUT_FILE_LIMIT_BYTES - len(corrected)))
        record = json.dumps(
            {
                "run_id": "run_one",
                "rooms": 1,
                "speed": 1,
                "stagger_seconds": 0,
                "turnover_seconds": 0,
                "window_seconds": 60,
                "manifest_reference": str(reference),
                "object_store": {"kind": "folder", "root": str(self.folder / "store")},
                "kafka_bootstrap": "kafka:9092",
                "registry_url": "http://registry:8080",
                "state_dir": str(self.folder / "state"),
            }
        ).encode()
        inbox = self.folder / "inbox"

        def submit() -> tuple[int, str]:
            with contextlib.redirect_stderr(io.StringIO()) as err:
                code = serve.submit_command(inbox, reference, io.BytesIO(record))
            return code, err.getvalue()

        with grows_after_the_check(reference, b" "), mock.patch.object(serve, "submit", wraps=serve.submit) as queued_or_reserved:
            first = submit()
        self.assertEqual(INPUT_FILE_LIMIT_BYTES + 1, reference.stat().st_size)
        self.assertEqual((2, results.line("the_manifest_reference_file_cannot_be")), first)
        queued_or_reserved.assert_not_called()
        self.assertEqual([], [item.name for item in inbox.rglob("*") if item.is_file()])
        reference.write_bytes(corrected)
        self.assertEqual((0, results.line("replay_submit_queued")), submit())
        queued = inbox / "run_one.reference"
        self.assertEqual(corrected, candidates.read_own_file(queued, limit_bytes=INPUT_FILE_LIMIT_BYTES, text=True))


class StagedSizeCap(Entries):
    # Far above the pinned tables, the larger of which holds 19,455,257 bytes.
    CAP = 64 * 1024 * 1024

    def plan_text(self, size: int) -> str:
        tables: list[dict[str, Any]] = [
            {"name": spec.name, "snapshot_id": 1, "file": f"{spec.name}.csv", "file_sha256": "a" * 64, "file_size": size if spec.name == "lab_data" else 1}
            if spec.source == "file"
            else {"name": spec.name, "snapshot_id": 1, "rows": 1, "rows_sha256": "a" * 64}
            for spec in rules.TABLES
        ]
        plan = {"format": rules.PLAN_FORMAT, "run_id": "a" * 32, "branch": "load", "branch_hash": "b" * 64, "empty_form": rules.EMPTY_FORM, "tables": tables}
        return json.dumps(plan)

    def test_a_plan_whose_staged_file_is_declared_over_the_cap_is_refused_before_any_staged_file_or_session(self) -> None:
        (self.folder / "plan.json").write_text(self.plan_text(self.CAP + 1))
        with (
            mock.patch.object(table_checks_job, "start_deadline"),
            mock.patch.object(table_checks_job, "build_session", side_effect=AssertionError("a session")),
            mock.patch.object(table_checks_job, "check_table", side_effect=AssertionError("a staged file")),
        ):
            code, output, errors = outcome(table_checks_job.main, ["--staging", str(self.folder)])
        self.assertEqual((2, "", "table_checks: settings\n"), (code, output, errors))
        with self.assertRaisesRegex(rules.RulesError, "a size below 0 or over the limit$"):
            rules.parse_plan(self.plan_text(self.CAP + 1))
        with self.assertRaisesRegex(rules.RulesError, "a size below 0 or over the limit$"):
            rules.parse_plan(self.plan_text(-1))

    def test_control_a_plan_at_the_cap_and_one_of_the_pinned_tables_size_are_taken(self) -> None:
        pinned = {table["key"].rsplit("/", 1)[1]: table["size_bytes"] for table in json.loads(RELEASE_FILE.read_text())["tables"]}
        for size in (self.CAP, pinned["lab_data.csv"], pinned["clinical_data.csv"]):
            self.assertEqual(size, rules.parse_plan(self.plan_text(size)).tables[1].file_size)


class StagedRowBound(Entries):
    """The CSV check of a staged file reads no line and no record over its limit, so none waits whole in memory, and the whole file is still hashed."""

    LIMIT = 64 * 1024

    def verify(self, data: bytes) -> tuple[Any, int]:
        path = self.folder / "clinical_data.csv"
        path.write_bytes(data)
        entry = rules.PlanTable("clinical_data", 1, path.name, hashlib.sha256(data).hexdigest(), len(data))
        found: list[Any] = []
        peak = peak_bytes(lambda: found.append(table_checks_job.verified_staged_file(path, entry)))
        return found[0], peak

    def test_a_line_or_a_record_of_many_lines_far_over_the_limit_is_refused_without_being_held(self) -> None:
        cases = {
            "one line of 8 MiB": b"caseid,value\n1," + b"x" * (8 * 1024 * 1024) + b"\n",
            "one record of many short lines": b"caseid,value\n1" + b',"a\nb"' * 400_000 + b"\n",
            "a header of 8 MiB": b"caseid," + b"v" * (8 * 1024 * 1024) + b"\n1,2\n",
        }
        for label, data in cases.items():
            with self.subTest(label):
                verified, peak = self.verify(data)
                self.assertIsNotNone(verified, "the whole file is hashed to the plan's digest")
                self.assertFalse(verified.supported)
                self.assertLess(peak, 4 * 1024 * 1024)

    def test_a_line_and_a_record_of_exactly_the_limit_are_read_and_one_character_more_is_refused(self) -> None:
        def line(length: int) -> bytes:
            return b"1," + b"x" * (length - 3) + b"\n"

        def record(length: int) -> bytes:
            content = length - len(b'1,""\n')
            return b'1,"' + b"x\n" * (content // 2) + b"y" * (content % 2) + b'"\n'

        for label, row in (("one line", line), ("one record of many lines", record)):
            for length, supported in ((self.LIMIT, True), (self.LIMIT + 1, False)):
                with self.subTest(label, length=length):
                    data = row(length)
                    self.assertEqual(length, len(data))
                    verified, _ = self.verify(b"caseid,value\n" + data + b"2,short\n")
                    self.assertEqual(supported, verified.supported)

    def test_control_each_record_has_its_own_limit(self) -> None:
        verified, _ = self.verify(b"caseid,value\n" + (b"1," + b"x" * 40_000 + b"\n") * 4)
        self.assertTrue(verified.supported)


class ComparedFrame:
    """A stand-in for each frame of a job run: every comparison is equal and every count is zero. ``read`` runs at each count, which is when Spark reads."""

    def __init__(self, read: Callable[[], None] = lambda: None) -> None:
        self.read = read

    def select(self, *_: object) -> ComparedFrame:
        return self

    def exceptAll(self, _: object) -> ComparedFrame:  # noqa: N802
        return self

    def filter(self, *_: object) -> ComparedFrame:
        return self

    def orderBy(self, *_: object) -> ComparedFrame:  # noqa: N802
        return self

    def toLocalIterator(self) -> Iterator[Any]:  # noqa: N802
        return iter(())

    def count(self) -> int:
        self.read()
        return 0


class Column:
    """A stand-in for the Spark column expressions that ``source_frame`` builds: each is a function of one parsed record, a mapping of its columns."""

    def __init__(self, value: Callable[[dict[str, str | None]], Any]) -> None:
        self.value = value

    def isNull(self) -> Column:  # noqa: N802
        return Column(lambda record: self.value(record) is None)

    def alias(self, name: str) -> tuple[str, Column]:
        return name, self

    def otherwise(self, other: Column) -> Column:
        return Column(lambda record: other.value(record) if self.value(record) is NOT_MATCHED else self.value(record))


NOT_MATCHED = object()


def column_functions() -> SimpleNamespace:
    return SimpleNamespace(
        col=lambda name: Column(lambda record: record[name.strip("`")]),
        lit=lambda value: Column(lambda _: value),
        coalesce=lambda *columns: Column(lambda record: next((found for column in columns if (found := column.value(record)) is not None), None)),
        when=lambda condition, chosen: Column(lambda record: chosen.value(record) if condition.value(record) else NOT_MATCHED),
    )


class RecordingReader:
    """A stand-in for ``session.read``: it keeps the schema and the options that the job sets, and its frame evaluates the job's columns over ``records``."""

    def __init__(self, records: list[dict[str, str | None]]) -> None:
        self.records = records
        self.options: dict[str, str] = {}
        self.fields: list[str] = []

    def format(self, _: str) -> RecordingReader:
        return self

    def schema(self, fields: list[str]) -> RecordingReader:
        self.fields = fields
        return self

    def option(self, name: str, value: str) -> RecordingReader:
        self.options[name] = value
        return self

    def load(self, _: str) -> RecordingReader:
        return self

    def select(self, *columns: tuple[str, Column]) -> list[dict[str, Any]]:
        corrupt = self.options.get("columnNameOfCorruptRecord", "")
        filled = [{corrupt: record.get(corrupt)} | record for record in self.records]
        return [{name: column.value(record) for name, column in columns} for record in filled]


class StagedReadSettings(unittest.TestCase):
    """What the job asks of Spark's CSV reader. Real Spark's streams are checked by a local run outside this module."""

    def staged(self, records: list[dict[str, str | None]]) -> tuple[RecordingReader, list[dict[str, Any]]]:
        sql, types = ModuleType("pyspark.sql"), ModuleType("pyspark.sql.types")
        sql.functions = column_functions()  # type: ignore[attr-defined]
        types.StringType = lambda: "string"  # type: ignore[attr-defined]
        types.StructField = lambda name, *_: name  # type: ignore[attr-defined]
        types.StructType = list  # type: ignore[attr-defined]
        reader = RecordingReader(records)
        with mock.patch.dict(sys.modules, {"pyspark": ModuleType("pyspark"), "pyspark.sql": sql, "pyspark.sql.types": types}):
            frame = table_checks_job.source_frame(SimpleNamespace(read=reader), Path("/staging/lab_data.csv"), ["caseid", "value"], None)
        return reader, frame

    def test_a_malformed_staged_row_raises_nothing_and_goes_to_a_column_of_its_own(self) -> None:
        reader, _ = self.staged([])
        corrupt = reader.options.get("columnNameOfCorruptRecord", "")
        self.assertEqual(("PERMISSIVE", ["caseid", "value", corrupt]), (reader.options["mode"], reader.fields))
        self.assertNotIn(corrupt, ["", "caseid", "value"])

    def test_every_value_of_a_malformed_row_is_one_that_no_loaded_table_holds_and_the_record_is_dropped(self) -> None:
        marker: str = getattr(table_checks_job, "MALFORMED_ROW", "")
        corrupt: str = getattr(table_checks_job, "MALFORMED_RECORD_COLUMN", "")
        records: list[dict[str, str | None]] = [{"caseid": "1", "value": None}, {"caseid": "2", "value": "x", corrupt: "2,x,extra"}]
        _, frame = self.staged(records)
        self.assertEqual([{"caseid": "1", "value": ""}, {"caseid": marker, "value": marker}], frame)
        self.assertNotIn(marker, ["", rules.NOT_THE_EMPTY_VALUE])


STAGED = b"caseid,value\n1,2\n"
ROW_TEXT = "7,ROWTEXT_31f"
OTHER_STAGED = b"caseid,other\n3,4\n"
CHANGED = (2, "", "table_checks: a staged file changed while the job read it\n")


class StagedBinding(Entries):
    """The whole table checks job over a staging folder, with stand-ins for Spark and the catalog. A staged file is changed after the job checked its hash."""

    def setUp(self) -> None:
        super().setUp()
        self.staging = self.folder / "staging"
        self.staging.mkdir()
        tables: list[dict[str, Any]] = []
        for spec in rules.TABLES:
            if spec.source == "file":
                (self.staging / f"{spec.name}.csv").write_bytes(STAGED)
                tables.append(
                    {
                        "name": spec.name,
                        "snapshot_id": 1,
                        "file": f"{spec.name}.csv",
                        "file_sha256": hashlib.sha256(STAGED).hexdigest(),
                        "file_size": len(STAGED),
                    }
                )
            else:
                tables.append({"name": spec.name, "snapshot_id": 1, "rows": 0, "rows_sha256": rules.rows_digest([])})
        plan = {"format": rules.PLAN_FORMAT, "run_id": "a" * 32, "branch": "load", "branch_hash": "b" * 64, "empty_form": rules.EMPTY_FORM, "tables": tables}
        (self.staging / "plan.json").write_text(json.dumps(plan))
        self.clinical = self.staging / "clinical_data.csv"
        self.other = self.folder / "other.csv"
        self.other.write_bytes(OTHER_STAGED)
        self.session = mock.Mock()
        self.stop: Callable[[], None] | None = None
        self.startup: BaseException | None = None

    def table(self, name: str) -> SimpleNamespace:
        columns = rules.SPEC_BY_NAME[name.rsplit(".", 1)[1]].pinned_columns or ("caseid", "value")
        kind = SimpleNamespace(simpleString=lambda: "string")
        return SimpleNamespace(schema=SimpleNamespace(fields=[SimpleNamespace(name=column, dataType=kind) for column in columns]))

    def restage(self, data: bytes) -> None:
        """Both staged files hold ``data``, and the plan declares its size and SHA-256."""
        plan = json.loads((self.staging / "plan.json").read_text())
        for entry in plan["tables"]:
            if "file" in entry:
                (self.staging / entry["file"]).write_bytes(data)
                entry["file_size"], entry["file_sha256"] = len(data), hashlib.sha256(data).hexdigest()
        (self.staging / "plan.json").write_text(json.dumps(plan))

    def run_job(
        self,
        *,
        before_header: Callable[[], None] = lambda: None,
        during_read: Callable[[], None] = lambda: None,
        at_snapshot: Callable[[str], None] = lambda name: None,
        snapshot_id: int | None = 1,
    ) -> tuple[int, str, str]:
        """Run the job. ``before_header`` runs once after the first staged file's hash was checked and before its columns are, ``during_read`` once when Spark
        first reads that file, and ``at_snapshot`` with each table's name at that table's snapshot check. The catalog holds the snapshot ``snapshot_id`` for
        each table. ``self.startup`` is raised where the session starts."""
        pending = {"before_header": before_header, "during_read": during_read}
        self.events: list[str] = []

        def once(name: str) -> None:
            pending.pop(name, lambda: None)()

        real_columns = table_checks_job.staged_columns

        def columns(verified: Any) -> list[str]:
            once("before_header")
            return list(real_columns(verified))

        def snapshot(_: object, name: str) -> int | None:
            once("before_header")
            at_snapshot(name)
            return snapshot_id

        def source(*_: object) -> ComparedFrame:
            self.events.append("a staged read")
            return ComparedFrame(lambda: once("during_read"))

        errors, sql = ModuleType("pyspark.errors"), ModuleType("pyspark.sql")
        errors.AnalysisException = type("AnalysisException", (Exception,), {})  # type: ignore[attr-defined]
        sql.functions = mock.MagicMock()  # type: ignore[attr-defined]
        self.session = mock.Mock()
        self.session.table.side_effect = self.table
        self.session.sparkContext.setLogLevel.side_effect = lambda level: self.events.append(f"log level {level}")
        self.session.stop.side_effect = self.stop
        job: Any = table_checks_job
        with (
            deadline(),
            mock.patch.dict(sys.modules, {"pyspark": ModuleType("pyspark"), "pyspark.errors": errors, "pyspark.sql": sql}),
            mock.patch.object(job, "start_deadline"),
            mock.patch.object(job, "build_session", return_value=self.session, side_effect=self.startup),
            mock.patch.object(job, "snapshot_of", side_effect=snapshot),
            mock.patch.object(job, "staged_columns", side_effect=columns),
            mock.patch.object(job, "table_frame", return_value=ComparedFrame()),
            mock.patch.object(job, "source_frame", side_effect=source),
        ):
            return outcome(job.main, ["--staging", str(self.staging)])

    def changes(self) -> dict[str, Callable[[], None]]:
        """Each way that the path of the staged file can stop naming the verified file."""
        changed = STAGED.replace(b"2", b"9")

        def linked() -> None:
            self.clinical.unlink()
            self.clinical.symlink_to(self.other)

        def replaced() -> None:
            copy = self.folder / "copy.csv"
            copy.write_bytes(STAGED)
            os.replace(copy, self.clinical)

        def rewritten() -> None:
            before = self.clinical.stat()
            self.clinical.write_bytes(changed)
            os.utime(self.clinical, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000_000))

        def rewritten_with_its_time_put_back() -> None:
            before = self.clinical.stat()
            time.sleep(0.05)
            self.clinical.write_bytes(changed)
            os.utime(self.clinical, ns=(before.st_atime_ns, before.st_mtime_ns))

        def appended() -> None:
            before = self.clinical.stat()
            with self.clinical.open("ab") as handle:
                handle.write(b"5,6\n")
            os.utime(self.clinical, ns=(before.st_atime_ns, before.st_mtime_ns))

        def moved_aside_with_a_link_to_it_in_its_place() -> None:
            os.replace(self.clinical, self.folder / "aside.csv")
            self.clinical.symlink_to(self.folder / "aside.csv")

        return {
            "a link in its place": linked,
            "a link in its place to the verified file, moved aside": moved_aside_with_a_link_to_it_in_its_place,
            "another file with the same bytes in its place": replaced,
            "other bytes of its size written into it": rewritten,
            "other bytes of its size and its old time": rewritten_with_its_time_put_back,
            "more bytes appended to it": appended,
            "nothing in its place": self.clinical.unlink,
            "a second name of it": lambda: os.link(self.clinical, self.folder / "second.csv"),
        }

    def test_control_unchanged_staged_files_pass_the_job_with_one_result(self) -> None:
        code, output, errors = self.run_job()
        self.assertEqual((0, ""), (code, errors))
        self.assertTrue(output.startswith(table_checks_job.RESULT_PREFIX))
        document = json.loads(output.removeprefix(table_checks_job.RESULT_PREFIX))
        self.assertEqual([True] * 16, [check["passed"] for table in document["tables"] for check in table["checks"]])
        self.session.stop.assert_called_once_with()

    def test_a_staged_file_that_changes_while_spark_reads_it_ends_the_job_with_no_result(self) -> None:
        for name in self.changes():
            with self.subTest(name):
                self.setUp()
                found = self.run_job(during_read=self.changes()[name])
                self.assertEqual(CHANGED, found)
                self.session.stop.assert_called_once_with()

    def run_job_changing_after(self, moment: str, change: str, name: str = "clinical_data", snapshot_id: int = 1) -> tuple[int, str, str]:
        """Run the job and apply ``change`` to the staged file of ``name`` at ``moment``, after that table's own checks ended."""
        self.setUp()
        self.clinical = self.staging / f"{name}.csv"
        apply = self.changes()[change]
        done: list[bool] = []
        job: Any = table_checks_job
        real_document = rules.job_document

        def once(here: str) -> None:
            if here == moment and not done:
                done.append(True)
                apply()

        def document(*arguments: Any) -> Any:
            once("while the result is built")
            return real_document(*arguments)

        self.stop = lambda: once("while the session stops")
        with mock.patch.object(job.rules, "job_document", side_effect=document):
            found = self.run_job(at_snapshot=once, snapshot_id=snapshot_id)
        self.assertEqual([True], done, "the change was not applied")
        return found

    def test_a_staged_file_that_changes_after_its_own_checks_ended_ends_the_job_with_no_result(self) -> None:
        for moment in ("lab_data", "track_list", "while the session stops", "while the result is built"):
            for change in self.changes():
                with self.subTest(moment, change=change):
                    self.assertEqual(CHANGED, self.run_job_changing_after(moment, change))

    def test_the_second_staged_file_is_checked_again_too(self) -> None:
        for moment in ("track_list", "while the session stops", "while the result is built"):
            with self.subTest(moment):
                self.assertEqual(CHANGED, self.run_job_changing_after(moment, "more bytes appended to it", "lab_data"))

    def test_a_failing_result_is_withheld_too_when_a_staged_file_changes_after_its_own_checks_ended(self) -> None:
        self.assertEqual(CHANGED, self.run_job_changing_after("while the session stops", "more bytes appended to it", snapshot_id=2))
        self.setUp()
        failed = rules.detail("table_compared", equal=0)
        job: Any = table_checks_job
        with mock.patch.object(job, "multiset_check", side_effect=lambda result, name, *_: result.add(name, failed)):
            code, output, _ = self.run_job()
        self.assertEqual((1, True), (code, output.startswith(job.RESULT_PREFIX)))

    def test_an_error_while_the_session_starts_ends_the_job_with_fixed_text_and_no_text_of_the_error(self) -> None:
        for kind in (RuntimeError, OSError, UnicodeError):
            with self.subTest(kind.__name__):
                self.setUp()
                self.startup = kind(f"Java gateway process exited: {ROW_TEXT}")
                self.assert_internal_error(self.run_job())
                self.assertEqual([], self.events)

    def test_control_a_setting_that_the_session_s_start_refuses_keeps_the_settings_exit(self) -> None:
        advice = "cannot read the container's memory limit from memory.max: the job refuses to run without one"
        self.startup = SettingsError(advice)
        self.assertEqual((2, "", "table_checks: settings\n"), self.run_job())
        self.assertEqual([], self.events)

    def test_a_difference_in_the_device_the_inode_the_size_or_the_modification_time_alone_is_a_change(self) -> None:
        job: Any = table_checks_job
        status = os.stat(self.clinical)
        verified = job.VerifiedStagedFile(b"", job.file_identity(status))
        job.require_unchanged(self.clinical, verified)
        names = ("st_dev", "st_ino", "st_mode", "st_nlink", "st_size", "st_mtime_ns", "st_ctime_ns")
        for changed in ("st_dev", "st_ino", "st_size", "st_mtime_ns"):
            with self.subTest(changed):
                found = SimpleNamespace(**{name: getattr(status, name) + (1 if name == changed else 0) for name in names})
                with mock.patch.object(os, "stat", return_value=found), self.assertRaises(job.StagedFileChanged):
                    job.require_unchanged(self.clinical, verified)

    def test_a_link_at_the_path_to_the_very_file_that_was_verified_is_a_change(self) -> None:
        job: Any = table_checks_job
        aside = self.folder / "aside.csv"
        os.replace(self.clinical, aside)
        verified = job.VerifiedStagedFile(b"", job.file_identity(os.stat(aside)))
        self.clinical.symlink_to(aside)
        self.assertEqual(verified.identity, job.file_identity(os.stat(self.clinical)))
        with self.assertRaises(job.StagedFileChanged):
            job.require_unchanged(self.clinical, verified)

    def test_a_spark_error_over_a_changed_staged_file_ends_with_the_same_fixed_text(self) -> None:
        def fails() -> None:
            self.changes()["a link in its place"]()
            raise ValueError("a row of the changed file: 3,4")

        self.assertEqual(CHANGED, self.run_job(during_read=fails))

    def assert_internal_error(self, found: tuple[int, str, str]) -> None:
        """Exit 70, no result and the job's one row of the result table: no text of the error, so no value of a row, is shown."""
        code, output, errors = found
        self.assertEqual((70, "", results.line("table_checks_internal_error")), (code, output, errors))
        self.assertNotIn(ROW_TEXT, errors)

    def test_a_spark_error_over_the_unchanged_staged_file_ends_the_job_with_fixed_text_and_no_text_of_the_error(self) -> None:
        def fails() -> None:
            raise RuntimeError(f"Malformed CSV record: {ROW_TEXT}")

        self.assert_internal_error(self.run_job(during_read=fails))
        self.session.stop.assert_called_once_with()

    def test_an_error_while_the_session_stops_shows_no_text_of_the_error(self) -> None:
        def fails() -> None:
            raise RuntimeError(ROW_TEXT)

        self.stop = fails
        self.assert_internal_error(self.run_job())

    def test_the_log_is_off_before_any_staged_file_is_read(self) -> None:
        self.run_job()
        self.assertEqual(["log level OFF", "a staged read", "a staged read"], self.events)

    def test_a_header_edit_right_after_the_digest_ends_the_job_with_no_result(self) -> None:
        job: Any = table_checks_job
        edited: list[bool] = []

        def digests(first: bytes = b"") -> SimpleNamespace:
            digest = hashlib.sha256(first)

            def hexdigest() -> str:
                found = digest.hexdigest()
                if not edited:
                    edited.append(True)
                    before = self.clinical.stat()
                    with self.clinical.open("r+b") as handle:
                        handle.write(b"caseid,other\n")
                    os.utime(self.clinical, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000_000))
                return found

            return SimpleNamespace(update=digest.update, hexdigest=hexdigest)

        with mock.patch.object(job, "hashlib", SimpleNamespace(sha256=digests)):
            found = self.run_job()
        self.assertEqual((CHANGED, [True]), (found, edited))

    def test_a_staged_file_changed_before_a_check_that_stops_early_ends_the_job_with_no_result(self) -> None:
        column = SimpleNamespace(name="caseid", dataType=SimpleNamespace(simpleString=lambda: "string"))
        absent = mock.Mock(side_effect=lambda _: self.raise_missing_table())
        wider = mock.Mock(return_value=SimpleNamespace(schema=SimpleNamespace(fields=[column])))
        cases = {"the snapshot differs": (2, None), "the table is missing": (1, absent), "the columns differ": (1, wider)}
        for name, (snapshot_id, table) in cases.items():
            with self.subTest(name):
                self.setUp()
                change = self.changes()["other bytes of its size written into it"]
                with mock.patch.object(self, "table", table or self.table):
                    found = self.run_job(before_header=change, snapshot_id=snapshot_id)
                self.assertEqual(CHANGED, found)

    def raise_missing_table(self) -> None:
        raise sys.modules["pyspark.errors"].AnalysisException

    def test_control_each_check_that_stops_early_gives_its_result_over_an_unchanged_file(self) -> None:
        code, output, errors = self.run_job(snapshot_id=2)
        self.assertEqual((1, results.line("check_failed_snapshot")), (code, errors))
        self.assertTrue(output.startswith(table_checks_job.RESULT_PREFIX))

    def test_the_header_comes_from_the_bytes_that_were_hashed_and_nothing_more_is_read_from_the_file(self) -> None:
        with watched_contents(self.clinical) as seen, offsets_at_close(self.clinical) as offsets:
            code, _, _ = self.run_job()
        self.assertEqual((0, ["a read"], [len(STAGED)]), (code, seen, offsets))

    def test_a_header_that_cannot_be_read_with_the_plan_s_digest_is_refused_with_fixed_text(self) -> None:
        limit = 64 * 1024
        headers = {
            "bytes that are no UTF-8 text": b"caseid,\xff\xfe\n1,2\n",
            "an empty column name": b"caseid,,value\n1,2\n",
            "an empty file": b"",
            "a header one byte over its limit": b"caseid," + b"v" * (limit - 7) + b"\n1,2\n",
            "a header one byte over its limit that ends in a carriage return": b"caseid," + b"v" * (limit - 7) + b"\r1,2\r",
            "a header two bytes over its limit with its two line end bytes": b"caseid," + b"v" * (limit - 7) + b"\r\n1,2\r\n",
            "a long file with no line break": b"v" * (limit + 10),
        }
        for name, data in headers.items():
            with self.subTest(name):
                self.setUp()
                self.restage(data)
                self.assertEqual((2, "", "table_checks: a staged file's header line cannot be read\n"), self.run_job())
                self.assertNotIn("a staged read", self.events)

    def test_a_header_one_byte_over_its_limit_is_refused_when_it_ends_in_a_carriage_return_and_a_line_feed_and_the_columns_match(self) -> None:
        long_name = "v" * (64 * 1024 + 1 - len("caseid,\r\n"))
        data = f"caseid,{long_name}\r\n1,2\r\n".encode()
        self.assertEqual(64 * 1024 + 1, data.index(b"\n") + 1)
        kind = SimpleNamespace(simpleString=lambda: "string")
        catalog = SimpleNamespace(schema=SimpleNamespace(fields=[SimpleNamespace(name=name, dataType=kind) for name in ("caseid", long_name)]))
        for block in (3, 1024 * 1024):
            with self.subTest(block=block):
                self.setUp()
                self.restage(data)
                real_table = self.table

                def table(name: str, real_table: Callable[[str], Any] = real_table) -> Any:
                    return catalog if name.endswith("_data") else real_table(name)

                with mock.patch.object(self, "table", table), mock.patch.object(table_checks_job, "HASH_BLOCK_BYTES", block):
                    found = self.run_job()
                self.assertEqual((2, "", "table_checks: a staged file's header line cannot be read\n"), found)
                self.assertNotIn("a staged read", self.events)

    def test_a_header_that_cannot_be_read_ends_the_job_with_the_same_exit_whatever_the_catalog_holds(self) -> None:
        unreadable = (2, "", "table_checks: a staged file's header line cannot be read\n")
        headers = {"bytes that are no UTF-8 text": b"caseid,\xff\n1,2\n", "an empty column name": b"caseid,,value\n1,2\n", "an empty file": b""}
        absent = mock.Mock(side_effect=lambda _: self.raise_missing_table())
        catalogs: dict[str, tuple[int, Any]] = {"the snapshot matches": (1, None), "the snapshot differs": (2, None), "the table is missing": (1, absent)}
        for label, data in headers.items():
            for catalog, (snapshot_id, table) in catalogs.items():
                with self.subTest(label, catalog=catalog):
                    self.setUp()
                    self.restage(data)
                    with mock.patch.object(self, "table", table or self.table):
                        self.assertEqual(unreadable, self.run_job(snapshot_id=snapshot_id))
                    self.assertNotIn("a staged read", self.events)

    def test_control_a_header_is_taken_whole_whatever_ends_it_and_however_the_blocks_cut_it(self) -> None:
        limit = 64 * 1024
        long_name = "v" * (limit - 8)
        shorter_name = long_name[:-1]
        files = {
            "a line feed": (b"caseid,value\n1,2\n", ["caseid", "value"]),
            "a carriage return and a line feed": (b"caseid,value\r\n1,2\r\n", ["caseid", "value"]),
            "a byte order mark": (b"\xef\xbb\xbfcaseid,value\n1,2\n", ["caseid", "value"]),
            "no line break": (b"caseid,value", ["caseid", "value"]),
            "a header of exactly its limit": (f"caseid,{long_name}\n1,2\n".encode(), ["caseid", long_name]),
            "a header of exactly its limit that ends in a carriage return": (f"caseid,{long_name}\r1,2\r".encode(), ["caseid", long_name]),
            "a header of exactly its limit with its two line end bytes": (f"caseid,{shorter_name}\r\n1,2\r\n".encode(), ["caseid", shorter_name]),
        }
        for name, (data, columns) in files.items():
            for block in (3, 1024 * 1024):
                with self.subTest(name, block=block):
                    self.setUp()
                    self.restage(data)
                    path = self.staging / "clinical_data.csv"
                    entry = rules.PlanTable("clinical_data", 1, path.name, hashlib.sha256(data).hexdigest(), len(data))
                    with mock.patch.object(table_checks_job, "HASH_BLOCK_BYTES", block):
                        verified = table_checks_job.verified_staged_file(path, entry)
                    self.assertEqual(columns, table_checks_job.staged_columns(verified))

    def test_the_columns_come_from_the_verified_file_when_a_link_takes_its_place_after_the_hash_check(self) -> None:
        with watched_contents(self.other) as seen, mock.patch.object(rules, "header_columns", wraps=rules.header_columns) as headers:
            found = self.run_job(before_header=self.changes()["a link in its place"])
        self.assertEqual([mock.call("caseid,value\n")], headers.call_args_list[:1])
        self.assertEqual((CHANGED, []), (found, seen))


if __name__ == "__main__":
    unittest.main()

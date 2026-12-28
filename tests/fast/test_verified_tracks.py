"""The verified track file: for each development candidate, whether its hash-verified case file holds the arterial waveform.

Isolation is needed because a recording never enters the repository, so no fast run can read a real case file. The case files here are built from the file
format. The tracked values are the output of ``scripts.sample.candidates tracks`` on the published development files.

Failure modes covered here:

- A file's tracks are read although its bytes are not the bytes of the candidate's pinned checksum.
- A file that is cut off, is no case file or declares no track is read as a case with no arterial waveform.
- A large record packet of a packed file is not skipped by its length, so a track declared after it is lost.
- A track of the same name on another device counts as the arterial waveform.
- The derivation opens the case file of a test patient.
- A candidate file given to ``tracks`` adds a development row: a test patient's number is changed, a row is added or a case, patient or checksum is changed,
  so a file that no development row of the tracked file names is opened.
- A development case's file name is a link, which is followed to another file, or it is no regular file, which is read or waited on.
- The tracked candidate file itself is edited, so that a test patient reads as a development patient, and its rows still name the files that may be opened. Or
  the refusal does not say how a meant edit is accepted.
- A folder on the way to the case files is a link, or a case file has a second name (a hard link), so a file that lies elsewhere is opened.
- The tracked candidate file, a file given as ``--candidates``, ``--tracks`` or ``--release`` is a link, has a second name or is no regular file, so another
  file, such as a recording, is read before it is refused, or a pipe is waited on. Or the entry is swapped between the look and the open and is read.
- A candidate file, tracked or given, a ``--tracks`` file or a ``--release`` file over 64 KiB, such as a recording named by its own path, is read before it is
  refused. Or it grows past the limit between the look and the open and is read. Or the limit also stops the downloaded checksum list, which is larger.
- A plain copy of another file under an allowed name has another size than the tracked file pins, and it is opened, read and hashed before it is refused. Or
  the size is taken from the given candidate file, which can be made to match the copy. Or the file's size changes between the look and the open.
- ``build`` writes a candidate list although a rebuilt development row has no verified entry, an entry of another checksum or two entries, so the row keeps the
  publisher's web flag.
- The rules put a development case into an arterial slot although its verified file holds no arterial waveform, or into a no-arterial slot although the file
  holds one. Or the case that lost its slot is dropped from the list, the order that the next case comes from moves (the middle of the size order shifts), an
  entry of another checksum or of a test patient moves a case, or the rules end without an error when no arterial case is left. So ``build`` cannot reproduce
  the tracked file.
- ``check`` passes or fails a test patient's row by the publisher's web flag, which no verified file can confirm.
- A rebuild puts the publisher's web flag back over the verified one, or ``check`` passes a tracked row whose flag disagrees with its verified file.
- A development candidate has no verified entry, an entry is of another checksum or the verified file holds the case of a test patient, and nothing refuses it.
- A malformed verified file is read, or a message about it or about a case file shows a value, a case number or a path.
"""

from __future__ import annotations

import contextlib
import gzip
import hashlib
import io
import os
import signal
import struct
import sys
import tempfile
import unittest
from collections.abc import Callable, Iterator, Sequence
from dataclasses import replace
from pathlib import Path
from types import FrameType
from typing import Any
from unittest import mock

from scripts import results
from scripts.ingestion.notice import ClosedError, Notice, render
from scripts.sample import candidates
from scripts.sample.candidates import (
    ARTERIAL_TRACK,
    CANDIDATES_FILE,
    VERIFIED_TRACKS_FILE,
    Candidate,
    CaseFacts,
    VerifiedTracks,
    read_candidates,
)
from scripts.sample.publisher import CLINICAL_KEY
from scripts.sample.split import is_development
from spark.split_table import PatientSplitError, read_fixed_sample

DEVELOPMENT_PATIENT, TEST_PATIENT, OTHER_DEVELOPMENT_PATIENT = 2820, 5037, 1122
DEADLINE_SECONDS = 10
DEVICE_PACKET, TRACK_PACKET, RECORD_PACKET = 9, 0, 1
WAVE, NUMBER = 1, 2


def texts(notices: list[Notice]) -> list[str]:
    return [render(notice) for notice in notices]


# The lists that record every path that Python opens while a test watches: ``open``, ``os.open`` and ``Path`` all raise the audit event ``open``. The hook
# cannot be removed, so it is added once and does nothing while no test watches.
WATCHERS: list[list[str]] = []


def record_opens(event: str, arguments: tuple[object, ...]) -> None:
    if WATCHERS and event == "open" and isinstance(arguments[0], (str, bytes, os.PathLike)):
        WATCHERS[-1].append(os.fsdecode(arguments[0]))


sys.addaudithook(record_opens)


@contextlib.contextmanager
def watched_opens() -> Iterator[list[str]]:
    seen: list[str] = []
    WATCHERS.append(seen)
    try:
        yield seen
    finally:
        WATCHERS.pop()


def expired(number: int, frame: FrameType | None) -> None:
    raise AssertionError("the derivation waited for a file that is no regular file")


def swapping_open(trigger: str, swap: Callable[[], None], done: list[bool]) -> Callable[..., int]:
    """``os.open`` that runs ``swap`` once, just before the first open of ``trigger``, and notes in ``done`` that it ran."""
    real_open = os.open

    def opened(path: Any, flags: int, mode: int = 0o777, *, dir_fd: int | None = None) -> int:
        if os.fspath(path) == trigger and not done:
            done.append(True)
            swap()
        return real_open(path, flags, mode, dir_fd=dir_fd)

    return opened


@contextlib.contextmanager
def deadline() -> Iterator[None]:
    """Fail instead of waiting for ever on an entry that is no regular file."""
    previous = signal.signal(signal.SIGALRM, expired)
    signal.alarm(DEADLINE_SECONDS)
    try:
        yield
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previous)


def case_file_opens(seen: list[str]) -> list[str]:
    """The names of the opened paths that are case files, wherever they lie, in the order opened."""
    return [Path(path).name for path in seen if path.endswith(".vital")]


def packed_text(value: str) -> bytes:
    return struct.pack("<I", len(value.encode())) + value.encode()


def packet(kind: int, body: bytes) -> bytes:
    return struct.pack("<bI", kind, len(body)) + body


def device(number: int, name: str) -> bytes:
    return packet(DEVICE_PACKET, struct.pack("<I", number) + packed_text("type") + packed_text(name) + packed_text(""))


def track(name: str, owner: int, kind: int = WAVE) -> bytes:
    settings = struct.pack("<ffIfddb", 0.0, 1.0, 0, 500.0, 1.0, 0.0, 0)
    return packet(TRACK_PACKET, struct.pack("<HBB", 1, kind, 1) + packed_text(name) + packed_text("mmHg") + settings + struct.pack("<I", owner))


def body(*packets: bytes) -> bytes:
    return b"VITA" + struct.pack("<IH", 3, 27) + bytes(27) + b"".join(packets)


def case_file(*packets: bytes) -> bytes:
    return gzip.compress(body(*packets), mtime=0)


ARTERIAL_FILE = case_file(device(1, "SNUADC"), track("ART", 1))
PLAIN_FILE = case_file(device(1, "Solar8000"), track("HR", 1, NUMBER))


def candidate(case: int, patient: int, data: bytes, arterial: bool = False) -> Candidate:
    return Candidate(case, patient, candidates.case_key(case), len(data), hashlib.sha256(data).hexdigest(), arterial, "short_development")


class CaseFileTracks(unittest.TestCase):
    def test_a_track_is_named_with_its_device_and_a_track_with_no_device_by_itself(self) -> None:
        data = case_file(device(1, "Solar8000"), device(2, "SNUADC"), track("ART", 1), track("ECG_II", 2), track("EVENT", 0))
        self.assertEqual({"Solar8000/ART", "SNUADC/ECG_II", "EVENT"}, candidates.case_file_tracks(data))
        self.assertNotIn(ARTERIAL_TRACK, candidates.case_file_tracks(data))

    def test_a_record_packet_over_a_million_bytes_is_skipped_by_its_length_and_a_later_track_is_found(self) -> None:
        data = case_file(device(1, "SNUADC"), track("ECG_II", 1), packet(RECORD_PACKET, bytes(1_500_000)), track("ART", 1))
        self.assertIn(ARTERIAL_TRACK, candidates.case_file_tracks(data))

    def test_a_file_that_is_cut_off_or_no_case_file_or_declares_no_track_is_refused(self) -> None:
        whole = body(device(1, "SNUADC"), track("ECG_II", 1), packet(RECORD_PACKET, bytes(100)))
        cases = {
            "not compressed": whole,
            "another sign": gzip.compress(b"NOPE" + whole[4:]),
            "a cut compressed stream": gzip.compress(whole)[:-12],
            "a cut record packet": gzip.compress(whole[:-1]),
            "a cut packet header": gzip.compress(whole + b"\x01\x02"),
            "a cut file header": gzip.compress(whole[:12]),
            "a track packet cut inside its name": case_file(packet(TRACK_PACKET, struct.pack("<HBB", 1, WAVE, 1) + struct.pack("<I", 50) + b"AR")),
            "no track": case_file(device(1, "SNUADC")),
            "empty": gzip.compress(b""),
        }
        for name, data in cases.items():
            with self.subTest(name), self.assertRaises(ValueError):
                candidates.case_file_tracks(data)


class SyntheticRoster(unittest.TestCase):
    """Synthetic case files in a folder of their own, with a synthetic candidate file and its pin in the place of the tracked ones: no real case file is ever
    near. The folder is named by its real path, with no link in it."""

    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="verified_tracks_")
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name).resolve()
        self.list = [candidate(11, DEVELOPMENT_PATIENT, ARTERIAL_FILE), candidate(12, TEST_PATIENT, b"never read"), candidate(13, 2318, PLAIN_FILE, True)]
        (self.folder / "0011.vital").write_bytes(ARTERIAL_FILE)
        (self.folder / "0013.vital").write_bytes(PLAIN_FILE)
        self.roster = self.folder / "roster.tsv"
        patched = mock.patch.object(candidates, "CANDIDATES_FILE", self.roster)
        patched.start()
        self.addCleanup(patched.stop)
        self.write_reviewed_roster(self.list)

    def write_reviewed_roster(self, rows: list[Candidate]) -> None:
        """Write the synthetic tracked file and pin its digest, as a reviewed change of the file does."""
        self.roster.write_text(candidates.format_candidates(rows))
        pinned = mock.patch.object(candidates, "FIXED_SAMPLE_SHA256", hashlib.sha256(self.roster.read_bytes()).hexdigest(), create=True)
        pinned.start()
        self.addCleanup(pinned.stop)


class Derivation(SyntheticRoster):
    def refused(self) -> list[str]:
        with self.assertRaises(ClosedError) as caught:
            candidates.derive_verified_tracks(self.list, self.folder)
        return texts(list(caught.exception.notices))

    def test_each_development_candidate_gets_the_value_of_its_verified_file_whatever_its_row_says(self) -> None:
        derived = candidates.derive_verified_tracks(self.list, self.folder)
        self.assertEqual([VerifiedTracks(11, self.list[0].sha256, True), VerifiedTracks(13, self.list[2].sha256, False)], derived)

    def test_a_file_with_other_bytes_than_its_pin_is_refused_before_it_is_parsed(self) -> None:
        (self.folder / "0011.vital").write_bytes(bytes(len(ARTERIAL_FILE)))
        with mock.patch.object(candidates, "case_file_tracks", wraps=candidates.case_file_tracks) as parsed:
            self.assertEqual(["candidate file line 2: its case file does not match the SHA-256 of its line"], self.refused())
        self.assertEqual([mock.call(PLAIN_FILE)], parsed.call_args_list)

    def test_a_missing_file_and_a_file_that_is_no_case_file_are_refused_by_their_lines(self) -> None:
        (self.folder / "0011.vital").unlink()
        self.list[2] = candidate(13, 2318, b"no case file")
        self.write_reviewed_roster(self.list)
        (self.folder / "0013.vital").write_bytes(b"no case file")
        self.assertEqual(
            ["candidate file line 2: cannot read its case file", "candidate file line 4: the track names of its case file cannot be read"], self.refused()
        )

    def test_the_command_writes_the_derived_file_and_never_over_a_path_that_exists(self) -> None:
        tracked, output = self.folder / "candidates.tsv", self.folder / "verified.tsv"
        tracked.write_text(candidates.format_candidates(self.list))
        command = ["tracks", "--candidates", str(tracked), "--case-files", str(self.folder), "--output", str(output)]
        with contextlib.redirect_stdout(io.StringIO()) as said:
            self.assertEqual(0, candidates.main(command))
        self.assertIn("2 development candidates", said.getvalue())
        self.assertEqual(candidates.derive_verified_tracks(self.list, self.folder), candidates.read_verified_tracks(output))
        before = output.read_bytes()
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(1, candidates.main(command))
        self.assertEqual(before, output.read_bytes())


class RosterBinding(SyntheticRoster):
    """Only a file that a development row of the tracked candidate file names is ever opened, whatever candidate file the command is given."""

    def setUp(self) -> None:
        super().setUp()
        self.held, self.extra = case_file(device(1, "SNUADC"), track("ECG_II", 1)), case_file(track("EVENT", 0))
        (self.folder / "0012.vital").write_bytes(self.held)
        (self.folder / "0014.vital").write_bytes(self.extra)

    def additions(self) -> dict[str, tuple[list[Candidate], int]]:
        """Each candidate file that would add a development row, with the line of that row."""
        first, test, last = self.list
        return {
            "the test row's patient number changed": (
                [first, replace(test, patient=DEVELOPMENT_PATIENT, sha256=hashlib.sha256(self.held).hexdigest()), last],
                3,
            ),
            "only the test row's patient number changed": ([first, replace(test, patient=DEVELOPMENT_PATIENT), last], 3),
            "a row added": ([*self.list, candidate(14, OTHER_DEVELOPMENT_PATIENT, self.extra)], 5),
            "a case number changed": ([first, test, replace(candidate(12, last.patient, self.held), slot=last.slot)], 4),
            "a checksum changed": ([replace(first, sha256=hashlib.sha256(self.held).hexdigest()), test, last], 2),
            "a patient number changed to another development patient": ([replace(first, patient=OTHER_DEVELOPMENT_PATIENT), test, last], 2),
        }

    def test_only_the_files_of_the_development_rows_are_opened(self) -> None:
        with watched_opens() as seen:
            candidates.derive_verified_tracks(self.list, self.folder)
        self.assertEqual(["0011.vital", "0013.vital"], case_file_opens(seen))

    def test_a_candidate_file_that_adds_a_development_row_is_refused_before_any_case_file_is_opened(self) -> None:
        for name, (given, line) in self.additions().items():
            with self.subTest(name):
                said = ""
                with watched_opens() as seen:
                    try:
                        candidates.derive_verified_tracks(given, self.folder)
                    except ClosedError as error:
                        said = str(error)
                self.assertEqual([], case_file_opens(seen))
                self.assertEqual(f"candidate file line {line}: its case, patient and checksum are no development row of the tracked candidate file", said)

    def test_the_command_with_such_a_candidate_file_opens_no_case_file_and_writes_nothing(self) -> None:
        given, output = self.folder / "scratch.tsv", self.folder / "verified.tsv"
        given.write_text(candidates.format_candidates(self.additions()["only the test row's patient number changed"][0]))
        with watched_opens() as seen, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            code = candidates.main(["tracks", "--candidates", str(given), "--case-files", str(self.folder), "--output", str(output)])
        self.assertEqual((1, [], False), (code, case_file_opens(seen), output.exists()))

    def test_a_candidate_file_may_narrow_the_development_rows(self) -> None:
        first, test, last = self.list
        for name, given in {"a row left out": [first, test], "a row moved to the test set": [first, test, replace(last, patient=TEST_PATIENT)]}.items():
            with self.subTest(name), watched_opens() as seen:
                self.assertEqual([VerifiedTracks(11, first.sha256, True)], candidates.derive_verified_tracks(given, self.folder))
                self.assertEqual(["0011.vital"], case_file_opens(seen))

    def refusal(self) -> tuple[str, int]:
        """What the derivation of row 11 says, and how many files it parsed."""
        said = ""
        with mock.patch.object(candidates, "case_file_tracks", wraps=candidates.case_file_tracks) as parsed:
            try:
                candidates.derive_verified_tracks(self.list[:1], self.folder)
            except ClosedError as error:
                said = str(error)
        return said, parsed.call_count

    def test_a_linked_case_file_is_never_followed_even_to_a_file_with_the_pinned_bytes(self) -> None:
        pinned = self.folder / "elsewhere"
        pinned.write_bytes(ARTERIAL_FILE)
        for name, target in {"a file with the pinned bytes": pinned, "the test patient's file": self.folder / "0012.vital"}.items():
            with self.subTest(name):
                (self.folder / "0011.vital").unlink()
                (self.folder / "0011.vital").symlink_to(target)
                self.assertEqual(("candidate file line 2: cannot read its case file", 0), self.refusal())

    def test_a_case_file_that_is_no_regular_file_is_refused_without_waiting_for_it(self) -> None:
        (self.folder / "0011.vital").unlink()
        os.mkfifo(self.folder / "0011.vital")
        with deadline():
            self.assertEqual(("candidate file line 2: cannot read its case file", 0), self.refusal())


class ReviewedRoster(SyntheticRoster):
    """The tracked file names the files that may be opened only at its reviewed digest, ``FIXED_SAMPLE_SHA256``."""

    REFUSAL = (
        "the tracked candidate file does not have the reviewed SHA-256, FIXED_SAMPLE_SHA256 in scripts/sample/candidates.py, so no case file was "
        "opened; if the edit is meant, update that pin through review"
    )

    def setUp(self) -> None:
        super().setUp()
        self.held = case_file(device(1, "SNUADC"), track("ECG_II", 1))
        (self.folder / "0012.vital").write_bytes(self.held)

    def tracks(self) -> tuple[int, list[str], list[str], bool]:
        """The exit status of ``tracks`` on the tracked file, the case files opened, the lines of standard error and whether an output was written."""
        output, errors = self.folder / "verified.tsv", io.StringIO()
        output.unlink(missing_ok=True)
        with watched_opens() as seen, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(errors):
            code = candidates.main(["tracks", "--case-files", str(self.folder), "--output", str(output)])
        return code, case_file_opens(seen), errors.getvalue().splitlines(), output.exists()

    def edits(self) -> dict[str, list[Candidate]]:
        first, test, last = self.list
        return {
            "the test patient's number changed to a development patient's": [first, replace(test, patient=DEVELOPMENT_PATIENT), last],
            "the number and the checksum of the test row changed": [
                first,
                replace(test, patient=DEVELOPMENT_PATIENT, sha256=hashlib.sha256(self.held).hexdigest()),
                last,
            ],
            "another field changed": [replace(first, slot="largest_development"), test, last],
        }

    def test_control_the_reviewed_file_derives_the_development_rows(self) -> None:
        self.assertEqual((0, ["0011.vital", "0013.vital"], ["the command finished"], True), self.tracks())

    def test_an_edit_of_the_tracked_file_is_refused_before_any_case_file_is_opened_and_says_what_to_do(self) -> None:
        for name, rows in self.edits().items():
            with self.subTest(name):
                self.roster.write_text(candidates.format_candidates(rows))
                self.assertEqual(
                    (
                        1,
                        [],
                        [results.line("notice_roster_pin")[:-1]],
                        False,
                    ),
                    self.tracks(),
                )

    def test_an_edited_file_is_refused_when_the_function_is_called_directly(self) -> None:
        rows = self.edits()["the number and the checksum of the test row changed"]
        self.roster.write_text(candidates.format_candidates(rows))
        said = ""
        with watched_opens() as seen:
            try:
                candidates.derive_verified_tracks(rows, self.folder)
            except ClosedError as error:
                said = str(error)
        self.assertEqual(([], self.REFUSAL), (case_file_opens(seen), said))

    def test_control_a_meant_edit_derives_after_its_pin_is_updated(self) -> None:
        self.list = [replace(self.list[0], slot="largest_development"), *self.list[1:]]
        self.write_reviewed_roster(self.list)
        self.assertEqual((0, ["0011.vital", "0013.vital"], ["the command finished"], True), self.tracks())


class CaseFilesOwnNames(SyntheticRoster):
    """A case file is opened only by its one name in a folder whose path holds no link."""

    FOLDER_REFUSAL = "the folder of case files cannot be opened without following a link: give its real path, with no link in it"

    def derive(self, folder: Path) -> tuple[str, list[str], int]:
        """What the derivation of row 11 says, the case files it opened and how many files it parsed."""
        said = ""
        with watched_opens() as seen, mock.patch.object(candidates, "case_file_tracks", wraps=candidates.case_file_tracks) as parsed:
            try:
                candidates.derive_verified_tracks(self.list[:1], folder)
            except ClosedError as error:
                said = str(error)
        return said, case_file_opens(seen), parsed.call_count

    def test_a_case_file_with_a_second_name_is_refused_before_it_is_opened(self) -> None:
        pinned, held = self.folder / "elsewhere", self.folder / "0012.vital"
        pinned.write_bytes(ARTERIAL_FILE)
        held.write_bytes(PLAIN_FILE)
        for name, source in {"a second name of a file with the pinned bytes": pinned, "a second name of the test patient's file": held}.items():
            with self.subTest(name):
                (self.folder / "0011.vital").unlink()
                os.link(source, self.folder / "0011.vital")
                self.assertEqual(("candidate file line 2: cannot read its case file", [], 0), self.derive(self.folder))

    def test_a_link_or_a_pipe_at_the_case_file_s_name_is_refused_before_it_is_opened(self) -> None:
        pinned, name = self.folder / "elsewhere", self.folder / "0011.vital"
        pinned.write_bytes(ARTERIAL_FILE)
        for kind in ("a link", "a pipe"):
            with self.subTest(kind):
                name.unlink()
                if kind == "a link":
                    name.symlink_to(pinned)
                else:
                    os.mkfifo(name)
                self.assertEqual(("candidate file line 2: cannot read its case file", [], 0), self.derive(self.folder))

    def test_a_link_anywhere_on_the_folder_s_path_is_refused_before_any_case_file_is_opened(self) -> None:
        real = self.folder / "real" / "cases"
        real.mkdir(parents=True)
        (real / "0011.vital").write_bytes(ARTERIAL_FILE)
        (self.folder / "linked_folder").symlink_to(real, target_is_directory=True)
        (self.folder / "linked_parent").symlink_to(self.folder / "real", target_is_directory=True)
        for name, folder in {"the folder is a link": self.folder / "linked_folder", "a parent is a link": self.folder / "linked_parent" / "cases"}.items():
            with self.subTest(name):
                self.assertEqual((self.FOLDER_REFUSAL, [], 0), self.derive(folder))

    def test_control_a_real_folder_given_by_an_absolute_or_a_relative_path_is_read(self) -> None:
        self.assertEqual(("", ["0011.vital"], 1), self.derive(self.folder))
        with contextlib.chdir(self.folder.parent):
            self.assertEqual(("", ["0011.vital"], 1), self.derive(Path(self.folder.name)))


class CaseFileSize(SyntheticRoster):
    """A case file is read only when its size, from its status, is the one that the tracked candidate file pins for its row."""

    REFUSAL = "candidate file line 2: cannot read its case file"

    def derive(self, given: list[Candidate]) -> tuple[str, list[str], int]:
        """What the derivation of row 11 says, the case files it opened and how many files it parsed."""
        said = ""
        with watched_opens() as seen, mock.patch.object(candidates, "case_file_tracks", wraps=candidates.case_file_tracks) as parsed:
            try:
                candidates.derive_verified_tracks(given[:1], self.folder)
            except ClosedError as error:
                said = str(error)
        return said, case_file_opens(seen), parsed.call_count

    def test_a_plain_copy_of_another_size_under_an_allowed_name_is_refused_before_it_is_opened(self) -> None:
        for name, data in {"longer": ARTERIAL_FILE + b"x", "shorter": ARTERIAL_FILE[:-1], "empty": b""}.items():
            with self.subTest(name):
                (self.folder / "0011.vital").write_bytes(data)
                self.assertEqual((self.REFUSAL, [], 0), self.derive(self.list))

    def test_the_size_is_the_tracked_file_s_and_never_the_given_candidate_file_s(self) -> None:
        copy = ARTERIAL_FILE + b"another recording"
        (self.folder / "0011.vital").write_bytes(copy)
        given = [replace(self.list[0], size_bytes=len(copy)), *self.list[1:]]
        self.assertEqual((self.REFUSAL, [], 0), self.derive(given))

    def test_a_file_whose_size_changes_between_the_look_and_the_open_is_not_read(self) -> None:
        target = self.folder / "0011.vital"
        done: list[bool] = []

        def grow() -> None:
            with target.open("ab") as handle:
                handle.write(b"x")

        with mock.patch.object(os, "open", side_effect=swapping_open(target.name, grow, done)):
            said, _, parsed = self.derive(self.list)
        self.assertEqual(([True], self.REFUSAL, 0), (done, said, parsed))


class CandidateFileOwnName(SyntheticRoster):
    """The tracked candidate file and a file given as ``--candidates``, ``--tracks`` or ``--release`` is read only as a regular file with one name, never
    through a link, and a refusal shows no part of it."""

    REFUSAL = "fixed sample: cannot read the candidate file"
    MARKER = b"private-recording-bytes"

    def setUp(self) -> None:
        super().setUp()
        self.recording = self.folder / "0012.vital"
        self.recording.write_bytes(self.MARKER)
        self.given = self.folder / "given.tsv"
        self.output = self.folder / "verified.tsv"

    def entries(self, rows: Path) -> dict[str, Callable[[], None]]:
        """Each kind of entry that is not a file of its own, made at ``self.given``. ``rows`` holds readable candidate lines."""
        return {
            "a link to the candidate lines": lambda: self.given.symlink_to(rows),
            "a link to a recording": lambda: self.given.symlink_to(self.recording),
            "a link that leads nowhere": lambda: self.given.symlink_to(self.folder / "absent"),
            "a second name of the candidate lines": lambda: os.link(rows, self.given),
            "a second name of a recording": lambda: os.link(self.recording, self.given),
            "a pipe": lambda: os.mkfifo(self.given),
            "a folder": lambda: self.given.mkdir(),
        }

    def clear(self) -> None:
        if self.given.is_dir() and not self.given.is_symlink():
            self.given.rmdir()
        else:
            self.given.unlink(missing_ok=True)

    def run_command_line(self, command: list[str], watched: Sequence[Path]) -> tuple[int, list[str], list[str]]:
        """The exit status, the lines of standard error and which of the watched paths and case files were opened, under a deadline for a waiting read."""
        errors = io.StringIO()
        with deadline(), watched_opens() as seen, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(errors):
            code = candidates.main(command)
        names = {str(path) for path in watched}
        return code, errors.getvalue().splitlines(), [path for path in seen if path in names or path.endswith(".vital")]

    def tracks(self, *extra: str) -> list[str]:
        return ["tracks", *extra, "--case-files", str(self.folder), "--output", str(self.output)]

    def test_control_a_given_file_of_its_own_is_read(self) -> None:
        self.given.write_text(candidates.format_candidates(self.list[:1]))
        code, errors, _ = self.run_command_line(self.tracks("--candidates", str(self.given)), [])
        self.assertEqual((0, ["the command finished"], True), (code, errors, self.output.exists()))

    def test_a_given_candidate_file_that_is_no_file_of_its_own_is_refused_before_it_or_any_case_file_is_opened(self) -> None:
        rows = self.folder / "rows.tsv"
        rows.write_text(candidates.format_candidates(self.list[:1]))
        for name, make in self.entries(rows).items():
            with self.subTest(name):
                self.clear()
                make()
                got = self.run_command_line(self.tracks("--candidates", str(self.given)), [self.given, rows, self.recording])
                self.assertEqual((1, ["cannot read the candidate file"], []), got)
                self.assertFalse(self.output.exists())

    def test_check_refuses_such_a_candidate_file_before_it_reads_the_publisher(self) -> None:
        self.given.symlink_to(self.recording)
        with mock.patch.object(candidates, "rebuild", side_effect=AssertionError("the publisher is read")):
            got = self.run_command_line(["check", "--candidates", str(self.given)], [self.given, self.recording])
        self.assertEqual((1, ["cannot read the candidate file"], []), got)

    def test_a_tracked_candidate_file_that_is_no_file_of_its_own_is_refused_before_it_or_any_case_file_is_opened(self) -> None:
        held = self.folder / "held.tsv"
        held.write_bytes(self.roster.read_bytes())
        self.given = self.roster
        for name, make in self.entries(held).items():
            with self.subTest(name):
                self.clear()
                make()
                said = ""
                with deadline(), watched_opens() as seen:
                    try:
                        candidates.derive_verified_tracks(self.list, self.folder)
                    except ClosedError as error:
                        said = str(error)
                opened = [path for path in seen if path in (str(self.roster), str(held), str(self.recording)) or path.endswith(".vital")]
                self.assertEqual(("cannot read the candidate file", []), (said, opened))

    def test_a_verified_track_file_or_release_pin_through_a_link_is_refused_before_it_is_opened(self) -> None:
        self.given.symlink_to(self.recording)
        refusals = {
            "the verified track file": ["build", "--tracks", str(self.given), "--output", str(self.output)],
            "the release pin": ["build", "--release", str(self.given), "--output", str(self.output)],
        }
        for role, command in refusals.items():
            with self.subTest(role), mock.patch.object(candidates, "read_inputs", side_effect=AssertionError("the publisher is read")):
                self.assertEqual((1, ["cannot read an input"], []), self.run_command_line(command, [self.given, self.recording]))

    def link_in_place(self, other: Path) -> None:
        self.given.unlink()
        self.given.symlink_to(other)

    def link_to_the_moved_file(self, moved: Path) -> None:
        os.replace(self.given, moved)
        self.given.symlink_to(moved)

    def pipe_in_place(self) -> None:
        self.given.unlink()
        os.mkfifo(self.given)

    def test_an_entry_swapped_between_the_look_and_the_open_is_refused(self) -> None:
        lines = candidates.format_candidates(self.list[:1])
        other, second = self.folder / "other.tsv", self.folder / "second_name"
        swaps: dict[str, Callable[[], None]] = {
            "another file with the same lines": lambda: os.replace(other, self.given),
            "a second name appears": lambda: os.link(self.given, second),
            "a link": lambda: self.link_in_place(other),
            "a link to the very file that was looked at": lambda: self.link_to_the_moved_file(other),
            "a pipe": self.pipe_in_place,
        }
        for name, swap in swaps.items():
            with self.subTest(name):
                self.clear()
                second.unlink(missing_ok=True)
                self.given.write_text(lines)
                other.write_text(lines)
                done: list[bool] = []
                with mock.patch.object(os, "open", side_effect=swapping_open(str(self.given), swap, done)):
                    code, errors, _ = self.run_command_line(self.tracks("--candidates", str(self.given)), [])
                self.assertEqual(([True], 1, ["cannot read the candidate file"]), (done, code, errors))
                self.assertFalse(self.output.exists())


LIMIT_BYTES = 65_536  # 64 KiB, the largest candidate file, verified track file or release pin that a command reads


class InputFileLimit(SyntheticRoster):
    """A candidate file, a verified track file or a release pin over 64 KiB is refused from its status, before it is opened. Each file here is a regular file
    with one name, and but for its size it would be read."""

    REFUSAL = "fixed sample: cannot read the candidate file"

    def sized_rows(self, size: int) -> str:
        """The lines of row 11 in a file of exactly ``size`` bytes: the slot, which no check of ``tracks`` reads, fills it."""
        row = self.list[0]
        empty = len(candidates.format_candidates([replace(row, slot="")]).encode())
        return candidates.format_candidates([replace(row, slot="x" * (size - empty))])

    def run_main(self, command: list[str], watched: Path) -> tuple[int, list[str], list[str]]:
        """The exit status, the lines of standard error and which of the watched file and the case files were opened."""
        errors = io.StringIO()
        with (
            mock.patch.object(candidates, "read_inputs", side_effect=AssertionError("the publisher is read")),
            watched_opens() as seen,
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(errors),
        ):
            code = candidates.main(command)
        return code, errors.getvalue().splitlines(), [path for path in seen if path == str(watched) or path.endswith(".vital")]

    def tracks(self, given: Path) -> list[str]:
        return ["tracks", "--candidates", str(given), "--case-files", str(self.folder), "--output", str(self.folder / "verified.tsv")]

    def test_control_a_given_candidate_file_of_exactly_the_limit_is_read(self) -> None:
        given = self.folder / "given.tsv"
        given.write_text(self.sized_rows(LIMIT_BYTES))
        code, errors, _ = self.run_main(self.tracks(given), given)
        self.assertEqual((LIMIT_BYTES, 0, ["the command finished"]), (given.stat().st_size, code, errors))

    def test_a_given_candidate_file_over_the_limit_is_refused_before_it_or_any_case_file_is_opened(self) -> None:
        given = self.folder / "given.tsv"
        for size in (LIMIT_BYTES + 1, 400_000):
            with self.subTest(size=size):
                given.write_text(self.sized_rows(size))
                self.assertEqual((1, ["cannot read the candidate file"], []), self.run_main(self.tracks(given), given))
                self.assertFalse((self.folder / "verified.tsv").exists())

    def test_check_refuses_a_candidate_file_over_the_limit_before_it_reads_the_publisher(self) -> None:
        given = self.folder / "given.tsv"
        given.write_text(self.sized_rows(LIMIT_BYTES + 1))
        with mock.patch.object(candidates, "rebuild", side_effect=AssertionError("the publisher is read")):
            self.assertEqual((1, ["cannot read the candidate file"], []), self.run_main(["check", "--candidates", str(given)], given))

    def test_a_tracked_candidate_file_over_the_limit_is_refused_before_it_is_opened_even_at_its_reviewed_digest(self) -> None:
        for size, expected in ((LIMIT_BYTES, ""), (LIMIT_BYTES + 1, "cannot read the candidate file")):
            with self.subTest(size=size):
                row = self.list[0]
                empty = len(candidates.format_candidates([replace(row, slot="")]).encode())
                self.write_reviewed_roster([replace(row, slot="x" * (size - empty))])
                said = ""
                with watched_opens() as seen:
                    try:
                        candidates.derive_verified_tracks(self.list[:1], self.folder)
                    except ClosedError as error:
                        said = str(error)
                opened = [path for path in seen if path == str(self.roster) or path.endswith(".vital")]
                self.assertEqual((expected, [] if expected else [str(self.roster), "0011.vital"]), (said, opened))

    def test_a_verified_track_file_or_release_pin_over_the_limit_is_refused_before_it_is_opened(self) -> None:
        tracks, release, output = self.folder / "tracks.tsv", self.folder / "release.json", self.folder / "built.tsv"
        lines = VERIFIED_TRACKS_FILE.read_text().splitlines(keepends=True)
        tracks.write_text(lines[0] + lines[1] * (LIMIT_BYTES // len(lines[1]) + 1))
        pin = candidates.RELEASE_FILE.read_text()
        release.write_text(pin + " " * (LIMIT_BYTES + 1 - len(pin.encode())))
        refusals = {"the verified track file": ("--tracks", tracks), "the release pin": ("--release", release)}
        for role, (option, given) in refusals.items():
            with self.subTest(role):
                self.assertGreater(given.stat().st_size, LIMIT_BYTES)
                command = ["build", option, str(given), "--output", str(output)]
                self.assertEqual((1, ["cannot read an input"], []), self.run_main(command, given))
                self.assertFalse(output.exists())

    def test_a_file_that_grows_past_the_limit_between_the_look_and_the_open_is_not_read(self) -> None:
        given = self.folder / "given.tsv"
        given.write_text(self.sized_rows(LIMIT_BYTES))
        done: list[bool] = []

        def grow() -> None:
            with given.open("a") as handle:
                handle.write("x")

        with mock.patch.object(os, "open", side_effect=swapping_open(str(given), grow, done)), mock.patch.object(os, "fdopen", wraps=os.fdopen) as read:
            code, errors, _ = self.run_main(self.tracks(given), given)
        self.assertEqual(([True], 1, ["cannot read the candidate file"], 0), (done, code, errors, read.call_count))

    def test_the_downloaded_checksum_list_is_read_although_it_is_over_the_limit(self) -> None:
        text = "".join(f"{number:064x}  vital_files/{number:04d}.vital\n" for number in range(1, 1500))
        pin = {"key": "list", "size_bytes": len(text), "sha256": hashlib.sha256(text.encode()).hexdigest()}
        release: dict[str, Any] = {"checksum_list": pin, "tables": [{"key": CLINICAL_KEY, "sha256": "0" * 64}]}
        self.assertGreater(len(text), LIMIT_BYTES)
        with (
            mock.patch.object(candidates, "download_key", side_effect=lambda key, target: target.write_text(text)),
            self.assertRaises(ClosedError) as caught,
        ):
            candidates.read_inputs(release, self.folder)
        self.assertEqual(["TABLE_NOT_IN_LIST"], [notice.code.name for notice in caught.exception.notices])


class BuildNeedsVerifiedRows(unittest.TestCase):
    """``build`` writes only when every rebuilt development row has exactly one verified entry, at its checksum."""

    def setUp(self) -> None:
        self.tracked = read_candidates(CANDIDATES_FILE)
        self.verified = candidates.read_verified_tracks(VERIFIED_TRACKS_FILE)
        self.web = [replace(item, arterial_waveform=True) if item.case == 1147 else item for item in self.tracked]

    def build(self, verified: list[VerifiedTracks]) -> tuple[int, str | None, list[str]]:
        """The exit status, the written candidate file or None and the lines of standard error of one build on a rebuild with the web flags."""
        with tempfile.TemporaryDirectory(prefix="verified_build_") as folder:
            tracks, output = Path(folder) / "verified.tsv", Path(folder) / "built.tsv"
            tracks.write_text(candidates.format_verified_tracks(verified))
            errors = io.StringIO()
            with (
                mock.patch.object(candidates, "read_inputs", return_value=([], {}, {})),
                mock.patch.object(candidates, "select_candidates", return_value=self.web),
                contextlib.redirect_stdout(io.StringIO()),
                contextlib.redirect_stderr(errors),
            ):
                code = candidates.main(["build", "--tracks", str(tracks), "--output", str(output)])
            return code, output.read_text() if output.is_file() else None, errors.getvalue().splitlines()

    def test_control_a_build_with_one_entry_for_each_development_row_writes_the_tracked_file(self) -> None:
        self.assertEqual((0, CANDIDATES_FILE.read_text(), ["the command finished"]), self.build(self.verified))

    def test_a_missing_a_wrong_or_a_second_entry_for_a_development_row_stops_the_build_before_any_write(self) -> None:
        own = next(item for item in self.verified if item.case == 1147)
        others = [item for item in self.verified if item.case != 1147]
        cases = {
            "no entry": others,
            "an entry of another checksum": [*others, replace(own, sha256="0" * 64)],
            "the entry twice": [*others, own, own],
            "a second entry of another checksum": [*others, own, replace(own, sha256="0" * 64, arterial_waveform=True)],
        }
        expected = [results.line("notice_unverified")[:-1]]
        for name, verified in cases.items():
            with self.subTest(name):
                self.assertEqual((1, None, expected), self.build(verified))


class HeldOutFlags(unittest.TestCase):
    """The flag of a test patient's row is the publisher's web claim, which no verified file confirms: ``check`` neither passes nor fails by it. The Spark job's
    checksum of the whole candidate file stays the check that the row did not change."""

    def setUp(self) -> None:
        self.tracked = read_candidates(CANDIDATES_FILE)
        self.web = [replace(item, arterial_waveform=True) if item.case == 1147 else item for item in self.tracked]
        self.held = [item.case for item in self.tracked if not candidates.is_development_candidate(item)]

    def check(self, rows: list[Candidate]) -> tuple[int, list[str]]:
        with tempfile.TemporaryDirectory(prefix="held_out_check_") as folder:
            path = Path(folder) / "candidates.tsv"
            path.write_text(candidates.format_candidates(rows))
            sums, sizes = {item.key: item.sha256 for item in rows}, {item.key: item.size_bytes for item in rows}
            errors = io.StringIO()
            with (
                mock.patch.object(candidates, "read_inputs", return_value=([], sums, sizes)),
                mock.patch.object(candidates, "select_candidates", return_value=self.web),
                contextlib.redirect_stdout(io.StringIO()),
                contextlib.redirect_stderr(errors),
            ):
                code = candidates.main(["check", "--candidates", str(path)])
            if rows != self.tracked:
                with self.assertRaises(PatientSplitError) as refused:
                    read_fixed_sample(path)
                self.assertEqual(["sample_file: failed"], refused.exception.problems)
            return code, errors.getvalue().splitlines()

    def changed(self, case: int, **values: Any) -> list[Candidate]:
        return [replace(item, **values) if item.case == case else item for item in self.tracked]

    def test_the_flag_of_a_test_row_decides_nothing_and_the_spark_checksum_still_refuses_the_changed_file(self) -> None:
        self.assertEqual(4, len(self.held))
        for case in self.held:
            with self.subTest(position=self.held.index(case)):
                flag = next(item.arterial_waveform for item in self.tracked if item.case == case)
                self.assertEqual((0, ["the command finished"]), self.check(self.changed(case, arterial_waveform=not flag)))

    def test_control_another_field_of_a_test_row_and_the_flag_of_a_development_row_are_still_judged(self) -> None:
        self.assertEqual((0, ["the command finished"]), self.check(self.tracked))
        for name, rows in {
            "another field of a test row": self.changed(self.held[0], slot="other"),
            "a development flag": self.changed(2466, arterial_waveform=False),
        }.items():
            with self.subTest(name):
                code, lines = self.check(rows)
                self.assertEqual(1, code)
                self.assertTrue(any(line.endswith("the tracked line differs from the rebuilt line") for line in lines), lines)


def patients(development: bool, count: int) -> list[int]:
    found = [patient for patient in range(1, 1000) if is_development(patient) == development]
    return found[:count]


class SlotsFollowVerifiedFiles(unittest.TestCase):
    """Synthetic cases of synthetic patients. A development case whose verified file contradicts the publisher's track list takes no slot of the list's kind:
    the slot goes to the next case in its order, and a single case that the list wrongly gave the waveform stays a candidate among the cases without it."""

    # Single development cases with the waveform by the track list: case, seconds, bytes. The shortest is 21, the middle of the size order 23, the largest 25.
    LISTED = ((21, 10, 100), (22, 20, 200), (23, 30, 300), (24, 40, 400), (25, 50, 500))
    PLAIN = ((31, 90, 50), (32, 90, 60), (33, 90, 70))
    PAIRS = ((41, 42, 1000), (43, 44, 2000), (45, 46, 3000))

    def setUp(self) -> None:
        development = iter(patients(True, 11))
        test_a, test_b, test_c = patients(False, 3)
        self.facts = [self.fact(case, next(development), seconds, size, True) for case, seconds, size in self.LISTED]
        self.facts += [self.fact(case, next(development), seconds, size, False) for case, seconds, size in self.PLAIN]
        for first, second, size in self.PAIRS:
            patient = next(development)
            self.facts += [self.fact(first, patient, 90, size, True), self.fact(second, patient, 90, size, True)]
        self.facts += [self.fact(51, test_a, 90, 80, True), self.fact(52, test_b, 90, 80, False)]
        self.facts += [self.fact(61, test_c, 90, 900, True), self.fact(62, test_c, 90, 900, True)]

    def fact(self, case: int, patient: int, seconds: int, size: int, listed: bool) -> CaseFacts:
        return CaseFacts(case, patient, seconds, size, f"{case:064x}", listed)

    def entry(self, case: int, arterial: bool) -> VerifiedTracks:
        return VerifiedTracks(case, f"{case:064x}", arterial)

    def slots(self, *verified: VerifiedTracks) -> dict[str, list[int]]:
        found: dict[str, list[int]] = {}
        for item in candidates.select_candidates(self.facts, list(verified)):
            found.setdefault(item.slot, []).append(item.case)
        return found

    PLAIN_SLOTS = {
        "repeat_development": [41, 42, 43, 44],
        "repeat_test": [61, 62],
        "no_arterial_development": [31, 32],
        "no_arterial_test": [52],
        "arterial_test": [51],
        "short_development": [21],
        "median_development": [23],
        "largest_development": [25],
    }

    def test_control_with_no_contradiction_the_slots_follow_the_track_list(self) -> None:
        self.assertEqual(self.PLAIN_SLOTS, self.slots())
        self.assertEqual(self.PLAIN_SLOTS, self.slots(self.entry(21, True), self.entry(31, False)))

    def test_a_case_without_the_listed_waveform_leaves_its_arterial_slot_to_the_next_in_order_and_stays_among_the_cases_without_it(self) -> None:
        moves = {"short_development": (21, 22), "median_development": (23, 24), "largest_development": (25, 24)}
        for slot, (denied, following) in moves.items():
            with self.subTest(slot):
                expected = self.PLAIN_SLOTS | {slot: [following], "no_arterial_development": sorted([31, 32, denied])}
                self.assertEqual(expected, self.slots(self.entry(denied, False)))

    def test_a_denied_case_below_the_middle_does_not_move_the_middle_of_the_size_order(self) -> None:
        expected = self.PLAIN_SLOTS | {"short_development": [22], "no_arterial_development": [21, 31, 32]}
        self.assertEqual(expected, self.slots(self.entry(21, False)))

    def test_a_pair_with_a_denied_case_leaves_the_repeat_slot_to_the_next_pair(self) -> None:
        self.assertEqual(self.PLAIN_SLOTS | {"repeat_development": [43, 44, 45, 46]}, self.slots(self.entry(42, False)))

    def test_a_case_whose_file_holds_the_waveform_takes_no_slot_of_the_cases_without_it(self) -> None:
        self.assertEqual(self.PLAIN_SLOTS | {"no_arterial_development": [32, 33]}, self.slots(self.entry(31, True)))

    def test_an_entry_of_another_checksum_a_case_listed_twice_or_a_test_patient_s_entry_moves_nothing(self) -> None:
        cases = {
            "another checksum": (replace(self.entry(21, False), sha256="0" * 64),),
            "two entries": (self.entry(21, False), self.entry(21, False)),
            "a test patient": (self.entry(51, False), self.entry(52, True), self.entry(61, False)),
        }
        for name, verified in cases.items():
            with self.subTest(name):
                self.assertEqual(self.PLAIN_SLOTS, self.slots(*verified))

    def test_no_case_left_for_an_arterial_slot_is_the_known_refusal(self) -> None:
        for name, denied in {"every listed case": range(21, 26), "every case from the middle up": range(23, 26)}.items():
            with self.subTest(name), self.assertRaises(ClosedError) as caught:
                self.slots(*(self.entry(case, False) for case in denied))
            self.assertEqual(["NO_ARTERIAL_DEVELOPMENT"], [notice.code.name for notice in caught.exception.notices])


class BuildReproducesTheTrackedFile(unittest.TestCase):
    """``build`` on facts that hold the tracked rows, with the track list's claim that case 1147 has the waveform, its published length and that of case 3323,
    which is the next shortest. One synthetic case sits just above the middle of the size order, so a middle that moves would take it."""

    SECONDS = {1147: 2510, 3323: 2515}

    def test_the_rules_and_the_verified_file_give_exactly_the_tracked_file(self) -> None:
        tracked = read_candidates(CANDIDATES_FILE)
        facts = [
            CaseFacts(
                item.case,
                item.patient,
                self.SECONDS.get(item.case, 10_000 + item.case),
                item.size_bytes,
                item.sha256,
                True if item.case == 1147 else item.arterial_waveform,
            )
            for item in tracked
        ]
        known = {item.patient for item in tracked}
        other = next(patient for patient in patients(True, 100) if patient not in known)
        facts.append(CaseFacts(9001, other, 20_000, 20_000_000, "9" * 64, True))
        with mock.patch.object(candidates, "read_inputs", return_value=(facts, {}, {})):
            rebuilt, _, _ = candidates.rebuild(candidates.RELEASE_FILE)
        self.assertEqual(CANDIDATES_FILE.read_text(), candidates.format_candidates(rebuilt))


class TrackedVerifiedFile(unittest.TestCase):
    def setUp(self) -> None:
        self.tracked = read_candidates(CANDIDATES_FILE)
        self.verified = candidates.read_verified_tracks(VERIFIED_TRACKS_FILE)

    def test_it_holds_each_development_candidate_at_its_checksum_and_no_other_case(self) -> None:
        development = [(item.case, item.sha256) for item in candidates.development_candidates(self.tracked)]
        self.assertEqual(development, [(item.case, item.sha256) for item in self.verified])
        self.assertEqual([], texts(candidates.verified_track_problems(self.tracked, self.verified)))

    def test_the_stand_in_s_file_holds_the_arterial_waveform_and_the_file_of_case_1147_does_not(self) -> None:
        held = {item.case: item.arterial_waveform for item in self.verified}
        self.assertEqual((True, False), (held[3323], held[1147]))
        slots = {item.case: (item.slot, item.arterial_waveform) for item in self.tracked}
        self.assertEqual((("short_development", True), ("no_arterial_development", False)), (slots[3323], slots[1147]))


class TrackedRowProblems(unittest.TestCase):
    def setUp(self) -> None:
        self.tracked = read_candidates(CANDIDATES_FILE)
        self.verified = candidates.read_verified_tracks(VERIFIED_TRACKS_FILE)

    def problems(self, tracked: list[Candidate] | None = None, verified: list[VerifiedTracks] | None = None) -> list[str]:
        return texts(candidates.verified_track_problems(tracked or self.tracked, self.verified if verified is None else verified))

    def line(self, case: int) -> int:
        return next(position for position, item in enumerate(self.tracked, 2) if item.case == case)

    def test_a_flag_that_disagrees_with_the_verified_file_is_named_by_its_line(self) -> None:
        claimed = [replace(item, arterial_waveform=True) if item.case == 1147 else item for item in self.tracked]
        self.assertEqual(
            [f"candidate file line {self.line(1147)}: its arterial waveform flag disagrees with its hash-verified case file"], self.problems(claimed)
        )

    def test_a_row_with_no_entry_or_an_entry_of_another_checksum_is_refused(self) -> None:
        expected = [f"candidate file line {self.line(1147)}: the verified track file does not hold exactly one entry for its case at its checksum"]
        self.assertEqual(expected, self.problems(verified=[item for item in self.verified if item.case != 1147]))
        self.assertEqual(expected, self.problems(verified=[replace(item, sha256="0" * 64) if item.case == 1147 else item for item in self.verified]))
        self.assertEqual(1, len(candidates.plan_case_problems((1147,), self.tracked, arterial=False, verified=[])))

    def test_an_entry_for_a_case_that_is_no_development_candidate_or_a_second_entry_is_refused(self) -> None:
        held_out = VerifiedTracks(565, next(item.sha256 for item in self.tracked if item.case == 565), True)
        extra = len(self.verified) + 2
        self.assertEqual([f"verified track file line {extra}: its case is no development candidate"], self.problems(verified=[*self.verified, held_out]))
        self.assertEqual([f"verified track file line {extra}: its case is listed twice"], self.problems(verified=[*self.verified, self.verified[0]]))

    def test_a_rebuild_takes_the_verified_flag_and_not_the_publisher_s_web_flag(self) -> None:
        web = [replace(item, arterial_waveform=True) if item.case == 1147 else item for item in self.tracked]
        with mock.patch.object(candidates, "read_inputs", return_value=([], {}, {})), mock.patch.object(candidates, "select_candidates", return_value=web):
            rebuilt, _, _ = candidates.rebuild(candidates.RELEASE_FILE)
        self.assertEqual(self.tracked, rebuilt)


class VerifiedFileForm(unittest.TestCase):
    MARKER = "private-value"

    def test_a_header_or_a_line_that_is_not_the_form_is_refused_by_its_line_and_shows_no_value(self) -> None:
        good = VERIFIED_TRACKS_FILE.read_text().splitlines()
        fields = good[1].split("\t")
        cases = {
            "header": ([f"{good[0]}\t{self.MARKER}", *good[1:]], "first line"),
            "a field too few": ([good[0], "\t".join(fields[:-1])], "line 2"),
            "a flag": ([good[0], "\t".join([*fields[:2], self.MARKER])], "line 2"),
            "a case": ([good[0], "\t".join([self.MARKER, *fields[1:]])], "line 2"),
            "a checksum": ([good[0], "\t".join([fields[0], self.MARKER, fields[2]])], "line 2"),
            "a number over the conversion limit": ([good[0], "\t".join(["9" * 5000, *fields[1:]])], "line 2"),
        }
        with tempfile.TemporaryDirectory() as folder:
            for name, (lines, cause) in cases.items():
                path = Path(folder) / self.MARKER
                path.write_text("\n".join(lines) + "\n")
                with self.subTest(name), self.assertRaises(ClosedError) as caught:
                    candidates.read_verified_tracks(path)
                self.assertIn(cause, str(caught.exception))
                self.assertNotIn(self.MARKER, str(caught.exception))


if __name__ == "__main__":
    unittest.main()

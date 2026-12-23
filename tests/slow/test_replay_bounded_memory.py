"""The ``manifest`` and ``compare`` commands keep a bounded amount in memory, and what they write stays as it was.

The replay container has a fixed memory limit and the number of messages grows with the length of a batch. The commands run as they are, with the verified
inputs replaced by synthetic cases that are made only when they are decoded. The service module imports the publisher's library and the Kafka client, which
this check's environment does not hold, so stand-ins take their place for the import. Every value here is synthetic.

The pinned digests are the outputs of the commands when they still held both files whole: the manifest file byte for byte and the report of the comparison
for each planted fault.

Failure modes covered here:

- A command keeps something for each message (an event, a decoded recording, a row of a file, an ID in a list of missing, unexpected or changed IDs), so a
  long batch fills the replay container's memory.
- Memory outside Python's allocator (a database's) grows with the messages while the traced memory stays flat.
- A command keeps something for each occurrence (its place in the schedule, its row in the manifest, its admission) or for each member of a file that it
  does not use.
- The manifest file differs in one byte: the order of events that are due at one instant, the escape of a text, a separator or the final newline.
- The comparison gives another verdict, exit code or report field than it did: a count, the first IDs of a long list, the order of a list, a window-only run,
  the first send, an admission, an ID that appears twice in a file or a file that is formatted another way.
- A token of a file that is cut by the end of a read (a number, a text, an escape) is read wrongly.
- A file that is not a manifest or an observed file, or that stops early, passes or is read whole before it is refused.
- A scratch database that cannot be written ends with another text than the fixed one, or leaves an output file.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import io
import json
import sqlite3
import sys
import tempfile
import tracemalloc
import unittest
import weakref
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from replay.events.manifest import ManifestError, build_manifest
from replay.events.recording import CaseRecording, CaseTimes, NumericTrack, StringTrack
from replay.events.run import FirstSend, RoomPosition, RunState
from replay.events.schedule import FrozenSchedule, Plan, admitted_occurrences, freeze
from replay.service.state_file import ScheduleFile, StateFile
from scripts import results
from scripts.process import run_command
from tests.fast.replay_support import RUN_ID, SECOND, boundary_recordings, boundary_schedule
from tests.fast.test_replay_manifest import replayed
from tests.slow.test_replay_observe_command import service_module

ROOT = Path(__file__).resolve().parents[2]
MEBIBYTE = 1024**2
# The sizes of the memory checks: synthetic messages, about 2,000 in each synthetic case.
CASE_COUNTS = (5, 20, 40)
READINGS = 2_000
MESSAGE_COUNTS = (10_000, 40_000, 80_000)
SYNTHETIC_ROOMS = 10


def synthetic_times(case: int, readings: int) -> CaseTimes:
    return CaseTimes(case, 0, readings * SECOND, readings * SECOND)


def synthetic_recording(case: int, readings: int) -> CaseRecording:
    """A made-up case of four numeric tracks that hold ``readings`` readings between them."""
    tracks = tuple(
        NumericTrack(f"Synthetic/N{number}", "1", tuple((index * SECOND, float(index % 97)) for index in range(readings // 4))) for number in range(4)
    )
    return CaseRecording(synthetic_times(case, readings), numeric=tracks)


def synthetic_schedule(cases: int, readings: int) -> FrozenSchedule:
    """One room for each case, so that each case is played once."""
    times = tuple(synthetic_times(case, readings) for case in range(1, cases + 1))
    return freeze(Plan(RUN_ID, cases, times, 0, 0, SECOND), 0)


def escaping_recording() -> CaseRecording:
    """A made-up case whose texts need escapes and whose track names, due at one instant, lie above and below the characters that need two UTF-16 units."""
    return CaseRecording(
        CaseTimes(9100, 0, 3 * SECOND, 3 * SECOND),
        numeric=tuple(NumericTrack(name, "1", ((SECOND, 1.5), (SECOND, -0.0))) for name in ("Test/\U0001f600", "Test/", "Test/é", "Test/Z", "Test/a")),
        strings=(StringTrack("Test/TEXT", ((SECOND, 'a "quoted" \\ text\nwith é, \U0001f600 and  '), (2 * SECOND, ""))),),
    )


def every_recording() -> dict[int, CaseRecording]:
    return {**boundary_recordings(), 9100: escaping_recording()}


def mixed_schedule() -> FrozenSchedule:
    recordings = every_recording()
    return freeze(Plan(RUN_ID, 3, tuple(recordings[case].times for case in (9001, 9002, 9100)), 0, 0, 60 * SECOND), 0)


def run_manifest(service: ModuleType, folder: Path, frozen: FrozenSchedule, decode: Callable[[CaseTimes], CaseRecording]) -> tuple[Path, str]:
    """Run the ``manifest`` command on a frozen schedule, with ``decode`` in place of the verified files. Return the file and what the command printed."""
    folder.mkdir(parents=True, exist_ok=True)
    ScheduleFile(folder / "schedule.json").freeze(frozen)
    inputs = SimpleNamespace(times=lambda: {case.case_id: case for case in frozen.plan.cases}, decode=decode)
    out = folder / "manifest.json"
    printed = io.StringIO()
    with (
        mock.patch.object(service, "verify_inputs", lambda record: inputs),
        mock.patch.object(service, "plan_of", lambda record, times: frozen.plan),
        contextlib.redirect_stdout(printed),
    ):
        code = service.command_manifest(SimpleNamespace(schedule_path=folder / "schedule.json"), argparse.Namespace(out=str(out)))
    if code != 0:
        raise AssertionError(f"manifest ended with {code}")
    return out, printed.getvalue()


def run_compare(service: ModuleType, folder: Path, *, window_only: bool = False) -> tuple[int, str]:
    """The exit code of the ``compare`` command on ``manifest.json``, ``observed.json`` and the saved state in ``folder``, with its whole report. The
    command writes the report only for a run that passed (lead rule E4), so the report is taken from ``compare_files``, as the command takes it."""
    saved = service.StateFile(folder / "state").path
    report, ok = service.compare_files(folder / "manifest.json", folder / "observed.json", saved, window_only=window_only)
    return (0 if ok else 1), report


def run_compare_command(service: ModuleType, folder: Path) -> tuple[int, str, str]:
    """Run the ``compare`` command itself and return its exit code and its two streams."""
    arguments = argparse.Namespace(manifest=folder / "manifest.json", observed=folder / "observed.json", window_only=False)
    printed, errors = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(errors):
        code = service.command_compare(SimpleNamespace(state_dir=str(folder / "state")), arguments)
    return code, printed.getvalue(), errors.getvalue()


def compact(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def observed_text(events: dict[str, list[str]]) -> str:
    summary = {"format": "replay_observed_1", "run_id": RUN_ID, "messages": 0, "topics": {}, "content_ids": {}, "room_partitions": {}}
    return compact({**summary, "replay_time_regressions": 0, "events": events}) + "\n"


def save_state(folder: Path, state: RunState | None) -> None:
    if state is not None:
        StateFile(folder / "state").save(state)


class Pair:
    """A manifest, what a faultless replay of it left behind and its saved state, each ready for a fault to be planted."""

    def __init__(self, *, window_us: int = 120 * SECOND) -> None:
        frozen = boundary_schedule(rooms=2, window_us=window_us)
        manifest = build_manifest(frozen, boundary_recordings())
        sent = replayed(frozen)
        self.manifest = manifest
        self.manifest_text = manifest.to_json()
        self.events = {key: list(value) for key, value in sent.events.items()}
        self.admitted = set(sent.admitted)
        self.first = sent.first_send_event_id
        self.schedule_sha256 = frozen.sha256
        self.saved = True
        self.observed_text: str | None = None
        self.window_only = False

    def write(self, folder: Path) -> None:
        (folder / "manifest.json").write_text(self.manifest_text)
        (folder / "observed.json").write_text(self.observed_text if self.observed_text is not None else observed_text(self.events))
        if self.saved:
            first = None if self.first is None else FirstSend(self.first, 1)
            save_state(
                folder,
                RunState(self.schedule_sha256, {0: RoomPosition(1, 0), 1: RoomPosition(1, 0)}, first_send=first, admissions=dict.fromkeys(self.admitted, 1)),
            )

    def ids(self, occurrence: str | None = None) -> list[str]:
        return sorted(key for key, event in self.manifest.events.items() if occurrence is None or event.occurrence_id == occurrence)


def faultless(pair: Pair) -> None:
    pass


def repeated(pair: Pair) -> None:
    for key in pair.ids()[:3]:
        pair.events[key] *= 3


def skipped_occurrence(pair: Pair) -> None:
    for key in pair.ids("9001.1"):
        del pair.events[key]
    pair.admitted.discard("9001.1")


def missing_marker(pair: Pair) -> None:
    del pair.events[next(key for key, event in pair.manifest.events.items() if event.occurrence_id == "9002.0" and event.kind == "case_end")]


def many_missing(pair: Pair) -> None:
    for key in pair.ids()[::3]:
        pair.events.pop(key, None)


def many_changed(pair: Pair) -> None:
    for number, key in enumerate(pair.ids()[::-4]):
        pair.events[key] = [f"{number:064x}"]


def many_conflicts(pair: Pair) -> None:
    for number, key in enumerate(pair.ids()[::5]):
        pair.events[key] = [*pair.events[key], "1" * 64] if number % 2 else ["1" * 64, *pair.events[key]]


def many_unexpected(pair: Pair) -> None:
    for number in range(45):
        track = ("Test/HR", "Test/é", "Test/", "Test/\U0001f600", 'Test/"')[number % 5]
        pair.events[f"{RUN_ID}|0|9001.0|{track}|{90_000 + number}|0"] = ["2" * 64] if number % 2 else ["2" * 64, "3" * 64]


def nothing_observed(pair: Pair) -> None:
    pair.events, pair.saved = {}, False


def no_first_send(pair: Pair) -> None:
    pair.first = None


def late_first_send(pair: Pair) -> None:
    pair.first = next(key for key, event in sorted(pair.manifest.events.items()) if event.due_us > pair.manifest.first_due_us)


def unknown_first_send(pair: Pair) -> None:
    pair.first = "not an expected id"


def unknown_admission(pair: Pair) -> None:
    pair.admitted.add("9009.0")


def no_digest(pair: Pair) -> None:
    pair.events[pair.ids()[7]] = []


def everything(pair: Pair) -> None:
    skipped_occurrence(pair)
    for fault in (many_changed, many_missing, many_unexpected, unknown_admission, late_first_send):
        fault(pair)


def occurrence_without_events(pair: Pair) -> None:
    document = json.loads(pair.manifest_text)
    document["occurrences"]["9009.0"] = [0, 0, 99]
    pair.manifest_text = compact(document) + "\n"
    pair.admitted.add("9009.0")


def reformatted(pair: Pair) -> None:
    """Both files with other spacing and with their keys in another order."""

    def turned(value: Any) -> Any:
        return {key: turned(value[key]) for key in reversed(value)} if isinstance(value, dict) else value

    pair.manifest_text = json.dumps(turned(json.loads(pair.manifest_text)), indent=3, ensure_ascii=False)
    pair.observed_text = "\n \t" + json.dumps(turned(json.loads(observed_text(pair.events))), indent=1) + "\r\n\n"


def repeated_rows(pair: Pair) -> None:
    """Two rows of the manifest with one event ID, which are two elements of a list and not one name twice: the later row counts."""
    key = pair.ids()[2]
    document = json.loads(pair.manifest_text)
    row = next(row for row in document["events"] if row[0] == key)
    document["events"].insert(0, [*row[:6], "5" * 64, row[7]])
    pair.manifest_text = compact(document) + "\n"


SCENARIOS: dict[str, tuple[Callable[[Pair], None], dict[str, Any]]] = {
    "faultless": (faultless, {}),
    "repeated sends": (repeated, {}),
    "skipped occurrence": (skipped_occurrence, {}),
    "missing case-end marker": (missing_marker, {}),
    "many missing": (many_missing, {}),
    "many changed payloads": (many_changed, {}),
    "many conflicting payloads": (many_conflicts, {}),
    "many unexpected": (many_unexpected, {}),
    "nothing observed and no state": (nothing_observed, {}),
    "no first send": (no_first_send, {}),
    "late first send": (late_first_send, {}),
    "unknown first send": (unknown_first_send, {}),
    "unknown admission": (unknown_admission, {}),
    "an ID with no digest": (no_digest, {}),
    "every fault": (everything, {}),
    "an occurrence with no event": (occurrence_without_events, {}),
    "reformatted files": (reformatted, {}),
    "repeated rows": (repeated_rows, {}),
    "drain missing, whole run": (missing_marker, {"window_us": 15 * SECOND}),
    "drain missing, window only": (missing_marker, {"window_us": 15 * SECOND, "window_only": True}),
    "every fault, window only": (everything, {"window_us": 45 * SECOND, "window_only": True}),
}


def scenario(name: str) -> Pair:
    plant, options = SCENARIOS[name]
    pair = Pair(window_us=options.get("window_us", 120 * SECOND))
    pair.window_only = options.get("window_only", False)
    plant(pair)
    return pair


def compared(service: ModuleType, name: str) -> tuple[int, str]:
    pair = scenario(name)
    with tempfile.TemporaryDirectory() as made:
        pair.write(Path(made))
        return run_compare(service, Path(made), window_only=pair.window_only)


# The exit code and the SHA-256 of the report of each scenario.
PINNED_REPORTS: dict[str, tuple[int, str]] = {
    "faultless": (0, "03d985175798771bdf884f2478cfc6f9220ff0c81960fb3a03558450198bdede"),
    "repeated sends": (0, "88c034a8347f2dd50ebab1a33531920987db7e066cef463e8caceeb88a6c6bdc"),
    "skipped occurrence": (1, "9735c3d16019a706d61221342171c449e0b68e0621870f8176e754bdc4250533"),
    "missing case-end marker": (1, "1f45dc2cb3b4a2f70d0d524b061835f55b04b74696331697ef3f780bc0648e84"),
    "many missing": (1, "c567be399cf9f70503490290867d5a28e3075a99833a58237ec9d167ac056f7f"),
    "many changed payloads": (1, "ff6559a95cbcff60ebb8c82ec63376b85cf10ee91b70d0b9d2bae97fb66c54c3"),
    "many conflicting payloads": (1, "138c4159a11699f3d1ed786e21d5b2d207984b3ecacd962156337e7d52e909ba"),
    "many unexpected": (1, "0c2141d0415de6ccdfe5e40b94eeea8c4670798c760ffc9b8d85ec0a342a4cfe"),
    "nothing observed and no state": (1, "fb4701065f8c76a09730d111ae895563f9be50a5ed2c9137f5b08f8529e34b48"),
    "no first send": (1, "2c5ca206c8d94545866ffa5f3bc83c68e6a736786991ed21c89831e3e322ef0c"),
    "late first send": (1, "de97f5db619b4a93d63c15e5e83700b68897678c237c2e2d351e488724f209ab"),
    "unknown first send": (1, "6fbd5a486fc296d8a03743bc1413d817a630e03d256d3fa1e4a64e07b9bb6ea9"),
    "unknown admission": (1, "dbed8429ee052d2aed37f9513ecd1e550d6ea3cd8f2adef416cb09d900f426d1"),
    "an ID with no digest": (0, "03d985175798771bdf884f2478cfc6f9220ff0c81960fb3a03558450198bdede"),
    "every fault": (1, "722932e44d0416b95959d5991ab0a5a7d495b76c4e1f48f06d1a8dd2c7171e54"),
    "an occurrence with no event": (0, "450bd4c79cee40e8c608750383e40c742a2a45fcb6ab456549f5df6eb8b276dd"),
    "reformatted files": (0, "03d985175798771bdf884f2478cfc6f9220ff0c81960fb3a03558450198bdede"),
    "repeated rows": (0, "03d985175798771bdf884f2478cfc6f9220ff0c81960fb3a03558450198bdede"),
    "drain missing, whole run": (1, "873c9d82aaf79f97d2984cbf21b3e4b526593572e676b0b16378b46b35466628"),
    "drain missing, window only": (0, "72c040d771f738d39c5f7c9db5183ebdbc79820f403362ec3f3b294b34195913"),
    "every fault, window only": (1, "04af1911530970cfe192d87f29859337b527bf49e78e809230e6496acb9ea93c"),
}
PINNED_MANIFEST_SHA256 = "9ad1065970ca74650d99267db810fefb49538683c13287bd6d55e21524fced2e"
PINNED_SUMMARY = '{"events": 394, "occurrences": 26, "schedule_sha256": "418672faf8f7c305b46f8643e7ddf46e50d4b027d1b4a776e201943eb1e1e588"}\n'


class Command(unittest.TestCase):
    def setUp(self) -> None:
        self.service = service_module(self)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)


class Watched(CaseRecording):
    """A recording that a weak reference can follow."""


class ManifestOutput(Command):
    def test_control_the_manifest_file_and_the_summary_are_byte_for_byte_what_they_were(self) -> None:
        recordings = every_recording()
        out, printed = run_manifest(self.service, self.root, mixed_schedule(), lambda times: recordings[times.case_id])
        self.assertEqual(PINNED_MANIFEST_SHA256, hashlib.sha256(out.read_bytes()).hexdigest())
        self.assertEqual(PINNED_SUMMARY, printed)
        self.assertEqual(0o640, out.stat().st_mode & 0o777)
        self.assertEqual(out.read_text(), build_manifest(mixed_schedule(), recordings).to_json())

    def test_each_case_is_decoded_once_and_its_recording_is_let_go_before_the_next_one(self) -> None:
        frozen = boundary_schedule(rooms=3, window_us=60 * SECOND)
        made: list[weakref.ref[Watched]] = []
        held: list[int] = []
        decoded: list[int] = []

        def decode(times: CaseTimes) -> CaseRecording:
            held.append(sum(1 for item in made if item() is not None))
            decoded.append(times.case_id)
            found = boundary_recordings()[times.case_id]
            recording = Watched(found.times, found.numeric, found.strings, found.waveforms)
            made.append(weakref.ref(recording))
            return recording

        run_manifest(self.service, self.root, frozen, decode)
        self.assertGreater(len(admitted_occurrences(frozen)), 2)
        self.assertEqual(([9001, 9002], [0, 0]), (decoded, held))

    def test_two_events_with_one_id_are_refused_by_that_id_and_leave_no_file(self) -> None:
        from replay.events import manifest as module

        real = module.expected_events
        for later_us in (0, 1):
            folder = self.root / str(later_us)

            def twice(*arguments: Any, later_us: int = later_us) -> Any:
                events = list(real(*arguments))
                return [*events, replace(events[0], due_us=events[0].due_us + later_us)]

            with self.subTest(due_us_later=later_us):
                with mock.patch.object(module, "expected_events", twice), self.assertRaisesRegex(ManifestError, "^two expected events have the ID "):
                    run_manifest(self.service, folder, boundary_schedule(), lambda times: boundary_recordings()[times.case_id])
                self.assertEqual(["schedule.json"], sorted(path.name for path in folder.iterdir()))

    def test_a_schedule_whose_first_due_instant_no_event_has_is_refused_and_leaves_no_file(self) -> None:
        frozen = FrozenSchedule(boundary_schedule().plan, -7)
        with self.assertRaisesRegex(ManifestError, "no expected event is due at the frozen first due instant -7"):
            run_manifest(self.service, self.root, frozen, lambda times: boundary_recordings()[times.case_id])
        self.assertEqual(["schedule.json"], sorted(path.name for path in self.root.iterdir()))


class CompareOutput(Command):
    def test_the_command_writes_the_whole_report_of_a_run_that_passed_and_one_fixed_line_for_a_planted_fault(self) -> None:
        """What ``compare`` itself shows: the report of a run that passed on standard output, and for a run that did not pass its one row of the result
        table, with no section, ID, occurrence or count."""
        for name in SCENARIOS:
            pair = scenario(name)
            if pair.window_only:
                continue
            with self.subTest(fault=name), tempfile.TemporaryDirectory() as made:
                pair.write(Path(made))
                code, printed, errors = run_compare_command(self.service, Path(made))
                expected, report = run_compare(self.service, Path(made))
                self.assertEqual(expected, code)
                if code == 0:
                    self.assertEqual((report, ""), (printed, errors))
                    continue
                self.assertEqual("", printed)
                self.assertEqual(results.line("replay_compare_failed"), errors)

    def test_control_each_planted_fault_gives_the_report_and_the_exit_code_that_it_gave(self) -> None:
        for name in SCENARIOS:
            with self.subTest(fault=name):
                code, printed = compared(self.service, name)
                self.assertEqual(PINNED_REPORTS.get(name), (code, hashlib.sha256(printed.encode()).hexdigest()), printed[:2000])

    def test_control_the_pinned_faults_reach_past_the_first_lines_of_every_long_list(self) -> None:
        for name, field in (
            ("many missing", "missing_ids"),
            ("many changed payloads", "payload_mismatches"),
            ("many conflicting payloads", "conflicting_duplicates"),
            ("many unexpected", "unexpected_ids"),
        ):
            with self.subTest(fault=name):
                report = json.loads(compared(self.service, name)[1])
                self.assertGreater(report[field], 20)
                self.assertTrue(any(line.endswith(f"and {report[field] - 20} more") for line in report["failures"]), report["failures"][-3:])

    def test_a_report_is_the_same_wherever_the_reads_of_the_files_end(self) -> None:
        from replay.events import json_stream

        for size in (1, 2, 3, 7, 64):
            with mock.patch.object(json_stream, "READ_CHARACTERS", size):
                for name in ("faultless", "many unexpected", "reformatted files", "repeated rows"):
                    with self.subTest(characters=size, fault=name):
                        code, printed = compared(self.service, name)
                        self.assertEqual(PINNED_REPORTS.get(name), (code, hashlib.sha256(printed.encode()).hexdigest()), printed[:2000])


class Refusals(Command):
    def refused(self, kind: type[Exception], *, manifest: str | bytes | None = None, observed: str | bytes | None = None) -> BaseException:
        pair = scenario("faultless")
        pair.write(self.root)
        for name, text in (("manifest.json", manifest), ("observed.json", observed)):
            if text is not None:
                (self.root / name).write_bytes(text if isinstance(text, bytes) else text.encode())
        with self.assertRaises(kind) as caught:
            run_compare(self.service, self.root)
        return caught.exception

    def test_control_a_manifest_that_is_not_one_is_refused_as_a_manifest(self) -> None:
        text = scenario("faultless").manifest_text
        document = json.loads(text)
        row = document["events"][0]
        cases: dict[str, str] = {
            "empty": "",
            "not JSON": "events",
            "a list": "[1]",
            "stops in a row": text[: len(text) // 3],
            "stops before its end": text.rstrip()[:-1],
            "more after its end": text + "x",
            "a second document": text + "{}",
            "a comma before the end of the rows": text.replace("]]", "],]", 1),
            "no comma between two rows": text.replace("],[", "][", 1),
            "an earlier format": compact({**document, "format": "replay_manifest_1"}),
            "no format": compact({key: value for key, value in document.items() if key != "format"}),
            "no events": compact({key: value for key, value in document.items() if key != "events"}),
            "no window": compact({key: value for key, value in document.items() if key != "window_end_us"}),
            "a row of seven": compact({**document, "events": [row[:7]]}),
            "a row of nine": compact({**document, "events": [[*row, 1]]}),
            "a row whose ID is a list": compact({**document, "events": [[[1], *row[1:]]]}),
            "an occurrence of two": compact({**document, "occurrences": {"9001.0": [0, 0]}}),
        }
        for name, changed in cases.items():
            with self.subTest(manifest=name):
                self.refused(ManifestError, manifest=changed)
        self.refused(UnicodeDecodeError, manifest=b"\xff" + text.encode())

    def test_control_an_observed_file_that_is_not_one_is_refused(self) -> None:
        text = observed_text(scenario("faultless").events)
        cases = {
            "empty": "",
            "not JSON": "events",
            "stops in a digest": text[: len(text) // 3],
            "stops before its end": text.rstrip()[:-1],
            "more after its end": text + "x",
            "a comma before the end of a list": text.replace('"]', '",]', 1),
            "a key that is not a text": text.replace('"events":{', '"events":{1:["a"],', 1),
            "another format": text.replace("replay_observed_1", "replay_observed_2"),
        }
        for name, changed in cases.items():
            with self.subTest(observed=name):
                self.refused(ValueError, observed=changed)
        self.refused(UnicodeDecodeError, observed=b"\xff" + text.encode())

    def test_a_manifest_row_whose_compared_fields_are_not_of_their_types_is_refused_as_not_a_manifest(self) -> None:
        document = json.loads(scenario("faultless").manifest_text)
        row = document["events"][0]
        for name, place, value in (
            ("an ID that is a number", 0, 1),
            ("an occurrence that is a number", 3, 1),
            ("a due instant that is a text", 4, "0"),
            ("a due instant that is a Boolean", 4, False),
            ("a window flag that is a text", 5, "yes"),
            ("a digest that is nothing", 6, None),
        ):
            with self.subTest(row=name):
                changed = [*row]
                changed[place] = value
                caught = self.refused(ManifestError, manifest=compact({**document, "events": [changed]}))
                self.assertEqual("the manifest file is not a manifest of this format", str(caught))

    def test_an_observed_file_without_its_events_in_their_form_is_refused_as_not_of_the_format(self) -> None:
        document = json.loads(observed_text({}))
        cases = {
            "no events": {key: value for key, value in document.items() if key != "events"},
            "events that are a list": {**document, "events": []},
            "digests that are a text": {**document, "events": {"a": "abc"}},
            "a digest that is a number": {**document, "events": {"a": [1]}},
        }
        for name, changed in cases.items():
            with self.subTest(observed=name):
                self.assertEqual("the observed file is not of this format", str(self.refused(ValueError, observed=compact(changed))))

    def test_a_value_that_never_ends_is_refused_before_the_rest_of_the_file_is_held(self) -> None:
        from replay.events import json_stream

        endless = '"' + "x" * (8 * MEBIBYTE)
        for name, kind in (("manifest", ManifestError), ("observed", ValueError)):
            with self.subTest(file=name), mock.patch.object(json_stream, "VALUE_CHARACTERS", 64 * 1024):
                pair = scenario("faultless")
                pair.write(self.root)
                (self.root / f"{name}.json").write_text('{"events":' + ("[[" if name == "manifest" else '{"a":[') + endless)
                tracemalloc.start()
                try:
                    with self.assertRaises(kind):
                        run_compare(self.service, self.root)
                    peak = tracemalloc.get_traced_memory()[1]
                finally:
                    tracemalloc.stop()
                self.assertLess(peak, 3 * MEBIBYTE)


class SpoolFailure(Command):
    """The scratch database fails part way, as a full disk does. The text of the failure is fixed and no output is left."""

    def failing(self, after: int) -> Any:
        real = sqlite3.connect

        class Failing(sqlite3.Connection):
            calls = 0

            def execute(self, *arguments: Any) -> Any:
                Failing.calls += 1
                if Failing.calls > after:
                    raise sqlite3.OperationalError("database or disk is full: a private place")
                return super().execute(*arguments)

        return mock.patch.object(sqlite3, "connect", lambda *arguments, **options: real(*arguments, factory=Failing, **options))

    def test_a_manifest_whose_scratch_database_fails_ends_with_the_fixed_text_and_leaves_no_file(self) -> None:
        for after in (0, 4, 30):
            folder = self.root / str(after)
            with self.subTest(after=after):
                with self.failing(after), self.assertRaises(RuntimeError) as caught:
                    run_manifest(self.service, folder, boundary_schedule(), lambda times: boundary_recordings()[times.case_id])
                self.assertEqual(("SpoolError", "the expected events cannot be spooled to disk"), (type(caught.exception).__name__, str(caught.exception)))
                self.assertIsNone(caught.exception.__cause__)
                self.assertTrue(caught.exception.__suppress_context__)
                self.assertEqual(["schedule.json"], sorted(path.name for path in folder.iterdir()))

    def test_a_comparison_whose_scratch_database_fails_ends_with_the_fixed_text_and_prints_no_report(self) -> None:
        scenario("faultless").write(self.root)
        for after in (0, 4, 30):
            printed = io.StringIO()
            with self.subTest(after=after):
                with self.failing(after), self.assertRaises(RuntimeError) as caught, contextlib.redirect_stdout(printed):
                    run_compare(self.service, self.root)
                self.assertEqual(
                    ("SpoolError", "the manifest and the observed messages cannot be spooled to disk"), (type(caught.exception).__name__, str(caught.exception))
                )
                self.assertTrue(caught.exception.__suppress_context__)
                self.assertEqual("", printed.getvalue())


def traced_peak(work: Callable[[], object]) -> int:
    tracemalloc.start()
    try:
        work()
        return tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


def synthetic_rows(count: int) -> list[tuple[str, str, int, str]]:
    """``(event ID, occurrence ID, due instant, digest)`` of ``count`` made-up events of ``SYNTHETIC_ROOMS`` rooms, in the order of the manifest."""
    rows = []
    for number in range(count):
        room, at = number % SYNTHETIC_ROOMS, number // SYNTHETIC_ROOMS * SECOND
        occurrence = f"{room + 1}.0"
        event_id = f"{RUN_ID}|{room}|{occurrence}|Synthetic/N0|{at}|0"
        rows.append((event_id, occurrence, at, hashlib.sha256(event_id.encode()).hexdigest()))
    return sorted(rows, key=lambda row: (row[2], row[0]))


def write_synthetic_pair(folder: Path, count: int, fault: str) -> None:
    """A synthetic manifest of ``count`` events and the files of a run that held them all (``faultless``), none of them (``missing``), each under another ID
    (``unexpected``), each with another payload (``changed``) or one ID ``count`` times (``one ID``)."""
    folder.mkdir(parents=True, exist_ok=True)
    rows = synthetic_rows(count)
    occurrences = {f"{room + 1}.0": [room, 0, room] for room in range(SYNTHETIC_ROOMS)}
    header = {"first_due_us": 0, "format": "replay_manifest_2", "occurrences": occurrences, "run_id": RUN_ID, "schedule_sha256": "0" * 64}
    with (folder / "manifest.json").open("w") as handle:
        handle.write('{"events":[')
        for number, (event_id, occurrence, at, digest) in enumerate(rows):
            row = [event_id, "numeric", int(occurrence.split(".")[0]) - 1, occurrence, at, True, digest, None]
            handle.write(("," if number else "") + compact(row))
        handle.write("]," + compact({**header, "window_end_us": count * SECOND, "window_start_us": 0})[1:] + "\n")
    with (folder / "observed.json").open("w") as handle:
        handle.write('{"content_ids":{},"events":{')
        if fault == "one ID":
            handle.write(compact(rows[0][0]) + ":[" + ",".join([f'"{rows[0][3]}"'] * count) + "]")
        elif fault != "missing":
            for number, (event_id, _, _, digest) in enumerate(sorted(rows)):
                key = event_id + "|again" if fault == "unexpected" else event_id
                handle.write(("," if number else "") + compact(key) + ":[" + compact("0" * 64 if fault == "changed" else digest) + "]")
        handle.write('},"format":"replay_observed_1","run_id":' + compact(RUN_ID) + "}\n")
    first = FirstSend(rows[0][0], 1)
    positions = {room: RoomPosition(1, 0) for room in range(SYNTHETIC_ROOMS)}
    save_state(folder, RunState("0" * 64, positions, first_send=first, admissions=dict.fromkeys(occurrences, 1)))


class ManifestMemory(Command):
    def peak(self, cases: int) -> int:
        frozen, folder = synthetic_schedule(cases, READINGS), self.root / f"manifest_{cases}"
        found: list[str] = []
        peak = traced_peak(lambda: found.append(run_manifest(self.service, folder, frozen, lambda times: synthetic_recording(times.case_id, READINGS))[1]))
        self.assertEqual(cases * (READINGS + 3), json.loads(found[0])["events"])
        return peak

    def test_the_peak_memory_of_the_command_does_not_grow_with_the_number_of_messages(self) -> None:
        self.peak(2)
        peaks = [self.peak(cases) for cases in CASE_COUNTS]
        self.assertLess(max(peaks), 4 * MEBIBYTE, peaks)
        self.assertLess(peaks[-1] - peaks[0], MEBIBYTE, peaks)


class CompareMemory(Command):
    def peak(self, count: int, fault: str) -> int:
        folder = self.root / f"compare_{count}_{fault}"
        write_synthetic_pair(folder, count, fault)
        found: list[tuple[int, str]] = []
        peak = traced_peak(lambda: found.append(run_compare(self.service, folder)))
        report = json.loads(found[0][1])
        self.assertEqual(count, report["expected_events"])
        counted = {"missing": "missing_ids", "unexpected": "unexpected_ids", "changed": "payload_mismatches"}
        self.assertEqual(0 if fault == "faultless" else 1, found[0][0], report["failures"][:3])
        if fault in counted:
            self.assertEqual(count, report[counted[fault]])
        return peak

    def test_the_peak_memory_of_the_command_does_not_grow_with_the_number_of_messages(self) -> None:
        self.peak(1_000, "faultless")
        for fault in ("faultless", "missing", "unexpected", "changed", "one ID"):
            with self.subTest(run=fault):
                peaks = [self.one_id_peak(count) if fault == "one ID" else self.peak(count, fault) for count in MESSAGE_COUNTS]
                self.assertLess(max(peaks), 4 * MEBIBYTE, peaks)
                self.assertLess(peaks[-1] - peaks[0], MEBIBYTE, peaks)

    def one_id_peak(self, count: int) -> int:
        """One ID that is received ``count`` times, so that every other ID is missing."""
        folder = self.root / f"compare_{count}_one"
        write_synthetic_pair(folder, count, "one ID")
        found: list[tuple[int, str]] = []
        peak = traced_peak(lambda: found.append(run_compare(self.service, folder)))
        report = json.loads(found[0][1])
        self.assertEqual((1, count - 1, 1), (found[0][0], report["missing_ids"], report["duplicate_ids"]))
        return peak


# One made-up case of two seconds, played over and over in one room, so that the occurrences grow and the longest case does not.
REPEATED_CASE = CaseRecording(CaseTimes(9200, 0, 2 * SECOND, 2 * SECOND), numeric=(NumericTrack("Synthetic/N0", "1", ((SECOND, 1.0),)),))
REPEAT_COUNTS = (80, 8_000)
EXTRA_MEMBERS = (1_000, 12_000)


def repeated_schedule(occurrences: int) -> FrozenSchedule:
    return freeze(Plan(RUN_ID, 1, (REPEATED_CASE.times,), 0, 0, occurrences * 2 * SECOND), 0)


def write_faultless_run(folder: Path, frozen: FrozenSchedule) -> None:
    """The observed file and the saved state of a run that held every event of ``manifest.json`` in ``folder``."""
    document = json.loads((folder / "manifest.json").read_text())
    (folder / "observed.json").write_text(observed_text({row[0]: [row[6]] for row in document["events"]}))
    first = FirstSend(next(row[0] for row in document["events"] if row[4] == frozen.first_due_us), 1)
    admissions = dict.fromkeys(document["occurrences"], 1)
    save_state(folder, RunState(frozen.sha256, {0: RoomPosition(len(admissions), 0)}, first_send=first, admissions=admissions))


class ManyOccurrences(Command):
    def manifest_peak(self, occurrences: int) -> int:
        frozen, folder = repeated_schedule(occurrences), self.root / f"manifest_{occurrences}"
        found: list[str] = []
        peak = traced_peak(lambda: found.append(run_manifest(self.service, folder, frozen, lambda times: REPEATED_CASE)[1]))
        self.assertEqual(occurrences, json.loads(found[0])["occurrences"])
        return peak

    def test_the_peak_memory_of_the_manifest_command_does_not_grow_with_the_number_of_occurrences(self) -> None:
        self.manifest_peak(2)
        peaks = [self.manifest_peak(count) for count in REPEAT_COUNTS]
        self.assertLess(peaks[-1] - peaks[0], MEBIBYTE, peaks)

    def compare_peak(self, occurrences: int) -> int:
        frozen, folder = repeated_schedule(occurrences), self.root / f"compare_{occurrences}"
        run_manifest(self.service, folder, frozen, lambda times: REPEATED_CASE)
        write_faultless_run(folder, frozen)
        found: list[tuple[int, str]] = []
        peak = traced_peak(lambda: found.append(run_compare(self.service, folder)))
        report = json.loads(found[0][1])
        self.assertEqual((0, occurrences), (found[0][0], report["expected_occurrences"]), report["failures"][:3])
        return peak

    def test_the_peak_memory_of_a_passing_comparison_does_not_grow_with_the_number_of_occurrences(self) -> None:
        self.compare_peak(2)
        peaks = [self.compare_peak(count) for count in REPEAT_COUNTS]
        self.assertLess(peaks[-1] - peaks[0], MEBIBYTE, peaks)

    def test_control_the_occurrences_stand_in_the_order_of_their_names_in_the_file(self) -> None:
        frozen = repeated_schedule(40)
        out, _ = run_manifest(self.service, self.root, frozen, lambda times: REPEATED_CASE)
        text = out.read_text()
        self.assertEqual(compact(json.loads(text)) + "\n", text)
        self.assertEqual(build_manifest(frozen, {9200: REPEATED_CASE}).to_json(), text)
        self.assertLess(text.index('"9200.10":'), text.index('"9200.2":'))

    def test_a_failing_comparison_names_every_occurrence_in_the_order_of_their_names(self) -> None:
        frozen = repeated_schedule(40)
        run_manifest(self.service, self.root, frozen, lambda times: REPEATED_CASE)
        write_faultless_run(self.root, frozen)
        (self.root / "observed.json").write_text(observed_text({}))
        save_state(self.root, RunState(frozen.sha256, {0: RoomPosition(0, 0)}, admissions={"9300.10": 1, "9300.2": 1}))
        code, printed = run_compare(self.service, self.root)
        report = json.loads(printed)
        names = sorted(f"9200.{repeat}" for repeat in range(40))
        self.assertEqual(
            (1, names, [], names, ["9300.10", "9300.2"]),
            (code, report["missing_occurrences"], report["partial_occurrences"], report["missing_admissions"], report["unexpected_admissions"]),
        )


class UnknownMembers(Command):
    """Members that the comparison does not use. It still reads them, and it must not keep them."""

    def peak(self, name: str, count: int) -> int:
        folder = self.root / f"{count}"
        folder.mkdir()
        scenario("faultless").write(folder)
        path = folder / name
        text = path.read_text().lstrip()
        extra = "".join(f'"extra_{number:05d}":{{"note":"{"x" * 100}"}},' for number in range(count))
        path.write_text("{" + extra + text[1:])
        found: list[tuple[int, str]] = []
        peak = traced_peak(lambda: found.append(run_compare(self.service, folder)))
        self.assertEqual(PINNED_REPORTS["faultless"][1], hashlib.sha256(found[0][1].encode()).hexdigest())
        return peak

    def test_the_peak_memory_of_a_comparison_does_not_grow_with_the_number_of_unknown_members(self) -> None:
        for name in ("manifest.json", "observed.json", "state/state.json"):
            with self.subTest(file=name):
                self.root = Path(tempfile.mkdtemp(dir=self.root))
                self.peak(name, 10)
                peaks = [self.peak(name, count) for count in EXTRA_MEMBERS]
                self.assertLess(peaks[-1] - peaks[0], MEBIBYTE, peaks)


# A command in a fresh process, which prints the most memory that the process ever held. The traced memory above cannot see what a C library holds.
PROCESS = """
import resource, sys
sys.path.insert(0, sys.argv[1])
from pathlib import Path
from tests.slow import test_replay_bounded_memory as test
test.child(sys.argv[2], int(sys.argv[3]), Path(sys.argv[4]))
print(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024))
"""


def child(command: str, size: int, folder: Path) -> None:
    case = unittest.TestCase()
    service = service_module(case)
    if command == "manifest":
        run_manifest(service, folder, synthetic_schedule(size, READINGS), lambda times: synthetic_recording(times.case_id, READINGS))
    elif run_compare(service, folder)[0] != 0:
        raise AssertionError("the synthetic comparison failed")


class ProcessMemory(unittest.TestCase):
    def resident_peak(self, command: str, size: int, folder: Path) -> int:
        done = run_command(sys.executable, ["-B", "-c", PROCESS, str(ROOT), command, str(size), str(folder)], timeout=240, cwd=ROOT)
        self.assertEqual(0, done.returncode, done.stderr[-600:])
        return int(done.stdout.strip().splitlines()[-1])

    def test_the_most_memory_that_the_manifest_process_holds_does_not_grow_with_the_number_of_messages(self) -> None:
        with tempfile.TemporaryDirectory() as made:
            small, large = (self.resident_peak("manifest", cases, Path(made) / str(cases)) for cases in (5, 80))
            self.assertLess(large - small, 12 * MEBIBYTE, (small, large))

    def test_the_most_memory_that_the_compare_process_holds_does_not_grow_with_the_number_of_messages(self) -> None:
        with tempfile.TemporaryDirectory() as made:
            for count in (10_000, 160_000):
                write_synthetic_pair(Path(made) / str(count), count, "faultless")
            small, large = (self.resident_peak("compare", count, Path(made) / str(count)) for count in (10_000, 160_000))
            self.assertLess(large - small, 12 * MEBIBYTE, (small, large))


if __name__ == "__main__":
    unittest.main()

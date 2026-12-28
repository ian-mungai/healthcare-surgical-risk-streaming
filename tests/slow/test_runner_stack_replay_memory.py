"""The replay run's memory case: ``manifest`` and ``compare`` each run under the replay container's memory limit, and the run starts only when Docker holds
the limits of its services and the host's reserve.

Failure modes covered here:

- A command whose container was not held to the limit, or whose peak memory is not shown to be below it, passes.
- A command passes although it did not exit 0, or although its own reply does not agree: a ``compare`` that exits 0 and says ``ok`` false, or a reply of
  another form.
- A ``compare`` passes on a reply that says ``ok`` true and is not the whole report of a run that passed: a bare ``ok``, a report with a field missing, added
  or of another type, one that counts or lists a failure, or one over other events or occurrences than ``manifest`` gave.
- A line that the wrapper did not print counts as its reading, or the wrapper loses its child's exit code or prints its line inside another one.
- A count, a size or any other value of a reply reaches the record or the console.
- A step that a measured command needs failed, and the case goes on to a verdict.
- Another command runs under the memory limit's override, or the case plays other cases, another window or another topic than its plan's.
- The run starts when Docker's memory does not hold the limits of its services and the host's reserve, or takes a reply of another form as the total.
- A case of the memory plan is not in the tracked development set, or is not admitted before its file is read.

The runner is untracked, so the tests run only where it is on disk. A stand-in answers every command; nothing starts but the wrapper's own text, which runs
over stand-in control group files.
"""

from __future__ import annotations

import contextlib
import functools
import io
import json
import sys
import tempfile
import unittest
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

import yaml

from replay.service.check import compare_files
from replay.service.state_file import StateFile
from scripts import results
from scripts.process import CompletedProcess, TimeoutExpired, run_command
from tests.e2e import run_record
from tests.fast import run_data, run_minimal, run_registry
from tests.fast.gate_stand_in import bare
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import import_runner
from tests.slow.test_replay_bounded_memory import SCENARIOS, scenario

ROOT = Path(__file__).resolve().parents[2]
RUNNER = ROOT / "tests" / "e2e" / "stack_replay.py"
SKIPPED = "the temporary acceptance runner is not in this checkout"
MIB = 1024 * 1024
# The replay service's limit in compose/limits.yml, and the limits of Kafka, the registry and the replay in the test stack's Compose file with the host's
# reserve of compose/limits.yml.
LIMIT_BYTES = 1024 * MIB
NEEDED_BYTES = (1024 + 768 + 2048 + 4096) * MIB
# Values that only a reply or a reading holds: none of them may reach the record or the console.
EVENTS, PEAK, REPLY_TEXT = 424_243, 524_288_017, "reply-only-text"
SCHEDULE = "ab" * 32
SUCCESS = results.line("exited_0")
OWN = "its own reply agrees"


def done(code: int = 0, out: str = "", err: str = "") -> CompletedProcess[str]:
    return CompletedProcess(["docker"], code, out, err)


def reading(mark: str, peak: object = PEAK, limit: object = LIMIT_BYTES) -> str:
    return f"{mark} memory_peak_bytes {peak} memory_max_bytes {limit}"


def one_line(mark: str) -> str:
    """What the wrapper prints after its child: its own line break and its reading on a line of its own."""
    return f"\n{reading(mark)}\n"


def wrapped_reading(printed: Callable[[str], str], mark: str) -> str:
    """What the wrapper prints after its child when a case varies the reading with ``printed``."""
    return printed_after(printed(mark))


def printed_after(text: str) -> str:
    """What the wrapper prints after its child for a reading ``text`` that a case varies: a line of its own, or nothing at all for no text."""
    return f"\n{text}\n" if text else ""


def summary(**changes: object) -> str:
    return json.dumps({"events": EVENTS, "occurrences": 7, "schedule_sha256": SCHEDULE, **changes}) + "\n"


# The report of ``compare`` of a run that passed over the events and occurrences of ``summary``, every field as the command writes it.
PASSED: dict[str, object] = {
    "ok": True,
    "window_only": False,
    "expected_events": EVENTS,
    "expected_occurrences": 7,
    "missing_ids": 0,
    "unexpected_ids": 0,
    "payload_mismatches": 0,
    "conflicting_duplicates": 0,
    "duplicate_ids": 0,
    "missing_occurrences": [],
    "partial_occurrences": [],
    "missing_admissions": [],
    "unexpected_admissions": [],
    "first_send_ok": True,
    "first_send": "the first send is an event due at the first due instant",
    "failures": [],
}


def report(**changes: object) -> str:
    return json.dumps({**PASSED, **changes}, indent=1, sort_keys=True) + "\n"


def written_report(name: str) -> tuple[bool, dict[str, Any]]:
    """Whether the scenario ``name`` of the replay's own comparison passed, and the report that the command's own code wrote for it."""
    pair = scenario(name)
    with tempfile.TemporaryDirectory(prefix="memory_report_") as made:
        folder = Path(made)
        pair.write(folder)
        saved = StateFile(folder / "state").path
        text, passed = compare_files(folder / "manifest.json", folder / "observed.json", saved, window_only=pair.window_only)
    found: dict[str, Any] = json.loads(text)
    return passed, found


class Replay:
    """Docker in front of the memory case. A measured command, one sent with the override file, answers with its scenario's exit code, reply and reading."""

    def __init__(self) -> None:
        self.codes: dict[str, int] = {}
        self.replies = {"manifest": summary(), "compare": report()}
        self.readings: dict[str, Callable[[str], str]] = {"manifest": one_line, "compare": one_line}
        self.errors: dict[str, str] = {}
        self.words: list[list[str]] = []
        self.commands: list[tuple[str, tuple[str, ...]]] = []
        self.overrides: dict[str, dict[str, Any]] = {}
        self.topics: list[str] = []

    def __call__(self, program: str, words: list[str], **options: Any) -> CompletedProcess[str]:
        if words[0] != "compose":
            return done(1 if words[1:2] == ["inspect"] else 0)
        self.words.append(words)
        files = [words[index + 1] for index, word in enumerate(words) if word == "-f"]
        sent = words[words.index("-p") + 2 :]
        if sent[0] == "exec":
            self.topics.append(sent[sent.index("--topic") + 1])
            return done(self.codes.get("topic", 0))
        command = sent[sent.index("replay") + 1]
        self.commands.append((command, tuple(sent[sent.index("replay") + 2 :])))
        if len(files) == 1:
            return done(self.codes.get(command, 0), "{}\n")
        service = yaml.safe_load(Path(files[1]).read_text())["services"]["replay"]
        self.overrides[command] = service
        mark = service["entrypoint"][3]
        # The standard error of the command is the child's own reply, whole, and after it what the wrapper printed.
        return done(self.codes.get(command, 0), self.replies[command], self.errors.get(command, SUCCESS) + self.readings[command](mark))


@unittest.skipUnless(RUNNER.is_file(), SKIPPED)
class MemoryCase(unittest.TestCase):
    def setUp(self) -> None:
        self.module: ModuleType = import_runner("stack_replay")
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="memory_case_"))).resolve()
        self.run_dir = self.root / "work" / "run"
        self.run_dir.mkdir(parents=True)
        self.replay = Replay()
        self.console = ""

    def play(self) -> run_minimal.MinimalRecord:
        record = run_minimal.MinimalRecord(
            feature="replay: formats, gate, schedule, replay, restart and manifest", slug="stack_replay", rerun=self.module.RERUN, sources=(RUNNER,)
        )
        registry = run_registry.Registry(Path(tempfile.mkdtemp(prefix="registry_", dir=self.root)), "0123abcd")
        out = io.StringIO()
        with mock.patch.object(self.module, "run_command", bare(self.replay)), contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            stack = self.module.Stack(record, registry, "replay:test", self.root / "landed", self.run_dir)
            self.module.memory_run(stack, record, self.module.FULL)
        self.console = out.getvalue()
        return record

    def found(self, record: run_minimal.MinimalRecord) -> dict[str, tuple[bool, list[str]]]:
        """For each observation of the case: whether it held, and the names of its flags that are false."""
        return {
            item.step: (item.passed, [name for name, held in item.values["flags"].items() if not held])  # type: ignore[attr-defined]
            for item in record.observations
            if item.case == self.module.MEMORY_CASE
        }

    def test_control_both_commands_hold_and_the_record_holds_only_flags(self) -> None:
        record = self.play()
        self.assertEqual({"manifest": (True, []), "compare": (True, [])}, self.found(record))
        self.assertEqual([["flags"], ["flags"]], [sorted(item.values) for item in record.observations])  # type: ignore[attr-defined]
        self.assertFalse(run_minimal.form_problem(record))
        saved = json.dumps([vars(item) for item in record.observations]) + self.console
        for value in (str(EVENTS), str(PEAK), str(LIMIT_BYTES), REPLY_TEXT, SCHEDULE):
            self.assertNotIn(value, saved)

    def test_only_manifest_and_compare_run_under_the_limit_without_swap(self) -> None:
        self.play()
        self.assertEqual(["freeze", "manifest", "run", "observe", "compare"], [command for command, _ in self.replay.commands])
        self.assertEqual({"manifest", "compare"}, set(self.replay.overrides))
        for service in self.replay.overrides.values():
            self.assertEqual(("1024m", "1024m"), (service["mem_limit"], service["memswap_limit"]))
            self.assertEqual(["python", "-c", self.module.MEMORY_WRAP], service["entrypoint"][:3])
            self.assertEqual(["-m", "replay.service"], service["entrypoint"][4:])
        self.assertNotIn("$", self.module.MEMORY_WRAP, "Compose reads a dollar sign as a variable")

    def test_the_case_plays_its_plan_s_cases_and_window_in_ten_rooms_on_a_topic_of_its_own(self) -> None:
        self.play()
        document = json.loads((self.run_dir / "memory.json").read_text())
        plan = self.module.FULL
        self.assertEqual((list(plan.memory_cases), plan.memory_window, 10), (document["cases"], document["window_seconds"], document["rooms"]))
        self.assertEqual(([self.module.MEMORY_TOPIC], self.module.MEMORY_TOPIC), (self.replay.topics, document["input_topic"]))
        self.assertNotEqual(self.module.INPUT_TOPIC, self.module.MEMORY_TOPIC)
        arguments = dict(self.replay.commands)
        wanted = ("--manifest", "/opt/replay/run/memory_manifest.json", "--observed", "/opt/replay/run/memory_observed.json")
        self.assertEqual(wanted, arguments["compare"][-4:])
        self.assertEqual(("--out", "/opt/replay/run/memory_manifest.json"), arguments["manifest"][-2:])
        self.assertEqual(("--out", "/opt/replay/run/memory_observed.json"), arguments["observe"][-2:])

    def test_a_comparison_that_exits_0_and_says_not_ok_fails(self) -> None:
        self.replay.replies["compare"] = report(ok=False)
        self.assertEqual((False, ["its own reply agrees"]), self.found(self.play())["compare"])

    def agreed(self, reply: str, events: int = EVENTS, occurrences: int = 7) -> tuple[bool, list[str]]:
        """What the case records for ``compare`` when ``manifest`` gave this many events and occurrences and ``compare`` exits 0 with ``reply``."""
        self.replay = Replay()
        self.replay.replies = {"manifest": summary(events=events, occurrences=occurrences), "compare": reply}
        return self.found(self.play())["compare"]

    def test_control_the_report_that_the_command_writes_for_a_run_that_passed_agrees(self) -> None:
        for name in ("faultless", "repeated sends", "an ID with no digest", "reformatted files"):
            with self.subTest(name):
                passed, written = written_report(name)
                self.assertTrue(passed)
                found = self.agreed(json.dumps(written) + "\n", written["expected_events"], written["expected_occurrences"])
                self.assertEqual((True, []), found)
        self.assertEqual(set(PASSED), set(written_report("faultless")[1]))
        self.assertEqual(PASSED["first_send"], written_report("faultless")[1]["first_send"])

    def test_the_report_of_a_run_that_failed_never_agrees_when_only_its_ok_says_so(self) -> None:
        failed = 0
        for name in SCENARIOS:
            passed, written = written_report(name)
            if passed:
                continue
            failed += 1
            with self.subTest(name):
                claimed = json.dumps({**written, "ok": True}) + "\n"
                found = self.agreed(claimed, written["expected_events"], written["expected_occurrences"])
                self.assertEqual((False, ["its own reply agrees"]), found)
        self.assertGreater(failed, 10)

    def test_a_reply_that_says_ok_and_is_not_the_whole_report_of_a_run_that_passed_fails(self) -> None:
        replies = {
            "a bare ok": json.dumps({"ok": True}) + "\n",
            "ok over the events alone": json.dumps({"ok": True, "expected_events": EVENTS}) + "\n",
            **{f"no {name}": json.dumps({key: value for key, value in PASSED.items() if key != name}) + "\n" for name in PASSED},
            "a field more": report(extra=0),
            "a missing event listed": report(failures=[f"missing event ID: {REPLY_TEXT}"], missing_ids=1),
            "a line of a failure alone": report(failures=[REPLY_TEXT]),
            "a missing ID counted": report(missing_ids=1),
            "an unexpected ID counted": report(unexpected_ids=1),
            "a payload mismatch counted": report(payload_mismatches=1),
            "a conflicting duplicate counted": report(conflicting_duplicates=1),
            "a missing occurrence": report(missing_occurrences=[REPLY_TEXT]),
            "a partial occurrence": report(partial_occurrences=[REPLY_TEXT]),
            "a missing admission": report(missing_admissions=[REPLY_TEXT]),
            "an unexpected admission": report(unexpected_admissions=[REPLY_TEXT]),
            "a first send that did not hold": report(first_send_ok=False),
            "another first send line": report(first_send="no first send was recorded"),
            "a comparison of the window only": report(window_only=True),
            "a count that is false": report(missing_ids=False),
            "a count that is a fraction": report(missing_ids=0.0),
            "a first send that is 1": report(first_send_ok=1),
            "failures that are no list": report(failures={}),
            "duplicates below zero": report(duplicate_ids=-1),
            "duplicates that are a text": report(duplicate_ids="0"),
            "other events than the manifest's": report(expected_events=EVENTS - 1),
            "other occurrences than the manifest's": report(expected_occurrences=6),
            "events as a text": report(expected_events=str(EVENTS)),
        }
        for name, reply in replies.items():
            with self.subTest(name):
                self.assertEqual((False, ["its own reply agrees"]), self.agreed(reply))
        saved = json.dumps([vars(item) for item in self.play().observations]) + self.console
        self.assertNotIn(REPLY_TEXT, saved)

    def test_no_report_agrees_after_a_manifest_summary_that_is_not_in_its_form(self) -> None:
        for name, given in (("an empty document", "{}"), ("no document", "text"), ("no occurrence count", json.dumps({"events": EVENTS}))):
            with self.subTest(name):
                self.replay = Replay()
                self.replay.replies["manifest"] = given
                self.assertEqual((False, ["its own reply agrees"]), self.found(self.play())["compare"])

    def test_a_command_that_failed_or_whose_reply_is_not_its_own_fails(self) -> None:
        cases = {
            "compare failed and says ok": ("compare", 1, report(), ["exit 0", "its own reply agrees"]),
            "compare was killed": ("compare", 137, "", ["exit 0", "its own reply agrees"]),
            "compare says a text for ok": ("compare", 0, report(ok="true"), ["its own reply agrees"]),
            "compare says 1 for ok": ("compare", 0, report(ok=1), ["its own reply agrees"]),
            "compare says ok twice": ("compare", 0, '{"ok": false, "ok": true}', ["its own reply agrees"]),
            "compare prints no document": ("compare", 0, "ok\n", ["its own reply agrees"]),
            "manifest prints no document": ("manifest", 0, REPLY_TEXT, ["its own reply agrees"]),
            "manifest holds no event": ("manifest", 0, summary(events=0), ["its own reply agrees"]),
            "manifest holds no occurrence": ("manifest", 0, summary(occurrences=0), ["its own reply agrees"]),
            "manifest says another key": ("manifest", 0, summary(ok=False), ["its own reply agrees"]),
            "manifest has no schedule digest": ("manifest", 0, summary(schedule_sha256="none"), ["its own reply agrees"]),
        }
        for name, (command, code, reply, failed) in cases.items():
            with self.subTest(name):
                self.replay = Replay()
                self.replay.codes[command], self.replay.replies[command] = code, reply
                self.assertEqual((False, failed), self.found(self.play())[command])

    def test_a_manifest_that_did_not_exit_0_sends_no_comparison_and_the_case_fails(self) -> None:
        self.replay.codes["manifest"] = 137
        found = self.found(self.play())
        self.assertEqual(["manifest"], list(found))
        self.assertFalse(found["manifest"][0])
        self.assertEqual(["freeze", "manifest"], [command for command, _ in self.replay.commands])

    def test_a_peak_that_is_not_shown_below_the_limit_in_a_container_held_to_it_fails(self) -> None:
        held, under = "held to the replay limit", "peak below the replay limit"
        cases: dict[str, tuple[Callable[[str], str], list[str]]] = {
            "a peak at the limit": (lambda mark: reading(mark, peak=LIMIT_BYTES), [under]),
            "a peak above the limit": (lambda mark: reading(mark, peak=LIMIT_BYTES + 1), [under]),
            "no peak": (lambda mark: reading(mark, peak=0), [under]),
            "a container of another limit": (lambda mark: reading(mark, limit=2 * LIMIT_BYTES), [held]),
            "a container with no limit": (lambda mark: reading(mark, limit="max"), [OWN, held, under]),
            "no line": (lambda mark: "", [OWN, held, under]),
            "two lines": (lambda mark: f"{reading(mark)}\n{reading(mark)}", [OWN, held, under]),
            "a line of another run's mark": (lambda mark: reading(f"{mark}0"), [OWN, held, under]),
            "a line inside another one": (lambda mark: f"log: {reading(mark)}", [OWN, held, under]),
            "a line with more after it": (lambda mark: f"{reading(mark)} and more", [OWN, held, under]),
            "a number too long": (lambda mark: reading(mark, peak="1" * 21), [OWN, held, under]),
        }
        for command in ("manifest", "compare"):
            for name, (printed, failed) in cases.items():
                with self.subTest(command=command, reading=name):
                    self.replay = Replay()
                    self.replay.readings[command] = functools.partial(wrapped_reading, printed)
                    self.assertEqual((False, failed), self.found(self.play())[command])

    def test_a_reply_that_is_not_whole_beside_a_good_summary_and_a_good_reading_fails_and_a_whole_one_passes(self) -> None:
        refusal = results.line("replay_reference_not_text")
        cases = {
            "a refusal row at status 0": refusal,
            "no row": "",
            "a cut row": SUCCESS.removesuffix("\n"),
            "two success rows": SUCCESS + SUCCESS,
            "a line of progress before the row": "synthetic progress\n" + SUCCESS,
            "a refusal and a success row": refusal + SUCCESS,
        }
        for command in ("manifest", "compare"):
            for name, child in cases.items():
                with self.subTest(command=command, reply=name):
                    self.replay = Replay()
                    self.replay.errors[command] = child
                    self.assertEqual((False, [OWN]), self.found(self.play())[command])

    def test_the_measured_commands_ask_compose_for_no_progress_so_that_standard_error_is_the_child_s_reply_and_the_reading(self) -> None:
        self.play()
        measured = [words for words in self.replay.words if words.count("-f") == 2]
        self.assertEqual(2, len(measured))
        for words in measured:
            self.assertEqual(["compose", "--progress", "quiet"], words[:3])

    def test_a_step_that_a_measured_command_needs_failed_blocks_the_run(self) -> None:
        for step, sent in (
            ("topic", []),
            ("freeze", ["freeze"]),
            ("run", ["freeze", "manifest", "run"]),
            ("observe", ["freeze", "manifest", "run", "observe"]),
        ):
            with self.subTest(step):
                self.replay = Replay()
                self.replay.codes[step] = 1
                with self.assertRaises(self.module.Blocked) as raised:
                    self.play()
                self.assertEqual(1, raised.exception.exit_code)
                self.assertEqual(sent, [command for command, _ in self.replay.commands])

    def test_each_run_marks_its_reading_with_a_mark_of_its_own(self) -> None:
        marks = []
        for _ in range(2):
            self.replay = Replay()
            self.play()
            marks.append(self.replay.overrides["manifest"]["entrypoint"][3])
        self.assertNotEqual(marks[0], marks[1])


@unittest.skipUnless(RUNNER.is_file(), SKIPPED)
class Wrapper(unittest.TestCase):
    """The wrapper's own text, run here with the control group folder replaced by a stand-in."""

    def setUp(self) -> None:
        self.module: ModuleType = import_runner("stack_replay")
        self.group = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="memory_wrap_"))).resolve()
        (self.group / "memory.peak").write_text(f"{PEAK}\n")
        (self.group / "memory.max").write_text(f"{LIMIT_BYTES}\n")
        self.assertEqual(1, self.module.MEMORY_WRAP.count("/sys/fs/cgroup"))
        self.wrap = self.module.MEMORY_WRAP.replace("/sys/fs/cgroup", str(self.group))

    def test_it_exits_as_its_child_did_and_prints_its_line_on_a_line_of_its_own(self) -> None:
        for child, code in (
            ("import sys; sys.stderr.write('unfinished'); sys.exit(0)", 0),
            ("import sys; sys.exit(3)", 3),
            ("import os, signal; os.kill(os.getpid(), signal.SIGKILL)", 137),
        ):
            with self.subTest(code=code):
                found = run_command(sys.executable, ["-c", self.wrap, "mark_1", "-c", child], timeout=60)
                self.assertEqual(code, found.returncode)
                self.assertEqual(reading("mark_1"), found.stderr.splitlines()[-1])

    def test_its_line_is_the_reading_that_the_case_takes_and_what_precedes_it_is_the_child_s_reply_exactly(self) -> None:
        for text in ("", SUCCESS, "unfinished", "a\r\n"):
            with self.subTest(child=text):
                code = f"import sys; sys.stderr.buffer.write({text.encode()!r})"
                found = run_command(sys.executable, ["-c", self.wrap, "mark_1", "-c", code], timeout=60, keep_newlines=True)
                self.assertEqual((text, PEAK, LIMIT_BYTES), self.module.memory_split(found.stderr, "mark_1"))

    def test_a_stderr_that_is_not_one_reading_at_its_end_is_no_split(self) -> None:
        row, one = SUCCESS, reading("mark_1")
        for label, text in (
            ("no reading", row),
            ("the reading before the reply", f"{one}\n{row}"),
            ("two readings", f"{row}\n{one}\n{one}\n"),
            ("a reading with more after it", f"{row}\n{one}\nmore\n"),
            ("a reading inside a line", f"{row}\nlog: {one}\n"),
            ("a reading of another mark", f"{row}\n{reading('mark_2')}\n"),
            ("a cut reading", f"{row}\n{one}"),
        ):
            with self.subTest(label):
                self.assertIsNone(self.module.memory_split(text, "mark_1"))


@unittest.skipUnless(RUNNER.is_file(), SKIPPED)
class Preflight(unittest.TestCase):
    def setUp(self) -> None:
        self.module: ModuleType = import_runner("stack_replay")
        self.calls: list[tuple[list[str], dict[str, Any]]] = []

    def asked(self, reply: str, code: int = 0, errors: str = "") -> None:
        def info(program: str, words: list[str], **options: Any) -> CompletedProcess[str]:
            self.calls.append((words, options))
            return done(code, reply, errors)

        with mock.patch.object(self.module, "run_command", bare(info)):
            self.module.require_memory(gate_record())

    def test_the_run_needs_the_limits_of_its_services_and_the_host_reserve(self) -> None:
        self.asked(f"{NEEDED_BYTES}\n")
        with self.assertRaises(self.module.Blocked) as raised:
            self.asked(f"{NEEDED_BYTES - 1}\n")
        self.assertEqual(self.module.MEMORY_SHORT, str(raised.exception))
        for words, options in self.calls:
            self.assertEqual(["info", "--format", "{{.MemTotal}}"], words)
            self.assertIs(True, options["keep_newlines"])
            self.assertEqual(60, options["timeout"])

    def test_a_reply_of_another_form_or_of_a_failed_command_is_no_memory_total(self) -> None:
        large = str(10**12)
        replies = (
            "",
            "\n",
            f"{large}\r\n",
            f" {large}\n",
            f"{large} \n",
            f"{large}\n\n",
            f"{large}\nWARNING: more\n",
            f"-{large}\n",
            "1" * 21 + "\n",
            "١" * 13,
            large,
            str(NEEDED_BYTES),
        )
        for reply, code in (*((reply, 0) for reply in replies), (f"{large}\n", 1)):
            with self.subTest(reply=reply, code=code), self.assertRaises(self.module.Blocked) as raised:
                self.asked(reply, code)
            self.assertEqual((self.module.MEMORY_UNREAD, code), (str(raised.exception), raised.exception.exit_code))

    def test_a_number_beside_a_warning_on_standard_error_is_no_memory_total(self) -> None:
        with self.assertRaises(self.module.Blocked) as raised:
            self.asked(f"{NEEDED_BYTES}\n", 0, "WARNING: a notice of the daemon\n")
        self.assertEqual((self.module.MEMORY_UNREAD, 0), (str(raised.exception), raised.exception.exit_code))


@unittest.skipUnless(RUNNER.is_file(), SKIPPED)
class InTheRun(unittest.TestCase):
    """Where the case stands in a run, with every other case, the stack and the build stood in."""

    CASES = (
        "control_run",
        "planted_in_observation",
        "restart_run",
        "skipped_first_occurrence",
        "substituted_version",
        "too_many_rooms",
        "service_submit_cases",
        "service_serve_cases",
        "service_stop_cases",
        "service_stop_during_verification_cases",
        "memory_run",
    )

    def setUp(self) -> None:
        self.module: ModuleType = import_runner("stack_replay")
        self.called: list[str] = []
        self.admitted: set[int] = set()

    def run_main(self, argv: list[str], **changes: object) -> dict[str, Any]:
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="memory_run_"))).resolve()
        reference = root / "reference.json"
        reference.write_text("{}")

        def case(name: str) -> Callable[..., Any]:
            def play(*_: object) -> Any:
                self.called.append(name)
                return {"control_run": (None, None, None, None), "restart_run": (None, True)}.get(name)

            return play

        every = frozenset(range(1, 6389))
        checked = run_data.admit

        def admit(record: Any, cases: tuple[int, ...], table: Path) -> bool:
            self.admitted = set(cases)
            return checked(record, cases, table)

        def memory(*_: object) -> None:
            self.called.append("preflight")

        stand_ins: dict[str, Any] = {
            "ROOT": root,
            "recorded_state": lambda _: ("a" * 40, "b" * 64),
            "fill_landed_cache": lambda *_: {"clinical_data.csv": reference},
            "require_memory": memory,
            # The run's own Docker reads (its cleanup's), through the run's Docker step gate (round 7): an image reads absent, all else answers 0.
            "run_command": bare(lambda _program, words, **_options: done(1) if words[1:2] == ["inspect"] else done(0)),
            "build_landed_copy": lambda *_: (None, reference),
            "build_image": lambda registry, image, _: registry.created(registry.add("image", image)),
            "Stack": lambda *_: SimpleNamespace(start=lambda: None),
            "RegistryClient": lambda *_: None,
            "registered_formats": lambda *_: {},
            **{name: case(name) for name in self.CASES},
            **changes,
        }
        patches: list[Any] = [mock.patch.object(self.module, name, value) for name, value in stand_ins.items()]
        patches += [mock.patch.object(run_data, "pinned_cases", lambda _: (every, every)), mock.patch.object(run_data, "admit", admit)]
        patches += [mock.patch.object(run_record, "ROOT", root)]
        out = io.StringIO()
        with contextlib.ExitStack() as stack, contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            for patch in patches:
                stack.enter_context(patch)
            self.code = self.module.main(argv)
        self.console = out.getvalue()
        (folder,) = (root / "runs").iterdir()
        saved: dict[str, Any] = json.loads((folder / "record.json").read_text())
        return saved

    def test_a_full_run_plays_the_memory_case_last_after_the_preflight(self) -> None:
        saved = self.run_main([])
        self.assertEqual(["preflight", *self.CASES], [name for index, name in enumerate(self.called) if name not in self.called[:index]])
        self.assertEqual("full", saved["mode"])

    def test_only_memory_plays_that_case_alone_and_is_no_commit_evidence(self) -> None:
        saved = self.run_main(["--only-memory"])
        self.assertEqual(["preflight", "memory_run"], self.called)
        self.assertEqual("iteration", saved["mode"])
        self.assertIn("only the memory case ran (--only-memory): not commit evidence", saved["limits"])

    def test_only_memory_saves_and_prints_a_pass_only_for_the_whole_report_of_a_run_that_passed(self) -> None:
        module = self.module

        class Started(module.Stack):  # type: ignore[name-defined, misc]
            def start(self) -> None:
                return None

        missing = report(failures=["missing event ID: synthetic"], missing_ids=1)
        for name, reply, outcome in (
            ("the whole report", report(), "pass"),
            ("a bare ok", json.dumps({"ok": True}), "fail"),
            ("ok with a missing event", missing, "fail"),
        ):
            with self.subTest(name):
                replay = Replay()
                replay.replies["compare"] = reply
                saved = self.run_main(["--only-memory"], memory_run=module.memory_run, Stack=Started, run_command=bare(replay))
                self.assertEqual((outcome, run_minimal.CLEAN), (saved["outcome"], saved["cleanup"]), saved["observations"])
                self.assertEqual((outcome == "pass", outcome == "pass"), (self.code == 0, "pass: record in" in self.console))

    def test_only_memory_and_only_stop_cannot_be_asked_together(self) -> None:
        with self.assertRaises(SystemExit) as raised, contextlib.redirect_stderr(io.StringIO()):
            self.module.main(["--only-memory", "--only-stop"])
        self.assertEqual(2, raised.exception.code)

    def test_a_preflight_that_did_not_hold_builds_no_image(self) -> None:
        def short(*_: object) -> None:
            raise self.module.Blocked(self.module.MEMORY_SHORT)

        def build(*_: object) -> None:
            raise AssertionError("the image was built")

        saved = self.run_main(["--only-memory"], require_memory=short, build_image=build)
        self.assertEqual(("blocked: a required step could not run", []), (saved["outcome"], self.called))

    def test_a_preflight_past_its_deadline_blocks_the_run(self) -> None:
        def late(*_: object) -> None:
            raise TimeoutExpired("docker", 60)

        self.assertEqual("blocked: a required step could not run", self.run_main(["--only-memory"], require_memory=late)["outcome"])

    def test_the_cases_of_the_memory_plan_are_admitted_and_checked_with_the_other_plans(self) -> None:
        self.run_main(["--iteration"], ITERATION=replace(self.module.ITERATION, memory_cases=(4016,)))
        self.assertIn(4016, self.admitted)
        for plans in (self.module.FULL, self.module.ITERATION):
            self.assertTrue(plans.memory_cases and plans.memory_window > 0)
            self.assertEqual([], self.module.plan_problems(plans, control_needs_arterial=False))
        refused = self.module.plan_problems(replace(self.module.FULL, memory_cases=(565,)), control_needs_arterial=False)
        self.assertEqual(["memory case"], sorted({problem.split(":")[0] for problem in refused}))


if __name__ == "__main__":
    unittest.main()

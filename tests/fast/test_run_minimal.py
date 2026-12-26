"""Offline cases of the minimal evidence record, its save, the finalization with the stop signals blocked, the teardown journal and the source check
(``tests.fast.run_minimal``). Each run saves into a temporary folder; no case needs Docker, a server or AWS."""

from __future__ import annotations

import ast
import contextlib
import functools
import io
import json
import os
import signal
import sys
import tempfile
import textwrap
import threading
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import cleanup_engine
from scripts.process import ProcessGroupSurvived, run_command
from tests.e2e import run_record
from tests.e2e.run_record import ROOT, Record
from tests.fast import admitted_launch, run_data, run_minimal, run_registry, run_save
from tests.fast.test_run_registry import Engine, one_short_write

SOURCES = (Path(__file__),)
# A text that stands for a value that a service replied, built while the test runs so that no constant of this file holds it: no record, log or console line
# may hold it.
REPLIED = "".join(("reply", "-7f3a91c2"))


def new_record(slug: str = "catalog_proof") -> run_minimal.MinimalRecord:
    record = run_minimal.MinimalRecord(feature="a proof", slug=slug, rerun="rerun it", sources=SOURCES)
    run_data.admit_no_case_tables(record)
    return record


def read_run(folder: Path) -> dict[str, Any]:
    document: dict[str, Any] = json.loads((folder / "record.json").read_text())
    return document


def noted(into: list[str], word: str) -> bool:
    """Note that a step ran; a step that returns true holds."""
    into.append(word)
    return True


class Ran:
    def __init__(self, code: int, run: run_minimal.MinimalRun, console: str) -> None:
        self.code, self.run, self.console = code, run, console

    @property
    def folder(self) -> Path:
        if self.run.folder is None:
            raise AssertionError("the run made no folder")
        return self.run.folder

    @property
    def saved(self) -> dict[str, Any]:
        return read_run(self.folder)

    def texts(self) -> str:
        """Every text of the run folder but the registry, and the console."""
        held = [path.read_text() for path in self.folder.iterdir() if path.name != run_registry.REGISTRY_FILE]
        return "\n".join([*held, self.console])


class MinimalCase(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.runs = Path(self.temporary.name).resolve()
        self.previous = {number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
        self.mask = signal.pthread_sigmask(signal.SIG_BLOCK, [])
        self.received: list[int] = []
        for number in self.previous:
            signal.signal(number, lambda received, _frame: self.received.append(received))
        self.addCleanup(self.restore_signals)

    def restore_signals(self) -> None:
        signal.pthread_sigmask(signal.SIG_SETMASK, self.mask)
        for number, handler in self.previous.items():
            signal.signal(number, handler)

    def run_it(
        self,
        steps: Callable[[run_minimal.MinimalRun], object],
        teardown: Callable[[run_minimal.MinimalRun, run_minimal.Teardown], object] | None = None,
        read_back: Callable[[], bool] = lambda: True,
        record: run_minimal.MinimalRecord | None = None,
        **options: Any,
    ) -> Ran:
        run = run_minimal.MinimalRun(record or new_record(), self.runs, teardown_steps=("restore", "remove the containers"))
        console = io.StringIO()
        with mock.patch.object(run_record, "ROOT", self.runs), contextlib.redirect_stdout(console), contextlib.redirect_stderr(console):
            code = run_minimal.minimal_run(
                run, lambda: steps(run), (lambda done: teardown(run, done)) if teardown else lambda _done: None, read_back, **options
            )
        return Ran(code, run, console.getvalue())


def held(run: run_minimal.MinimalRun) -> None:
    run.record.check("the case", "control", "it holds", True, flags={"rows equal": True}, exits={"exit": 0}, seconds={"seconds": 1.5})


class ReadBackProcesses(MinimalCase):
    """Round 6, rule 3 and finding 5: a run passes only when every process that it started is confirmed ended, by the ledger or by its own in-memory record.
    The read-back runs on a sealed registry, which holds no ledger line, so its client is held by the in-memory record."""

    def left_running(self) -> Callable[[], bool]:
        """A read-back whose client outlives the launcher's kill, as when a process of its group survives SIGKILL, and which answers cleanly."""
        programs: list[Any] = []

        def reap() -> None:
            for program in programs:
                program.kill()
                program.wait(timeout=30)

        self.addCleanup(reap)

        def stop(started: Any, error: BaseException | None) -> None:
            programs.append(started.child)
            raise ProcessGroupSurvived("a process of the group was still running after SIGKILL")

        def read_back() -> bool:
            with mock.patch.object(cleanup_engine.Started, "stop", stop), contextlib.suppress(ProcessGroupSurvived):
                run_command("/bin/sleep", ["30"], timeout=0.2)
            return True

        return read_back

    def test_a_read_back_whose_client_may_still_run_is_never_a_pass(self) -> None:
        ran = self.run_it(held, read_back=self.left_running())
        record = ran.saved
        self.assertEqual(("fail", run_minimal.LEFT), (record["outcome"], record["cleanup"]), record["observations"])
        self.assertEqual(1, ran.code)

    def test_a_read_back_whose_client_ended_is_a_pass(self) -> None:
        """The control: the same read-back with a client that ended and was confirmed so passes."""

        def read_back() -> bool:
            run_command("/usr/bin/true", [], timeout=30)
            return True

        ran = self.run_it(held, read_back=read_back)
        self.assertEqual(("pass", run_minimal.CLEAN, 0), (ran.saved["outcome"], ran.saved["cleanup"], ran.code), ran.saved["observations"])


class KeptImageTags(MinimalCase):
    """Owner decision B (Dec 15 2026): a run removes no image tag. Its record says so in one fixed literal line of its teardown section, which points to the
    run's registry file for the names, and holds no tag name itself."""

    TAG = "kepttag"

    @staticmethod
    def engine(words: list[str]) -> tuple[int, str, str]:
        """An engine with no object of any name: every inspect finds none and every listing is empty."""
        if words[1:2] == ["inspect"]:
            return 1, "", f"Error response from daemon: No such object: {words[-1]}\n"
        return 0, "", ""

    def building(self, end: int) -> Callable[[run_minimal.MinimalRun], None]:
        """The steps of a run that builds one image tag, whose build client ends with ``end``."""

        def steps(run: run_minimal.MinimalRun) -> None:
            held(run)
            entry = run.registry.add("image", f"surgical-risk-test:{run.token}-{self.TAG}")
            admitted_launch.launch(run.registry, self.engine, [entry], lambda: end)

        return steps

    @staticmethod
    def lines(ran: Ran) -> list[dict[str, Any]]:
        return [item for item in ran.saved["observations"] if item["case"] == run_minimal.IMAGE_TAGS_KEPT_BY_DESIGN]

    def test_a_run_that_built_an_image_tag_states_once_that_the_tags_are_kept_by_design(self) -> None:
        for end in (0, 1, -15):
            with self.subTest(build_exit_code=end):
                ran = self.run_it(self.building(end))
                [line] = self.lines(ran)
                self.assertEqual(("teardown", True), (line["step"], line["passed"]))
                self.assertIn(
                    run_registry.REGISTRY_FILE, run_minimal.IMAGE_TAGS_KEPT_BY_DESIGN_EXPECTED, "the line points to the registry file that lists the tags"
                )
                self.assertIn("kept by design", run_minimal.IMAGE_TAGS_KEPT_BY_DESIGN)

    def test_the_cleanup_is_clean_while_the_tags_stay(self) -> None:
        for end in (0, 1, -15):
            with self.subTest(build_exit_code=end):
                ran = self.run_it(self.building(end))
                self.assertEqual(("pass", run_minimal.CLEAN, 0), (ran.saved["outcome"], ran.saved["cleanup"], ran.code), ran.saved["observations"])

    def test_no_tag_name_is_in_the_record_the_log_or_the_console(self) -> None:
        ran = self.run_it(self.building(0))
        self.assertNotIn(self.TAG, ran.texts(), "a record, a log or a console line names a tag")
        self.assertIn(self.TAG, (ran.folder / run_registry.REGISTRY_FILE).read_text(), "the kept registry file does not list the tag")

    def test_a_run_that_built_no_image_tag_states_nothing_of_tags(self) -> None:
        ran = self.run_it(held)
        self.assertEqual([], self.lines(ran))

    def test_the_line_is_a_fixed_literal_of_the_source_and_no_f_string_of_it(self) -> None:
        tree = ast.parse(Path(run_minimal.__file__).read_text())
        found = {
            target.id: node.value
            for node in ast.walk(tree)
            if isinstance(node, ast.Assign)
            for target in node.targets
            if isinstance(target, ast.Name) and target.id in {"IMAGE_TAGS_KEPT_BY_DESIGN", "IMAGE_TAGS_KEPT_BY_DESIGN_EXPECTED"}
        }
        self.assertEqual({"IMAGE_TAGS_KEPT_BY_DESIGN", "IMAGE_TAGS_KEPT_BY_DESIGN_EXPECTED"}, set(found))
        for name, value in found.items():
            self.assertIsInstance(value, ast.Constant, f"{name} is not a plain string literal")
            self.assertFalse(any(isinstance(inner, ast.JoinedStr) for inner in ast.walk(value)), f"{name} is an f-string")


class RegistryReadBack(MinimalCase):
    """A run saves a pass only when its registry loads back whole: the file that a later teardown reads holds what the run holds."""

    def test_a_run_whose_registry_does_not_load_back_whole_is_blocked_and_never_passes(self) -> None:
        def damaged(run: run_minimal.MinimalRun) -> None:
            held(run)
            # A part of a line, as a write that stopped leaves it.
            with Path(str(run.folder), run_registry.REGISTRY_FILE).open("a") as registry:
                registry.write('{"event": "creat')

        def lacking(run: run_minimal.MinimalRun) -> None:
            held(run)
            run.registry.add("folder", str(self.runs / f"scratch_{run.token}"))
            path = Path(str(run.folder), run_registry.REGISTRY_FILE)
            # The file lost a whole line that the run holds.
            path.write_text("".join(path.read_text().splitlines(keepends=True)[:-1]))

        for steps in (damaged, lacking):
            with self.subTest(steps.__name__):
                ran = self.run_it(steps)
                self.assertEqual((1, "blocked: a required step could not run"), (ran.code, ran.saved["outcome"]), ran.saved["observations"])

    def test_a_registry_that_cannot_be_started_blocks_the_run_in_its_one_folder_and_runs_no_step(self) -> None:
        def stop_first() -> None:
            os.kill(os.getpid(), signal.SIGTERM)

        cases: dict[str, tuple[dict[str, Any], str]] = {
            "before the steps": ({}, "blocked: a required step could not run"),
            "after a stop that came before the run started": ({"preflight": stop_first}, "blocked: interrupted"),
        }
        for label, (options, outcome) in cases.items():
            with self.subTest(label):
                self.setUp()
                steps: list[run_minimal.MinimalRun] = []
                with one_short_write(lambda line: b'"event": "run"' in line) as cut:
                    ran = self.run_it(steps.append, **options)
                self.assertEqual(1, len(cut))
                self.assertEqual(1, len(list(self.runs.iterdir())), "the run made a second folder")
                self.assertEqual((1, outcome, []), (ran.code, ran.saved["outcome"], steps), ran.saved["observations"])
                self.assertIn(run_minimal.REGISTRY_NOT_WHOLE, [item["case"] for item in ran.saved["observations"]])


class Evidence(MinimalCase):
    def test_a_passing_run_saves_fixed_text_flags_exit_codes_and_seconds_only(self) -> None:
        ran = self.run_it(held)
        self.assertEqual(0, ran.code, ran.console)
        observations = {item["case"]: item for item in ran.saved["observations"]}
        self.assertEqual({"flags": {"rows equal": True}, "exit codes": {"exit": 0}, "seconds": {"seconds": 1.5}}, observations["the case"]["values"])
        self.assertEqual("pass", ran.saved["outcome"])
        self.assertEqual([], ran.saved["commands"])
        self.assertEqual(run_minimal.CLEAN, ran.saved["cleanup"])
        self.assertEqual(1, ran.console.count("pass: record in "), ran.console)

    def test_a_value_that_is_not_true_or_false_an_exit_code_or_a_duration_is_refused(self) -> None:
        record = new_record()
        for options in (
            {"flags": {"count": 7}},
            {"flags": {"name": REPLIED}},
            {"exits": {"exit": "0"}},
            {"exits": {"exit": True}},
            {"exits": {"exit": 6090}},
            {"seconds": {"seconds": -1.0}},
            {"seconds": {"seconds": float("nan")}},
        ):
            with self.subTest(options=options), self.assertRaises(ValueError):
                record.check("the case", "control", "it holds", True, **options)
        with self.assertRaises(ValueError):
            record.check("the case", "control", "it holds", 1)  # type: ignore[arg-type]

    def test_a_text_that_the_source_does_not_write_withholds_the_whole_record(self) -> None:
        places: dict[str, Callable[[run_minimal.MinimalRecord], object]] = {
            "case": lambda record: record.check(REPLIED, "control", "it holds", True),
            "expected": lambda record: record.check("the case", "control", f"{REPLIED} holds", True),
            "flag name": lambda record: record.check("the case", "control", "it holds", True, flags={REPLIED: True}),
            "exit name": lambda record: record.check("the case", "control", "it holds", True, exits={REPLIED: 0}),
            "limit": lambda record: record.limits.append(REPLIED),
            "environment value": lambda record: record.environment.update({"target": REPLIED}),
            "feature": lambda record: setattr(record, "feature", REPLIED),
            "rerun": lambda record: setattr(record, "rerun", REPLIED),
            "revision": lambda record: setattr(record, "revision", REPLIED),
            "a plain observation": lambda record: record.observations.append(run_record.Observation("the case", "control", "it holds", REPLIED, True)),
            "observed edited": lambda record: setattr(record.observations[-1], "observed", REPLIED),
        }
        for place, put in places.items():
            with self.subTest(place=place):

                def steps(run: run_minimal.MinimalRun, put: Callable[[run_minimal.MinimalRecord], object] = put) -> None:
                    held(run)
                    put(run.record)

                ran = self.run_it(steps)
                self.assertEqual(1, ran.code)
                self.assertNotIn(REPLIED, ran.texts())
                self.assertEqual("fail", ran.saved["outcome"])
                self.assertEqual([run_minimal.FORM_CASE], [item["case"] for item in ran.saved["observations"]])

    def test_the_old_observation_form_keeps_no_observed_text(self) -> None:
        def steps(run: run_minimal.MinimalRun) -> None:
            run.record.expect("the case", "control", "it holds", f"snapshot {REPLIED}", True)

        ran = self.run_it(steps)
        self.assertEqual(0, ran.code, ran.console)
        self.assertNotIn(REPLIED, ran.texts())

    def test_a_minimal_record_keeps_no_command_line(self) -> None:
        def steps(run: run_minimal.MinimalRun) -> None:
            held(run)
            run.record.commands.append(f"docker run {REPLIED}")
            run.record.commands.extend([REPLIED])
            run.log.append(f"== {REPLIED}")

        ran = self.run_it(steps)
        self.assertEqual(0, ran.code, ran.console)
        self.assertNotIn(REPLIED, ran.texts())

    def test_an_error_of_the_steps_is_a_failing_observation_with_no_error_text(self) -> None:
        def steps(run: run_minimal.MinimalRun) -> None:
            raise RuntimeError(f"snapshot {REPLIED}")

        ran = self.run_it(steps)
        self.assertEqual(1, ran.code)
        self.assertNotIn(REPLIED, ran.texts())
        self.assertNotIn("RuntimeError", ran.texts())
        self.assertEqual("fail", ran.saved["outcome"])

    def test_a_blocked_run_gives_a_fixed_reason(self) -> None:
        ran = self.run_it(held, blocked=lambda: True)
        self.assertEqual(f"blocked: {run_minimal.BLOCKED_STEP}", ran.saved["outcome"])
        self.assertEqual(1, ran.code)

    def test_a_development_run_that_was_not_admitted_puts_nothing_out(self) -> None:
        record = run_minimal.MinimalRecord(feature="a proof", slug="catalog_proof", rerun="rerun it", sources=SOURCES)
        ran = self.run_it(held, record=record)
        self.assertEqual(1, ran.code)
        self.assertNotIn("the case", ran.texts().replace("the case with", ""))
        self.assertEqual([run_minimal.FORM_CASE], [item["case"] for item in ran.saved["observations"]])

    def test_a_run_with_no_output_class_runs_no_step_and_puts_nothing_out(self) -> None:
        done: list[str] = []
        record = run_minimal.MinimalRecord(feature="a proof", slug="a_runner_with_no_class", rerun="rerun it", sources=SOURCES)
        ran = self.run_it(lambda run: noted(done, "steps"), record=record)
        self.assertEqual([], done)
        self.assertEqual(1, ran.code)
        self.assertEqual([run_minimal.FORM_CASE], [item["case"] for item in ran.saved["observations"]])

    def test_a_sealed_run_saves_the_minimal_form(self) -> None:
        record = run_minimal.MinimalRecord(feature="a proof", slug="silver_patient_split", rerun="rerun it", sources=SOURCES)
        ran = self.run_it(held, record=record)
        self.assertEqual(0, ran.code, ran.console)
        self.assertEqual("pass", ran.saved["outcome"])

    def test_each_registered_resource_is_removed_in_the_journal_and_the_read_back_answers(self) -> None:
        engine_words: list[list[str]] = []

        def docker(words: list[str]) -> tuple[int, str]:
            engine_words.append(words)
            return (1, "") if words[1] == "inspect" else (0, "")

        def steps(run: run_minimal.MinimalRun) -> None:
            held(run)
            for entry in run_registry.register_compose(run.registry, f"p6-split-{run.token}", ("postgres",), ("postgres_data",)):
                run.registry.created(entry)

        def teardown(run: run_minimal.MinimalRun, done: run_minimal.Teardown) -> None:
            run_minimal.remove_registered(done, run_registry.Cleaner(run.registry, docker), ("container", "volume", "network"))

        ran = self.run_it(steps, teardown)
        self.assertEqual(0, ran.code, ran.console)
        journal = [step for step, _, _ in ran.run.journal.read()]
        self.assertEqual([*(run_minimal.REMOVAL_STEPS[kind] for kind in ("container", "volume", "network")), run_minimal.READ_BACK], journal)
        self.assertEqual(
            [f"teardown: {run_minimal.REMOVAL_STEPS['container']}: True\n"],
            [line for line in (ran.folder / "log.txt").read_text().splitlines(True) if "container" in line],
        )


class Finalizing(MinimalCase):
    def test_a_signal_during_a_teardown_step_blocks_the_verdict_and_cuts_no_step(self) -> None:
        for number in (signal.SIGINT, signal.SIGTERM):
            with self.subTest(number=number):
                done: list[str] = []

                def teardown(run: run_minimal.MinimalRun, steps: run_minimal.Teardown, number: int = number, done: list[str] = done) -> None:
                    def restore() -> bool:
                        os.kill(os.getpid(), number)
                        done.append("restore")
                        return True

                    steps.check("restore", restore)
                    steps.remove("remove the containers", lambda: noted(done, "remove"))

                ran = self.run_it(held, teardown)
                self.assertEqual(["restore", "remove"], done)
                self.assertEqual("blocked: interrupted", ran.saved["outcome"])
                self.assertEqual(1, ran.code)
                self.assertEqual(1, ran.console.count(": record in "), ran.console)
                self.assertNotIn("pass: record in ", ran.console)

    def test_a_signal_during_the_read_back_blocks_the_verdict(self) -> None:
        def read_back() -> bool:
            os.kill(os.getpid(), signal.SIGTERM)
            return True

        ran = self.run_it(held, read_back=read_back)
        self.assertEqual("blocked: interrupted", ran.saved["outcome"])
        self.assertNotIn("pass: record in ", ran.console)

    def test_a_signal_that_reaches_another_thread_during_the_teardown_blocks_the_verdict(self) -> None:
        def teardown(run: run_minimal.MinimalRun, steps: run_minimal.Teardown) -> None:
            def restore() -> bool:
                worker = threading.Thread(target=lambda: os.kill(os.getpid(), signal.SIGINT))
                worker.start()
                worker.join(timeout=10)
                return True

            steps.check("restore", restore)

        ran = self.run_it(held, teardown)
        self.assertEqual("blocked: interrupted", ran.saved["outcome"])

    def test_the_stop_signals_are_blocked_from_the_first_teardown_step_to_the_save(self) -> None:
        masks: list[set[int]] = []

        def look() -> bool:
            masks.append(set(signal.pthread_sigmask(signal.SIG_BLOCK, [])))
            return True

        ran = self.run_it(held, lambda run, steps: steps.check("restore", look), read_back=look)
        self.assertEqual(0, ran.code, ran.console)
        self.assertEqual(2, len(masks))
        for mask in masks:
            self.assertLessEqual({signal.SIGINT, signal.SIGTERM, signal.SIGHUP}, mask)

    def test_a_teardown_reads_the_run_as_passing_only_when_every_observation_holds_and_no_stop_arrived_or_waits(self) -> None:
        def asked(seen: list[bool], run: run_minimal.MinimalRun, steps: run_minimal.Teardown, number: int | None = None) -> None:
            def restore() -> bool:
                if number is not None:
                    os.kill(os.getpid(), number)
                seen.append(run_minimal.passing_so_far(run))
                return True

            steps.check("restore", restore)

        def failed(run: run_minimal.MinimalRun) -> None:
            run.record.check("the case", "control", "it holds", False)

        cases = {
            "all held": (held, None, True),
            "one failed": (failed, None, False),
            "nothing observed": (lambda _run: None, None, False),
            "a stop waits": (held, signal.SIGTERM, False),
        }
        for case, (steps_of_run, number, expected) in cases.items():
            with self.subTest(case=case):
                seen: list[bool] = []
                self.run_it(steps_of_run, functools.partial(asked, seen, number=number))
                self.assertEqual([expected], seen)

    def test_a_waiting_stop_that_another_thread_takes_between_the_two_reads_is_not_passing(self) -> None:
        """Another thread of the process can take a stop that the main thread holds back: then it no longer waits, and it has arrived."""
        arrived, seen = [], []

        def taken() -> set[signal.Signals]:
            arrived.append(True)
            return set()

        def asked(run: run_minimal.MinimalRun, _steps: run_minimal.Teardown) -> None:
            with mock.patch.object(signal, "sigpending", taken), mock.patch.object(run_save, "stop_arrived", lambda: bool(arrived)):
                seen.append(run_minimal.passing_so_far(run))

        self.run_it(held, asked)
        self.assertEqual([False], seen)

    def test_a_stop_that_cut_the_steps_short_is_not_passing(self) -> None:
        seen: list[bool] = []

        def stopped(run: run_minimal.MinimalRun) -> None:
            held(run)
            os.kill(os.getpid(), signal.SIGINT)
            for _ in range(100000):
                pass

        self.run_it(stopped, lambda run, _steps: seen.append(run_minimal.passing_so_far(run)))
        self.assertEqual([False], seen)

    def test_a_stop_in_the_steps_blocks_the_run_and_the_teardown_runs_once(self) -> None:
        done: list[str] = []

        def steps(run: run_minimal.MinimalRun) -> None:
            held(run)
            os.kill(os.getpid(), signal.SIGTERM)
            held(run)

        ran = self.run_it(steps, lambda run, teardown: teardown.check("restore", lambda: noted(done, "restore")))
        self.assertEqual(["restore"], done)
        self.assertEqual("blocked: interrupted", ran.saved["outcome"])
        self.assertEqual(1, ran.code)

    def test_a_command_of_the_teardown_is_admitted_after_a_stop(self) -> None:
        def steps(run: run_minimal.MinimalRun) -> None:
            os.kill(os.getpid(), signal.SIGTERM)

        ran = self.run_it(steps, lambda run, teardown: teardown.check("restore", lambda: run_command("true", [], timeout=30).returncode == 0))
        restore = [item for item in ran.saved["observations"] if item["case"] == "restore"]
        self.assertEqual([True], [item["passed"] for item in restore], ran.console)

    def test_a_run_that_observed_nothing_never_passes_on_its_teardown_checks(self) -> None:
        ran = self.run_it(lambda run: None, lambda run, steps: steps.check("restore", lambda: True))
        self.assertEqual(1, ran.code, ran.console)
        self.assertEqual("fail", ran.saved["outcome"])

    def test_the_cleanup_answer_is_the_read_back_and_never_the_removal_exit_codes(self) -> None:
        for removal, read, cleanup, outcome in ((False, True, run_minimal.CLEAN, "pass"), (True, False, run_minimal.LEFT, "fail")):
            with self.subTest(removal=removal, read=read):

                def teardown(run: run_minimal.MinimalRun, steps: run_minimal.Teardown, removal: bool = removal) -> None:
                    steps.remove("remove the containers", functools.partial(bool, removal))

                ran = self.run_it(held, teardown, read_back=functools.partial(bool, read))
                self.assertEqual(cleanup, ran.saved["cleanup"])
                self.assertEqual(outcome, ran.saved["outcome"])

    def test_a_read_back_that_raises_is_no_clean_answer(self) -> None:
        def read_back() -> bool:
            raise OSError(REPLIED)

        ran = self.run_it(held, read_back=read_back)
        self.assertEqual(run_minimal.LEFT, ran.saved["cleanup"])
        self.assertNotIn(REPLIED, ran.texts())

    def test_a_teardown_step_that_raises_fails_and_the_next_one_runs(self) -> None:
        done: list[str] = []

        def teardown(run: run_minimal.MinimalRun, steps: run_minimal.Teardown) -> None:
            steps.check("restore", lambda: 1 / 0)
            steps.remove("remove the containers", lambda: noted(done, "removed"))

        ran = self.run_it(held, teardown)
        self.assertEqual(["removed"], done)
        self.assertEqual("fail", ran.saved["outcome"])
        self.assertNotIn("ZeroDivisionError", ran.texts())

    def test_a_teardown_that_raises_between_steps_still_saves_a_failing_record(self) -> None:
        def teardown(run: run_minimal.MinimalRun, steps: run_minimal.Teardown) -> None:
            raise KeyError(REPLIED)

        ran = self.run_it(held, teardown)
        self.assertEqual("fail", ran.saved["outcome"])
        self.assertNotIn(REPLIED, ran.texts())

    def test_each_teardown_step_is_in_the_journal_before_the_next_one_runs(self) -> None:
        seen: list[list[tuple[str, bool, bool]]] = []

        def look(run: run_minimal.MinimalRun) -> bool:
            seen.append(run.journal.read())
            return True

        def teardown(run: run_minimal.MinimalRun, steps: run_minimal.Teardown) -> None:
            steps.check("restore", lambda: True)
            steps.remove("remove the containers", lambda: look(run))

        self.run_it(held, teardown)
        self.assertEqual([[("restore", True, True)]], seen)

    def test_an_abrupt_exit_leaves_the_journal_of_the_steps_done_and_no_record(self) -> None:
        program = textwrap.dedent(
            """
            import os, sys
            from pathlib import Path
            from tests.fast import run_data, run_minimal
            record = run_minimal.MinimalRecord(feature="a proof", slug="catalog_proof", rerun="rerun it", sources=())
            run_data.admit_no_case_tables(record)
            run = run_minimal.MinimalRun(record, Path(sys.argv[1]), teardown_steps=("restore", "remove the containers"))
            def teardown(steps):
                steps.check("restore", lambda: True)
                steps.remove("remove the containers", lambda: os._exit(7))
            run_minimal.minimal_run(run, lambda: None, teardown, lambda: True)
            """
        )
        ran = run_command(sys.executable, ["-c", program, str(self.runs)], cwd=ROOT, timeout=120)
        self.assertEqual(7, ran.returncode, ran.stderr)
        (folder,) = self.runs.iterdir()
        self.assertFalse((folder / "record.json").exists())
        lines = [json.loads(line) for line in (folder / run_registry.JOURNAL_FILE).read_text().splitlines()]
        self.assertEqual([("restore", True)], [(line["step"], line["ok"]) for line in lines])

    def test_a_preflight_refusal_makes_no_run_folder(self) -> None:
        ran = self.run_it(held, preflight=lambda: 2)
        self.assertEqual(2, ran.code)
        self.assertEqual([], list(self.runs.iterdir()))


class SettledTeardown(MinimalCase):
    """The shared teardown step and the read-back face what the run launched: a failed proof leaves only its own entry, every launch of the run ends before
    the teardown, and nothing starts or is marked while the read-back runs."""

    def setUp(self) -> None:
        super().setUp()
        self.engine = Engine()
        self.runs_made: list[run_minimal.MinimalRun] = []
        self.release = threading.Event()
        self.addCleanup(self.release.set)
        self.workers: list[threading.Thread] = []

    def cleaner(self) -> run_registry.Cleaner:
        (run,) = self.runs_made
        return run_registry.Cleaner(run.registry, self.engine)

    def teardown(self, run: run_minimal.MinimalRun, done: run_minimal.Teardown) -> None:
        run_minimal.remove_registered(done, self.cleaner(), ("container",))

    def in_another_thread(self, action: Callable[[], object]) -> threading.Event:
        """Run ``action`` in another thread, which ``joined`` and the end of the case join; the event says that it began."""
        began = threading.Event()

        def body() -> None:
            began.set()
            action()

        worker = threading.Thread(target=body)
        worker.start()
        self.workers.append(worker)
        self.addCleanup(worker.join, 10)
        self.addCleanup(self.release.set)
        return began

    def joined(self) -> None:
        for worker in self.workers:
            worker.join(10)

    def test_a_proof_that_fails_leaves_only_its_entry_and_the_proved_ones_are_still_removed(self) -> None:
        names: dict[str, str] = {}

        def steps(run: run_minimal.MinimalRun) -> None:
            self.runs_made.append(run)
            held(run)
            proved, pending = (run.registry.add("container", f"p6-{word}-{run.token}") for word in ("proved", "pending"))
            for entry in (proved, pending):
                self.engine.add(entry.kind, entry.name, entry.label, running=True)
            run.registry.created(proved)
            run.registry.sending(pending)
            names.update(proved=proved.name, pending=pending.name)

        original = run_registry.Registry._record_created

        def created(registry: run_registry.Registry, entry: run_registry.Entry, version: str | None = None, *, identity: str | None = None) -> None:
            if entry.name == names.get("pending"):
                raise ValueError("synthetic proof that fails")
            original(registry, entry, version, identity=identity)

        with mock.patch.object(run_registry.Registry, "_record_created", created):
            ran = self.run_it(steps, self.teardown, read_back=lambda: self.cleaner().read_back())
        self.assertEqual([names["proved"]], self.engine.removed(), "a failed proof of one entry stopped the removal of an entry that the run proved")
        self.assertIn(("container", names["pending"]), self.engine.held)
        self.assertEqual(run_minimal.LEFT, ran.saved["cleanup"])

    def test_the_teardown_waits_for_a_launch_of_another_thread_and_removes_what_it_made(self) -> None:
        def steps(run: run_minimal.MinimalRun) -> None:
            self.runs_made.append(run)
            held(run)
            entry = run.registry.add("container", f"p6-late-{run.token}")

            def late() -> None:
                with admitted_launch.marked_at_launch(lambda: run.registry.sending(entry)):
                    time.sleep(0.3)
                    run_command("/usr/bin/true", [], timeout=10)
                    self.engine.add(entry.kind, entry.name, entry.label, running=True)

            self.assertTrue(self.in_another_thread(late).wait(10))

        ran = self.run_it(steps, self.teardown, read_back=lambda: self.cleaner().read_back())
        self.joined()
        self.assertEqual(({}, run_minimal.CLEAN), (self.engine.held, ran.saved["cleanup"]), "the teardown ran before a launch of the run ended")

    def test_a_launch_that_does_not_end_by_the_deadline_leaves_no_read_back_and_starts_nothing_after_it(self) -> None:
        made = self.runs / "made"
        read: list[str] = []

        def steps(run: run_minimal.MinimalRun) -> None:
            self.runs_made.append(run)
            held(run)
            entry = run.registry.add("container", f"p6-stuck-{run.token}")

            def stuck() -> None:
                with admitted_launch.marked_at_launch(lambda: run.registry.sending(entry)), contextlib.suppress(run_registry.RegistrySealed):
                    self.release.wait(10)
                    run_command("/usr/bin/touch", [str(made)], timeout=10)

            self.assertTrue(self.in_another_thread(stuck).wait(10))

        with mock.patch.object(run_minimal, "SETTLE_SECONDS", 0.2):
            ran = self.run_it(steps, self.teardown, read_back=lambda: noted(read, "read"))
        self.release.set()
        self.joined()
        self.assertEqual(([], run_minimal.LEFT, False), (read, ran.saved["cleanup"], made.exists()))

    def test_the_read_back_adds_and_marks_nothing_and_starts_no_marked_command(self) -> None:
        made = self.runs / "made"

        def steps(run: run_minimal.MinimalRun) -> None:
            self.runs_made.append(run)
            held(run)
            run.registry.add("container", f"p6-read-{run.token}")

        def adds() -> bool:
            (run,) = self.runs_made
            run.registry.add("container", f"p6-probe-{run.token}")
            return True

        def marks() -> bool:
            (run,) = self.runs_made
            (entry,) = run.registry.entries()
            admitted_launch.dispatched(lambda: run.registry.sending(entry), lambda: run_command("/usr/bin/touch", [str(made)], timeout=10))
            return True

        for name, read_back in (("an entry", adds), ("a mark", marks)):
            with self.subTest(read_back=name):
                self.runs_made.clear()
                ran = self.run_it(steps, read_back=read_back)
                (run,) = self.runs_made
                self.assertEqual((run_minimal.LEFT, 1, False), (ran.saved["cleanup"], len(run.registry.entries()), made.exists()))


class SourceCheck(unittest.TestCase):
    def found(self, source: str) -> list[str]:
        return [rule for rule, _ in run_minimal.source_problems(textwrap.dedent(source))]

    def test_fixed_forms_pass(self) -> None:
        self.assertEqual(
            [],
            self.found(
                """
                CASE = "the case"
                record = MinimalRecord(feature="a proof", slug="x", rerun="r", sources=())
                record.limits = ["a limit"]
                record.check(CASE, "control", "it holds", rows == wanted, flags={"rows equal": rows == wanted}, exits={"exit": code},
                             seconds={"seconds": seconds})
                check(record, "the case", "control", "it holds", True, exits={"exit": done.returncode})
                sys.stderr.write("a fixed line\\n")
                """
            ),
        )

    def test_each_form_that_could_carry_a_value_is_refused(self) -> None:
        cases = {
            "old_observation": 'record.expect("a", "b", "c", "d", True)',
            "text_not_fixed": 'record.check(f"{name}", "control", "it holds", True)',
            "text_not_fixed ": 'record.check("a", "control", "it holds " + str(count), True)',
            "text_not_fixed  ": 'check(record, "a", "control", reply["text"], True)',
            "flag_names_not_fixed": 'record.check("a", "b", "c", True, flags={name: True})',
            "flag_names_not_fixed ": 'record.check("a", "b", "c", True, flags=dict(found))',
            "exit_not_exit_code": 'record.check("a", "b", "c", True, exits={"count": count})',
            "seconds_not_duration": 'record.check("a", "b", "c", True, seconds={"seconds": rows})',
            "console_not_fixed": 'sys.stdout.write(f"{reply}\\n")',
            "console_not_fixed ": "print(reply)",
            "record_text_not_fixed": 'record.environment = {"target": f"{host}"}',
            "record_text_not_fixed ": 'record.limits.append(f"stalled {count}")',
            "old_record": 'record = Record(feature="a", slug="x", rerun="r")',
            "old_save": 'save_run(record, log, {}, runs=ROOT / "runs")',
            "old_save ": "controlled_run(record, steps, save)",
        }
        for rule, source in cases.items():
            with self.subTest(source=source):
                self.assertIn(rule.strip(), self.found(source))


class Admission(unittest.TestCase):
    def test_the_old_record_is_not_a_minimal_one(self) -> None:
        self.assertNotIsInstance(Record(feature="a", slug="catalog_proof", rerun="r"), run_minimal.MinimalRecord)


class LeftForTheOwner(unittest.TestCase):
    """The one text of a minimal record that its source does not write is the name of a folder that a registry of the run holds and that is still there: the
    run builds it from the registry's entries, a runner cannot write it, and a withheld record keeps only the names that pass a check again."""

    LISTED = ("/runs/work_0a1b2c3d",)

    def report(self, names: tuple[str, ...] = LISTED, dropped: int = 0) -> run_minimal.LeftReport:
        return run_minimal.LeftReport(names, dropped)

    def test_a_record_holds_only_the_names_of_the_report_that_the_run_made(self) -> None:
        cases: tuple[tuple[tuple[Any, ...], bool], ...] = (
            (self.LISTED, False),
            ((), True),
            (("/runs/work_0a1b2c3d", "/runs/work_1a2b3c4d"), True),
            (("work_0a1b2c3d",), True),
            ((7,), True),
        )
        for names, problem in cases:
            with self.subTest(names=names):
                record = new_record()
                record.left_for_owner = names
                self.assertEqual(problem, run_minimal.form_problem(record, self.report()))

    def test_a_record_with_a_name_and_no_report_is_not_in_the_form(self) -> None:
        record = new_record()
        record.left_for_owner = self.LISTED
        self.assertTrue(run_minimal.form_problem(record))

    def test_a_record_with_a_count_that_the_report_does_not_hold_is_not_in_the_form(self) -> None:
        for count, problem in ((0, False), (3, True), (-1, True), (True, True), ("1", True), (2.0, True)):
            with self.subTest(count=count):
                record = new_record()
                record.left_dropped = count  # type: ignore[assignment]
                self.assertEqual(problem, run_minimal.form_problem(record))
        record = new_record()
        record.left_dropped = 3
        self.assertFalse(run_minimal.form_problem(record, self.report((), 3)))

    def test_a_withheld_record_holds_the_names_and_the_count_of_the_report_it_is_given(self) -> None:
        record = new_record()
        record.left_for_owner = ("/forged/work_0a1b2c3d", "not a folder")
        record.left_dropped = 9
        report = self.report(self.LISTED, 2)
        run_minimal.withhold(record, report)
        self.assertEqual((self.LISTED, 2, False), (record.left_for_owner, record.left_dropped, run_minimal.form_problem(record, report)))

    def test_a_runner_source_that_writes_the_report_is_refused(self) -> None:
        for source in (
            'record.left_for_owner.append(f"/{held_out_value}")',
            "record.left_for_owner.extend([str(held_out_value)])",
            'record.left_for_owner = ["/%s" % held_out_value]',
            "record.left_for_owner += [format(held_out_value)]",
            "record.left_dropped = len(rows)",
        ):
            with self.subTest(source=source):
                self.assertEqual(["leftover_written"], [rule for rule, _ in run_minimal.source_problems(source)])


if __name__ == "__main__":
    unittest.main()

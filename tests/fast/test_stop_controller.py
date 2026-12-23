"""One stop controller (``tests.fast.run_save``) owns, for every end-to-end run, which commands may start, the one end of a run, the cleanups that a run
registered and the wait for an image build.

Each case that sends a real signal runs in a process of its own, so a signal that is not handled ends that process and never the test run. The commands are
small shell commands, or a stand-in named ``docker``, through the project's launcher. No Docker runs.

Failure modes covered here:

- A stop that came while the launcher looked its program up was only noted, and the command started after it.
- A stop that came while the program was being started left the new program running.
- A stop that came before a cleanup held the signals let a command of another thread start while the cleanup ran.
- A stop could not end the wait for an image build, which the runner gives up to 3,000 seconds.
- A reason for a blocked run that the runner gave hid that a stop had interrupted the run.
- A stop between the steps of a run and its end skipped the end, or a second call ended the run twice.
- A stop that came before a cleanup's scope closed left what the run made.
- A stop while the verdict was printed let a pass line out and then settled the record as blocked, so the console held two verdicts.
- A stop during a check that a runner made before its controlled run ended the process with no record.
"""

from __future__ import annotations

import json
import unittest
from pathlib import Path
from typing import Any

from tests.fast.stop_support import Children

# Around the target of a thread of a child: an error of the thread ends neither the child nor the case by itself, so it is kept in a file that the case
# refuses. The run replaces ``threading.excepthook``, so the thread keeps its own error.
KEPT = """
def kept(target):
    def run():
        try:
            target()
        except BaseException as error:
            with (root / "thread_errors").open("a") as errors:
                errors.write(f"{type(error).__name__}: {error}\\n")

    return run
"""

LOOKUP_BODY = """
real = process.shutil.which


def looked_up(*args, **kwargs):
    os.kill(os.getpid(), signal.SIGTERM)
    return real(*args, **kwargs)


def run():
    with mock.patch.object(process.shutil, "which", looked_up):
        try:
            run_command("sh", ["-c", f": > {root}/ran"], timeout=30)
        except BaseException:
            (root / "refused").write_text("yes")
    return run_save.save_run(control(), [], {}, runs=root / "runs")


sys.exit(run_save.sealed_exit(run))
"""

STARTING_BODY = """
real = subprocess_popen._execute_child


def starting(self, *args, **kwargs):
    os.kill(os.getpid(), signal.SIGTERM)
    return real(self, *args, **kwargs)


def run():
    with mock.patch.object(subprocess_popen, "_execute_child", starting):
        try:
            run_command("/bin/sh", ["-c", f"sleep 3; : > {root}/ran"], timeout=30)
        except BaseException:
            (root / "refused").write_text("yes")
    time.sleep(5)
    return run_save.save_run(control(), [], {}, runs=root / "runs")


sys.exit(run_save.sealed_exit(run))
"""

OTHER_THREAD_BODY = (
    KEPT
    + """
def other():
    try:
        run_command("/bin/sh", ["-c", f": > {root}/other"], timeout=30)
    except run_save.Stopped:
        (root / "other_refused").write_text("yes")


def run():
    record = control()
    try:
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(1)
    except KeyboardInterrupt:
        pass
    with run_save.finalization():
        worker = threading.Thread(target=kept(other))
        worker.start()
        worker.join(30)
        run_command("/bin/sh", ["-c", f": > {root}/cleanup"], timeout=30)
    return run_save.save_run(record, [], {}, runs=root / "runs")


sys.exit(run_save.sealed_exit(run))
"""
)

# What the wait cases note in their own process: each wait that the launcher makes (when it began, the limit it was given) and each stop as it is taken.
# ``entered`` is set only when the launcher is in a wait that only a program's output or end can finish, so a stop that waits for it is sent into that wait.
WAITS = """
import selectors

waits, stops, sent, kills = [], [], [], []
entered = threading.Event()
selector_class = process.subprocess._PopenSelector
real_select, real_communicate, real_wait = selector_class.select, subprocess_popen.communicate, subprocess_popen.wait
real_arrive = run_save.StopController.arrive


def waiting():
    entered.set()
    (root / "entered").touch()


def select(selector, timeout=None):
    if all(key.events == selectors.EVENT_READ for key in selector.get_map().values()):
        waiting()
    return real_select(selector, timeout)


def communicate(self, input=None, timeout=None):
    waits.append([time.monotonic(), timeout])
    return real_communicate(self, input, timeout)


def wait(self, timeout=None):
    # A command with no pipe is waited for here; one with a pipe is waited for in the selector.
    if self.stdout is None:
        waits.append([time.monotonic(), timeout])
        waiting()
    return real_wait(self, timeout)


def arrive(controller, number):
    stops.append(time.monotonic())
    return real_arrive(controller, number)


selector_class.select, subprocess_popen.communicate, subprocess_popen.wait = select, communicate, wait
run_save.StopController.arrive = arrive
# The shell lines that send the stop only after the launcher is in its wait for them.
STOP_WHEN_WAITING = f"while [ ! -e {root}/entered ]; do sleep 0.05; done; kill -TERM {os.getpid()}"


def note(ended):
    found = {"waits": waits, "stops": stops, "sent": sent, "kills": kills, "ended": ended}
    (root / "times").write_text(json.dumps(found))
"""

BUILD_BODY = (
    WAITS
    + """
launch = sys.argv[2]
(root / "bin").mkdir()
stand_in = root / "bin" / "docker"
stand_in.write_text(f"#!/bin/sh\\n{STOP_WHEN_WAITING}\\nexec sleep 40\\n")
stand_in.chmod(0o755)
os.environ["PATH"] = f"{root / 'bin'}:{os.environ['PATH']}"


def run():
    record = control()
    try:
        if launch == "discarding":
            run_discarding_output("docker", ["build", "--tag", "x", "."], timeout=90)
        else:
            run_command("docker", ["build", "--tag", "x", "."], timeout=90)
        run_command("/bin/sh", ["-c", f": > {root}/after"], timeout=30)
    except KeyboardInterrupt:
        note(time.monotonic())
    return run_save.save_run(record, [], {}, runs=root / "runs")


sys.exit(run_save.sealed_exit(run))
"""
)

CANCELLABLE_BODY = (
    WAITS
    + """
def run():
    record = control()
    try:
        with run_save.cancellable():
            run_command("/bin/sh", ["-c", f"{STOP_WHEN_WAITING}; exec sleep 40"], timeout=90)
    except KeyboardInterrupt:
        note(time.monotonic())
    return run_save.save_run(record, [], {}, runs=root / "runs")


sys.exit(run_save.sealed_exit(run))
"""
)

UNHEARD_BODY = (
    WAITS
    + KEPT
    + """
launch = sys.argv[2]


def stop_unheard():
    if not entered.wait(60):
        raise AssertionError("the launcher entered no wait within 60 seconds")
    # The signal reaches another thread than the main one, so the main thread's wait is not interrupted: the handler runs only when that wait returns.
    sent.append(time.monotonic())
    signal.pthread_kill(threading.get_ident(), signal.SIGTERM)


def run():
    record = control()
    helper = threading.Thread(target=kept(stop_unheard))
    try:
        with run_save.cancellable():
            helper.start()
            if launch == "discarding":
                run_discarding_output("/bin/sh", ["-c", "exec sleep 40"], timeout=90)
            else:
                run_command("/bin/sh", ["-c", "exec sleep 40"], timeout=90, input_text="x")
    except KeyboardInterrupt:
        note(time.monotonic())
    helper.join(10)
    if helper.is_alive():
        (root / "thread_errors").write_text("the thread that sends the stop did not end")
    return run_save.save_run(record, [], {}, runs=root / "runs")


sys.exit(run_save.sealed_exit(run))
"""
)

DEADLINE_BODY = (
    WAITS
    + """
def run():
    record = control()
    try:
        with run_save.cancellable():
            run_command("/bin/sleep", ["40"], timeout=3)
    except process.TimeoutExpired as error:
        note(time.monotonic())
        (root / "deadline").write_text(str(error.timeout))
    return run_save.save_run(record, [], {}, runs=root / "runs")


sys.exit(run_save.sealed_exit(run))
"""
)

REASON_BODY = """
def run():
    record = control()
    try:
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(1)
    except KeyboardInterrupt:
        pass
    with mock.patch.object(run_record, "ROOT", root), mock.patch.object(run_save, "ROOT", root):
        return run_save.save_run(record, [], {}, blocked=lambda: run_data.written("the host was not ready"), runs=root / "runs")


sys.exit(run_save.sealed_exit(run))
"""

REASON_AFTER_BODY = """
def run():
    record = control()
    with run_save.finalization():
        run_save.save_run(record, [], {}, blocked=lambda: run_data.written("the host was not ready"), runs=root / "runs")
        (root / "before").write_text(json.loads(next((root / "runs").rglob("record.json")).read_text())["outcome"])
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(1)
    return 1


signal.signal(signal.SIGTERM, lambda *_: None)
sys.exit(run())
"""

ONCE_BODY = """
record = control()
saves = []


def steps():
    (root / "steps").write_text("ran")


def save():
    saves.append(True)
    return run_save.save_run(record, [], {}, runs=root / "runs")


def run():
    first = run_save.controlled_run(record, steps, save)
    second = run_save.controlled_run(record, steps, save)
    (root / "codes").write_text(f"{first} {second} {len(saves)}")
    return second


sys.exit(run_save.sealed_exit(run, final=True))
"""

SKIPPED_SCOPE_BODY = """
record = control()


def remove(name):
    run_command("/bin/sh", ["-c", f"echo {name} >> {root}/removed"], timeout=30)


def steps():
    first = run_save.cleanup(lambda: remove("first"))
    first.__enter__()
    second = run_save.cleanup(lambda: remove("second"))
    second.__enter__()
    os.kill(os.getpid(), signal.SIGHUP)
    for _ in range(100000):
        pass
    (root / "went_on").write_text("yes")


sys.exit(run_save.sealed_exit(lambda: run_save.controlled_run(record, steps, lambda: run_save.save_run(record, [], {}, runs=root / "runs")), final=True))
"""

BETWEEN_BODY = """
record = control()
real = run_save.finalization
sent = []


def late(*args, **kwargs):
    if not sent:
        sent.append(True)
        os.kill(os.getpid(), signal.SIGTERM)
        for _ in range(100000):
            pass
    return real(*args, **kwargs)


def steps():
    scope = run_save.cleanup(lambda: (root / "cleaned").write_text("yes"))
    scope.__enter__()


def run():
    with mock.patch.object(run_save, "finalization", late):
        return run_save.controlled_run(record, steps, lambda: run_save.save_run(record, [], {}, runs=root / "runs"))


sys.exit(run_save.sealed_exit(run, final=True))
"""

FAILED_STEPS_BODY = """
record = control()
cleaned = []


def steps():
    with run_save.cleanup(lambda: cleaned.append(True)):
        raise KeyError("private value 4711")


def run():
    code = run_save.controlled_run(record, steps, lambda: run_save.save_run(record, [], {}, runs=root / "runs"))
    (root / "cleaned").write_text(str(len(cleaned)))
    return code


sys.exit(run_save.sealed_exit(run, final=True))
"""

EXIT_BODY = """
record = control()


def steps():
    with run_save.cleanup(lambda: (root / "cleaned").write_text("yes")):
        sys.exit(42)


sys.exit(run_save.sealed_exit(lambda: run_save.controlled_run(record, steps, lambda: run_save.save_run(record, [], {}, runs=root / "runs")), final=True))
"""

FAILED_CLEANUP_BODY = """
record = control()


def broken():
    raise OSError("private value 4711")


def steps():
    kept = run_save.cleanup(lambda: (root / "kept").write_text("yes"))
    kept.__enter__()
    scope = run_save.cleanup(broken)
    scope.__enter__()


sys.exit(run_save.sealed_exit(lambda: run_save.controlled_run(record, steps, lambda: run_save.save_run(record, [], {}, runs=root / "runs")), final=True))
"""


ADMITTED_BODY = """
real = run_save.StopController.admit


def admit(self):
    found = real(self)
    os.kill(os.getpid(), signal.SIGTERM)
    time.sleep(0.2)
    return found


def run():
    with mock.patch.object(run_save.StopController, "admit", admit):
        try:
            run_command("/bin/sh", ["-c", f"sleep 3; : > {root}/ran"], timeout=30)
        except BaseException:
            (root / "refused").write_text("yes")
    time.sleep(5)
    return run_save.save_run(control(), [], {}, runs=root / "runs")


sys.exit(run_save.sealed_exit(run))
"""

LATE_BODY = """
where = sys.argv[2]
run_record.ROOT = root
record = control()


def removal():
    if record.outcome != "pass":
        run_command("/bin/sh", ["-c", f": > {root}/removed"], timeout=30)


def save():
    with run_save.finalization() as guard:
        guard.after.append(removal)
        code = run_save.save_run(record, [], {}, runs=root / "runs")
    if where == "in the end of the run":
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(0.5)
    return code


def run():
    code = run_save.controlled_run(record, lambda: None, save)
    if where == "after the end of the run":
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(0.5)
    return code


sys.exit(run_save.sealed_exit(run, final=True))
"""

CLEAN_END_BODY = """
run_record.ROOT = root
record = control()


def save():
    with run_save.finalization() as guard:
        guard.after.append(lambda: (root / "removed").write_text("yes") if record.outcome != "pass" else None)
        return run_save.save_run(record, [], {}, runs=root / "runs")


sys.exit(run_save.sealed_exit(lambda: run_save.controlled_run(record, lambda: None, save), final=True))
"""


UNPRINTED_BODY = """
import io

run_record.ROOT = root
record = control()


class Closed(io.StringIO):
    def write(self, text):
        raise OSError("the console is closed")


def save():
    code = run_save.save_run(record, [], {}, runs=root / "runs")
    (root / "code").write_text(str(code))
    sys.stdout = Closed()
    return code


def run():
    return save() if sys.argv[2] == "a save of its own" else run_save.controlled_run(record, lambda: None, save)


sys.exit(run_save.sealed_exit(run, final=True))
"""

PRINTING_BODY = """
import io

run_record.ROOT = root
record = control()


class Interrupting(io.StringIO):
    def write(self, text):
        if "record in" in text and not (root / "sent").exists():
            (root / "sent").write_text("yes")
            os.kill(os.getpid(), signal.SIGTERM)
            time.sleep(0.2)
        sys.__stdout__.write(text)
        return len(text)

    def flush(self):
        sys.__stdout__.flush()


sys.stdout = Interrupting()
sys.exit(run_save.sealed_exit(lambda: run_save.controlled_run(record, lambda: None, lambda: run_save.save_run(record, [], {}, runs=root / "runs")), final=True))
"""

# The console of ``PRINTING_BODY``, in a process that holds a second thread which blocks no signal: the signal is the process's, so that thread takes it while
# the main thread's mask holds it.
THREADED_PRINTING_BODY = (
    """
import atexit

threading.Thread(target=lambda: time.sleep(60), daemon=True).start()
atexit.register(lambda: (root / "ignored").write_text(str(all(signal.getsignal(number) == signal.SIG_IGN for number in run_save.HELD_SIGNALS))))
"""
    + PRINTING_BODY
)

# The same second thread takes a signal that comes in the last moment before the cutoff: that stop is part of the run.
BEFORE_THE_CUTOFF_BODY = """
run_record.ROOT = root
record = control()
real = run_save.take_pending
threading.Thread(target=lambda: time.sleep(60), daemon=True).start()


def taken(arrived):
    real(arrived)
    if sys._getframe(1).f_code.co_name == "block" and not (root / "sent").exists():
        (root / "sent").write_text("yes")
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(0.2)


run_save.take_pending = taken
sys.exit(run_save.sealed_exit(lambda: run_save.controlled_run(record, lambda: None, lambda: run_save.save_run(record, [], {}, runs=root / "runs")), final=True))
"""

# The second thread takes a signal right after the cutoff, before the process ignores the signals: the handler is still in place and does nothing.
AT_THE_CUTOFF_BODY = """
run_record.ROOT = root
record = control()
real = run_save.end_stop_handling
threading.Thread(target=lambda: time.sleep(60), daemon=True).start()


def ended(*arguments):
    mask = real(*arguments)
    (root / "sent").write_text("yes")
    os.kill(os.getpid(), signal.SIGTERM)
    time.sleep(0.2)
    return mask


run_save.end_stop_handling = ended
sys.exit(run_save.sealed_exit(lambda: run_save.controlled_run(record, lambda: None, lambda: run_save.save_run(record, [], {}, runs=root / "runs")), final=True))
"""

PREFLIGHT_BODY = """
run_record.ROOT = root
record = control()
what = sys.argv[2]


def preflight():
    if what == "a stop":
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(5)
    if what == "an error":
        raise OSError("private value 4711")
    return 2 if what == "a refusal" else None


def save():
    (root / "saved_by_the_runner").write_text("yes")
    return run_save.save_run(record, [], {}, runs=root / "runs")


def run():
    return run_save.controlled_run(record, lambda: (root / "ran").write_text("yes"), save, preflight=preflight)


sys.exit(run_save.sealed_exit(run, final=True))
"""


class LateStops(Children):
    def test_a_stop_while_the_verdict_is_printed_leaves_one_verdict_that_the_record_holds(self) -> None:
        root, done = self.child(PRINTING_BODY)
        self.assertTrue((root / "sent").is_file(), done.stderr[-2000:])
        lines = [line for line in done.stdout.splitlines() if ": record in " in line]
        self.assertEqual(1, len(lines), done.stdout[-2000:] + done.stderr[-2000:])
        self.assertEqual([lines[0].split(": record in ")[0]], self.saved(root), done.stdout[-2000:])
        # The exit and the error output agree with the verdict: a stop that came once it was being printed changes none of them.
        self.assertEqual((["pass"], 0), (self.saved(root), done.returncode), done.stderr[-2000:])
        self.assertNotIn("is not a pass", done.stderr)

    def test_a_stop_that_another_thread_takes_while_the_verdict_is_printed_leaves_one_verdict_that_the_record_holds(self) -> None:
        root, done = self.child(THREADED_PRINTING_BODY)
        self.assertTrue((root / "sent").is_file(), done.stderr[-2000:])
        lines = [line for line in done.stdout.splitlines() if ": record in " in line]
        found = (done.returncode, self.saved(root), [line.split(": record in ")[0] for line in lines], "is not a pass" in done.stderr)
        self.assertEqual((0, ["pass"], ["pass"], False), found, done.stdout[-2000:] + done.stderr[-2000:])
        # The cutoff holds in every thread to the end of the process: no later stop ends it with another exit than its verdict's.
        self.assertEqual("True", (root / "ignored").read_text())

    def test_a_stop_that_another_thread_takes_right_after_the_cutoff_is_not_part_of_the_run(self) -> None:
        root, done = self.child(AT_THE_CUTOFF_BODY)
        self.assertTrue((root / "sent").is_file(), done.stderr[-2000:])
        found = (done.returncode, self.saved(root), done.stdout.count("pass: record in"), "is not a pass" in done.stderr)
        self.assertEqual((0, ["pass"], 1, False), found, done.stdout[-2000:] + done.stderr[-2000:])

    def test_a_stop_that_another_thread_takes_before_the_cutoff_blocks_the_run(self) -> None:
        root, done = self.child(BEFORE_THE_CUTOFF_BODY)
        self.assertTrue((root / "sent").is_file(), done.stderr[-2000:])
        found = (done.returncode, self.saved(root), "pass: record in" in done.stdout, done.stdout.count("blocked: interrupted: record in"))
        self.assertEqual((1, ["blocked: interrupted"], False, 1), found, done.stdout[-2000:] + done.stderr[-2000:])

    def test_a_verdict_that_cannot_be_printed_after_the_last_check_is_not_a_pass(self) -> None:
        for how in ("a controlled run", "a save of its own"):
            with self.subTest(how):
                root, done = self.child(UNPRINTED_BODY, how)
                found = (done.returncode, (root / "code").read_text(), self.saved(root))
                self.assertEqual((1, "0", ["fail"]), found, done.stderr[-2000:])

    def test_a_stop_after_the_save_runs_the_late_cleanup_and_prints_no_pass(self) -> None:
        for where in ("in the end of the run", "after the end of the run"):
            with self.subTest(where):
                root, done = self.child(LATE_BODY, where)
                found = (done.returncode, self.saved(root), (root / "removed").exists(), "pass: record in" in done.stdout)
                self.assertEqual((1, ["blocked: interrupted"], True, False), found, done.stdout[-2000:] + done.stderr[-2000:])
                self.assertEqual(1, done.stdout.count("blocked: interrupted: record in"), done.stdout[-2000:])

    def test_a_run_that_no_stop_reached_prints_its_verdict_once_and_runs_no_late_cleanup(self) -> None:
        root, done = self.child(CLEAN_END_BODY)
        found = (done.returncode, self.saved(root), (root / "removed").exists(), done.stdout.count("pass: record in"))
        self.assertEqual((0, ["pass"], False, 1), found, done.stdout[-2000:] + done.stderr[-2000:])


class Preflights(Children):
    """The one check that a runner makes before its steps runs under the controller (``controlled_run(..., preflight=...)``)."""

    def ended(self, what: str) -> tuple[int, list[str], bool, bool, str]:
        root, done = self.child(PREFLIGHT_BODY, what)
        return done.returncode, self.saved(root), (root / "ran").exists(), (root / "saved_by_the_runner").exists(), done.stdout + done.stderr

    def test_a_refused_preflight_gives_its_code_and_writes_no_record(self) -> None:
        self.assertEqual((2, [], False, False), self.ended("a refusal")[:4])

    def test_a_passed_preflight_goes_on_to_the_steps_and_the_runners_save(self) -> None:
        self.assertEqual((0, ["pass"], True, True), self.ended("a pass")[:4])

    def test_a_stop_during_the_preflight_is_saved_blocked_by_the_controller_alone(self) -> None:
        code, saved, ran, own, output = self.ended("a stop")
        self.assertEqual((1, ["blocked: interrupted"], False, False), (code, saved, ran, own), output[-2000:])

    def test_a_preflight_that_raises_is_a_failed_record_that_names_the_class_only(self) -> None:
        code, saved, ran, own, output = self.ended("an error")
        self.assertEqual((1, ["fail"], False, False), (code, saved, ran, own), output[-2000:])
        self.assertNotIn("4711", output)


def thread_errors(root: Path) -> str:
    """What the threads of a case's child kept: nothing when none of them failed."""
    errors = root / "thread_errors"
    return errors.read_text() if errors.exists() else ""


class Admission(Children):
    def test_a_stop_right_after_the_command_is_admitted_ends_it_at_once(self) -> None:
        root, done = self.child(ADMITTED_BODY)
        found = ((root / "ran").exists(), (root / "refused").exists(), self.saved(root))
        self.assertEqual((False, True, ["blocked: interrupted"]), found, done.stderr[-2000:])

    def test_a_stop_while_the_program_is_looked_up_starts_nothing(self) -> None:
        root, done = self.child(LOOKUP_BODY)
        found = ((root / "ran").exists(), (root / "refused").exists(), self.saved(root))
        self.assertEqual((False, True, ["blocked: interrupted"]), found, done.stderr[-2000:])

    def test_a_stop_while_the_program_is_being_started_ends_it_at_once(self) -> None:
        root, done = self.child(STARTING_BODY)
        found = ((root / "ran").exists(), (root / "refused").exists(), self.saved(root))
        self.assertEqual((False, True, ["blocked: interrupted"]), found, done.stderr[-2000:])

    def test_after_a_stop_only_the_cleanup_s_own_thread_starts_commands(self) -> None:
        root, done = self.child(OTHER_THREAD_BODY)
        self.assertEqual("", thread_errors(root))
        found = {name: (root / name).exists() for name in ("other", "other_refused", "cleanup")}
        self.assertEqual({"other": False, "other_refused": True, "cleanup": True}, found, done.stderr[-2000:])


class BuildWaits(Children):
    """Each command would sleep for 40 seconds and then leave a mark, so the missing mark shows that its wait was ended. Each bound is measured inside the
    child, from the event that starts it (the stop, the missed kill, the wait's start), so the child's own start is no part of it. A slice of a wait that a stop
    ends is at most 1 second, and each bound is below twice its budget."""

    def times(self, root: Path, done: Any) -> Any:
        self.assertTrue((root / "times").exists(), done.stderr[-2000:])
        return json.loads((root / "times").read_text())

    def assert_sliced(self, found: Any) -> None:
        limits = [limit for _, limit in found["waits"]]
        self.assertTrue(limits)
        self.assertLessEqual(max(limits), 1.0, "a slice of the wait is longer than one second")

    def test_a_stop_ends_the_wait_for_an_image_build_at_once(self) -> None:
        for launch in ("captured", "discarding"):
            with self.subTest(launch=launch):
                root, done = self.child(BUILD_BODY, launch)
                outcome = ((root / "after").exists(), self.saved(root))
                self.assertEqual((False, ["blocked: interrupted"]), outcome, done.stderr[-2000:])
                found = self.times(root, done)
                self.assertLess(found["ended"] - found["stops"][0], 1.75)
                if launch == "captured":
                    self.assert_sliced(found)

    def test_a_stop_ends_the_wait_for_a_command_that_the_runner_calls_cancellable(self) -> None:
        root, done = self.child(CANCELLABLE_BODY)
        self.assertEqual(["blocked: interrupted"], self.saved(root), done.stderr[-2000:])
        found = self.times(root, done)
        self.assertLess(found["ended"] - found["stops"][0], 1.75)
        self.assert_sliced(found)

    def test_a_stop_that_does_not_interrupt_the_wait_still_ends_it_within_seconds(self) -> None:
        for launch in ("captured", "discarding"):
            with self.subTest(launch=launch):
                root, done = self.child(UNHEARD_BODY, launch)
                self.assertEqual("", thread_errors(root))
                self.assertEqual(["blocked: interrupted"], self.saved(root), done.stderr[-2000:])
                found = self.times(root, done)
                self.assertLess(found["ended"] - found["sent"][0], 1.75)
                if launch == "captured":
                    self.assert_sliced(found)

    def test_a_command_that_a_stop_may_end_keeps_its_own_deadline(self) -> None:
        root, done = self.child(DEADLINE_BODY)
        self.assertEqual("3", (root / "deadline").read_text(), done.stderr[-2000:])
        found = self.times(root, done)
        # Measured from the first wait, which begins as the deadline is set.
        self.assertGreater(found["ended"] - found["waits"][0][0], 2.5)
        self.assertLess(found["ended"] - found["waits"][0][0], 5.25)
        self.assert_sliced(found)


class OneEnd(Children):
    def test_a_reason_for_a_blocked_run_does_not_hide_an_interruption(self) -> None:
        root, done = self.child(REASON_BODY)
        self.assertEqual(["blocked: interrupted"], self.saved(root), done.stderr[-2000:])
        self.assertNotIn("host was not ready", done.stdout, "no verdict that hides the interruption is printed")

    def test_a_stop_after_a_save_with_another_reason_makes_it_say_interrupted(self) -> None:
        root, done = self.child(REASON_AFTER_BODY)
        self.assertEqual("blocked: the host was not ready", (root / "before").read_text(), done.stderr[-2000:])
        self.assertEqual(["blocked: interrupted"], self.saved(root), done.stderr[-2000:])

    def test_a_run_is_ended_once(self) -> None:
        root, done = self.child(ONCE_BODY)
        self.assertEqual((0, "0 0 1", ["pass"]), (done.returncode, (root / "codes").read_text(), self.saved(root)), done.stderr[-2000:])

    def test_a_cleanup_whose_scope_a_stop_skipped_still_runs_last_first(self) -> None:
        root, done = self.child(SKIPPED_SCOPE_BODY)
        self.assertEqual((1, ["blocked: interrupted"]), (done.returncode, self.saved(root)), done.stderr[-2000:])
        self.assertEqual(["second", "first"], (root / "removed").read_text().split())
        self.assertFalse((root / "went_on").exists())

    def test_a_stop_between_the_steps_and_the_end_skips_nothing(self) -> None:
        root, done = self.child(BETWEEN_BODY)
        found = (done.returncode, (root / "cleaned").exists(), self.saved(root))
        self.assertEqual((1, True, ["blocked: interrupted"]), found, done.stderr[-2000:])

    def test_steps_that_raise_are_a_failing_record_that_names_the_class_only(self) -> None:
        root, done = self.child(FAILED_STEPS_BODY)
        self.assertEqual((1, "1", ["fail"]), (done.returncode, (root / "cleaned").read_text(), self.saved(root)), done.stderr[-2000:])
        text = "".join(path.read_text() for path in root.rglob("record.json")) + done.stdout + done.stderr
        self.assertIn("stopped by KeyError", text)
        self.assertNotIn("4711", text)

    def test_steps_that_exit_are_cleaned_up_saved_as_a_failure_and_keep_their_exit_code(self) -> None:
        root, done = self.child(EXIT_BODY)
        self.assertEqual((42, True, ["fail"]), (done.returncode, (root / "cleaned").exists(), self.saved(root)), done.stderr[-2000:])

    def test_a_cleanup_that_raises_fails_the_record_and_the_others_still_run(self) -> None:
        root, done = self.child(FAILED_CLEANUP_BODY)
        self.assertEqual((1, True, ["fail"]), (done.returncode, (root / "kept").exists(), self.saved(root)), done.stderr[-2000:])
        self.assertNotIn("4711", "".join(path.read_text() for path in root.rglob("record.json")) + done.stdout + done.stderr)


if __name__ == "__main__":
    unittest.main()

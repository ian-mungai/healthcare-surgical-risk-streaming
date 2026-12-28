"""The parallel test runner (``scripts/quality/parallel_tests.py``) gives the verdict of the single process, misses no test and leaves nothing behind.

Each case makes a small synthetic group in a temporary folder and starts the real command there. Failure modes listed before the code:

1. A worker's tests are not the ones that the single process finds: a module builds its tests by what an earlier module left behind, or chooses them
   (``load_tests``), and the run passes although the single process fails. The spelling of the group's folder changes the answer. The listing of a suite
   changes it: the suite gives its tests only once, or a name (of a class, a method, a function or a test) takes a value that the test needs. Modules share
   inputs out by the order of a set, by a random number or by a process ID, each worker finds the tests anew, and an input runs in none. The caller's
   ``PYTHONHASHSEED`` reaches the tests changed, or the state that a module gave the random numbers while it was loaded is another one in the tests. Two
   neighbouring modules give methods of one class, and its fixtures run once for each of them.
2. Two workers share a process or a temporary folder, a temporary folder is reached through a link, or more workers than asked for run at once.
3. The shares follow saved times that a module changed during the run, the longest module does not get the emptiest share, or a times file that is
   missing or damaged fails the run. The parts of a group (``--shard``) leave a module out or hold one twice: they follow the machine's saved times or the
   number of workers, or what a module gives (its tests, their module, an error at import) on one machine and not on another, a module without a tracked
   time is in no part, or a part runs although its tracked times cannot be read or the discovery left a file out. A part is not named.
4. A run passes although a test failed, the discovery ended early, a module has no result, two results or one of another share's worker, a worker ended early
   (behind the summary of an inner run, in the middle of a line, after its last module) or with another status than its results give, no test ran, a test file
   sits where discovery does not see it, or the deadline ended or can never come. A copy of a worker that a test made gives the results that the worker
   does not. The teardown of the last module of a share fails, alone or beside a failing test, and is not shown.
5. A failure does not name its module or show its output, or a passing run is long.
6. A stopped run leaves a process of a worker, one that ignores the interrupt included, a program that a test started in a session of its own, or a folder. A
   worker that had to be killed could not end such a program, and the run does not say so, also when another process of that worker outlives the kill. A worker
   that had ended by itself before the stop is said to be stopped. The start of a later worker fails and the earlier ones keep running, one of them ignores the
   interrupt and holds the run until its deadline (also when a module blocked the signals of the program), the reason is lost, or a worker that never started is
   said to be stopped.
7. A skipped test, an expected failure or an error at import gets another verdict than in the single process.
8. A module changes the shared Git config and no later module sees it, because each one compares only within its own process.
9. A worker that ends first runs the exit handlers of the loaded modules and so deletes a folder that a test of another worker still needs, or a worker waits
   for a copy of itself that a test left.
"""

from __future__ import annotations

import ast
import json
import re
import signal
import sys
import tempfile
import time
import unittest
from pathlib import Path

from scripts import cleanup_engine
from scripts.process import CompletedProcess, run_command
from tests.fast.git_fixture import ROOT, clean_git_env, git_in
from tests.fast.own_process import Leftovers, gone_within, own_ids, wait_for_release_python

COMMAND = ["-m", "scripts.quality.parallel_tests", "tests/fast"]
SINGLE = ["-m", "unittest", "discover", "--start-directory", "tests/fast", "--top-level-directory", "."]
SECONDS = 120
CASE = "import os, subprocess, sys, tempfile, time, unittest\nfrom pathlib import Path\n\n\nclass T(unittest.TestCase):\n"
PASSES = CASE + "    def test_it(self):\n        pass\n"
FAILS = CASE + "    def test_it(self):\n        self.assertEqual(1, 2, 'planted difference')\n"
CLASS_SKIP = (
    CASE
    + "    @classmethod\n    def setUpClass(cls):\n        raise unittest.SkipTest('x')\n\n"
    + "    def test_a(self):\n        pass\n\n    def test_b(self):\n        pass\n"
)
INNER_SUMMARY = """    def test_it(self):
        class Inner(unittest.TestCase):
            def test_inner(self):
                pass
        unittest.TextTestRunner().run(Inner("test_inner"))
        {}
"""
NOTE = """    def test_it(self):
        began = time.monotonic()
        notes = Path(os.environ["NOTES"])
        (notes / "{name}.began").touch()
        while {meets!r} and not (notes / "{meets}.began").exists() and time.monotonic() < began + 30:
            time.sleep(0.02)
        time.sleep({hold})
        self.assertLess(time.monotonic(), began + 30, "the other module did not run at the same time")
        (notes / "{name}").write_text(repr((os.getpid(), tempfile.gettempdir(), began, time.monotonic())))
"""
# Groups that one process judges by what an earlier module left behind, or by a ``load_tests`` that a module holds.
EARLIER = PASSES + "\n\nos.environ['EARLIER'] = 'x'\n"
CLASS_BY_EARLIER = (
    CASE
    + "    if 'EARLIER' in os.environ:\n        def test_it(self):\n            self.fail('planted class')\n"
    + "    else:\n        def test_it(self):\n            pass\n"
)
CHOICE_BY_EARLIER = (
    CASE
    + "    def test_it(self):\n        self.fail('planted choice')\n\n\nif 'EARLIER' not in os.environ:\n    def load_tests(loader, tests, pattern):\n"
    + "        T.test_it = lambda self: None\n        return tests\n"
)
CHOICE_BY_PATTERN = (
    CASE
    + "    def test_pattern(self):\n        self.fail('planted pattern')\n\n    def test_other(self):\n        pass\n\n\n"
    + "def load_tests(loader, tests, pattern):\n    return unittest.TestSuite([T('test_pattern' if pattern == 'test*.py' else 'test_other')])\n"
)
CHOICE = PASSES + "\n\ndef load_tests(loader, tests, pattern):\n    return unittest.TestSuite([T('test_it')])\n"
# A suite that gives its tests only once, and names that take the value that the test needs: to list them changes what runs.
SPENT = """

class Once(unittest.TestSuite):
    def __iter__(self):
        self.once = getattr(self, "once", None) or iter(self._tests)
        return self.once


def load_tests(loader, tests, pattern):
    return Once([T("test_it")])
"""
VALUES = "\n\nvalues = iter([1, 0])\n\n\n"
NAMED_TEST = (
    PASSES
    + VALUES
    + "class Named(unittest.TestCase):\n    def id(self):\n        return f'case {next(values)}'\n\n"
    + "    def test_it(self):\n        self.assertEqual(0, next(values), 'planted value')\n"
)
NAMED_BY = "class Name(str):\n    def __{}__(self, *_):\n        next(values)\n        return 'a name'\n\n\n"
NAMED_METHOD = (
    CASE
    + "    def test_it(self):\n        self.assertEqual(0, next(values), 'planted value')\n"
    + VALUES
    + NAMED_BY.format("str")
    + "def load_tests(loader, tests, pattern):\n    return unittest.TestSuite([T(Name('test_it'))])\n"
)
NAMED_MODULE = NAMED_METHOD.split("def load_tests")[0].replace("__str__", "__format__") + "T.__module__ = Name(T.__module__)\n"
NAMED_CLASS = FAILS.replace("class T(unittest.TestCase)", "class Kind(type):\n    pass\n\n\nclass T(unittest.TestCase, metaclass=Kind)")
NAMED_FUNCTION = (
    "import unittest\n"
    + VALUES
    + "class Call:\n    @property\n    def __name__(self):\n        next(values)\n        return 'a name'\n\n"
    + "    def __call__(self):\n        assert next(values) == 0, 'planted value'\n\n\n"
    + "def load_tests(loader, tests, pattern):\n    return unittest.TestSuite([unittest.FunctionTestCase(Call())])\n"
)
RELEASED = (
    CASE
    + "    def test_a(self):\n        Path(os.environ['NOTES'], 'gone').unlink(missing_ok=True)\n        self.held = Held()\n\n"
    + "    def test_b(self):\n        self.assertTrue(Path(os.environ['NOTES'], 'gone').exists(), 'planted reference')\n\n\n"
    + "class Held:\n    def __del__(self):\n        Path(os.environ['NOTES'], 'gone').touch()\n"
)
# A class that two modules give, one method each. Its teardown sees what the methods left since its setup.
SHARED = (
    CASE
    + "    @classmethod\n    def setUpClass(cls):\n        cls.ran = []\n\n"
    + "    @classmethod\n    def tearDownClass(cls):\n        assert len(cls.ran) {} 2, 'planted fixture'\n\n"
    + "    def test_a(self):\n        self.ran.append('a')\n\n    def test_b(self):\n        self.ran.append('b')\n"
)
GIVES = "import unittest\n\nfrom tests.fast.shared import T\n\n\ndef load_tests(loader, tests, pattern):\n    return unittest.TestSuite([T('test_{}')])\n"
NEIGHBOUR = "import sys\nif 'tests.fast.test_a' in sys.modules:\n    raise ImportError('planted neighbour')\n" + PASSES
# Loading this module changes the saved times, before the shares are dealt.
CHANGES_TIMES = """

Path("runs/test_times_fast.json").write_text('{"tests.fast.test_a": 9}')
"""
# One of four modules that share four inputs out between them by the process ID: each takes another one, but only when one process loads all four.
TAKES_INPUT = CASE + "    def test_it(self):\n        self.assertNotEqual(0, taken, 'planted input')\n\n\ntaken = (os.getpid() + {}) % 4\n"
# What a module finds while it is loaded: one note for each process that loads it. Its test notes what it sees itself.
FINDS = (
    CASE
    + "    def test_it(self):\n        Path(os.environ['NOTES'], 'seen').write_text(repr((os.environ.get('PYTHONHASHSEED'), found)))\n\n\n"
    + "found = hash('a text')\nPath(os.environ['NOTES'], f'found_{os.getpid()}').touch()\n"
)
# Three programs that end by themselves after a minute: the module, one of its process group that ignores the interrupt and one in a session of its own.
HANGS = """    def test_it(self):
        from scripts.process import run_command
        notes = os.environ["NOTES"]
        text = "import os, signal, sys, time; {}; open(sys.argv[1], 'w').write(str(os.getpid())); time.sleep(60)"
        stubborn = text.format("signal.signal(signal.SIGINT, signal.SIG_IGN)")
        subprocess.Popen([sys.executable, "-c", stubborn, notes + "/same_group"])
        Path(notes, "module").write_text(str(os.getpid()))
        run_command(sys.executable, ["-c", text.format("pass"), notes + "/own_session"], timeout=60)
"""
# The module that is loaded last lets the third start of a worker fail, after what it does first.
REFUSES = """

start, left = os.fork, [1, 1]


def fork():
    if not left:
        {}
        raise BlockingIOError("planted refusal")
    left.pop()
    return start()


os.fork = fork
"""
# The command with a shorter time for a worker that was interrupted.
SHORTER = "import sys\nfrom scripts.quality import parallel_tests\nparallel_tests.INTERRUPT_SECONDS = {}\nsys.exit(parallel_tests.main(sys.argv[1:]))\n"
STARTED = ("same_group", "module", "own_session")
KILLED = "worker 1: it did not end after the interrupt and was killed, so a program that one of its tests started can still run"


class SyntheticGroup(unittest.TestCase):
    def setUp(self) -> None:
        self.home = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="pt_"))).resolve()
        self.make_group("group")

    def make_group(self, name: str) -> None:
        """An empty group in a folder of its own, with a folder for the notes of its tests and a temporary folder that the run reaches through a link."""
        self.root, self.notes, self.scratch = (self.home / name / part for part in ("root", "notes", "scratch"))
        for folder in (self.root / "tests" / "fast", self.notes, self.scratch):
            folder.mkdir(parents=True)
        link = self.home / name / "link"
        link.symlink_to(self.scratch)
        self.env = {**clean_git_env(), "PYTHONPATH": str(ROOT), "NOTES": str(self.notes), "TMPDIR": str(link)}
        self.add("../__init__.py", "")
        self.add("__init__.py", "")

    def add(self, name: str, text: str) -> None:
        path = self.root / "tests" / "fast" / name
        path.parent.mkdir(exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def run_python(self, arguments: list[str]) -> CompletedProcess[str]:
        return run_command(sys.executable, arguments, cwd=self.root, env=self.env, timeout=SECONDS)

    def run_group(self, *options: str) -> CompletedProcess[str]:
        return self.run_python([*COMMAND, *options])

    def note(self, name: str) -> tuple[int, str, float, float]:
        pid, folder, began, ended = (self.notes / name).read_text(encoding="utf-8").strip("()").split(", ")
        return int(pid), folder.strip("'"), float(began), float(ended)


class OneLoadTest(SyntheticGroup):
    def test_the_exit_code_is_that_of_one_unittest_discover_process(self) -> None:
        groups: dict[str, tuple[int, str, dict[str, str]]] = {
            "a class that an earlier module chooses": (1, "planted class", {"test_a.py": EARLIER, "test_b.py": CLASS_BY_EARLIER}),
            "a load_tests that an earlier module turns off": (1, "planted choice", {"test_a.py": EARLIER, "test_b.py": CHOICE_BY_EARLIER}),
            "a load_tests that reads the pattern": (1, "planted pattern", {"test_a.py": PASSES, "test_b.py": CHOICE_BY_PATTERN}),
            "a load_tests that passes": (0, "2 of 2 tests ran", {"test_a.py": PASSES, "test_b.py": CHOICE}),
            "a package that chooses its tests": (0, "2 of 2 tests ran", {"test_a.py": PASSES, "more/__init__.py": CHOICE}),
            "a suite that gives its tests once": (
                1,
                "Once is not a class of test methods or a plain unittest.TestSuite",
                {"test_a.py": PASSES, "test_b.py": FAILS + SPENT},
            ),
            "a test with a name of its own": (1, "planted value", {"test_a.py": PASSES, "test_b.py": NAMED_TEST}),
            "a method with a name of its own": (1, "the name of a test of T is not plain text", {"test_a.py": PASSES, "test_b.py": NAMED_METHOD}),
            "a module with a name of its own": (1, "the name of a test of T is not plain text", {"test_a.py": PASSES, "test_b.py": NAMED_MODULE}),
            "a class with a name of its own": (1, "Kind is not the plain type of a class", {"test_a.py": PASSES, "test_b.py": NAMED_CLASS}),
            "a function as a test": (1, "FunctionTestCase is not a class of test methods", {"test_a.py": PASSES, "test_b.py": NAMED_FUNCTION}),
            "a module that does not load beside another": (1, "planted neighbour", {"test_a.py": PASSES, "test_b.py": NEIGHBOUR}),
            "a test that is released after it ran": (0, "3 of 3 tests ran", {"test_a.py": PASSES, "test_b.py": RELEASED}),
            "a class that skips itself": (0, "1 of 3 tests ran", {"test_a.py": PASSES, "test_b.py": CLASS_SKIP}),
        }
        for number, (case, (code, shown, files)) in enumerate(groups.items()):
            self.make_group(f"group_{number}")
            for name, text in files.items():
                self.add(name, text)
            single = self.run_python(SINGLE)
            self.assertEqual(code, single.returncode, single.stderr)
            absolute = str(self.root / "tests" / "fast")
            for folder in ("tests/fast", absolute, "tests/../tests/fast") if "planted" in shown else ("tests/fast",):
                for workers in ("1", "4"):
                    with self.subTest(case=case, folder=folder, workers=workers):
                        result = self.run_python([*COMMAND[:2], folder, "--workers", workers])
                        self.assertEqual(code, result.returncode, result.stdout + result.stderr)
                        self.assertIn(shown, result.stdout)

    def test_a_class_that_two_neighbouring_modules_give_has_its_fixtures_once(self) -> None:
        for code, compares, shown in ((0, "==", ", 0 problems, "), (1, "!=", "== worker 1: it failed after its last module\n")):
            with self.subTest(code=code):
                self.make_group(f"group_{code}")
                self.add("shared.py", SHARED.format(compares))
                for name in "ab":
                    self.add(f"test_{name}.py", GIVES.format(name))
                single, result = self.run_python(SINGLE), self.run_group("--workers", "1")
                self.assertEqual(code, single.returncode, single.stderr)
                self.assertEqual(code, result.returncode, result.stdout + result.stderr)
                self.assertIn(shown, result.stdout)
                self.assertEqual(bool(code), "AssertionError: planted fixture" in result.stdout, result.stdout)
                self.assertIn("2 of 2 tests ran in 2 modules", result.stdout)

    def test_a_process_that_ends_early_keeps_earlier_results_and_names_what_did_not_run(self) -> None:
        self.add("test_a.py", PASSES)
        self.add("test_b.py", CASE + "    def test_it(self):\n        print('last words', flush=True)\n        os._exit(0)\n")
        self.add("test_c.py", PASSES)
        result = self.run_group("--workers", "1")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("last words", result.stdout)
        self.assertRegex(result.stdout, r"2 of its 4 modules did not run: tests\.fast\.test_b \(position 3\), tests\.fast\.test_c \(position 4\)\n")
        self.assertRegex(result.stdout.splitlines()[-1], r"^1 of 3 tests ran in 3 modules, ")

    def test_modules_that_share_their_inputs_out_by_the_process_id_miss_none(self) -> None:
        for number, name in enumerate("abcd"):
            self.add(f"test_{name}.py", TAKES_INPUT.format(number))
        self.assertEqual(1, self.run_python(SINGLE).returncode)
        for attempt in range(3):
            with self.subTest(attempt=attempt):
                result = self.run_group("--workers", "4")
                self.assertEqual(1, result.returncode, result.stdout + result.stderr)
                self.assertEqual(1, result.stdout.count(": it failed\n"), result.stdout)

    def test_the_tests_see_what_a_module_set_for_ended_children_while_it_was_loaded(self) -> None:
        text = CASE + "    def test_it(self):\n        import signal\n        self.assertEqual(signal.SIG_IGN, signal.getsignal(signal.SIGCHLD))\n"
        self.add("test_x.py", text + "\n\nimport signal\nsignal.signal(signal.SIGCHLD, signal.SIG_IGN)\n")
        result = self.run_group("--workers", "2")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_the_tests_see_the_random_numbers_that_a_module_seeded_while_it_was_loaded(self) -> None:
        # The first number after this seed is 2746317213.
        text = CASE + "    def test_it(self):\n        self.assertNotEqual(2746317213, random.getrandbits(32), 'planted number')\n"
        self.add("test_x.py", text + "\n\nimport random\nrandom.seed(42)\n")
        self.assertEqual(1, self.run_python(SINGLE).returncode)
        for workers in ("1", "4"):
            with self.subTest(workers=workers):
                result = self.run_group("--workers", workers)
                self.assertEqual(1, result.returncode, result.stdout + result.stderr)

    def test_the_modules_are_loaded_once_and_the_tests_see_the_callers_hash_seed(self) -> None:
        self.add("test_x.py", FINDS)
        for given in (None, "random", "", "7", "+7", " 7"):
            with self.subTest(given=given):
                self.env.pop("PYTHONHASHSEED", None)
                self.env |= {} if given is None else {"PYTHONHASHSEED": given}
                seen = []
                for command in (SINGLE, [*COMMAND, "--workers", "4"]):
                    result = self.run_python(command)
                    self.assertEqual(0, result.returncode, result.stdout + result.stderr)
                    loads = list(self.notes.glob("found_*"))
                    self.assertEqual(1, len(loads), "the module was not loaded once")
                    loads[0].unlink()
                    seen.append(ast.literal_eval((self.notes / "seen").read_text(encoding="utf-8")))
                self.assertEqual([given, given], [seed for seed, _ in seen])
                if given and given != "random":
                    self.assertEqual(seen[0], seen[1])

    def test_a_folder_that_a_module_made_while_it_was_loaded_stays_until_every_test_ran(self) -> None:
        made = "\n\nmade = tempfile.TemporaryDirectory()\n"
        first = CASE + "    def test_it(self):\n        Path(os.environ['NOTES'], 'ended').write_text(str(os.getpid()))\n"
        uses = """    def test_it(self):
        note = Path(os.environ["NOTES"], "ended")
        end = time.monotonic() + 30
        while not (note.is_file() and note.read_text()) and time.monotonic() < end:
            time.sleep(0.02)
        self.assertTrue(note.is_file(), "the other module did not end first")
        time.sleep(2)
        self.assertTrue(Path(made.name).is_dir())
"""
        self.add("test_a.py", first)
        self.add("test_b.py", CASE + uses + made)
        result = self.run_group("--workers", "2")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_a_copy_of_a_worker_that_a_test_left_is_named_and_does_not_hold_the_run(self) -> None:
        leftovers = Leftovers(self.notes)
        self.addCleanup(lambda: self.assertTrue(leftovers.end()))
        waits = "".join(f"            {line}\n" for line in wait_for_release_python(leftovers.release).splitlines())
        copy = "        if not os.fork():\n            os.setpgid(0, 0)\n            Path(os.environ['NOTES'], 'left').write_text(str(os.getsid(0)))\n"
        self.add("test_a.py", PASSES)
        self.add("test_b.py", CASE + "    def test_it(self):\n" + copy + waits + "            os._exit(0)\n")
        result = self.run_group("--workers", "2")
        leftovers.expect(own_ids(self.notes / "left")[0])
        self.assertFalse(leftovers.release.exists())
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("2 of 2 tests ran", result.stdout)
        self.assertIn("the run: it left a process behind (", result.stdout)

    def test_each_test_runs_once_with_any_number_of_workers(self) -> None:
        body = "".join(
            f"    def test_{number}(self):\n        with open(os.environ['NOTES'] + '/ran', 'a') as notes:\n            notes.write(self.id() + '\\n')\n\n"
            for number in range(2)
        )
        for name in "abcde":
            self.add(f"test_{name}.py", CASE + body)
        expected = [f"tests.fast.test_{name}.T.test_{number}" for name in "abcde" for number in range(2)]
        for workers in ("1", "2", "4"):
            with self.subTest(workers=workers):
                (self.notes / "ran").unlink(missing_ok=True)
                result = self.run_group("--workers", workers)
                self.assertEqual(0, result.returncode, result.stdout + result.stderr)
                self.assertIn("10 of 10 tests ran in 5 modules", result.stdout)
                self.assertEqual(expected, sorted((self.notes / "ran").read_text(encoding="utf-8").splitlines()))


class ShareTest(SyntheticGroup):
    def workers_of(self, names: str) -> set[str]:
        """The modules that ran in one process, for each process."""
        pids = {name: self.note(name)[0] for name in names}
        return {"".join(name for name in names if pids[name] == pid) for pid in pids.values()}

    def test_each_worker_has_a_process_and_a_real_temporary_folder_of_its_own_and_runs_its_share_in_order(self) -> None:
        for name, meets in (("a", "b"), ("b", "a"), ("c", ""), ("d", "")):
            self.add(f"test_{name}.py", CASE + NOTE.format(name=name, meets=meets, hold=1))
        # Python keeps the first answer for the temporary folder, so a module that asks while it is loaded must not settle it for the workers.
        self.add("test_e.py", "import tempfile\n\ntempfile.gettempdir()\n")
        result = self.run_group("--workers", "2")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        counts = r"4 of 4 tests ran in 4 modules, 0 skipped, 0 problems, \d+ s with 2 workers"
        self.assertRegex(result.stdout, rf"\A{counts}; the longest: (tests\.fast\.test_[a-d] \d[\d.]* s(, )?){{3}}\n\Z")
        notes = [self.note(name) for name in "abcd"]
        self.assertEqual({"ac", "bd"}, self.workers_of("abcd"))
        self.assertEqual({str(self.scratch)}, {str(Path(folder).parent) for _, folder, *_ in notes})
        self.assertEqual(2, len({folder for _, folder, *_ in notes}))
        self.assertLessEqual(max(sum(began <= at < ended for *_, began, ended in notes) for *_, at, _ in notes), 2)
        self.assertLess(self.note("a")[3], self.note("c")[2])
        self.assertLess(self.note("b")[3], self.note("d")[2])
        self.assertEqual([], list(self.scratch.iterdir()))

    def test_the_saved_times_deal_the_shares_and_a_missing_or_damaged_times_file_never_fails_the_run(self) -> None:
        for name in "abcd":
            self.add(f"test_{name}.py", CASE + NOTE.format(name=name, meets="", hold=0))
        times = self.root / "runs" / "test_times_fast.json"
        in_turn = {"ac", "bd"}
        for text, shares in (
            (None, in_turn),
            ('{"tests.fast.test_a": 9, "tests.fast.test_b": 3, "tests.fast.test_c": 3, "tests.fast.test_d": 3}', {"a", "bcd"}),
            ('{"tests.fast.test_a": 9', in_turn),
            ('{"tests.fast.test_a": "soon"}', in_turn),
            (f'{{"tests.fast.test_a": 1{"0" * 400}}}', in_turn),
            ("[" * 100000 + "]" * 100000, in_turn),
            ('{"tests.fast.test_a": NaN, "tests.fast.test_b": 3}', in_turn),
            ('{"tests.fast.test_a": "Infinity"}', in_turn),
        ):
            with self.subTest(times=text):
                if text is not None:
                    times.write_text(text, encoding="utf-8")
                result = self.run_group("--workers", "2")
                self.assertEqual(0, result.returncode, result.stdout + result.stderr)
                self.assertEqual(shares, self.workers_of("abcd"))
                self.assertEqual({f"tests.fast.test_{name}" for name in "abcd"}, set(json.loads(times.read_text(encoding="utf-8"))))

    def test_the_parts_of_a_group_hold_each_module_once_whatever_the_workers_and_the_saved_times(self) -> None:
        for name in "abcde":
            self.add(f"test_{name}.py", CASE + NOTE.format(name=name, meets="", hold=0))
        self.add("module_seconds.json", '{"tests.fast.test_a": 9, "tests.fast.test_b": 3, "tests.fast.test_c": 3, "tests.fast.test_d": 3}')
        (self.root / "runs").mkdir()
        # The module without a tracked time (e) counts as much as the mean of the others, 4.5 s.
        for index, workers, saved, wanted in (
            (1, "1", '{"tests.fast.test_e": 100}', "a"),
            (2, "2", '{"tests.fast.test_b": 100}', "de"),
            (3, "4", "{}", "bc"),
        ):
            with self.subTest(part=index):
                for note in self.notes.iterdir():
                    note.unlink()
                (self.root / "runs" / "test_times_fast.json").write_text(saved, encoding="utf-8")
                result = self.run_group("--workers", workers, "--shard", f"{index}/3")
                self.assertEqual(0, result.returncode, result.stdout + result.stderr)
                self.assertEqual(wanted, "".join(sorted(path.name for path in self.notes.iterdir() if path.suffix != ".began")))
                many = len(wanted)
                self.assertIn(f"{many} of {many} tests ran in {many} modules (part {index} of 3 of a group of 5 modules), 0 skipped, 0 problems", result.stdout)

    def test_a_module_that_gives_other_tests_on_another_machine_moves_no_module_to_another_part(self) -> None:
        for name in "acd":
            self.add(f"test_{name}.py", CASE + NOTE.format(name=name, meets="", hold=0))
        seconds = {"tests.fast.test_a": 5, "tests.fast.test_b": 4, "tests.fast.test_c": 3, "tests.fast.test_d": 2}
        self.add("module_seconds.json", json.dumps(seconds))
        gives = "\n\ndef load_tests(loader, tests, pattern):\n    return {} if 'OTHER' in os.environ else tests\n"
        for label, other in {
            "no test": gives.format("unittest.TestSuite()"),
            "the tests of another module": "\n\nfrom tests.fast import test_c\n" + gives.format("loader.loadTestsFromTestCase(test_c.T)"),
            "an error at import": "\n\nif 'OTHER' in os.environ:\n    raise ImportError('planted error')\n",
            "a skip at import": "\n\nif 'OTHER' in os.environ:\n    raise unittest.SkipTest('planted skip')\n",
        }.items():
            self.add("test_b.py", CASE + NOTE.format(name="b", meets="", hold=0) + other)
            for index, wanted in ((1, "ad"), (2, "bc")):
                for machine in ({}, {"OTHER": "1"}):
                    with self.subTest(module=label, part=index, machine=machine):
                        for note in self.notes.iterdir():
                            note.unlink()
                        self.env = {name: value for name, value in self.env.items() if name != "OTHER"} | machine
                        result = self.run_group("--shard", f"{index}/2")
                        ran = {path.name for path in self.notes.iterdir() if path.suffix != ".began"}
                        self.assertEqual(set(wanted) - {"b"}, ran - {"b"}, result.stdout + result.stderr)

    def test_a_file_that_the_discovery_leaves_out_fails_the_part_and_nothing_runs(self) -> None:
        dropped = "\n\ndef load_tests(loader, tests, pattern):\n    return None\n"
        for number, (label, (name, text, missing)) in enumerate(
            {
                "a module that gives None": ("test_b.py", CASE + NOTE.format(name="b", meets="", hold=0) + dropped, "b"),
                "a package that skips itself": ("__init__.py", "import unittest\n\nraise unittest.SkipTest('planted skip')\n", "abcd"),
                "a package that does not load": ("__init__.py", "raise ImportError('planted error')\n", "abcd"),
                "a package that chooses its tests": ("__init__.py", CHOICE, "abcd"),
            }.items()
        ):
            self.make_group(f"group_{number}")
            for module in "abcd":
                self.add(f"test_{module}.py", CASE + NOTE.format(name=module, meets="", hold=0))
            self.add(name, text)
            self.add("module_seconds.json", '{"tests.fast.test_a": 1}')
            for index in (1, 2):
                with self.subTest(group=label, part=index):
                    result = self.run_group("--shard", f"{index}/2")
                    self.assertEqual(1, result.returncode, result.stdout + result.stderr)
                    files = ", ".join(f"tests/fast/test_{module}.py" for module in missing)
                    self.assertIn(f"the discovery left out {files}, so the parts cannot be told", result.stdout)
                    self.assertEqual([], list(self.notes.iterdir()))

    def test_a_folder_that_skips_itself_on_another_machine_moves_no_module_to_another_part(self) -> None:
        for name in "abcd":
            self.add(f"test_{name}.py", CASE + NOTE.format(name=name, meets="", hold=0))
        self.add("module_seconds.json", json.dumps({f"tests.fast.test_{name}": 0.1 for name in "abcd"}))
        self.add("more/__init__.py", "import os, unittest\n\nif 'OTHER' in os.environ:\n    raise unittest.SkipTest('planted skip')\n")
        (self.root / "tests" / "fast" / "more" / "sub").mkdir()
        self.add("more/sub/__init__.py", "")
        for index, wanted in ((1, "ac"), (2, "bd")):
            for machine in ({}, {"OTHER": "1"}):
                with self.subTest(part=index, machine=machine):
                    for note in self.notes.iterdir():
                        note.unlink()
                    self.env = {name: value for name, value in self.env.items() if name != "OTHER"} | machine
                    result = self.run_group("--shard", f"{index}/2")
                    self.assertEqual(0, result.returncode, result.stdout + result.stderr)
                    self.assertEqual(set(wanted), {path.name for path in self.notes.iterdir() if path.suffix != ".began"})

    def test_the_modules_of_a_part_are_shared_out_by_the_tracked_times_when_the_machine_saved_none(self) -> None:
        for name in "abcd":
            self.add(f"test_{name}.py", CASE + NOTE.format(name=name, meets="", hold=0))
        self.add("test_e.py", FAILS)
        seconds = {"tests.fast.test_a": 9, "tests.fast.test_b": 3, "tests.fast.test_c": 3, "tests.fast.test_d": 3, "tests.fast.test_e": 18}
        self.add("module_seconds.json", json.dumps(seconds))
        result = self.run_group("--workers", "2", "--shard", "2/2")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual({"a", "bcd"}, self.workers_of("abcd"))
        failing = self.run_group("--workers", "2", "--shard", "1/2")
        self.assertEqual(1, failing.returncode, failing.stdout + failing.stderr)
        self.assertIn("tests.fast.test_e (position 6): it failed\n", failing.stdout)

    def test_a_part_whose_tracked_times_cannot_be_read_fails_and_runs_nothing(self) -> None:
        self.add("test_a.py", CASE + NOTE.format(name="a", meets="", hold=0))
        for text in (None, '{"tests.fast.test_a": 9', '{"tests.fast.test_a": "soon"}', '{"tests.fast.test_a": NaN}', "{}"):
            with self.subTest(times=text):
                if text is not None:
                    self.add("module_seconds.json", text)
                result = self.run_group("--shard", "1/2")
                self.assertEqual(1, result.returncode, result.stdout + result.stderr)
                self.assertIn("== the parts: tests/fast/module_seconds.json gives no time of a module", result.stdout)
                self.assertEqual([], list(self.notes.iterdir()))

    def test_a_part_that_does_not_exist_is_refused(self) -> None:
        self.add("test_a.py", CASE + NOTE.format(name="a", meets="", hold=0))
        for shard in ("0/2", "3/2", "1", "a/b", "1/0", "-1/2", "1/2/2"):
            with self.subTest(shard=shard):
                self.assertEqual(2, self.run_group(f"--shard={shard}").returncode)
                self.assertEqual([], list(self.notes.iterdir()))

    def test_times_that_change_during_the_run_change_no_share(self) -> None:
        for name in "abcd":
            self.add(f"test_{name}.py", CASE + NOTE.format(name=name, meets="", hold=0) + (CHANGES_TIMES if name == "a" else ""))
        (self.root / "runs").mkdir()
        (self.root / "runs" / "test_times_fast.json").write_text('{"tests.fast.test_d": 9}', encoding="utf-8")
        result = self.run_group("--workers", "2")
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        self.assertEqual({"d", "abc"}, self.workers_of("abcd"))


class VerdictTest(SyntheticGroup):
    def test_a_run_fails_and_says_why_for_each_way_that_a_test_can_be_missed(self) -> None:
        # Two workers: the second one holds test_passes (position 2) and then test_x (position 4).
        early, not_run = "worker 2: it exited with 0 before its last line", "; 1 of its 2 modules did not run: tests.fast.test_x (position 4)\n"
        ends = "    def test_it(self):\n        print('last words', flush=True)\n"
        cases = {
            "a failing module": ("test_x.py", FAILS, "tests.fast.test_x (position 4): it failed\n", "AssertionError: 1 != 2 : planted difference"),
            "the output of a failing module": ("test_x.py", CASE + ends + "        self.fail()\n", "tests.fast.test_x (position 4): it failed\n", "last words"),
            "no result": ("test_x.py", CASE + ends + "        os._exit(0)\n", early + not_run, "last words"),
            "an early end behind the summary of an inner run": ("test_x.py", CASE + INNER_SUMMARY.format("os._exit(0)"), early + not_run, "Ran 1"),
            "a result that was cut short": (
                "test_x.py",
                CASE
                + ends
                + "        import __main__\n        __main__.lines.write('{\"position\": 3')\n        __main__.lines.flush()\n        os._exit(0)\n",
                early + not_run,
                "last words",
            ),
            "an early end after the last module": (
                "test_x.py",
                PASSES + "\n\ndef tearDownModule():\n    print('last words', flush=True)\n    os._exit(0)\n",
                early + "\n",
                "last words",
            ),
            "another exit status than the results give": (
                "test_x.py",
                CASE + ends + "        import atexit\n        atexit.register(os._exit, 3)\n",
                "worker 2: it exited with 3, which is not the status of its results\n",
                "last words",
            ),
            "an error after the last module": (
                "test_x.py",
                PASSES + "\n\ndef tearDownModule():\n    raise ValueError('planted end')\n",
                "worker 2: it failed after its last module\n",
                "ValueError: planted end",
            ),
            "a result that is given twice": (
                "test_x.py",
                CASE
                + "    def test_it(self):\n        import __main__\n        __main__.give(position=3, ran=1, skipped=0, seconds=0, output=[], problems=[])\n",
                "worker 2: it gave more than one result for tests.fast.test_x (position 4)\n",
                "OK",
            ),
            "a failure of a worker whose copy gave its results": (
                "test_x.py",
                CASE
                + "    def tearDown(self):\n        if os.getpid() == worker:\n            os._exit(0)\n\n"
                + "    def test_it(self):\n        global worker\n        worker = os.getpid()\n        child = os.fork()\n        if child:\n"
                + "            os.waitpid(child, 0)\n            self.fail('planted difference')\n",
                early + not_run,
                "",
            ),
            "a result of another share": (
                "test_x.py",
                CASE
                + "    def test_it(self):\n        import __main__\n        __main__.give(position=2, ran=1, skipped=0, seconds=0, output=[], problems=[])\n",
                "worker 2: it gave a result for tests.fast.test_passes_too (position 3), which is in the share of worker 1\n",
                "OK",
            ),
            "an end in the discovery": (
                "test_x.py",
                PASSES + "\n\nprint('planted stop', flush=True)\nos._exit(3)\n",
                "discovery: it exited with 3 before the first test\n",
                "planted stop",
            ),
            "another exit status of the program alone": (
                "test_x.py",
                PASSES + "\n\nimport atexit\natexit.register(lambda pid: os.getpid() == pid and os._exit(3), os.getpid())\n",
                "the run: its program exited with 3\n",
                "",
            ),
            "a file in a subfolder": ("more/test_x.py", PASSES, "tests/fast/more/test_x.py: no run sees this file", ""),
            "a name that discovery skips": ("test-x.py", PASSES, "tests/fast/test-x.py: no run sees this file", ""),
            "a name with an accent of its own": ("test_cafe\u0301.py", FAILS, "tests/fast/test_cafe\u0301.py: no run sees this file", ""),
        }
        for number, (case, (name, text, problem, shown)) in enumerate(cases.items()):
            with self.subTest(case=case):
                self.make_group(f"case_{number}")
                self.add("test_passes.py", PASSES)
                self.add("test_passes_too.py", PASSES)
                self.add(name, text)
                result = self.run_group("--workers", "2")
                self.assertEqual(1, result.returncode, result.stdout + result.stderr)
                self.assertIn(problem, result.stdout)
                self.assertIn(shown, result.stdout)
                self.assertRegex(result.stdout.splitlines()[-1], r"^\d of \d tests ran in \d modules, 0 skipped, 1 problem, ")

    def test_a_group_without_a_test_fails_as_in_the_single_process(self) -> None:
        for files in ((), ("test_empty.py",)):
            with self.subTest(files=files):
                self.make_group(f"files_{len(files)}")
                for name in files:
                    self.add(name, "")
                single, result = self.run_python(SINGLE), self.run_group()
                self.assertNotEqual(0, single.returncode)
                self.assertEqual(1, result.returncode, result.stdout + result.stderr)
                self.assertIn("discovery: no test ran", result.stdout)

    def test_the_verdict_is_that_of_the_single_process(self) -> None:
        passing = {
            "skip": CASE + "    def test_it(self):\n        self.skipTest('x')\n",
            "class": CASE.replace("class T", "@unittest.skip('x')\nclass T") + "    def test_it(self):\n        pass\n",
            "import": "import unittest\n\nraise unittest.SkipTest('x')\n",
            "expected": CASE + "    @unittest.expectedFailure\n    def test_it(self):\n        self.fail()\n",
            "empty": "",
            "inner": CASE + INNER_SUMMARY.format("pass"),
        }
        failing = {
            "fails": FAILS,
            "import": "import no_such_module\n",
            "unexpected": CASE + "    @unittest.expectedFailure\n    def test_it(self):\n        pass\n",
        }
        for group, modules in (("passing", passing), ("failing", failing)):
            with self.subTest(group=group):
                self.make_group(group)
                for name, text in modules.items():
                    self.add(f"test_{name}.py", text)
                single, parallel = self.run_python(SINGLE), self.run_group("--workers", "2")
                self.assertEqual(single.returncode, parallel.returncode, single.stderr + parallel.stdout + parallel.stderr)
                named = set(re.findall(r"^== tests\.fast\.(test_\w+) \(position \d+\): it failed$", parallel.stdout, re.MULTILINE))
                self.assertEqual({f"test_{name}" for name in failing} if group == "failing" else set(), named)
                self.assertIn(", 3 skipped, " if group == "passing" else ", 0 skipped, ", parallel.stdout)
        self.assertIn("FAILED (failures=1, errors=1, unexpected successes=1)", single.stderr)

    def test_a_failing_teardown_is_shown_once_under_the_next_module_or_after_the_last_one(self) -> None:
        self.add("test_x.py", FAILS + "\n\ndef tearDownModule():\n    raise ValueError('planted end')\n")
        self.add("test_y.py", FAILS.replace("difference", "other") + "\n\ndef tearDownModule():\n    raise ValueError('planted last')\n")
        result = self.run_group("--workers", "1")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        parts = dict(part.split("\n", 1) for part in result.stdout.split("== ")[1:])
        x, y, end = "tests.fast.test_x (position 2): it failed", "tests.fast.test_y (position 3): it failed", "worker 1: it failed after its last module"
        self.assertEqual([x, y, end], list(parts))
        for text, heading in (("planted difference", x), ("ValueError: planted end", y), ("planted other", y), ("ValueError: planted last", end)):
            # The last part shows the whole output of the worker, the summary of unittest included.
            self.assertEqual([heading], [each for each, shown in parts.items() if text in shown and (each != end or heading == end)], text)
            self.assertIn(text, parts[end])
        self.assertRegex(result.stdout.splitlines()[-1], r"^2 of 2 tests ran in 2 modules, 0 skipped, 3 problems, ")

    def test_a_module_that_changes_the_shared_git_config_fails_the_run(self) -> None:
        git_in(self.root, "init", "--quiet")
        self.add("test_x.py", CASE + "    def test_it(self):\n        subprocess.run(['git', 'config', 'core.planted', 'x'], check=True)\n")
        result = self.run_group("--workers", "2")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("the shared Git config: its core settings changed during the run", result.stdout)

    def test_a_deadline_that_never_comes_is_refused(self) -> None:
        self.add("test_x.py", PASSES)
        for text in ("nan", "inf", "0", "-1"):
            with self.subTest(deadline=text):
                self.assertEqual(2, self.run_group(f"--deadline={text}").returncode)


class StopTest(SyntheticGroup):
    def setUp(self) -> None:
        super().setUp()
        self.add("test_hangs.py", CASE + HANGS)
        self.add("test_z.py", "")

    def assert_nothing_left(self) -> None:
        for name in STARTED:
            self.assertTrue(gone_within(self.notes / name, 5), name)
        self.assertEqual([], list(self.scratch.iterdir()))

    def test_a_run_that_reaches_its_deadline_fails_and_stops_every_process(self) -> None:
        result = self.run_group("--workers", "1", "--deadline", "8")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("worker 1: it was stopped; 2 of its 3 modules did not run: tests.fast.test_hangs (position 2), ", result.stdout)
        self.assertIn("the deadline of 8 s ended the run", result.stdout)
        self.assert_nothing_left()

    def test_a_worker_that_must_be_killed_is_said_to_leave_what_its_tests_started(self) -> None:
        leftovers = Leftovers(self.notes)
        self.addCleanup(lambda: self.assertTrue(leftovers.end()))
        waits = f"import os; open({str(self.notes / 'left')!r}, 'w').write(str(os.getpid()))\n" + wait_for_release_python(leftovers.release)
        text = "    def test_it(self):\n        import signal\n        from scripts.process import run_command\n"
        text += f"        signal.signal(signal.SIGINT, signal.SIG_IGN)\n        run_command(sys.executable, ['-c', {waits!r}], timeout=60)\n"
        self.add("test_hangs.py", CASE + text)
        # Worker 1 must be killed, worker 2 ends by the interrupt and worker 3 came to its end.
        self.add("test_waits.py", CASE + "    def test_it(self):\n        time.sleep(60)\n")
        (self.root / "runs").mkdir()
        (self.root / "runs" / "test_times_fast.json").write_text('{"tests.fast.test_hangs": 9, "tests.fast.test_waits": 8}', encoding="utf-8")
        result = self.run_group("--workers", "3", "--deadline", "6")
        leftovers.expect(own_ids(self.notes / "left")[0])
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn(KILLED, result.stdout)
        self.assertIn("worker 2: it was stopped; 1 of its 1 modules did not run: ", result.stdout)
        self.assertNotIn("worker 3", result.stdout)

    def test_a_worker_that_ended_by_itself_before_the_deadline_keeps_its_exit_code(self) -> None:
        self.add("test_z.py", CASE + "    def test_it(self):\n        os._exit(7)\n")
        result = self.run_group("--workers", "2", "--deadline", "8")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("worker 2: it was stopped; 1 of its 1 modules did not run: tests.fast.test_hangs (position 2)", result.stdout)
        self.assertIn("worker 1: it exited with 7 before its last line; 1 of its 2 modules did not run: tests.fast.test_z (position 3)", result.stdout)
        self.assert_nothing_left()

    def test_a_worker_that_cannot_start_fails_the_run_and_ends_the_others(self) -> None:
        self.add("test_z.py", PASSES + REFUSES.format("pass"))
        # The file gets its name once it holds the whole process ID, so a worker that is stopped while it writes leaves no empty file of that name.
        hangs = "    def test_it(self):\n        note = Path(os.environ['NOTES'], 'hangs_written')\n        note.write_text(str(os.getpid()))\n"
        self.add("test_hangs.py", CASE + hangs + "        note.rename(note.with_name('hangs'))\n        time.sleep(60)\n")
        result = self.run_group("--workers", "3", "--deadline", "30")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("the run: its program exited with 1\n", result.stdout)
        self.assertIn("planted refusal", result.stdout)
        self.assertIn("worker 3: it did not start (", result.stdout)
        self.assertNotIn("left a process behind", result.stdout)
        self.assertTrue(not (self.notes / "hangs").exists() or gone_within(self.notes / "hangs", 5))
        self.assertEqual([], list(self.scratch.iterdir()))

    def test_a_worker_that_ignores_the_interrupt_after_a_refused_start_is_killed_and_the_refusal_is_shown(self) -> None:
        stubborn = "    def test_it(self):\n        import signal\n        signal.signal(signal.SIGINT, signal.SIG_IGN)\n"
        stubborn += "        note = Path(os.environ['NOTES'], 'stubborn_written')\n        note.write_text(str(os.getpid()))\n"
        stubborn += "        note.rename(note.with_name('stubborn'))\n        time.sleep(60)\n"
        # The third start is refused only when worker 2 ignores the interrupt and worker 1 has given its last line, so worker 1 always keeps its result.
        waits = "end, lines = time.monotonic() + 30, sys.modules['__main__'].given['workers'][0][0]\n        while time.monotonic() < end:\n"
        waits += "            if Path(os.environ['NOTES'], 'stubborn').exists() and b'\"end\": true' in os.pread(lines, 100_000, 0):\n"
        waits += "                break\n            time.sleep(0.02)"
        # What a module does to the signals while it is loaded changes nothing: it blocks all of them, or it has the system collect the ended workers.
        blocks = "\nimport signal\nsignal.pthread_sigmask(signal.SIG_BLOCK, signal.valid_signals())\n"
        collects = "\nimport signal\nsignal.signal(signal.SIGCHLD, signal.SIG_IGN)\n"
        for interrupt, deadline, loads in ((2, 30, ""), (10, 8, ""), (1, 20, blocks), (1, 20, collects)):
            with self.subTest(interrupt=interrupt, deadline=deadline, loads=loads):
                self.make_group(f"interrupt_{interrupt}_{len(loads)}")
                self.add("test_hangs.py", CASE + stubborn)
                self.add("test_z.py", PASSES + REFUSES.format(waits) + loads)
                result = self.run_python(["-c", SHORTER.format(interrupt), "tests/fast", "--workers", "4", "--deadline", str(deadline)])
                self.assertEqual(1, result.returncode, result.stdout + result.stderr)
                for worker in (3, 4):
                    self.assertIn(f"== worker {worker}: it did not start (the start of worker 3 failed: planted refusal)", result.stdout)
                self.assertIn(KILLED.replace("worker 1", "worker 2"), result.stdout)
                self.assertNotIn("worker 1", result.stdout)
                self.assertEqual(deadline < interrupt, "the deadline of" in result.stdout, result.stdout)
                self.assertTrue(gone_within(self.notes / "stubborn", 5))
                self.assertEqual([], list(self.scratch.iterdir()))

    def test_a_program_that_is_killed_leaves_its_worker_without_an_exit_status(self) -> None:
        self.add("test_hangs.py", CASE + "    def test_it(self):\n        os.kill(os.getppid(), 9)\n")
        result = self.run_group("--workers", "1", "--deadline", "30")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("the run: its program exited with -9\n", result.stdout)
        self.assertIn("worker 1: it has no exit status", result.stdout)

    def test_a_killed_worker_is_named_also_when_a_process_of_its_session_outlives_the_kill(self) -> None:
        leftovers = Leftovers(self.notes)
        self.addCleanup(lambda: self.assertTrue(leftovers.end()))
        waits = f"import os; open({str(self.notes / 'left')!r}, 'w').write(str(os.getsid(0)))\n" + wait_for_release_python(leftovers.release)
        text = "    def test_it(self):\n        import signal\n        signal.signal(signal.SIGINT, signal.SIG_IGN)\n"
        text += f"        subprocess.Popen([sys.executable, '-c', {waits!r}], process_group=0).wait()\n"
        self.add("test_hangs.py", CASE + text)
        result = self.run_group("--workers", "1", "--deadline", "6")
        leftovers.expect(own_ids(self.notes / "left")[0])
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn(KILLED, result.stdout)
        self.assertIn("the run: it left a process behind (", result.stdout)

    def test_a_deadline_that_passes_before_the_discovery_starts_fails_the_run(self) -> None:
        result = self.run_group("--deadline", "0.000001")
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        self.assertIn("discovery: it did not start\n", result.stdout)
        self.assertIn("the deadline of 1e-06 s ended the run", result.stdout)

    def test_an_interrupted_or_terminated_run_stops_every_process(self) -> None:
        self.add("test_hangs.py", CASE + HANGS.replace("SIG_IGN", "SIG_DFL"))
        for number in (signal.SIGINT, signal.SIGTERM):
            with self.subTest(signal=number.name), tempfile.TemporaryFile() as output:
                for name in STARTED:
                    (self.notes / name).unlink(missing_ok=True)
                with cleanup_engine.start([sys.executable, *COMMAND, "--workers", "2"], cwd=self.root, env=self.env, stdout=output, stderr=output) as run:
                    deadline = time.monotonic() + SECONDS
                    while not all((self.notes / name).is_file() and (self.notes / name).read_text() for name in STARTED):
                        self.assertIsNone(run.poll(), "the run ended before its module had started")
                        self.assertLess(time.monotonic(), deadline)
                        time.sleep(0.05)
                    run.send_signal(number)
                    self.assertEqual(128 + number, run.wait(timeout=SECONDS))
                self.assert_nothing_left()


if __name__ == "__main__":
    unittest.main()

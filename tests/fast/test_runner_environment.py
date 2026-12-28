"""The check of a runner checkout's environment against its lock file: ``ansible/roles/runner_checkout/library/runner_environment.py``.

The role skips the build of a finished folder only when this check finds the environment as the lock file made it. The slow test of the role
(``tests/slow/test_runner_checkout_role.py``) runs the module through the role.

Failure modes covered here:

- An environment whose interpreter is missing, does not run or is another version passes, so a folder with a broken environment is kept.
- A package that the lock file does not pin is installed, or a pin is not installed or is another version, and the folder is kept.
- A pin with an environment marker is read as always required, so a build that was right on this platform is rebuilt for ever, or as never required, so that
  a package that the marker requires here (``cffi`` on CPython) is missing and the folder is kept. The marker is evaluated for the folder's own interpreter.
- A program of the check that never ends holds the deploy, or is left running when the check gives up.
- A lock file name that leaves the folder is read.
"""

from __future__ import annotations

import hashlib
import importlib.util
import os
import re
import shutil
import sys
import tempfile
import time
import unittest
import venv
import zipfile
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

from scripts.process import run_command
from tests.fast import own_process
from tests.fast.ansible_paths import ROLES

LIBRARY = ROLES / "runner_checkout" / "library"
MODULE_UTILS = ROLES / "runner_checkout" / "module_utils"
VERSION = ".".join(str(part) for part in sys.version_info[:3])
LOCK = "requirements.txt"


def load_module() -> ModuleType:
    """The checker, with the role's own module utilities under ``ansible.module_utils``, as Ansible finds them when it runs a module of the role."""
    package = importlib.import_module("ansible.module_utils")
    if str(MODULE_UTILS) not in package.__path__:
        package.__path__.append(str(MODULE_UTILS))
    spec = importlib.util.spec_from_file_location("runner_environment", LIBRARY / "runner_environment.py")
    if spec is None or spec.loader is None:
        raise ImportError("runner_environment")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


environment_module: Any = load_module()


def add_distribution(folder: Path, name: str, version: str) -> None:
    """A package that ``importlib.metadata`` finds in the environment, with no code."""
    site = next((folder / ".venv" / "lib").glob("python*/site-packages"))
    info = site / f"{name.replace('-', '_')}-{version}.dist-info"
    info.mkdir()
    (info / "METADATA").write_text(f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n")


class Checkout(unittest.TestCase):
    template: Path

    @classmethod
    def setUpClass(cls) -> None:
        holder = tempfile.TemporaryDirectory(prefix="environment_template_")
        cls.addClassCleanup(holder.cleanup)
        cls.template = Path(holder.name) / "checkout"
        venv.create(cls.template / ".venv", with_pip=True, symlinks=True)

    def setUp(self) -> None:
        self.base = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="environment_")))
        self.folder = self.base / "checkout"
        shutil.copytree(self.template, self.folder, symlinks=True)

    def lock(self, text: str) -> None:
        (self.folder / LOCK).write_text(text)

    def check(self, version: str = VERSION, deadline: int = 60) -> list[str]:
        found: list[str] = environment_module.problems(self.folder, version, [LOCK], deadline)
        return found


class VerdictTest(Checkout):
    def test_an_environment_that_holds_exactly_the_pins_is_intact_and_pip_is_not_counted(self) -> None:
        add_distribution(self.folder, "alpha-pkg", "1.0")
        add_distribution(self.folder, "pip", "99.0")
        self.lock("alpha-pkg==1.0 \\\n    --hash=sha256:" + "0" * 64 + "\n    # via -r requirements.in\n")
        self.assertEqual([], self.check())

    def test_a_pin_that_is_not_installed_an_extra_package_and_another_version_are_each_found_by_name(self) -> None:
        add_distribution(self.folder, "alpha-pkg", "1.0")
        add_distribution(self.folder, "extra-pkg", "2.0")
        add_distribution(self.folder, "beta", "3.0")
        self.lock("alpha-pkg==1.5 \\\n    --hash=sha256:00\ngamma[extra]==1.0 \\\n    --hash=sha256:11\nbeta==3.0 \\\n    --hash=sha256:22\n")
        self.assertEqual(
            [
                "another version than the lock files: alpha-pkg",
                "installed but not in the lock files: extra-pkg",
                "in the lock files but not installed: gamma",
            ],
            self.check(),
        )

    def test_a_pin_whose_marker_is_true_for_the_interpreter_is_required_and_is_checked_by_version(self) -> None:
        self.lock("cffi==2.1.1 ; platform_python_implementation == 'CPython' \\\n    --hash=sha256:00\n")
        self.assertEqual(["in the lock files but not installed: cffi"], self.check(), "absent: the marker is true on CPython, so cffi is required")
        add_distribution(self.folder, "cffi", "2.0.0")
        self.assertEqual(["another version than the lock files: cffi"], self.check())
        shutil.rmtree(next((self.folder / ".venv" / "lib").glob("python*/site-packages")) / "cffi-2.0.0.dist-info")
        add_distribution(self.folder, "cffi", "2.1.1")
        self.assertEqual([], self.check())

    def test_a_pin_whose_marker_is_false_for_the_interpreter_may_be_absent_and_is_not_one_of_the_pins_when_it_is_installed(self) -> None:
        self.lock("cffi==2.1.1 ; platform_python_implementation != 'CPython' \\\n    --hash=sha256:00\n")
        self.assertEqual([], self.check(), "absent: the marker is false here, so pip would not install it")
        add_distribution(self.folder, "cffi", "2.1.1")
        self.assertEqual(["installed but not in the lock files: cffi"], self.check())

    def test_markers_are_evaluated_with_the_interpreters_own_values_and_each_of_two_pins_of_one_name_counts_only_where_its_marker_is_true(self) -> None:
        self.lock(
            "both==1.0 ; python_version < '3' \\\n    --hash=sha256:00\n"
            "both==2.0 ; python_version >= '3' and sys_platform != 'no-such-platform' \\\n    --hash=sha256:11\n"
            "other==1.0 ; implementation_name == 'cpython' and os_name != 'no-such-os' \\\n    --hash=sha256:22\n"
        )
        add_distribution(self.folder, "both", "2.0")
        self.assertEqual(["in the lock files but not installed: other"], self.check())
        shutil.rmtree(next((self.folder / ".venv" / "lib").glob("python*/site-packages")) / "both-2.0.dist-info")
        add_distribution(self.folder, "both", "1.0")
        add_distribution(self.folder, "other", "1.0")
        self.assertEqual(["another version than the lock files: both"], self.check())

    def test_a_marker_that_cannot_be_read_is_a_problem_of_the_environment_check_and_not_a_pass(self) -> None:
        self.lock("odd==1.0 ; not a marker at all \\\n    --hash=sha256:00\n")
        self.assertEqual(["the environment's installed packages or the lock files' markers cannot be read"], self.check())

    def test_names_are_compared_in_the_form_that_pip_compares(self) -> None:
        add_distribution(self.folder, "Typing_Extensions", "4.0")
        self.lock("typing.extensions==4.0 \\\n    --hash=sha256:00\n")
        self.assertEqual([], self.check())

    def test_the_problems_are_at_most_twenty_with_a_count_of_the_rest_and_never_a_file_content(self) -> None:
        self.lock("".join(f"pkg{number:02}==1.0 \\\n    --hash=sha256:00\n" for number in range(30)))
        found = self.check()
        self.assertEqual(21, len(found))
        self.assertEqual("and 10 more", found[-1])


class InlineOptionTest(Checkout):
    """A lock line that carries pip's options on the line itself, as pip accepts it: the options are not a part of the environment marker."""

    def wheel(self) -> str:
        """One tiny wheel in ``wheels/``; returns its SHA-256."""
        path = self.base / "wheels" / "runner_probe-1.0-py3-none-any.whl"
        path.parent.mkdir()
        with zipfile.ZipFile(path, "w") as wheel:
            wheel.writestr("runner_probe.py", "VALUE = 1\n")
            wheel.writestr("runner_probe-1.0.dist-info/METADATA", "Metadata-Version: 2.1\nName: runner-probe\nVersion: 1.0\n")
            wheel.writestr("runner_probe-1.0.dist-info/WHEEL", "Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n")
            wheel.writestr("runner_probe-1.0.dist-info/RECORD", "")
        return hashlib.sha256(path.read_bytes()).hexdigest()

    def pip_would_install(self) -> str:
        environment = {"PATH": os.environ["PATH"], "HOME": str(self.base), "PIP_CONFIG_FILE": os.devnull}
        arguments = ["-m", "pip", "install", "--dry-run", "--require-hashes", "--no-index", "--no-cache-dir", "--disable-pip-version-check"]
        arguments += ["--find-links", str(self.base / "wheels"), "--requirement", str(self.folder / LOCK)]
        result = run_command(str(self.folder / ".venv" / "bin" / "python"), arguments, env=environment, timeout=120)
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)
        return str(result.stdout)

    def test_a_line_that_pip_accepts_with_its_hash_on_the_line_is_read_by_its_marker_alone(self) -> None:
        digest = self.wheel()
        lines = {
            "one line": f"runner-probe==1.0 ; python_version >= '3' --hash=sha256:{digest}\n",
            "two hashes, one on a continuation line": f"runner-probe==1.0 ; python_version >= '3' --hash=sha256:{digest} \\\n    --hash=sha256:{'0' * 64}\n",
            "a comment after the hash": f"runner-probe==1.0 ; python_version >= '3' --hash=sha256:{digest}  # via -r requirements.in\n",
            "a comment after the marker": f"runner-probe==1.0 ; python_version >= '3'  # a note\n    # --hash=sha256:{digest}\n",
        }
        for name, text in lines.items():
            with self.subTest(case=name):
                self.lock(text)
                if name != "a comment after the marker":
                    self.assertIn("Would install runner-probe-1.0", self.pip_would_install())
                self.assertEqual(["in the lock files but not installed: runner-probe"], self.check())
        self.lock(lines["one line"])
        add_distribution(self.folder, "runner-probe", "1.0")
        self.assertEqual([], self.check())

    def test_a_false_marker_with_its_hash_on_the_line_requires_nothing_and_pip_agrees(self) -> None:
        digest = self.wheel()
        self.lock(f"runner-probe==1.0 ; python_version < '3' --hash=sha256:{digest}\n")
        self.assertNotIn("Would install", self.pip_would_install())
        self.assertEqual([], self.check())


class Overrun:
    """The waits of one check whose program never ends: the limits it gave its waits, the time its deadline's wait began, the time of the kill and the time the
    check failed."""

    began = killed = failed = 0.0

    def __init__(self) -> None:
        self.limits: list[tuple[str, float | None]] = []


class InterpreterTest(Checkout):
    def test_a_missing_interpreter_another_version_and_an_interpreter_that_fails_are_problems_and_not_errors(self) -> None:
        self.lock("alpha==1.0 \\\n    --hash=sha256:00\n")
        self.assertEqual(["the environment's interpreter does not run or is not the pinned version"], self.check("3.0.0"))
        python = self.folder / ".venv" / "bin" / "python"
        python.unlink()
        python.write_text("#!/bin/sh\nexit 3\n")
        python.chmod(0o755)
        self.assertEqual(["the environment's interpreter does not run or is not the pinned version"], self.check())
        python.unlink()
        self.assertEqual(["the environment's interpreter is not there"], self.check())

    def leftovers(self) -> own_process.Leftovers:
        """The release file of the leftovers that a stand-in interpreter starts, in a folder outside the checked folder. The leftovers end by themselves when
        the case releases them at its end, and the case then waits until the sessions that they run in are empty: no process is signalled."""
        folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        found = own_process.Leftovers(folder)
        self.addCleanup(self.release, found, folder / "own_ids.txt")
        return found

    def release(self, found: own_process.Leftovers, ids: Path) -> None:
        """The first line of the file is the stand-in program's own ID, which is its session, and the second line the ID of its leftover."""
        if ids.exists():
            found.expect(int(ids.read_text().split()[0]))
        self.assertTrue(found.end(), "a leftover of the case did not end after its release")

    def test_an_interpreter_that_never_ends_fails_the_check_at_its_deadline_and_a_child_of_it_is_named_as_possibly_left(self) -> None:
        found = self.leftovers()
        own = found.release.parent / "own_ids.txt"
        python = self.folder / ".venv" / "bin" / "python"
        python.unlink()
        leftover = f"({own_process.wait_for_release_shell('RELEASE')}) </dev/null >/dev/null 2>&1 &"
        python.write_text(f"#!/bin/sh\n{leftover}\necho $$ $! > '{own}.part' && mv '{own}.part' '{own}'\nwait\n")
        python.chmod(0o755)
        self.lock("alpha==1.0 \\\n    --hash=sha256:00\n")
        with (
            mock.patch.dict(os.environ, {"RELEASE": str(found.release)}),
            self.assertRaisesRegex(environment_module.EnvironmentCheckError, "did not finish within 1 seconds and a process of it may be left"),
        ):
            self.check(deadline=1)
        self.assertTrue(own_process.alive(int(own.read_text().split()[1])), "the engine signals the program it started and never the program's child")

    def test_a_child_that_leaves_the_session_is_outside_the_check_and_does_not_hold_it_past_its_deadline(self) -> None:
        """The known limit of the session criterion: a child that started a session of its own is not seen, so it is not waited for or signalled."""
        python = self.folder / ".venv" / "bin" / "python"
        self.lock("alpha==1.0 \\\n    --hash=sha256:00\n")
        # On a busy computer the first deadline can pass before the child has a session of its own: then the check stops it, and a longer deadline follows. Each
        # round has its own files, so the case also releases a child that was late and waits for its session.
        for deadline in (1, 5, 25):
            found = self.leftovers()
            own = found.release.parent / "own_ids.txt"
            waits = own_process.wait_for_release_python(found.release)
            child = f"import os, sys; os.setsid(); open(sys.argv[1], 'a').write(str(os.getsid(0)) + chr(10))\n{waits}"
            python.unlink()
            python.write_text(f"#!/bin/sh\n'{sys.executable}' -c \"{child}\" '{own}' &\nwait\n")
            python.chmod(0o755)
            started = time.monotonic()
            with self.assertRaisesRegex(environment_module.EnvironmentCheckError, f"did not finish within {deadline} seconds and was stopped"):
                self.check(deadline=deadline)
            self.assertLess(time.monotonic() - started, deadline + 14, "the check waited for a process outside its session")
            if own.exists() and own.read_text().endswith("\n"):
                break
        self.assertTrue(own_process.alive(int(own.read_text().split()[0])), "the check does not signal the child that left the session")

    def test_an_interpreter_with_no_child_that_never_ends_fails_the_check_at_its_deadline_and_is_stopped(self) -> None:
        python = self.folder / ".venv" / "bin" / "python"
        python.unlink()
        python.write_text("#!/bin/sh\nexec sleep 7002\n")
        python.chmod(0o755)
        self.lock("alpha==1.0 \\\n    --hash=sha256:00\n")
        with self.assertRaisesRegex(environment_module.EnvironmentCheckError, "did not finish within 1 seconds and was stopped"):
            self.check(deadline=1)

    def test_a_lock_file_that_leaves_the_folder_or_pins_nothing_is_an_error(self) -> None:
        for names in (["../requirements.txt"], ["/etc/passwd"], ["a b"]):
            with self.subTest(names=names), self.assertRaisesRegex(environment_module.EnvironmentCheckError, "plain relative path"):
                environment_module.problems(self.folder, VERSION, names, 5)
        self.lock("# nothing is pinned\n")
        with self.assertRaisesRegex(environment_module.EnvironmentCheckError, "pin no requirement"):
            self.check()


class NormalExitTest(unittest.TestCase):
    """A program of the check that ends by itself while a helper of its run still runs is not a pass (finding 4 of the review of Dec 8 2026)."""

    def test_a_program_that_exits_while_its_helper_runs_fails_the_check_and_the_helper_is_not_signalled(self) -> None:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="environment_helper_")))
        found = own_process.Leftovers(folder)
        own = folder / "own_ids.txt"
        self.addCleanup(self.release, found, own)
        shell = f'({own_process.wait_for_release_shell("RELEASE")}) </dev/null >/dev/null 2>&1 & echo "$$ $!" > "$1"; echo "Python 1"; exit 0'
        with (
            mock.patch.dict(os.environ, {"RELEASE": str(found.release)}),
            mock.patch.object(environment_module, "STOP_SECONDS", 0.25),
            self.assertRaisesRegex(environment_module.EnvironmentCheckError, "a process of its run may be left"),
        ):
            environment_module.run_bounded(["/bin/sh", "-c", shell, "sh", str(own)], 5)
        self.assertTrue(own_process.alive(int(own.read_text().split()[1])), "the check does not signal the helper")

    def release(self, found: own_process.Leftovers, ids: Path) -> None:
        """The first number of the file is the program's own ID, which is its session."""
        if ids.exists():
            found.expect(int(ids.read_text().split()[0]))
        self.assertTrue(found.end(), "a leftover of the case did not end after its release")

    def test_a_program_that_exits_with_no_helper_still_passes_with_its_output(self) -> None:
        self.assertEqual((0, "Python 1\n"), environment_module.run_bounded(["/bin/sh", "-c", "echo 'Python 1'"], 5))


class FormTest(unittest.TestCase):
    def test_the_module_is_plain_standard_library_for_the_hosts_python_and_has_the_one_state_check(self) -> None:
        text = (LIBRARY / "runner_environment.py").read_text()
        self.assertIn('"check"', text)
        imports = {name.split(".")[0] for name in re.findall(r"(?m)^(?:from|import) ([a-z_.]+)", text)}
        self.assertLessEqual(imports, {"__future__", "json", "os", "re", "subprocess", "sys", "pathlib", "typing", "ansible"})
        self.assertNotIn("packaging", imports, "the markers are evaluated by the folder's own interpreter: the host's Python needs no package")
        self.assertTrue(os.path.isfile(LIBRARY / "runner_environment.py"))


if __name__ == "__main__":
    unittest.main()

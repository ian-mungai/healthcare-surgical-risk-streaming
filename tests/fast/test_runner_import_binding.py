"""Placement refuses, before SSH, an import that would fail where a probe or a runner runs: a name that exists only where ``typing.TYPE_CHECKING`` is true,
and a ``from`` import of another probe on an import cycle. An import and a branch that run are read as before. Each refused case is also imported by Python
itself, which must fail in the same way."""

from __future__ import annotations

import sys
import unittest
from collections.abc import Mapping, Sequence

from scripts.infra.host import HostError
from scripts.process import run_command
from tests.fast.test_runner_place import PROBE_FOLDER, Host, ProbeFolderCase

TYPED = "from typing import TYPE_CHECKING\n"
# Each text binds ``hidden`` only where TYPE_CHECKING is true, so only a type checker reads it.
ONLY_TYPED = (
    f"{TYPED}if TYPE_CHECKING:\n    hidden = 1\n",
    f"{TYPED}if TYPE_CHECKING:\n    from json import dumps as hidden\n",
    f"{TYPED}if TYPE_CHECKING:\n    import json as hidden\n",
    f"{TYPED}if TYPE_CHECKING:\n    def hidden():\n        pass\n",
    f"{TYPED}if TYPE_CHECKING:\n    class hidden:\n        pass\n",
    f"{TYPED}try:\n    if TYPE_CHECKING:\n        hidden = 1\nfinally:\n    pass\n",
    f"{TYPED}if TYPE_CHECKING and len('x'):\n    hidden = 1\n",
    f"{TYPED}if not TYPE_CHECKING:\n    pass\nelse:\n    hidden = 1\n",
    f"{TYPED}while TYPE_CHECKING:\n    hidden = 1\n",
    "from typing import TYPE_CHECKING as CHECKING\nif CHECKING:\n    hidden = 1\n",
    "import typing\nif typing.TYPE_CHECKING:\n    hidden = 1\n",
)
# Each text binds ``hidden`` where it runs.
BOUND_WHERE_IT_RUNS = (
    f"{TYPED}if TYPE_CHECKING:\n    pass\nelse:\n    hidden = 1\n",
    f"{TYPED}if not TYPE_CHECKING:\n    hidden = 1\n",
    f"{TYPED}if TYPE_CHECKING or len('x'):\n    hidden = 1\n",
    f"{TYPED}if not (TYPE_CHECKING and len('x')):\n    hidden = 1\n",
)
TRY_FINALLY = "try:\n    from batch_oracle import hidden\nfinally:\n    pass\n__all__ = ['hidden']\n"


class ImportBindingTest(ProbeFolderCase):
    def probes(self, texts: Mapping[str, str]) -> list[str]:
        return [self.probe(f"{module}.py", text) for module, text in texts.items()]

    def refused(self, names: Sequence[str]) -> str:
        """What the placement printed when it refused the files and sent nothing."""
        self.shown.seek(0)
        self.shown.truncate(0)
        host = Host()
        with self.assertRaisesRegex(HostError, "the runner checkout would not hold"):
            self.place(host, names)
        self.assertEqual([], host.calls, "nothing is sent")
        return self.shown.getvalue()

    def placed(self, names: Sequence[str]) -> None:
        self.assertEqual(len(names), len(self.place(Host(), names).placed))

    def python(self, module: str) -> tuple[int, str]:
        """Python's own import of a probe, from the probe folder with the repository behind it, as the images run it."""
        code = f"import sys; sys.path[:0] = ['.', '../../..']; import {module}"
        result = run_command(sys.executable, ["-I", "-B", "-c", code], cwd=self.repo / PROBE_FOLDER, timeout=30)
        return result.returncode, result.stderr

    def assert_python_refuses_the_import(self, module: str) -> None:
        code, errors = self.python(module)
        self.assertNotEqual(0, code)
        self.assertIn("ImportError: cannot import name", errors)

    def assert_python_imports(self, module: str) -> None:
        self.assertEqual((0, ""), self.python(module))

    def repository_module(self, name: str, text: str) -> None:
        (self.repo / "scripts" / f"{name}.py").write_text(text)
        self.commit_files(f"scripts/{name}.py")

    def test_a_name_that_a_probe_binds_only_for_a_type_checker_cannot_be_taken_from_it(self) -> None:
        for text in ONLY_TYPED:
            for taken in ("from batch_oracle import hidden\n", "def later():\n    from batch_oracle import hidden\n"):
                with self.subTest(text=text, taken=taken):
                    names = self.probes({"batch_oracle": text, "user_probe": taken})
                    self.assertIn(f"{names[1]}: the probe batch_oracle has no name hidden at its top level\n", self.refused(names))
        self.probes({"batch_oracle": ONLY_TYPED[0], "user_probe": "from batch_oracle import hidden\n"})
        self.assert_python_refuses_the_import("user_probe")

    def test_a_name_that_a_probe_binds_in_the_branch_that_runs_can_be_taken_from_it(self) -> None:
        for text in BOUND_WHERE_IT_RUNS:
            with self.subTest(text=text):
                self.placed(self.probes({"batch_oracle": text, "user_probe": "from batch_oracle import hidden\n"}))
                self.assert_python_imports("user_probe")

    def test_a_listed_name_taken_through_try_and_finally_from_a_probe_that_only_types_it_is_refused(self) -> None:
        names = self.probes({"batch_oracle": ONLY_TYPED[0], "batch_helper": TRY_FINALLY, "user_probe": "from batch_helper import hidden\n"})
        shown = self.refused(names)
        self.assertIn(f"{names[1]}: the probe batch_oracle has no name hidden at its top level\n", shown)
        self.assert_python_refuses_the_import("user_probe")

    def test_a_name_that_a_probe_takes_through_try_and_finally_only_for_a_type_checker_is_not_passed_on(self) -> None:
        middle = f"{TYPED}try:\n    if TYPE_CHECKING:\n        from batch_oracle import hidden\nfinally:\n    pass\n"
        names = self.probes({"batch_oracle": "hidden = 1\n", "batch_middle": middle, "user_probe": "from batch_middle import hidden\n"})
        self.assertIn(f"{names[2]}: the probe batch_middle has no name hidden at its top level\n", self.refused(names))
        self.assert_python_refuses_the_import("user_probe")

    def test_a_listed_name_taken_by_a_nested_import_from_a_probe_that_does_not_bind_it_unconditionally_is_refused(self) -> None:
        oracle = "if len('') > 0:\n    hidden = 1\n"
        for helper_text in (
            TRY_FINALLY,
            "try:\n    pass\nfinally:\n    from batch_oracle import hidden\n__all__ = ['hidden']\n",
            "if len('x'):\n    from batch_oracle import hidden\n__all__ = ['hidden']\n",
            "with open(__file__):\n    from batch_oracle import hidden\n__all__ = ['hidden']\n",
        ):
            with self.subTest(helper=helper_text):
                names = self.probes({"batch_oracle": oracle, "batch_helper": helper_text, "user_probe": "from batch_helper import hidden\n"})
                self.assertIn(f"{names[1]}: entry 1 of its __all__ is taken from the probe batch_oracle, which is not shown", self.refused(names))
                self.assert_python_refuses_the_import("user_probe")

    def test_a_listed_name_taken_through_try_and_finally_from_a_probe_that_binds_it_is_accepted(self) -> None:
        self.placed(self.probes({"batch_oracle": "hidden = 1\n", "batch_helper": TRY_FINALLY, "user_probe": "from batch_helper import hidden\n"}))
        self.assert_python_imports("user_probe")

    def test_a_repository_module_cannot_supply_a_name_that_it_binds_only_for_a_type_checker(self) -> None:
        self.repository_module("typed_only", f"{TYPED}if TYPE_CHECKING:\n    hidden = 1\n\n    def __getattr__(name):\n        return name\n")
        missing = "scripts.typed_only has no name hidden and no submodule of that name\n"
        names = self.probes({"batch_helper": "from scripts.typed_only import hidden\n__all__ = ['hidden']\n"})
        self.assertIn(f"{names[0]}: {missing}", self.refused(names))
        self.assert_python_refuses_the_import("batch_helper")
        self.write("host_takes", "from scripts.typed_only import hidden\n")
        self.assertIn(f"tests/e2e/host_takes.py: {missing}", self.refused(["tests/e2e/host_takes.py"]))

    def test_a_star_of_a_repository_module_passes_on_no_name_that_only_a_type_checker_reads(self) -> None:
        self.repository_module("typed_only", f"{TYPED}if TYPE_CHECKING:\n    hidden = 1\n")
        helper = "from scripts.typed_only import *\n__all__ = ['hidden']\n"
        names = self.probes({"batch_helper": helper, "user_probe": "from batch_helper import *\n"})
        self.assertIn("entry 1 of its __all__ is not bound by an unconditional top-level", self.refused(names))
        self.assertNotEqual(0, self.python("user_probe")[0])
        names = self.probes({"batch_helper": "from scripts.typed_only import *\n", "user_probe": "from batch_helper import hidden\n"})
        self.assertIn(f"{names[1]}: the probe batch_helper has no name hidden at its top level\n", self.refused(names))
        self.assert_python_refuses_the_import("user_probe")

    def test_a_from_import_of_a_probe_on_an_import_cycle_is_refused(self) -> None:
        for texts in (
            {"batch_oracle": "from batch_helper import SECOND\nFIRST = 1\n", "batch_helper": "from batch_oracle import FIRST\nSECOND = 2\n"},
            {"batch_oracle": "import batch_helper\nFIRST = 1\n", "batch_helper": "from batch_oracle import FIRST\n"},
            {"batch_oracle": "from batch_oracle import FIRST\nFIRST = 1\n"},
            {
                "batch_oracle": "from batch_middle import SECOND\nFIRST = 1\n",
                "batch_middle": "from batch_helper import THIRD\nSECOND = 2\n",
                "batch_helper": "from batch_oracle import FIRST as renamed\nTHIRD = 3\n",
            },
            {"batch_oracle": "import batch_helper\nFIRST = 1\n", "batch_helper": "try:\n    from batch_oracle import FIRST\nfinally:\n    pass\n"},
        ):
            with self.subTest(texts=texts):
                shown = self.refused(self.probes(texts))
                last = f"{PROBE_FOLDER}/{list(texts)[-1]}.py"
                self.assertIn(f"{last}: a from import of the probe batch_oracle is refused: it is on an import cycle among the probes\n", shown)
                self.assertNotIn("FIRST", shown)
                self.assert_python_refuses_the_import("batch_oracle")

    def test_a_cycle_that_only_a_type_checker_reads_is_no_cycle(self) -> None:
        typed_back = f"{TYPED}if TYPE_CHECKING:\n    from batch_oracle import FIRST\nSECOND = 2\n"
        for back in (typed_back, f"{TYPED}if TYPE_CHECKING:\n    import batch_oracle\nSECOND = 2\n"):
            with self.subTest(back=back):
                self.placed(self.probes({"batch_oracle": "from batch_helper import SECOND\nFIRST = 1\n", "batch_helper": back}))
                self.assert_python_imports("batch_oracle")
                self.assert_python_imports("batch_helper")

    def test_probes_that_import_each_other_without_a_from_import_are_accepted(self) -> None:
        self.placed(self.probes({"batch_oracle": "import batch_helper\nFIRST = 1\n", "batch_helper": "import batch_oracle\nSECOND = 2\n"}))
        self.assert_python_imports("batch_oracle")

    def test_an_import_for_a_type_checker_may_take_a_typed_name_but_not_one_that_nothing_binds(self) -> None:
        self.repository_module("typed_only", f"{TYPED}if TYPE_CHECKING:\n    hidden = 1\n")
        self.repository_module("typed_star", "from scripts.typed_only import *\n")
        lines = ("from batch_oracle import hidden", "from scripts.typed_only import hidden as other", "from scripts.typed_star import hidden as third")
        takes = f"{TYPED}if TYPE_CHECKING:\n" + "".join(f"    {line}\n" for line in lines)
        self.placed(self.probes({"batch_oracle": ONLY_TYPED[0], "user_probe": takes}))
        self.assert_python_imports("user_probe")
        names = self.probes({"batch_oracle": ONLY_TYPED[0], "user_probe": f"{TYPED}if TYPE_CHECKING:\n    from batch_oracle import nowhere\n"})
        self.assertIn(f"{names[1]}: the probe batch_oracle has no name nowhere at its top level\n", self.refused(names))


if __name__ == "__main__":
    unittest.main()

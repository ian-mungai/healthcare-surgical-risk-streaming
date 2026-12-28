"""A test module runs all of its tests when it is run directly: nothing is defined after its ``if __name__ == "__main__":`` block.

``unittest.main()`` collects the classes that exist when it is called and then exits, so a class or a function below the block is never defined in a direct
run (``python -m tests.fast.<module>``): its tests are skipped and the run still says OK. Discovery imports the module and does not show the gap.
"""

from __future__ import annotations

import ast
import unittest
from pathlib import Path

TESTS = Path(__file__).resolve().parents[1]


def is_main_guard(node: ast.stmt) -> bool:
    if not (isinstance(node, ast.If) and isinstance(node.test, ast.Compare) and len(node.test.ops) == 1 and isinstance(node.test.ops[0], ast.Eq)):
        return False
    sides = (node.test.left, node.test.comparators[0])
    return any(isinstance(side, ast.Name) and side.id == "__name__" for side in sides) and any(
        isinstance(side, ast.Constant) and side.value == "__main__" for side in sides
    )


class MainGuardTest(unittest.TestCase):
    maxDiff = None

    def test_no_test_module_defines_a_class_or_a_function_after_its_main_guard(self) -> None:
        guarded: set[Path] = set()
        late: list[str] = []
        for path in sorted(TESTS.rglob("*.py")):
            body = ast.parse(path.read_bytes()).body
            first = next((index for index, node in enumerate(body) if is_main_guard(node)), None)
            if first is None:
                continue
            guarded.add(path)
            late.extend(
                f"{path.relative_to(TESTS.parent)}:{node.lineno}: {node.name}"
                for statement in body[first + 1 :]
                for node in ast.walk(statement)
                if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
            )
        self.assertIn(Path(__file__).resolve(), guarded, "the scan does not see this module's own guard")
        self.assertTrue(any(path.parent.name == "slow" for path in guarded), "the scan does not reach tests/slow")
        self.assertEqual([], late, "move the main guard to the end of the module: a direct run skips what is defined after it")


if __name__ == "__main__":
    unittest.main()

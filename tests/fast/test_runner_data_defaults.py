"""No runner under ``tests/e2e/`` names a path in an agent scratch folder or a temporary folder as a default.

A runner that defaults its pinned public inputs to a scratch folder of an old agent session works on one computer on one day: the folder is empty or gone on
the VM and on the home server. The pinned inputs come from the one data cache (``tests/fast/data_cache.py``).

Failure modes covered here (written before the code):

- A string constant of a runner (also a part of an f-string) is a path under ``/tmp``, ``/var/tmp`` or ``/var/folders`` (also behind ``/private``), holds an
  agent session folder (``claude-<digits>``) or has a ``scratchpad`` folder as one of its parts, with or without a leading ``/``. A docstring that names such a
  folder is not a default and is not read.
- A path built from parts, as ``Path("/") / "tmp" / "x"``, ``Path("/", "tmp")``, ``os.path.join(os.sep, "tmp")`` or ``Path("/").joinpath("tmp")``, is read as
  the one path that its constant leading parts make, so that no split of the text hides it.
- A ``..`` hides the place, as ``Path("/var/log") / ".." / ".." / "tmp"`` or ``"/srv/../tmp/x"``. Each path, a constant or built from parts, is read after
  ``posixpath.normpath`` (text only, nothing on disk is read), so ``..`` takes its parent away before the match, and a path that ``..`` leads out of such a
  place is not found.
- A runner that still has such a default is excused only by the exact text of that default in that file (a hash of the text, so that no path is written here),
  never by the file's name alone: a new default in a listed file, and the same text in another file, are found.
- An excuse for a default that the runner no longer has stays in the list, so the list shrinks to nothing when the joins are done.

Not covered: a path built from parts of which the first is not a constant (``SCRATCH / "x"`` is read by its constant parts only), and a runner that is not on
this machine (the untracked runners are Git-ignored). ``RUNNER_SCAN_FOLDER`` names another folder of runners (a frozen copy, for one) for the scan.
"""

from __future__ import annotations

import ast
import hashlib
import os
import posixpath
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from tests.fast.runner_import import E2E

FORBIDDEN = re.compile(r"^(/private)?/(tmp|var/tmp|var/folders)(/|$)|claude-[0-9]+|(^|/)scratchpad(/|$)")
PATH_BUILDERS = frozenset({"Path", "PurePath", "PosixPath", "PurePosixPath", "join", "joinpath"})
# The defaults of the E1 lane that still hold a scratch path until the lane joins, by file (relative to the runner folder) and the SHA-256 of the text. Each
# entry leaves this list in the change that moves its runner to the data cache.
PENDING: dict[str, frozenset[str]] = {
    "signal_profile.py": frozenset(
        {
            "282c687f63b7bc4594b784aaa98632ee3b388c3348f0fda9636338f6504a00d2",
            "7c89499328f8abc5dd3947164fde3830a79ca0644eca71590b3ec762ccd48139",
            "8e1b462ebe182d231e5efb145bc91df7a2a141bae4ed5f8770c00c6fde723ebe",
        }
    ),
    "silver_cases.py": frozenset(
        {
            "6aa8f4d773011fee0860eb937c7603c2edd8f68cfe75df6e060c2a66f192ed10",
            "cccec26ffd807a5c7dd45679c5d0acbfedbe5aa6c3694c280e5c67e140b7459c",
            "e73fc5d7bcbcd48c7f6e94b8ddb1e21e4540790384c5f28d06930e7a6ab5c818",
        }
    ),
    "silver_hypotension.py": frozenset(
        {
            "7c89499328f8abc5dd3947164fde3830a79ca0644eca71590b3ec762ccd48139",
            "8e1b462ebe182d231e5efb145bc91df7a2a141bae4ed5f8770c00c6fde723ebe",
        }
    ),
    "silver_signals.py": frozenset(
        {
            "7c89499328f8abc5dd3947164fde3830a79ca0644eca71590b3ec762ccd48139",
            "8e1b462ebe182d231e5efb145bc91df7a2a141bae4ed5f8770c00c6fde723ebe",
        }
    ),
}

Finding = tuple[int, str]
# A temporary path made from its parts, so that no file of the repository holds one as text.
OLD_DEFAULT = os.path.join(os.sep, "var", "folders", "ab", "T", "old_default")


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def parts_of(node: ast.AST) -> list[str | None]:
    """The pieces of a path expression, in order: a string constant is itself, ``os.sep`` is ``/`` and anything else is None."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    if isinstance(node, ast.Attribute) and node.attr == "sep":
        return ["/"]
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
        return parts_of(node.left) + parts_of(node.right)
    if isinstance(node, ast.Call):
        name = node.func.attr if isinstance(node.func, ast.Attribute) else node.func.id if isinstance(node.func, ast.Name) else None
        if name in PATH_BUILDERS:
            inherited = parts_of(node.func.value) if name == "joinpath" and isinstance(node.func, ast.Attribute) else []
            return inherited + [piece for argument in node.args for piece in parts_of(argument)]
    return [None]


def assembled(parts: list[str | None]) -> str:
    """The path that the constant leading pieces make: a piece that starts with ``/`` starts again, as it does in a path join."""
    text = ""
    for part in parts:
        if part is None:
            break
        text = part if part.startswith("/") or not text else f"{text.rstrip('/')}/{part}"
    return re.sub("/+", "/", text)


def normalized(text: str) -> str:
    """The path with ``.`` and ``..`` resolved as text alone (no file system read): ``/srv/../tmp/x`` is ``/tmp/x``. An empty text stays empty."""
    return re.sub("^/+", "/", posixpath.normpath(text)) if text else text


def findings(source: str) -> set[Finding]:
    """The line and the text of every string constant, and of every path built from parts, that is a scratch or temporary path. A docstring is not read."""
    tree = ast.parse(source)
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef)
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
    }
    found: set[Finding] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings:
            text = node.value
        elif isinstance(node, ast.BinOp | ast.Call):
            text = assembled(parts_of(node))
        else:
            continue
        if FORBIDDEN.search(normalized(text)):
            found.add((node.lineno, text))
    return found


def default_lines(source: str) -> list[int]:
    return sorted({line for line, _ in findings(source)})


def runner_folder() -> Path:
    return Path(os.environ.get("RUNNER_SCAN_FOLDER") or E2E)


def found_in_runners() -> dict[str, set[Finding]]:
    """The runners of the folder that hold such a default, by path relative to the folder, with the line and text of each."""
    folder = runner_folder()
    found = {}
    for path in sorted(folder.rglob("*.py")):
        here = findings(path.read_text())
        if here:
            found[path.relative_to(folder).as_posix()] = here
    return found


def unexpected(found: dict[str, set[Finding]], excused: dict[str, frozenset[str]]) -> dict[str, list[int]]:
    """The lines, by file, of every default that is not excused by its exact text in that file."""
    result = {name: sorted({line for line, text in here if digest(text) not in excused.get(name, frozenset())}) for name, here in found.items()}
    return {name: lines for name, lines in result.items() if lines}


def stale(found: dict[str, set[Finding]], excused: dict[str, frozenset[str]], present: set[str]) -> list[str]:
    """The files whose excuse names a default that the file no longer has, for a file that is in the folder."""
    return sorted(name for name, digests in excused.items() if name in present and not digests <= {digest(text) for _, text in found.get(name, set())})


class Scan(unittest.TestCase):
    def test_a_scratch_or_temporary_path_in_code_is_found_by_its_line(self) -> None:
        planted = (
            'X = "/private/tmp/claude-501/-Users-someone-project/0d9503a9/scratchpad/landed_cache"\n',
            'import os\nX = os.environ.get("CACHE", "/tmp/cache")\n',
            f'from pathlib import Path\nX = Path("{os.path.join(os.sep, "var", "folders", "ab", "T", "cache")}")\n',
            'X = "/var/tmp/cache"\n',
            'ROOT = "/x"\nX = f"{ROOT}/0d9503a9/scratchpad/landed_cache"\n',
            'X = "home/claude-501/cache"\n',
            'def f():\n    return "/private/tmp/cache"\n',
            'X = "scratchpad/vitaldb"\n',
            'X = "scratchpad"\n',
            'X = "./scratchpad/vitaldb"\n',
            'from pathlib import Path\nX = Path("/") / "tmp" / "vitaldb"\n',
            'from pathlib import Path\nX = Path("/", "tmp", "vitaldb")\n',
            'from pathlib import Path\nX = Path("/").joinpath("tmp", "vitaldb")\n',
            'import os\nX = os.path.join("/", "tmp", "vitaldb")\n',
            'import os\nX = os.path.join(os.sep, "tmp", "vitaldb")\n',
            'from pathlib import Path\nX = Path("scratchpad") / "vitaldb"\n',
            'from pathlib import Path\nX = Path("/") / "private" / "tmp" / "vitaldb"\n',
            'from pathlib import Path\nX = Path("/") / "var" / "folders" / "ab"\n',
            'from pathlib import Path\nX = Path("/") / "tmp" / NAME\n',
            'from pathlib import Path\nDEFAULT = Path("/") / "tmp" / "data"\n',
            'from pathlib import Path\nX = Path("/var/log") / ".." / ".." / "tmp" / "vitaldb"\n',
            'X = "/srv/../tmp/vitaldb"\n',
            'from pathlib import Path\nX = Path("/srv/owner", "..", "..", "var", "tmp")\n',
            'X = "/srv/x/../../scratchpad/vitaldb"\n',
        )
        for source in planted:
            with self.subTest(source=source):
                self.assertEqual(1, len(default_lines(source)))

    def test_other_text_and_a_docstring_that_names_a_scratch_folder_are_not_found(self) -> None:
        clean = (
            'import tempfile\nX = tempfile.mkdtemp(prefix="run_")\n',
            'X = "/pinned/clinical_data.csv"\n',
            'X = "/result/result.json"\n',
            '"""The old default was /private/tmp/claude-501/x/scratchpad."""\nX = 1\n',
            'def f():\n    """Reads /tmp/x."""\n    return 1\n',
            'class C:\n    """In /tmp/x."""\n',
            'X = "tmpfs"\n',
            'X = "scratchpads"\n',
            'X = "/srv/owner/.cache/healthcare-surgical-risk-streaming/vitaldb"\n',
            'from pathlib import Path\nX = Path("/") / "srv" / "tmp_files"\n',
            'from pathlib import Path\nX = ROOT / "tmp" / "x"\n',
            'from pathlib import Path\nX = Path.home() / ".cache" / "vitaldb"\n',
            'import os\nX = os.path.join(ROOT, "x")\n',
            'X = "/var/folders/../../srv/data"\n',
        )
        for source in clean:
            with self.subTest(source=source):
                self.assertEqual([], default_lines(source))

    def test_a_default_is_excused_only_by_its_exact_text_in_its_exact_file(self) -> None:
        listed = OLD_DEFAULT
        found = {"silver_old.py": {(10, listed)}}
        excused = {"silver_old.py": frozenset({digest(listed)})}
        self.assertEqual({}, unexpected(found, excused))
        self.assertEqual({"silver_old.py": [11]}, unexpected({"silver_old.py": {(10, listed), (11, OLD_DEFAULT + "_new")}}, excused))
        self.assertEqual({"sub/silver_old.py": [10]}, unexpected({"sub/silver_old.py": {(10, listed)}}, excused))
        self.assertEqual({"silver_other.py": [10]}, unexpected({"silver_other.py": {(10, listed)}}, excused))
        self.assertEqual({"silver_old.py": [12]}, unexpected({"silver_old.py": {(12, listed + "/more")}}, excused))

    def test_an_excuse_for_a_default_that_the_file_no_longer_has_is_stale(self) -> None:
        listed = OLD_DEFAULT
        excused = {"silver_old.py": frozenset({digest(listed)})}
        self.assertEqual([], stale({"silver_old.py": {(10, listed)}}, excused, {"silver_old.py"}))
        self.assertEqual(["silver_old.py"], stale({}, excused, {"silver_old.py"}))
        self.assertEqual(["silver_old.py"], stale({"silver_old.py": {(10, OLD_DEFAULT + "_changed")}}, excused, {"silver_old.py"}))
        self.assertEqual([], stale({}, excused, set()))

    def test_a_listed_runner_that_adds_a_second_scratch_default_fails_through_the_real_scan(self) -> None:
        source = runner_folder() / "silver_cases.py"
        if not source.is_file():
            self.skipTest("the untracked runner is not on this machine")
        original = source.read_text()
        extras = ('EXTRA = Path("/") / "tmp" / "data"\n', 'EXTRA = "scratchpad/vitaldb"\n', 'EXTRA = Path("/", "tmp", "data")\n')
        with tempfile.TemporaryDirectory(prefix="scan_listed_") as folder:
            (Path(folder) / "silver_cases.py").write_text(original)
            with mock.patch.dict(os.environ, {"RUNNER_SCAN_FOLDER": folder}):
                self.assertEqual({}, unexpected(found_in_runners(), PENDING))
                for extra in extras:
                    with self.subTest(extra=extra):
                        (Path(folder) / "silver_cases.py").write_text(original + "\n" + extra)
                        left = unexpected(found_in_runners(), PENDING)
                        self.assertEqual(["silver_cases.py"], list(left))
                        self.assertEqual(1, len(left["silver_cases.py"]))


class Runners(unittest.TestCase):
    def test_no_runner_names_such_a_path_beyond_the_exact_excuses(self) -> None:
        self.assertEqual({}, unexpected(found_in_runners(), PENDING), "a runner names a scratch or temporary path: use tests/fast/data_cache.py")

    def test_an_excuse_for_a_default_that_a_runner_no_longer_has_leaves_the_list(self) -> None:
        folder = runner_folder()
        present = {name for name in PENDING if (folder / name).is_file()}
        self.assertEqual([], stale(found_in_runners(), PENDING, present), "remove the default from PENDING")


if __name__ == "__main__":
    unittest.main()

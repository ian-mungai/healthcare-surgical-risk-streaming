"""What a host command (``scripts/infra``) cannot see is never read as "nothing is there".

``Path.is_file``, ``is_dir``, ``exists`` and ``is_symlink`` answer no for a path that they cannot examine. A command then takes a record, a state or a
kept file in a folder that it may not enter for one that does not exist, and goes on from an older state or an empty record. The rule: only a path that
names nothing (``FileNotFoundError``, ``NotADirectoryError``) says no, and every other failure stops the command with its ``OSError``. The cases call each
reader with what it reads inside a folder that cannot be entered. A source scan fails on any use of the four methods in ``scripts/infra``.
"""

from __future__ import annotations

import ast
import json
import tempfile
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path

from scripts.infra import created, inventory, local_state, strict_reply, teardown, terraform_wrapper
from scripts.infra.local_state import LocalStateError
from scripts.project_config import ROOT

INFRA = ROOT / "scripts" / "infra"
LOOSE = ("is_file", "is_dir", "exists", "is_symlink", "lexists", "isfile", "isdir", "islink")
# ``Path.glob`` and ``Path.rglob`` give nothing for a folder that they cannot list.
LISTINGS = ("glob", "rglob")
STATE = json.dumps({"version": 4, "serial": 1, "lineage": "line", "resources": []})


def loose_presence(path: Path) -> Iterator[str]:
    """The place of each call in one file that asks ``pathlib`` or ``os.path`` whether something is there: a method of those names with no argument, a
    function of ``os.path``, and a listing by ``glob`` or ``rglob``."""
    for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute) or node.func.attr not in (*LOOSE, *LISTINGS):
            continue
        owner = node.func.value
        if not node.args or node.func.attr in LISTINGS or (isinstance(owner, ast.Attribute) and owner.attr == "path"):
            yield f"{path.name}:{node.lineno} {node.func.attr}"


class PresenceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.closed = self.folder / "closed"
        self.closed.mkdir()

    def close(self) -> None:
        self.closed.chmod(0)
        self.addCleanup(self.closed.chmod, 0o700)

    def test_only_a_path_that_names_nothing_says_no(self) -> None:
        (self.folder / "file").write_text("text")
        nothing = (self.folder / "missing", self.folder / "missing" / "below", self.folder / "file" / "below")
        for path in nothing:
            with self.subTest(path=path.relative_to(self.folder)):
                self.assertEqual((False, False, False), (strict_reply.is_file(path), strict_reply.is_folder(path), strict_reply.exists(path)))
        self.assertEqual(
            (True, False, True), tuple(check(self.folder / "file") for check in (strict_reply.is_file, strict_reply.is_folder, strict_reply.exists))
        )
        self.assertEqual((False, True, True), tuple(check(self.closed) for check in (strict_reply.is_file, strict_reply.is_folder, strict_reply.exists)))
        (self.closed / "file").write_text("text")
        self.close()
        for check in (strict_reply.is_file, strict_reply.is_folder, strict_reply.exists):
            with self.subTest(check=check.__name__), self.assertRaises(PermissionError):
                check(self.closed / "file")

    def test_each_reader_stops_on_a_folder_that_it_cannot_enter(self) -> None:
        """Review 3. Each of these answered "no file", "no record", "no earlier round" or "never used" before."""
        recovery = self.closed / local_state.RECOVERY_FOLDER
        recovery.mkdir()
        (recovery / "errored.20260101T000000Z.abcdef.tfstate").write_text(STATE)
        for name in (local_state.ERRORED_NAME, local_state.STATE_NAME, "progress.json", "record.json"):
            (self.closed / name).write_text(STATE)
        (self.closed / created.RECORD_FILE).write_text(json.dumps({"created": []}))
        readers: dict[str, Callable[[], object]] = {
            "the state that Terraform could not save": lambda: local_state.keep_errored(self.closed, self.folder / "state"),
            "the recovery folder": lambda: local_state.errored_problem(self.closed),
            "an earlier use of the state folder": lambda: local_state.prior_use(self.closed),
            "the resources of the state file": lambda: local_state.managed_identities(self.closed / local_state.STATE_NAME),
            "the creation record": lambda: created.record_at(self.closed, lambda: LocalStateError("not strict")),
            "a record of the run": lambda: inventory.read_record(self.closed / "record.json", "record", dict, None),
            "the progress of a teardown": lambda: teardown.read_progress(self.closed),
            "an approval file": lambda: teardown.read_bytes(self.closed / "record.json"),
            "a record of the teardown": lambda: teardown.read_json(self.closed / "record.json", "the record"),
            "the state file of a destroy": lambda: teardown.local_state_problem(self.closed / local_state.STATE_NAME, "0" * 64),
        }
        self.close()
        for label, read in readers.items():
            with self.subTest(label), self.assertRaises(PermissionError):
                read()
        self.assertEqual([], sorted(path.name for path in self.folder.iterdir() if path != self.closed))

    def test_a_folder_that_cannot_be_listed_is_no_folder_without_terraform_files(self) -> None:
        (self.closed / "main.tf").write_text("")
        self.assertEqual("main.tf", terraform_wrapper.configuration_files(self.closed)[0].name)
        self.closed.chmod(0o300)
        self.addCleanup(self.closed.chmod, 0o700)
        with self.assertRaises(PermissionError):
            terraform_wrapper.configuration_files(self.closed)


class SourceScanTest(unittest.TestCase):
    def test_no_module_of_the_host_commands_asks_pathlib_whether_something_is_there(self) -> None:
        found = [site for path in sorted(INFRA.glob("*.py")) for site in loose_presence(path)]
        self.assertEqual([], found, "ask scripts.infra.strict_reply (is_file, is_folder, exists, mode_at): what it cannot examine stops the command")

    def test_the_scan_sees_each_planted_form_and_passes_the_strict_ones(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            planted = Path(scratch) / "planted.py"
            planted.write_text(
                "import os\nfrom pathlib import Path\nfrom scripts.infra import strict_reply\n"
                "Path('a').is_file()\n(Path('a') / 'b').is_dir()\nPath('a').exists()\nPath('a').is_symlink()\n"
                "os.path.exists('a')\nos.path.isfile('a')\nos.path.lexists('a')\n"
                "Path('a').glob('*.tf')\nPath('a').rglob('*')\n"
                "strict_reply.is_file(Path('a'))\nstrict_reply.exists(Path('a'))\n"
            )
            expected = ["4 is_file", "5 is_dir", "6 exists", "7 is_symlink", "8 exists", "9 isfile", "10 lexists", "11 glob", "12 rglob"]
            self.assertEqual([f"planted.py:{site}" for site in expected], list(loose_presence(planted)))

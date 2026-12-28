"""No tracked file of the existing-machine deploy names the real machine or its login: the owner gives them as arguments, as the project does for Tailscale.

The scan reads the one extracted snapshot of the check run (``tests/fast/git_fixture.py``, ``staged_snapshot``): every file that the index holds (with
the index that a commit hook names), written byte for byte to a scratch folder, so no attribute rule changes what it reads and every tracked module that
the launcher can import is there. Which modules the launcher imports is Python's own answer (``tests/fast/import_probe.py``): Python, isolated from this
checkout with the snapshot first on its import path, imports the launcher and runs every import statement and every call of
``import_module`` or ``__import__`` of each file that it loads, so an untracked file can neither shadow a tracked module nor stop the scan, and a change
that is not staged is neither read nor followed until it is staged. This module imports no module of the launcher, so an untracked file that breaks the
launcher's imports cannot stop it while the tests are collected.

The scan reads only plain UTF-8 files, Python that compiles without a warning and YAML that loads. Every other form in the snapshot stops it with a
refusal that names the path and line and never the text (``tests/fast/scan_forms.py``): a symbolic link or submodule, a .gitattributes rule that changes a
file's text, two paths that differ only by case, a file that is not UTF-8 or holds a NUL byte, a module of the scope or of ``scripts/`` that does not
compile or whose compile warns, an import that Python does not complete (a module or a name that Python does not find, a module of the snapshot or an
installed one that does not compile), a use of an import function that the probe cannot replay (named as text or used as a value), a staged
top-level module named like a module of Python's own library, a YAML file that does not load and a mapping whose keys load as one key."""

from __future__ import annotations

import contextlib
import fnmatch
import hashlib
import importlib.machinery
import io
import json
import os
import re
import sys
import tempfile
import traceback
import unittest
import warnings
from collections.abc import Iterable, Sequence
from pathlib import Path
from unittest.mock import patch

from scripts.process import CompletedProcess, run_command
from tests.fast.git_fixture import ROOT, ScanRefusal, clean_git_env, git_in, listed_files, staged_tree, tracked_tree
from tests.fast.scan_forms import text_of, yaml_documents
from tests.fast.snapshot_gate import gate

# The SHA-256 of each real name that no tracked file of this deploy may hold (the owner gives them as arguments).
REAL_NAME_HASHES = {"a463b43a10c17b8dc9cae9c363bcab164d1cfbfb0876cd20b187e3f69d42a459", "71f5327327229660f838232094bfbd5d38ff1e6b6c6c0058c4a13c7492f7b3ff"}
LAUNCHER = "scripts/infra/vm_deploy.py"
# The deploy's files and folders and every test module of the deploy, fast or slow. A pattern matches as Git's pathspec and fnmatch match it.
DEPLOY_SCOPE = ("README.md", "ansible", "compose", "scripts/infra", "tests/fast/test_vm_*", "tests/slow/test_vm_*")
PLANTED = hashlib.sha256(b"plantedname").hexdigest()


def in_scope(name: str, entries: Sequence[str]) -> bool:
    return any(name == entry or name.startswith(f"{entry}/") or fnmatch.fnmatchcase(name, entry) for entry in entries)


def place_of(tree: Path, filename: str | None, fallback: str) -> str:
    return Path(filename).relative_to(tree).as_posix() if filename and Path(filename).is_relative_to(tree) else fallback


def compiled(tree: Path, name: str) -> None:
    """Compile the module ``name`` of ``tree`` as Python does on import. A module that does not compile, or whose compile warns, is refused by its path
    and line; the warning is kept, never printed, because it can quote the line."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        try:
            compile((tree / name).read_bytes(), str(tree / name), "exec", dont_inherit=True)
        except SyntaxError as error:
            raise ScanRefusal(f"{name}:{error.lineno}: Python that does not compile, which the scan does not read") from None
    if caught:
        raise ScanRefusal(f"{name}:{caught[0].lineno}: Python whose compile warns, which the scan does not read")


PROBE = Path(__file__).with_name("import_probe.py")
PROBE_SECONDS = 120


def standard_shadows(tree: Path) -> list[str]:
    """Each staged top-level module of ``tree`` (a module file, or a package folder with an initializer) whose name is a module of Python's own library
    (``sys.stdlib_module_names``): first on the import path, it would replace that module for every import, the probe's own included."""
    found = []
    for entry in sorted(tree.iterdir()):
        name = next((entry.name.removesuffix(suffix) for suffix in importlib.machinery.all_suffixes() if entry.is_file() and entry.name.endswith(suffix)), None)
        if entry.is_dir() and (entry / "__init__.py").is_file():
            name = entry.name
        if name in sys.stdlib_module_names:
            found.append(f"{entry.relative_to(tree).as_posix()}: a staged module named like a module of Python's own library, which would replace it")
    return found


def imported_files(tree: Path, start: str = LAUNCHER) -> list[str]:
    """``start`` and every file of ``tree`` that Python loads for it, by Python's own answer (``tests/fast/import_probe.py``): Python, run isolated from
    this checkout with the snapshot first on its import path and a scratch temporary folder, imports ``start`` and runs every import statement and
    every call of ``import_module`` or ``__import__`` of each file that it loads. The boundary gate and the refusal of a staged module named like a
    module of Python's own library run first. An import that Python does not complete, a module that does not compile or whose compile warns and a use
    of an import function that the probe cannot replay are refused by the file (or installed module) and line that Python names, with a fixed reason;
    Python's own messages are never shown."""
    gate(tree)
    if shadows := standard_shadows(tree):
        raise ScanRefusal("; ".join(shadows))
    search = [entry for entry in sys.path if entry and Path(entry).resolve() not in {ROOT, Path.cwd().resolve(), tree.resolve()}]
    with tempfile.TemporaryDirectory(prefix="import_probe_") as scratch:
        settings = {"AWS_PROFILE": "no-such-profile", "AWS_CONFIG_FILE": os.devnull, "AWS_SHARED_CREDENTIALS_FILE": os.devnull}
        result = run_command(
            sys.executable,
            ["-I", "-S", "-B", "-W", "error::SyntaxWarning", str(PROBE), str(tree.resolve()), start, *search],
            cwd=Path(scratch),
            env={"PATH": "/usr/bin:/bin", "HOME": scratch, "TMPDIR": scratch, **settings},
            timeout=PROBE_SECONDS,
        )
    try:
        answer = json.loads(result.stdout)
    except ValueError:
        answer = None
    if result.returncode != 0 or not isinstance(answer, dict) or len(answer) != 1 or not ({"loaded", "refused"} & set(answer)):
        raise ScanRefusal(f"{start}: Python stopped without an answer; its messages are not shown, because they can quote a file")
    if "refused" in answer:
        raise ScanRefusal(str(answer["refused"]))
    return [str(name) for name in answer["loaded"]]


def scope_files(tree: Path, entries: Sequence[str]) -> list[str]:
    """Every file of the snapshot ``tree`` in ``entries`` or among the modules that the launcher imports, relative to the snapshot. Every Python file of
    them and of ``scripts/`` is compiled (``compiled``), imported or not."""
    imported = set(imported_files(tree))
    names = {path.relative_to(tree).as_posix() for path in tree.rglob("*") if path.is_file()}
    scoped = sorted(name for name in names if name in imported or in_scope(name, entries))
    for name in sorted({*scoped, *(name for name in names if in_scope(name, ("scripts",)))}):
        if name.endswith(".py"):
            compiled(tree, name)
    return scoped


def name_locations(tree: Path, names: Iterable[str], hashes: Iterable[str]) -> list[str]:
    """``path:line`` of each line of the files ``names`` of ``tree`` that holds a word whose SHA-256 is in ``hashes``. The word itself is never part of
    the answer."""
    wanted = set(hashes)
    found: list[str] = []
    for name in names:
        data = (tree / name).read_bytes()
        text = text_of(name, data)
        if name.endswith((".yml", ".yaml")):
            yaml_documents(name, data)
        for number, line in enumerate(text.lower().splitlines(), start=1):
            if any(hashlib.sha256(word.encode()).hexdigest() in wanted for word in set(re.findall(r"[a-z0-9]+", line))):
                found.append(f"{name}:{number}")
    return found


def deploy_scope(base: Path = ROOT, entries: Sequence[str] = DEPLOY_SCOPE) -> set[str]:
    return set(scope_files(staged_tree(base), entries))


def launcher_imports(base: Path = ROOT) -> list[str]:
    return imported_files(staged_tree(base))


def scan(base: Path, entries: Sequence[str], hashes: Iterable[str]) -> list[str]:
    """Where the snapshot of ``base`` holds a word whose hash is in ``hashes``, in the scope of ``entries`` and the launcher's imports."""
    tree = staged_tree(base)
    return sorted(name_locations(tree, scope_files(tree, entries), hashes))


def repository(base: Path, staged: dict[str, str], unstaged: dict[str, str | None] | None = None) -> Path:
    """A repository at ``base`` whose index holds ``staged`` and whose work tree then holds ``unstaged`` over it (``None`` removes a file)."""
    for relative, text in staged.items():
        (base / relative).parent.mkdir(parents=True, exist_ok=True)
        (base / relative).write_text(text)
    git_in(base, "init", "--quiet")
    git_in(base, "add", "--", *staged)
    for relative, changed in (unstaged or {}).items():
        if changed is None:
            (base / relative).unlink()
        else:
            (base / relative).parent.mkdir(parents=True, exist_ok=True)
            (base / relative).write_text(changed)
    return base


def stage(base: Path, relative: str, text: str) -> None:
    """Stage ``text`` at ``relative`` in the index of ``base`` without writing the work tree, where two names that differ only by case can stand."""
    blob = run_command("git", ["hash-object", "-w", "--stdin"], cwd=base, env=clean_git_env(), timeout=60, check=True, input_text=text).stdout.strip()
    git_in(base, "update-index", "--add", "--cacheinfo", f"100644,{blob},{relative}")


def load_probe(base: Path) -> CompletedProcess[str]:
    """Import the module that holds ``NamesTest`` in a copy of the tests and scripts that the index of ``base`` holds, beside an untracked
    ``scripts/stack/heavy_inputs/__init__.py`` that is not valid Python, and print the modules of the launcher that it loaded. The list of test modules
    and their text come from that one copy of the index."""
    with tempfile.TemporaryDirectory() as scratch:
        copy = tracked_tree(base, Path(scratch), "scripts", "tests", "pyproject.toml")
        modules = sorted(path.relative_to(copy).as_posix() for path in (copy / "tests" / "fast").rglob("*.py"))
        holders = [name for name in modules if "\nclass NamesTest(" in (copy / name).read_text()]
        if len(holders) != 1:
            raise AssertionError(f"modules that hold NamesTest: {holders}")
        module = Path(holders[0]).with_suffix("").as_posix().replace("/", ".")
        probe = f"import sys\nimport {module}\nprint(sorted(name for name in sys.modules if name.startswith(('scripts.infra', 'scripts.stack'))))\n"
        git_in(copy, "init", "--quiet")
        (copy / "scripts" / "stack" / "heavy_inputs").mkdir()
        (copy / "scripts" / "stack" / "heavy_inputs" / "__init__.py").write_text("def (:\n")
        return run_command(sys.executable, ["-c", probe], cwd=copy, env=clean_git_env() | {"PYTHONDONTWRITEBYTECODE": "1"}, timeout=120)


PACKAGES = {"scripts/__init__.py": "", "scripts/infra/__init__.py": "", "scripts/stack/__init__.py": ""}
IMPORTS_HEAVY = "import scripts.stack.heavy_inputs\n"
LAUNCHER_ALONE = {**PACKAGES, LAUNCHER: "# a launcher that imports nothing\n"}


class NamesTest(unittest.TestCase):
    def test_the_scope_holds_every_file_of_the_deploy_and_each_test_module_of_it_fast_or_slow(self) -> None:
        scope = deploy_scope()
        for expected in (
            "README.md",
            "ansible/host.yml",
            "ansible/inventory_vm.yml",
            "ansible/roles/compose_stack/tasks/deploy.yml",
            "scripts/infra/vm_deploy.py",
            "tests/fast/test_vm_deploy.py",
            "tests/fast/test_vm_target_switches.py",
            "tests/slow/test_vm_deploy_ansible.py",
            "tests/slow/test_vm_deploy_probe.py",
            "tests/slow/test_vm_target_listing.py",
        ):
            self.assertIn(expected, scope)
        tracked = set(listed_files(ROOT, "--", "ansible", "tests/fast/test_vm_*", "tests/slow/test_vm_*"))
        self.assertTrue(tracked)
        self.assertLessEqual(tracked, scope)

    def test_the_scope_holds_each_module_that_the_launcher_imports_among_them_the_limits_that_the_deploy_reads(self) -> None:
        scope = deploy_scope()
        imported = launcher_imports()
        for expected in ("scripts/stack/heavy_inputs.py", "scripts/stack/limits.py", "scripts/process.py", "scripts/project_config.py"):
            self.assertIn(expected, imported)
        self.assertLessEqual(set(imported), scope)
        for package in ("scripts/__init__.py", "scripts/infra/__init__.py", "scripts/stack/__init__.py"):
            self.assertIn(package, imported)

    def test_a_relative_import_and_each_package_initializer_on_the_way_are_part_of_the_scope(self) -> None:
        files = {
            LAUNCHER: IMPORTS_HEAVY,
            "scripts/__init__.py": "# plantedname in the top package\n",
            "scripts/infra/__init__.py": "# plantedname in the launcher's package\n",
            "scripts/stack/__init__.py": "# plantedname in the package of the limits\n",
            "scripts/stack/heavy_inputs.py": "from . import sibling\nfrom .shared import value\nfrom .. import top\n",
            "scripts/stack/sibling.py": "# plantedname in a module that a relative import names\n",
            "scripts/stack/shared.py": "# plantedname in a module that a relative import reads from\nvalue = 1\n",
            "scripts/top.py": "# plantedname two levels up\n",
            "scripts/stack/other.py": "# plantedname in a module that nothing imports\n",
        }
        with tempfile.TemporaryDirectory() as scratch:
            found = scan(repository(Path(scratch), files), (), {PLANTED})
        self.assertEqual(
            [
                "scripts/__init__.py:1",
                "scripts/infra/__init__.py:1",
                "scripts/stack/__init__.py:1",
                "scripts/stack/shared.py:1",
                "scripts/stack/sibling.py:1",
                "scripts/top.py:1",
            ],
            found,
        )

    def test_a_package_and_a_module_of_one_name_are_read_as_python_loads_them_the_package_first(self) -> None:
        files = {
            LAUNCHER: IMPORTS_HEAVY,
            **PACKAGES,
            "scripts/stack/heavy_inputs.py": "# plantedname in the module that Python never loads beside its package\n",
            "scripts/stack/heavy_inputs/__init__.py": "from . import inner\n",
            "scripts/stack/heavy_inputs/inner.py": "# plantedname in the package that Python loads\n",
        }
        with tempfile.TemporaryDirectory() as scratch:
            self.assertEqual(["scripts/stack/heavy_inputs/inner.py:1"], scan(repository(Path(scratch), files), (), {PLANTED}))

    def test_an_untracked_package_beside_a_tracked_module_neither_shadows_it_nor_stops_the_scan(self) -> None:
        shadows: dict[str, dict[str, str | None]] = {
            "a package that would load": {
                "scripts/stack/heavy_inputs/__init__.py": "from . import inner\n",
                "scripts/stack/heavy_inputs/inner.py": "heavy_inputs_document = 2\n",
            },
            "an initializer that is not valid Python": {"scripts/stack/heavy_inputs/__init__.py": "def (:\n"},
        }
        files = {LAUNCHER: IMPORTS_HEAVY, **PACKAGES, "scripts/stack/heavy_inputs.py": "heavy_inputs_document = 1\n# plantedname in the tracked module\n"}
        for label, untracked in shadows.items():
            with self.subTest(shadow=label), tempfile.TemporaryDirectory() as scratch:
                self.assertEqual(["scripts/stack/heavy_inputs.py:2"], scan(repository(Path(scratch), files, untracked), (), {PLANTED}))

    def test_the_import_graph_and_the_text_come_from_the_same_snapshot_of_the_index(self) -> None:
        files = {
            LAUNCHER: IMPORTS_HEAVY,
            **PACKAGES,
            "scripts/stack/heavy_inputs.py": "# plantedname in the staged module\n",
            "scripts/stack/other.py": "# x\n",
        }
        cases: dict[str, tuple[dict[str, str | None], list[str]]] = {
            "a staged name whose work tree copy dropped it": ({"scripts/stack/heavy_inputs.py": "# nothing here\n"}, ["scripts/stack/heavy_inputs.py:1"]),
            "a staged name whose work tree file was removed": ({"scripts/stack/heavy_inputs.py": None}, ["scripts/stack/heavy_inputs.py:1"]),
            "an unstaged import of a tracked module that the commit does not import": (
                {LAUNCHER: "import scripts.stack.other\n", "scripts/stack/other.py": "# plantedname unstaged\n"},
                ["scripts/stack/heavy_inputs.py:1"],
            ),
            "an unstaged import of a module that does not exist": ({LAUNCHER: "import scripts.stack.missing\n"}, ["scripts/stack/heavy_inputs.py:1"]),
        }
        for label, (unstaged, expected) in cases.items():
            with self.subTest(case=label), tempfile.TemporaryDirectory() as scratch:
                self.assertEqual(expected, scan(repository(Path(scratch), files, unstaged), (), {PLANTED}))

    def test_a_staged_import_and_a_staged_name_are_found_once_they_are_staged(self) -> None:
        files = {LAUNCHER: IMPORTS_HEAVY, **PACKAGES, "scripts/stack/heavy_inputs.py": "# x\n", "scripts/stack/other.py": "# x\n"}
        with tempfile.TemporaryDirectory() as scratch:
            base = repository(Path(scratch), files, {LAUNCHER: "import scripts.stack.other\n", "scripts/stack/other.py": "# plantedname\n"})
            self.assertEqual([], scan(base, (), {PLANTED}))
            git_in(base, "add", "--", LAUNCHER, "scripts/stack/other.py")
            self.assertEqual(["scripts/stack/other.py:1"], scan(base, (), {PLANTED}))

    def test_the_scope_is_what_git_tracks_in_the_scope_and_the_imports_and_never_an_ignored_file(self) -> None:
        files = {
            ".gitignore": "ansible/.env\n",
            "ansible/tracked.yml": "a line\nthe word plantedname here\n",
            LAUNCHER: IMPORTS_HEAVY,
            **PACKAGES,
            "scripts/stack/heavy_inputs.py": "# a line\n# the word plantedname here\n",
            "scripts/stack/other.py": "# the word plantedname in a module that nothing imports\n",
            "tests/slow/test_vm_example.py": "# a line\n# a line\n# the word plantedname in a slow test of the deploy\n",
            "tests/slow/test_other.py": "# the word plantedname in a test of something else\n",
        }
        outside = {
            "ansible/.env": "the word plantedname in an ignored file\n",
            "ansible/untracked.yml": "the word plantedname in a file that Git does not track and does not ignore\n",
        }
        with tempfile.TemporaryDirectory() as scratch:
            base = repository(Path(scratch), files, dict(outside))
            entries = ("ansible", "scripts/infra", "tests/slow/test_vm_*")
            names = deploy_scope(base, entries)
            found = scan(base, entries, {PLANTED})
        self.assertIn("ansible/tracked.yml", names)
        self.assertIn("scripts/stack/heavy_inputs.py", names)
        self.assertIn("tests/slow/test_vm_example.py", names)
        for absent in ("ansible/.env", "ansible/untracked.yml", "scripts/stack/other.py", "tests/slow/test_other.py"):
            self.assertNotIn(absent, names)
        self.assertEqual(["ansible/tracked.yml:2", "scripts/stack/heavy_inputs.py:2", "tests/slow/test_vm_example.py:3"], found)

    def test_a_name_is_reported_by_its_place_and_never_by_its_text(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            (Path(scratch) / "planted.yml").write_text("a line\nanother line with plantedname in it\nlast\n")
            found = name_locations(Path(scratch), ["planted.yml"], {PLANTED})
        self.assertEqual(["planted.yml:2"], found)
        self.assertNotIn("plantedname", "".join(found))

    def test_the_module_of_this_scan_loads_without_the_launcher_beside_an_untracked_initializer_that_is_not_valid_python(self) -> None:
        """The tracked tests and scripts in a scratch repository with an untracked ``scripts/stack/heavy_inputs/__init__.py`` that is not valid Python,
        which Python loads in place of the tracked module: the module that holds this test loads there and imports no module of the launcher."""
        loaded = load_probe(ROOT)
        self.assertEqual(0, loaded.returncode, loaded.stderr[-2000:])
        self.assertEqual("[]", loaded.stdout.strip())

    def test_the_load_check_takes_its_list_of_test_modules_from_the_same_snapshot_of_the_index_as_their_text(self) -> None:
        """A repository whose index holds the tracked tests and scripts and whose work tree lost an unrelated fast test without staging it: the check
        reads the list and the text from one snapshot of the index, so the removed file neither stops it nor goes unread."""
        with tempfile.TemporaryDirectory() as scratch:
            base = tracked_tree(ROOT, Path(scratch), "scripts", "tests", "pyproject.toml")
            git_in(base, "init", "--quiet")
            git_in(base, "add", "--", ".")
            (base / "tests" / "fast" / "test_folder_listing.py").unlink()
            loaded = load_probe(base)
        self.assertEqual(0, loaded.returncode, loaded.stderr[-2000:])
        self.assertEqual("[]", loaded.stdout.strip())

    def test_no_file_of_the_deploys_scope_holds_a_word_whose_hash_is_a_real_name(self) -> None:
        self.assertEqual([], scan(ROOT, DEPLOY_SCOPE, REAL_NAME_HASHES))


class UnreadFormsTest(unittest.TestCase):
    """The scan reads plain UTF-8 files of the index, Python that compiles and YAML that parses, and refuses every other form by its path and line."""

    def refusal(self, base: Path, entries: Sequence[str]) -> str:
        """The traceback that the scan of ``base`` stops with, which must be a refusal."""
        try:
            scan(base, entries, {PLANTED})
        except Exception as error:
            text = "".join(traceback.format_exception(error))
            self.assertIsInstance(error, ScanRefusal, text)
            return text
        self.fail("the scan read a form that it does not read instead of refusing it")

    def test_a_staged_file_is_read_as_the_index_holds_it_whatever_attribute_rule_the_work_tree_adds(self) -> None:
        """An unstaged .gitattributes rule that a checkout applies (here UTF-16LE text) changes no byte that the scan reads."""
        files = {**LAUNCHER_ALONE, "ansible/tracked.yml": "a: 1\nb: the word plantedname here\n"}
        with tempfile.TemporaryDirectory() as scratch:
            base = repository(Path(scratch), files, {".gitattributes": "*.yml working-tree-encoding=UTF-16LE\n"})
            self.assertEqual(["ansible/tracked.yml:2"], scan(base, ("ansible",), {PLANTED}))

    def test_a_staged_attribute_rule_that_changes_the_text_of_a_file_is_refused_by_the_files_path(self) -> None:
        for rule in ("working-tree-encoding=UTF-16LE", "eol=crlf", "filter=planted", "diff=planted", "-text"):
            with self.subTest(rule=rule), tempfile.TemporaryDirectory() as scratch:
                base = repository(Path(scratch), {**LAUNCHER_ALONE, "ansible/tracked.yml": "a: plantedname\n"})
                (base / ".gitattributes").write_text(f"ansible/*.yml {rule}\n")
                git_in(base, "add", "--", ".gitattributes")
                self.assertIn("ansible/tracked.yml", self.refusal(base, ("ansible",)))

    def test_a_tracked_symbolic_link_in_the_scope_is_refused_by_its_path(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            base = repository(Path(scratch), {**LAUNCHER_ALONE, "settings/values.env": "the word plantedname\n", "compose/compose.yml": "name: x\n"})
            (base / "compose" / "values.env").symlink_to("../settings/values.env")
            git_in(base, "add", "--", "compose/values.env")
            self.assertIn("compose/values.env", self.refusal(base, ("compose",)))

    def test_text_that_is_not_utf8_or_holds_a_nul_byte_is_refused_by_its_path(self) -> None:
        for label, data in (("UTF-16LE", "the word plantedname\n".encode("utf-16-le")), ("Latin-1", "caf\xe9 plantedname\n".encode("latin-1"))):
            with self.subTest(text=label), tempfile.TemporaryDirectory() as scratch:
                base = repository(Path(scratch), LAUNCHER_ALONE)
                (base / "ansible").mkdir()
                (base / "ansible" / "notes.txt").write_bytes(data)
                git_in(base, "add", "--", "ansible/notes.txt")
                self.assertIn("ansible/notes.txt", self.refusal(base, ("ansible",)))

    def test_a_yaml_file_that_does_not_parse_is_refused_by_its_place_and_never_by_its_text(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            base = repository(Path(scratch), {**LAUNCHER_ALONE, "ansible/broken.yml": "a: 1\nb: plantedsecretvalue: here\n"})
            text = self.refusal(base, ("ansible",))
        self.assertRegex(text, r"ansible/broken\.yml:\d+")
        self.assertNotIn("plantedsecretvalue", text)

    def test_a_staged_module_that_does_not_compile_is_refused_by_its_place_and_never_by_its_text(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            base = repository(Path(scratch), {**PACKAGES, LAUNCHER: "import os\nvalue = 'plantedsecretvalue' (\n"})
            text = self.refusal(base, ())
        self.assertIn(f"{LAUNCHER}:2", text)
        self.assertNotIn("plantedsecretvalue", text)

    def test_two_staged_paths_that_differ_only_by_case_are_refused_before_a_scratch_copy_can_merge_them(self) -> None:
        """``compose/CASE.yml`` holds the name and ``compose/case.yml`` does not: on a volume that ignores case one would overwrite the other."""
        with tempfile.TemporaryDirectory() as scratch:
            base = repository(Path(scratch), LAUNCHER_ALONE)
            stage(base, "compose/CASE.yml", "a: the word plantedname\n")
            stage(base, "compose/case.yml", "a: 1\n")
            text = self.refusal(base, ("compose",))
        self.assertIn("compose/CASE.yml", text)
        self.assertIn("compose/case.yml", text)

    def test_a_launcher_import_of_a_tracked_module_outside_scripts_is_read(self) -> None:
        files = {**PACKAGES, LAUNCHER: "from features.helper import value\n", "features/__init__.py": "", "features/helper.py": "value = 1\n# plantedname\n"}
        with tempfile.TemporaryDirectory() as scratch:
            self.assertEqual(["features/helper.py:2"], scan(repository(Path(scratch), files), (), {PLANTED}))

    def test_an_imported_module_that_does_not_compile_is_refused_by_its_place_and_never_by_its_text(self) -> None:
        files = {**PACKAGES, LAUNCHER: "from scripts.stack.helper import value\n", "scripts/stack/helper.py": "value = (\n# plantedsecretvalue\n"}
        with tempfile.TemporaryDirectory() as scratch:
            text = self.refusal(repository(Path(scratch), files), ())
        self.assertIn("scripts/stack/helper.py:1", text)
        self.assertNotIn("plantedsecretvalue", text)

    def test_a_staged_import_of_a_module_that_no_tracked_file_holds_is_refused_by_the_importing_file(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            text = self.refusal(repository(Path(scratch), {**PACKAGES, LAUNCHER: "import os\nimport scripts.stack.missing\n"}), ())
        self.assertIn(LAUNCHER, text)

    def test_a_tracked_module_under_a_scanned_folder_that_nothing_imports_and_does_not_compile_is_refused(self) -> None:
        files = {**LAUNCHER_ALONE, "scripts/infra/other.py": "def (:\n# plantedsecretvalue\n"}
        with tempfile.TemporaryDirectory() as scratch:
            text = self.refusal(repository(Path(scratch), files), ())
        self.assertIn("scripts/infra/other.py:1", text)
        self.assertNotIn("plantedsecretvalue", text)

    def test_a_compile_warning_is_refused_by_its_place_and_its_text_is_never_printed(self) -> None:
        files = {**PACKAGES, LAUNCHER: "value = input()\nchecked = value is 'plantedsecretvalue'\n"}
        printed = io.StringIO()
        with tempfile.TemporaryDirectory() as scratch, contextlib.redirect_stderr(printed), warnings.catch_warnings():
            warnings.simplefilter("default")
            text = self.refusal(repository(Path(scratch), files), ())
        self.assertIn(f"{LAUNCHER}:2", text)
        self.assertNotIn("plantedsecretvalue", text + printed.getvalue())

    def test_yaml_keys_that_load_as_one_key_are_refused(self) -> None:
        for label, text in (("true and yes", "true: 1\nyes: plantedsecretvalue\n"), ("on and True", "on: 1\nTrue: 2\n"), ("1 and 0x1", "1: a\n0x1: b\n")):
            with self.subTest(keys=label), tempfile.TemporaryDirectory() as scratch:
                refused = self.refusal(repository(Path(scratch), {**LAUNCHER_ALONE, "ansible/keys.yml": text}), ("ansible",))
                self.assertIn("ansible/keys.yml:2", refused)
                self.assertNotIn("plantedsecretvalue", refused)

    def test_a_mapping_with_a_second_merge_key_is_refused_by_the_second_keys_place_and_never_by_its_text(self) -> None:
        text = "base: &base {a: 1}\nother: &other {b: plantedsecretvalue}\njoined:\n  <<: *base\n  <<: *other\n"
        with tempfile.TemporaryDirectory() as scratch:
            refused = self.refusal(repository(Path(scratch), {**LAUNCHER_ALONE, "ansible/merged.yml": text}), ("ansible",))
        self.assertIn("ansible/merged.yml:5", refused)
        self.assertNotIn("plantedsecretvalue", refused)

    def test_an_inline_merge_mapping_that_repeats_a_key_or_a_merge_key_is_refused_by_its_place_and_never_by_its_text(self) -> None:
        cases = {
            "a repeated key": ("a: 1\njoined: {<<: {a: 1,\n  a: plantedsecretvalue}}\n", 3),
            "two merge keys": ("base: &base {a: 1}\nother: &other {b: 2}\njoined: {<<: {<<: *base,\n  <<: *other}, c: plantedsecretvalue}\n", 4),
            "a repeated key in a merge list": ("a: 1\njoined:\n  <<: [{a: 1,\n    a: plantedsecretvalue}]\n", 4),
        }
        for label, (text, line) in cases.items():
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                refused = self.refusal(repository(Path(scratch), {**LAUNCHER_ALONE, "ansible/merged.yml": text}), ("ansible",))
                self.assertIn(f"ansible/merged.yml:{line}", refused)
                self.assertNotIn("plantedsecretvalue", refused)

    def test_a_constant_dynamic_import_of_a_tracked_module_is_scanned(self) -> None:
        helper = {"scripts/stack/helper.py": "value = 1\n# plantedname in a module that a dynamic import names\n"}
        for label, launcher in (
            ("importlib.import_module", "import importlib\n\nhelper = importlib.import_module('scripts.stack.helper')\n"),
            ("import_module from importlib", "from importlib import import_module\n\nhelper = import_module('scripts.stack.helper')\n"),
        ):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                files = {**PACKAGES, LAUNCHER: launcher, **helper}
                self.assertEqual(["scripts/stack/helper.py:2"], scan(repository(Path(scratch), files), (), {PLANTED}))

    def test_an_aliased_dynamic_import_and_a_fromlist_submodule_are_scanned_as_python_imports_them(self) -> None:
        helper = {"scripts/stack/helper.py": "value = 1\n# plantedname in a module that a dynamic import names\n"}
        for label, launcher in (
            ("an alias of import_module", "from importlib import import_module as load\n\nhelper = load('scripts.stack.helper')\n"),
            ("an alias of __import__", "from builtins import __import__ as load\n\nhelper = load('scripts.stack', fromlist=['helper'])\n"),
            ("a submodule in the fromlist of __import__", "stack = __import__('scripts.stack', globals(), None, ['helper'])\n"),
            ("names that the modules hold", "from json import loads\nfrom scripts.stack.helper import value\nfrom scripts.stack import helper\n"),
        ):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                files = {**PACKAGES, LAUNCHER: launcher, **helper}
                self.assertEqual(["scripts/stack/helper.py:2"], scan(repository(Path(scratch), files), (), {PLANTED}))

    def test_a_dynamic_import_that_python_cannot_run_here_or_a_name_that_the_module_does_not_hold_is_refused_by_its_line(self) -> None:
        helper = {"scripts/stack/helper.py": "value = 1\n"}
        inside = "import importlib\n\n\ndef load(name):\n"
        for label, launcher, line in (
            ("an assigned alias of import_module in a function", f"{inside}    loader = importlib.import_module\n    return loader(name)\n", 5),
            ("import_module passed as a value in a function", f"{inside}    return list(map(importlib.import_module, [name]))\n", 5),
            ("import_module read through getattr in a function", f"{inside}    return getattr(importlib, 'import_module')(name)\n", 5),
            ("a dynamic import of a function's own value", f"{inside}    return importlib.import_module(name)\n", 5),
            ("a name that a standard module does not hold", "import os\nfrom json import planted_absent\n", 2),
            ("a name that a tracked module does not hold", "import os\nfrom scripts.stack.helper import planted_absent\n", 2),
            ("a name that a tracked module does not hold, imported in a function", "def load():\n    from scripts.stack.helper import planted_absent\n", 2),
        ):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                files = {**PACKAGES, LAUNCHER: launcher, **helper}
                self.assertIn(f"{LAUNCHER}:{line}: ", self.refusal(repository(Path(scratch), files), ()))

    def test_a_dynamic_import_that_python_runs_is_read_as_python_reads_it(self) -> None:
        """Forms that the import runs at the top level: Python's answer decides, so a form that Python completes is read and never refused."""
        helper = {"scripts/stack/helper.py": "value = 1\n# plantedname in a module that Python loads\n"}
        for label, launcher, found in (
            ("an assigned alias of import_module", "import importlib\n\nload = importlib.import_module\nload('scripts.stack.helper')\n", True),
            ("a fromlist that is not constant", "names = ['helper']\nstack = __import__('scripts.stack', fromlist=names)\n", True),
            ("a name that is not a constant", "import importlib\n\nname = 'scripts.stack.helper'\nimportlib.import_module(name)\n", True),
            ("a package's __all__ through a fromlist of *", "stack = __import__('scripts.stack', fromlist=['*'])\n", True),
            ("a missing submodule in the fromlist of a standard module", "json = __import__('json', fromlist=['planted_missing'])\n", False),
        ):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                files = {**PACKAGES, "scripts/stack/__init__.py": "__all__ = ['helper']\n", LAUNCHER: launcher, **helper}
                self.assertEqual(["scripts/stack/helper.py:2"] if found else [], scan(repository(Path(scratch), files), (), {PLANTED}))

    def test_a_form_that_loads_later_or_reads_an_import_function_by_its_name_is_refused_by_its_line_even_at_the_top_level(self) -> None:
        """The probe replays a call; a function kept for later, or read by its name, is not a call that it can replay."""
        helper = {"scripts/stack/helper.py": "value = 1\n"}
        for label, launcher, line in (
            (
                "functools.partial of import_module",
                "import functools\nimport importlib\n\nload = functools.partial(importlib.import_module, 'scripts.stack.helper')\n",
                4,
            ),
            ("import_module read through getattr", "import importlib\n\nload = getattr(importlib, 'import_module')\n", 3),
            ("import_module passed as a value", "import importlib\n\nlist(map(importlib.import_module, ['scripts.stack.helper']))\n", 3),
        ):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                files = {**PACKAGES, LAUNCHER: launcher, **helper}
                self.assertIn(f"{LAUNCHER}:{line}: ", self.refusal(repository(Path(scratch), files), ()))

    def test_a_rebinding_or_deletion_of_an_import_function_s_name_is_refused_by_its_line_at_any_scope(self) -> None:
        """Python runs the dynamic import in each form, under a binding that the probe would have to judge by the run: a later rebinding, a deleted
        rebinding of ``__import__``, a rebinding in a branch that does not run and one in a function. Each is refused by the line that binds or deletes."""
        helper = {"scripts/stack/helper.py": "value = 1\n# plantedname in a module that a dynamic import names\n"}
        alias = "import importlib\n\nload = importlib.import_module\n"
        call = "if __name__ == '__main__':\n    load('scripts.stack.helper')\n"
        for label, launcher, line in (
            ("an alias bound again after the call", f"{alias}{call}load = print\n", 6),
            ("__import__ bound, then deleted", "__import__ = str\ndel __import__\nif __name__ == '__main__':\n    __import__('scripts.stack.helper')\n", 1),
            ("an alias bound again in a branch that does not run", f"{alias}if False:\n    load = str\n{call}", 5),
            ("an alias deleted", f"{alias}{call}del load\n", 6),
            ("an import function's name bound in a function", f"{alias}{call}\n\ndef planted():\n    importlib = None\n    return importlib\n", 9),
            ("importlib bound again", f"{alias}{call}import importlib\n", 6),
            (
                "an alias of importlib bound again in a branch that does not run",
                "import importlib as importer\nif False:\n    importer = str\nif __name__ == '__main__':\n    importer.import_module('scripts.stack.helper')\n",
                3,
            ),
            (
                "an alias of builtins bound again in a branch that does not run",
                "import builtins as names\nif False:\n    names = str\nif __name__ == '__main__':\n    names.__import__('scripts.stack.helper')\n",
                3,
            ),
            ("an alias bound again by a type statement", f"{alias}if False:\n    type load = str\n{call}", 5),
            (
                "an alias of importlib that a function binds and binds again in a branch that does not run",
                "def planted():\n    import importlib as importer\n    if False:\n        importer = str\n"
                "    return importer.import_module('scripts.stack.helper')\n",
                4,
            ),
            (
                "an alias of import_module that a function binds and binds again",
                "def planted():\n    from importlib import import_module as load\n    load = str\n    return load('scripts.stack.helper')\n",
                3,
            ),
        ):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                text = self.refusal(repository(Path(scratch), {**PACKAGES, LAUNCHER: launcher, **helper}), ())
                self.assertIn(f"{LAUNCHER}:{line}: a rebinding or deletion of an import function's name, which the probe does not judge", text)

    def test_a_hooked_module_s_statement_runs_without_its_hook_and_one_import_alias_in_each_of_two_functions_is_no_rebinding(self) -> None:
        """A module whose ``__getattr__`` stops the run is walked by its own names (its package is read from its ``__dict__``), and an alias that two
        functions each import once is bound once in each scope, so the probe answers and scans the module that the dynamic imports name."""
        leaf = {"scripts/stack/leaf.py": "value = 1\n# plantedname in a module that a dynamic import names\n"}
        for label, launcher, proxy in (
            (
                "an import in a module whose attribute hook stops",
                "import scripts.stack.proxy\nimport scripts.stack.leaf\n",
                "import math\n\n\ndef __getattr__(name):\n    raise SystemExit(3)\n",
            ),
            (
                "one alias imported in each of two functions",
                "def left():\n    from importlib import import_module as fetch\n    return fetch('scripts.stack.leaf')\n\n\n"
                "def right():\n    from importlib import import_module as fetch\n    return fetch('scripts.stack.leaf')\n",
                "",
            ),
        ):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                files = {**PACKAGES, LAUNCHER: launcher, "scripts/stack/proxy.py": proxy, **leaf}
                self.assertEqual(["scripts/stack/leaf.py:2"], scan(repository(Path(scratch), files), (), {PLANTED}))

    def test_an_alias_that_two_functions_bind_to_different_things_is_judged_in_each_function_by_its_own_binding(self) -> None:
        """The reviewer's form: one function imports ``import_module`` as ``load`` and another imports ``Path`` as ``load``; the call in the first is
        judged by its own binding, so the module that it names is scanned."""
        leaf = {"scripts/stack/leaf.py": "value = 1\n# plantedname in a module that a dynamic import names\n"}
        launcher = (
            "def left():\n    from importlib import import_module as load\n    return load('scripts.stack.leaf')\n\n\n"
            "def right():\n    from pathlib import Path as load\n    return load('unused')\n"
        )
        with tempfile.TemporaryDirectory() as scratch:
            self.assertEqual(["scripts/stack/leaf.py:2"], scan(repository(Path(scratch), {**PACKAGES, LAUNCHER: launcher, **leaf}), (), {PLANTED}))

    def test_a_class_attribute_does_not_hide_a_module_import_function_inside_a_method_and_a_function_s_own_imported_constant_is_replayed(self) -> None:
        """The reviewer's two forms, as Python resolves them: a method's call of ``fetch`` meets the module's ``import_module`` (a class body's names are
        not visible in its methods), and a function's call names a constant that the function itself imports; both name a module that is scanned."""
        leaf = {"scripts/stack/leaf.py": "value = 1\n# plantedname in a module that a dynamic import names\n"}
        settings = {"scripts/stack/settings.py": "TARGET = 'scripts.stack.leaf'\n"}
        for case, launcher in (
            (
                "class attribute",
                "from importlib import import_module as fetch\n\n\nclass Loader:\n    from pathlib import Path as fetch\n\n"
                "    def load(self):\n        return fetch('scripts.stack.leaf')\n",
            ),
            (
                "function constant",
                "def load():\n    from importlib import import_module as fetch\n    from scripts.stack.settings import TARGET\n\n    return fetch(TARGET)\n",
            ),
        ):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as scratch:
                files = {**PACKAGES, LAUNCHER: launcher, **leaf, **settings}
                self.assertEqual(["scripts/stack/leaf.py:2"], scan(repository(Path(scratch), files), (), {PLANTED}))

    def test_a_method_s_default_decorator_or_a_nested_class_s_base_meets_the_class_body_s_import_alias_where_python_evaluates_it(self) -> None:
        """The reviewer's form: a class body imports ``import_module`` as ``fetch`` and a method's default argument calls it; Python evaluates a
        default, a decorator and a class's bases in the scope around the function or class, the class body here, so the call names a module that is
        scanned. The class stands in a function that the import does not run; on the code before the fix the walk missed the call."""
        leaf = {"scripts/stack/leaf.py": "value = 1\n# plantedname in a module that a dynamic import names\n"}
        forms = {
            "a default": "        def load(self, leaf=fetch('scripts.stack.leaf')):\n            return leaf\n",
            "a decorator": "        @fetch('scripts.stack.leaf').value.__class__\n        def load(self):\n            return None\n",
            "a nested class's base": "        class Load(fetch('scripts.stack.leaf').value.__class__):\n            pass\n",
        }
        for form, member in forms.items():
            launcher = f"def build():\n    class Loader:\n        from importlib import import_module as fetch\n\n{member}\n    return Loader\n"
            with self.subTest(form=form), tempfile.TemporaryDirectory() as scratch:
                files = {**PACKAGES, LAUNCHER: launcher, **leaf}
                self.assertEqual(["scripts/stack/leaf.py:2"], scan(repository(Path(scratch), files), (), {PLANTED}))

    def test_a_module_whose_attribute_hook_hands_out_an_import_function_is_refused_by_the_hook_s_line(self) -> None:
        """The reviewer's form: a module's ``__getattr__`` returns ``importlib``'s attribute of the name asked for, so a call of ``import_module``
        through that module loads later than the walk can replay; the module of an import function used as a value is refused by its line, and so
        is the module kept as a key, from which a later lookup could call it."""
        leaf = {"scripts/stack/leaf.py": "value = 1\n"}
        for label, launcher, proxy, place in (
            (
                "an attribute hook",
                "import scripts.stack.proxy as proxy\n\n\ndef left():\n    return proxy.import_module('scripts.stack.leaf')\n",
                "import importlib\n\n\ndef __getattr__(name):\n    return getattr(importlib, name)\n",
                "scripts/stack/proxy.py:5",
            ),
            ("a subscript key", "import scripts.stack.proxy\n", "import importlib\ntable = {}\ntable[importlib] = 'x'\n", "scripts/stack/proxy.py:3"),
        ):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                text = self.refusal(repository(Path(scratch), {**PACKAGES, LAUNCHER: launcher, "scripts/stack/proxy.py": proxy, **leaf}), ())
                self.assertIn(f"{place}: the module of an import function used as a value, which the probe cannot replay", text)

    def test_a_function_that_binds_again_a_name_that_it_imported_as_an_import_function_from_another_module_is_refused_by_the_line(self) -> None:
        leaf = {"scripts/stack/leaf.py": "value = 1\n"}
        launcher = "def launch():\n    from scripts.stack.proxy import public_loader as fetch\n    fetch = str\n    return fetch('scripts.stack.leaf')\n"
        files = {**PACKAGES, LAUNCHER: launcher, "scripts/stack/proxy.py": "from importlib import import_module as public_loader\n", **leaf}
        with tempfile.TemporaryDirectory() as scratch:
            text = self.refusal(repository(Path(scratch), files), ())
        self.assertIn(f"{LAUNCHER}:3: a rebinding or deletion of an import function's name, which the probe does not judge", text)

    def test_an_import_function_s_name_inside_a_subscript_or_attribute_target_is_no_rebinding_and_its_call_is_scanned(self) -> None:
        helper = {"scripts/stack/helper.py": "value = 1\n# plantedname in a module that a dynamic import names\n"}
        for label, launcher in (
            (
                "a subscript key",
                "import importlib\ntable = {}\ntable[importlib.__name__] = 'x'\n"
                "if __name__ == '__main__':\n    importlib.import_module('scripts.stack.helper')\n",
            ),
            (
                "an attribute of a subscript",
                "import importlib\nimport types\nholder = [types.SimpleNamespace()]\nholder[0].importlib = 1\n"
                "if __name__ == '__main__':\n    importlib.import_module('scripts.stack.helper')\n",
            ),
        ):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                self.assertEqual(["scripts/stack/helper.py:2"], scan(repository(Path(scratch), {**PACKAGES, LAUNCHER: launcher, **helper}), (), {PLANTED}))

    def test_a_module_whose_attribute_hook_stops_is_walked_without_running_the_hook(self) -> None:
        """The walk reads a module's own names: a module-level ``__getattr__`` that stops the run is never called, so the probe still answers."""
        helper = {
            "scripts/stack/helper.py": "value = 1\n# plantedname in a module that the launcher imports\n",
            "scripts/stack/hooked.py": "def __getattr__(name):\n    raise SystemExit(3)\n",
        }
        launcher = "import scripts.stack.hooked as hooked\nimport scripts.stack.helper\n\nif __name__ == '__main__':\n    hooked.planted('x')\n"
        with tempfile.TemporaryDirectory() as scratch:
            self.assertEqual(["scripts/stack/helper.py:2"], scan(repository(Path(scratch), {**PACKAGES, LAUNCHER: launcher, **helper}), (), {PLANTED}))

    def test_a_staged_module_named_like_a_module_of_python_s_own_library_is_refused_by_its_file(self) -> None:
        for label, files, place in (
            ("a module file", {"json.py": "planted = 1\n"}, "json.py"),
            ("a package", {"json/__init__.py": "planted = 1\n"}, "json"),
        ):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                text = self.refusal(repository(Path(scratch), {**PACKAGES, LAUNCHER: "import json\n", **files}), ())
                self.assertIn(f"{place}: a staged module named like a module of Python's own library", text)

    def test_an_import_of_a_module_that_neither_the_snapshot_nor_python_holds_is_refused_by_the_importing_file(self) -> None:
        for label, launcher in (
            ("a missing submodule of a standard package", "import json.planted_missing\n"),
            ("a dynamic import of a missing submodule of a standard package", "import importlib\n\nimportlib.import_module('json.planted_missing')\n"),
            ("a dynamic import of a module that no tracked file holds", "import importlib\n\nimportlib.import_module('scripts.stack.planted_missing')\n"),
        ):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                self.assertIn(LAUNCHER, self.refusal(repository(Path(scratch), {**PACKAGES, LAUNCHER: launcher}), ()))

    def test_an_import_of_a_module_that_no_tracked_file_or_python_holds_is_refused_by_the_line_of_the_import(self) -> None:
        for launcher, line in (
            ("import os\n\nimport scripts.stack.planted_missing\n", 3),
            ("import os\nfrom scripts.stack.planted_missing import value\n", 2),
            ("import os\n\n\nimport json.planted_missing\n", 4),
            ("import importlib\n\nimportlib.import_module('scripts.stack.planted_missing')\n", 3),
        ):
            with self.subTest(launcher=launcher), tempfile.TemporaryDirectory() as scratch:
                text = self.refusal(repository(Path(scratch), {**PACKAGES, LAUNCHER: launcher}), ())
                self.assertIn(f"{LAUNCHER}:{line}: an import that names no tracked module", text)

    def test_an_installed_module_that_does_not_compile_is_refused_by_its_name_and_line_and_never_by_its_text(self) -> None:
        with tempfile.TemporaryDirectory() as installed:
            (Path(installed) / "plantedbroken.py").write_text("value = 1\ndef (:\n    plantedsecretvalue\n")
            with patch.object(sys, "path", [*sys.path, installed]), tempfile.TemporaryDirectory() as scratch:
                try:
                    scan(repository(Path(scratch), {**PACKAGES, LAUNCHER: "from plantedbroken import value\n"}), (), {PLANTED})
                except Exception as error:
                    text = "".join(traceback.format_exception(error))
                    self.assertTrue(isinstance(error, ScanRefusal), "a refusal of another kind")
                else:
                    self.fail("a module that does not compile was read")
        self.assertIn("plantedbroken:2: ", text)
        self.assertFalse("plantedsecretvalue" in text, "the refusal shows the module's text")

    def test_a_dynamic_import_that_a_re_exported_alias_makes_or_that_imports_a_packages_names_or_a_deleted_name_is_refused_by_its_place(self) -> None:
        other = {"scripts/stack/other.py": "value = 1\n"}
        for label, files, line in (
            (
                "a re-exported alias of import_module",
                {"scripts/stack/helper.py": "from importlib import import_module as load\n", LAUNCHER: "from scripts.stack.helper import load\n\nload(name)\n"},
                3,
            ),
            (
                "a re-exported alias of __import__ read as an attribute",
                {"scripts/stack/helper.py": "from builtins import __import__ as load\n", LAUNCHER: "from scripts.stack import helper\n\nhelper.load(name)\n"},
                3,
            ),
            (
                "a name that its module deletes",
                {"scripts/stack/helper.py": "value = 1\ndel value\n", LAUNCHER: "import os\nfrom scripts.stack.helper import value\n"},
                2,
            ),
            ("a name that a standard module deletes", {LAUNCHER: "import os\nfrom plantedgone import value\n"}, 2),
        ):
            with (
                self.subTest(form=label),
                tempfile.TemporaryDirectory() as installed,
                tempfile.TemporaryDirectory() as scratch,
                patch.object(sys, "path", [*sys.path, installed]),
            ):
                (Path(installed) / "plantedgone.py").write_text("value = 1\ndel value\n")
                text = self.refusal(repository(Path(scratch), {**PACKAGES, **other, **files}), ())
                self.assertIn(f"{LAUNCHER}:{line}: ", text)

    def test_a_fromlist_name_that_the_module_holds_is_read_as_python_reads_it(self) -> None:
        helper = {"scripts/stack/helper.py": "value = 1\n# plantedname in a module that a fromlist names\n"}
        for launcher in ("loads = __import__('json', fromlist=['loads']).loads\n", "value = __import__('scripts.stack.helper', fromlist=['value']).value\n"):
            with self.subTest(launcher=launcher), tempfile.TemporaryDirectory() as scratch:
                found = scan(repository(Path(scratch), {**PACKAGES, LAUNCHER: launcher, **helper}), (), {PLANTED})
                self.assertEqual(["scripts/stack/helper.py:2"] if "helper" in launcher else [], found)

    def test_an_import_from_a_namespace_package_of_the_snapshot_is_scanned(self) -> None:
        files = {**PACKAGES, LAUNCHER: "from features.helper import value\n", "features/helper.py": "value = 1\n# plantedname\n"}
        with tempfile.TemporaryDirectory() as scratch:
            self.assertEqual(["features/helper.py:2"], scan(repository(Path(scratch), files), (), {PLANTED}))

    def test_an_import_of_a_nested_namespace_package_that_is_installed_is_read_and_a_missing_module_of_it_is_refused(self) -> None:
        """An installed package whose folders hold no initializer at two levels is found as Python finds it, never with a KeyError; a module that it
        does not hold is refused by the importing file."""
        found = (
            "import plantedns.inner.mod\n",
            "from plantedns.inner import mod\n",
            "import plantedns.inner\n",
            "import importlib\n\nimportlib.import_module('plantedns.inner.mod')\n",
        )
        missing = ("import plantedns.inner.planted_missing\n", "import importlib\n\nimportlib.import_module('plantedns.inner.planted_missing')\n")
        with tempfile.TemporaryDirectory() as installed:
            (Path(installed) / "plantedns" / "inner").mkdir(parents=True)
            (Path(installed) / "plantedns" / "inner" / "mod.py").write_text("value = 1\n")
            with patch.object(sys, "path", [*sys.path, installed]):
                for launcher in found:
                    with self.subTest(found=launcher), tempfile.TemporaryDirectory() as scratch:
                        self.assertEqual([], scan(repository(Path(scratch), {**PACKAGES, LAUNCHER: launcher}), (), {PLANTED}))
                for launcher in missing:
                    with self.subTest(missing=launcher), tempfile.TemporaryDirectory() as scratch:
                        self.assertIn(LAUNCHER, self.refusal(repository(Path(scratch), {**PACKAGES, LAUNCHER: launcher}), ()))

    def test_python_answers_a_fromlist_given_by_keyword_expansion_and_a_name_deleted_then_bound_again(self) -> None:
        helper = {"scripts/stack/helper.py": "value = 1\n# plantedname in a module that Python loads\n"}
        for label, files in (
            ("a package fromlist given by keyword expansion", {LAUNCHER: "stack = __import__('scripts.stack', **{'fromlist': ['helper']})\n", **helper}),
            (
                "a name deleted then bound again",
                {LAUNCHER: "from scripts.stack.helper import value\n", "scripts/stack/helper.py": "value = 1\ndel value\nvalue = 2\n# plantedname\n"},
            ),
        ):
            with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch:
                found = scan(repository(Path(scratch), {**PACKAGES, **files}), (), {PLANTED})
                self.assertEqual(["scripts/stack/helper.py:2" if "keyword" in label else "scripts/stack/helper.py:4"], found)

    def test_python_refuses_a_name_deleted_in_a_loop_and_an_installed_submodule_that_does_not_compile(self) -> None:
        with tempfile.TemporaryDirectory() as installed:
            (Path(installed) / "plantedpkg").mkdir()
            (Path(installed) / "plantedpkg" / "__init__.py").write_text("")
            (Path(installed) / "plantedpkg" / "broken.py").write_text("value = 1\ndef (:\n    plantedsecretvalue\n")
            for label, files, place in (
                (
                    "a name deleted in a loop",
                    {
                        "scripts/stack/helper.py": "value = 1\nfor _ in range(1):\n    del value\n",
                        LAUNCHER: "import os\nfrom scripts.stack.helper import value\n",
                    },
                    f"{LAUNCHER}:2: ",
                ),
                ("an installed submodule that does not compile", {LAUNCHER: "import os\nimport plantedpkg.broken\n"}, "plantedpkg.broken:2: "),
            ):
                with self.subTest(form=label), tempfile.TemporaryDirectory() as scratch, patch.object(sys, "path", [*sys.path, installed]):
                    text = self.refusal(repository(Path(scratch), {**PACKAGES, **files}), ())
                    self.assertIn(place, text)
                    self.assertNotIn("plantedsecretvalue", text)

    def test_a_yaml_tag_whose_value_does_not_load_is_refused_by_its_place_and_never_by_its_text(self) -> None:
        for text in ("a: 1\nb: !!int plantedsecretvalue\n", "a: 1\nb: !!float plantedsecretvalue\n", "a: 1\nb: !!timestamp plantedsecretvalue\n"):
            with self.subTest(text=text.split("!!")[1].split(" ")[0]), tempfile.TemporaryDirectory() as scratch:
                refused = self.refusal(repository(Path(scratch), {**LAUNCHER_ALONE, "ansible/tagged.yml": text}), ("ansible",))
                self.assertIn("ansible/tagged.yml:2", refused)
                self.assertNotIn("plantedsecretvalue", refused)


if __name__ == "__main__":
    unittest.main()

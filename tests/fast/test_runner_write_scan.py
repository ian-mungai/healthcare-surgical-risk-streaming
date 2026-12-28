"""Every file that a runner writes goes through the creation journal of the save layer, or is on the explicit list below with its reason (rule D-N4).

A withheld save removes exactly what the creation journal holds (``tests/fast/data_cache.py``: ``CREATED``, ``remove_created``). A file that a runner writes
into a run, scratch or evidence folder with ``Path.write_text``, ``Path.write_bytes``, ``open`` for writing, ``shutil.copy*``, ``shutil.copytree`` or
``os.replace`` is not in that journal, so a withheld save would leave it, with a held-out value that it may hold. The layer's own calls
(``data_cache.write_text``, ``write_bytes``, ``open_file``, ``copy_file``, ``copy_tree`` and ``run_save.write_text``) journal the file when it is made, and
a runner uses only those.

``test_no_runner_writes_a_file_outside_the_layer_or_the_list`` parses every Python file of ``tests/e2e`` and every helper of ``tests/fast`` that is not a
test (the tests of ``tests/fast`` are not runners) with ``ast``, takes the calls that write or move a file with the scan of
``tests.fast.test_file_write_scan``, leaves out the calls of the layer, and fails for each other call that is not on ``ALLOWED`` (file, enclosing function,
call text, count, reason). An entry that matches no call fails too, so the list never keeps a site that was moved onto the layer. A file that is missing
(the runners that Git ignores are not in a clean checkout) is not scanned and has no entry checked.
"""

from __future__ import annotations

import ast
import unittest
from pathlib import Path

from tests.fast import test_file_write_scan as scan
from tests.fast.git_fixture import ROOT

LAYER = frozenset({"data_cache", "run_save"})
SCANNED_FOLDERS = ("tests/e2e",)
HELPERS_OF = "tests/fast"

SELF_TEST = (
    "A check of a runner's own code (a unit test that lives with the runner) in a TemporaryDirectory of its own: no run, scratch or evidence folder of a run"
)
TARGET_METHOD = (
    "A method of the runner's target: on the host it writes over SSH, and the local target's own method calls the layer (data_cache.write_text) in its body"
)
JOURNALED = "The layer's own code: the file is made or opened here and journaled in the same function (create_file, open_for_write, publish, replace_file)"
LAYER_CALL = "The layer's own function that calls another function of the layer, which journals the file"
METADATA = "A copy of the mode or the times of a file that the layer's copy_file has just written and journaled; it writes no content"
UNIT_FIXTURE = "A fixture of a unit test in a TemporaryDirectory of its own: no run, scratch or evidence folder of a run"
FILL = "The fill and the staging of the data cache (DataCache): the fill writes the cache folder, which is no run folder, and the staging journals its copy"
STAND_IN = (
    "The stand-in of a container program, used by the unit tests of the runner only: it writes into a folder that the unit test's own TemporaryDirectory made, "
    "never into a run, scratch or evidence folder of a run"
)
TAMPER = (
    "A file a started program wrote in its own folder, tampered on purpose by a teardown fixture; not a held-out run; holds no test-set value. The folder is "
    "not one that the run made, so the layer refuses a rewrite there (rule D-N4.6)"
)
TAMPER_FILE = "tests/e2e/teardown_fixtures.py"
TAMPER_FUNCTIONS = frozenset({"receipt_cases", "inventory_cases"})
LINK = "A link that a fixture plants, not a file with content: no value of a run can be left in it"

# One entry per call site: (file, enclosing function, text of the call) -> (how many such calls, reason).
ALLOWED: dict[tuple[str, str, str], tuple[int, str]] = {
    ("tests/fast/stop_rule_children.py", "ChildRuns.child", "script.write_text"): (1, "the child's own script, in the test's temporary folder"),
    ("tests/e2e/secret_sinks.py", "credential_helper", "shutil.copyfile"): (
        2,
        "Copies two tracked files (the credential helper and the session check) into a TemporaryDirectory of its own that the same with statement removes, to "
        "load the helper as the role installs it: no value of a run is written and no run folder is reached",
    ),
    ("tests/e2e/bronze_host.py", "download", "open"): (
        1,
        "The function runs as a standalone script (fetch.py) in the replay container, in a process of its own that imports no layer; it writes the development "
        "case files into /out, the bind mount of the run's own folder p5h_<token>/out on its host target. That folder is made by the run itself (HostStack), "
        "registered as a host folder and removed by the shared host cleaner, so its target is a run-created folder (a local save cannot reach it)",
    ),
    ("tests/e2e/stack_jobs_records.py", "place_pass", "os.replace"): (
        1,
        "The rename that puts the judged file in the evidence of the machine's run, after this run was saved as a pass: both names are in the acceptance "
        "folder there, which outlives this run on purpose, and the file holds fixed codes of the runner's source alone",
    ),
    ("tests/e2e/bronze_host.py", "HostStack.write", "self.target.write_text"): (1, TARGET_METHOD),
    ("tests/e2e/catalog_proof.py", "Proof.too_small_limit", "self.stack.target.write_text"): (2, TARGET_METHOD),
    ("tests/e2e/catalog_proof.py", "Stack.pin_trino", "self.target.write_text"): (1, TARGET_METHOD),
    ("tests/e2e/commit_guards.py", "Fixture.populate", "data_cache.write_path(self.repo / folder).symlink_to"): (1, LINK),
    ("tests/e2e/commit_guards.py", "machine_lock", "os.open"): (
        1,
        "The empty lock file of the machine-wide guard lock (flock): it holds no content and is no payload of a run",
    ),
    ("tests/e2e/secret_sinks.py", "process_read_regressions", "data_cache.write_path(tree / '102').symlink_to"): (1, LINK),
    ("tests/e2e/silver_reconcile_selftest.py", "place_result", "(folder / 'result.json').write_bytes"): (1, STAND_IN),
    ("tests/e2e/silver_reconcile_selftest.py", "place_result", "(folder / name).write_text"): (1, STAND_IN),
    ("tests/e2e/stack_joined.py", "Run.__init__", "tracked.replace"): (
        1,
        "str.replace on a text: the scan counts a replace with unpacked arguments as a possible move of a file",
    ),
    ("tests/e2e/teardown_fixtures.py", "receipt_cases", "tarfile.open"): (
        1,
        f"{TAMPER} (tarfile.open wraps the file object of the tampered archive that the open before it, in the same with statement, made: mode w:gz)",
    ),
    ("tests/e2e/teardown_fixtures.py", "receipt_cases", "(export / 'evidence.tar.gz').open"): (1, TAMPER),
    ("tests/e2e/teardown_fixtures.py", "receipt_cases", "receipt.write_bytes"): (2, TAMPER),
    ("tests/e2e/teardown_fixtures.py", "receipt_cases", "(export / 'receipt.json.sig').write_bytes"): (1, TAMPER),
    ("tests/e2e/teardown_fixtures.py", "inventory_cases", "inventory_file.write_text"): (4, TAMPER),
    ("tests/e2e/teardown_fixtures.py", "inventory_cases", "approved_file.write_text"): (2, TAMPER),
    ("tests/e2e/test_silver_labels_interrupts.py", "execute.write_text", "real_write"): (
        1,
        "A call of run_save.write_text through the name that the test keeps to wrap it",
    ),
    ("tests/fast/data_cache.py", "DataCache.copied", "os.open"): (2, FILL),
    ("tests/fast/data_cache.py", "DataCache.downloaded", "os.open"): (1, FILL),
    ("tests/fast/data_cache.py", "DataCache.link_checked", "os.link"): (1, FILL),
    ("tests/fast/data_cache.py", "copy_file", "shutil.copymode"): (1, METADATA),
    ("tests/fast/data_cache.py", "copy_file", "shutil.copystat"): (1, METADATA),
    ("tests/fast/data_cache.py", "copy_tree", "shutil.copytree"): (1, "The tree copy of the layer: each file goes through copy_file, which journals it"),
    ("tests/fast/data_cache.py", "create_file", "os.open"): (1, JOURNALED),
    ("tests/fast/data_cache.py", "open_file", "os.fdopen"): (1, "A file object around the descriptor that create_file or open_for_write made and journaled"),
    ("tests/fast/data_cache.py", "open_for_write", "os.open"): (1, JOURNALED),
    ("tests/fast/data_cache.py", "publish", "os.link"): (1, JOURNALED),
    ("tests/fast/data_cache.py", "replace_file", "os.replace"): (1, JOURNALED),
    ("tests/fast/data_cache.py", "set_mode", "os.open"): (1, "Opens a folder that the run made to set its mode: it writes no content"),
    ("tests/fast/data_cache.py", "write_text", "write_bytes"): (1, LAYER_CALL),
    ("tests/fast/git_fixture.py", "tracked_tree", "target.write_bytes"): (1, UNIT_FIXTURE),
    ("tests/fast/import_probe_walk.py", "run_statement", "script.write_text"): (1, UNIT_FIXTURE),
    ("tests/fast/own_process.py", "Leftovers.end", "self.release.touch"): (1, UNIT_FIXTURE),
    ("tests/fast/process_stand_in.py", "helper", "(folder / 'helper').write_text"): (1, UNIT_FIXTURE),
    ("tests/fast/process_stand_in.py", "peer", "(folder / 'peer').touch"): (1, UNIT_FIXTURE),
    ("tests/fast/process_stand_in.py", "root", "(folder / 'ready').write_text"): (1, UNIT_FIXTURE),
    ("tests/fast/run_folders_stand_in.py", "RunFolders.place", "record.write_bytes"): (1, UNIT_FIXTURE),
    ("tests/fast/run_folders_stand_in.py", "RunFolders.python", "self.source.write_text"): (1, UNIT_FIXTURE),
    ("tests/fast/tool_answers.py", "compose_resolved", "tempfile.NamedTemporaryFile"): (1, UNIT_FIXTURE),
    ("tests/fast/tool_answers.py", "rendered_copy", "(copy / relative).write_text"): (1, UNIT_FIXTURE),
    ("tests/fast/tool_answers.py", "rendered_copy", "shutil.copytree"): (1, UNIT_FIXTURE),
    ("tests/fast/tool_answers.py", "run_compose", "settings_file.write_text"): (1, UNIT_FIXTURE),
    ("tests/fast/local_secrets.py", "LocalSecrets.create", "os.fdopen"): (
        1,
        "A file object around the descriptor that data_cache.create_file made and journaled",
    ),
    ("tests/fast/run_registry.py", "append_line", "os.open"): (
        1,
        "Appends to the registry or the teardown journal of the run, which create_file made and journaled",
    ),
}
RUN_SCRATCH = (
    "Inside a scratch, run or temporary folder that this run made and journaled (run_registry.scratch_folder, run_save.new_folder): a withheld save removes "
    "that folder whole, so the folder made here goes with it (rule D-N4.7)"
)
LAYER_OWN = (
    "The layer's own code: the cache folder and the fill's own folder (never a run folder), or the folder that make_folder journals in the same function"
)
JOURNALED_AT_ONCE = "The folder is journaled in the same function that made it (data_cache.journal_folder), before anything is written in it"
OWNER_PENDING = "The owner's folder of pending previews under runs/ (deployed_faults), kept across runs by design: no run folder, never removed by a save"
SMOKE_WAREHOUSE = "The temporary warehouse of a local Spark smoke session over synthetic tables: a module with no record, no run folder and no save"
SECRETS_FOLDER = "The folder of the project's local secret files, placed by data_cache.write_path: no run folder, and its files are the owner's by design"
SCRATCH_AND_EVIDENCE = (
    "One folder inside the run's own scratch folder, and the acceptance folder in the evidence of the machine's run, which outlives this run on purpose: its "
    "one file holds fixed codes of the runner's source alone, so a withheld save has nothing to remove there"
)
TOOLS_FOLDER = (
    "The project's tools folder (.tools/terraform), which exists for other uses; a registered scratch folder of the run is then made in it (the folder must "
    "be there to be admitted). The folder itself is not the run's and is never removed"
)
FETCH_SCRIPT = "Inside the standalone script fetch.py (see download above), which writes into the run's own host folder (a run-created folder)"
LANDED_CACHE = (
    "service_run_folder makes the run folder inside the run's scratch folder p8_replay_work: " + RUN_SCRATCH + ". fill_landed_cache makes the folder of "
    "each pinned file in the landed cache, which has two forms (play): without --landed-cache it is the run's scratch folder p8_replay_landed, which the run "
    "made and journaled, so a withheld save removes it whole with the folders made in it; with --landed-cache it is the owner's folder, apart from the data "
    "cache and admitted by data_cache.writable_folder, made here when it is not there yet: a cache of the publisher's pinned files, each checked against its "
    "pinned SHA-256, kept across runs by design, so no save of a run removes it or a folder in it (runs delete only what they placed)"
)

# One entry per file: (how many raw calls that make a folder, reason). A folder made outside the layer is not in the creation journal itself, so each entry says
# why a withheld save still removes what lies in it, or why the folder is not the run's to remove. A new raw call, or a call moved onto
# data_cache.make_folder, fails until the entry is changed.
FOLDER_SITES: dict[str, tuple[int, str]] = {
    "tests/e2e/bronze_clinical_lab.py": (2, RUN_SCRATCH),
    "tests/e2e/bronze_decode.py": (12, RUN_SCRATCH),
    "tests/e2e/bronze_host.py": (1, FETCH_SCRIPT),
    "tests/e2e/catalog_proof.py": (1, RUN_SCRATCH),
    "tests/e2e/commit_guards.py": (4, JOURNALED_AT_ONCE),
    "tests/e2e/deployed_faults.py": (1, OWNER_PENDING),
    "tests/e2e/gold_dimensions.py": (1, RUN_SCRATCH),
    "tests/e2e/record_load.py": (4, RUN_SCRATCH),
    "tests/e2e/secret_sinks.py": (14, RUN_SCRATCH),
    "tests/e2e/signal_profile.py": (2, RUN_SCRATCH),
    "tests/e2e/silver_cases.py": (3, RUN_SCRATCH),
    "tests/e2e/silver_hypotension.py": (3, RUN_SCRATCH),
    "tests/e2e/silver_labels.py": (2, RUN_SCRATCH),
    "tests/e2e/silver_patient_split.py": (2, RUN_SCRATCH),
    "tests/e2e/silver_reconcile.py": (2, RUN_SCRATCH),
    "tests/e2e/silver_reconcile_sql_smoke.py": (1, SMOKE_WAREHOUSE),
    "tests/e2e/silver_signals.py": (3, RUN_SCRATCH),
    "tests/e2e/snapshot_retention.py": (1, RUN_SCRATCH),
    "tests/e2e/stack_caddy.py": (1, RUN_SCRATCH),
    "tests/e2e/stack_groups.py": (1, RUN_SCRATCH),
    "tests/e2e/stack_jobs_records.py": (2, SCRATCH_AND_EVIDENCE),
    "tests/e2e/stack_joined.py": (4, RUN_SCRATCH),
    "tests/e2e/stack_nessie.py": (1, RUN_SCRATCH),
    "tests/e2e/stack_openbao.py": (2, RUN_SCRATCH),
    "tests/e2e/stack_postgres.py": (2, RUN_SCRATCH),
    "tests/e2e/stack_replay.py": (2, LANDED_CACHE),
    "tests/e2e/stream_host.py": (3, RUN_SCRATCH),
    "tests/e2e/table_checks.py": (2, RUN_SCRATCH),
    "tests/e2e/teardown_fixtures.py": (1, TOOLS_FOLDER),
    "tests/fast/data_cache.py": (6, LAYER_OWN),
    "tests/fast/git_fixture.py": (3, UNIT_FIXTURE),
    "tests/fast/local_secrets.py": (1, SECRETS_FOLDER),
    "tests/fast/read_audit.py": (1, UNIT_FIXTURE),
    "tests/fast/run_folders_stand_in.py": (3, UNIT_FIXTURE),
    "tests/fast/run_registry.py": (2, JOURNALED_AT_ONCE),
    "tests/fast/run_save.py": (3, JOURNALED_AT_ONCE),
    "tests/fast/stream_host_support.py": (1, UNIT_FIXTURE),
    "tests/fast/tool_answers.py": (1, UNIT_FIXTURE),
}

# The unit-test classes (``unittest.TestCase`` subclasses) of a file that the scan leaves out, with their reason: only those classes, never the module's other
# code (the helper functions that they call are scanned).
UNIT_TEST_CLASSES = {"tests/e2e/silver_reconcile_selftest.py": SELF_TEST}
# A file that the scan leaves out whole, with its reason.
UNSCANNED: dict[str, str] = {}


def layer_call(node: ast.Call) -> bool:
    """Whether the call is a call of the layer: ``data_cache.<name>(...)`` or ``run_save.<name>(...)``."""
    return isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name) and node.func.value.id in LAYER


def unit_test_calls(tree: ast.AST) -> set[ast.AST]:
    """Every node inside a class that derives from ``unittest.TestCase``."""
    return {
        inner
        for node in ast.walk(tree)
        if isinstance(node, ast.ClassDef) and any(ast.unparse(base) == "unittest.TestCase" for base in node.bases)
        for inner in ast.walk(node)
    }


def raw_writes(source: str, *, unit_tests: bool = False) -> list[tuple[int, str, str]]:
    """The calls of ``source`` that write or move a file and are not calls of the layer, as (line, enclosing function, call text). With ``unit_tests`` the
    calls inside its ``unittest.TestCase`` classes are left out."""
    tree = ast.parse(source)
    scopes = scan.enclosing(tree)
    names = scan.aliases(tree)
    constants = scan.imported_constants(tree)
    skipped = unit_test_calls(tree) if unit_tests else set()
    found = [
        (node.lineno, scopes.get(node, ""), ast.unparse(node.func))
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and node not in skipped and not layer_call(node) and scan.writes_a_file(node, names, constants)
    ]
    return sorted(found)


FOLDER_CALLS = frozenset({"mkdir", "makedirs", "mkdtemp"})


def raw_folders(source: str, *, unit_tests: bool = False) -> list[tuple[int, str, str]]:
    """The calls of ``source`` that make a folder (``mkdir``, ``os.makedirs``, ``tempfile.mkdtemp``, behind a placement or not) and are not calls of the layer
    (``data_cache.make_folder`` makes the folder and journals it), as (line, enclosing function, call text). A folder that is made outside the layer is not in
    the creation journal itself: it is removed by a withheld save only when it lies in a folder that the run made. With ``unit_tests`` the calls inside its
    ``unittest.TestCase`` classes are left out."""
    tree = ast.parse(source)
    scopes = scan.enclosing(tree)
    skipped = unit_test_calls(tree) if unit_tests else set()
    found = [
        (node.lineno, scopes.get(node, ""), ast.unparse(node.func))
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and node not in skipped
        and not layer_call(node)
        and ((isinstance(node.func, ast.Attribute) and node.func.attr in FOLDER_CALLS) or (isinstance(node.func, ast.Name) and node.func.id in FOLDER_CALLS))
    ]
    return sorted(found)


def runner_files() -> list[str]:
    """Every Python file of ``tests/e2e``, and each helper of ``tests/fast`` that is not a test, as a path relative to the repository."""
    found = [str(path.relative_to(ROOT)) for folder in SCANNED_FOLDERS for path in sorted((ROOT / folder).rglob("*.py")) if "__pycache__" not in path.parts]
    found += [str(path.relative_to(ROOT)) for path in sorted((ROOT / HELPERS_OF).glob("*.py")) if not path.name.startswith("test_")]
    return found


def violations(files: dict[str, str], allowed: dict[tuple[str, str, str], tuple[int, str]]) -> tuple[list[str], list[str]]:
    """The raw writes that no entry of ``allowed`` covers, and the entries that no call matches (or whose count is wrong): (unlisted, stale)."""
    seen: dict[tuple[str, str, str], list[int]] = {}
    for name, source in files.items():
        for line, scope, text in raw_writes(source, unit_tests=name in UNIT_TEST_CLASSES):
            seen.setdefault((name, scope, text), []).append(line)
    unlisted = [
        f"{key[0]}:{line} {key[1] or '<module>'}: {key[2]}"
        for key, lines in sorted(seen.items())
        for line in (lines[allowed[key][0] :] if key in allowed else lines)
    ]
    stale = [f"{key}: {count} listed, {len(seen.get(key, []))} found" for key, (count, _) in sorted(allowed.items()) if len(seen.get(key, [])) != count]
    return unlisted, stale


def folder_violations(files: dict[str, str], allowed: dict[str, tuple[int, str]]) -> tuple[list[str], list[str]]:
    """The raw folder creations that no entry of ``allowed`` covers (a file with no entry, or more calls than its entry counts) and the entries that count
    more calls than the file holds, so that the list never keeps a site that was moved onto the layer: (unlisted, stale)."""
    unlisted: list[str] = []
    stale: list[str] = []
    seen: dict[str, list[tuple[int, str, str]]] = {name: raw_folders(source, unit_tests=name in UNIT_TEST_CLASSES) for name, source in files.items()}
    for name, sites in sorted(seen.items()):
        counted = allowed[name][0] if name in allowed else 0
        unlisted += [f"{name}:{line} {scope or '<module>'}: {text}" for line, scope, text in sites[counted:]]
    stale = [f"{name}: {count} listed, {len(seen.get(name, []))} found" for name, (count, _) in sorted(allowed.items()) if len(seen.get(name, [])) < count]
    return unlisted, stale


# The calls of ``data_cache.remove_created`` whose result is not used, as (file, enclosing function) -> reason. Every other caller uses the list of what could
# not be removed (rule D-N4.8).
UNCHECKED_REMOVALS = {
    ("tests/fast/run_save.py", "stage"): (
        "The cleanup of a failed or interrupted write of a part file, on the way to re-raising the error: a part file that stays is met by the check that "
        "the next write of the record and its label makes first (commit: foreign, remove_verified), which refuses the save"
    ),
    ("tests/e2e/run_record.py", "Record.write_record"): (
        "The cleanup of a failed or interrupted write of a part file, on the way to re-raising the error: the next write of the record checks the part names "
        "again (invalidate: foreign, remove_verified) and refuses to go on when one stays"
    ),
}


def unchecked_removals(source: str) -> list[tuple[int, str]]:
    """The calls of ``data_cache.remove_created`` in ``source`` that stand alone as a statement, so that their result is dropped: (line, enclosing function)."""
    tree = ast.parse(source)
    scopes = scan.enclosing(tree)
    return sorted(
        (node.value.lineno, scopes.get(node.value, ""))
        for node in ast.walk(tree)
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call) and ast.unparse(node.value.func) == "data_cache.remove_created"
    )


FOLDER_PLANTS = {
    "Path.mkdir": "def f(p):\n    p.mkdir()\n",
    "Path.mkdir with parents": "def f(p):\n    (p / 'a').mkdir(parents=True, exist_ok=True)\n",
    "os.makedirs": "import os\n\n\ndef f(p):\n    os.makedirs(p, exist_ok=True)\n",
    "os.mkdir": "import os\n\n\ndef f(p):\n    os.mkdir(p, 0o700)\n",
    "tempfile.mkdtemp": "import tempfile\n\n\ndef f(p):\n    return tempfile.mkdtemp(dir=p)\n",
    "a folder behind a placement": "def f(p):\n    data_cache.write_path(p).mkdir()\n",
}
FOLDER_LAYER_CALLS = (
    "def f(p):\n    data_cache.make_folder(p, parents=True)\n",
    "def f(p):\n    return p.is_dir() and list(p.iterdir())\n",
)


PLANTS = {
    "Path.write_text": "def f(p):\n    p.write_text('x')\n",
    "Path.write_bytes": "def f(p):\n    p.write_bytes(b'x')\n",
    "open for writing": "def f(p):\n    with open(p, 'w') as h:\n        h.write('x')\n",
    "Path.open for exclusive creation": "def f(p):\n    with p.open('xb') as h:\n        h.write(b'x')\n",
    "open for appending": "def f(p):\n    open(p, 'a').close()\n",
    "shutil.copyfile": "import shutil\n\n\ndef f(a, b):\n    shutil.copyfile(a, b)\n",
    "shutil.copy2": "import shutil\n\n\ndef f(a, b):\n    shutil.copy2(a, b)\n",
    "shutil.copytree": "import shutil\n\n\ndef f(a, b):\n    shutil.copytree(a, b)\n",
    "os.replace": "import os\n\n\ndef f(a, b):\n    os.replace(a, b)\n",
    "a renamed shutil write": "from shutil import copyfile as put\n\n\ndef f(a, b):\n    put(a, b)\n",
    "a write behind a placement": "def f(p):\n    data_cache.write_path(p).write_text('x')\n",
}
LAYER_CALLS = (
    "def f(p):\n    data_cache.write_text(p, 'x')\n",
    "def f(p):\n    data_cache.write_bytes(p, b'x')\n",
    "def f(p):\n    run_save.write_text(p, 'x')\n",
    "def f(a, b):\n    data_cache.copy_file(a, b)\n    data_cache.copy_tree(a, b)\n",
    "def f(p):\n    with data_cache.open_file(p, 'x') as h:\n        h.write('x')\n",
    "def f(p):\n    return p.read_text() + str(p.stat())\n",
)


class ScanFindsEachPatternTests(unittest.TestCase):
    def test_the_scan_finds_one_planted_write_for_each_pattern(self) -> None:
        for name, source in PLANTS.items():
            with self.subTest(name):
                self.assertEqual(1, len(raw_writes(source)), source)

    def test_a_call_of_the_layer_and_a_read_are_not_reported(self) -> None:
        for source in LAYER_CALLS:
            with self.subTest(source):
                self.assertEqual([], raw_writes(source))

    def test_a_planted_write_outside_the_layer_and_the_list_is_reported(self) -> None:
        unlisted, stale = violations({"tests/e2e/planted.py": PLANTS["Path.write_text"]}, {})
        self.assertEqual((["tests/e2e/planted.py:2 f: p.write_text"], []), (unlisted, stale))

    def test_a_listed_call_passes_only_for_its_function_and_its_count(self) -> None:
        source = "def f(p):\n    p.write_text('x')\n    p.write_text('y')\n\n\ndef g(p):\n    p.write_text('z')\n"
        listed = {("tests/e2e/planted.py", "f", "p.write_text"): (2, "a reason")}
        unlisted, stale = violations({"tests/e2e/planted.py": source}, listed)
        self.assertEqual((["tests/e2e/planted.py:7 g: p.write_text"], []), (unlisted, stale))
        unlisted, stale = violations({"tests/e2e/planted.py": source}, {("tests/e2e/planted.py", "f", "p.write_text"): (1, "a reason")})
        self.assertEqual(2, len(unlisted))
        self.assertEqual(1, len(stale))

    def test_a_list_entry_that_matches_no_call_is_stale(self) -> None:
        unlisted, stale = violations({"tests/e2e/planted.py": "def f():\n    return 1\n"}, {("tests/e2e/planted.py", "f", "p.write_text"): (1, "a reason")})
        self.assertEqual(([], 1), (unlisted, len(stale)))


class ScanFindsEachFolderTests(unittest.TestCase):
    def test_the_scan_finds_one_planted_folder_for_each_pattern(self) -> None:
        for name, source in FOLDER_PLANTS.items():
            with self.subTest(name):
                self.assertEqual(1, len(raw_folders(source)), source)

    def test_a_call_of_the_layer_and_a_read_are_not_reported(self) -> None:
        for source in FOLDER_LAYER_CALLS:
            with self.subTest(source):
                self.assertEqual([], raw_folders(source))

    def test_a_planted_folder_outside_the_layer_and_the_list_is_reported_and_a_listed_one_passes_only_for_its_count(self) -> None:
        unlisted, stale = folder_violations({"tests/e2e/planted.py": FOLDER_PLANTS["Path.mkdir"]}, {})
        self.assertEqual((["tests/e2e/planted.py:2 f: p.mkdir"], []), (unlisted, stale))
        two = "def f(p):\n    p.mkdir()\n    (p / 'a').mkdir()\n"
        unlisted, stale = folder_violations({"tests/e2e/planted.py": two}, {"tests/e2e/planted.py": (1, "a reason")})
        self.assertEqual((1, []), (len(unlisted), stale))
        unlisted, stale = folder_violations({"tests/e2e/planted.py": "def f():\n    return 1\n"}, {"tests/e2e/planted.py": (1, "a reason")})
        self.assertEqual(([], 1), (unlisted, len(stale)))


class UncheckedRemovalTests(unittest.TestCase):
    def test_the_scan_finds_a_removal_whose_result_is_dropped_and_passes_one_that_is_used(self) -> None:
        dropped = "def f(p):\n    data_cache.remove_created(p)\n"
        used = "def f(p):\n    left = data_cache.remove_created(p)\n    return not left\n"
        inline = "def f(p):\n    if data_cache.remove_created(p):\n        return 1\n    return 0\n"
        self.assertEqual([(2, "f")], unchecked_removals(dropped))
        self.assertEqual(([], []), (unchecked_removals(used), unchecked_removals(inline)))


class TamperSitesTests(unittest.TestCase):
    def test_the_tamper_entries_are_only_in_the_teardown_fixtures_functions_that_the_lead_named(self) -> None:
        sites = [key for key, (_, reason) in ALLOWED.items() if TAMPER in reason]
        self.assertTrue(sites)
        self.assertEqual([], [key for key in sites if key[0] != TAMPER_FILE or key[1] not in TAMPER_FUNCTIONS])

    def test_a_tamper_write_in_another_file_or_function_is_reported_and_a_new_site_in_the_fixtures_too(self) -> None:
        allowed = {key: value for key, value in ALLOWED.items() if TAMPER in value[1]}
        plant = "def receipt_cases(fixture):\n    receipt.write_bytes(b'x')\n"
        other_file, _ = violations({"tests/e2e/other_runner.py": plant}, allowed)
        other_function, _ = violations({TAMPER_FILE: "def another_case(fixture):\n    receipt.write_bytes(b'x')\n"}, allowed)
        extra, _ = violations(
            {TAMPER_FILE: "def receipt_cases(fixture):\n    receipt.write_bytes(b'a')\n    receipt.write_bytes(b'b')\n    receipt.write_bytes(b'c')\n"}, allowed
        )
        self.assertEqual((1, 1, 1), (len(other_file), len(other_function), len(extra)))


class RunnerWritesTests(unittest.TestCase):
    def sources(self) -> dict[str, str]:
        return {name: (ROOT / name).read_text() for name in runner_files() if (ROOT / name).is_file() and name not in UNSCANNED}

    def test_the_scan_reaches_the_runners_and_the_helpers(self) -> None:
        found = self.sources()
        for name in ("tests/e2e/run_record.py", "tests/fast/run_save.py", "tests/fast/data_cache.py"):
            self.assertIn(name, found)
        # A runner that Git ignores is not in a clean checkout.
        ignored = "tests/e2e/secret_sinks.py"
        self.assertEqual((ROOT / ignored).is_file(), ignored in found)
        self.assertFalse([name for name in found if Path(name).name.startswith("test_") and name.startswith("tests/fast/")])

    def test_no_runner_writes_a_file_outside_the_layer_or_the_list(self) -> None:
        sources = self.sources()
        # A runner that Git ignores is not in a clean checkout: its entries are not checked then.
        listed = {key: value for key, value in ALLOWED.items() if key[0] in sources}
        self.assertEqual(([], []), violations(sources, listed))

    def test_no_runner_makes_a_folder_outside_the_layer_or_the_list(self) -> None:
        sources = self.sources()
        listed = {name: value for name, value in FOLDER_SITES.items() if name in sources}
        self.assertEqual(([], []), folder_violations(sources, listed))

    def test_every_call_of_remove_created_uses_its_result_or_is_on_the_list(self) -> None:
        sources = self.sources()
        found = {(name, scope): line for name, source in sources.items() for line, scope in unchecked_removals(source)}
        listed = {key for key in UNCHECKED_REMOVALS if key[0] in sources}
        self.assertEqual(([], []), (sorted(set(found) - set(UNCHECKED_REMOVALS)), sorted(listed - set(found))))

    def test_no_call_of_the_layer_names_an_adopt_parameter(self) -> None:
        # The layer adopts no file that the run did not make (rule D-N4.6): a call that still passes ``adopt`` is a call of the old layer.
        found = [
            f"{name}:{node.lineno}"
            for name, source in self.sources().items()
            for node in ast.walk(ast.parse(source))
            if isinstance(node, ast.Call) and layer_call(node) and any(keyword.arg == "adopt" for keyword in node.keywords)
        ]
        self.assertEqual([], found)
        planted = ast.parse("data_cache.write_text(p, 'x', adopt=True)\n")
        calls = [node for node in ast.walk(planted) if isinstance(node, ast.Call)]
        self.assertTrue(any(layer_call(node) and any(keyword.arg == "adopt" for keyword in node.keywords) for node in calls))

    def test_the_replay_reason_names_both_forms_of_its_landed_cache(self) -> None:
        # The landed cache of the replay is the run's scratch folder p8_replay_landed when --landed-cache is not given, and the owner's folder when it is:
        # the reason of its folder sites must say what happens to the folders made in each.
        name = "tests/e2e/stack_replay.py"
        if not (ROOT / name).is_file():
            self.skipTest("the replay runner is not in this checkout")
        play = next(node for node in ast.walk(ast.parse((ROOT / name).read_text())) if isinstance(node, ast.FunctionDef) and node.name == "play")
        self.assertTrue(
            "landed_cache or run_registry.scratch_folder(run.registry, 'p8_replay_landed')" in ast.unparse(play),
            "the replay does not choose its landed cache as the reason says",
        )
        reason = FOLDER_SITES[name][1]
        for named in ("--landed-cache", "p8_replay_landed", "writable_folder", "service_run_folder", "fill_landed_cache"):
            self.assertIn(named, reason)

    def test_every_list_entry_gives_a_reason(self) -> None:
        self.assertEqual([], [name for name, (count, reason) in FOLDER_SITES.items() if count < 1 or len(reason) < 20])
        self.assertEqual([], [key for key, (count, reason) in ALLOWED.items() if count < 1 or len(reason) < 20])
        self.assertEqual([], [key for key, reason in UNCHECKED_REMOVALS.items() if len(reason) < 20])
        self.assertEqual([], [name for name, reason in UNSCANNED.items() if len(reason) < 20])
        self.assertEqual([], [name for name, reason in UNIT_TEST_CLASSES.items() if len(reason) < 20])


if __name__ == "__main__":
    unittest.main()

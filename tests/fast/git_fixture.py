"""A temporary Git repository for fast tests that run the repository checks as a hook or CI would."""

from __future__ import annotations

import hashlib
import json
import os
import sys
import tempfile
import unicodedata
import unittest
from collections.abc import Iterable
from pathlib import Path

from scripts.process import CompletedProcess, run_command

ROOT = Path(__file__).resolve().parents[2]
TIMEOUT_SECONDS = 60
# The modes of a plain file, and the attributes that change what a checkout writes or what Git takes for text.
PLAIN_MODES = {"100644", "100755"}
TEXT_ATTRIBUTES = ("working-tree-encoding", "eol", "filter", "diff", "text")


class ScanRefusal(Exception):
    """A form that a scan of the index does not read. The message names a path and, where there is one, a line, never the text of the file."""


def clean_git_env() -> dict[str, str]:
    """The caller's environment without any ``GIT_*`` variable. A hook runs with ``GIT_DIR`` or ``GIT_INDEX_FILE`` set to the real repository, and a
    ``git init`` or ``git add`` that inherits them changes that repository (``git init`` makes it bare, ``git add`` writes its index)."""
    return {name: value for name, value in os.environ.items() if not name.startswith("GIT_")}


def git_in(folder: Path, *arguments: str, keep_newlines: bool = False) -> CompletedProcess[str]:
    """Run Git in ``folder`` with a clean environment. Every test that makes or changes a repository outside ``TemporaryRepository`` goes through here."""
    return run_command("git", arguments, cwd=folder, env=clean_git_env(), timeout=TIMEOUT_SECONDS, check=True, keep_newlines=keep_newlines)


def index_env(root: Path) -> dict[str, str]:
    """The environment of a Git command that reads the index of ``root``: for this checkout the index that the caller names, as a commit hook does, so a check
    of the files sees what the commit holds; for any other folder that folder's own index."""
    env = clean_git_env()
    if root == ROOT and "GIT_INDEX_FILE" in os.environ:
        env["GIT_INDEX_FILE"] = os.environ["GIT_INDEX_FILE"]
    return env


def listed_files(root: Path, *options: str) -> list[str]:
    """What ``git ls-files`` lists in the index of ``root`` (``index_env``)."""
    listed = run_command("git", ["ls-files", "-z", *options], cwd=root, env=index_env(root), timeout=TIMEOUT_SECONDS, check=True, keep_newlines=True)
    return [name for name in listed.stdout.split("\0") if name]


def unstaged_files(root: Path) -> list[str]:
    """The files in the folders of ``root`` whose text in the work tree is not the one that its index holds (``index_env``): changed or deleted and not
    staged, or untracked and not ignored. A file of the root folder itself (the README, the Makefile) is not compared. An untracked file below
    ``tests/e2e`` is not named: the runners there stay out of Git, so the index never holds them and no staged text differs from them. A file that Git is
    told to ignore or to take as unchanged is not seen. The call writes nothing, the index's own times included."""
    options = ("--porcelain=v1", "-z", "--no-renames", "--untracked-files=all")
    arguments = ["--no-optional-locks", "status", *options, "--", ":(glob)*/**"]
    listed = run_command("git", arguments, cwd=root, env=index_env(root), timeout=TIMEOUT_SECONDS, check=True, keep_newlines=True)
    records = [record for record in listed.stdout.split("\0") if record and not record.startswith("?? tests/e2e/")]
    return sorted({record[3:] for record in records if record[1] != " "})


def folded_collisions(names: Iterable[str]) -> set[str]:
    """The paths of ``names`` (and of their folders) that another path names again but for case or Unicode form: a scratch copy on a volume that ignores
    case or Unicode form would write both to one place, and one would replace or join the other unseen."""
    places: dict[str, set[str]] = {}
    for name in names:
        parts = name.split("/")
        for end in range(1, len(parts) + 1):
            prefix = "/".join(parts[:end])
            places.setdefault(unicodedata.normalize("NFD", prefix).casefold(), set()).add(prefix)
    return {f"{' and '.join(sorted(spellings))}: paths that differ only by case or Unicode form" for spellings in places.values() if len(spellings) > 1}


def index_entries(root: Path, *paths: str) -> dict[str, tuple[str, str]]:
    """``(mode, object)`` of each file of ``paths`` (every file when none is named) in the index of ``root`` (``index_env``), refused unless each is a
    plain file at stage 0 with no attribute rule of ``TEXT_ATTRIBUTES`` and no other path of the same spelling but for case (``folded_collisions``): a
    symbolic link, a submodule, a conflict, a rule that changes the text or a second spelling is a form that a scan does not read, and the refusal names
    each such path."""
    listed = run_command(
        "git", ["ls-files", "--stage", "-z", "--", *paths], cwd=root, env=index_env(root), timeout=TIMEOUT_SECONDS, check=True, keep_newlines=True
    )
    entries: dict[str, tuple[str, str]] = {}
    refused: set[str] = set()
    for record in filter(None, listed.stdout.split("\0")):
        fields, _, name = record.partition("\t")
        mode, blob, stage = fields.split(" ")
        if mode not in PLAIN_MODES or stage != "0":
            refused.add(f"{name}: a symbolic link, a submodule or a conflict")
        entries[name] = (mode, blob)
    attributes = run_command(
        "git",
        ["check-attr", "--cached", "-z", "--stdin", *TEXT_ATTRIBUTES],
        cwd=root,
        env=index_env(root),
        timeout=TIMEOUT_SECONDS,
        check=True,
        keep_newlines=True,
        input_text="".join(f"{name}\0" for name in entries),
    )
    answer = attributes.stdout.split("\0")[:-1]
    refused |= {
        f"{name}: a .gitattributes rule of {attribute}"
        for name, attribute, value in zip(answer[::3], answer[1::3], answer[2::3], strict=True)
        if value != "unspecified"
    }
    refused |= folded_collisions(entries)
    if refused:
        raise ScanRefusal("; ".join(sorted(refused)))
    return entries


def tracked_tree(root: Path, folder: Path, *paths: str) -> Path:
    """Write the files of ``paths`` (every file when none is named) that the index of ``root`` holds (``index_env``) under ``folder``, byte for byte as the
    index holds them, and return ``folder``. No untracked or ignored file of ``root`` is there, and no attribute rule of the work tree or the index changes
    a byte. ``index_entries`` refuses a form that is not a plain file."""
    entries = index_entries(root, *paths)
    blobs = sorted({blob for _, blob in entries.values()})
    batch = run_command(
        "git",
        ["cat-file", "--batch"],
        cwd=root,
        env=index_env(root),
        timeout=TIMEOUT_SECONDS,
        check=True,
        keep_newlines=True,
        input_text="".join(f"{blob}\n" for blob in blobs),
    )
    data, contents, position = os.fsencode(batch.stdout), {}, 0
    for blob in blobs:
        end = data.index(b"\n", position)
        size = int(data[position:end].split(b" ")[2])
        contents[blob] = data[end + 1 : end + 1 + size]
        position = end + 2 + size
    for name, (mode, blob) in entries.items():
        target = folder / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(contents[blob])
        target.chmod(0o755 if mode == "100755" else 0o644)
    return folder


# One extracted snapshot for each state of an index, kept for the run: its folder and the blob of each file; and the listing of each index file's content.
SNAPSHOTS: dict[tuple[Path, str], tuple[tempfile.TemporaryDirectory[str], dict[str, str]]] = {}
LISTINGS: dict[tuple[Path, Path, str], dict[str, tuple[str, str]]] = {}


def index_file(base: Path) -> Path:
    """The index file of ``base`` that ``index_env`` names at this call: the commit hook's ``GIT_INDEX_FILE`` for this checkout while it is set, else
    the repository's own index, resolved each time so that a name that is gone is never followed."""
    named = os.environ.get("GIT_INDEX_FILE") if base == ROOT else None
    return (base / named).resolve() if named else Path(git_in(base, "rev-parse", "--path-format=absolute", "--git-path", "index").stdout.strip()).resolve()


def staged_listing(base: Path) -> dict[str, tuple[str, str]]:
    """``index_entries`` of every file of ``base``, listed again for each index file and each content of it: the cache is keyed on the resolved path of
    the index file that the environment names now and the SHA-256 of its bytes, so neither an index that is no longer named nor a removed one is read."""
    path = index_file(base)
    try:
        content = hashlib.sha256(path.read_bytes()).hexdigest()
    except FileNotFoundError:
        content = "absent"
    key = (base, path, content)
    if key not in LISTINGS:
        LISTINGS[key] = index_entries(base)
    return LISTINGS[key]


def staged_snapshot(base: Path = ROOT) -> tuple[Path, dict[str, str]]:
    """The one extracted tree of a check run: every file that the index of ``base`` holds (``index_env``), written byte for byte under a new scratch
    folder (``tracked_tree``), and the blob of each file. Every deploy check, every Ansible command and every reader of the deploy's files takes its
    files from this folder and runs in it, so a change that is not staged is never read and a file that Ansible or a reader loads beside another is
    the staged one. One tree is made for each state of the index and kept until the run ends."""
    entries = staged_listing(base)
    key = (base, hashlib.sha256(json.dumps(sorted(entries.items())).encode()).hexdigest())
    if key not in SNAPSHOTS:
        folder = tempfile.TemporaryDirectory(prefix="staged_snapshot_")
        tracked_tree(base, Path(folder.name))
        SNAPSHOTS[key] = (folder, {name: blob for name, (_, blob) in entries.items()})
    folder, blobs = SNAPSHOTS[key]
    return Path(folder.name), blobs


def staged_tree(base: Path = ROOT) -> Path:
    """The folder of ``staged_snapshot``."""
    return staged_snapshot(base)[0]


def shared_core_settings() -> str:
    """The ``core.*`` settings of the shared Git config that every worktree reads: ``core.bare`` there makes the main checkout lose its work tree."""
    common = Path(git_in(ROOT, "rev-parse", "--path-format=absolute", "--git-common-dir").stdout.strip())
    return git_in(ROOT, "config", "--file", str(common / "config"), "--get-regexp", r"^core\.").stdout


# Taken when the first test module imports this one, which is before any test of the run starts.
SHARED_CORE_AT_START = shared_core_settings()


class TemporaryRepository(unittest.TestCase):
    def setUp(self) -> None:
        home = tempfile.TemporaryDirectory(prefix="repo_check_cli_")
        self.addCleanup(home.cleanup)
        self.repo = Path(home.name) / "repo"
        self.repo.mkdir()
        self.env = {
            "PATH": os.environ["PATH"],
            "HOME": home.name,
            "PYTHONPATH": str(ROOT),
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_AUTHOR_NAME": "Fixture",
            "GIT_AUTHOR_EMAIL": "fixture@example.invalid",
            "GIT_COMMITTER_NAME": "Fixture",
            "GIT_COMMITTER_EMAIL": "fixture@example.invalid",
        }
        self.git("init", "--quiet", "--initial-branch", "main")

    def other_repository(self) -> Path:
        """Make a second repository and return its Git folder, for a test that sets the caller's Git environment to it."""
        other = self.repo.parent / "other"
        other.mkdir()
        run_command("git", ["init", "--quiet"], cwd=other, env=self.env, timeout=TIMEOUT_SECONDS, check=True)
        return other / ".git"

    def git(self, *args: str) -> CompletedProcess[str]:
        return run_command("git", args, cwd=self.repo, env=self.env, timeout=TIMEOUT_SECONDS, check=True)

    def check(self, *args: str) -> CompletedProcess[str]:
        return run_command(sys.executable, ["-m", "scripts.quality.repo_checks", *args], cwd=self.repo, env=self.env, timeout=TIMEOUT_SECONDS)

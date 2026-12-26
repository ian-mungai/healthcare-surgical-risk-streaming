"""The export manifest of a run folder: every evidence file with its hash, and the readback check against it."""

from __future__ import annotations

import fnmatch
import hashlib
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from scripts.ingestion.closed import ClosedInputError
from scripts.ingestion.folder import list_files
from scripts.ingestion.notice import Problem, Refusal
from scripts.ingestion.output_file import replace_owned_file

EVIDENCE_PATTERNS = (
    "inventory.json",
    "created.json",
    "pre_provisioned.json",
    "retained.json",
    "plans/*_binding.json",
    "teardown/approved_inventory.json",
    "acceptance/*.json",
)
REQUIRED_EVIDENCE = ("inventory.json",)


def evidence_files(folder: Path) -> list[str]:
    """Every file of the run folder that is named evidence, as sorted relative paths.

    Raw plans and tool output hold private infrastructure values and are never evidence: the plan bindings carry their hashes.
    """
    paths = [path.relative_to(folder).as_posix() for path in list_files(folder, "*", recursive=True, follow_links=False)]
    return sorted(path for path in paths if any(fnmatch.fnmatchcase(path, pattern) for pattern in EVIDENCE_PATTERNS))


def build_manifest(folder: Path, run_id: str, commit: str) -> dict[str, Any]:
    files = [
        {"path": path, "sha256": hashlib.sha256((folder / path).read_bytes()).hexdigest(), "bytes": (folder / path).stat().st_size}
        for path in evidence_files(folder)
    ]
    return {"run_id": run_id, "commit": commit, "files": files}


def manifest_sha256(manifest: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def readback_problems(manifest: dict[str, Any], folder: Path) -> list[Problem]:
    """Each file that is missing from the folder, differs from its manifest hash or is not in the manifest."""
    problems: list[Problem] = []
    listed = {item["path"]: item["sha256"] for item in manifest["files"]}
    for path, expected in listed.items():
        target = folder / path
        if not target.is_file():
            problems.append(Problem(Refusal.READBACK_FILE_MISSING, f"missing from the readback: {path}"))
        elif hashlib.sha256(target.read_bytes()).hexdigest() != expected:
            problems.append(Problem(Refusal.READBACK_HASH_DIFFERS, f"differs from its manifest hash: {path}"))
    unlisted = [path for path in evidence_files(folder) if path not in listed]
    return problems + [Problem(Refusal.READBACK_FILE_UNLISTED, f"not in the manifest: {path}") for path in unlisted]


def manifest_problems(manifest: dict[str, Any]) -> list[Problem]:
    """Each path that is not a plain relative path or is listed twice, and each required file that is missing."""
    problems: list[Problem] = []
    seen: set[str] = set()
    for item in manifest["files"]:
        path = str(item["path"])
        parts = path.split("/")
        if not path or path.startswith("/") or any(part in ("", ".", "..") for part in parts) or "\\" in path:
            problems.append(Problem(Refusal.MANIFEST_PATH_FORM, f"manifest path is not a plain relative path: {path!r}"))
        elif path in seen:
            problems.append(Problem(Refusal.MANIFEST_PATH_TWICE, f"manifest lists a path twice: {path}"))
        seen.add(path)
    return problems + [
        Problem(Refusal.MANIFEST_EVIDENCE_MISSING, f"required evidence is not in the manifest: {path}") for path in REQUIRED_EVIDENCE if path not in seen
    ]


def archive_problems(manifest: dict[str, Any], members: list[str]) -> list[Problem]:
    """Each archive member the manifest does not list or the archive holds twice, and each listed file the archive does not hold."""
    listed = [str(item["path"]) for item in manifest["files"]]
    twice = sorted({name for name in members if members.count(name) > 1})
    unlisted = sorted(set(members) - set(listed))
    problems = [Problem(Refusal.ARCHIVE_MEMBER_REPEATED, f"in the archive more than once: {name}") for name in twice]
    problems += [Problem(Refusal.ARCHIVE_MEMBER_UNLISTED, f"in the archive and not in the manifest: {name}") for name in unlisted]
    missing = [path for path in listed if path not in members]
    return problems + [Problem(Refusal.ARCHIVE_FILE_MISSING, f"in the manifest and not in the archive: {path}") for path in missing]


def kept_reasons(folder: Path, name: str, problems: Sequence[Problem]) -> bool:
    """Keep one code for each problem kind of a refusal, each once and in one order, in the run's ``folder`` as ``name``, and give whether the file was
    kept: the command then shows the one row that says where it is, or that it could not be kept. No path or text of a problem is kept (owner, Dec 8 2026)."""
    kinds = sorted({problem.code.value for problem in problems})
    try:
        replace_owned_file(folder / name, "".join(f"{kind}\n" for kind in kinds), state_root=folder)
    except OSError, ClosedInputError:
        return False
    return True

"""Check the README review record against the staged files before a commit.

Before the first release tag, each commit reviews ``README.md`` only. Run from the repository root:
``.venv/bin/python -m scripts.quality.documentation_review prepare --reviewer NAME --reviewed-at UTC`` drafts the pending entry after the
changes are staged. Read the README against the staged files, then set its outcome (``current``, ``updated`` or ``historical``) and its
notes in ``.documentation_review.json``, which Git ignores. ``check`` compares the record with the staged snapshot. ``check-untracked``
is the hosted check: it needs no record and only confirms that the record is ignored and not tracked. Every command refuses an index entry
whose first path part begins with the record's name in any letter case: the record, a case variant of it, which a case-insensitive disk
makes the same file, and a file named after it, such as a temporary file that an earlier ``prepare`` could leave.

The record is JSON with five fields: ``schema_version`` (the integer 1), ``reviewer``, ``reviewed_at_utc``, ``snapshot_sha256`` and
``documents``. Each document has ``path``, its staged ``blob``, ``outcome`` and ``notes``. The snapshot is the SHA-256 of the sorted
``[path, mode, blob]`` rows of the whole index as compact ASCII JSON, so a change to any staged file asks for a fresh review.
The snapshot leaves the record out, so it cannot show that the record was untracked. A local record that says what a record tracked by the
head commit says, such as the file that ``git rm --cached`` leaves, is therefore stale: ``check`` refuses it, and ``prepare``, with or
without ``--refresh``, drafts it again for the staged files. The staged removal of the record makes that draft pending, and a fresh review
of the draft is kept.
A pending entry never sticks: ``prepare`` drafts it again and ``check`` fails on it until the outcome is ``current``, ``updated`` or
``historical``.
``prepare --refresh`` carries the outcome of an earlier record to the new staged snapshot only when all of these hold: the record passes
``check`` against the head commit's tree, so its snapshot names that commit; and every staged change since the head commit is to a Markdown
file (``*.md``) other than ``README.md``. Any other staged change, to ``README.md``, to a file that is not Markdown (also a link with a
Markdown name) or to a path in a mixed change, drafts a pending entry, and ``prepare`` prints the cause. A new worktree takes the outcome from
the main checkout's record in the same way. This module does not run ``make`` and does not read the ``Makefile``. Each call writes the record with
``replace_owned_file``: through a temporary file of its own in the repository root, ``.<8 hex digits>.part``, which Git ignores and which is
removed after a failed write, so two calls at once never publish each other's draft. A pass shows that the review was declared and is
current, not that it was well done.
"""

from __future__ import annotations

import hashlib
import json
import re
import shlex
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import cast

from scripts.ingestion.closed import ClosedInputError, QuietParser
from scripts.ingestion.output_file import replace_owned_file
from scripts.process import ProcessGroupSurvived, TimeoutExpired, run_command
from scripts.quality.repo_checks import Finding, git, report

RECORD = ".documentation_review.json"
DOCUMENT = "README.md"
REGULAR = {"100644", "100755"}
MARKDOWN = ".md"
RULE = "the README has a recorded review outcome that matches the staged files before every commit"
FIX = "stage the intended files, prepare the review, read the README and complete its outcome and notes in the ignored local record"
OUTCOMES = {"current", "updated", "historical"}
FIELDS = {"schema_version", "reviewer", "reviewed_at_utc", "snapshot_sha256", "documents"}
ENTRY_FIELDS = {"path", "blob", "outcome", "notes"}
CARRIED = re.compile(r"^(?:Carried forward from the review at [^ ]+ \(blob unchanged\): )+")
GIT_TIMEOUT_SECONDS = 60


class ReviewError(ValueError):
    """The review record or the Git state does not allow a pass."""


def index_files() -> dict[str, tuple[str, str]]:
    """The mode and blob of every staged path except the record itself. An unresolved conflict is refused."""
    files = {}
    for entry in git("ls-files", "--stage", "-z", keep_newlines=True).split("\0"):
        if not entry:
            continue
        metadata, path = entry.split("\t", 1)
        mode, blob, stage = metadata.split()
        if stage != "0":
            raise ReviewError(f"{path!r}: unresolved index conflict; resolve it before reviewing")
        if path != RECORD:
            files[path] = (mode, blob)
    return files


def is_record(path: str) -> bool:
    """Whether ``path`` is the root record, or lies under its name, in any letter case: a case-insensitive disk makes each of them one file."""
    return path.split("/", 1)[0].casefold() == RECORD.casefold()


def is_named_after_record(path: str) -> bool:
    """Whether the first part of ``path``, a root file or folder, begins with the record's name in any letter case."""
    return path.split("/", 1)[0].casefold().startswith(RECORD.casefold())


def require_untracked() -> None:
    tracked = [path for path in git("ls-files", "-z", keep_newlines=True).split("\0") if path and is_named_after_record(path)]
    if tracked:
        fix = f"untrack it with git rm --cached -- {shlex.quote(tracked[0])}"
        raise ReviewError(f"the review record and every root file named after it must stay local; {fix}")
    if run_command("git", ["check-ignore", "-q", "--", RECORD], timeout=GIT_TIMEOUT_SECONDS).returncode:
        raise ReviewError(f"the review record must be ignored; add /{RECORD} to .gitignore")


def snapshot(files: dict[str, tuple[str, str]]) -> str:
    rows = sorted([path, mode, blob] for path, (mode, blob) in files.items() if path != RECORD)
    return hashlib.sha256(json.dumps(rows, ensure_ascii=True, separators=(",", ":")).encode()).hexdigest()


def head_files() -> dict[str, tuple[str, str]] | None:
    """The mode and blob of every path in the head commit's tree, also the record when the head tracks it, or None when there is no commit."""
    if run_command("git", ["rev-parse", "--verify", "--quiet", "HEAD^{commit}"], timeout=GIT_TIMEOUT_SECONDS).returncode:
        return None
    files = {}
    for entry in git("ls-tree", "-r", "-z", "HEAD", keep_newlines=True).split("\0"):
        if entry:
            metadata, path = entry.split("\t", 1)
            mode, _, blob = metadata.split()
            files[path] = (mode, blob)
    return files


def is_committed_copy(record: dict[str, object]) -> bool:
    """Whether ``record`` says what a record that the head commit tracks says: the file that ``git rm --cached`` keeps, which came from Git."""
    for path, (mode, blob) in (head_files() or {}).items():
        if mode in REGULAR and is_record(path):  # only a regular file can be the kept copy; a submodule entry has no blob to read
            try:
                if parse_record(git("cat-file", "blob", blob, keep_newlines=True)) == record:
                    return True
            except ValueError, RecursionError:  # a committed record that cannot be read or compared matches nothing
                continue
    return False


def readme_blob(files: dict[str, tuple[str, str]]) -> str:
    if DOCUMENT not in files:
        raise ReviewError(f"{DOCUMENT} is not in the index; stage it and review it")
    mode, blob = files[DOCUMENT]
    if mode not in REGULAR:
        raise ReviewError(f"{DOCUMENT} must be a regular file, not a link or a submodule")
    return blob


def object_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    value: dict[str, object] = {}
    for key, item in pairs:
        if key in value:
            raise ReviewError("duplicate JSON key; keep one value for each field")
        value[key] = item
    return value


def parse_record(content: str) -> dict[str, object]:
    try:
        value: object = json.loads(content, object_pairs_hook=object_pairs)
    except json.JSONDecodeError as error:
        raise ReviewError(f"invalid JSON at line {error.lineno}; repair the record") from error
    except ReviewError:
        raise
    except (ValueError, RecursionError) as error:  # such as a number with too many digits to convert, or nesting too deep to read
        raise ReviewError("a value in the record cannot be read; repair the record") from error
    if not isinstance(value, dict):
        raise ReviewError("the record must be a JSON object")
    return cast(dict[str, object], value)


def read_local_record(path: Path) -> dict[str, object]:
    """The record in the local file ``path``. A file that is not UTF-8 is refused with the way to repair it."""
    try:
        content = path.read_text(encoding="utf-8")
    except UnicodeDecodeError as error:
        raise ReviewError("the local record is not valid UTF-8; save it as UTF-8, or delete it and regenerate it with prepare") from error
    return parse_record(content)


def utc_time(value: object) -> str:
    if not isinstance(value, str) or len(value) != 20:
        raise ReviewError("reviewed_at_utc must use YYYY-MM-DDTHH:MM:SSZ")
    try:
        datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError as error:
        raise ReviewError("reviewed_at_utc must be a valid UTC time in YYYY-MM-DDTHH:MM:SSZ form") from error
    return value


def check_header(record: dict[str, object]) -> None:
    if set(record) != FIELDS or type(record.get("schema_version")) is not int or record.get("schema_version") != 1:
        raise ReviewError("schema_version must be 1 and all five documented fields must be present, with no unknown field")
    reviewer = record["reviewer"]
    if not isinstance(reviewer, str) or not reviewer.strip():
        raise ReviewError("reviewer must name the person or agent that reviewed the README")
    utc_time(record["reviewed_at_utc"])


def check_documents(items: object, files: dict[str, tuple[str, str]]) -> None:
    """Every entry must be the staged README once, on its staged blob, with a resolved outcome and notes."""
    blob = readme_blob(files)
    if not isinstance(items, list):
        raise ReviewError("documents must be a list of review outcomes")
    seen = set()
    for item in items:
        if not isinstance(item, dict) or set(item) != ENTRY_FIELDS:
            raise ReviewError("each document needs exactly path, blob, outcome and notes")
        path = item["path"]
        if path != DOCUMENT or path in seen:
            raise ReviewError("the documents list holds an extra, invalid or duplicate path; only README.md is reviewed")
        seen.add(path)
        if item["blob"] != blob:
            raise ReviewError(f"{path}: the reviewed blob differs from the staged README; review its staged content")
        if item["outcome"] == "pending":
            raise ReviewError(f"{path}: the review is pending; read the README and set the outcome to current, updated or historical with notes")
        if not isinstance(item["outcome"], str) or item["outcome"] not in OUTCOMES:
            raise ReviewError(f"{path}: review unresolved; use current, updated or historical after reading the README")
        if not isinstance(item["notes"], str) or not item["notes"].strip():
            raise ReviewError(f"{path}: describe what was checked and any correction or limit")
    if not seen:
        raise ReviewError(f"{DOCUMENT}: missing review outcome")


def validate(record: dict[str, object], files: dict[str, tuple[str, str]]) -> None:
    check_header(record)
    readme_blob(files)
    if record["snapshot_sha256"] != snapshot(files):
        raise ReviewError("staged files changed since review; review the changes and refresh the evidence")
    check_documents(record["documents"], files)


def carry_blocker(old: dict[str, object], files: dict[str, tuple[str, str]]) -> str | None:
    """Why the earlier record's outcome cannot be carried to the staged ``files``, or None when it can. See the module docstring."""
    head = head_files()
    if head is None or old.get("snapshot_sha256") != snapshot(head):
        return "the earlier review names no commit of this checkout's head"
    try:
        validate(old, head)
    except ReviewError as error:
        return f"the earlier review does not pass check at the commit it names: {error}"
    for path in sorted(set(files) | set(head)):
        before, after = head.get(path), files.get(path)
        if before == after:
            continue
        if path == DOCUMENT:
            return f"{DOCUMENT} is staged; review it again"
        if not path.endswith(MARKDOWN):
            return f"{path} is staged and is not a Markdown document other than {DOCUMENT}"
        if any(side is not None and side[0] not in REGULAR for side in (before, after)):
            return f"{path} is, or was, a link or a submodule, not a regular Markdown file"
    return None


def carried(old: dict[str, object], files: dict[str, tuple[str, str]]) -> tuple[dict[str, str] | None, str]:
    """The README entry of an earlier record, with the time of the earlier review in its notes, or None and the cause."""
    reason = carry_blocker(old, files) if old else "there is no earlier review"
    if reason:
        return None, reason
    entry = cast(list[dict[str, str]], old["documents"])[0]
    notes = entry["notes"]
    if not CARRIED.sub("", notes).strip():
        return None, "the earlier review has no notes"
    prefix = f"Carried forward from the review at {old['reviewed_at_utc']} (blob unchanged): "
    return {**entry, "blob": readme_blob(files), "notes": notes if CARRIED.match(notes) else prefix + notes}, ""


def main_checkout_record() -> dict[str, object]:
    """The main checkout's record when this is a linked worktree, or an empty record when there is none or it cannot be read."""
    main_root = Path(git("rev-parse", "--path-format=absolute", "--git-common-dir").strip()).parent
    source = main_root / RECORD
    if main_root.resolve() == Path.cwd().resolve() or not source.is_file():
        return {}
    try:
        return parse_record(source.read_text(encoding="utf-8"))
    except ReviewError, OSError, UnicodeError:
        sys.stdout.write(f"The main checkout's {RECORD} could not be read; no outcome was carried from it.\n")
        return {}


def is_pending(record: dict[str, object]) -> bool:
    """Whether the record's README entry is a pending draft."""
    documents = record.get("documents")
    return isinstance(documents, list) and any(isinstance(item, dict) and item.get("outcome") == "pending" for item in documents)


def passes(record: dict[str, object], files: dict[str, tuple[str, str]]) -> bool:
    """Whether ``record`` passes ``check`` against ``files``. Only such evidence is preserved."""
    try:
        validate(record, files)
    except ReviewError:
        return False
    return True


def prepare(files: dict[str, tuple[str, str]], reviewer: str, reviewed_at: str, *, refresh: bool) -> None:
    utc_time(reviewed_at)
    if not reviewer.strip():
        raise ReviewError("provide a reviewer that names a person or agent")
    blob = readme_blob(files)
    current = snapshot(files)
    target = Path(RECORD)
    if target.exists():
        old = read_local_record(target)
        stale_copy = is_committed_copy(old)
        if old.get("snapshot_sha256") == current and passes(old, files) and not stale_copy:
            sys.stdout.write("Existing evidence for this snapshot preserved.\n")
            return
        if old.get("snapshot_sha256") != current and not (refresh or stale_copy or is_pending(old)):
            raise ReviewError("existing evidence is stale; use prepare --refresh to draft the outcome again")
    else:
        old = main_checkout_record()
    entry, cause = carried(old, files)
    entry = entry or {"path": DOCUMENT, "blob": blob, "outcome": "pending", "notes": ""}
    record = {"schema_version": 1, "reviewer": reviewer, "reviewed_at_utc": reviewed_at, "snapshot_sha256": current, "documents": [entry]}
    root = Path.cwd()  # run() refuses every folder but the repository root
    replace_owned_file(root / RECORD, json.dumps(record, indent=2, ensure_ascii=True) + "\n", state_root=root)
    state = "carried forward the unchanged outcome" if entry["outcome"] != "pending" else f"drafted a pending outcome ({cause})"
    sys.stdout.write(f"{DOCUMENT}: {state} in {RECORD}; no new review has been attested.\n")


def run(command: str, reviewer: str, reviewed_at: str, refresh: bool) -> None:
    if Path.cwd().resolve() != Path(git("rev-parse", "--show-toplevel").strip()).resolve():
        raise ReviewError("run from the repository root")
    files = index_files()
    require_untracked()
    if command == "check-untracked":
        sys.stdout.write("documentation review: PASS (record untracked and ignored; the review itself is checked only locally)\n")
    elif command == "prepare":
        prepare(files, reviewer, reviewed_at, refresh=refresh)
    else:
        if not Path(RECORD).is_file():
            raise ReviewError("no local review record; prepare it and complete the outcome")
        record = read_local_record(Path(RECORD))
        if is_committed_copy(record):
            raise ReviewError("the local record is the copy that the last commit tracks, so it is stale; prepare it again and review the README")
        validate(record, files)
        sys.stdout.write("documentation review: PASS (README.md; staged snapshot matches)\n")
        documents = record["documents"]
        if isinstance(documents, list) and any(isinstance(item, dict) and CARRIED.match(str(item["notes"])) for item in documents):
            sys.stdout.write(f"carried: {DOCUMENT}\n")


def main() -> int:
    """Run the check or draft the evidence. A failure names the file, the rule and the fix and never repeats the record's text."""
    parser = QuietParser(description=(__doc__ or "").splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="compare the record with the staged files")
    commands.add_parser("check-untracked", help="hosted CI: confirm the record is untracked and ignored")
    draft = commands.add_parser("prepare", help="draft the pending outcome for the staged README")
    draft.add_argument("--reviewer", required=True)
    draft.add_argument("--reviewed-at", required=True)
    draft.add_argument("--refresh", action="store_true")
    args = parser.parse_args()
    try:
        run(args.command, getattr(args, "reviewer", ""), getattr(args, "reviewed_at", ""), getattr(args, "refresh", False))
    except (ReviewError, ClosedInputError, OSError, UnicodeError, subprocess.CalledProcessError, TimeoutExpired, ProcessGroupSurvived) as error:
        known = isinstance(error, (ReviewError, ProcessGroupSurvived))
        problem = str(error) if known else "a required file or program is inaccessible; check the local setup"
        return report([Finding(f"{RECORD}:1", f"documentation review: BLOCK: {problem}", RULE, FIX)])
    return 0


if __name__ == "__main__":
    sys.exit(main())

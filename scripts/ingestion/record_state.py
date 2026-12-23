"""The run's state file ``<run ID>.state.json``: what this run created, so that a retry deletes only that.

It names each object version the run wrote (read key and version ID), the load branch with the hash it was created from, and the scratch branch of each attempt
that is not deleted yet, with the hash that it was made at. It is written whole (a temporary file and a rename) right after each creation and before the next
step. A creation that a stop left unrecorded is not owned by the run on the retry: the retry refuses it and deletes nothing. Deletion uses only this evidence,
version ID by version ID and never "every version at a key", and deletes a branch only when the file records that this run created it and the catalog says
that the reference of that name is a branch whose history holds the recorded hash (the triple of kind, name and creation hash; the file holds the name and the
hash).

It names the object store and the bucket that hold those versions (``store``: ``aistor`` or ``aws_s3``, and ``bucket``), bound at the first copy that the run
records: a version ID means something only in the bucket of the store that issued it, so a state whose copies are in another store or another bucket than
the load's refuses before anything is changed (``bind_store``). A file of the form ``load_state_2`` was written by the release that read and copied on AWS
S3, so its copies are AWS S3's; it names no bucket. The form ``load_state_3`` named the store and not the bucket and was never released, so it is not read.

A file of the form ``load_state_1``, which the Airbyte release wrote, is read too, so that a finished run of that release still gives its record. Its copies
are AWS S3's as well, so a copy that it left is refused, not removed, by a load on AIStor. It holds the sync job of each table that was started and no scratch
branch, and it is written back in its own form. A run with such a file and no record is unfinished, and the load refuses it.

``RunState`` is the run's ledger of object versions as ``record_copy`` uses it: ``versions``, ``keys``, ``add`` and ``discard``.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from scripts.ingestion.closed import ClosedInputError
from scripts.ingestion.output_file import replace_owned_file
from scripts.ingestion.record_definitions import READ_PREFIX, TABLES, check_run, is_scratch_branch

STATE_FORMAT = "load_state_4"
STATE_FIELDS = ("format", "run_id", "copies", "branch", "scratch", "store", "bucket")
AWS_STATE_FORMAT = "load_state_2"
AWS_STATE_FIELDS = ("format", "run_id", "copies", "branch", "scratch")
STORES = ("aistor", "aws_s3")
AWS_STORE = "aws_s3"
AIRBYTE_STATE_FORMAT = "load_state_1"
AIRBYTE_STATE_FIELDS = ("format", "run_id", "copies", "branch", "jobs")
BRANCH_FIELDS = ("name", "created_from")
HASH = re.compile(r"[0-9a-f]{64}")
LOAD_BRANCH = re.compile(r"load_[a-z0-9][a-z0-9_]{0,63}")
BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")


class StateError(RuntimeError):
    """The state file is not of its form, or a record is not valid. The message holds no value of the file."""


class OtherStoreError(StateError):
    """The state names copy versions in another object store or bucket than the one it is bound to now: nothing may be recorded or deleted through it."""


def airbyte_jobs_of_this_form(jobs: object) -> bool:
    """The jobs of a state file of the Airbyte release: for some of the three tables, the whole number of the sync job."""
    names = {table.name for table in TABLES}
    return type(jobs) is dict and all(table in names and type(job) is int for table, job in jobs.items())


class RunState:
    def __init__(self, directory: Path, run_id: str) -> None:
        self.directory = directory
        self.run_id = check_run(run_id)
        self.path = directory / f"{run_id}.state.json"
        self.copies: dict[str, set[str]] = {}
        self.branch: tuple[str, str] | None = None
        self.scratch: dict[str, str] = {}
        self.airbyte_jobs: dict[str, int] | None = None
        self.store: str | None = None
        self.bucket: str | None = None
        if self.path.exists():
            self.read()

    def read(self) -> None:
        try:
            document = json.loads(self.path.read_text(encoding="utf-8"))
            if type(document) is not dict:
                raise ValueError
            fields = {AIRBYTE_STATE_FORMAT: AIRBYTE_STATE_FIELDS, AWS_STATE_FORMAT: AWS_STATE_FIELDS, STATE_FORMAT: STATE_FIELDS}.get(
                str(document.get("format"))
            )
            airbyte = document["format"] == AIRBYTE_STATE_FORMAT
            if fields is None or set(document) != set(fields) or document["run_id"] != self.run_id:
                raise ValueError
            copies, branch = document["copies"], document["branch"]
            current = document["format"] == STATE_FORMAT
            store = document["store"] if current else AWS_STORE
            bucket = document["bucket"] if current else None
            if store not in STORES and not (store is None and copies == {}):
                raise ValueError
            if current and not ((type(bucket) is str and BUCKET.fullmatch(bucket)) or (bucket is None and copies == {})):
                raise ValueError
            jobs, scratch = (document["jobs"], {}) if airbyte else (None, document["scratch"])
            if type(copies) is not dict or type(scratch) is not dict or (airbyte and not airbyte_jobs_of_this_form(jobs)):
                raise ValueError
            for name, created_from in scratch.items():
                if not is_scratch_branch(self.run_id, name) or type(created_from) is not str or HASH.fullmatch(created_from) is None:
                    raise ValueError
            for key, versions in copies.items():
                if not key.startswith(READ_PREFIX) or type(versions) is not list or not all(type(version) is str and version for version in versions):
                    raise ValueError
            if branch is not None and (
                type(branch) is not dict
                or set(branch) != set(BRANCH_FIELDS)
                or LOAD_BRANCH.fullmatch(str(branch["name"])) is None
                or HASH.fullmatch(str(branch["created_from"])) is None
            ):
                raise ValueError
        except ValueError, TypeError, AttributeError, KeyError, OSError:
            raise StateError("the state file of this run is not a state file of this form") from None
        self.copies = {key: set(versions) for key, versions in copies.items()}
        self.branch = None if branch is None else (branch["name"], branch["created_from"])
        self.scratch = dict(scratch)
        self.airbyte_jobs = None if jobs is None else dict(jobs)
        self.store = store
        self.bucket = bucket

    def bind_store(self, store: str, bucket: str) -> None:
        """Bind the state to the store and the bucket that this load reaches. A state whose copies are in another store or bucket raises ``OtherStoreError``
        and changes nothing; a state with no copy takes both, which the next write records. A file of an earlier form names no bucket: its copies are bound to
        the store alone, as that release kept them."""
        if store not in STORES or BUCKET.fullmatch(bucket) is None:
            raise StateError("a state is bound only to AIStor or AWS S3 and to a bucket of the S3 form")
        if self.keys() and (self.store != store or (self.bucket is not None and self.bucket != bucket)):
            raise OtherStoreError("the state file of this run names copy versions in another object store or bucket than this load's")
        self.store, self.bucket = store, bucket

    def document(self) -> dict[str, Any]:
        own = (
            {"scratch": dict(sorted(self.scratch.items())), "store": self.store, "bucket": self.bucket}
            if self.airbyte_jobs is None
            else {"jobs": dict(sorted(self.airbyte_jobs.items()))}
        )
        return {
            "format": STATE_FORMAT if self.airbyte_jobs is None else AIRBYTE_STATE_FORMAT,
            "run_id": self.run_id,
            "copies": {key: sorted(versions) for key, versions in sorted(self.copies.items()) if versions},
            "branch": None if self.branch is None else {"name": self.branch[0], "created_from": self.branch[1]},
            **own,
        }

    def save(self) -> None:
        self.directory.mkdir(parents=True, exist_ok=True)
        try:
            replace_owned_file(self.path, json.dumps(self.document(), indent=2, sort_keys=True) + "\n", state_root=self.directory, mode=0o644)
        except ClosedInputError:
            raise OSError("the state file could not be written") from None

    def versions(self, key: str) -> frozenset[str]:
        return frozenset(self.copies.get(key, set()))

    def keys(self) -> frozenset[str]:
        return frozenset(key for key, versions in self.copies.items() if versions)

    def add(self, key: str, version_id: str) -> None:
        if self.store is None or self.bucket is None or (self.airbyte_jobs is not None and self.store != AWS_STORE):
            raise StateError("a copy is recorded only in a state that is bound to the store and the bucket that hold it")
        self.copies.setdefault(key, set()).add(version_id)
        self.save()

    def discard(self, key: str, version_id: str) -> None:
        self.copies.get(key, set()).discard(version_id)
        self.save()

    def record_branch(self, name: str, created_from: str) -> None:
        if LOAD_BRANCH.fullmatch(name) is None or HASH.fullmatch(created_from) is None:
            raise StateError("a branch is recorded only as a load branch with the 64 hex digit hash it was created from")
        self.branch = (name, created_from)
        self.save()

    def forget_branch(self) -> None:
        self.branch = None
        self.save()

    def record_scratch(self, name: str, created_from: str) -> None:
        if not is_scratch_branch(self.run_id, name) or HASH.fullmatch(created_from) is None:
            raise StateError("a scratch branch is recorded only as one of this run with the 64 hex digit hash it was created from")
        self.scratch[name] = created_from
        self.save()

    def forget_scratch(self, name: str) -> None:
        self.scratch.pop(name, None)
        self.save()

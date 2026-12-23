"""Run the ingestion checks from the shell under the project profile in ``.env``.

``check``: stream every selected landed object version and compare it with the pinned checksum list; write the result file and exit 1 on any fault. A failed
check ends with its one row, and its result file holds one code for each kind of fault and nothing else.

``.venv/bin/python -m scripts.ingestion.cli check --selection S.json --checksum-list SHA256SUMS.txt --pairings pairings.json --result result.json``

``pairings``: read the metadata records that Airbyte wrote for the copied files and write the pairing records the check takes. Where two syncs recorded one
file, as after a sync that was stopped and run again, the records of one are taken: of a sync that ``--succeeded-sync`` names (the job number; repeat for
each) before any other, then of the highest job number. Two records of one file in one sync are both written, and the check refuses them.

``.venv/bin/python -m scripts.ingestion.cli pairings --pairings pairings.json [--succeeded-sync N ...]``

``publish``: publish the manifest of a complete passed result and write its reference file.

``.venv/bin/python -m scripts.ingestion.cli publish --selection S.json --result result.json --reference reference.json``

``verify``: the gate. Confirm that the bucket's current versions are the versions of the manifest, for every key or for each ``--source-key``. A refusal ends
with the row of the cause of its first refused key (``GATE_ROWS``).

``.venv/bin/python -m scripts.ingestion.cli verify --reference reference.json [--source-key KEY ...]``

``--bucket`` names a test's own short-lived bucket, ``<S3_BUCKET>-test-<8 digits><6 hex digits>``, in the place of ``S3_BUCKET`` of ``.env``. Each
command is safe to run again.

Every input file is read only when it is a file of its own, at most as long as its role allows and no compressed file, as a recording is
(``read_input_bytes``).

Every line a command writes is a ``Notice`` rendered by ``say`` or ``refuse``: an error of another module (the configuration, an AWS call) becomes the
notice of its kind, and its own text is never written, so no value of an input or of a reply reaches standard error or standard output. A failed AWS
call's notice says its error text was kept only when the AWS helper's text names the kept file.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import posixpath
import re
import sys
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType

from scripts.aws_cli import Aws, AwsError, AwsTimeout
from scripts.held_output import show, show_notices
from scripts.ingestion.check import RESULT_LIMIT_BYTES, CheckResult, run_check
from scripts.ingestion.closed import QuietParser
from scripts.ingestion.gate import GateRefused, verify_before_read
from scripts.ingestion.landing import LANDING_PREFIX, METADATA_SUFFIX, load_pairing_records, pairings_from_metadata
from scripts.ingestion.manifest import ManifestRef, publish_manifest
from scripts.ingestion.notice import Cause, ClosedError, Code, Notice, Subject, render
from scripts.ingestion.output_file import check_new_output, write_new_file
from scripts.ingestion.selection import SELECTION_LIMIT_BYTES, Selection, pinned_release
from scripts.ingestion.store import S3Store
from scripts.operator_output import operator_command
from scripts.project_config import ConfigurationError, load_configuration
from scripts.sample.candidates import INPUT_FILE_LIMIT_BYTES, read_own_file

PROGRAM = "scripts.ingestion.cli"
PROGRESS_EVERY = 250
METADATA_LIMIT_BYTES = 256 * 1024 * 1024
# The most that each input file may hold, by its role; the pairing records of the whole release are about 1.3 MB and its checksum list about 550 KB.
INPUT_LIMIT_BYTES: Mapping[Subject, int] = MappingProxyType(
    {
        Subject.SELECTION: SELECTION_LIMIT_BYTES,
        Subject.CHECKSUM_LIST: 1024 * 1024,
        Subject.PAIRINGS: 4 * 1024 * 1024,
        Subject.RESULT: RESULT_LIMIT_BYTES,
        Subject.REFERENCE: INPUT_FILE_LIMIT_BYTES,
        Subject.JOB_RECORD: INPUT_FILE_LIMIT_BYTES,
        Subject.JOB_LOG: 16 * 1024 * 1024,
        Subject.STAGING_SAMPLES: 16 * 1024 * 1024,
    }
)
TEST_BUCKET_SUFFIX = re.compile(r"-test-[0-9]{8}[0-9a-f]{6}")
# The row of each cause that the gate refuses a key for: one row for each cause, with no key and no place (owner, Dec 8 2026).
GATE_ROWS: Mapping[Cause, str] = MappingProxyType(
    {
        Cause.MISSING: "ingestion_gate_missing",
        Cause.NOT_IN_MANIFEST: "ingestion_gate_not_in_manifest",
        Cause.BUCKET_DIFFERS: "ingestion_gate_bucket_differs",
        Cause.VERSION_SUBSTITUTED: "ingestion_gate_version_substituted",
        Cause.SIZE_DIFFERS: "ingestion_gate_size_differs",
    }
)


class InputError(ClosedError, RuntimeError):
    """A file the command reads or writes cannot be used, or the command line names a bucket that is not the project's. Named by role, never by value."""


def say(notice: Notice) -> None:
    sys.stdout.write(f"{render(notice)}\n")


def refuse(*notices: Notice) -> int:
    """End the command with the row of its first notice (``held_output.show_notices``)."""
    return show_notices(notices)


def read_input(path: Path, role: Subject) -> str:
    try:
        return read_input_bytes(path, role).decode("utf-8")
    except UnicodeDecodeError:
        raise InputError(Notice(Code.CANNOT_READ, subject=role)) from None


def read_input_bytes(path: Path, role: Subject) -> bytes:
    """The bytes of a text input of its own at most as long as its role allows (``read_own_file``): a link, a second name, a pipe, a longer file and a recording
    are refused before the file is read."""
    try:
        return read_own_file(path, limit_bytes=INPUT_LIMIT_BYTES[role], text=True)
    except OSError:
        raise InputError(Notice(Code.CANNOT_READ, subject=role)) from None


def write_private(path: Path, text: str) -> None:
    """Write a result or reference file for its owner only: a passed one holds the bucket's name and object version IDs. A path that is held, in any form, is
    refused."""
    write_new_file(path, text, mode=0o600)


def show_progress(done: int, total: int) -> None:
    """A progress line of the check. ``operator_command`` holds it with the command's other output, so it shows only after a check that passed: a failed
    check shows no count of its progress (lead rule E7)."""
    if done % PROGRESS_EVERY == 0 or done == total:
        sys.stderr.write(f"{render(Notice(Code.PROGRESS, count=done, total=total))}\n")


def bucket_in_use(configured: str, requested: str | None) -> str:
    """The project's bucket, or the test bucket of the command line when it has the form that a test bucket of the project's bucket has."""
    if requested is None or requested == configured:
        return configured
    if requested.startswith(configured) and TEST_BUCKET_SUFFIX.fullmatch(requested.removeprefix(configured)):
        return requested
    raise InputError(Notice(Code.BUCKET_FORM))


def command_check(store: S3Store, arguments: argparse.Namespace) -> int:
    selection = Selection.from_json(read_input(arguments.selection, Subject.SELECTION))
    pairings = load_pairing_records(read_input(arguments.pairings, Subject.PAIRINGS))
    result = run_check(store, selection, read_input_bytes(arguments.checksum_list, Subject.CHECKSUM_LIST), pairings, show_progress)
    write_private(arguments.result, result.to_json())
    if not result.passed:
        # The result is the check-failed row alone; the kinds of its faults are in the result file that the command wrote.
        return refuse(Notice(Code.CHECK_FAILED, count=len(result.findings), total=result.file_count))
    say(Notice(Code.CHECK_PASSED, count=len(result.files), total=result.file_count, digest=result.result_sha256))
    return 0


def inside_landing(key: str) -> bool:
    """Whether a listed key is a plain key below the landing prefix: it starts with the prefix and is its own normal form (no ``..``, ``.`` or empty part)."""
    return key.startswith(LANDING_PREFIX) and posixpath.normpath(key) == key


def command_pairings(store: S3Store, arguments: argparse.Namespace) -> int:
    """Read every current metadata file under the landing prefix, and only those, and write the pairing records sorted by source key."""
    listed = store.list_versions(LANDING_PREFIX)
    if any(not inside_landing(item.key) for item in listed):
        raise InputError(Notice(Code.LISTED_OUTSIDE))
    versions = [item for item in listed if item.is_latest and not item.is_delete_marker and item.key.endswith(METADATA_SUFFIX)]
    if not versions:
        raise InputError(Notice(Code.NO_METADATA))
    try:
        texts = [store.get_version_bytes(item, METADATA_LIMIT_BYTES).decode() for item in versions]
    except UnicodeDecodeError:
        raise InputError(Notice(Code.METADATA_LINE, position=1)) from None
    found = pairings_from_metadata(texts, pinned_release().source_prefix, frozenset(arguments.succeeded_sync or ()))
    records = sorted(found, key=lambda item: (item.source_key, item.landed_key))
    write_private(arguments.pairings, json.dumps([dataclasses.asdict(item) for item in records], indent=1) + "\n")
    say(Notice(Code.PAIRINGS_WRITTEN, count=len(records)))
    return 0


def command_publish(store: S3Store, arguments: argparse.Namespace) -> int:
    selection = Selection.from_json(read_input(arguments.selection, Subject.SELECTION))
    reference = publish_manifest(store, selection, CheckResult.from_json(read_input(arguments.result, Subject.RESULT)))
    write_private(arguments.reference, reference.to_json())
    say(Notice(Code.PUBLISHED, digest=reference.sha256))
    return 0


def command_verify(store: S3Store, arguments: argparse.Namespace) -> int:
    entries = verify_before_read(store, ManifestRef.from_json(read_input(arguments.reference, Subject.REFERENCE)), arguments.source_key or None)
    say(Notice(Code.VERIFIED, count=len(entries)))
    return 0


def command_outputs(arguments: argparse.Namespace) -> list[Path]:
    """The output paths of the command, which must be free before anything is read."""
    if arguments.command == "check":
        return [arguments.result]
    if arguments.command == "pairings":
        return [arguments.pairings]
    if arguments.command == "publish":
        return [arguments.reference]
    return []


@operator_command
def main(argv: list[str] | None = None) -> int:
    """Run one command and return 0 when it holds, 1 for a fault, a refusal or a failed call."""
    parser = QuietParser(prog=PROGRAM, description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--bucket", help="a test's own short-lived bucket, <S3_BUCKET>-test-<8 digits><6 hex digits>, in the place of S3_BUCKET of .env")
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check")
    check.add_argument("--selection", type=Path, required=True)
    check.add_argument("--checksum-list", type=Path, required=True, help="the publisher's checksum list, pinned in the selection by its SHA-256")
    check.add_argument("--pairings", type=Path, required=True, help="the pairing records: each source key with its landed key and size, as a JSON list")
    check.add_argument("--result", type=Path, required=True, help="where to write the result, also when the check fails")
    pairings = commands.add_parser("pairings")
    pairings.add_argument("--pairings", type=Path, required=True, help="where to write the pairing records, each source key with its landed key and size")
    pairings.add_argument("--succeeded-sync", type=int, action="append", help="the job number of a sync that succeeded; repeat for each")
    publish = commands.add_parser("publish")
    publish.add_argument("--selection", type=Path, required=True)
    publish.add_argument("--result", type=Path, required=True)
    publish.add_argument("--reference", type=Path, required=True, help="where to write the manifest reference")
    verify = commands.add_parser("verify")
    verify.add_argument("--reference", type=Path, required=True)
    verify.add_argument("--source-key", action="append", help="a source key the reader needs; repeat for each; every entry when none")
    arguments = parser.parse_args(argv)
    try:
        for output in command_outputs(arguments):
            check_new_output(output)
        configuration = load_configuration()
        store = S3Store(Aws(configuration["AWS_PROFILE"], configuration["AWS_REGION"]), bucket_in_use(configuration["S3_BUCKET"], arguments.bucket))
        return {"check": command_check, "pairings": command_pairings, "publish": command_publish, "verify": command_verify}[arguments.command](store, arguments)
    except GateRefused as refused:
        return show(GATE_ROWS[refused.problems[0].cause]) if refused.problems else refuse(*refused.notices)
    except ClosedError as error:
        return refuse(*error.notices)
    except ConfigurationError:
        return refuse(Notice(Code.CONFIGURATION_INVALID))
    except AwsTimeout:
        return refuse(Notice(Code.AWS_TIMED_OUT))
    except AwsError:
        return refuse(Notice(Code.AWS_FAILED))


if __name__ == "__main__":
    sys.exit(main())

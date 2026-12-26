"""The one output boundary of the ingestion and fixed-sample commands: every finding, refusal and error is a ``Notice``, and ``render`` makes its text.

A notice holds a ``Code`` of the fixed enumeration below, whose value is the fixed text of the message, and only these values besides:

- a ``Subject``, from a fixed enumeration of the inputs, outputs and calls that a message names by their role;
- field names of the closed input schemas, each in ``FIELD_NAMES``;
- numbers that the code computed: the place of a file in the sorted selection, a line number, a count, a deadline, a limit or an exit status;
- a ``Cause`` of a finding, from a fixed enumeration;
- a source key that the check verified: the tracked pin's release path and a path that the pinned checksum list names;
- a SHA-256 that the code computed.

No notice holds a value of an input that nothing verified, so no message can show one. ``ClosedError`` is the base of every error the two packages
raise: it holds notices only, and its text is their rendering. The commands write each line of standard error and standard output with ``render``.
"""

from __future__ import annotations

import re
import string
from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum, unique
from typing import Self

SHA256 = re.compile(r"[0-9a-f]{64}")
FIELD_NAMES = frozenset(
    {
        "bucket",
        "case_files",
        "cause",
        "changes",
        "check_result_sha256",
        "checksum_list",
        "checksum_list_key",
        "checksum_list_sha256",
        "citation",
        "credit",
        "destination_tag",
        "entries",
        "file_count",
        "files",
        "findings",
        "first",
        "format",
        "key",
        "keys_sha256",
        "landed_key",
        "last",
        "licence",
        "list_sha256",
        "measurement_period",
        "name",
        "page",
        "pattern",
        "position",
        "region",
        "release",
        "release_path",
        "result_sha256",
        "retrieved_utc",
        "rows",
        "rows_sha256",
        "selection",
        "selection_name",
        "selection_sha256",
        "sha256",
        "size",
        "size_bytes",
        "source",
        "source_bucket",
        "source_key",
        "source_prefix",
        "source_tag",
        "status",
        "tables",
        "track_list",
        "url",
        "version_id",
    }
)


@unique
class Subject(StrEnum):
    """What a message names by its role, never by its path or value."""

    SELECTION = "the selection"
    SELECTION_LIST = "the selection's checksum_list"
    SELECTION_CASES = "the selection's case_files"
    CHECKSUM_LIST = "the checksum list"
    PAIRINGS = "the pairing records"
    PAIRING = "a pairing record"
    RESULT = "the check result"
    RESULT_FILE = "a file of the check result"
    REFERENCE = "the manifest reference"
    MANIFEST = "the manifest"
    MANIFEST_SELECTION = "the manifest's selection"
    MANIFEST_LIST = "the manifest's checksum list"
    MANIFEST_ENTRY = "an entry of the manifest"
    TRACKED_PIN = "the tracked release pin"
    RELEASE_PIN = "the release pin"
    PIN_TOP = "release pin"
    PIN_SOURCE = "source"
    PIN_LIST = "checksum_list"
    PIN_TABLE = "tables"
    PIN_TABLE_ENTRY = "table"
    PIN_TRACKS = "track_list"
    PIN_CREDIT = "credit"
    CANDIDATE_FILE = "the candidate file"
    CANDIDATE_LINE = "candidate file line"
    REBUILT_CANDIDATE = "rebuilt candidate"
    VERIFIED_FILE = "the verified track file"
    VERIFIED_LINE = "verified track file line"
    CLINICAL_TABLE = "the clinical table"
    LAB_TABLE = "the lab table"
    TRACK_LIST = "the track list"
    LISTING_RELEASE = "listing the release"
    READING_LIST = "reading the checksum list"
    READING_CLINICAL = "reading the clinical table"
    READING_LAB = "reading the lab table"
    READING_CASE = "reading a case file"
    READING_TRACKS = "reading the track list"
    LIST_CALL = "list-object-versions"
    GET_CALL = "get-object"
    PUT_CALL = "put-object"
    VERSIONING_CALL = "get-bucket-versioning"
    JOB_RECORD = "the job record"
    JOB_LOG = "the job log"
    STAGING_SAMPLES = "the staging samples"
    RUN_RECORD = "the run record"
    OUTPUT = "an output file"
    ROUTES_FILE = "the routes file"
    SAMPLE_PIN = "the Platform sample pin"


@unique
class Cause(StrEnum):
    """Why one selected file failed the check, or why the gate refused one key."""

    MISSING = "missing"
    DUPLICATE_PAIRING = "duplicate_pairing"
    LANDED_OBJECT_MISSING = "landed_object_missing"
    PAIRING_SIZE_DIFFERS = "pairing_size_differs"
    CHECKSUM_DIFFERS = "checksum_differs"
    NOT_IN_CHECKSUM_LIST = "not_in_checksum_list"
    NULL_VERSION_ID = "null_version_id"
    NOT_IN_MANIFEST = "not_in_manifest"
    BUCKET_DIFFERS = "bucket_differs"
    VERSION_SUBSTITUTED = "version_substituted"
    SIZE_DIFFERS = "size_differs"
    LANDED_SHARED = "landed_shared"


@unique
class Code(StrEnum):
    """Every message of the two packages. The value is the fixed text; each ``{slot}`` is filled from the notice's own closed values."""

    NOT_JSON = "{subject} is not valid JSON"
    REPEATED_FIELD = "{subject} names a field more than once"
    OBJECT_FIELDS = "{subject} must be an object with the fields: {fields}"
    OBJECT_FIELDS_OPTIONAL = "{subject} must be an object with the fields: {fields}; optional: {optional}"
    WRONG_TYPE = "{subject} has a field of the wrong type: {fields}"
    USAGE = "the command line is not valid; run it with --help for its commands and options"
    CANNOT_READ = "cannot read {subject}"
    CANNOT_WRITE = "cannot write {subject}"
    OUTPUT_EXISTS = "an output path is already held, as a file, a link, a folder or a name that differs only in case; name a new file for the output"
    OUTPUT_FOLDER = "the folder of an output path does not exist, or the output could not be created there; this command makes no folder"
    OUTPUT_LINKED = "a folder on the way to an output path is a link; name the output by the real path of its folder"
    OUTPUT_IN_STORE = "an output path lies inside the object store folder of the run; name a path outside it"
    OWNED_REFUSED = "a state file lies outside its state folder, or the entry in its place is a link, a folder or another kind of entry; nothing was written"
    RUN_STATE_FOLDER = "the run's state folder is not the service's state folder or a folder directly inside it; the run was refused and nothing was written"
    CONFIGURATION_INVALID = "the configuration in .env is missing or holds a value that is not valid; .env.example lists every key"
    AWS_FAILED = "an AWS call failed; a data command keeps no text of the AWS command line"
    AWS_TIMED_OUT = "an AWS call passed its deadline"
    BUCKET_FORM = "--bucket must be S3_BUCKET of .env or a test bucket of the form <S3_BUCKET>-test-<8 digits><6 hex digits>"
    CASE_PATTERN = "the selection's case_files pattern is not a path with one {{:0Nd}} place for the number"
    CASE_RANGE = "the selection's case_files must have 1 <= first <= last <= {total}, the case numbers of the release"
    PIN_UNREADABLE = "the tracked release pin cannot be read"
    PIN_INVALID = "the tracked release pin is not valid"
    NAME_FORM = "name must be lower-case letters, digits and underscores"
    PERIOD_EMPTY = "measurement_period must not be empty"
    NO_FILES = "the selection names no file"
    FILE_TWICE = "a file is named twice"
    FILE_NOT_RELATIVE = "files[{position}] is not a relative path"
    FILES_NOT_TEXT = "the selection's files must all be text"
    SOURCE_NOT_PIN = "the selection's {fields} is not the tracked pin's"
    FULL_RELEASE_FILES = "the full release's files are not exactly clinical_data.csv, lab_data.csv and {total} case files"
    PAIRINGS_NOT_LIST = "the pairing records must be a list"
    PAIRING_EMPTY = "a pairing record needs a source key, a landed key and a size of zero or more"
    LIST_NOT_PINNED = "the checksum list's SHA-256 differs from the pinned SHA-256"
    LIST_NOT_TEXT = "the checksum list is not UTF-8 text"
    LIST_LINE_FORM = "line {position} of the checksum list is not a SHA-256, one space and a path"
    LIST_LINE_REPEAT = "line {position} of the checksum list repeats a path"
    LIST_EMPTY = "the checksum list is empty"
    RESULT_EARLIER = "the check result is not of this format: an earlier check wrote it; rerun check to write one of this format"
    PROGRESS = "checked {count} of {total} files"
    CHECK_FAILED = "check failed: {count} faults in {total} selected files; no manifest may be published"
    CHECK_PASSED = "check passed: {count} of {total} selected files verified; result {digest}"
    NOT_PASSED = "the check did not pass"
    NOT_THIS_SELECTION = "the check result is not for this selection and its pinned checksum list"
    INCOMPLETE = "the check result does not hold every selected file once"
    EDITED = "the check result was edited after the check"
    RESULT_NULL_VERSION = "the check result binds a null version ID, which versioning does not keep apart from the next write"
    OTHER_BUCKET = "the check result is for another bucket"
    GONE_AFTER_CHECK = "checked file {position}: no longer present after the check"
    NEW_VERSION_AFTER_CHECK = "checked file {position}: a new version landed after the check"
    MANIFEST_NULL = "the manifest is a null version, which versioning does not keep apart from the next write"
    KEY_OTHER_CONTENT = "the manifest key holds other content than its name says"
    READ_BACK_DIFFERS = "the published manifest reads back with other content"
    PUBLISHED = "manifest published, SHA-256 {digest}; the reference file names its key and version"
    REFERENCE_BUCKET = "the manifest reference names another bucket than the one in use"
    REFERENCE_NULL = "the manifest reference names a null version"
    KEY_NOT_DIGEST = "the manifest key does not hold the SHA-256 of the reference"
    MANIFEST_VERSION_MISSING = "the manifest version of the reference does not exist"
    MANIFEST_UNREADABLE = "the manifest cannot be read"
    MANIFEST_DIGEST_DIFFERS = "the manifest's SHA-256 differs from its reference"
    MANIFEST_EARLIER = "the manifest is of an earlier format that this code does not read; rerun check and publish to make one of this format"
    MANIFEST_NOT_PASSED = "the manifest is not a passed manifest of this format"
    KEY_OTHER_SELECTION = "the manifest key names another selection than the manifest does"
    MANIFEST_LIST_NOT_PIN = "the manifest's checksum list is not the tracked pin's"
    MANIFEST_NULL_ENTRY = "the manifest binds an object with a null version ID"
    ENTRIES_DIGEST = "the manifest's entries do not match the digest of the check that produced it"
    SELECTION_DIGEST = "the manifest's selection, period, list or entries do not match its selection digest"
    GATE_REFUSED = "refused before any payload was read"
    REQUESTED_POSITION = "requested key {position}: {cause}"
    ENTRY_POSITION = "manifest entry {position}: {cause}"
    VERIFIED = "verified: {count} object versions are the versions of the passed manifest"
    REPLY_FORM = "the reply of {subject} is not in the documented form"
    LISTING_ENTRY_FORM = "an entry of the version listing is not in the documented form"
    LISTING_FORM = "the version listing is not in the documented form"
    VERSION_MISSING = "the version does not exist"
    OTHER_VERSION = "the reply was for another version than the one asked for"
    NO_BYTE_COUNT = "the reply gave no byte count"
    SHORT_REPLY = "the reply held another number of bytes than the range asked for"
    TOO_LARGE = "the object is larger than {count} bytes"
    NO_DATA = "the reply wrote no data"
    STAGING_UNLISTED = "leftover staging folders were not looked for: the temporary directory cannot be listed"
    STAGING_NOT_REMOVED = "leftover staging folders that could not be removed: {count}"
    VERSIONING_OFF = "versioning is not enabled on the bucket, so nothing was written"
    NO_VERSION_ID = "the write returned no version ID; versioning is not enabled on the bucket"
    NOT_LISTED = "the written version is not in the listing"
    EXISTS_UNLISTED = "the write was refused because the key exists, but no current version is listed"
    NULL_HELD = "the key holds a null version, which versioning does not keep apart from the next write"
    OTHER_CONTENT = "the key already holds other content"
    READ_ONLY_STORE = "this store is read only, so nothing was written"
    TIMED_OUT = "{subject} timed out after {count} seconds"
    NEEDS_AWS = "{subject} needs aws, which is not installed or not on PATH"
    NEEDS_CURL = "{subject} needs curl, which is not installed or not on PATH"
    EXIT_STATUS = "{subject} failed with exit status {count}"
    RELEASE_LISTING_FORM = "the release listing is not JSON with a Contents list of entries that each hold a Key and a Size"
    PINNED_SIZE = "{subject} does not have the pinned size"
    PINNED_DIGEST = "{subject} does not match the pinned SHA-256"
    SUMS_LINE_FORM = "checksum list line {position} is malformed"
    SUMS_LINE_REPEAT = "checksum list line {position} repeats a path"
    TRACK_COLUMNS = "the track list does not have the columns caseid, tname, tid"
    TRACK_FIELDS = "track list line {position} does not have {count} fields"
    TRACK_CASE = "track list line {position}: the case number is not an integer"
    CLINICAL_COLUMNS = "the clinical table does not have each of the columns caseid, subjectid, casestart, caseend once"
    CLINICAL_FIELDS = "clinical table line {position} does not have {count} fields"
    CLINICAL_INTEGERS = "clinical table line {position}: a case, patient or time value is not an integer"
    CLINICAL_ORDER = "clinical table line {position}: the case ends before it starts"
    CLINICAL_TWICE = "clinical table line {position}: its case is listed twice"
    STRAY_TRACK = "the track list names a case that the clinical table does not list"
    CASE_UNLISTED = "case {position} of the clinical table is missing from the publisher's checksum list or key listing"
    TABLE_NOT_IN_LIST = "the pinned checksum of {subject} is not the one in the checksum list"
    NO_ARTERIAL_DEVELOPMENT = "the release has no development patient with one case and the arterial waveform, which three rules need"
    OVER_LIMIT = "the candidates total is over the limit of {count} bytes"
    PIN_NOT_OBJECT = "release pin: not a JSON object"
    PIN_TOP_FIELDS = "release pin: must have exactly the fields {fields}"
    SHAPE_MISSING = "{subject}{index}: missing"
    SHAPE = "{subject}{index}: must be an object with exactly the fields {fields}, each of its type"
    PIN_KEY_OUTSIDE = "{subject}{index}: the key is outside the release path vitaldb/1.0.0/"
    PIN_CHECKSUM_FORM = "{subject}{index}: checksum is not 64 hex characters in lower case"
    PIN_SIZE = "{subject}{index}: size is not a positive number"
    SOURCE_VALUE = "source: the {fields} is not the one that every read of this package uses"
    LIST_KEY_PIN = "checksum_list: the key must be vitaldb/1.0.0/SHA256SUMS.txt"
    TABLES_NOT_LIST = "tables: not a list"
    TABLES_NAMES = "tables: the pin must name clinical_data.csv and lab_data.csv of the release once each"
    TRACK_URL = "track_list: the address must be https://api.vitaldb.net/trks"
    PIN_ROWS = "{subject}{index}: rows is not a positive number or rows_sha256 is not 64 hex characters in lower case"
    CANDIDATE_HEADER = "the candidate file: the first line is not the header case, patient, key, size_bytes, sha256, arterial_waveform, slot"
    CANDIDATE_LINE = "the candidate file, line {position}: not a candidate line"
    CANDIDATE_KEY_OUTSIDE = "{subject} {position}: the key is outside the release path vitaldb/1.0.0/"
    CANDIDATE_KEY_OTHER_CASE = "{subject} {position}: the key names another case"
    CANDIDATE_CHECKSUM_FORM = "{subject} {position}: checksum is not 64 hex characters in lower case"
    CANDIDATE_SIZE = "{subject} {position}: the size is not positive"
    CANDIDATE_TWICE = "{subject} {position}: its case is listed twice"
    PIN_KEY_TWICE = "{subject}, row {position}: a second row for a key that an earlier row pins, so the pin is refused"
    LISTING_CHECKSUM = "{subject} {position}: the checksum is not the one the publisher's checksum list gives for its key"
    LISTING_SIZE = "{subject} {position}: the size is not the one the publisher lists for its key"
    TRACKED_NOT_CHOSEN = "{subject} {position}: tracked but not chosen by the rules"
    CHOSEN_NOT_TRACKED = "{subject} {position}: chosen by the rules but not tracked"
    LINE_DIFFERS = "{subject} {position}: the tracked line differs from the rebuilt line"
    BUILD_NEEDS_OUTPUT = "build needs --output"
    VERIFIED_HEADER = "the verified track file: the first line is not the header case, sha256, arterial_waveform"
    VERIFIED_LINE_FORM = "the verified track file, line {position}: not a verified track line"
    VERIFIED_NOT_DEVELOPMENT = "{subject} {position}: its case is no development candidate"
    UNVERIFIED = "{subject} {position}: the verified track file does not hold exactly one entry for its case at its checksum"
    NOT_IN_ROSTER = "{subject} {position}: its case, patient and checksum are no development row of the tracked candidate file"
    ROSTER_PIN = (
        "the tracked candidate file does not have the reviewed SHA-256, FIXED_SAMPLE_SHA256 in scripts/sample/candidates.py, so no case file was "
        "opened; if the edit is meant, update that pin through review"
    )
    CASE_FOLDER = "the folder of case files cannot be opened without following a link: give its real path, with no link in it"
    VERIFIED_FLAG = "{subject} {position}: its arterial waveform flag disagrees with its hash-verified case file"
    CASE_FILE_UNREADABLE = "{subject} {position}: cannot read its case file"
    CASE_FILE_DIGEST = "{subject} {position}: its case file does not match the SHA-256 of its line"
    CASE_FILE_FORM = "{subject} {position}: the track names of its case file cannot be read"
    TRACKS_NEEDS = "tracks needs --case-files and --output"
    VERIFIED_WROTE = "wrote the entries of {count} development candidates, each from its hash-verified case file"
    WROTE = "wrote {count} candidates; the checksum list, the clinical table and the track list match their pins"
    CHECKED = "{count} tracked candidates equal the rebuild and match the pinned checksum list (seed {total})"
    CONNECTION_SELECTION = "the selection names a file that is not a payload of the pinned release; only the two tables and the case files may be copied"
    LISTED_OUTSIDE = "a listed key is outside the landing prefix, so nothing was read"
    PAIRING_LANDED_TWICE = "metadata record {position} pairs a landed file that an earlier record pairs with another source"
    CONNECTION_BUCKET = "the bucket is not a valid bucket name of the project, or it is the publisher's bucket"
    CONNECTION_REGION = "the region is not an AWS region name"
    CONNECTION_ENDPOINT = "the endpoint is not http, a private IPv4 address of the host and a port"
    CONNECTION_PUBLISHER_ENDPOINT = "the publisher_endpoint is not http, a private IPv4 address of the host and a port"
    METADATA_LINE = "line {position} of a metadata file is not a record of a file name, a byte count, a file path and a sync number"
    PAIRINGS_NO_SUCCEEDED_SYNC = "no metadata record is of a sync that --succeeded-sync names, so nothing was written"
    NO_METADATA = "the landing prefix holds no metadata file"
    PAIRINGS_WRITTEN = "wrote {count} pairing records from the metadata of the copy"
    LIST_FETCHED = "the checksum list was read and matches the pinned size and SHA-256"
    LIST_PRESENT = "the checksum list is already present and matches the pinned size and SHA-256; nothing was read"
    CONNECTION_TAG = "the {fields} is not a full version of the form N.N.N"
    PROBE_CASE_NOT_CANDIDATE = "case {position} of the copy probe is not a candidate of the tracked file"
    PROBE_CASE_NOT_DEVELOPMENT = "case {position} of the copy probe is not in the development data"
    PROBE_KEYS = "the landed payloads are not exactly the copy probe's {total} selected keys: {count} are missing, repeated or not selected"
    PROBE_NOT_THIS = "the manifest is not the passed manifest of the copy probe's selection"
    PROBE_NULL_VERSION = "landed payload {position} has no object version ID, or a null one"
    PROBE_PIN_DIFFERS = "landed payload {position} differs from the tracked pin in its size or its SHA-256, or no tracked pin names it"
    PROBE_LANDING_EXTRA = "the landing prefix holds {count} current payloads that the manifest does not bind"
    PROBE_LANDING_MISSING = "{count} payloads that the manifest binds are not current objects of the landing prefix"
    PROBE_REFUSED = "the landed payloads of the copy probe are refused; no payload was read"
    PROBE_PASSED = "the {total} landed payloads of the copy probe are the selected keys, each at its pinned size and SHA-256 with a version ID that is not null"
    JOB_NOT_RECORD = "{subject} is not a job in the documented form: a text status, a whole number rowsSynced and a whole number bytesSynced"
    JOB_STATUS = "the copy job's status is not succeeded"
    JOB_ROWS = "the copy job synced {count} records, not the {total} files of the selection"
    JOB_BYTES = "the copy job reports no synced bytes"
    LOG_EMPTY = "the copy job's log is empty"
    LOG_ERROR_LINE = "line {position} of the copy job's log is an error line"
    JOB_PASSED = "the copy job succeeded, synced one record for each of the {total} files and reports synced bytes, and its log has no error line"
    SAMPLE_NOT_CANDIDATE = "landed case {position} is not a candidate of the tracked file"
    SAMPLE_NOT_DEVELOPMENT = "landed case {position} is not in the development data"
    SAMPLE_UNVERIFIED = "landed case {position}: the verified track file does not hold exactly one entry for it at its checksum"
    SAMPLE_FLAG = "landed case {position}: its arterial waveform flag disagrees with its hash-verified case file"
    SAMPLE_NO_REPEAT = "no patient of the landed cases has two of them"
    SAMPLE_NO_ARTERIAL = "no landed case has the arterial waveform"
    SAMPLE_NO_NON_ARTERIAL = "every landed case has the arterial waveform"
    SAMPLE_NO_SHORT = "the short development case is not among the landed cases"
    SAMPLE_WROTE = "wrote the Platform sample of {count} cases from the passed manifest of the copy probe"
    STAGING_NO_SAMPLES = "the staging samples hold no sample line"
    STAGING_CUT_OFF = "the staging samples have no header, no end line or an end line that counts other samples than the file holds: the file was cut off"
    STAGING_MISSING = "{count} sample lines have a failed reading, so the peak could not be seen in them"
    STAGING_FORM = "line {position} of the staging samples is not in the documented form"
    STAGING_PEAK_WROTE = "wrote the staging peak record from {count} samples"


NUMBER_SLOTS = ("position", "index", "count", "total")


def slots_of(code: Code) -> frozenset[str]:
    return frozenset(name for _, name, _, _ in string.Formatter().parse(code.value) if name)


@dataclass(frozen=True, slots=True)
class Notice:
    """One message as closed values. Raise ``TypeError`` for any value outside its kind, or a slot that its code's text does not have or lacks."""

    code: Code
    subject: Subject | None = None
    fields: tuple[str, ...] = ()
    optional: tuple[str, ...] = ()
    position: int | None = None
    index: int | None = None
    count: int | None = None
    total: int | None = None
    cause: Cause | None = None
    digest: str | None = None

    def __post_init__(self) -> None:
        given = {name for name in ("subject", "position", "count", "total", "cause", "digest") if getattr(self, name) is not None}
        given |= {name for name in ("fields", "optional") if getattr(self, name)}
        wanted = slots_of(self.code) if type(self.code) is Code else frozenset()
        if (
            type(self.code) is not Code
            or given != wanted - {"index"}
            or (self.index is not None and "index" not in wanted)
            or not (self.subject is None or type(self.subject) is Subject)
            or not (self.cause is None or type(self.cause) is Cause)
            or any(type(names) is not tuple or not set(names) <= FIELD_NAMES for names in (self.fields, self.optional))
            or any(not (getattr(self, name) is None or type(getattr(self, name)) is int) for name in NUMBER_SLOTS)
            or not (self.digest is None or (type(self.digest) is str and SHA256.fullmatch(self.digest)))
        ):
            raise TypeError("a notice holds a known code and only the closed values its text names")

    def __str__(self) -> str:
        """The notice's text (``render``): the output boundary takes it to its row of the result table when the table holds that text."""
        return render(self)


def render(notice: Notice) -> str:
    """The text of one notice: its code's fixed text with its closed values in their places."""
    return notice.code.value.format(
        subject=notice.subject.value if notice.subject else "",
        fields=", ".join(notice.fields),
        optional=", ".join(notice.optional),
        position=notice.position,
        index="" if notice.index is None else f"[{notice.index}]",
        count=notice.count,
        total=notice.total,
        cause=notice.cause.value if notice.cause else "",
        digest=notice.digest,
    )


# What a notice shows in each value slot when it is shown for a failure (lead rule E4, Dec 5 2026): a failure names no key, count, place or digest, so its text
# is the same whatever the data held. ``render`` keeps the values for success output and result files.
SHOWN_SLOTS = {"position": "N", "count": "N", "total": "N", "digest": "<SHA-256>"}


def shown(notice: Notice) -> str:
    """The text of one notice as a failure shows it: its code's fixed text with its closed names in their places and a placeholder in each value slot."""
    return notice.code.value.format(
        subject=notice.subject.value if notice.subject else "",
        fields=", ".join(notice.fields),
        optional=", ".join(notice.optional),
        index="" if notice.index is None else "[i]",
        cause=notice.cause.value if notice.cause else "",
        **SHOWN_SLOTS,
    )


def shown_lines(notices: Iterable[Notice]) -> list[str]:
    """The lines that a failure shows for its notices, in order and each once: notices that differ only in a value show the same line."""
    return list(dict.fromkeys(shown(notice) for notice in notices))


class ClosedError(Exception):
    """An error that holds notices only. Its text is their rendering, so it can name no value of an input."""

    def __init__(self, *notices: Notice) -> None:
        if not notices or any(type(notice) is not Notice for notice in notices):
            raise TypeError("a closed error holds one or more notices and nothing else")
        super().__init__(*notices)
        self.notices = notices

    def __str__(self) -> str:
        return "; ".join(render(notice) for notice in self.notices)


class FixedTextError(Exception):
    """An exception whose whole text is fixed advice that its raising module builds from constants and the job's own settings and arguments that are not values
    of the data or of a run (a setting's name, a limit that the container enforces, a configured project name), never from a path, a value of an input or a
    reply, or the name of a run's branch or tag. ``describe_error`` shows its text. A class is marked only where the text is operator advice that a command
    must show (a retry that could create a second access key is one, and so is the refusal of a launcher). ``tests/fast/test_error_formatter.py`` lists every
    marked class, scans every raise of the launcher's marked classes and every call that builds a class of the jobs' list, so a new piece shows in review."""


@unique
class Refusal(StrEnum):
    """The fixed code of a refusal whose text can hold a value of the data or of a run. ``describe_error`` hides the text and shows the code."""

    APPROVAL_FILE_CHANGED = "approval_file_changed"
    APPROVED_OTHER_BUCKET = "approved_other_bucket"
    APPROVED_OUTSIDE_DATA = "approved_outside_data"
    ARCHIVE_FILE_MISSING = "archive_file_missing"
    ARCHIVE_MEMBER_NOT_FILE = "archive_member_not_file"
    ARCHIVE_MEMBER_REPEATED = "archive_member_repeated"
    ARCHIVE_MEMBER_UNLISTED = "archive_member_unlisted"
    BUCKET_NOT_CREATED = "bucket_not_created"
    CASE_CHECK_INCOMPLETE = "case_check_incomplete"
    CASE_FILE_CUT_SHORT = "case_file_cut_short"
    CASE_FILE_GZIP_INCOMPLETE = "case_file_gzip_incomplete"
    CASE_FILE_REFUSED = "case_file_refused"
    CHECK_FAILED_COLUMNS = "check_failed_columns"
    CHECK_FAILED_KEY_MULTISET = "check_failed_key_multiset"
    CHECK_FAILED_MISSING = "check_failed_missing"
    CHECK_FAILED_ROWS_DIGEST = "check_failed_rows_digest"
    CHECK_FAILED_ROW_COUNT = "check_failed_row_count"
    CHECK_FAILED_ROW_PAYLOAD = "check_failed_row_payload"
    CHECK_FAILED_SNAPSHOT = "check_failed_snapshot"
    CHECK_FAILED_STAGED_FILE = "check_failed_staged_file"
    DEVICE_NOT_RECORDED = "device_not_recorded"
    DOCKER_FAILED = "docker_failed"
    DOCKER_TIMED_OUT = "docker_timed_out"
    ENTRY_NOT_APPROVED = "entry_not_approved"
    ENTRY_NO_VERSION = "entry_no_version"
    ENTRY_OUTSIDE_DATA = "entry_outside_data"
    EXPORT_ARCHIVE_UNREADABLE = "export_archive_unreadable"
    EXPORT_FILE_UNREADABLE = "export_file_unreadable"
    EXPORT_MANIFEST_OTHER_RUN = "export_manifest_other_run"
    EXPORT_MANIFEST_UNREADABLE = "export_manifest_unreadable"
    EXPORT_RECEIPT_UNSIGNED = "export_receipt_unsigned"
    GROUP_NOT_HEALTHY = "group_not_healthy"
    GROUP_SERVICE_NOT_STOPPED = "group_service_not_stopped"
    GROUP_SERVICE_STOPPED = "group_service_stopped"
    GROUP_STOP_INCOMPLETE = "group_stop_incomplete"
    HASH_NOT_ON_TRUNK = "hash_not_on_trunk"
    JOB_EXIT_DISAGREES = "job_exit_disagrees"
    JOB_NO_RESULT = "job_no_result"
    JOB_RESULT_REFUSED = "job_result_refused"
    JOB_SEVERAL_RESULTS = "job_several_results"
    K3S_ACCESS_FILE = "k3s_access_file"
    K3S_CHART_SETTING_MISSING = "k3s_chart_setting_missing"
    K3S_CHART_WORKLOAD_NOT_SET = "k3s_chart_workload_not_set"
    K3S_ENTRY_WITHOUT_WORKLOAD = "k3s_entry_without_workload"
    K3S_ENTRY_WRONG_PLACE = "k3s_entry_wrong_place"
    K3S_INGRESS_ON = "k3s_ingress_on"
    K3S_NOT_READY = "k3s_not_ready"
    K3S_NO_ANSWER = "k3s_no_answer"
    K3S_PODS_NOT_DELETED = "k3s_pods_not_deleted"
    K3S_PORT_PUBLISHED = "k3s_port_published"
    K3S_REPLY_REFUSED = "k3s_reply_refused"
    K3S_SCALE_FAILED = "k3s_scale_failed"
    K3S_SERVICE_EXPOSED = "k3s_service_exposed"
    K3S_SIZED_NOT_STARTED = "k3s_sized_not_started"
    K3S_STARTED_WITHOUT_LIMITS = "k3s_started_without_limits"
    K3S_STILL_RUNNING = "k3s_still_running"
    K3S_STOP_THEN_SWEEP_FAILED = "k3s_stop_then_sweep_failed"
    K3S_TRACKED_CREDENTIAL = "k3s_tracked_credential"
    K3S_TYPED_MEMORY = "k3s_typed_memory"
    K3S_WORKLOAD_ABSENT = "k3s_workload_absent"
    K3S_WORKLOAD_WITHOUT_LIMITS = "k3s_workload_without_limits"
    KAFKA_REFUSED_MESSAGES = "kafka_refused_messages"
    KAFKA_TOPIC_METADATA_ERROR = "kafka_topic_metadata_error"
    KAFKA_TOPIC_NO_PARTITIONS = "kafka_topic_no_partitions"
    LIFECYCLE_BUCKET_RULE_EXPIRES = "lifecycle_bucket_rule_expires"
    LIFECYCLE_DECLARED_RULE_EXPIRES = "lifecycle_declared_rule_expires"
    LIFECYCLE_STATUS_NOT_EXACT = "lifecycle_status_not_exact"
    LIMITS_NOT_YAML = "limits_not_yaml"
    MANIFEST_EVIDENCE_MISSING = "manifest_evidence_missing"
    MANIFEST_PATH_FORM = "manifest_path_form"
    MANIFEST_PATH_TWICE = "manifest_path_twice"
    NUMERIC_RECORD_LENGTH = "numeric_record_length"
    PACKET_TOO_LARGE = "packet_too_large"
    PLAN_CODE_DIFFERS = "plan_code_differs"
    PLAN_FILE_CHANGED = "plan_file_changed"
    PLAN_OTHER_ACTION = "plan_other_action"
    PLAN_OTHER_LOCATION = "plan_other_location"
    PRIVACY_AWS_ACCOUNT = "privacy_aws_account"
    PRIVACY_EMAIL = "privacy_email"
    PRIVACY_ENV_VALUE = "privacy_env_value"
    PRIVACY_HOME_PATH = "privacy_home_path"
    PRIVACY_PHONE = "privacy_phone"
    PRIVACY_TEMP_PATH = "privacy_temp_path"
    READBACK_FILE_MISSING = "readback_file_missing"
    READBACK_FILE_UNLISTED = "readback_file_unlisted"
    READBACK_HASH_DIFFERS = "readback_hash_differs"
    RECEIPT_ABSENT = "receipt_absent"
    RECEIPT_CORRUPT = "receipt_corrupt"
    RECEIPT_OTHER_COMMIT = "receipt_other_commit"
    RECEIPT_OTHER_RUN = "receipt_other_run"
    RECEIPT_STALE = "receipt_stale"
    RECEIPT_UNSIGNED = "receipt_unsigned"
    RECORD_OTHER_RUN = "record_other_run"
    REGISTRY_ANSWER_UNREADABLE = "registry_answer_unreadable"
    REGISTRY_MESSAGE_NOT_RECORD = "registry_message_not_record"
    REGISTRY_NO_ANSWER = "registry_no_answer"
    REGISTRY_REFUSED = "registry_refused"
    REGISTRY_SCHEMA_UNREADABLE = "registry_schema_unreadable"
    REPLAY_EVENT_LIST_REFUSED = "replay_event_list_refused"
    REPLAY_STATE_OTHER_TOPIC = "replay_state_other_topic"
    RETAINED_ITEMS = "retained_items"
    ROOMS_OVER_PARTITIONS = "rooms_over_partitions"
    ROUTE_FIELDS = "route_fields"
    ROUTE_HEALTH_PATH = "route_health_path"
    ROUTE_NAME = "route_name"
    ROUTE_NAME_TWICE = "route_name_twice"
    ROUTE_PORT = "route_port"
    ROUTE_PORT_RANGE = "route_port_range"
    ROUTE_PORT_TAKEN = "route_port_taken"
    ROUTE_UPSTREAM = "route_upstream"
    RUN_NOT_VERIFIED = "run_not_verified"
    SPARK_SLOT_BUSY = "spark_slot_busy"
    SPARK_SLOT_LEFT = "spark_slot_left"
    STATE_CHANGED = "state_changed"
    STATE_FILE_MISSING = "state_file_missing"
    TABLE_CHECKS_NOT_STARTED = "table_checks_not_started"
    TABLE_CHECKS_OUTPUT_DIFFERS = "table_checks_output_differs"
    TARGET_BUCKET = "target_bucket"
    TARGET_HOST_NOT_CREATED = "target_host_not_created"
    TARGET_OUTSIDE_INVENTORY = "target_outside_inventory"
    TARGET_PRE_PROVISIONED = "target_pre_provisioned"
    TARGET_UNFINISHED = "target_unfinished"
    TEARDOWN_CODE_DIFFERS = "teardown_code_differs"
    TRACK_LIST_DIGEST_DIFFERS = "track_list_digest_differs"
    TRACK_LIST_HEADER_DIFFERS = "track_list_header_differs"
    TRACK_LIST_ROW_COUNT_DIFFERS = "track_list_row_count_differs"
    TRACK_LIST_ROW_FIELDS_DIFFER = "track_list_row_fields_differ"
    TRACK_LIST_ROW_HAS_BREAK = "track_list_row_has_break"


class RefusalCoded:
    """A mixin for an exception that keeps its text hidden and names its refusal by fixed codes: ``describe_error`` shows its type name and its codes."""

    refusal_codes: tuple[Refusal, ...] = ()

    def coded(self, *codes: Refusal) -> Self:
        """This exception with ``codes``, each once and in the order of their values. Only members of ``Refusal`` are codes, and at least one is given."""
        if not codes or any(type(code) is not Refusal for code in codes):
            raise TypeError("a refusal is named by members of Refusal and nothing else")
        self.refusal_codes = tuple(sorted(set(codes)))
        return self


class Problem(str):
    """One reason to refuse: its text, which a caller may join with others or keep in a run file, and the closed code that names the reason on screen."""

    code: Refusal

    def __new__(cls, code: Refusal, text: str) -> Problem:
        if type(code) is not Refusal:
            raise TypeError("a problem is named by a member of Refusal")
        made = super().__new__(cls, text)
        made.code = code
        return made


def describe_error(error: BaseException) -> str:
    """The one text that a command shows for a caught exception: the shown lines of a ``ClosedError`` (``shown_lines``: no value of its notices), the fixed
    advice of a ``FixedTextError`` followed by its fixed codes in brackets when it is also a ``RefusalCoded`` that holds codes, the type name and fixed codes of
    any other ``RefusalCoded`` that holds codes and, for any other exception, the name of its type.

    The text of any other exception can hold a path, a value of an input or a reply of a service, so it is never shown.
    """
    if isinstance(error, ClosedError):
        return "; ".join(shown_lines(error.notices))
    codes = error.refusal_codes if isinstance(error, RefusalCoded) else ()
    coded = ", ".join(codes) if codes and all(type(code) is Refusal for code in codes) else ""
    if isinstance(error, FixedTextError):
        return f"{error} [{coded}]" if coded else str(error)
    name = type(error).__name__
    return f"{name}: {coded}" if coded else name

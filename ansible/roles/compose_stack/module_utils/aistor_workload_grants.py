"""The grants of the workloads that take short-lived AIStor keys, and the AIStor policy of each.

``compose/workload_grants.json`` is the one source: for each workload, the data prefixes of the project's bucket it reads, writes and deletes in. Each workload
has one AIStor user and one policy of its own, both named for it, and the policy is made only from its entry here. The rules are the ones that the Terraform
module of the AWS workload roles keeps for the map that still serves Airbyte: only the workload that owns a warehouse layer writes or deletes in it (the
maintenance workload also writes every layer, never deletes), only the record job writes the loaded tables, nobody deletes in them, only the orchestrator
deletes the read copies, and only the checksum check writes the manifests. A message names the workload and the prefix or mode, which are the file's own
words, and never a value that a service answered.

It uses only the standard library and runs on the host's Python, beside the Ansible module that makes the users.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from typing import Any

LAYER_WRITERS = {
    "warehouse/bronze": "bronze",
    "warehouse/silver": "silver",
    "warehouse/gold": "gold",
    "warehouse/feature": "stream",
    "warehouse/stream": "stream",
    "warehouse/catalog_proof": "maintenance",
}
COMPACTION_WORKLOAD = "maintenance"
MANIFEST_WRITER = "ingestion_check"
RECORDS_WRITER = "orchestrator"
RAW_RECORDS_WRITER = "records"
RAW_RECORDS = "warehouse/raw_records"
RECORDS_INPUT = "records_input"
MANIFESTS = "manifests"
PREFIXES = ("landing", "manifests", "warehouse", RAW_RECORDS, RECORDS_INPUT, *LAYER_WRITERS)
MODES = ("read", "write", "delete")
WORKLOAD_NAME = re.compile(r"[a-z][a-z0-9_]{2,40}")
RESERVED_NAMES = {"root", "admin", "minioadmin"}
BUCKET_NAME = re.compile(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]")
USER_PREFIX = "workload_"


class GrantsError(ValueError):
    """The grants file or a bucket name is not usable."""


def user_name(workload: str) -> str:
    return f"{USER_PREFIX}{workload}"


def policy_name(workload: str) -> str:
    return f"{USER_PREFIX}{workload}"


def entry_problems(name: str, access: Mapping[str, Any]) -> list[str]:
    """The refusals for the form of one entry: a prefix that is not a data prefix, a mode that is not read, write or delete, a list that is empty."""
    found = []
    for prefix, modes in access.items():
        if prefix not in PREFIXES:
            found.append(f"{name}: a prefix that is not one of the data prefixes")
        elif not isinstance(modes, list | tuple) or not modes or any(mode not in MODES for mode in modes):
            found.append(f"{name}: {prefix} needs a list of the modes read, write and delete")
    return found


def problems(workloads: Mapping[str, Mapping[str, Any]]) -> list[str]:
    """Each refusal of the rules for ``workloads`` (name to access map), as a line, in a fixed order. An empty list means the grants pass."""
    found: list[str] = []
    for name in sorted(workloads):
        if WORKLOAD_NAME.fullmatch(name) is None or name in RESERVED_NAMES:
            found.append("a workload name that cannot be an AIStor user name")
            continue
        access = workloads[name]
        formed = entry_problems(name, access)
        found.extend(formed)
        if formed:
            continue
        modes_of = {prefix: set(modes) for prefix, modes in access.items()}
        for prefix, modes in sorted(modes_of.items()):
            if "delete" in modes and prefix != RECORDS_INPUT and prefix not in LAYER_WRITERS:
                found.append(f"{name}: no workload deletes in {prefix}")
            if prefix == "warehouse" and "write" in modes:
                found.append(f"{name}: no workload writes the whole warehouse prefix")
            if prefix in LAYER_WRITERS and modes & {"write", "delete"}:
                owner = LAYER_WRITERS[prefix] == name
                compaction = name == COMPACTION_WORKLOAD and "delete" not in modes
                if not owner and not compaction:
                    found.append(f"{name}: only the owner of {prefix} writes or deletes in it")
            if prefix == RAW_RECORDS and "write" in modes and name != RAW_RECORDS_WRITER:
                found.append(f"{name}: only the record job writes {RAW_RECORDS}")
            if prefix == RECORDS_INPUT and "write" in modes and name not in (RECORDS_WRITER, RAW_RECORDS_WRITER):
                found.append(f"{name}: only the orchestrator and the record job write {RECORDS_INPUT}")
            if prefix == RECORDS_INPUT and "delete" in modes and name != RECORDS_WRITER:
                found.append(f"{name}: only the orchestrator deletes in {RECORDS_INPUT}")
            if prefix == MANIFESTS and "write" in modes and name != MANIFEST_WRITER:
                found.append(f"{name}: only the checksum check writes the manifests")
        if name == COMPACTION_WORKLOAD and any("delete" in modes for modes in modes_of.values()):
            found.append(f"{name}: the maintenance workload deletes nothing")
    return found


def load_grants(text: str) -> dict[str, dict[str, list[str]]]:
    """The access map of each workload from the text of the grants file, or ``GrantsError`` when the file is not exactly its one form or breaks a rule."""
    try:
        document = json.loads(text)
    except ValueError:
        raise GrantsError("the workload grants file is not JSON") from None
    if not isinstance(document, dict) or set(document) != {"workloads"} or not isinstance(document["workloads"], dict):
        raise GrantsError("the workload grants file holds one object, workloads, mapping each name to its entry")
    workloads: dict[str, dict[str, list[str]]] = {}
    for name, entry in document["workloads"].items():
        if not isinstance(entry, dict) or set(entry) != {"access"} or not isinstance(entry["access"], dict):
            raise GrantsError("each workload entry holds one field, access, mapping prefixes to modes")
        if any(not isinstance(modes, list) for modes in entry["access"].values()):
            raise GrantsError("each prefix of an entry holds a list of modes")
        workloads[str(name)] = {str(prefix): [str(mode) for mode in modes] for prefix, modes in entry["access"].items()}
    refused = problems(workloads)
    if refused:
        raise GrantsError(f"the workload grants break a rule: {refused[0]}")
    return workloads


def policy_document(bucket: str, access: Mapping[str, Any]) -> dict[str, Any]:
    """The policy of one workload: list and get under its read prefixes, put under its write prefixes, delete under its delete prefixes, and for the read
    copies a put and a delete of an exact version only, on the one bucket and on no other resource. The order is fixed."""
    if BUCKET_NAME.fullmatch(bucket) is None:
        raise GrantsError("the bucket name is not a bucket name: 3 to 63 lower case letters, digits and hyphens")
    if entry_problems("workload", access):
        raise GrantsError("an access entry names a prefix or a mode that is not allowed")
    bucket_arn = f"arn:aws:s3:::{bucket}"
    by_mode = {mode: sorted(prefix for prefix, modes in access.items() if mode in modes) for mode in MODES}
    plain_write = [prefix for prefix in by_mode["write"] if prefix not in (RECORDS_INPUT, MANIFESTS)]
    plain_delete = [prefix for prefix in by_mode["delete"] if prefix != RECORDS_INPUT]
    candidates: list[tuple[bool, dict[str, Any]]] = [
        (
            bool(by_mode["read"]),
            {
                "Sid": "ListPrefixes",
                "Effect": "Allow",
                "Action": ["s3:ListBucket", "s3:ListBucketVersions"],
                "Resource": bucket_arn,
                "Condition": {"StringLike": {"s3:prefix": [f"{prefix}/*" for prefix in by_mode["read"]]}},
            },
        ),
        (
            bool(by_mode["read"]),
            {
                "Sid": "ReadObjects",
                "Effect": "Allow",
                "Action": ["s3:GetObject", "s3:GetObjectVersion"],
                "Resource": [f"{bucket_arn}/{prefix}/*" for prefix in by_mode["read"]],
            },
        ),
        (
            bool(plain_write),
            {
                "Sid": "WriteObjects",
                "Effect": "Allow",
                "Action": ["s3:AbortMultipartUpload", "s3:PutObject"],
                "Resource": [f"{bucket_arn}/{prefix}/*" for prefix in plain_write],
            },
        ),
        (
            MANIFESTS in by_mode["write"],
            {"Sid": "WriteManifests", "Effect": "Allow", "Action": ["s3:PutObject"], "Resource": [f"{bucket_arn}/{MANIFESTS}/*"]},
        ),
        (
            RECORDS_INPUT in by_mode["write"],
            {"Sid": "WriteRecordCopies", "Effect": "Allow", "Action": ["s3:PutObject"], "Resource": [f"{bucket_arn}/{RECORDS_INPUT}/*"]},
        ),
        (
            bool(plain_delete),
            {"Sid": "DeleteObjects", "Effect": "Allow", "Action": ["s3:DeleteObject"], "Resource": [f"{bucket_arn}/{prefix}/*" for prefix in plain_delete]},
        ),
        (
            RECORDS_INPUT in by_mode["delete"],
            {"Sid": "DeleteRecordCopyVersions", "Effect": "Allow", "Action": ["s3:DeleteObjectVersion"], "Resource": [f"{bucket_arn}/{RECORDS_INPUT}/*"]},
        ),
    ]
    return {"Version": "2012-10-17", "Statement": [statement for present, statement in candidates if present]}

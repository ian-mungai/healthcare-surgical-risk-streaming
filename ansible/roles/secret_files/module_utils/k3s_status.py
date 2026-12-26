"""The reply of ``k3s secrets-encrypt status``, declared once and read by the k3s role's module and by the host runner (lead rule C11).

The form is the one that k3s v1.37.2+k3s1 prints (pkg/cli/secretsencrypt/secrets_encrypt.go, ``Status``): either the one line of a cluster with no encryption
configuration, or the three status lines and, when the cluster holds a key, an empty line and the key table (its header, its rule line and one row for each
key: the active key's marker, its type and its name, and each other key's type and name). The rotation stages and the key types are the ones that the
server of that release gives (pkg/server/handlers/secrets-encrypt.go, ``encryptionStatus``).
"""

from __future__ import annotations

import re
from typing import Any

from ansible.module_utils.reply_schema import Boolean, Choice, ListOf, Record, ReplyError, Text, accepted

UNCONFIGURED = "Disabled, no configuration file found"
STAGES = ("start", "prepare", "rotate", "reencrypt_request", "reencrypt_active", "reencrypt_finished")
ACCEPTED_STAGES = ("start", "reencrypt_finished")
KEY_TYPES = ("AES-CBC", "XSalsa20-POLY1305")
HASHES_MATCH = "All hashes match"
KEY_ROW = Record(required={"active": Boolean(), "type": Choice(KEY_TYPES), "name": Text(nonempty=True, pattern=r"[^\s*]\S*")})
REPLIES: dict[str, Any] = {
    "k3s.secrets_status": Record(
        required={
            "Encryption Status": Choice(("Enabled", "Disabled")),
            "Current Rotation Stage": Choice(STAGES),
            "Server Encryption Hashes": Text(nonempty=True),
            "keys": ListOf(KEY_ROW),
        }
    ),
    "k3s.secrets_unconfigured": Record(required={"Encryption Status": Choice((UNCONFIGURED,))}),
}


def key_rows(table: list[str]) -> list[dict[str, Any]]:
    """The rows of the key table. k3s prints the table only when it holds a key, so a table has at least one row."""
    if len(table) < 3 or re.fullmatch(r"Active\s+Key Type\s+Name", table[0].strip()) is None:
        raise ReplyError("the key table is not whole")
    if re.fullmatch(r"-+\s+-+\s+-+", table[1].strip()) is None:
        raise ReplyError("the key table is not whole")
    rows: list[dict[str, Any]] = []
    for line in table[2:]:
        found = re.fullmatch(r"( \*)?\s+(\S+)\s+(\S+)", line)
        if found is None:
            raise ReplyError("a key row is not whole")
        rows.append({"active": found[1] is not None, "type": found[2], "name": found[3]})
    return rows


def parsed_status(output: str) -> dict[str, Any]:
    """The whole reading of one status output, or ``ReplyError``. The empty lines at its end are k3s's own and Ansible's to strip."""
    lines = output.rstrip("\n").split("\n")
    end = lines.index("") if "" in lines else len(lines)
    fields: dict[str, Any] = {}
    for line in lines[:end]:
        name, separator, value = line.partition(": ")
        if not separator or name in fields or ": " in value:
            raise ReplyError("a status line is not whole")
        fields[name] = value
    if fields == {"Encryption Status": UNCONFIGURED} and end == len(lines):
        accepted(REPLIES["k3s.secrets_unconfigured"], fields)
        return fields
    if "keys" in fields:
        raise ReplyError("a status line is not one that the status has")
    fields["keys"] = key_rows(lines[end + 1 :]) if end < len(lines) else []
    accepted(REPLIES["k3s.secrets_status"], fields)
    return fields


def encrypted(reading: dict[str, Any]) -> bool:
    """Whether one whole reading proves new secrets encrypted: Enabled, at an accepted stage (owner Q64, Nov 23 2026) and with every server's hash matching."""
    return (
        reading["Encryption Status"] == "Enabled"
        and reading["Current Rotation Stage"] in ACCEPTED_STAGES
        and reading["Server Encryption Hashes"] == HASHES_MATCH
    )

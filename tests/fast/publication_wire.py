"""A Nessie 0.110.1 API v2 stand-in at the HTTP exchange for the publication tests, so the real client and the real ``NessiePublisher`` run on top of it.

It serves the calls of a publication: the configuration, a reference, the entries of ``name@hash`` in pages (every page names the effective reference, as
Nessie 0.110.1 does), the commit log, one table's content and the assignment, which it refuses when the base is not at the expected hash. A test plants an
inventory entry, another effective reference on one page or a refused call. It starts no server.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Sequence
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from scripts.stack.nessie import NessieClient

BRANCH, BASE = "bronze_run", "main"
HEAD, MOVED = "a" * 64, "b" * 64
BASE_HEAD = "c" * 64
SERVER_TEXT = "SERVER_TEXT_4417"
NO_REFERENCE = "none"
EMPTY = "0" * 64


def table_item(elements: Sequence[str], snapshot: int) -> dict[str, Any]:
    location = f"s3://warehouse/{'/'.join(elements)}/{snapshot}.json"
    content = {"type": "ICEBERG_TABLE", "metadataLocation": location, "snapshotId": snapshot}
    return {"type": "ICEBERG_TABLE", "name": {"elements": list(elements)}, "content": content}


def namespace_item(name: str) -> dict[str, Any]:
    return {"type": "NAMESPACE", "name": {"elements": [name]}, "content": {"type": "NAMESPACE", "elements": [name]}}


def inventory(snapshots: dict[str, int]) -> list[dict[str, Any]]:
    """The namespaces and tables of the dotted names in ``snapshots``, each a namespace and a table name."""
    namespaces = [namespace_item(name) for name in sorted({table.partition(".")[0] for table in snapshots})]
    return namespaces + [table_item(table.split("."), snapshot) for table, snapshot in snapshots.items()]


class WireNessie(NessieClient):
    """``base`` and ``branch`` are the entries of the base head and of the branch head. The branch was made on the base head unless ``base_moved``."""

    def __init__(self, base: list[dict[str, Any]], branch: list[dict[str, Any]]) -> None:
        super().__init__("http://nessie.invalid:19120/api/v2", 5)
        self.heads = {BRANCH: HEAD, BASE: BASE_HEAD}
        self.inventory = {BASE_HEAD: base, HEAD: branch}
        self.page_size = 100
        self.base_moved = False
        self.move_during_checks = False
        self.refusals: set[str] = set()
        self.effective: dict[tuple[str, int], str] = {}
        # The entries that a commit's inventory lists from its second reading on: a publication reads the inventory of the commit that it checks once.
        self.later: dict[str, list[dict[str, Any]]] = {}
        self.readings: Counter[str] = Counter()
        # The snapshot of a ``/contents`` reply that names another commit than the one asked for.
        self.contents_elsewhere: int | None = None
        self.left_out: set[tuple[str, str]] = set()
        self.assigns: list[tuple[str, str, str, str]] = []
        self.assign_sent = False

    def refused(self) -> tuple[int, bytes]:
        return 500, json.dumps({"errorCode": "UNKNOWN", "message": SERVER_TEXT}).encode()

    def answer(self, document: dict[str, Any], status: int = 200) -> tuple[int, bytes]:
        return status, json.dumps(document).encode()

    def reference_document(self, name: str, hash_value: str) -> dict[str, str]:
        return {"type": "BRANCH", "name": name, "hash": hash_value}

    def entries_page(self, name: str, at: str, query: dict[str, list[str]]) -> tuple[int, bytes]:
        start = int(query.get("page-token", ["0"])[0])
        number = start // self.page_size
        self.readings[at] += start == 0
        held = self.later[at] if at in self.later and self.readings[at] > 1 else self.inventory[at]
        items = [item for item in held if (at, ".".join(item["name"]["elements"])) not in self.left_out]
        more = start + self.page_size < len(items)
        document: dict[str, Any] = {"entries": items[start : start + self.page_size], "hasMore": more}
        if more:
            document["token"] = str(start + self.page_size)
        named = self.effective.get((at, number), at)
        if named != NO_REFERENCE:
            document["effectiveReference"] = self.reference_document(name, named)
        return self.answer(document)

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        parts = urlsplit(target)
        path = unquote(parts.path).removeprefix("/api/v2")
        if path == "/config":
            return self.answer({"defaultBranch": BASE, "noAncestorHash": EMPTY})
        pieces = path.removeprefix("/trees/").split("/")
        name, _, at = pieces[0].partition("@")
        if method == "PUT":
            self.assign_sent = True
            if "assign" in self.refusals:
                return self.refused()
            body = json.loads(payload or b"{}")
            self.assigns.append((name, at, body["name"], body["hash"]))
            if self.heads[name] != at:
                return self.answer({"errorCode": "REFERENCE_CONFLICT", "message": SERVER_TEXT}, 409)
            self.heads[name] = body["hash"]
            return self.answer({"reference": self.reference_document(name, body["hash"])})
        if len(pieces) == 1:
            if "reference" in self.refusals or ("reference after assign" in self.refusals and self.assign_sent):
                return self.refused()
            if name not in self.heads:
                return self.answer({"errorCode": "REFERENCE_NOT_FOUND", "message": SERVER_TEXT}, 404)
            return self.answer({"reference": self.reference_document(name, self.heads[name])})
        if pieces[1] == "entries":
            return self.refused() if "entries" in self.refusals else self.entries_page(name, at or self.heads[name], parse_qs(parts.query))
        if pieces[1] == "history":
            if "history" in self.refusals:
                return self.refused()
            commits = [at, MOVED if self.base_moved else BASE_HEAD, EMPTY]
            log = [
                {"commitMeta": {"hash": commit, "message": "commit"}, "parentCommitHash": parent}
                for commit, parent in zip(commits[:-1], commits[1:], strict=True)
            ]
            return self.answer({"logEntries": log, "hasMore": False})
        if pieces[1] == "contents":
            if self.contents_elsewhere is not None:
                content = {"type": "ICEBERG_TABLE", "metadataLocation": "s3://warehouse/elsewhere.json", "snapshotId": self.contents_elsewhere}
                return self.answer({"content": content, "effectiveReference": self.reference_document(name, MOVED)})
            for item in self.inventory[at or self.heads[name]]:
                if ".".join(item["name"]["elements"]) == pieces[2]:
                    return self.answer({"content": item["content"]})
            return self.answer({"errorCode": "CONTENT_NOT_FOUND", "message": SERVER_TEXT}, 404)
        raise AssertionError(f"the stand-in has no answer for {method} {path}")

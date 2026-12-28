"""An in-memory Nessie behind the project's real client, for the case functions of the Nessie stack runner. Only ``request`` is replaced, so every reply goes
through the client's own checks. It holds branches, tags, commits with their keys, optimistic commits and merges, and paged entries that name their effective
reference as Nessie 0.110.1, API version 2, does (``RestV2TreeResource``: ``effectiveReference(toReference(resolvedHash))``), with their contents when asked,
contents of one key that name their effective reference the same way, and assignments of a branch on the condition of its hash. A listing names each
entry's content ID. A log of ``name@hash`` is paged as the listing is, each entry with its parent and the writer ``writer``. A merge answers with its target
branch and the expected hash of its path, and a typed or untyped deletion on the condition of the hash answers with the reference it deleted, as the pinned
server does (``MergeResponse``, ``SingleReferenceResponse``)."""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from typing import Any
from urllib.parse import unquote

from scripts.stack.nessie import KNOWN_REFUSALS, NessieClient, NessieConflict, NessieError

EMPTY = "0" * 64
Reply = dict[str, Any]


def refused(status: int, code: str, text: str) -> NessieError:
    """The error of the project's client for a refusal with ``text``: no word of the reply but a fixed reason of ``KNOWN_REFUSALS`` reaches its message."""
    kind = NessieConflict if status == 409 else NessieError
    known = next((f": {reason}" for reason in KNOWN_REFUSALS if reason in text), "")
    return kind(f"a call was refused with status {status}{known}", status=status, error_code=code, whole=True)


class MemoryNessie(NessieClient):
    """``page_size`` splits a listing of entries into pages. ``named`` may change the effective reference of a page: it gets the reference that was asked
    for, the page's number from 0 and the true value."""

    def __init__(self, page_size: int = 100, named: Callable[[str, int, Reply], Reply] | None = None) -> None:
        super().__init__("http://127.0.0.1:1/api/v2")
        self.page_size = page_size
        self.named = named or (lambda _, __, true: true)
        self.references: dict[str, list[str]] = {"main": ["BRANCH", EMPTY]}
        self.commits: dict[str, tuple[str, dict[str, Reply], set[str]]] = {EMPTY: ("", {}, set())}
        self.messages: dict[str, str] = {}
        self.writer = "synthetic-writer"
        self.asked: list[str] = []

    def history(self, head: str) -> list[str]:
        found = [head]
        while self.commits[found[-1]][0]:
            found.append(self.commits[found[-1]][0])
        return found

    def changed(self, head: str, since: str) -> set[str]:
        """The keys that the commits after ``since`` up to ``head`` changed."""
        keys: set[str] = set()
        for value in self.history(head):
            if value == since:
                break
            keys |= self.commits[value][2]
        return keys

    def shown(self, name: str, value: str | None = None) -> Reply:
        kind, head = self.references[name]
        return {"type": kind, "name": name, "hash": value or head}

    def add(self, parent: str, entries: dict[str, Reply], keys: set[str], message: str = "") -> str:
        value = hashlib.sha256(f"{len(self.commits)} {parent}".encode()).hexdigest()
        self.commits[value] = (parent, entries, keys)
        self.messages[value] = message
        return value

    def request(self, method: str, path: str, body: Reply | None = None, query: dict[str, str] | None = None) -> Any:
        body, query = body or {}, query or {}
        if path == "/config":
            return {"actualApiVersion": 2, "maxSupportedApiVersion": 2, "noAncestorHash": EMPTY, "defaultBranch": "main"}
        if (method, path) == ("POST", "/trees"):
            if query["name"] in self.references:
                raise refused(409, "REFERENCE_ALREADY_EXISTS", query["name"])
            self.references[query["name"]] = [query["type"], body["hash"]]
            return {"reference": self.shown(query["name"])}
        target, _, rest = unquote(path.removeprefix("/trees/")).partition("/")
        name, _, value = target.partition("@")
        if name not in self.references:
            raise refused(404, "REFERENCE_NOT_FOUND", f"Named reference '{name}' not found")
        head = self.references[name][1]
        if value and value not in self.history(head) and rest != "entries":
            raise refused(404, "REFERENCE_NOT_FOUND", f"Could not find commit '{value}' in reference '{name}'")
        if rest == "entries":
            return self.listing(target, name, value or head, int(query.get("page-token", "0")), query.get("content") == "true")
        if rest.startswith("contents/"):
            return self.content_of(name, value or head, rest.removeprefix("contents/"))
        if method == "PUT":
            return self.assign(name, value, body["hash"])
        if method == "DELETE":
            return self.delete(name, value, query.get("type"))
        if rest == "history":
            return self.log(value or head, int(query.get("page-token", "0")), int(query.get("max-records", "100")), query.get("fetch") == "ALL")
        if rest == "history/commit":
            return self.commit_to(name, value, body["operations"], body["commitMeta"]["message"])
        if rest == "history/merge":
            return self.merge_into(name, value, body["fromHash"], body["message"])
        return {"reference": self.shown(name)}

    def log(self, value: str, first: int, size: int, operations: bool) -> Reply:
        commits = [item for item in self.history(value) if item != EMPTY]
        page = [
            {
                "commitMeta": {"hash": item, "message": self.messages[item], "allProperties": {"app-id": [self.writer]}},
                "parentCommitHash": self.commits[item][0],
                **({"operations": [{"type": "PUT", "key": {"elements": key.split(".")}} for key in sorted(self.commits[item][2])]} if operations else {}),
            }
            for item in commits[first : first + size]
        ]
        more = first + size < len(commits)
        return {"logEntries": page, "hasMore": more, **({"token": str(first + size)} if more else {})}

    def delete(self, name: str, value: str, kind: str | None) -> Reply:
        held = self.references[name]
        if held[1] != value:
            raise refused(409, "REFERENCE_CONFLICT", f"the reference {name} is not at the expected hash")
        if kind is not None and held[0] != kind:
            raise refused(400, "BAD_REQUEST", "Expected reference type")
        shown = self.shown(name)
        del self.references[name]
        return {"reference": shown}

    def listing(self, asked: str, name: str, value: str, first: int, content: bool = False) -> Reply:
        self.asked.append(asked)
        held = self.commits[value][1]
        page = sorted(held)[first : first + self.page_size]
        listed = [
            {"type": held[key]["type"], "name": {"elements": key.split(".")}, "contentId": held[key]["id"], **({"content": held[key]} if content else {})}
            for key in page
        ]
        more = first + self.page_size < len(held)
        effective = self.named(name, first // self.page_size, self.shown(name, value))
        return {"effectiveReference": effective, "entries": listed, "hasMore": more, **({"token": str(first + self.page_size)} if more else {})}

    def content_of(self, name: str, value: str, key: str) -> Reply:
        if key not in self.commits[value][1]:
            raise refused(404, "CONTENT_NOT_FOUND", f"Could not find content for key '{key}'")
        return {"content": self.commits[value][1][key], "effectiveReference": self.shown(name, value)}

    def assign(self, branch: str, expected: str, value: str) -> Reply:
        if self.references[branch][1] != expected:
            raise refused(409, "REFERENCE_CONFLICT", f"the branch {branch} is not at the expected hash")
        self.references[branch][1] = value
        return {"reference": self.shown(branch)}

    def commit_to(self, branch: str, expected: str, operations: list[Reply], message: str = "") -> Reply:
        head = self.references[branch][1]
        keys = {".".join(operation["key"]["elements"]) for operation in operations}
        if clash := sorted(keys & self.changed(head, expected)):
            raise refused(409, "REFERENCE_CONFLICT", f"the key {clash[0]} changed")
        entries, added = dict(self.commits[head][1]), []
        for operation in operations:
            key = ".".join(operation["key"]["elements"])
            if operation["type"] == "DELETE":
                entries.pop(key)
                continue
            content = dict(operation["content"])
            if "id" not in content:
                content["id"] = f"content-{len(self.commits)}-{key}"
                added.append({"key": operation["key"], "contentId": content["id"]})
            entries[key] = content
        self.references[branch][1] = self.add(head, entries, keys, message)
        return {"targetBranch": self.shown(branch), "addedContents": added}

    def merge_into(self, target: str, expected: str, source: str, message: str = "") -> Reply:
        head = self.references[target][1]
        if head == EMPTY:
            raise refused(404, "REFERENCE_NOT_FOUND", "No common ancestor")
        base = next(value for value in self.history(source) if value in self.history(head))
        theirs = self.changed(source, base)
        if clash := sorted(theirs & self.changed(head, base)):
            raise refused(409, "REFERENCE_CONFLICT", f"the key {clash[0]} changed on both")
        entries = dict(self.commits[head][1])
        for key in theirs:
            if key in self.commits[source][1]:
                entries[key] = self.commits[source][1][key]
            else:
                entries.pop(key, None)
        self.references[target][1] = self.add(head, entries, theirs, message)
        resultant = self.references[target][1]
        return {"targetBranch": target, "expectedHash": expected, "effectiveTargetHash": head, "resultantTargetHash": resultant, "wasApplied": True}

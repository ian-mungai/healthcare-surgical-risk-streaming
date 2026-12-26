"""A stand-in of Airbyte's public API for the tests of the connection step, with the replies in the shapes that its schemas give.

It keeps the objects and their jobs, fills the fields that the server fills, answers each secret field as Airbyte's mask and keeps a log of each write. The
slow tests of the step and the fast test of every reply declaration (``test_reply_declarations``) use it.
"""

from __future__ import annotations

import copy
import importlib.util
import sys
from types import ModuleType
from typing import Any
from urllib.parse import parse_qs, urlparse

from scripts.ingestion.connection import desired_state, full_release_selection
from tests.fast.ansible_paths import ROLES, shared_module

MODULE = ROLES / "airbyte" / "library" / "airbyte_connection.py"
WORKSPACE = "11111111-1111-1111-1111-111111111111"
HIDDEN_ONE = "client-id-that-must-not-leak"
HIDDEN_TWO = "client-secret-that-must-not-leak"
HIDDEN_THREE = "token-that-must-not-leak"
KEY_ID = "AKIAEXAMPLEKEYID0001"
KEY_VALUE = "key-value-that-must-not-leak-0001"
KEYS = {"access_key_id": KEY_ID, "secret_access_key": KEY_VALUE}
SOURCE_DEFINITION_ID = "88888888-8888-8888-8888-888888888881"
DESTINATION_DEFINITION_ID = "88888888-8888-8888-8888-888888888882"
MASK = "**********"
PUBLIC_KEY = {"aws_access_key_id": "anonymous", "aws_secret_access_key": "anonymous"}
MASKED_FIELDS = {"access_key_id", "secret_access_key", "aws_access_key_id", "aws_secret_access_key"}
CREATED = ["source", "destination", "connection"]
# The words of the one fixed notice: the run stopped before it wrote, and the operator removes the object by hand.
NOTICE = "remove it by hand"
EDITS = ("PUT", "PATCH", "DELETE")
EARLIER = {
    "connections": ("vitaldb_clinical_data_records", "vitaldb_lab_data_records", "vitaldb_track_list_records"),
    "sources": ("vitaldb_clinical_data_source", "vitaldb_lab_data_source", "vitaldb_track_list_source"),
    "destinations": ("vitaldb_records_destination",),
}


def load_module() -> ModuleType:
    shared_module("reply_schema")
    spec = importlib.util.spec_from_file_location("airbyte_connection", MODULE)
    if spec is None or spec.loader is None:
        raise ImportError("the module cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    sys.modules["airbyte_connection"] = module
    spec.loader.exec_module(module)
    return module


MODULE_UNDER_TEST = load_module()
REPLY_SCHEMA: Any = shared_module("reply_schema")
NOT_SET = object()


def document() -> dict[str, Any]:
    return desired_state(
        full_release_selection(),
        bucket="imungai-example-project",
        region="us-west-2",
        endpoint="http://10.42.0.1:9000",
        publisher_endpoint="http://10.42.0.1:9100",
        source_tag="4.16.4",
        destination_tag="1.9.11",
    )


def workspace_row(identifier: str) -> dict[str, Any]:
    return {"workspaceId": identifier, "name": "w", "dataResidency": "auto", "notifications": {}}


# A planted record takes the fields that the server writes into every reply of its kind; this value keeps a field out.
MISSING = "<missing>"
SERVER_FIELDS: dict[str, dict[str, Any]] = {
    "sources": {"createdAt": 1, "sourceType": "file"},
    "destinations": {"createdAt": 1, "destinationType": "s3"},
    "connections": {"createdAt": 1, "tags": []},
}


def served(kind: str, row: dict[str, Any]) -> dict[str, Any]:
    return {name: value for name, value in (SERVER_FIELDS.get(kind, {}) | row).items() if value != MISSING}


# What the server gives a connection's stream for the fields that the create does not send, with the cursor of the source's own catalog.
STREAM_OF_THE_SERVER = {"cursorField": ["_ab_source_file_last_modified"], "primaryKey": [], "mappers": [], "selectedFields": []}


class FakeAirbyte:
    """Airbyte's public API as far as the module uses it. Every answer carries the fields that the server fills and the document does not hold."""

    def __init__(self, workspaces: int = 1, *, builtin: bool = True) -> None:
        self.workspaces = [WORKSPACE, "22222222-2222-2222-2222-222222222222"][:workspaces]
        self.objects: dict[str, dict[str, dict[str, Any]]] = {
            "source_definitions": {},
            "destination_definitions": {},
            "sources": {},
            "destinations": {},
            "connections": {},
            "jobs": {},
        }
        self.stale: set[tuple[str, str]] = set()
        self.writes: list[str] = []
        self.calls: list[str] = []
        self.counter = 0
        self.fail_on: str | None = None
        self.damage: tuple[str, str | None, str, Any] | None = None
        self.write_damage: tuple[str, str, str, str] | None = None
        self.write_log: list[tuple[str, str]] = []
        self.bodies: list[tuple[str, str, dict[str, Any]]] = []
        self.keys: dict[str, str] = dict(KEYS)
        self.limit = 100
        # What every page of a paged list answers as its next, where a test plants it; the definitions lists are not paged and answer no next.
        self.next_of: Any = NOT_SET
        self.definitions_next: Any = NOT_SET
        # What a read of one job by its ID answers where a list of the jobs shows another status: a list that is behind.
        self.job_reads: dict[int, str] = {}
        if builtin:
            self.add_definition("source", SOURCE_DEFINITION_ID, "airbyte/source-s3", "4.16.4")
            self.add_definition("destination", DESTINATION_DEFINITION_ID, "airbyte/destination-s3", "1.9.11")

    def add_definition(self, kind: str, identifier: str, repository: str, tag: str, name: str = "S3") -> None:
        """A definition that Airbyte holds already, as its built-in ones: the module never writes one."""
        self.objects[f"{kind}_definitions"][identifier] = {
            "id": identifier,
            "name": name,
            "dockerRepository": repository,
            "dockerImageTag": tag,
            "documentationUrl": "https://example.invalid",
        }

    def add_job(self, connection_id: str, status: str) -> int:
        number = 900 + len(self.objects["jobs"])
        self.objects["jobs"][str(number)] = {"jobId": number, "status": status, "connectionId": connection_id, "jobType": "sync", "startTime": "t"}
        return number

    def new_id(self) -> str:
        self.counter += 1
        return f"00000000-0000-0000-0000-{self.counter:012d}"

    def request(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        self.calls.append(f"{method} {path}")
        if self.fail_on and self.fail_on in f"{method} {path}":
            raise MODULE_UNDER_TEST.ApiError(f"{method} {path} answered a reply that did not come whole")
        url = urlparse(path)
        parts = url.path.strip("/").split("/")
        query = parse_qs(url.query)
        offset = int(query.get("offset", ["0"])[0])
        self.limit = int(query.get("limit", ["100"])[0])
        if method == "GET":
            return self.read(parts, offset, query)
        self.writes.append(f"{method} {url.path}")
        self.bodies.append((method, url.path, copy.deepcopy(body or {})))
        return self.write(method, parts, copy.deepcopy(body or {}))

    KIND_NAMES = {
        "source_definitions": "source_definition",
        "destination_definitions": "destination_definition",
        "sources": "source",
        "destinations": "destination",
        "connections": "connection",
        "jobs": "job",
    }

    def damaged(self, kind: str, rows: list[Any]) -> list[Any]:
        """The rows of one kind as a faulty server would answer them, when a test has planted a fault for that kind."""
        if self.damage is None or self.damage[0] != kind:
            return rows
        _, key, how, expected = self.damage
        out: list[Any] = []
        for row in rows:
            if how == "not an object":
                out.append("not an object")
                continue
            name = str(key)
            if how == "missing":
                row.pop(name, None)
            elif how == "empty":
                row[name] = ""
            elif how == "not a uuid":
                row[name] = "an-id-that-is-text-but-not-a-uuid"
            else:
                row[name] = "a text" if expected is not str else 5
            out.append(row)
        return out

    def listing(self, kind: str, offset: int, query: dict[str, list[str]]) -> dict[str, Any]:
        kept = list(self.objects[kind].values())
        if kind == "jobs":
            kept = [row for row in kept if row["connectionId"] in query.get("connectionId", [])]
        rows = self.damaged(self.KIND_NAMES[kind], [self.masked(served(kind, copy.deepcopy(row))) for row in kept])
        page = rows[offset : offset + self.limit]
        # Airbyte gives a next on every page that holds objects and an empty next only on the empty page that ends the list (PaginationMapper.getNextOffset).
        following = "more" if page else ""
        return {"data": page, "next": following if self.next_of is NOT_SET else self.next_of}

    def definitions(self, kind: str) -> dict[str, Any]:
        """A definitions list: no limit or offset, the whole list in one reply, and no next key, as Airbyte leaves out a null field (NON_ABSENT)."""
        reply: dict[str, Any] = {"data": self.damaged(self.KIND_NAMES[kind], [copy.deepcopy(row) for row in self.objects[kind].values()])}
        if self.definitions_next is not NOT_SET:
            reply["next"] = self.definitions_next
        return reply

    def read(self, parts: list[str], offset: int, query: dict[str, list[str]]) -> dict[str, Any]:
        if len(parts) == 2 and parts[0] in ("sources", "destinations", "connections", "jobs"):
            # A read of one object by its ID, which Airbyte answers 404 when it holds no object of that ID.
            if parts[1] not in self.objects[parts[0]]:
                raise MODULE_UNDER_TEST.NotFound(f"GET /{parts[0]}/{parts[1]} answered 404")
            found = self.masked(served(parts[0], copy.deepcopy(self.objects[parts[0]][parts[1]])))
            if parts[0] == "jobs" and found["jobId"] in self.job_reads:
                found["status"] = self.job_reads[found["jobId"]]
            return dict(self.damaged(self.KIND_NAMES[parts[0]], [found])[0])
        if parts == ["workspaces"]:
            rows = [workspace_row(identifier) for identifier in self.workspaces]
            page = rows[offset : offset + self.limit]
            following = "more" if page else ""
            return {"data": self.damaged("workspace", page), "next": following if self.next_of is NOT_SET else self.next_of}
        if len(parts) == 2 and parts[0] == "workspaces":
            if parts[1] not in self.workspaces:
                raise MODULE_UNDER_TEST.NotFound(f"GET /workspaces/{parts[1]} answered 404")
            return dict(self.damaged("workspace", [workspace_row(parts[1])])[0])
        if len(parts) == 5 and parts[0] == "workspaces" and parts[2] == "definitions":
            kind = f"{parts[3][:-1]}_definitions"
            if parts[4] not in self.objects[kind]:
                raise MODULE_UNDER_TEST.NotFound(f"GET /{'/'.join(parts)} answered 404")
            return dict(self.damaged(self.KIND_NAMES[kind], [copy.deepcopy(self.objects[kind][parts[4]])])[0])
        if parts[0] == "workspaces" and parts[2:3] == ["definitions"]:
            return self.definitions(f"{parts[3][:-1]}_definitions")
        return self.listing(parts[0], offset, query)

    def write(self, method: str, parts: list[str], body: dict[str, Any]) -> dict[str, Any]:
        """Store the write and answer it. A test can plant a fault in the answer of one call: the object is stored, the answer is faulty."""
        kind = self.KIND_NAMES[parts[0]]
        self.write_log.append((method, kind))
        before = copy.deepcopy(self.objects) if (method, kind) in self.stale else None
        answer = copy.deepcopy(self.store(method, parts, body))
        if before is not None:
            # A create that the server acknowledges and does not keep.
            self.objects = before
        if self.write_damage is not None and self.write_damage[:2] == (method, kind):
            _, _, key, how = self.write_damage
            if how == "missing":
                answer.pop(key, None)
            else:
                answer[key] = "" if how == "empty" else "an-id-that-is-text-but-not-a-uuid"
        return answer

    def store(self, method: str, parts: list[str], body: dict[str, Any]) -> dict[str, Any]:
        kind = parts[0]
        if method == "DELETE":
            self.objects[kind].pop(parts[1], None)
            return {}
        key = {"sources": "sourceId", "destinations": "destinationId", "connections": "connectionId"}[kind]
        identifier = parts[1] if len(parts) > 1 else self.new_id()
        record = self.objects[kind].get(identifier, {"workspaceId": WORKSPACE}) | body | {key: identifier, "createdAt": 1}
        if kind in ("sources", "destinations"):
            record |= {f"{kind[:-1]}Type": "s3", "configuration": copy.deepcopy(body.get("configuration", {}))}
        if kind == "connections":
            configurations = copy.deepcopy(body.get("configurations", record.get("configurations", {})))
            configurations["streams"] = [stream | copy.deepcopy(STREAM_OF_THE_SERVER) for stream in configurations.get("streams", [])]
            record = {
                "tags": [],
                "prefix": "",
                "namespaceFormat": "${SOURCE_NAMESPACE}",
                "nonBreakingSchemaUpdatesBehavior": "ignore",
                "notifySchemaChanges": False,
            } | record
            record |= {"schedule": body.get("schedule", record.get("schedule", {"scheduleType": "manual"})), "configurations": configurations}
        self.objects[kind][identifier] = record
        return record

    @classmethod
    def masked(cls, node: Any) -> Any:
        """The answer of the API: every secret field of a configuration comes back as the mask and never as its value."""
        if isinstance(node, dict):
            return {name: MASK if name in MASKED_FIELDS else cls.masked(value) for name, value in node.items()}
        if isinstance(node, list):
            return [cls.masked(value) for value in node]
        return node

    def only(self, kind: str) -> dict[str, Any]:
        (record,) = self.objects[kind].values()
        return record

    def edits(self) -> list[str]:
        """Every write that would change an object that is there: none may ever be sent."""
        return [write for write in self.writes if write.split(" ")[0] in EDITS or "/cancel" in write]


def auth_secret(data: dict[str, Any], namespace: str = "airbyte") -> dict[str, Any]:
    """The reply of ``kubectl get secret airbyte-auth-secrets --output json``."""
    metadata = {
        "name": "airbyte-auth-secrets",
        "namespace": namespace,
        "uid": "00000000-0000-0000-0000-000000000009",
        "resourceVersion": "7",
        "creationTimestamp": "2026-12-01T00:00:00Z",
    }
    return {"apiVersion": "v1", "kind": "Secret", "type": "Opaque", "metadata": metadata, "data": data}


def token_reply(token: Any) -> dict[str, Any]:
    return {"access_token": token, "token_type": "Bearer", "expires_in": 600}


def apply(api: FakeAirbyte, wanted: dict[str, Any] | None = None) -> list[str]:
    changes: list[str] = MODULE_UNDER_TEST.reconcile(api, wanted or document(), api.keys)
    return changes


def made() -> FakeAirbyte:
    """An Airbyte that holds the three objects as a first run made them, with its log cleared."""
    api = FakeAirbyte()
    apply(api)
    api.writes.clear()
    api.calls.clear()
    api.bodies.clear()
    api.write_log.clear()
    return api

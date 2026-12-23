"""Lead rule C11 (a), (b) and (c): every reply kind of the setup step is declared once, and no mutation of a reply passes its declaration or its step.

The declarations are the ``REPLIES`` tables of the Airbyte connection step, the AIStor step, the namespace policy check and the k3s status reading. Two
checks walk every declaration. What a reply may leave out or leave empty is written out apart from the declarations (``reply_lenient``), so a declaration
that becomes more lenient than that list fails:

- on its own: a synthetic reply that holds every declared field, built here from the declaration's shape, is accepted; each mutation of it (an added field,
  an ``error`` or ``errors`` key at each object, each field and key that the list does not leave out removed, each text that the list does not leave empty
  set to the empty text, each field with each value of another JSON type, each list empty where it may not be and with one bad row, each added or changed
  XML part) is refused, and a reply without an optional field is accepted;
- in its step: the real step runs against its stand-in, the one reply of that kind is mutated the same way on its way to the step, and the step must refuse
  with its fixed notice and make no write after that reply.

Every declaration must have a step case, so a reply kind that is added without one fails here.
"""

from __future__ import annotations

import base64
import copy
import functools
import json
import re
import unittest
from collections.abc import Callable, Iterator
from typing import Any
from unittest import mock

from tests.fast import airbyte_stand_in as airbyte
from tests.fast import test_aistor_project_user as store
from tests.fast.ansible_paths import ROLES, shared_module
from tests.fast.reply_lenient import LENIENT, STRICT, Lenient
from tests.fast.test_namespace_policies import BRIDGE, DENY, PORTS, deny, namespace_item, own, policy_reader, printed_list
from tests.fast.test_namespace_policies import load as load_namespaces

SCHEMA: Any = shared_module("reply_schema")
K3S: Any = shared_module("k3s_status")
CONNECTION: Any = airbyte.MODULE_UNDER_TEST
AISTOR: Any = store.bootstrap
NAMESPACES: Any = load_namespaces()
# A value of each JSON type; a field takes the ones whose type its declaration does not have.
VALUES: tuple[Any, ...] = ("synthetic", 5, True, 1.5, None, [], {})
TEXT_SAMPLES = ("synthetic-text", "00000000-0000-0000-0000-000000000001", "us-east-1", "NoSuchBucket", "Bearer")
# The XML replies, by their root element.
XML_ROOTS = {"aistor.location": "LocationConstraint", "aistor.s3_error": "Error"}


def registry() -> dict[str, Any]:
    merged: dict[str, Any] = {}
    for table in (CONNECTION.REPLIES, AISTOR.REPLIES, NAMESPACES.REPLIES, K3S.REPLIES):
        if set(merged) & set(table):
            raise AssertionError("two modules declare one reply kind")
        merged |= table
    return merged


def types_of(spec: Any) -> set[type]:
    """The JSON types that a declaration takes, read from its form alone."""
    if isinstance(spec, SCHEMA.Either):
        return set().union(*(types_of(form) for form in spec.forms))
    forms: tuple[tuple[Any, type], ...] = (
        (SCHEMA.Text, str),
        (SCHEMA.Choice, str),
        (SCHEMA.Integer, int),
        (SCHEMA.Boolean, bool),
        (SCHEMA.Nothing, type(None)),
        (SCHEMA.ListOf, list),
        (SCHEMA.Record, dict),
        (SCHEMA.Table, dict),
        (SCHEMA.Foreign, dict),
    )
    return {kind for form, kind in forms if isinstance(spec, form)}


def sample(spec: Any) -> Any:
    """A synthetic value that holds every field that the declaration names, the optional ones included."""
    if isinstance(spec, SCHEMA.Text):
        return next(text for text in TEXT_SAMPLES if spec.pattern is None or re.fullmatch(spec.pattern, text))
    if isinstance(spec, SCHEMA.Integer):
        return spec.minimum or 0
    if isinstance(spec, SCHEMA.Boolean):
        return True
    if isinstance(spec, SCHEMA.Nothing):
        return None
    if isinstance(spec, SCHEMA.Choice):
        return spec.values[0]
    if isinstance(spec, SCHEMA.ListOf):
        return [sample(spec.row)]
    if isinstance(spec, SCHEMA.Record):
        return {name: sample(field) for name, field in {**spec.required, **spec.optional}.items()}
    if isinstance(spec, SCHEMA.Table):
        return {name: sample(spec.value) for name in (*spec.required, "synthetic-key")}
    if isinstance(spec, SCHEMA.Either):
        return sample(spec.forms[0])
    if isinstance(spec, SCHEMA.Foreign):
        return {"field": {"nested": "x"}}
    raise AssertionError(f"no sample of {spec}")


def accepts(spec: Any, value: Any) -> bool:
    try:
        SCHEMA.accepted(spec, value)
    except SCHEMA.ReplyError:
        return False
    return True


def mutations(spec: Any, value: Any, lenient: Lenient = STRICT, where: str = "") -> Iterator[tuple[str, Any]]:
    """Each way that ``value``, which fits ``spec``, can be changed so that it no longer may. What may be left out or left empty comes from ``lenient``
    alone, never from ``spec``."""
    for other in VALUES:
        if type(other) not in types_of(spec):
            yield f"a {type(other).__name__}", copy.deepcopy(other)
    if str in types_of(spec) and where not in lenient.empty:
        yield "an empty text", ""
    if isinstance(spec, SCHEMA.Either):
        # Two forms can be of one JSON type: the value's own form is the one that takes it.
        spec = next(form for form in spec.forms if accepts(form, value))
    if isinstance(spec, SCHEMA.Choice):
        yield "another text", "synthetic-other-value"
    elif isinstance(spec, SCHEMA.Text):
        if spec.pattern is not None:
            yield "a text of another form", "a text of another form !"
    elif isinstance(spec, SCHEMA.Integer):
        if spec.minimum is not None:
            yield "below the minimum", spec.minimum - 1
        if spec.maximum is not None:
            yield "above the maximum", spec.maximum + 1
    elif isinstance(spec, SCHEMA.ListOf):
        if not spec.empty:
            yield "an empty list", []
        for other in VALUES:
            if type(other) not in types_of(spec.row):
                yield f"a row that is a {type(other).__name__}", [*value, copy.deepcopy(other)]
        for index, row in enumerate(value):
            for label, changed in mutations(spec.row, row, lenient, f"{where}[]"):
                yield f"row {index}: {label}", [*value[:index], changed, *value[index + 1 :]]
    elif isinstance(spec, SCHEMA.Record):
        declared = {**spec.required, **spec.optional}
        for name, added in (("synthetic", 1), ("error", {"message": "synthetic"}), ("errors", ["synthetic"])):
            if name not in declared:
                yield f"the added field {name}", value | {name: added}
        for name in value:
            if under(where, name) not in lenient.optional:
                yield f"without {name}", {key: item for key, item in value.items() if key != name}
        for name, item in value.items():
            for label, changed in mutations(declared[name], item, lenient, under(where, name)):
                yield f"{name}: {label}", value | {name: changed}
    elif isinstance(spec, SCHEMA.Table):
        for name in ("error", "errors"):
            yield f"the key {name}", value | {name: sample(spec.value)}
        for name in lenient.keys.get(where, ()):
            yield f"without {name}", {key: item for key, item in value.items() if key != name}
        for name in value:
            for other in VALUES:
                if type(other) not in types_of(spec.value):
                    yield f"{name}: a {type(other).__name__}", value | {name: copy.deepcopy(other)}
            if str in types_of(spec.value) and f"{where}.*" not in lenient.empty:
                yield f"{name}: an empty text", value | {name: ""}
    elif isinstance(spec, SCHEMA.Foreign):
        yield "an error", value | {"error": "synthetic"}
        yield "a nested errors", value | {"synthetic": [{"errors": []}]}


def without_optional(spec: Any, value: Any) -> Iterator[tuple[str, Any]]:
    """Each reply without one optional field, at the top and one level down."""
    if isinstance(spec, SCHEMA.Record):
        for name in spec.optional:
            yield f"without {name}", {key: item for key, item in value.items() if key != name}
        for name, field in {**spec.required, **spec.optional}.items():
            for label, changed in without_optional(field, value[name]):
                yield f"{name}: {label}", value | {name: changed}


def xml_sample(name: str, spec: Any) -> str:
    if spec.required or spec.optional:
        children = "".join(xml_sample(child, element) for child, element in {**spec.required, **spec.optional}.items())
        return f"<{name}>{children}</{name}>"
    text = "NoSuchBucket" if name == "Code" else "us-east-1"
    return f"<{name}>{text}</{name}>"


def under(where: str, name: str) -> str:
    return f"{where}.{name}" if where else name


def leniencies(spec: Any, where: str = "") -> tuple[set[str], set[str], dict[str, tuple[str, ...]]]:
    """What a declaration itself leaves out, leaves empty and needs as keys, in the paths of ``reply_lenient``."""
    optional: set[str] = set()
    empty: set[str] = set()
    keys: dict[str, tuple[str, ...]] = {}
    parts: list[tuple[str, Any]] = []
    if isinstance(spec, SCHEMA.Record | SCHEMA.Element):
        optional |= {under(where, name) for name in spec.optional}
        parts = [(under(where, name), field) for name, field in {**spec.required, **spec.optional}.items()]
        if isinstance(spec, SCHEMA.Element) and not parts and (spec.text is None or accepts(spec.text, "")):
            empty.add(where)
    elif isinstance(spec, SCHEMA.ListOf):
        parts = [(f"{where}[]", spec.row)]
    elif isinstance(spec, SCHEMA.Table):
        parts = [(f"{where}.*", spec.value)]
        if spec.required:
            keys[where] = tuple(spec.required)
    elif isinstance(spec, SCHEMA.Either):
        parts = [(where, form) for form in spec.forms]
    elif isinstance(spec, SCHEMA.Text | SCHEMA.Choice) and accepts(spec, ""):
        empty.add(where)
    for path, part in parts:
        found = leniencies(part, path)
        optional, empty, keys = optional | found[0], empty | found[1], keys | found[2]
    return optional, empty, keys


def xml_mutations(name: str, spec: Any, body: str, lenient: Lenient = STRICT) -> Iterator[tuple[str, str]]:
    """Each way that an XML document of the declaration can be changed so that it no longer may, with what may be left out or left empty from
    ``lenient`` alone."""
    close = f"</{name}>"
    inner = body.index(">") + 1
    for label, added in (("an unknown element", "<Synthetic/>"), ("an error element", "<error>x</error>"), ("an errors element", "<errors/>")):
        yield label, body.replace(close, added + close) if spec.required or spec.optional else body[:inner] + added + body[inner:]
    yield "an attribute on the root", body.replace(f"<{name}", f'<{name} synthetic="x"', 1)
    yield "another namespace", body.replace(f"<{name}", f'<{name} xmlns="urn:synthetic"', 1)
    yield "a comment", body.replace(close, "<!-- synthetic -->" + close)
    yield "a processing instruction", body.replace(close, "<?synthetic?>" + close)
    yield "a document type", f"<!DOCTYPE {name}>" + body
    yield "a cut document", body[:-3]
    for child, element in {**spec.required, **spec.optional}.items():
        found = re.search(rf"<{child}>[^<]*</{child}>", body)
        if found is None:
            continue
        part = found.group(0)
        if child not in lenient.optional:
            yield f"without {child}", body.replace(part, "")
        if child not in lenient.empty:
            yield f"{child} empty", body.replace(part, f"<{child}></{child}>")
        yield f"{child} twice", body.replace(part, part + part)
        yield f"an element inside {child}", body.replace(part, f"<{child}><Synthetic/></{child}>")
        yield f"an attribute on {child}", body.replace(f"<{child}>", f'<{child} synthetic="x">')
        if element.text is not None and element.text.pattern is not None:
            yield f"{child} of another form", body.replace(part, f"<{child}>a text !</{child}>")
    if spec.required or spec.optional:
        yield "text beside the elements", body.replace(close, "synthetic" + close)
        return
    if "" not in lenient.empty:
        yield "an empty root", f"<{name}></{name}>"
    if spec.text is not None and spec.text.pattern is not None:
        yield "text of another form", f"<{name}>a text !</{name}>"


class DeclarationTest(unittest.TestCase):
    def test_each_declaration_accepts_its_whole_reply_and_refuses_every_mutation_of_it(self) -> None:
        for kind, spec in registry().items():
            if kind in XML_ROOTS:
                continue
            value = sample(spec)
            with self.subTest(kind=kind):
                self.assertEqual(value, SCHEMA.accepted(spec, value), "control: the whole synthetic reply")
                count = 0
                for label, changed in mutations(spec, value, LENIENT[kind]):
                    count += 1
                    with self.subTest(kind=kind, mutation=label), self.assertRaises(SCHEMA.ReplyError):
                        SCHEMA.accepted(spec, changed)
                self.assertGreater(count, 5)
                for label, changed in without_optional(spec, value):
                    with self.subTest(kind=kind, optional=label):
                        SCHEMA.accepted(spec, changed)

    def test_each_xml_declaration_accepts_its_whole_document_and_refuses_every_mutation_of_it(self) -> None:
        for kind, root in XML_ROOTS.items():
            spec = registry()[kind]
            body = xml_sample(root, spec)
            with self.subTest(kind=kind):
                SCHEMA.accepted_xml(root, spec, body)
                count = 0
                for label, changed in xml_mutations(root, spec, body, LENIENT[kind]):
                    count += 1
                    self.assertNotEqual(body, changed, label)
                    with self.subTest(kind=kind, mutation=label), self.assertRaises(SCHEMA.ReplyError):
                        SCHEMA.accepted_xml(root, spec, changed)
                self.assertGreater(count, 8)

    def test_the_written_out_leniency_is_exactly_what_the_declarations_take(self) -> None:
        """A line of ``reply_lenient`` that no declaration needs would let the declaration become more lenient with no test noticing."""
        self.assertEqual(set(registry()), set(LENIENT))
        for kind, spec in registry().items():
            with self.subTest(kind=kind):
                optional, empty, keys = leniencies(spec)
                self.assertEqual((sorted(LENIENT[kind].optional), sorted(LENIENT[kind].empty)), (sorted(optional), sorted(empty)))
                self.assertEqual(dict(LENIENT[kind].keys), keys)

    def test_control_the_mutator_takes_no_leniency_from_the_declaration(self) -> None:
        """Round 17: a field that became optional and a text that may be empty, in a union included, are still mutated."""
        loose = SCHEMA.Record(
            required={"port": SCHEMA.Either((SCHEMA.Integer(minimum=1), SCHEMA.Text()))},
            optional={"createdAt": SCHEMA.Text(), "data": SCHEMA.Table(SCHEMA.Text())},
        )
        value = {"port": 1, "createdAt": "t", "data": {"key": "v"}}
        changed = [reply for _, reply in mutations(loose, value)]
        for wanted in (
            {"port": 1, "data": {"key": "v"}},
            value | {"port": ""},
            value | {"createdAt": ""},
            value | {"data": {"key": ""}},
        ):
            self.assertIn(wanted, changed)
        element = SCHEMA.Element(optional={"Key": SCHEMA.Element()})
        documents = [body for _, body in xml_mutations("Error", element, "<Error><Key>k</Key></Error>")]
        for body in ("<Error></Error>", "<Error><Key></Key></Error>"):
            self.assertIn(body, documents)

    def test_only_a_declared_error_reply_names_an_error_field(self) -> None:
        def names(spec: Any) -> Iterator[str]:
            if isinstance(spec, SCHEMA.Record | SCHEMA.Element):
                for name, field in {**spec.required, **spec.optional}.items():
                    yield name
                    yield from names(field)
            elif isinstance(spec, SCHEMA.ListOf):
                yield from names(spec.row)
            elif isinstance(spec, SCHEMA.Either):
                for form in spec.forms:
                    yield from names(form)

        self.assertEqual({"aistor.error"}, {kind for kind, spec in registry().items() if {"error", "errors"} & set(names(spec))})


class Seen:
    """What a step did once the mutated reply reached it."""

    def __init__(self) -> None:
        self.value: Any = None
        self.at: int | None = None


@functools.cache
def small_document() -> dict[str, Any]:
    """The raw connection's document with two of its files, since each mutation runs the whole step again."""
    wanted = airbyte.document()
    streams = wanted["source"]["configuration"]["streams"]
    streams[0]["globs"] = streams[0]["globs"][:2]
    return wanted


def airbyte_state(name: str) -> airbyte.FakeAirbyte:
    """``fresh``: nothing yet, so three creates follow the reads. ``missing connection``: the actors are there and one other connection, so the connection's
    create follows. ``made``: a rerun with one ended job."""
    api = airbyte.FakeAirbyte()
    if name == "fresh":
        return api
    airbyte.apply(api, small_document())
    api.writes.clear()
    api.calls.clear()
    if name == "made":
        api.add_job(api.only("connections")["connectionId"], "succeeded")
        return api
    other = api.new_id()
    api.objects["connections"][other] = copy.deepcopy(api.only("connections")) | {
        "connectionId": other,
        "name": "synthetic-other-connection",
        "sourceId": "55555555-5555-5555-5555-555555555555",
        "destinationId": "66666666-6666-6666-6666-666666666666",
    }
    del api.objects["connections"][next(iter(api.objects["connections"]))]
    return api


def auth_reply() -> dict[str, Any]:
    encoded = base64.b64encode(b"synthetic-value").decode()
    return airbyte.auth_secret({CONNECTION.ID_FIELD: encoded, CONNECTION.KEY_FIELD: encoded})


def airbyte_run(state: str, target: Callable[[str, str], bool], change: Callable[[Any], Any]) -> tuple[Seen, list[str], str]:
    """The module's own entry over the stand-in: the reply of the first call that ``target`` picks (``secret`` for kubectl's) goes through ``change``.
    Returns what was seen, the writes and the message of the refusal (empty when the run passed)."""
    api = airbyte_state(state)
    seen = Seen()

    def through(method: str, path: str, reply: Any) -> Any:
        if seen.at is None and target(method, path):
            seen.value, seen.at = reply, len(api.writes)
            return change(copy.deepcopy(reply))
        return reply

    module = mock.Mock(
        params={
            "operation": "apply",
            "document": copy.deepcopy(small_document()),
            "secrets_directory": "/synthetic",
            "base_url": "http://127.0.0.1:8000/api/public/v1",
            "namespace": "airbyte",
            "kubectl": ["synthetic-kubectl"],
            "timeout_seconds": 5,
            "run_seconds": 30,
        }
    )
    module.run_command.side_effect = lambda *_, **__: (0, json.dumps(through("secret", "", auth_reply())), "")

    def exchange(_client: Any, method: str, path: str, body: dict[str, Any] | None) -> tuple[int, str]:
        reply = airbyte.token_reply("synthetic-token") if path == "/applications/token" else api.request(method, path, body)
        return 200, json.dumps(through(method, path, reply))

    with (
        mock.patch.object(CONNECTION, "AnsibleModule", return_value=module),
        mock.patch.object(CONNECTION, "read_key_files", return_value=airbyte.KEYS),
        mock.patch.object(CONNECTION.HttpApi, "exchange", autospec=True, side_effect=exchange),
    ):
        CONNECTION.main()
    message = module.fail_json.call_args.kwargs["msg"] if module.fail_json.called else ""
    return seen, list(api.writes), message


def get(pattern: str) -> Callable[[str, str], bool]:
    return lambda method, path: method == "GET" and re.fullmatch(pattern, path.split("?")[0]) is not None


def post(path: str) -> Callable[[str, str], bool]:
    return lambda method, asked: method == "POST" and asked == path


ID = r"[0-9a-f-]{36}"
# For each Airbyte reply kind: the state of the server and the call whose reply is mutated; a kind that more than one call answers has a case for each.
AIRBYTE_CASES: dict[str, list[tuple[str, Callable[[str, str], bool]]]] = {
    "airbyte.auth_secret": [("fresh", lambda method, path: method == "secret")],
    "airbyte.token": [("fresh", post("/applications/token"))],
    "airbyte.workspaces_page": [("fresh", get("/workspaces"))],
    "airbyte.workspace": [("fresh", get(f"/workspaces/{ID}"))],
    "airbyte.source_definitions": [("fresh", get(f"/workspaces/{ID}/definitions/sources"))],
    "airbyte.destination_definitions": [("fresh", get(f"/workspaces/{ID}/definitions/destinations"))],
    "airbyte.source_definition": [("fresh", get(f"/workspaces/{ID}/definitions/sources/{ID}"))],
    "airbyte.destination_definition": [("fresh", get(f"/workspaces/{ID}/definitions/destinations/{ID}"))],
    "airbyte.sources_page": [("missing connection", get("/sources"))],
    "airbyte.destinations_page": [("missing connection", get("/destinations"))],
    "airbyte.connections_page": [("missing connection", get("/connections"))],
    "airbyte.jobs_page": [("made", get("/jobs"))],
    "airbyte.source": [("missing connection", get(f"/sources/{ID}")), ("fresh", post("/sources"))],
    "airbyte.destination": [("missing connection", get(f"/destinations/{ID}")), ("fresh", post("/destinations"))],
    "airbyte.connection": [("missing connection", get(f"/connections/{ID}")), ("fresh", post("/connections"))],
    "airbyte.job": [("made", get("/jobs/[0-9]+"))],
}
AIRBYTE_REFUSALS = ("remove it by hand", "the secret airbyte-auth-secrets", "POST /applications/token answered")


def aistor_world(state: str) -> store.World:
    """``fresh``: the first bootstrap of an empty server. ``unpublished``: every account is there and the first bootstrap has not ended, so the step would
    write OpenBao and the marker. ``repair``: an approved repair of a project user that is disabled, holds another policy and is in a group."""
    if state == "fresh":
        world = store.World(airbyte=True)
        world.server.users["synthetic-existing"] = {"status": "enabled", "policies": [], "groups": [], "password": store.OTHER_VALUE}
        return world.settle()
    world = store.deployed(airbyte=True)
    if state.startswith("repair"):
        user = world.server.users[store.USER]
        user["status"], user["policies"], user["groups"] = "disabled", [*user["policies"], "consoleAdmin"], ["admins"]
        return world.settle()
    world.marker.exists = False
    world.bao.stored = world.audit_bao.stored = world.airbyte_bao.stored = None
    if state == "recorded group":
        world.marker.recorded = {store.USER: ["admins"]}
        world.server.known_groups.add("admins")
    if state == "refused audit password":
        world.audit_bao.stored = {"user": store.AUDIT_USER, "password": store.OTHER_VALUE}
    if state in ("listed rows", "no bucket"):
        world.server.bucket_exists = state == "listed rows"
        if state == "listed rows":
            row = {"status": "success", "type": "file", "lastModified": "t", "size": 1, "key": "synthetic", "etag": "e"}
            world.server.sign_in_answer = AISTOR.Result(0, json.dumps(row) + "\n")
    return world.settle()


def call_of(kind: str, *words: str) -> Callable[[Any], bool]:
    return lambda call: call.kind == kind and call.arguments[: len(words)] == words


# For each AIStor reply kind: the state, the call whose answer is mutated and the form of the answer (``json``, ``line`` of a list, ``raw`` body and
# status, or ``xml``).
AISTOR_CASES: dict[str, list[tuple[str, Callable[[Any], bool], str]]] = {
    "aistor.user": [
        ("unpublished", call_of("read", "admin", "user", "info"), "json"),
        ("fresh", call_of("read", "admin", "user", "list"), "line"),
    ],
    "aistor.policy": [("unpublished", call_of("read", "admin", "policy", "info"), "json")],
    "aistor.policy_line": [("fresh", call_of("read", "admin", "policy", "list"), "line")],
    "aistor.group": [("recorded group", call_of("read", "admin", "group", "info"), "json")],
    "aistor.error": [
        ("fresh", call_of("read", "admin", "user", "info"), "json"),
        # The listing of a bucket that is not made yet: the form of the error that names only the bucket.
        ("no bucket", call_of("sign_in"), "json"),
    ],
    "aistor.listing_row": [("listed rows", call_of("sign_in"), "line")],
    "aistor.raw_user": [("unpublished", call_of("audit_user"), "raw")],
    "aistor.raw_error": [("refused audit password", call_of("audit_user"), "raw")],
    "aistor.location": [("unpublished", call_of("location"), "xml")],
    "aistor.s3_error": [("no bucket", call_of("location"), "xml")],
    "aistor.policy_created": [("fresh", call_of("policy_create"), "line")],
    "aistor.user_added": [("fresh", call_of("user_add"), "line")],
    "aistor.policy_attached": [("fresh", call_of("read", "admin", "policy", "attach"), "line")],
    "aistor.policy_detached": [("repair", call_of("read", "admin", "policy", "detach"), "line")],
    "aistor.user_enabled": [("repair", call_of("read", "admin", "user", "enable"), "line")],
    "aistor.user_disabled": [("fresh", call_of("read", "admin", "user", "disable"), "line")],
    "aistor.group_removed": [("repair", call_of("read", "admin", "group", "remove"), "line")],
}


def reply_value(form: str, answer: Any) -> Any:
    """The mutable part of an answer: its JSON, its first line's JSON, its raw body's JSON or its raw XML body."""
    if form in {"raw", "xml"}:
        body = AISTOR.curl_reply(answer.raw)[1]
        return body if form == "xml" else json.loads(body)
    return json.loads(answer.output.partition("\n")[0] if form == "line" else answer.output)


def with_value(form: str, answer: Any, value: Any) -> Any:
    """The answer with ``value`` in the place of its mutable part. A raw answer is framed anew, so the mutated body is what the step judges."""
    if form in {"raw", "xml"}:
        return store.printed(AISTOR.curl_reply(answer.raw)[0], value if form == "xml" else json.dumps(value))
    if form == "line":
        return AISTOR.Result(answer.status, json.dumps(value) + "\n" + answer.output.partition("\n")[2])
    return AISTOR.Result(answer.status, json.dumps(value))


def aistor_run(state: str, target: Callable[[Any], bool], form: str, change: Callable[[Any], Any]) -> tuple[Seen, list[Any], str]:
    """One run of the step with the answer of the first call that ``target`` picks mutated. Returns what was seen, every effect (a write to AIStor, to
    OpenBao or of the marker) and the notice of the refusal (empty when the run passed)."""
    world = aistor_world(state)
    seen = Seen()

    def effects() -> list[Any]:
        return [*world.server.writes(), *world.bao.written, *world.audit_bao.written, *world.airbyte_bao.written, *(["marker"] * world.marker.writes)]

    def runner(call: Any) -> Any:
        answer = world.server(call)
        if seen.at is None and target(call):
            seen.value, seen.at = reply_value(form, answer), len(effects())
            return with_value(form, answer, change(copy.deepcopy(seen.value)))
        return answer

    try:
        world.run(runner=runner, repair=state.startswith("repair"))
    except AISTOR.BootstrapError as error:
        return seen, effects(), error.notice or ""
    return seen, effects(), ""


def replaced(value: Any) -> Callable[[Any], Any]:
    """A change that puts ``value`` in the place of the reply."""
    return lambda _: value


def namespace_replies() -> dict[str, str]:
    return {
        "kubernetes.namespaces": printed_list([namespace_item("airbyte"), namespace_item("default")]),
        "kubernetes.network_policies": printed_list([own(), deny("default")]),
        "kubernetes.network_policy": json.dumps(deny("default")),
    }


STATUS_LINES = (
    "Encryption Status: Enabled\nCurrent Rotation Stage: reencrypt_finished\nServer Encryption Hashes: All hashes match\n\n"
    "Active  Key Type  Name\n------  --------  ----\n *      AES-CBC   synthetic-key\n"
)


def status_mutations(text: str) -> Iterator[tuple[str, str]]:
    """Each change of a status output: a line added, removed or twice, a value that the status does not have and a key row that is not whole."""
    lines = text.rstrip("\n").split("\n")
    head = lines.index("") if "" in lines else len(lines)
    for added in ("Synthetic: x", "error: synthetic", "errors: synthetic", "keys: synthetic", "synthetic"):
        yield f"the added line {added}", "\n".join([*lines[:head], added, *lines[head:]])
    for index in range(head):
        yield f"without line {index}", "\n".join(lines[:index] + lines[index + 1 :])
        yield f"line {index} twice", "\n".join([*lines[: index + 1], *lines[index:]])
        name = lines[index].partition(": ")[0]
        if name != "Server Encryption Hashes":
            yield f"another value of {name}", "\n".join([*lines[:index], f"{name}: synthetic", *lines[index + 1 :]])
        else:
            yield "hashes that differ", "\n".join([*lines[:index], f"{name}: synthetic", *lines[index + 1 :]])
    if head < len(lines):
        for label, row in (
            ("without its name", " *      AES-CBC"),
            ("of another key type", " *      SYNTHETIC  synthetic-key"),
            ("with a column more", " *      AES-CBC   synthetic-key   x"),
            ("of one word", "synthetic"),
        ):
            yield f"a key row {label}", "\n".join([*lines[:-1], row])
        yield "a table with no key row", "\n".join(lines[:-1])


def k3s_run(output: str, require: str) -> tuple[bool, str]:
    """The role's module on one status output: whether it reads the cluster as unconfigured, and its refusal."""
    namespace: dict[str, Any] = {}
    source = (ROLES / "k3s" / "library" / "k3s_encryption_reading.py").read_text(encoding="utf-8")
    exec(compile(source, "k3s_encryption_reading", "exec"), namespace)  # noqa: S102
    module = mock.Mock(params={"printed": output, "rc": 0, "require": require})
    module.fail_json.side_effect = SystemExit
    namespace["AnsibleModule"] = mock.Mock(return_value=module)
    try:
        namespace["main"]()
    except SystemExit:
        return False, module.fail_json.call_args.kwargs["msg"]
    return module.exit_json.call_args.kwargs["unconfigured"], ""


class StepTest(unittest.TestCase):
    def test_every_declaration_has_a_step_case(self) -> None:
        cases = set(AIRBYTE_CASES) | set(AISTOR_CASES) | set(namespace_replies()) | {"kubernetes.applied_policies"} | set(K3S.REPLIES)
        self.assertEqual(set(registry()), cases)

    def test_each_mutated_airbyte_reply_is_refused_with_no_write_after_it(self) -> None:
        for kind, cases in AIRBYTE_CASES.items():
            spec = registry()[kind]
            for state, target in cases:
                with self.subTest(kind=kind, state=state):
                    seen, _, message = airbyte_run(state, target, lambda reply: reply)
                    self.assertEqual((True, ""), (seen.at is not None, message), "control: the reply is read and the run passes")
                    SCHEMA.accepted(spec, seen.value)
                    for label, changed in mutations(spec, seen.value, LENIENT[kind]):
                        after, writes, refusal = airbyte_run(state, target, replaced(changed))
                        with self.subTest(kind=kind, state=state, mutation=label):
                            self.assertTrue(any(words in refusal for words in AIRBYTE_REFUSALS), refusal or "the run passed")
                            self.assertEqual(after.at, len(writes), "no write follows the reply")

    def test_each_mutated_aistor_reply_is_refused_with_no_write_after_it(self) -> None:
        for kind, cases in AISTOR_CASES.items():
            spec = registry()[kind]
            for state, target, form in cases:
                with self.subTest(kind=kind, state=state):
                    seen, _, notice = aistor_run(state, target, form, lambda reply: reply)
                    self.assertEqual((True, ""), (seen.at is not None, notice), "control: the reply is read and the run passes")
                    if form == "xml":
                        changes: Iterator[tuple[str, Any]] = xml_mutations(XML_ROOTS[kind], spec, seen.value, LENIENT[kind])
                    else:
                        changes = mutations(spec, seen.value, LENIENT[kind])
                    count = 0
                    for label, changed in changes:
                        count += 1
                        after, effects, refusal = aistor_run(state, target, form, replaced(changed))
                        with self.subTest(kind=kind, state=state, mutation=label):
                            self.assertNotEqual("", refusal, "the step refuses with the account's notice")
                            self.assertEqual(after.at, len(effects), "no write follows the reply")
                    self.assertGreater(count, 5)

    def test_each_mutated_kubernetes_inventory_is_refused(self) -> None:
        replies = namespace_replies()

        def found(changed: dict[str, str]) -> list[str]:
            texts = replies | changed
            reader = policy_reader(NAMESPACES, {("default", DENY): texts["kubernetes.network_policy"]})
            inventories = (texts["kubernetes.namespaces"], texts["kubernetes.network_policies"])
            return list(NAMESPACES.problems(*inventories, "airbyte", BRIDGE, PORTS, reader, ["airbyte", "default"]))

        self.assertEqual([], found({}), "control")
        for kind, text in replies.items():
            spec = registry()[kind]
            refusal = "not confirmed by a read by name" if kind == "kubernetes.network_policy" else "not a complete list"
            for label, changed in mutations(spec, json.loads(text), LENIENT[kind]):
                with self.subTest(kind=kind, mutation=label):
                    problems = found({kind: json.dumps(changed)})
                    self.assertEqual(1, len(problems))
                    self.assertIn(refusal, problems[0])

    def test_each_mutated_apply_answer_is_refused(self) -> None:
        before = printed_list([own(), deny("default")])
        answer = json.loads(printed_list([own(), deny("default")]))
        self.assertIs(False, NAMESPACES.applied_change(before, json.dumps(answer), "airbyte", ["default"]), "control")
        spec = registry()["kubernetes.applied_policies"]
        for label, changed in mutations(spec, answer, LENIENT["kubernetes.applied_policies"]):
            with self.subTest(mutation=label):
                self.assertIsNone(NAMESPACES.applied_change(before, json.dumps(changed), "airbyte", ["default"]))

    def test_each_mutated_k3s_status_is_refused_and_never_restarts_the_cluster(self) -> None:
        unconfigured = f"Encryption Status: {K3S.UNCONFIGURED}\n"
        self.assertEqual((False, ""), k3s_run(STATUS_LINES, "encrypted"), "control: an encrypted cluster")
        self.assertEqual((True, ""), k3s_run(unconfigured, "nothing"), "control: a cluster with no configuration")
        for label, changed in status_mutations(STATUS_LINES):
            with self.subTest(mutation=label):
                restart, refusal = k3s_run(changed, "encrypted")
                self.assertEqual((False, True), (restart, refusal.startswith("k3s secret encryption at rest is not on")))
                self.assertEqual((False, ""), k3s_run(changed, "nothing"), "a reading that is not whole restarts nothing")
        for label, changed in status_mutations(unconfigured):
            with self.subTest(unconfigured=label):
                self.assertEqual((False, ""), k3s_run(changed, "nothing"))


if __name__ == "__main__":
    unittest.main()

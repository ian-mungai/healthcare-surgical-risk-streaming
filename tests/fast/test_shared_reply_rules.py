"""Round 4: one shared reader of HTTP replies and one shared reader of Kubernetes value forms for the reply readers of the setup step and the raw copy.

The lead's third-rejection class: each client and each value reader stated its own partial rule for what a whole, valid reply is, so a gap that one covered
stayed open in another. So the rule lives once (``ansible/roles/secret_files/module_utils/http_reply.py`` and ``kubernetes_values.py``) and this source
scan holds every HTTP client of these modules to it: each connection reads its replies as the shared ``WholeReply``, and each function that takes a reply
from ``getresponse`` hands it to the shared ``framing`` before any read of its body and to the shared ``body_whole`` after it; no module defines a reply
class, a header-line rule or a chunk rule of its own. The value forms are checked through the modules' own parsers.
"""

from __future__ import annotations

import ast
import base64
import http.client
import ipaddress
import json
import re
import socket
import threading
import unittest
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.deadline import Deadline
from scripts.ingestion import airbyte_api
from tests.fast import airbyte_stand_in as airbyte
from tests.fast import test_openbao_client as bao
from tests.fast.ansible_paths import shared_module

ROOT = Path(__file__).resolve().parents[2]
CLIENTS = {
    "openbao_client": ROOT / "ansible" / "roles" / "secret_files" / "module_utils" / "openbao_client.py",
    "airbyte_connection": ROOT / "ansible" / "roles" / "airbyte" / "library" / "airbyte_connection.py",
}
OWN_RULES = {"header_block_whole", "chunks_whole", "HEADER_LINE", "CHUNK_SIZE_LINE", "FIELD_NAME", "HeaderLines", "HeaderEnd", "WholeReply", "EndedReply"}


def breaches(source: str) -> list[str]:
    """Each place where a module reads HTTP replies other than through the shared reader."""
    tree = ast.parse(source)
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef):
            bases = {ast.unparse(base) for base in node.bases}
            if node.name in OWN_RULES or bases & {"http.client.HTTPResponse", "HTTPResponse"}:
                found.append(f"class {node.name}: a reply class of its own")
        elif isinstance(node, ast.FunctionDef | ast.Assign):
            names = [node.name] if isinstance(node, ast.FunctionDef) else [t.id for t in node.targets if isinstance(t, ast.Name)]
            found += [f"{name}: a reply rule of its own" for name in names if name in OWN_RULES]
    for function in [node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)]:
        replies = reply_names(function)
        if replies is None:
            continue
        assigned = [
            ast.unparse(item.value)
            for item in ast.walk(function)
            if isinstance(item, ast.Assign) and any(isinstance(t, ast.Attribute) and t.attr == "response_class" for t in item.targets)
        ]
        # The module_utils import the class by name; the raw copy's client holds the shared module, loaded by its path, as HTTP_REPLY.
        # ``within`` is the class itself with the whole reply's time budget.
        if len(assigned) != 1 or re.fullmatch(r"(?:HTTP_REPLY\.)?WholeReply(?:\.within\(\w+\))?", assigned[0]) is None:
            found.append(f"{function.name}: the connection does not read its replies as the shared WholeReply")
        found += [f"{function.name}: {problem}" for problem in reply_order(function, replies)]
    return found


# Round 5 (U1): the reply of getresponse is followed by data flow, not by the names a function calls somewhere: whatever name holds the method or the
# reply, the reply is handed to the shared framing before any read of its body and to the shared body_whole after it (or to whole_body, which does both),
# it has no second name, and nothing else reads it.
SHARED_STEPS = {"framing", "whole_body", "body_whole", "read_body"}
REPLY_ATTRIBUTE_CALLS = {"close"}


def own_nodes(function: ast.FunctionDef) -> list[ast.AST]:
    """The nodes of ``function``'s own scope: a nested function, lambda or class is its own scope (scanned on its own), so its names are not the reply."""
    found: list[ast.AST] = []
    pending: list[ast.AST] = list(ast.iter_child_nodes(function))
    while pending:
        node = pending.pop()
        found.append(node)
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda | ast.ClassDef):
            pending.extend(ast.iter_child_nodes(node))
    return found


def reply_names(function: ast.FunctionDef) -> set[str] | None:
    """The names that hold a reply of ``getresponse`` in ``function`` (also through a name that holds the method), or None when it takes no reply."""
    methods = {
        target.id
        for item in own_nodes(function)
        if isinstance(item, ast.Assign) and isinstance(item.value, ast.Attribute) and item.value.attr == "getresponse"
        for target in item.targets
        if isinstance(target, ast.Name)
    }
    takes = [
        item
        for item in own_nodes(function)
        if isinstance(item, ast.Call)
        and ((isinstance(item.func, ast.Attribute) and item.func.attr == "getresponse") or (isinstance(item.func, ast.Name) and item.func.id in methods))
    ]
    if not takes:
        return None
    names: set[str] = set()
    for item in own_nodes(function):
        if isinstance(item, ast.Assign) and item.value in takes:
            names.update(target.id for target in item.targets if isinstance(target, ast.Name))
    held = sum(1 for item in own_nodes(function) if isinstance(item, ast.Assign) and item.value in takes and all(isinstance(t, ast.Name) for t in item.targets))
    return names if held == len(takes) else names | {"<reply not held under one name>"}


def call_name(call: ast.Call) -> str:
    return call.func.attr if isinstance(call.func, ast.Attribute) else call.func.id if isinstance(call.func, ast.Name) else ""


def reply_order(function: ast.FunctionDef, replies: set[str]) -> list[str]:
    problems = [f"a reply of getresponse that is {name.strip('<>')}" for name in replies if name.startswith("<")]
    events: list[tuple[int, int, str]] = []
    for item in own_nodes(function):
        if isinstance(item, ast.Assign | ast.AnnAssign | ast.NamedExpr) and isinstance(item.value, ast.Name) and item.value.id in replies:
            problems.append("a second name for the reply")
        if not isinstance(item, ast.Call):
            continue
        held = isinstance(item.func, ast.Attribute) and isinstance(item.func.value, ast.Name) and item.func.value.id in replies
        if held and isinstance(item.func, ast.Attribute) and item.func.attr not in REPLY_ATTRIBUTE_CALLS:
            problems.append(f"the reply read by its own {item.func.attr}()")
        if any(isinstance(argument, ast.Name) and argument.id in replies for argument in [*item.args, *(k.value for k in item.keywords)]):
            name = call_name(item)
            if name in SHARED_STEPS:
                # Python evaluates a call's arguments before the call, so a call that ends earlier ran earlier: order by where each call ends.
                events.append((item.end_lineno or item.lineno, item.end_col_offset or item.col_offset, name))
            else:
                problems.append(f"the reply handed to {name or 'a call'} instead of the shared reader")
    steps = [name for _, _, name in sorted(events)]
    if "whole_body" in steps:
        if steps != ["whole_body"] * steps.count("whole_body"):
            problems.append("a reply read beside whole_body")
    elif not steps or steps[0] != "framing" or "body_whole" not in steps or "read_body" in steps[steps.index("body_whole") :]:
        problems.append("a reply that is not handed to the shared framing before its body is read and to body_whole after it")
    return problems


def imports_shared_reader(source: str) -> bool:
    return (
        any(isinstance(node, ast.ImportFrom) and node.module is not None and node.module.endswith("http_reply") for node in ast.walk(ast.parse(source)))
        or 'shared_module("http_reply")' in source
    )


# The raw copy's client reads its replies through the shared wire reader of ``scripts/`` (``scripts.stack.wire``) over the shared exact framing
# (``scripts.exact_framing``), the same rules that ``http_reply`` puts over the module's copy of that framing.
WIRE_CLIENT = ROOT / "scripts" / "ingestion" / "airbyte_api.py"
# A client of the shared framing in its longer form, which reads the body between the two checks: the plants of U1 change it.
FRAMED_CLIENT = """
from http_reply import WholeReply, framing, body_whole
class Client:
    def send(self, connection, started, budget):
            connection.response_class = WholeReply.within(budget)
            response = connection.getresponse()
            length = framing(response)
            body = self.read_body(response, started + budget)
            body_whole(response, length, body)
            return response.status, body
"""


def wire_breaches(source: str) -> list[str]:
    """What of the raw copy's client does not go through the shared wire reader: a reply taken or read by its own call, a connection that does not read as the
    client's class over ``WholeResponse``, no one call of ``wire.exchange`` or no check of the exact framing."""
    tree = ast.parse(source)
    problems = [
        f"a reply taken or read by its own {node.func.attr}()"
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in {"getresponse", "read", "read1", "readinto", "readline"}
    ]
    imported = {(node.module, alias.name) for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) for alias in node.names}
    problems += [
        f"no import of {name}"
        for module, name in (("scripts.stack", "wire"), ("scripts.exact_framing", "WholeResponse"), ("scripts.exact_framing", "require_exact_framing"))
        if (module, name) not in imported
    ]
    classes = {node.name: [ast.unparse(base) for base in node.bases] for node in ast.walk(tree) if isinstance(node, ast.ClassDef)}
    if classes.get("CheckedResponse") != ["WholeResponse"] or any("HTTPResponse" in base for bases in classes.values() for base in bases):
        problems.append("a reply class that is not over the shared WholeResponse")
    if sum(call_name(node) == "require_exact_framing" for node in ast.walk(tree) if isinstance(node, ast.Call)) != 1:
        problems.append("no one check of the exact framing")
    exchanges = [node for node in ast.walk(tree) if isinstance(node, ast.Call) and ast.unparse(node.func) == "wire.exchange"]
    given = [
        ast.unparse(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign) and any(isinstance(target, ast.Attribute) and target.attr == "response_class" for target in node.targets)
    ]
    if len(exchanges) != 1 or len(given) != 1 or not given[0].startswith("CheckedResponse.kept_in("):
        problems.append("a connection that is not read by wire.exchange as a CheckedResponse")
    return problems


class SharedReaderScanTest(unittest.TestCase):
    def test_each_http_client_reads_its_replies_only_through_the_shared_reader(self) -> None:
        for name, path in CLIENTS.items():
            with self.subTest(name):
                source = path.read_text(encoding="utf-8")
                self.assertEqual([], breaches(source))
                self.assertTrue(imports_shared_reader(source), "the module takes the shared reader")

    def test_the_raw_copys_client_reads_its_replies_only_through_the_shared_wire_reader(self) -> None:
        source = WIRE_CLIENT.read_text(encoding="utf-8")
        self.assertEqual([], wire_breaches(source))
        call = "wire.exchange(connection, method, target, payload, headers, BODY_LIMIT_BYTES, deadline, keep)"
        for label, old, new in (
            ("the reply taken by its own call", call, "(200, connection.getresponse().read().decode())"),
            ("a connection that reads as http.client's own reply", "CheckedResponse.kept_in(checked, budget)", "http.client.HTTPResponse"),
            ("a reply class over http.client's own", "class CheckedResponse(WholeResponse):", "class CheckedResponse(http.client.HTTPResponse):"),
            ("no check of the exact framing", "            require_exact_framing(self.status, self.headers)\n", ""),
        ):
            with self.subTest(label):
                self.assertEqual(1, source.count(old))
                self.assertNotEqual([], wire_breaches(source.replace(old, new)))

    def test_control_the_scan_finds_a_reply_class_a_rule_and_a_reply_read_of_its_own(self) -> None:
        source = """
import http.client
HEADER_LINE = 1
class Ended(http.client.HTTPResponse):
    pass
def chunks_whole(reads):
    return True
def call(connection):
    connection.response_class = Ended
    reply = connection.getresponse()
    return reply.read()
"""
        found = breaches(source)
        for wanted in (
            "class Ended: a reply class of its own",
            "HEADER_LINE: a reply rule of its own",
            "chunks_whole: a reply rule of its own",
            "call: the connection does not read its replies as the shared WholeReply",
            "call: a reply that is not handed to the shared framing before its body is read and to body_whole after it",
            "call: the reply read by its own read()",
        ):
            self.assertIn(wanted, found)

    def changed(self, name: str, *swaps: tuple[str, str]) -> str:
        """A client's source (or ``FRAMED_CLIENT``) with each (old, new) text swapped once: a planted form of a reply read that the scan must find."""
        source = FRAMED_CLIENT if name == "framed" else CLIENTS[name].read_text(encoding="utf-8")
        for old, new in swaps:
            self.assertEqual(1, source.count(old), old)
            source = source.replace(old, new)
        self.assertTrue(imports_shared_reader(source))
        return source

    def test_u1_a_body_read_before_the_shared_framing_is_found(self) -> None:
        """Round 5 (U1), the reviewer's first form: the body is read and only then framed."""
        framed = "            length = framing(response)\n"
        read = "            body = self.read_body(response, started + budget)\n"
        self.assertEqual([], breaches(FRAMED_CLIENT), "control")
        self.assertNotEqual([], breaches(self.changed("framed", (framed + read, read + framed))))

    def test_u1_a_reply_taken_through_a_name_that_holds_the_method_without_the_shared_checks_is_found(self) -> None:
        """Round 5 (U1), the reviewer's second form: ``getresponse`` called through a local name, with both shared checks removed."""
        source = self.changed(
            "framed",
            ("response = connection.getresponse()", "receive = connection.getresponse\n            response = receive()"),
            ("            length = framing(response)\n", "            length = None\n"),
            ("            body_whole(response, length, body)\n", ""),
        )
        self.assertNotEqual([], breaches(source))

    def test_u1_an_alias_of_the_reply_that_reads_it_another_way_is_found(self) -> None:
        """Round 5 (U1): a second name for the reply, read after the shared checks or beside whole_body."""
        whole = "            body_whole(response, length, body)\n"
        self.assertNotEqual([], breaches(self.changed("framed", (whole, whole + "            other = response\n            other.read()\n"))))
        taken = "            raw = whole_body(response)\n"
        self.assertNotEqual([], breaches(self.changed("openbao_client", (taken, "            other = response\n            other.read()\n" + taken))))
        held = "status, text = reply.status, whole_body(reply).decode()"
        self.assertNotEqual(
            [], breaches(self.changed("airbyte_connection", (held, "alias = reply\n            status, text = alias.status, alias.read().decode()")))
        )

    def test_round5_low_a_read_inside_the_call_of_body_whole_after_framing_is_no_breach(self) -> None:
        """Round 5 Low: Python reads the body (the argument) before it calls body_whole, so this order is the shared order."""
        source = """
from http_reply import WholeReply, framing, body_whole
def call(connection, reader):
    connection.response_class = WholeReply
    reply = connection.getresponse()
    length = framing(reply)
    return body_whole(reply, length, reader.read_body(reply))
"""
        self.assertEqual([], breaches(source))

    def test_round5_low_a_nested_function_with_its_own_parameter_named_like_the_reply_is_no_breach(self) -> None:
        """Round 5 Low: a nested function's own parameter is another name in another scope, not the reply."""
        source = """
from http_reply import WholeReply, whole_body
def call(connection):
    connection.response_class = WholeReply
    reply = connection.getresponse()
    def show(reply):
        return str(reply)
    return show(1), whole_body(reply)
"""
        self.assertEqual([], breaches(source))


class SharedValueFormTest(unittest.TestCase):
    """Round 4: the connection step's read of the auth secret takes each value only as the exact base64 text that the API prints for its bytes."""

    def test_the_auth_secret_with_a_value_that_is_not_canonical_base64_is_refused(self) -> None:
        module: Any = airbyte.MODULE_UNDER_TEST
        canonical = {module.ID_FIELD: base64.b64encode(b"a").decode(), module.KEY_FIELD: base64.b64encode(b"ab").decode()}
        self.assertEqual(("a", "ab"), module.parse_client_secret(json.dumps(airbyte.auth_secret(canonical)), "airbyte"), "control")
        for label, data in (
            ("YR== for the client id", canonical | {module.ID_FIELD: "YR=="}),
            ("YWJ= for the client secret", canonical | {module.KEY_FIELD: "YWJ="}),
            ("a value that Airbyte added, not canonical", canonical | {"instance-admin-password": "YR=="}),
        ):
            with self.subTest(label), self.assertRaises(module.ApiError):
                module.parse_client_secret(json.dumps(airbyte.auth_secret(data)), "airbyte")


LOCAL = "http://127.0.0.1:8000"
PRIVATE = "http://10.42.0.1:8001"
CLOSE = b"HTTP/1.1 200 OK\r\nConnection: close\r\n"


@contextmanager
def wire(raw: bytes, *, finish: bool = True) -> Iterator[tuple[socket.socket, list[http.client.HTTPResponse]]]:
    """A real socket pair that carries ``raw`` as the reply, the peer's side shut after it unless ``finish`` is False; every reply that a client takes
    from it is kept, so a case can see whether the client closed it."""
    client, peer = socket.socketpair()
    replies: list[http.client.HTTPResponse] = []
    receive = http.client.HTTPConnection.getresponse

    def connect(transport: http.client.HTTPConnection) -> None:
        transport.sock = client

    def getresponse(transport: http.client.HTTPConnection) -> http.client.HTTPResponse:
        reply = receive(transport)
        replies.append(reply)
        return reply

    with client, peer:
        peer.sendall(raw)
        if finish:
            peer.shutdown(socket.SHUT_WR)
        try:
            with mock.patch.object(http.client.HTTPConnection, "connect", connect), mock.patch.object(http.client.HTTPConnection, "getresponse", getresponse):
                yield client, replies
        finally:
            for reply in replies:
                reply.close()


class WireTest(unittest.TestCase):
    """Round 5: the clients over a real socket pair. A refused reply is closed with its socket (U3), a whole reply framed by its length under
    ``Connection: close`` is read with no read after its last byte (U5), and a chunked reply that stops at the deadline still closes its socket."""

    def test_u3_openbao_closes_the_reply_and_the_socket_of_a_204_that_it_refused_before_any_body_read(self) -> None:
        for raw in (b"HTTP/1.1 204 No Content\r\nConnection: close\r\n", b"HTTP/1.1 204 No Content\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{}"):
            with self.subTest(raw=raw), wire(raw) as (client, replies):
                with self.assertRaises(bao.client_module.OpenBaoError):
                    bao.client_module.OpenBaoClient(LOCAL).write(bao.ISSUED, "secret/data/synthetic", {"synthetic-key": "synthetic-value"})
                self.assertEqual((True, -1), (replies[0].isclosed(), client.fileno()))

    def test_u3_the_connection_step_closes_the_reply_and_the_socket_of_a_reply_that_it_refused(self) -> None:
        module: Any = airbyte.MODULE_UNDER_TEST
        for raw in (CLOSE + b"\r\n{}", CLOSE + b"Content-Length: 3\r\n\r\n{}"):
            with self.subTest(raw=raw), wire(raw) as (client, replies):
                with self.assertRaises(module.ApiError):
                    module.HttpApi(LOCAL, None, timeout_seconds=1.0).exchange("GET", "/workspaces", None)
                self.assertEqual((True, -1), (replies[0].isclosed(), client.fileno()))

    def test_u3_control_whole_replies_are_taken_and_closed(self) -> None:
        module: Any = airbyte.MODULE_UNDER_TEST
        with wire(CLOSE + b"Content-Length: 2\r\n\r\n{}") as (client, _):
            self.assertEqual((200, "{}"), module.HttpApi(LOCAL, None, timeout_seconds=1.0).exchange("GET", "/workspaces", None))
        with wire(CLOSE + b"Content-Length: 2\r\n\r\n{}") as (client, _):
            self.assertEqual((200, b"{}"), bao.client_module.OpenBaoClient(LOCAL).call("synthetic read", "GET", "secret/data/synthetic"))
            self.assertEqual(-1, client.fileno())

    def test_u5_the_raw_copys_client_reads_a_whole_reply_framed_by_its_length_under_connection_close(self) -> None:
        api = airbyte_api.HttpAirbyteApi(PRIVATE, "synthetic-client", "synthetic-value")
        for label, raw in (
            ("a length", CLOSE + b"Content-Length: 2\r\n\r\n{}"),
            ("a length of 0", CLOSE + b"Content-Length: 0\r\n\r\n"),
            ("chunks", CLOSE + b"Transfer-Encoding: chunked\r\n\r\n1\r\n{\r\n1\r\n}\r\n0\r\n\r\n"),
            ("a length with the connection kept", b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}"),
        ):
            with self.subTest(label), wire(raw) as (client, _):
                status, body = api.send("GET", "/api/public/v1/workspaces", None, {}, 1.0)
                self.assertEqual((200, b"{}" if "0" not in label else b""), (status, body))
                self.assertEqual(-1, client.fileno())

    def test_u5_a_chunked_reply_that_stops_in_a_chunk_size_still_ends_at_the_deadline_and_closes_its_socket(self) -> None:
        api = airbyte_api.HttpAirbyteApi(PRIVATE, "synthetic-client", "synthetic-value")
        api.token = bao.ISSUED
        before = set(threading.enumerate())
        with wire(CLOSE + b"Transfer-Encoding: chunked\r\n\r\n1;", finish=False) as (client, replies):
            with self.assertRaisesRegex(airbyte_api.AirbyteError, "answered after its deadline"):
                api.exchange("GET", "/workspaces", None, Deadline(0.2))
            self.assertEqual((True, -1), (replies[0].isclosed(), client.fileno()))
        for timer in set(threading.enumerate()) - before:
            if isinstance(timer, threading.Timer):
                timer.join(timeout=1.0)
                self.assertFalse(timer.is_alive())


class SharedRangeTest(unittest.TestCase):
    """Round 5 (U2): ranges that are equal once their zones are left out are the same range, so neither is a strict subnet of the other."""

    def test_ranges_equal_without_their_zones_are_no_strict_subnet(self) -> None:
        values: Any = shared_module("kubernetes_values")
        parent = ipaddress.ip_network("fe80::%en0/64")
        self.assertTrue(values.strict_subnet(ipaddress.ip_network("fe80::%en1/96"), parent), "control: a part of it")
        self.assertTrue(values.strict_subnet(ipaddress.ip_network("10.0.0.0/25"), ipaddress.ip_network("10.0.0.0/24")), "control: an IPv4 part")
        for equal in ("fe80::%en1/64", "fe80::/64", "fe80::%en0/64"):
            with self.subTest(equal):
                self.assertFalse(values.strict_subnet(ipaddress.ip_network(equal), parent))
        self.assertFalse(values.strict_subnet(ipaddress.ip_network("10.0.0.0/24"), ipaddress.ip_network("10.0.0.0/24")))


if __name__ == "__main__":
    unittest.main()

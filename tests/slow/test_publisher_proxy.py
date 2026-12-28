"""The publisher proxy: a keyless, read-only path from Airbyte's source to the publisher's public bucket.

The pinned S3 source signs every request with the default signer and has no unsigned mode, so on a host with no AWS key it cannot read PhysioNet's
public mirror. The source is therefore given a fixed public key that means nothing, and its requests go to this proxy, which takes each one without its
signature and asks the publisher's bucket with none. These cases run the real script against a local stand-in for the bucket, over real sockets: what the
proxy forwards, what it refuses before it asks anyone, and that it neither holds a key nor passes the client's signature on.
"""

from __future__ import annotations

import http.client
import http.server
import importlib.util
import socket
import threading
import unittest
from types import ModuleType
from typing import Any
from urllib.parse import parse_qsl, urlsplit

from scripts.project_config import ROOT

SCRIPT = ROOT / "ansible" / "roles" / "airbyte" / "files" / "publisher_proxy.py"
BUCKET = "physionet-open"
RELEASE = "vitaldb/1.0.0/"
OBJECT_KEY = f"{RELEASE}vital_files/0001.vital"
BODY = bytes(range(256)) * 64
SIGNED = {
    "Authorization": "AWS4-HMAC-SHA256 Credential=anonymous/20261202/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=0",
    "X-Amz-Date": "20261202T000000Z",
    "X-Amz-Content-SHA256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    "X-Amz-Security-Token": "a token that must not pass",
}


def load_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("publisher_proxy", SCRIPT)
    if spec is None or spec.loader is None:
        raise ImportError("the proxy script cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def upstream_prefix(path: str) -> str:
    """The prefix of a listing as the bucket was asked for it, or an empty text when it has none."""
    return dict(parse_qsl(urlsplit(path).query, keep_blank_values=True)).get("prefix", "")


def stop_server(server: Any, thread: threading.Thread) -> None:
    server.shutdown()
    server.server_close()
    thread.join(timeout=10)


class Bucket:
    """A stand-in for the publisher's bucket on a local port. It records every request it gets and answers an object, a listing and a missing key."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, str, dict[str, str]]] = []
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *arguments: Any) -> None:
                return

            def answer(self, send_body: bool) -> None:
                outer.requests.append((self.command, self.path, {name.lower(): value for name, value in self.headers.items()}))
                path = self.path.split("?", 1)[0]
                if path == "/" + OBJECT_KEY:
                    body, status = BODY, 200
                    wanted = self.headers.get("Range")
                    if wanted and wanted.startswith("bytes="):
                        start, _, end = wanted[6:].partition("-")
                        body, status = BODY[int(start) : int(end) + 1], 206
                    self.send_response(status)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("ETag", '"abc"')
                    if status == 206:
                        self.send_header("Content-Range", f"bytes {start}-{end}/{len(BODY)}")
                elif path == "/":
                    body = b"<ListBucketResult><KeyCount>1</KeyCount></ListBucketResult>"
                    self.send_response(200)
                    self.send_header("Content-Type", "application/xml")
                elif path == f"/{RELEASE}big.vital":
                    body = b"x" * (5 * 1024 * 1024)
                    self.send_response(200)
                else:
                    body = b"<Error><Code>NoSuchKey</Code></Error>"
                    self.send_response(404)
                    self.send_header("Content-Type", "application/xml")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("x-amz-request-id", "ABC")
                self.end_headers()
                if send_body:
                    self.wfile.write(body)

            def do_GET(self) -> None:
                self.answer(True)

            def do_HEAD(self) -> None:
                self.answer(False)

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=10)


class ProxyCase(unittest.TestCase):
    def setUp(self) -> None:
        self.module = load_module()
        self.bucket = Bucket()
        self.addCleanup(self.bucket.close)
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        self.server = self.module.make_server(listener, self.module.Upstream("127.0.0.1", self.bucket.port, secure=False, timeout=5.0))
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.port = listener.getsockname()[1]
        self.addCleanup(self.stop)

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=10)

    def ask(self, method: str, target: str, headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], bytes]:
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            connection.request(method, target, headers={**SIGNED, **(headers or {})})
            reply = connection.getresponse()
            return reply.status, {name.lower(): value for name, value in reply.getheaders()}, reply.read()
        finally:
            connection.close()


class ForwardTest(ProxyCase):
    def test_an_object_of_the_release_is_forwarded_whole_with_its_headers_and_the_upstream_is_asked_by_the_buckets_own_host_name(self) -> None:
        status, headers, body = self.ask("GET", f"/{BUCKET}/{OBJECT_KEY}")
        self.assertEqual((200, BODY), (status, body))
        self.assertEqual(('"abc"', "application/octet-stream", str(len(BODY))), (headers["etag"], headers["content-type"], headers["content-length"]))
        ((method, path, seen),) = self.bucket.requests
        self.assertEqual(("GET", f"/{OBJECT_KEY}"), (method, path))
        self.assertEqual(f"127.0.0.1:{self.bucket.port}", seen["host"], "a stand-in has no bucket name in its host, and the real upstream gets its own")

    def test_nothing_of_the_clients_signature_or_token_reaches_the_bucket_and_none_of_it_is_sent_back(self) -> None:
        self.ask("GET", f"/{BUCKET}/{OBJECT_KEY}", {"Amz-Sdk-Invocation-Id": "x", "Cookie": "secret=1"})
        ((_, _, seen),) = self.bucket.requests
        for name in ("authorization", "x-amz-date", "x-amz-content-sha256", "x-amz-security-token", "cookie", "amz-sdk-invocation-id"):
            self.assertNotIn(name, seen)

    def test_a_head_gives_the_headers_and_no_body(self) -> None:
        status, headers, body = self.ask("HEAD", f"/{BUCKET}/{OBJECT_KEY}")
        self.assertEqual((200, b"", str(len(BODY))), (status, body, headers["content-length"]))
        self.assertEqual("HEAD", self.bucket.requests[0][0])

    def test_a_range_and_its_answer_are_forwarded(self) -> None:
        status, headers, body = self.ask("GET", f"/{BUCKET}/{OBJECT_KEY}", {"Range": "bytes=10-19"})
        self.assertEqual((206, BODY[10:20]), (status, body))
        self.assertEqual(f"bytes 10-19/{len(BODY)}", headers["content-range"])
        self.assertEqual("bytes=10-19", self.bucket.requests[0][2]["range"])

    def test_a_listing_under_the_release_prefix_is_forwarded_and_so_is_the_one_object_check_of_the_connector(self) -> None:
        for target in (
            f"/{BUCKET}?list-type=2&prefix={RELEASE}vital_files%2F0001.vital&encoding-type=url",
            f"/{BUCKET}/?list-type=2&prefix={RELEASE}&delimiter=%2F&max-keys=1000&continuation-token=abc%2Bdef%3D",
            f"/{BUCKET}?list-type=2&max-keys=1",
        ):
            with self.subTest(target=target):
                self.bucket.requests.clear()
                status, _, body = self.ask("GET", target)
                self.assertEqual((200, True), (status, b"ListBucketResult" in body))
                ((_, path, _),) = self.bucket.requests
                self.assertTrue(path.startswith("/?"), path)
                self.assertTrue(upstream_prefix(path).startswith(RELEASE), "every listing that reaches the bucket is scoped to the release")

    def test_the_one_object_check_and_any_page_of_it_reach_the_bucket_only_under_the_release_prefix(self) -> None:
        for target in (
            f"/{BUCKET}?list-type=2&max-keys=1",
            f"/{BUCKET}?list-type=2&max-keys=1&continuation-token=abc%2Bdef%3D",
            f"/{BUCKET}?list-type=2&max-keys=1&start-after=other%2Fsecret.txt",
            f"/{BUCKET}?list-type=2&max-keys=1&delimiter=%2F&start-after=a",
        ):
            with self.subTest(target=target):
                self.bucket.requests.clear()
                status, _, _ = self.ask("GET", target)
                for _, path, _ in self.bucket.requests:
                    self.assertEqual(RELEASE, upstream_prefix(path), "a page of the whole bucket is never asked for")
                self.assertIn(status, (200, 403))

    def test_an_error_of_the_bucket_is_forwarded_as_it_is_because_the_client_reads_it(self) -> None:
        status, _, body = self.ask("GET", f"/{BUCKET}/{RELEASE}missing.vital")
        self.assertEqual((404, True), (status, b"NoSuchKey" in body))

    def test_a_large_body_is_streamed_whole(self) -> None:
        status, headers, body = self.ask("GET", f"/{BUCKET}/{RELEASE}big.vital")
        self.assertNotIn("x-publisher-proxy", headers, "only a refusal of the proxy itself carries its header")
        self.assertEqual((200, 5 * 1024 * 1024, int(headers["content-length"])), (status, len(body), len(body)))


class RefusalTest(ProxyCase):
    def refused(self, method: str, target: str, expected: int) -> None:
        status, headers, _ = self.ask(method, target)
        self.assertEqual((expected, "refused"), (status, headers.get("x-publisher-proxy")), f"{method} {target}")
        self.assertEqual([], self.bucket.requests, "nothing reached the bucket")

    def test_a_method_other_than_get_and_head_is_refused_before_the_bucket_is_asked(self) -> None:
        for method in ("PUT", "POST", "DELETE", "PATCH", "OPTIONS"):
            with self.subTest(method=method):
                self.refused(method, f"/{BUCKET}/{OBJECT_KEY}", 405)

    def test_another_bucket_or_another_key_or_a_path_that_climbs_is_refused(self) -> None:
        for target in (
            f"/other-bucket/{OBJECT_KEY}",
            f"/{BUCKET}/vitaldb/1.0.1/vital_files/0001.vital",
            f"/{BUCKET}/other/{OBJECT_KEY}",
            f"/{BUCKET}/{RELEASE}../../secret",
            f"/{BUCKET}/{RELEASE}%2e%2e/secret",
            f"/{BUCKET}/{RELEASE}a//b",
            f"/{BUCKET}/{RELEASE}a%00b",
            f"/{BUCKET}/{RELEASE}a%20b",
            f"/{BUCKET}x/{OBJECT_KEY}",
            f"//{BUCKET}/{OBJECT_KEY}",
            "/",
            "",
            f"http://example.invalid/{BUCKET}/{OBJECT_KEY}",
        ):
            with self.subTest(target=target):
                status, _, _ = self.ask("GET", target) if target else (0, {}, b"")
                if target:
                    self.assertEqual(403, status)
                self.assertEqual([], self.bucket.requests)

    def test_a_listing_of_another_prefix_or_of_the_whole_bucket_or_with_a_query_that_is_not_listed_is_refused(self) -> None:
        for target in (
            f"/{BUCKET}?list-type=2&prefix=other%2F",
            f"/{BUCKET}?list-type=2&prefix=vitaldb%2F",
            f"/{BUCKET}?list-type=2&prefix={RELEASE}..%2F",
            f"/{BUCKET}?list-type=2",
            f"/{BUCKET}?list-type=2&max-keys=2",
            f"/{BUCKET}?list-type=2&max-keys=abc",
            f"/{BUCKET}?list-type=2&prefix={RELEASE}&acl=",
            f"/{BUCKET}?uploads",
            f"/{BUCKET}?versions&prefix={RELEASE}",
            f"/{BUCKET}/{OBJECT_KEY}?acl",
            f"/{BUCKET}/{OBJECT_KEY}?versionId=1",
            f"/{BUCKET}?list-type=2&prefix={RELEASE}&prefix=other%2F",
        ):
            with self.subTest(target=target):
                status, _, _ = self.ask("GET", target)
                self.assertEqual(403, status)
                self.assertEqual([], self.bucket.requests)

    def test_a_max_keys_of_digits_that_are_not_ascii_gets_the_fixed_refusal_and_raises_nothing(self) -> None:
        proxy = load_module()
        for value in ("%C2%B2", "%D9%A1", "%EF%BC%91", "1%C2%B2", "%E2%91%A0"):
            for prefix in ("", f"&prefix={RELEASE}"):
                target = f"/{BUCKET}?list-type=2&max-keys={value}{prefix}"
                with self.subTest(target=target):
                    self.assertEqual((403, ""), proxy.decide("GET", target))
                    self.refused("GET", target, 403)

    def test_a_request_line_that_is_too_long_or_has_a_fragment_is_refused(self) -> None:
        self.refused("GET", f"/{BUCKET}/{RELEASE}{'a' * 5000}", 403)
        self.refused("GET", f"/{BUCKET}/{OBJECT_KEY}#fragment", 403)


class FailureTest(unittest.TestCase):
    def test_a_bucket_that_does_not_answer_gives_a_502_inside_the_timeout_and_the_proxy_goes_on(self) -> None:
        module = load_module()
        silent = socket.socket()
        silent.bind(("127.0.0.1", 0))
        silent.listen(1)
        self.addCleanup(silent.close)
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        server = module.make_server(listener, module.Upstream("127.0.0.1", silent.getsockname()[1], secure=False, timeout=0.5))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(stop_server, server, thread)
        port = listener.getsockname()[1]
        for _ in range(2):
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            connection.request("GET", f"/{BUCKET}/{OBJECT_KEY}")
            reply = connection.getresponse()
            self.assertEqual(502, reply.status)
            self.assertNotIn(b"127.0.0.1", reply.read(), "the answer names no address")
            connection.close()

    def test_a_client_that_leaves_in_the_middle_of_a_body_does_not_stop_the_proxy(self) -> None:
        module = load_module()
        bucket = Bucket()
        self.addCleanup(bucket.close)
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        server = module.make_server(listener, module.Upstream("127.0.0.1", bucket.port, secure=False, timeout=5.0))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(stop_server, server, thread)
        port = listener.getsockname()[1]
        quitter = socket.create_connection(("127.0.0.1", port), timeout=10)
        quitter.sendall(f"GET /{BUCKET}/{OBJECT_KEY} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        quitter.recv(10)
        quitter.close()
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        connection.request("GET", f"/{BUCKET}/{OBJECT_KEY}")
        self.assertEqual(200, connection.getresponse().status)
        connection.close()


class ActivationTest(unittest.TestCase):
    def test_the_listening_socket_is_the_one_that_systemd_passes_and_only_when_it_is_for_this_process(self) -> None:
        module = load_module()
        import os

        self.assertEqual(3, module.listen_fd({"LISTEN_FDS": "1", "LISTEN_PID": str(os.getpid())}))
        for environment in (
            {},
            {"LISTEN_FDS": "0", "LISTEN_PID": str(os.getpid())},
            {"LISTEN_FDS": "2", "LISTEN_PID": str(os.getpid())},
            {"LISTEN_FDS": "1", "LISTEN_PID": str(os.getpid() + 1)},
            {"LISTEN_FDS": "1"},
            {"LISTEN_FDS": "x", "LISTEN_PID": str(os.getpid())},
        ):
            with self.subTest(environment=environment), self.assertRaises(module.ActivationError):
                module.listen_fd(environment)


class StaticTest(unittest.TestCase):
    def test_the_script_holds_no_key_no_signing_and_only_the_standard_library(self) -> None:
        text = SCRIPT.read_text().lower()
        for forbidden in (
            "boto",
            "aws4",
            "aws_access_key",
            "secret_access_key",
            "hmac",
            "hashlib",
            "authorization",
            "x-amz",
            "subprocess",
            "os.system",
            "eval(",
            "exec(",
        ):
            self.assertNotIn(forbidden, text, forbidden)

    def test_the_bucket_the_prefix_and_the_upstream_are_fixed_and_the_forwarded_headers_are_a_closed_list(self) -> None:
        module = load_module()
        self.assertEqual("physionet-open", module.BUCKET)
        self.assertEqual("vitaldb/1.0.0/", module.RELEASE_PREFIX)
        self.assertEqual("physionet-open.s3.amazonaws.com", module.UPSTREAM_HOST)
        self.assertEqual({"range", "if-match", "if-none-match", "if-modified-since", "if-unmodified-since"}, set(module.FORWARDED_REQUEST_HEADERS))
        for name in module.FORWARDED_REQUEST_HEADERS:
            self.assertFalse(name.startswith("x-amz") or name == "authorization")

    def test_the_bucket_and_prefix_are_the_pinned_releases(self) -> None:
        import json

        pin = json.loads((ROOT / "tests" / "fixtures" / "vitaldb" / "release.json").read_text())
        module = load_module()
        self.assertEqual(pin["source"]["bucket"], module.BUCKET)
        self.assertEqual(pin["source"]["release_path"], module.RELEASE_PREFIX)


if __name__ == "__main__":
    unittest.main()

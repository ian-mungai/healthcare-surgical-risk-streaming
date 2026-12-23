"""The record job's read of the track list over HTTPS, against a TLS server on the loopback address with a certificate of its own.

``read_url`` runs as it is; only the trusted certificate is the test's (``SSL_CERT_FILE``). The job then holds the decoded bytes to the pinned size and
SHA-256 (``spark/record_load.py``, ``track_list_bytes``).

Failure modes covered here, each with a passing control:

- A reply whose gzip stream is cut off, its checksum and length included, is read as whole because the decoded text happens to be complete.
- A reply that holds a second gzip member or other bytes after its stream is read as the file, and the rest is dropped without a word.
- A reply in another content encoding is taken as the file's bytes.
- A decoded body of another size or SHA-256 than the pin, a longer one included, passes.
- A reply that is not 200 is read as the file.
- A reply that ends before the length that it gives, or before its last chunk, or that gives no end at all, is read as whole because the bytes that
  arrived, plain or compressed, are the pinned ones.
- A reply in chunks that is cut inside its end is read as whole: the last chunk's line or the empty line that ends the reply is missing or cut off (the
  library takes the end of the connection for that empty line), or the check of the end loses the library's bound on trailer lines.
"""

from __future__ import annotations

import functools
import gzip
import hashlib
import http.server
import os
import shutil
import ssl
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

from scripts.process import run_command
from spark import record_load as rules
from spark.jobs.record_load import read_url

DATA = b"caseid,tname,tid\n" + b"".join(f"{number},SNUADC/ART,{number:08x}\n".encode() for number in range(2000))
SIZE = len(DATA)
SHA256 = hashlib.sha256(DATA).hexdigest()
PACKED = gzip.compress(DATA, mtime=0)
# The last chunk's line and the empty line that ends a reply in chunks.
WHOLE_END = b"0\r\n\r\n"


def padded_to(length: int) -> bytes:
    """One legal gzip member of ``DATA`` that is exactly ``length`` bytes, padded by a header comment (the FCOMMENT flag)."""
    padding = length - len(PACKED) - 1
    member = PACKED[:3] + bytes((PACKED[3] | 0x10,)) + PACKED[4:10] + b"x" * padding + b"\0" + PACKED[10:]
    if len(member) != length or gzip.decompress(member) != DATA:
        raise AssertionError("the padded member is not the length asked for")
    return member


class Handler(http.server.BaseHTTPRequestHandler):
    reply: tuple[int, str | None, bytes] = (200, None, DATA)
    # How the reply says where it ends: its true length (None), another text as ``Content-Length``, no word at all ("close"), or in chunks that end with
    # these bytes (``WHOLE_END`` is a whole end). The server then closes the connection in each case.
    framing: str | bytes | None = None

    def do_GET(self) -> None:
        status, encoding, body = type(self).reply
        framing = type(self).framing
        self.send_response(status)
        if encoding is not None:
            self.send_header("Content-Encoding", encoding)
        if isinstance(framing, bytes):
            self.send_header("Transfer-Encoding", "chunked")
        elif framing != "close":
            self.send_header("Content-Length", str(len(body)) if framing is None else framing)
        self.end_headers()
        if not isinstance(framing, bytes):
            self.wfile.write(body)
            return
        middle = len(body) // 2
        for part in (body[:middle], body[middle:]):
            self.wfile.write(f"{len(part):x}\r\n".encode() + part + b"\r\n")
        self.wfile.write(framing)

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return


class LoopbackTlsTest(unittest.TestCase):
    folder: tempfile.TemporaryDirectory[str]
    server: http.server.ThreadingHTTPServer

    @classmethod
    def setUpClass(cls) -> None:
        openssl = shutil.which("openssl")
        if openssl is None:
            raise AssertionError("openssl is needed to make the test's certificate")
        cls.folder = tempfile.TemporaryDirectory(prefix="record_https_")
        cls.addClassCleanup(cls.folder.cleanup)
        folder = Path(cls.folder.name)
        made = run_command(
            openssl,
            [
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=127.0.0.1",
                "-addext",
                "subjectAltName=IP:127.0.0.1",
                "-keyout",
                str(folder / "key.pem"),
                "-out",
                str(folder / "certificate.pem"),
            ],
            timeout=60,
        )
        if made.returncode != 0:
            raise AssertionError("openssl did not make the test's certificate")
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(folder / "certificate.pem", folder / "key.pem")
        cls.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.server.socket = context.wrap_socket(cls.server.socket, server_side=True)
        serving = threading.Thread(target=cls.server.serve_forever, daemon=True)
        serving.start()
        cls.addClassCleanup(cls.server.server_close)
        cls.addClassCleanup(cls.server.shutdown)

    def setUp(self) -> None:
        certificate = str(Path(self.folder.name) / "certificate.pem")
        self.enterContext(mock.patch.dict(os.environ, {"SSL_CERT_FILE": certificate}))

    def fetched(self, encoding: str | None, body: bytes, status: int = 200, framing: str | bytes | None = None) -> bytes:
        """The track list as the job reads and verifies it from a reply of this status, encoding, body and framing."""
        Handler.reply, Handler.framing = (status, encoding, body), framing
        address = f"https://127.0.0.1:{self.server.server_address[1]}/trks"
        return rules.track_list_bytes(functools.partial(read_url, address, SIZE), SIZE, SHA256)

    def test_control_a_plain_reply_and_one_whole_gzip_stream_give_the_pinned_bytes(self) -> None:
        for encoding, body in ((None, DATA), ("identity", DATA), ("gzip", PACKED), ("GZIP", PACKED)):
            with self.subTest(encoding=encoding):
                self.assertEqual(DATA, self.fetched(encoding, body))

    def test_a_gzip_reply_that_is_not_one_whole_stream_with_nothing_after_it_is_refused(self) -> None:
        for label, body in (
            ("the checksum and length are cut off", PACKED[:-8]),
            ("the length is cut short", PACKED[:-1]),
            ("the stream is cut in the middle", PACKED[: len(PACKED) // 2]),
            ("a second member", PACKED + gzip.compress(b"1,injected,0\n", mtime=0)),
            ("an empty second member", PACKED + gzip.compress(b"", mtime=0)),
            ("other bytes after the stream", PACKED + b"trailing"),
            ("a checksum that is wrong", PACKED[:-8] + bytes(4) + PACKED[-4:]),
        ):
            with self.subTest(label), self.assertRaisesRegex(rules.SourceDiffers, "cannot be read|not the verified"):
                self.fetched("gzip", body)

    def test_a_whole_stream_that_ends_just_past_the_pinned_size_passes_only_when_the_reply_ends_there(self) -> None:
        """The read takes the pinned size and one more byte, so a reply must end within that read: bytes after it are not read and are not ignored."""
        member = padded_to(SIZE + 1)
        self.assertEqual(DATA, self.fetched("gzip", member), "the control: the whole stream and nothing after it")
        for label, extra in (("a trailing byte", b"X"), ("a second member", gzip.compress(b"1,injected,0\n", mtime=0))):
            with self.subTest(label), self.assertRaisesRegex(rules.SourceDiffers, "cannot be read"):
                self.fetched("gzip", member + extra)

    def test_a_reply_in_another_encoding_is_refused_whatever_its_bytes(self) -> None:
        for encoding in ("br", "deflate", "gzip, gzip", "compress"):
            with self.subTest(encoding=encoding), self.assertRaisesRegex(rules.SourceDiffers, "cannot be read"):
                self.fetched(encoding, DATA)

    def test_a_decoded_body_of_another_size_or_digest_is_refused(self) -> None:
        for label, content in (("longer", DATA + b"1,x,0\n"), ("far longer", DATA * 3), ("shorter", DATA[:-5]), ("another byte", b"x" + DATA[1:])):
            for encoding, body in ((None, content), ("gzip", gzip.compress(content, mtime=0))):
                with self.subTest(label, encoding=encoding), self.assertRaises(rules.SourceDiffers):
                    self.fetched(encoding, body)

    def test_control_a_reply_in_chunks_that_has_its_whole_end_gives_the_pinned_bytes(self) -> None:
        for encoding, body in ((None, DATA), ("gzip", PACKED)):
            for end in (WHOLE_END, b"0;end\r\n\r\n", b"0\r\nX-Checked: yes\r\n\r\n", b"0\r\n" + b"X-Checked: yes\r\n" * 100 + b"\r\n"):
                with self.subTest(encoding=encoding, end=end[:40]):
                    self.assertEqual(DATA, self.fetched(encoding, body, framing=end))

    def test_a_reply_in_chunks_that_is_cut_inside_its_end_is_refused(self) -> None:
        for encoding, body in ((None, DATA), ("gzip", PACKED), ("gzip", padded_to(SIZE + 1))):
            for label, end in (
                ("a bare 0 with no line end", b"0"),
                ("the last chunk's line cut after its CR", b"0\r"),
                ("the last chunk's line with an extension and no line end", b"0;end"),
                ("no empty line after the last chunk", b"0\r\n"),
                ("the empty line cut after its CR", b"0\r\n\r"),
                ("a trailer line cut off", b"0\r\nX-Checked: ye"),
                ("a whole trailer line and no empty line", b"0\r\nX-Checked: yes\r\n"),
                ("one trailer line more than the library allows", b"0\r\n" + b"X-Checked: yes\r\n" * 101 + b"\r\n"),
                ("a trailer line longer than the library allows", b"0\r\nX-Checked: " + b"y" * 70000 + b"\r\n\r\n"),
            ):
                with self.subTest(label, encoding=encoding, bytes=len(body)), self.assertRaisesRegex(rules.SourceDiffers, "cannot be read"):
                    self.fetched(encoding, body, framing=end)

    def test_a_reply_without_its_whole_framing_is_refused_even_when_the_bytes_that_arrived_are_the_pinned_ones(self) -> None:
        for encoding, body in ((None, DATA), ("gzip", PACKED), ("gzip", padded_to(SIZE + 1))):
            for label, framing in (
                ("one byte short of its length", str(len(body) + 1)),
                ("far short of its length", str(len(body) * 10)),
                ("no length and no chunks", "close"),
                ("a length that is not a number", "all of it"),
                ("a negative length", "-1"),
                ("no last chunk", b""),
            ):
                with self.subTest(label, encoding=encoding, bytes=len(body)), self.assertRaisesRegex(rules.SourceDiffers, "cannot be read"):
                    self.fetched(encoding, body, framing=framing)

    def test_a_reply_that_is_not_200_is_refused(self) -> None:
        for status in (206, 301, 404):
            with self.subTest(status=status), self.assertRaisesRegex(rules.SourceDiffers, "cannot be read"):
                self.fetched(None, DATA, status)


if __name__ == "__main__":
    unittest.main()

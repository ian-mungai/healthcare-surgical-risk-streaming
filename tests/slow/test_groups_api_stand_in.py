"""The group commands against a stand-in Kubernetes API over real TLS on this computer: the real command ``python -m scripts.stack.groups`` as its own process,
and the real HTTPS transport. The certificate authority and the server's certificate (for the pinned name ``kubernetes``) are made for each run with
``openssl``. A stand-in ``docker`` on PATH answers that no container exists, so no Docker engine is asked, and the stand-in's address is the only one the
command is given.

Failure modes covered here:

- Run as a command, the module that holds the group commands is a second copy under the name ``__main__``, so an error that the Kubernetes control raises is
  not the error that the command catches: after a scale-down that failed part way, the finished job pods are not deleted, and the command ends with a traceback.
- A reply that arrives in pieces, each within the wait of one socket read, takes longer than the request's limit and is accepted, with a stated length or
  without one.
- A slow name lookup, or a connect and a TLS handshake that each get the whole limit, hold a request past it, or it sends once the limit has passed.
- An ``openssl`` that writes an elliptic curve's parameters out in full, as LibreSSL does by default, makes certificates that strict verification refuses.

Isolation: k3s runs on the host only. What this cannot show (k3s and its role-based access) is for the host runs.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import ssl
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import results
from scripts.process import run_command
from scripts.stack.groups import GroupError
from scripts.stack.groups_k3s import HttpsTransport, KubernetesConfig
from tests.fast.test_groups_k3s import Cluster

ROOT = Path(__file__).resolve().parents[2]
OPENSSL = shutil.which("openssl")
TRICKLE = "/trickle/"
PIECE_SECONDS = 0.4


def certificates(folder: Path) -> tuple[Path, Path, Path]:
    """A certificate authority and a server certificate for the name ``kubernetes`` that it signs: the authority's file, the certificate and its key."""
    (folder / "server.cnf").write_text(
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:kubernetes\n"
        "authorityKeyIdentifier=keyid\nsubjectKeyIdentifier=hash\n"
    )
    (folder / "ca.cnf").write_text(
        "[req]\ndistinguished_name=name\nprompt=no\nx509_extensions=authority\n[name]\nCN=stand-in authority\n[authority]\n"
        "basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\nsubjectKeyIdentifier=hash\n"
    )
    # The curve is written by its name and each signature is SHA-256: LibreSSL writes the curve's parameters out in full and signs with SHA-1 by default, and
    # strict verification refuses both.
    key = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-pkeyopt", "ec_param_enc:named_curve", "-nodes"]
    steps = [
        ["req", "-x509", "-sha256", *key, "-days", "1", "-config", "ca.cnf", "-keyout", "ca.key", "-out", "ca.crt"],
        ["req", "-new", "-sha256", *key, "-subj", "/CN=kubernetes", "-keyout", "server.key", "-out", "server.csr"],
        [
            "x509",
            "-req",
            "-sha256",
            "-in",
            "server.csr",
            "-CA",
            "ca.crt",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-days",
            "1",
            "-extfile",
            "server.cnf",
            "-out",
            "server.crt",
        ],
    ]
    for arguments in steps:
        run_command("openssl", arguments, cwd=folder, timeout=60, check=True)
    return folder / "ca.crt", folder / "server.crt", folder / "server.key"


def handler(cluster: Cluster) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002 - the name of the base class
            pass

        def answer(self, method: str) -> None:
            raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            status, document = cluster.request(method, self.path, json.loads(raw) if raw else None)
            body = json.dumps(document).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def trickle(self) -> None:
            """A whole, valid reply in six pieces with a pause before each, with its length stated or ended by the close of the connection."""
            body = b'{"items": []}'
            length = f"Content-Length: {len(body)}\r\n".encode() if self.path.endswith("stated") else b""
            reply = [b"HTTP/1.1 200 OK\r\n", b"Content-Type: application/json\r\n", length + b"Connection: close\r\n\r\n", body[:4], body[4:9], body[9:]]
            try:
                for piece in reply:
                    time.sleep(PIECE_SECONDS)
                    self.wfile.write(piece)
                    self.wfile.flush()
            except OSError:
                pass
            self.close_connection = True

        def do_GET(self) -> None:
            if self.path.startswith(TRICKLE):
                self.trickle()
            else:
                self.answer("GET")

        def do_PATCH(self) -> None:
            self.answer("PATCH")

        def do_DELETE(self) -> None:
            self.answer("DELETE")

    return Handler


class QuietServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request: Any, client_address: Any) -> None:
        """A client that gives up closes the connection under the server's write, which is the case under test and no error of it."""


def serve(test: unittest.TestCase, cluster: Cluster, certificate: Path, key: Path) -> str:
    """The stand-in API over TLS on the loopback address, stopped when the test ends; its address."""
    server = QuietServer(("127.0.0.1", 0), handler(cluster))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certificate, key)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    test.addCleanup(server.server_close)
    test.addCleanup(server.shutdown)
    return f"https://127.0.0.1:{server.server_port}"


@unittest.skipUnless(OPENSSL, "openssl is not on this computer")
class ApiStandIn(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="group_api_stand_in_")
        self.addCleanup(folder.cleanup)
        self.work = Path(folder.name)
        self.authority, certificate, key = certificates(self.work)
        self.cluster = Cluster(namespace="airbyte")
        self.address = serve(self, self.cluster, certificate, key)
        self.token = self.work / "token"
        self.token.write_text("synthetic-token")

    def transport(self, address: str = "") -> HttpsTransport:
        return HttpsTransport(KubernetesConfig(address or self.address, "airbyte", "airbyte", self.token, self.authority))


class GroupCommandTest(ApiStandIn):
    def test_the_real_command_after_a_scale_down_that_fails_part_way_still_deletes_the_finished_job_pods_and_fails(self) -> None:
        self.cluster.job_pod("source-check-2", "Failed")
        self.cluster.job_pod("replication-job-1-attempt-0", "Succeeded")
        self.cluster.fail["airbyte-worker/scale"] = 403
        (self.work / "bin").mkdir()
        docker = self.work / "bin" / "docker"
        docker.write_text("#!/bin/sh\nexit 0\n")
        docker.chmod(0o755)
        environment = {
            "PATH": f"{self.work / 'bin'}:/usr/bin:/bin",
            "HOME": str(self.work),
            "STACK_K3S_NAMESPACE": "airbyte",
            "STACK_K3S_API": self.address,
            "STACK_K3S_TOKEN_FILE": str(self.token),
            "STACK_K3S_CA_FILE": str(self.authority),
            "AWS_PROFILE": "no-such-profile",
            "AWS_CONFIG_FILE": os.devnull,
            "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        }
        result = run_command(sys.executable, ["-m", "scripts.stack.groups", "down", "ingestion"], cwd=ROOT, env=environment, timeout=120)
        output = result.stdout + result.stderr
        self.assertEqual(["replication-job-1-attempt-0", "source-check-2"], sorted(self.cluster.deleted()), output)
        self.assertEqual({}, self.cluster.pods, output)
        self.assertEqual(1, result.returncode, output)
        # The warning row names the workload that the stop could not confirm at zero. The command then ends with the one row of its cause (a refused scale),
        # never the error's message, and the row's status is the exit status.
        self.assertEqual(results.line("groups_stop_not_confirmed_airbyte_worker") + results.line("k3s_scale_failed"), result.stderr, output)
        self.assertEqual("", result.stdout, output)


class TrickledReplyTest(ApiStandIn):
    def test_a_reply_whose_pieces_each_come_in_time_but_which_takes_longer_than_the_limit_fails_at_the_limit(self) -> None:
        transport = HttpsTransport(KubernetesConfig(self.address, "airbyte", "airbyte", self.token, self.authority))
        # Control: the same reply within a limit that covers all of it is read.
        self.assertEqual((200, {"items": []}), transport.request("GET", f"{TRICKLE}stated", timeout=10))
        for form in ("stated", "closed"):
            with self.subTest(length=form):
                started = time.monotonic()
                with self.assertRaisesRegex(GroupError, "the Kubernetes API did not answer"):
                    transport.request("GET", f"{TRICKLE}{form}", timeout=1.0)
                self.assertLess(time.monotonic() - started, 2.0)


PODS = "/api/v1/namespaces/airbyte/pods"


class DeadlineBeforeTheExchangeTest(ApiStandIn):
    def test_a_slow_name_lookup_ends_the_request_at_its_limit_and_nothing_is_sent(self) -> None:
        looked_up = socket.getaddrinfo

        def slow(*arguments: Any, **options: Any) -> Any:
            time.sleep(1.0)
            return looked_up(*arguments, **options)

        with mock.patch("socket.getaddrinfo", slow):
            started = time.monotonic()
            with self.assertRaisesRegex(GroupError, "the Kubernetes API did not answer"):
                self.transport().request("GET", PODS, timeout=0.2)
            self.assertLess(time.monotonic() - started, 0.6)
            time.sleep(1.2)
        self.assertEqual([], self.cluster.calls, "no request reached the server, also after the lookup ended")

    def test_a_connect_and_a_handshake_share_the_one_limit_and_the_connect_gets_no_more_than_what_is_left(self) -> None:
        silent = socket.socket()
        self.addCleanup(silent.close)
        silent.bind(("127.0.0.1", 0))
        silent.listen(1)
        looked_up, connected = socket.getaddrinfo, socket.socket.connect
        allowed: list[float | None] = []

        def lookup(*arguments: Any, **options: Any) -> Any:
            time.sleep(0.15)
            return looked_up(*arguments, **options)

        def connect(self_: socket.socket, address: Any) -> None:
            allowed.append(self_.gettimeout())
            time.sleep(0.2)
            connected(self_, address)

        with mock.patch("socket.getaddrinfo", lookup), mock.patch.object(socket.socket, "connect", connect):
            started = time.monotonic()
            with self.assertRaisesRegex(GroupError, "the Kubernetes API did not answer"):
                self.transport(f"https://127.0.0.1:{silent.getsockname()[1]}").request("GET", PODS, timeout=0.5)
            elapsed = time.monotonic() - started
        self.assertLess(elapsed, 0.75, "the handshake that never answers gets only what the lookup and the connect left")
        self.assertEqual(1, len(allowed))
        self.assertLessEqual(allowed[0] or 99, 0.5 - 0.15 + 0.02, "the connect gets only what the lookup left")


class CertificateEncodingTest(unittest.TestCase):
    """Each ``openssl`` on this computer makes the stand-in's certificates, and the transport, which verifies strictly, accepts them."""

    @unittest.skipUnless(OPENSSL, "openssl is not on this computer")
    def test_the_certificates_of_every_openssl_here_pass_the_transports_strict_verification(self) -> None:
        found = dict.fromkeys(str(Path(item).resolve()) for item in (OPENSSL, "/usr/bin/openssl") if item and Path(item).exists())
        for program in found:
            with self.subTest(openssl=program), tempfile.TemporaryDirectory() as folder:
                work = Path(folder)
                with mock.patch.dict(os.environ, {"PATH": f"{Path(program).parent}:{os.environ['PATH']}"}):
                    authority, certificate, key = certificates(work)
                token = work / "token"
                token.write_text("synthetic-token")
                address = serve(self, Cluster(), certificate, key)
                transport = HttpsTransport(KubernetesConfig(address, "airbyte", "airbyte", token, authority))
                self.assertTrue(transport.context().verify_flags & ssl.VERIFY_X509_STRICT)
                self.assertEqual(200, transport.request("GET", PODS)[0])


if __name__ == "__main__":
    unittest.main()

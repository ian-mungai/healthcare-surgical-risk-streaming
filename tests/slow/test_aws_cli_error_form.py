"""The error form of the installed AWS command line, read by the project's readers. The real program asks a local server that answers as S3 does, so a new
release that writes its errors in another way fails here and not in a teardown, which would then never prove that anything is gone.

The program needs no account: its settings and its key are synthetic, and the server is on this computer.
"""

from __future__ import annotations

import os
import shutil
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from scripts.aws_cli import Aws, AwsError
from scripts.stack import lifecycle

PROFILE = "example"
# A profile file's settings: S3's path form, because the server has one name.
CONFIG = f"[profile {PROFILE}]\nregion = us-east-1\ns3 =\n  addressing_style = path\n"
CREDENTIALS = f"[{PROFILE}]\naws_access_key_id = EXAMPLE\naws_secret_access_key = example\n"
# A web proxy of the machine would get the requests that are for the local server.
PROXY_SETTINGS = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY")
BODY = '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>{code}</Code><Message>synthetic</Message><BucketName>example-bucket</BucketName></Error>'


def answers(status: int, code: str) -> type[BaseHTTPRequestHandler]:
    """A server that gives every request this status and error code. A HEAD reply has no body, as with S3."""

    class S3Answers(BaseHTTPRequestHandler):
        def answer(self) -> None:
            body = b"" if self.command == "HEAD" else BODY.format(code=code).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_GET = do_HEAD = answer

        def log_message(self, *_: object) -> None:
            return

    return S3Answers


@unittest.skipUnless(shutil.which("aws"), "the AWS command line is not installed on this machine")
class RealProgramTest(unittest.TestCase):
    def setUp(self) -> None:
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        folder = Path(scratch.name)
        (folder / "config").write_text(CONFIG)
        (folder / "credentials").write_text(CREDENTIALS)
        kept = {name: value for name, value in os.environ.items() if not name.startswith("AWS_") and name.upper() not in PROXY_SETTINGS}
        settings = {
            "AWS_CONFIG_FILE": str(folder / "config"),
            "AWS_SHARED_CREDENTIALS_FILE": str(folder / "credentials"),
            "AWS_EC2_METADATA_DISABLED": "true",
            # With no proxy setting in the environment, Python on macOS reads the proxy of the system's network settings.
            "NO_PROXY": "127.0.0.1",
        }
        self.raw_errors = folder / "raw_errors"
        for patch in (mock.patch.dict(os.environ, kept | settings, clear=True), mock.patch("scripts.aws_cli.RAW_ERRORS", self.raw_errors)):
            patch.start()
            self.addCleanup(patch.stop)
        # The guard of the lifecycle rules reads the kept error text from the same folder.
        patch = mock.patch.object(lifecycle, "RAW_ERRORS", self.raw_errors)
        patch.start()
        self.addCleanup(patch.stop)

    def client(self, status: int, code: str) -> Aws:
        server = ThreadingHTTPServer(("127.0.0.1", 0), answers(status, code))
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return Aws(PROFILE, "us-east-1", endpoint=f"http://127.0.0.1:{server.server_port}", keeps_errors=True)

    def test_a_bucket_that_is_gone_is_absent(self) -> None:
        found = self.client(404, "NoSuchBucket").answer("s3api", "head-bucket", "--bucket", "example-bucket", absent=("(404)", "NoSuchBucket"))
        self.assertTrue(found.absent)

    def test_a_call_with_one_attempt_says_so_in_its_error_and_is_read_the_same_way(self) -> None:
        gone = self.client(404, "NoSuchBucket").single_attempt()
        with self.assertRaises(AwsError):
            gone.call("s3api", "head-bucket", "--bucket", "example-bucket")
        [written] = self.raw_errors.iterdir()
        self.assertIn("An error occurred (404) when calling the HeadBucket operation (reached max retries: 0): ", written.read_text())
        self.assertTrue(gone.answer("s3api", "head-bucket", "--bucket", "example-bucket", absent=("(404)",)).absent)

    def test_an_error_with_details_of_its_own_is_still_one_whole_answer(self) -> None:
        """S3 names the bucket in this error, and the program's newer form prints such details on lines of their own."""
        listing = self.client(404, "NoSuchBucket").call("s3api", "list-object-versions", "--bucket", "example-bucket", missing=("NoSuchBucket",))
        self.assertIsNone(listing)

    def test_a_refusal_is_not_absence_and_is_named_by_its_code(self) -> None:
        aws = self.client(403, "AccessDenied")
        with self.assertRaisesRegex(AwsError, "aws s3api list-object-versions failed: AccessDenied; "):
            aws.call("s3api", "list-object-versions", "--bucket", "example-bucket", missing=("NoSuchBucket",))
        with self.assertRaises(AwsError):
            aws.answer("s3api", "head-bucket", "--bucket", "example-bucket", absent=("(404)",))

    def test_a_bucket_with_no_lifecycle_rules_reads_as_none(self) -> None:
        self.assertIsNone(lifecycle.read_live(self.client(404, "NoSuchLifecycleConfiguration"), "example-bucket"))
        with self.assertRaises(AwsError):
            lifecycle.read_live(self.client(404, "NoSuchBucket"), "example-bucket")


if __name__ == "__main__":
    unittest.main()

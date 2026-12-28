"""Call the AWS command line with an explicit profile and region, a deadline and JSON output."""

from __future__ import annotations

import json
import os
import re
import time
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from scripts.ingestion.closed import ClosedInputError
from scripts.ingestion.output_file import write_new_file
from scripts.process import TimeoutExpired, partial_text, run_command, timeout_text
from scripts.project_config import ROOT

AWS_TIMEOUT_SECONDS = 120
ERROR_CODE = re.compile(r"An error occurred \(([A-Za-z0-9.]+)\)")
ERROR_LINE_START = "An error occurred ("
# The newer releases of the program put this mark before each error. They also print the details of an error on lines of their own, which the older form of
# the output, asked for with this setting, leaves out. A release that does not know the setting ignores it.
ERROR_MARK = "aws: [ERROR]:"
ERROR_FORM = {"AWS_CLI_ERROR_FORMAT": "legacy"}
# One whole error line of the AWS command line: its code, the operation that was called and a message of printable text. A call at its limit of attempts
# also says how many retries it made.
WHOLE_ERROR_LINE = re.compile(
    r"(?:aws: \[ERROR\]: )?An error occurred \(([A-Za-z0-9.]+)\) when calling the ([A-Za-z0-9]+) operation"
    r"(?: \(reached max retries: \d+\))?: ([^\x00-\x1f\x7f-\x9f\u2028\u2029]*)"
)
RAW_ERRORS = ROOT / "runs" / "raw_errors"


def operation_of(arguments: tuple[str, ...]) -> str:
    """The API operation that a command line sends: ``s3api head-bucket`` sends ``HeadBucket``."""
    return "".join(part[:1].upper() + part[1:] for part in arguments[1].split("-")) if len(arguments) > 1 else ""


def proves_absence(stderr: str, arguments: tuple[str, ...], codes: tuple[str, ...]) -> bool:
    """Whether the error output is one whole answer for the request sent that says the thing is absent: exactly one line, which is a complete AWS CLI error
    line whose operation is the one ``arguments`` sends and whose code is one of ``codes`` (a code in parentheses, such as ``(404)``, is that code). A
    fragment, the answer of another operation, two errors, on one line or on two, and any other text are no answer. A line feed ends a line, with or
    without a carriage return before it, and an empty line is no text. The launcher reads the output as text, which turns each carriage return into a line
    feed, so a stray one beside the line arrives here as an empty line. Any other control character is text of its line."""
    lines = [line for line in (part.removesuffix("\r") for part in stderr.split("\n")) if line]
    found = WHOLE_ERROR_LINE.fullmatch(lines[0]) if len(lines) == 1 else None
    if found is None:
        return False
    code, operation, message = found.groups()
    if ERROR_LINE_START in message or ERROR_MARK in message:
        return False
    return operation == operation_of(arguments) and code in {name.strip("()") for name in codes}


def keep_raw_error(name: str, text: str) -> Path:
    """Keep a tool's raw error text, which can hold bucket and role names, in an owner-only file outside every run's evidence."""
    RAW_ERRORS.mkdir(mode=0o700, parents=True, exist_ok=True)
    RAW_ERRORS.chmod(0o700)
    target = RAW_ERRORS / f"{time.time_ns()}_{name}.txt"
    try:
        write_new_file(target, text)
    except ClosedInputError:
        raise OSError("the raw error text could not be kept") from None
    return target


def keep_partial_error(arguments: tuple[str, ...], error: TimeoutExpired) -> str:
    """Keep the error text a timed-out call had written, apart from its standard output, which can hold a new key. Return what to add to the message."""
    text = partial_text(error.stderr)
    if not text:
        return ""
    try:
        kept = keep_raw_error("_".join(arguments[:2]) + "_timeout", text)
    except OSError:
        return "; its partial error text could not be kept"
    return f"; its partial error text is in {kept.relative_to(RAW_ERRORS.parent.parent)}"


class AwsError(RuntimeError):
    """An AWS command-line call failed."""


class AwsTimeout(AwsError, TimeoutExpired):
    """An AWS command-line call passed its deadline. It stays a TimeoutExpired for callers that wait or retry, and its text and cmd hold no argument."""

    def __init__(self, label: str, deadline: float, note: str = "") -> None:
        TimeoutExpired.__init__(self, label, deadline)
        self.message = timeout_text(label, deadline) + note

    def __str__(self) -> str:
        return self.message


@dataclass(frozen=True)
class Aws:
    profile: str
    region: str
    max_attempts: int | None = field(default=None, kw_only=True)
    endpoint: str | None = field(default=None, kw_only=True)
    # Only the operational commands under scripts/infra keep the AWS error text, as their debugging copy (lead rule E4, item 3). A data command keeps none:
    # its failure is the fixed text "aws <service> <operation> failed" and a timeout keeps no partial text.
    keeps_errors: bool = field(default=False, kw_only=True)

    def single_attempt(self) -> Aws:
        """The same profile, region and endpoint with the AWS command line limited to one request for each call: it retries a lost reply by default."""
        return replace(self, max_attempts=1)

    def environment(self) -> dict[str, str]:
        """The caller's environment with the form in which errors are read here and the limit of attempts."""
        return os.environ | ERROR_FORM | ({} if self.max_attempts is None else {"AWS_MAX_ATTEMPTS": str(self.max_attempts)})

    def call(self, *arguments: str, missing: tuple[str, ...] = (), timeout: float = AWS_TIMEOUT_SECONDS, pass_fds: tuple[int, ...] = ()) -> Any:
        """Run one AWS command within ``timeout`` seconds and return its parsed JSON output, or None when its error output proves absence with one of the
        codes ``missing`` (``proves_absence``). Only with ``keeps_errors`` does a failure keep its error text and name its code.

        The AWS program inherits the descriptors of ``pass_fds``.
        """
        fixed = ["--profile", self.profile, "--region", self.region, "--output", "json", "--no-cli-pager"]
        if self.endpoint is not None:
            fixed += ["--endpoint-url", self.endpoint]
        try:
            result = run_command("aws", [*arguments, *fixed], timeout=timeout, env=self.environment(), pass_fds=pass_fds)
        except TimeoutExpired as error:
            raise AwsTimeout(f"aws {' '.join(arguments[:2])}", timeout, keep_partial_error(arguments, error) if self.keeps_errors else "") from None
        if result.returncode != 0:
            if proves_absence(result.stderr, arguments, missing):
                return None
            if not self.keeps_errors:
                raise AwsError(f"aws {' '.join(arguments[:2])} failed")
            code = ERROR_CODE.search(result.stderr)
            reason = code.group(1) if code else f"exit status {result.returncode}"
            summary = f"aws {' '.join(arguments[:2])} failed: {reason}"
            try:
                kept = keep_raw_error("_".join(arguments[:2]), result.stderr)
            except OSError:
                raise AwsError(f"{summary}; its full error text could not be kept") from None
            raise AwsError(f"{summary}; its full error text is in {kept.relative_to(RAW_ERRORS.parent.parent)}")
        return json.loads(result.stdout) if result.stdout.strip() else {}

    def answer(self, *arguments: str, absent: tuple[str, ...], timeout: float = AWS_TIMEOUT_SECONDS, pass_fds: tuple[int, ...] = ()) -> Answer:
        """Run one AWS command whose answer decides whether something is gone. Only one whole error line for this operation with a code of ``absent`` is
        absence (``proves_absence``); a reply is returned as parsed, so a null reply is never read as absence.

        Any other failure, a timeout and a reply that is not JSON raise ``AwsError`` with a fixed text that holds no code and no word of the service, and no
        text of the service is kept on disk.
        """
        label = f"aws {' '.join(arguments[:2])}"
        fixed = ["--profile", self.profile, "--region", self.region, "--output", "json", "--no-cli-pager"]
        if self.endpoint is not None:
            fixed += ["--endpoint-url", self.endpoint]
        try:
            result = run_command("aws", [*arguments, *fixed], timeout=timeout, env=self.environment(), pass_fds=pass_fds)
        except TimeoutExpired:
            raise AwsTimeout(label, timeout) from None
        if result.returncode != 0:
            if proves_absence(result.stderr, arguments, absent):
                return Answer(absent=True, reply=None)
            raise AwsError(f"{label} failed")
        try:
            return Answer(absent=False, reply=json.loads(result.stdout))
        except ValueError:
            raise AwsError(f"{label} gave a reply that is not JSON") from None


@dataclass(frozen=True, slots=True)
class Answer:
    """The answer of ``Aws.answer``: absence proven by the CLI's error code, or the parsed reply."""

    absent: bool
    reply: Any

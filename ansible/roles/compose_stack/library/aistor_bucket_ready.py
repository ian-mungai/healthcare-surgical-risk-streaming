"""Ansible module: whether the project's bucket is ready on AIStor (it exists and its versioning is Enabled), returned as ``bucket_ready`` and kept as a
marker file of the last check.

``make storage-up`` makes the bucket after the deploy and then turns its versioning on, so the first deploy of a host has none, and a storage step that stopped
between the two leaves a bucket without versioning. Nothing that reads or writes the lake may start before the bucket is ready: Trino, the replay, the
orchestration services and the streaming job start only on this module's answer in the same run (the connection playbook runs it again; a marker file
that an earlier run left is never evidence).

The module signs in as the project user with the sign-in that OpenBao keeps. It lists the bucket with the AIStor client inside the AIStor container,
with the script of ``aistor_project_user``: the password reaches ``mc`` on standard input, never as an argument. Exit status 0 is a bucket that
exists, empty or not. Exit status 1 with the client's whole answer that the project's own bucket does not exist is a bucket that is not made yet. Any
other answer is a failure that names its exit status and holds no output. Then it reads the bucket's versioning with the S3 API's ``GetBucketVersioning``,
signed with the same sign-in by ``curl`` inside the container (the password on standard input). Only a whole reply (``module_utils/whole_xml.py``) with
status 200 whose one ``Status`` is ``Enabled`` is a bucket with versioning; a reply with no ``Status`` (never turned on) or ``Suspended`` is a bucket without
it, and any other reply is a failure with a fixed message. The marker is written when the bucket exists with versioning Enabled and removed otherwise,
whatever text it held, and also before the step fails on a read that failed; a check run changes nothing. It uses only the standard library and runs on
the host's Python.
"""

from __future__ import annotations

import contextlib
import json
import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ansible.module_utils.basic import AnsibleModule
from ansible.module_utils.openbao_client import OpenBaoClient, OpenBaoError
from ansible.module_utils.whole_xml import parsed_reply

ALIAS = "aistor"
BUCKET_NAME = re.compile(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]")
VALUE_FORM = re.compile(r"[A-Za-z0-9_-]{16,128}")
ACCOUNT_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{2,63}")
MARKER_TEXT = "the bucket of the project exists on AIStor with versioning Enabled\n"
EMPTY_BODY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
HTTP_STATUS = re.compile(r"[0-9]{3}")
SCRIPTS = {
    "list": f'IFS= read -r secret_value && MC_HOST_{ALIAS}="http://$1:$secret_value@127.0.0.1:9000" exec mc --no-color ls --json {ALIAS}/"$2" 2>&1',
    # GetBucketVersioning, signed with the project user's sign-in. The answer is the body and, on its own last line, the HTTP status.
    "versioning": (
        'IFS= read -r secret_value && printf \'user = "%s:%s"\\n\' "$1" "$secret_value" | curl --silent --show-error --max-time 20 --config - '
        f"--aws-sigv4 aws:amz:us-east-1:s3 --header 'x-amz-content-sha256: {EMPTY_BODY_SHA256}' --write-out '\\n%{{http_code}}' "
        '"http://127.0.0.1:9000/$2?versioning" 2>&1'
    ),
}


class ReadyError(RuntimeError):
    """A value or a call is not usable. The message names the call and its exit status and holds no output and no password."""


@dataclass(frozen=True)
class Call:
    kind: str
    arguments: tuple[str, ...]
    stdin: str


@dataclass(frozen=True)
class Result:
    status: int
    output: str


Runner = Callable[[Call], Result]


def says_no_bucket(result: Result, bucket: str) -> bool:
    """Whether the call exited with 1 and its whole answer is the pinned client's answer for a listing of this bucket that does not exist."""
    if result.status != 1:
        return False
    cause = {"message": f"Bucket `{bucket}` does not exist.", "error": {"Bucket": bucket}}
    try:
        return bool(json.loads(result.output) == {"status": "error", "error": {"message": "Unable to list bucket.", "cause": cause, "type": "error"}})
    except ValueError:
        return False


def bucket_exists(runner: Runner, user: str, bucket: str, password: str) -> bool:
    """Whether the bucket exists, as the project user sees it. A refusal, ``AccessDenied`` and every other answer raise."""
    if BUCKET_NAME.fullmatch(bucket) is None or ACCOUNT_NAME.fullmatch(user) is None or VALUE_FORM.fullmatch(password) is None:
        raise ReadyError("the bucket name, the user's name or the sign-in is not of the expected form")
    result = runner(Call("list", (user, bucket), password + "\n"))
    if result.status == 0:
        return True
    if says_no_bucket(result, bucket):
        return False
    raise ReadyError(f"the listing of the bucket as the project user failed with exit status {result.status}: the answer is not a bucket that does not exist")


def versioning_enabled(runner: Runner, user: str, bucket: str, password: str) -> bool:
    """Whether the bucket's versioning is Enabled, from a whole ``GetBucketVersioning`` reply with status 200. ``Suspended`` and a configuration with no
    ``Status`` are False. Every other reply raises with a fixed message that holds no part of it."""
    result = runner(Call("versioning", (user, bucket), password + "\n"))
    if result.status != 0:
        raise ReadyError(f"the versioning read of the bucket as the project user failed with exit status {result.status}")
    body, _, code = result.output.rstrip("\n").rpartition("\n")
    if HTTP_STATUS.fullmatch(code) is None:
        raise ReadyError("the versioning read of the bucket gave no HTTP status")
    if code != "200":
        raise ReadyError(f"the versioning read of the bucket was answered with HTTP status {code}")
    document = parsed_reply(body)
    statuses = [] if document is None else [child for child in document.children if child.name == "Status"]
    status = None if document is None or not statuses else document.only_text("Status")
    if document is None or document.name != "VersioningConfiguration" or (statuses and status not in ("Enabled", "Suspended")):
        raise ReadyError("the versioning read of the bucket gave no whole versioning configuration")
    return status == "Enabled"


def bucket_ready(runner: Runner, user: str, bucket: str, password: str) -> bool:
    """Whether the bucket exists and its versioning is Enabled, the whole state that the lake needs. The versioning is read only for a bucket that exists."""
    return bucket_exists(runner, user, bucket, password) and versioning_enabled(runner, user, bucket, password)


def settle_marker(path: Path, ready: bool, *, check_only: bool) -> bool:
    """Make the marker agree with ``ready`` and say whether that changed it. A link at the path is refused. For a bucket that is not ready, any file at the
    path goes, whatever it holds: an earlier release's marker said less than this one, and no file is evidence of a bucket that this run did not find ready."""
    if path.is_symlink():
        raise ReadyError("the readiness marker is a link, so it is not trusted: remove it by hand")
    try:
        present = path.is_file() and path.read_text() == MARKER_TEXT
        if (ready and present) or (not ready and not path.exists()):
            return False
        if check_only:
            return True
        if ready:
            partial = path.with_name(f".{path.name}.new")
            partial.write_text(MARKER_TEXT)
            partial.chmod(0o644)
            partial.replace(path)
        else:
            path.unlink(missing_ok=True)
    except OSError as error:
        raise ReadyError(f"the readiness marker cannot be changed: {error.strerror}") from None
    return True


def kept_password(stored: dict[str, Any] | None, user: str) -> str:
    password = stored.get("password") if isinstance(stored, dict) and stored.get("user") == user else None
    if not isinstance(password, str) or VALUE_FORM.fullmatch(password) is None:
        raise ReadyError("OpenBao keeps no sign-in of the project user: run the AIStor step first")
    return password


def module_runner(module: AnsibleModule, compose: list[str], service: str) -> Runner:
    def run(call: Call) -> Result:
        command = [*compose, "exec", "-T", service, "sh", "-c", SCRIPTS[call.kind], "mc", *call.arguments]
        # Ansible would fail the step and exit on a program that cannot start or an argument that the launcher refuses (a NUL); the error comes here
        # instead, so the marker goes before the step fails.
        try:
            status, output, _ = module.run_command(command, data=call.stdin, check_rc=False, binary_data=False, handle_exceptions=False)
        except (OSError, ValueError):
            raise ReadyError("the Compose command could not be started") from None
        return Result(status, output)

    return run


def main() -> None:
    module = AnsibleModule(
        argument_spec={
            "compose_command": {"type": "list", "elements": "str", "required": True},
            "service": {"type": "str", "required": True},
            "user": {"type": "str", "required": True},
            "bucket": {"type": "str", "required": True},
            "marker_file": {"type": "path", "required": True},
            "openbao_address": {"type": "str", "required": True},
            "openbao_role": {"type": "str", "default": "bootstrap"},
            "openbao_secret_id_file": {"type": "path", "required": True},
            "openbao_path": {"type": "str", "required": True},
        },
        supports_check_mode=True,
    )
    params = module.params
    try:
        try:
            with open(params["openbao_secret_id_file"], encoding="utf-8") as handle:
                secret_id = handle.read().rstrip("\n")
            client = OpenBaoClient(params["openbao_address"])
            token = client.login(params["openbao_role"], secret_id)
            stored = client.read(token, params["openbao_path"])
        except (OpenBaoError, OSError):
            raise ReadyError("OpenBao could not give the project user's sign-in") from None
        ready = bucket_ready(
            module_runner(module, list(params["compose_command"]), params["service"]), params["user"], params["bucket"], kept_password(stored, params["user"])
        )
        changed = settle_marker(Path(params["marker_file"]), ready, check_only=module.check_mode)
        module.exit_json(changed=changed, bucket_ready=ready)
    except ReadyError as error:
        # A read that failed is no evidence of a ready bucket, so the marker goes before the step fails.
        with contextlib.suppress(ReadyError):
            settle_marker(Path(params["marker_file"]), False, check_only=module.check_mode)
        module.fail_json(msg=str(error))


if __name__ == "__main__":
    main()

"""Ansible module: one AIStor user and one policy for each workload, made once with the root pair and checked live at every later deploy without it.

Each workload that takes short-lived AIStor keys has its own AIStor user (``workload_<name>``) and its own policy of the same name, made only from
``compose/workload_grants.json`` (``module_utils/aistor_workload_grants.py``). The workload's key is a random password in a root-only file on the host, which
this module gives to the user and keeps in OpenBao at ``secret/services/workload_access/<name>``, where the credential helper's AppRole reads it and no other
role does.

THE ROOT PAIR IS USED ONLY WHEN THE HOST IS NEW OR THE OWNER APPROVED IT. The owner decided that root credentials are kept in a file, are secured on the disk
and are not used for the project's work. This module's root calls make the policies, the users and their attachments. They run only on the first bootstrap
of a host or for one run that the owner approved with ``python -m scripts.infra.host up --aistor-workload-repair`` (``repair``). A first bootstrap is the record
that the stack step writes before the project user's step, when the project user's marker is absent: it is the only authority that a later run may resume,
so a bootstrap that stopped at any step is finished by the next plain deploy, while a repair that stopped leaves no authority behind and needs the owner's
approval again. The record has a path and a text of its own (``first_bootstrap_record_file``, ``FIRST_BOOTSTRAP_TEXT``) that no earlier
release wrote: the earlier release wrote ``aistor.workloads.pending`` for a repair too, so that file is ambiguous, gives no root and stops every run but an
approved repair, which removes it. The record holds no secret and this module never writes it; it removes it once its own marker of the end is written.
Every other run reads the live state as the audit identity and as each workload user and changes nothing: a difference fails the deploy with a fixed
message that names the workload and the difference.
A refusal whose S3 code is ``AccessDenied`` is a failure and never a reason to use root.

THE LIVE CHECK. For each workload the audit identity reads the raw ``GetUserInfo`` answer (the user is enabled, holds exactly its own policy and no other and
is in no group) and ``mc admin policy info`` (the policy equals the one that the grants file gives). Then the workload's own key signs AIStor's STS
``AssumeRole`` call, which only a user that exists, is enabled and has its policy can do: that is the sign-in. The sign-in is read from OpenBao first and from
the password file next, and OpenBao is written only with a pair that has signed in, so a password file that was lost and made again never replaces a working
key.

How the root pair is kept out of the host's processes: as for the project user (``aistor_project_user``), ``mc`` runs inside the AIStor container through
``docker compose exec``, reads the two root files from the container's own secrets mount and gives the pair to the one ``mc`` process as its
``MC_HOST_aistor`` variable. A workload's password reaches ``mc`` and ``curl`` on standard input, never as an argument. No secret is printed, logged or part
of a message: a failed call is reported by its fixed name and exit status. It uses only the standard library and runs on the host's Python.
"""

from __future__ import annotations

import json
import os
import re
import stat
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from ansible.module_utils.aistor_workload_grants import GrantsError, load_grants, policy_document, policy_name, user_name
from ansible.module_utils.basic import AnsibleModule
from ansible.module_utils.exact_framing import strict_json
from ansible.module_utils.openbao_client import OpenBaoClient, OpenBaoError
from ansible.module_utils.secret_files import SecretFileError, write_private_file
from ansible.module_utils.sts_session import FIELDS, SessionError, checked_session
from ansible.module_utils.whole_xml import parsed_reply

ALIAS = "aistor"
VALUE_FORM = re.compile(r"[A-Za-z0-9_-]{16,128}")
GROUP_NAME = re.compile(r"[A-Za-z0-9_.-]{1,64}")
NO_SUCH_USER = "XMinioAdminNoSuchUser"
NO_SUCH_POLICY = "XMinioAdminNoSuchPolicy"
SIGN_IN_REFUSALS = {"Invalid" + "Access" + "KeyId", "SignatureDoesNotMatch"}
STS_PATH = ("AssumeRoleResponse", "AssumeRoleResult", "Credentials")
HTTP_STATUS = re.compile(r"[0-9]{3}")
EMPTY_BODY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
APPROVAL = "--aistor-workload-repair on the one run of python -m scripts.infra.host up"
MARKER_TEXT = "the first bootstrap of the AIStor workload users finished on this host\n"
PENDING_TEXT = "a bootstrap of the AIStor workload users began on this host and did not end\n"
FIRST_BOOTSTRAP_TEXT = "first_bootstrap_record_1: the stack step recorded a first bootstrap of the AIStor workload users before the project user's step\n"
ROOT_PAIR_FILES = ("/run/secrets/aistor_root_user", "/run/secrets/aistor_root_password")
ROOT_SIGN_IN = f'MC_HOST_{ALIAS}="http://$(cat {ROOT_PAIR_FILES[0]}):$(cat {ROOT_PAIR_FILES[1]})@127.0.0.1:9000"'
SCRIPTS = {
    "read": f'{ROOT_SIGN_IN} exec mc --no-color --json "$@" 2>&1',
    "user_add": f'{ROOT_SIGN_IN} exec mc --no-color admin user add {ALIAS} "$1"',
    "policy_create": (
        f'file=$(mktemp) && cat > "$file" && {ROOT_SIGN_IN} mc --no-color admin policy create {ALIAS} "$1" "$file"; status=$?; rm -f "$file"; exit $status'
    ),
    "audit": (
        f'IFS= read -r secret_value && user=$1 && shift && MC_HOST_{ALIAS}="http://$user:$secret_value@127.0.0.1:9000" exec mc --no-color --json "$@" 2>&1'
    ),
    "audit_user": (
        'IFS= read -r secret_value && printf \'user = "%s:%s"\\n\' "$1" "$secret_value" | curl --silent --show-error --max-time 20 --config - '
        f"--aws-sigv4 aws:amz:us-east-1:s3 --header 'x-amz-content-sha256: {EMPTY_BODY_SHA256}' --write-out '\\n%{{http_code}}' "
        '"http://127.0.0.1:9000/minio/admin/v3/user-info?accessKey=$2" 2>&1'
    ),
    # The sign-in: AIStor's STS AssumeRole signed with the workload's own key. The answer is the status and nothing else is kept except the S3 error code.
    "sts": (
        'IFS= read -r secret_value && printf \'user = "%s:%s"\\n\' "$1" "$secret_value" | curl --silent --show-error --max-time 20 --config - '
        "--aws-sigv4 aws:amz:us-east-1:sts --request POST --data 'Action=AssumeRole&Version=2011-06-15&DurationSeconds=900' "
        "--write-out '\\n%{http_code}' --output - http://127.0.0.1:9000/ 2>&1"
    ),
}


class WorkloadError(RuntimeError):
    """A name, a value or a call is not usable. The message names the call and its exit status and holds no output, no password and no root value."""


@dataclass(frozen=True)
class Call:
    kind: str
    arguments: tuple[str, ...]
    stdin: str | None = None


@dataclass(frozen=True)
class Result:
    status: int
    output: str


Runner = Callable[[Call], Result]


@dataclass(frozen=True)
class Workload:
    """One workload's account: its user, its one policy and the policy's document, the value of its password file and the OpenBao entry that keeps its key."""

    name: str
    user: str
    policy: str
    document: dict[str, Any]
    password: str
    store: Any


def normalised(document: Any) -> str:
    """A policy as text that does not depend on the order of its lists: AIStor may return a list in another order."""

    def ordered(value: Any) -> Any:
        if isinstance(value, dict):
            return {key: ordered(item) for key, item in sorted(value.items())}
        if isinstance(value, list):
            return sorted((ordered(item) for item in value), key=lambda item: json.dumps(item, sort_keys=True))
        return value

    return json.dumps(ordered(document), sort_keys=True)


def command_line(compose: list[str], service: str, call: Call) -> list[str]:
    return [*compose, "exec", "-T", service, "sh", "-c", SCRIPTS[call.kind], "mc", *call.arguments]


def answer_of(text: str) -> dict[str, Any]:
    """The JSON object of one answer, or an error that holds no part of the text. An object that names a key twice, at any depth, is refused: the later
    value would silently replace the earlier one (two userStatus values must never read as one)."""
    try:
        document = strict_json(text)
    except ValueError:
        raise WorkloadError("the answer of the server is not the documented JSON form") from None
    if not isinstance(document, dict):
        raise WorkloadError("the answer of the server is not the documented JSON form")
    return document


def error_code(result: Result) -> str | None:
    """The code of the JSON error in a failed ``mc`` answer (``error.cause.error.Code``), or None when the call did not fail or holds no such code."""
    if result.status == 0:
        return None
    try:
        error = answer_of(result.output).get("error")
    except WorkloadError:
        return None
    cause = error.get("cause", {}) if isinstance(error, dict) else {}
    inner = cause.get("error", {}) if isinstance(cause, dict) else {}
    code = inner.get("Code") if isinstance(inner, dict) else None
    return code if isinstance(code, str) else None


def parse_user_info(text: str, user: str) -> tuple[str, list[str], list[str]]:
    """The status, the policies and the groups of a user from the JSON of ``mc --json admin user info``. Any other form is refused."""
    document = answer_of(text)
    status, name, held, groups = document.get("userStatus"), document.get("accessKey"), document.get("policyName", ""), document.get("memberOf", [])
    if document.get("status") != "success" or not isinstance(status, str) or name != user or not isinstance(held, str) or not isinstance(groups, list):
        raise WorkloadError("the answer for the user is not user information")
    names = [item.get("name") if isinstance(item, dict) else None for item in groups]
    if not all(isinstance(group, str) and GROUP_NAME.fullmatch(group) for group in names):
        raise WorkloadError("the answer for the user holds a group name of another form")
    return status, [policy.strip() for policy in held.split(",") if policy.strip()], [str(group) for group in names]


def audit_user_info(runner: Runner, audit_user: str, audit_password: str, name: str) -> Result:
    """One user's information as the audit identity, from the raw ``GetUserInfo`` answer, in the form of ``mc --json admin user info``."""
    result = runner(Call("audit_user", (audit_user, name), audit_password + "\n"))
    if result.status != 0:
        return Result(result.status, "")
    body, _, code = result.output.rstrip("\n").rpartition("\n")
    if code != "200":
        try:
            found = answer_of(body).get("Code")
        except WorkloadError:
            found = None
        failure = {"status": "error", "error": {"cause": {"error": {"Code": found if isinstance(found, str) else None}}}}
        return Result(1, json.dumps(failure))
    document = answer_of(body)
    names = document.get("memberOf")
    names = [] if names is None else names
    if not isinstance(names, list) or not isinstance(document.get("policyName", ""), str) or not isinstance(document.get("status"), str):
        raise WorkloadError("the answer for the user is not user information")
    shaped = {"status": "success", "accessKey": name, "policyName": document.get("policyName", ""), "userStatus": document["status"]}
    return Result(0, json.dumps(shaped | {"memberOf": [{"name": group} for group in names]}))


def holds_usable_session(body: str, now: datetime) -> bool:
    """Whether a reply is a whole AssumeRole response: it parses to its end, its root is ``AssumeRoleResponse``, it holds one ``AssumeRoleResult`` with one
    ``Credentials`` that holds each of the four fields once as text, and the fields pass the session check that the credential helper uses too
    (``module_utils/sts_session.py``) at ``now``, the time at which the reply was read."""
    element = parsed_reply(body)
    if element is None or element.name != STS_PATH[0]:
        return False
    for name in STS_PATH[1:]:
        element = element.only(name)
        if element is None:
            return False
    try:
        checked_session({name: element.only_text(name) for name in FIELDS}, now)
    except SessionError:
        return False
    return True


def signed_in(runner: Runner, user: str, password: str) -> bool:
    """Whether the key signs AIStor's STS ``AssumeRole``: a user that exists, is enabled and holds its policy. A refusal of who made the call is False.
    ``AccessDenied`` and every other failure raise: the deploy never goes to root for them."""
    result = runner(Call("sts", (user,), password + "\n"))
    if result.status != 0:
        raise WorkloadError(f"the sign-in call failed with exit status {result.status}")
    body, _, code = result.output.rstrip("\n").rpartition("\n")
    if HTTP_STATUS.fullmatch(code) is None:
        raise WorkloadError("the sign-in call gave no HTTP status")
    if code == "200":
        if not holds_usable_session(body, datetime.now(UTC)):
            raise WorkloadError("the sign-in was answered with status 200 and no whole session of the four fields with an expiration that is still ahead")
        return True
    found = re.search(r"<Code>([A-Za-z]+)</Code>", body)
    named = found.group(1) if found else None
    if named in SIGN_IN_REFUSALS:
        return False
    if named == "AccessDenied":
        raise WorkloadError(
            "the sign-in was answered with AccessDenied, which an offline or unlicensed server also gives: the deploy does not use the root pair for it"
        )
    raise WorkloadError(f"the sign-in was answered with HTTP status {code}, which is not a refusal of the key")


def policy_matches(result: Result, document: dict[str, Any], name: str) -> bool | None:
    """Whether the answer of a read of the policy ``name`` is that policy, by exactly that name, holding the document: None when the server says the policy
    does not exist, and an error for any other failure. An answer under another name is no match, whatever its document."""
    if error_code(result) == NO_SUCH_POLICY:
        return None
    if result.status != 0:
        raise WorkloadError(f"the call to read the policy failed with exit status {result.status}")
    found = answer_of(result.output)
    info = found.get("policyInfo")
    stored = info.get("Policy") if isinstance(info, dict) else None
    if found.get("status") != "success" or not isinstance(info, dict) or not isinstance(stored, dict):
        raise WorkloadError("the answer for the policy is not policy information")
    return info.get("PolicyName") == name and found.get("policy", name) == name and normalised(stored) == normalised(document)


def kept_sign_in(stored: dict[str, Any] | None, user: str) -> str | None:
    """The password in the sign-in that OpenBao keeps, when that is the workload's and has the form of a password. Any other document is not used."""
    password = stored.get("password") if isinstance(stored, dict) and stored.get("user") == user else None
    return password if isinstance(password, str) and VALUE_FORM.fullmatch(password) else None


def differences(runner: Runner, audit: tuple[str, str], workload: Workload) -> list[str]:
    """What differs between the live state and the workload's account, read as the audit identity: one fixed phrase for each difference."""
    found: list[str] = []
    audit_user, audit_password = audit
    answer = runner(Call("audit", (audit_user, "admin", "policy", "info", ALIAS, workload.policy), audit_password + "\n"))
    matches = policy_matches(answer, workload.document, workload.policy)
    if matches is None:
        found.append("its policy is missing")
    elif not matches:
        found.append("its policy differs from the grants file")
    answer = audit_user_info(runner, audit_user, audit_password, workload.user)
    if error_code(answer) == NO_SUCH_USER:
        found.append("its user is missing")
        return found
    if answer.status != 0:
        raise WorkloadError(f"the call to read the user failed with exit status {answer.status}")
    status, held, groups = parse_user_info(answer.output, workload.user)
    if status != "enabled":
        found.append("its user is not enabled")
    if held != [workload.policy]:
        found.append("its user does not hold exactly its own policy")
    if groups:
        found.append("its user is in a group")
    return found


def write(runner: Runner, call: Call, what: str) -> None:
    result = runner(call)
    if result.status != 0:
        raise WorkloadError(f"the call to {what} failed with exit status {result.status}")


def removals_hold(runner: Runner, workload: Workload) -> None:
    """Read the user again with root's pair after its removals and refuse unless it holds no policy but its own and is in no group. A removal that the server
    acknowledged and did not apply stops the run before the user is given its policy or enabled."""
    answer = runner(Call("read", ("admin", "user", "info", ALIAS, workload.user)))
    if answer.status != 0:
        raise WorkloadError(f"the call to read the user failed with exit status {answer.status}")
    _, held, groups = parse_user_info(answer.output, workload.user)
    if any(other != workload.policy for other in held) or groups:
        raise WorkloadError(
            f"a removal from the user of {workload.name} was acknowledged but the user still holds another policy or a group: it is not given its policy "
            "or enabled"
        )


def root_policy(runner: Runner, workload: Workload) -> bool | None:
    return policy_matches(runner(Call("read", ("admin", "policy", "info", ALIAS, workload.policy))), workload.document, workload.policy)


def verify_before_enable(runner: Runner, workload: Workload) -> None:
    """Read back, as root, what a disabled account is about to be enabled with: its policy by its exact name with the grants file's document, and the user
    disabled, holding exactly that policy and in no group. Anything else raises with one fixed phrase for each difference, and the account stays disabled."""
    found: list[str] = []
    matches = root_policy(runner, workload)
    if matches is None:
        found.append("its policy is missing")
    elif not matches:
        found.append("its policy differs from the grants file")
    answer = runner(Call("read", ("admin", "user", "info", ALIAS, workload.user)))
    if answer.status != 0:
        raise WorkloadError(f"the call to read the user failed with exit status {answer.status}")
    status, held, groups = parse_user_info(answer.output, workload.user)
    if held != [workload.policy]:
        found.append("its user does not hold exactly its own policy")
    if groups:
        found.append("its user is in a group")
    if status != "disabled":
        found.append("its user is not disabled")
    if found:
        raise WorkloadError(
            f"a write was acknowledged but a read of {workload.name} before its user is enabled still differs from the grants file ({'; '.join(found)}): "
            "its user is not enabled"
        )


def disabled_read_back(runner: Runner, workload: Workload) -> tuple[str, list[str], list[str]]:
    """Read the user again after its disable and return its status, policies and groups; a read that fails or does not show it disabled raises before any
    policy or group of the account changes."""
    again = runner(Call("read", ("admin", "user", "info", ALIAS, workload.user)))
    if again.status != 0:
        raise WorkloadError(f"the call to read the user of {workload.name} after its disable failed with exit status {again.status}: nothing else is changed")
    status, held, groups = parse_user_info(again.output, workload.user)
    if status != "disabled":
        raise WorkloadError(
            f"the disabling of the user of {workload.name} was acknowledged but a read of it does not show it disabled: nothing else is changed"
        )
    return status, held, groups


def root_step(runner: Runner, workload: Workload) -> list[str]:
    """Make the workload's policy, user and attachment match with root's calls, and return what changed. The password goes to a user that is absent only.

    An account that does not match is changed only while it is disabled: a new user is disabled right after it is made, an enabled one is disabled first, and
    no policy is created, detached or attached before a read of the user shows it disabled. The removals of other policies and groups are read back before the
    user is given its policy, and the user is enabled last, only after its policy and its user read back as they must be (``verify_before_enable``), so a
    failure leaves it disabled."""
    actions: list[str] = []
    replaced = root_policy(runner, workload) is not True
    answer = runner(Call("read", ("admin", "user", "info", ALIAS, workload.user)))
    created = error_code(answer) == NO_SUCH_USER
    if created:
        actions.append(f"create the user of {workload.name}")
        write(runner, Call("user_add", (workload.user,), workload.password + "\n"), "create the user")
        status, held, groups = "enabled", list[str](), list[str]()
    elif answer.status != 0:
        raise WorkloadError(f"the call to read the user failed with exit status {answer.status}")
    else:
        status, held, groups = parse_user_info(answer.output, workload.user)
    if not replaced and status == "enabled" and held == [workload.policy] and not groups:
        return actions
    # Any status other than disabled (enabled, or a status this module does not know) is disabled and read back before a policy or group changes.
    if status != "disabled":
        actions.append(f"disable the user of {workload.name}")
        write(runner, Call("read", ("admin", "user", "disable", ALIAS, workload.user)), "disable the user")
        status, held, groups = disabled_read_back(runner, workload)
    if replaced:
        actions.append(f"create the policy of {workload.name}")
        write(runner, Call("policy_create", (workload.policy,), json.dumps(workload.document)), "create the policy")
    for other in held:
        if other != workload.policy:
            actions.append(f"detach a policy from the user of {workload.name}")
            write(runner, Call("read", ("admin", "policy", "detach", ALIAS, other, "--user", workload.user)), "detach a policy")
    for group in groups:
        actions.append(f"remove the user of {workload.name} from a group")
        write(runner, Call("read", ("admin", "group", "remove", ALIAS, group, workload.user)), "remove the user from a group")
    if any(other != workload.policy for other in held) or groups:
        removals_hold(runner, workload)
    if workload.policy not in held:
        actions.append(f"attach the policy to the user of {workload.name}")
        write(runner, Call("read", ("admin", "policy", "attach", ALIAS, workload.policy, "--user", workload.user)), "attach the policy")
    actions.append(f"enable the user of {workload.name}")
    verify_before_enable(runner, workload)
    write(runner, Call("read", ("admin", "user", "enable", ALIAS, workload.user)), "enable the user")
    return actions


def settle(runner: Runner, workload: Workload, *, repair: bool) -> list[str]:
    """Find the password of the workload's user that signs in and keep it in OpenBao. OpenBao's sign-in is tried first and the password file's next, and OpenBao
    is written with a pair only after that pair has signed in. When nothing signs in, the run refuses unless the owner approved the repair."""
    stored = workload.store.read()
    kept = kept_sign_in(stored, workload.user)
    candidates = ([kept] if kept else []) + ([workload.password] if workload.password != kept else [])
    working = next((password for password in candidates if signed_in(runner, workload.user, password)), None)
    if working is None:
        raise WorkloadError(
            f"the user of {workload.name} exists, but neither the sign-in that OpenBao keeps nor the password file signs in: no password is changed. "
            f"To set the password file's value on the user, the owner approves it with {APPROVAL}"
        )
    if working != kept:
        workload.store.write(workload.user, working)
        # An acknowledged write is done only when OpenBao gives the same sign-in back.
        if kept_sign_in(workload.store.read(), workload.user) != working:
            raise WorkloadError(
                f"OpenBao acknowledged the sign-in of {workload.name}, but a read of it does not give it back: the bootstrap marker is not written"
            )
        return [f"write the sign-in of {workload.name} to OpenBao"]
    return []


def reconcile(
    runner: Runner,
    marker: Any,
    pending: Any,
    workloads: list[Workload],
    audit: tuple[str, str],
    *,
    repair: bool,
    check_only: bool,
) -> list[str]:
    """Return what changed (or, in a check run, what would). A first bootstrap that the stack step recorded (``pending``) and that has not ended, and an
    approved repair, use root; every other run only reads. A repair writes no record, so a repair that stops gives the next run no root. The record of the first
    bootstrap is removed after the marker of the end is written."""
    done = marker.present()
    # The record is read on every run but a repair, so a file that it does not trust stops the run also after the marker exists.
    first = False if repair else pending.present()
    root_allowed = repair or (not done and first)
    actions: list[str] = []
    if not root_allowed:
        problems = [f"{workload.name}: {line}" for workload in workloads for line in differences(runner, audit, workload)]
        if problems:
            raise WorkloadError(
                "the live AIStor state differs from the workload grants ("
                + "; ".join(problems)
                + f"): no call is made as root. The owner approves a repair of the workload accounts with {APPROVAL}"
            )
        for workload in workloads:
            if not signed_in(runner, workload.user, kept_sign_in(workload.store.read(), workload.user) or ""):
                raise WorkloadError(
                    f"the sign-in that OpenBao keeps for {workload.name} does not sign in: the owner approves a repair of the workload accounts with {APPROVAL}"
                )
        return []
    for workload in workloads:
        actions.extend(root_step(runner, workload) if not check_only else [f"check {workload.name}"])
    if not check_only:
        # A write that the server acknowledged is trusted only after the live state is read again as the audit identity.
        drift = [f"{workload.name}: {line}" for workload in workloads for line in differences(runner, audit, workload)]
        if drift:
            raise WorkloadError("a write was acknowledged but the live AIStor state still differs from the workload grants (" + "; ".join(drift) + ")")
        for workload in workloads:
            actions.extend(settle(runner, workload, repair=repair))
        marker.write()
        pending.remove()
    return actions


class Marker:
    """A root-only file of the module's user, mode 0400, no secret: the marker that ends the first bootstrap of the workload users on a host, or the mark that
    says a bootstrap began and did not end."""

    def __init__(self, path: str, text: str = MARKER_TEXT) -> None:
        self.path, self.text = Path(path), text

    def present(self) -> bool:
        try:
            status = os.lstat(self.path)
        except FileNotFoundError:
            return False
        except OSError as error:
            raise WorkloadError(f"the bootstrap marker cannot be looked at: {error.strerror}") from None
        if not stat.S_ISREG(status.st_mode) or stat.S_IMODE(status.st_mode) != 0o400 or status.st_uid != os.geteuid():
            raise WorkloadError(
                "a bootstrap marker is not a plain file of the deploy's user with mode 0400, so it is not trusted: look at it and remove it by hand"
            )
        return True

    def write(self) -> None:
        if self.present():
            return
        try:
            write_private_file(self.path, self.text, replace=False, owner=(os.geteuid(), os.getegid()))
        except FileExistsError:
            return
        except (SecretFileError, OSError) as error:
            raise WorkloadError(f"the bootstrap marker cannot be written: {error}") from None

    def remove(self) -> None:
        if not self.present():
            return
        try:
            self.path.unlink()
        except OSError as error:
            raise WorkloadError(f"the bootstrap marker cannot be removed: {error.strerror}") from None


class FirstBootstrapRecord:
    """The stack step's record of a first bootstrap (``FIRST_BOOTSTRAP_TEXT`` at its own path), and the earlier release's ``aistor.workloads.pending``, which a
    repair wrote as well and so is no authority: while that file is there, ``present`` refuses, and ``remove`` (at the end of a bootstrap or an approved repair)
    removes both."""

    def __init__(self, record_path: str, legacy_path: str) -> None:
        self.record, self.legacy = Marker(record_path, FIRST_BOOTSTRAP_TEXT), Marker(legacy_path, PENDING_TEXT)

    def present(self) -> bool:
        if self.legacy.present():
            raise WorkloadError(
                "the host has aistor.workloads.pending of an earlier release, which a repair wrote too, so it is no record of a first bootstrap: no call is "
                f"made as root. The owner approves a repair of the workload accounts with {APPROVAL}, which removes it"
            )
        if not self.record.present():
            return False
        try:
            text = self.record.path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            text = None
        if text != FIRST_BOOTSTRAP_TEXT:
            raise WorkloadError(
                "the record of a first bootstrap does not hold the text that the stack step writes, so it is not trusted: look at it and remove it by hand"
            )
        return True

    def remove(self) -> None:
        self.record.remove()
        self.legacy.remove()


class OpenBaoStore:
    """One workload's sign-in at one OpenBao path, read and written as one AppRole whose secret ID is in a root-only file. Failures are fixed messages."""

    def __init__(self, client: OpenBaoClient, role: str, secret_id_file: str, path: str) -> None:
        self.client, self.role, self.secret_id_file, self.path = client, role, secret_id_file, path

    def login(self) -> str:
        try:
            with open(self.secret_id_file, encoding="utf-8") as handle:
                secret_id = handle.read().rstrip("\n")
        except OSError as error:
            raise WorkloadError(f"the OpenBao secret ID file cannot be read: {error.strerror}") from None
        try:
            return self.client.login(self.role, secret_id)
        except OpenBaoError as error:
            raise WorkloadError(str(error)) from None

    def read(self) -> dict[str, Any] | None:
        try:
            return self.client.read(self.login(), self.path)
        except OpenBaoError as error:
            raise WorkloadError(str(error)) from None

    def write(self, user: str, password: str) -> None:
        try:
            self.client.write(self.login(), self.path, {"user": user, "password": password})
        except OpenBaoError as error:
            raise WorkloadError(str(error)) from None


def read_password(path: str, what: str) -> str:
    try:
        with open(path, encoding="utf-8") as handle:
            return handle.read().rstrip("\n")
    except OSError as error:
        raise WorkloadError(f"the {what} password file cannot be read: {error.strerror}") from None


def read_audit(store: OpenBaoStore, user: str) -> tuple[str, str]:
    stored = store.read()
    password = kept_sign_in(stored, user)
    if password is None:
        raise WorkloadError("OpenBao holds no sign-in of the audit identity: run the project user's step first")
    return user, password


def build_workloads(
    grants_text: str, bucket: str, password_directory: str, store_for: Callable[[str], Any], password_of: Callable[[str, str], str] = read_password
) -> list[Workload]:
    try:
        access = load_grants(grants_text)
        return [
            Workload(
                name,
                user_name(name),
                policy_name(name),
                policy_document(bucket, entry),
                password_of(f"{password_directory}/workload_{name}_password", f"{name} workload's"),
                store_for(name),
            )
            for name, entry in sorted(access.items())
        ]
    except GrantsError as error:
        raise WorkloadError(str(error)) from None


def module_runner(module: AnsibleModule, compose: list[str], service: str) -> Runner:
    def run(call: Call) -> Result:
        status, output, _ = module.run_command(command_line(compose, service, call), data=call.stdin, check_rc=False, binary_data=False)
        return Result(status, output)

    return run


def main() -> None:
    module = AnsibleModule(
        argument_spec={
            "compose_command": {"type": "list", "elements": "str", "required": True},
            "service": {"type": "str", "required": True},
            "grants_file": {"type": "path", "required": True},
            "bucket": {"type": "str", "required": True},
            "password_directory": {"type": "path", "required": True},
            "audit_user": {"type": "str", "required": True},
            "audit_openbao_path": {"type": "str", "required": True},
            "workload_openbao_path": {"type": "str", "required": True},
            "marker_file": {"type": "path", "required": True},
            "first_bootstrap_record_file": {"type": "path", "required": True},
            "legacy_pending_marker_file": {"type": "path", "required": True},
            "openbao_address": {"type": "str", "required": True},
            "openbao_role": {"type": "str", "default": "bootstrap"},
            "openbao_secret_id_file": {"type": "path", "required": True},
            "repair": {"type": "bool", "default": False},
        },
        supports_check_mode=True,
    )
    params = module.params
    try:
        try:
            client = OpenBaoClient(params["openbao_address"])
        except OpenBaoError as error:
            raise WorkloadError(str(error)) from None

        def store_at(path: str) -> OpenBaoStore:
            return OpenBaoStore(client, params["openbao_role"], params["openbao_secret_id_file"], path)

        try:
            grants_text = Path(params["grants_file"]).read_text()
        except OSError as error:
            raise WorkloadError(f"the workload grants file cannot be read: {error.strerror}") from None
        workloads = build_workloads(
            grants_text, params["bucket"], params["password_directory"], lambda name: store_at(f"{params['workload_openbao_path']}/{name}")
        )
        audit = read_audit(store_at(params["audit_openbao_path"]), params["audit_user"])
        actions = reconcile(
            module_runner(module, list(params["compose_command"]), params["service"]),
            Marker(params["marker_file"]),
            FirstBootstrapRecord(params["first_bootstrap_record_file"], params["legacy_pending_marker_file"]),
            workloads,
            audit,
            repair=bool(params["repair"]),
            check_only=module.check_mode,
        )
        module.exit_json(changed=bool(actions), actions=actions)
    except WorkloadError as error:
        module.fail_json(msg=str(error))


if __name__ == "__main__":
    main()

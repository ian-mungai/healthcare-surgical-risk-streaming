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
notice that names the first workload that differs; the task hides the message that names each difference.
THE SIGN-IN. A licensed server of the pinned image refuses the sign-in call (AssumeRole) at HTTP 403 with the code ``AccessDenied`` in every case,
and the message alone tells the cases apart (read there on Dec 26 2026; ``STS_REFUSAL``). The step takes a refusal only as that whole answer: a wrong
password does not sign in, so the step tries the next password or stops with the notice of its run; a user that is not there and a disabled user each stop the
step with a notice of their own (``ABSENT``, ``DISABLED``), since no password can be judged there. Every other answer, the ``AccessDenied`` of an offline server
or of one without a licence included, is a failure and never a reason to use root. No run sets the password of a user that is there.

WHAT THE ROOT STEP WRITES. No run of the step takes a policy or a group away from an account, and none writes a policy's document while another user
or a group holds that policy. Before its first write the step looks at every workload account (``look``) and stops with a fixed message (``FOREIGN``)
when a user holds a policy that is not its own or is in a group, whatever its status, and with another (``SHARED``) when a policy that it would write
is held by a user that is not the workload's own or by a group (``holders``: ``mc admin policy entities --policy``, in the form that the project
user's module declares). Then, for each workload, it writes the policy where that is absent or differs and reads it back, creates a user that is
absent or enables one that is disabled, and attaches the policy last (``root_step``). Each kind of write has one function that makes the call
(``write_policy``, ``add_user``, ``enable_user``, ``attach_policy``), and that function makes its own reads right before the call: who holds the
policy's name, whether the policy exists or not; the server's own answer that the user does not exist; a user that holds nothing foreign beside a
policy that reads back. The status of a user that the server found is one of its two words (``STATUS_WORDS``); a user that is not there has none. The
task hides the step's messages and shows only ``notice``: one of the fixed texts of ``NOTICES`` with the name of a workload of the grants file
(``Refusal``). A notice says what an answer showed and what the owner does next, and never what the run wrote: the same check may stop a run before its
first write and after many. Why a step that stops at any point leaves each user with what it had or with exactly its own policy:
1. It removes nothing, so no deny goes while an allow stays.
2. The one document that it writes is the workload's own policy, which no other user and no group holds, so nobody else's rights change.
3. The workload's user holds no policy but its own and is in no group, so after that write it has nothing or exactly the grants file's document.
4. An enable follows the read back of that document and an attach is the last write, so each gives nothing or exactly the workload's own policy.
5. Not covered: a group that the user's answer does not show. This module keeps no record of groups, so an enable or an attach then adds to what that
   group gives.
The pinned server answers a policy attach for a disabled user as for a user that does not exist, so the step never disables a user.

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

from ansible.module_utils.aistor_workload_grants import WORKLOAD_NAME, GrantsError, load_grants, policy_document, policy_name, user_name
from ansible.module_utils.basic import AnsibleModule
from ansible.module_utils.exact_framing import strict_json
from ansible.module_utils.openbao_client import OpenBaoClient, OpenBaoError
from ansible.module_utils.reply_schema import Choice, Either, ListOf, Nothing, Record, ReplyError, Text, accepted_json
from ansible.module_utils.secret_files import SecretFileError, write_private_file
from ansible.module_utils.sts_session import FIELDS, SessionError, checked_session
from ansible.module_utils.whole_xml import parsed_reply

ALIAS = "aistor"
VALUE_FORM = re.compile(r"[A-Za-z0-9_-]{16,128}")
GROUP_NAME = re.compile(r"[A-Za-z0-9_.-]{1,64}")
NO_SUCH_USER = "XMinioAdminNoSuchUser"
NO_SUCH_POLICY = "XMinioAdminNoSuchPolicy"
# The whole refusal of the sign-in call (AssumeRole) by a licensed server of the pinned image, at HTTP 403, read there on Dec 26 2026: the code is
# ``AccessDenied`` in every case, and the message alone tells a wrong password, a user that is not there and a disabled user apart. A server without a
# licence answers in another form, which is not a refusal of the key.
STS_REFUSAL = re.compile(
    r'<\?xml version="1\.0" encoding="UTF-8"\?>\n<ErrorResponse xmlns="https://sts\.amazonaws\.com/doc/2011-06-15/"><Error><Type></Type>'
    r"<Code>AccessDenied</Code><Message>([^<>&]{1,200})</Message></Error><RequestId>[0-9A-F]{16}</RequestId></ErrorResponse>"
)
STS_BAD_SIGNATURE = "The request signature we calculated does not match the signature you provided. Check your key and signing method."
STS_NO_USER = "The Access Key Id you provided does not exist in our records."
STS_DISABLED = "Your account is disabled; please contact your administrator."
STS_PATH = ("AssumeRoleResponse", "AssumeRoleResult", "Credentials")
HTTP_STATUS = re.compile(r"[0-9]{3}")
EMPTY_BODY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
APPROVAL = "--aistor-workload-repair on the one run of python -m scripts.infra.host up"
FOREIGN = (
    "the user of {name} holds a policy that is not its own or is in a group. No run of the step takes a policy or a group away from an account, so the step"
    " stopped. The owner looks at that account in AIStor and removes that user in AIStor by hand, then approves a repair of the workload"
    f" accounts with {APPROVAL}, which makes it again from its password file"
)
# The advice was read on a server of the pinned image (Dec 26 2026): a detach works for a user or a group that is enabled and is refused for one that is
# disabled; it works after an enable, and the removal of a disabled user ends its hold too. There, a policy name that does not exist has no holder (an
# attach to a missing name is refused, and so is the removal of a policy that a user or a group holds); the check is made in either case.
SHARED = (
    "the policy of {name} is not in AIStor with the grants file's document, and a user that is not the workload's own or a group holds its name. Writing"
    " it would change what that holder may do, so the step stopped. The owner looks at who holds that policy in AIStor and detaches it"
    " from each holder by hand (AIStor refuses the detach for a user or a group that is disabled: enable it first, or remove a disabled user), then"
    f" approves a repair of the workload accounts with {APPROVAL}"
)
NO_SIGN_IN = (
    "neither the sign-in that OpenBao keeps nor the password file signs in as the user of {name}. No run changes the password of a user that is there. The"
    f" owner removes that user in AIStor by hand, then approves a repair of the workload accounts with {APPROVAL}, which makes it again from its password file"
)
DIFFERS = (
    "the live AIStor state differs from the workload grants, first for {name}: no call is made as root. The owner approves a repair of the workload"
    f" accounts with {APPROVAL}"
)
KEPT_REFUSED = f"the sign-in that OpenBao keeps for {{name}} does not sign in: the owner approves a repair of the workload accounts with {APPROVAL}"
LEGACY_RECORD = (
    "the host has aistor.workloads.pending of an earlier release, which a repair wrote too, so it is no record of a first bootstrap: no call is made as"
    f" root. The owner approves a repair of the workload accounts with {APPROVAL}, which removes it"
)
DISABLED = (
    "the user of {name} is disabled in AIStor, so no password can be checked. The owner approves a repair of the workload"
    f" accounts with {APPROVAL}, which enables a user that holds no policy but its own and is in no group"
)
ABSENT = (
    "AIStor answered the sign-in that the user of {name} is not there. The owner approves a repair of the workload accounts with"
    f" {APPROVAL}, which makes a user that is not there from its password file"
)
NO_AUDIT = "OpenBao holds no sign-in of the audit identity: run the project user's step first"
# Every text that the task may show. ``Refusal`` fills one with the name of a workload of the grants file and with nothing else.
NOTICES = (FOREIGN, SHARED, NO_SIGN_IN, DIFFERS, KEPT_REFUSED, DISABLED, ABSENT, LEGACY_RECORD, NO_AUDIT)
# The two words that the server has for the status of a user that it found. A user that is not there has no status: the code says None.
STATUS_WORDS = ("enabled", "disabled")
# The whole answer of ``mc --json admin policy entities --policy <name>``, in the form that the project user's module declares (``aistor.policy_holders``): the
# result holds its time and no mapping when nobody holds the policy, and otherwise one mapping of that policy whose users and groups are each a list of
# names or null.
HOLDER_NAMES = Either((ListOf(Text(nonempty=True), empty=False), Nothing()))
HOLDERS = Record(
    required={
        "status": Choice(("success",)),
        "result": Record(
            required={"timestamp": Text(nonempty=True)},
            optional={"policyMappings": ListOf(Record(required={"policy": Text(nonempty=True), "users": HOLDER_NAMES, "groups": HOLDER_NAMES}), empty=False)},
        ),
    }
)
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
    """A name, a value or a call is not usable. The message names the call and its exit status and holds no output, no password and no root value. The
    task hides the message; ``notice``, when there is one, is fixed text that the task shows."""

    notice: str | None = None


class DisabledUser(WorkloadError):
    """The server answered the sign-in call that the user is disabled: no password can be judged."""


class AbsentUser(WorkloadError):
    """The server answered the sign-in call that the user is not there: no password can be judged."""


class Refusal(WorkloadError):
    """A refusal that tells the owner what to do next, and the only place that sets a notice. The notice is one of the module's fixed texts (``NOTICES``)
    filled with nothing but the name of a workload, which must have the form of a name of the grants file: no password, key, part of an answer or name
    that the server gave can reach it. ``detail`` is added to the hidden message alone. Any other text or name gives a fixed message and no notice."""

    def __init__(self, text: str, name: str | None = None, detail: str = "") -> None:
        fixed = text in NOTICES and ("{name}" in text) == (name is not None) and (name is None or WORKLOAD_NAME.fullmatch(name) is not None)
        shown = text.format(name=name) if fixed else "a refusal of the workload step has no fixed notice"
        super().__init__(shown + detail if fixed else shown)
        if fixed:
            self.notice = shown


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
    """A policy as text that does not depend on the order of its lists or on how one resource is written: AIStor may return a list in another order, and it
    returns the one resource that a statement names as text (as the grants file's document does for the bucket) as a list of that one."""

    def ordered(value: Any) -> Any:
        if isinstance(value, dict):
            return {key: ordered([item] if key == "Resource" and isinstance(item, str) else item) for key, item in sorted(value.items())}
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
    """The status, the policies and the groups of a user from the JSON of ``mc --json admin user info``. The status of a user that the server found is
    one of its two words (``STATUS_WORDS``). Any other form is refused."""
    document = answer_of(text)
    status, name, held, groups = document.get("userStatus"), document.get("accessKey"), document.get("policyName", ""), document.get("memberOf", [])
    if document.get("status") != "success" or status not in STATUS_WORDS or name != user or not isinstance(held, str) or not isinstance(groups, list):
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
    if not isinstance(names, list) or not isinstance(document.get("policyName", ""), str) or document.get("status") not in STATUS_WORDS:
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
    """Whether the key signs AIStor's STS ``AssumeRole``: a user that exists, is enabled and holds its policy. A refusal counts only as the whole known answer
    of a licensed server (``STS_REFUSAL``: the status 403, the document's form, the code and one of three messages): a wrong password is False, and a user that
    is not there raises ``AbsentUser`` and a disabled one ``DisabledUser``, since no password can be judged there. Every other answer raises, the
    ``AccessDenied`` of an offline server or of one without a licence included: the deploy never goes to root for it."""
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
    refusal = STS_REFUSAL.fullmatch(body) if code == "403" else None
    message = refusal.group(1) if refusal else None
    if message == STS_BAD_SIGNATURE:
        return False
    if message == STS_NO_USER:
        raise AbsentUser("the sign-in was answered that the user is not there")
    if message == STS_DISABLED:
        raise DisabledUser("the sign-in was answered that the user is disabled")
    raise WorkloadError(
        f"the sign-in was answered with HTTP status {code} and no known refusal of the key (AccessDenied, which an offline or unlicensed server also gives,"
        " included): the deploy does not use the root pair for it"
    )


def signs_in(runner: Runner, workload: Workload, password: str) -> bool:
    """``signed_in`` for a workload's user. A user that is disabled or not there stops the step with its own notice (``DISABLED``, ``ABSENT``)."""
    try:
        return signed_in(runner, workload.user, password)
    except DisabledUser:
        raise Refusal(DISABLED, workload.name) from None
    except AbsentUser:
        raise Refusal(ABSENT, workload.name) from None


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


def root_policy(runner: Runner, workload: Workload) -> bool | None:
    return policy_matches(runner(Call("read", ("admin", "policy", "info", ALIAS, workload.policy))), workload.document, workload.policy)


def created_read_back(runner: Runner, workload: Workload) -> None:
    """Read back the user that the step created and refuse unless it is enabled, holds no policy and is in no group: only such a user can do nothing before
    its policy is attached."""
    answer = runner(Call("read", ("admin", "user", "info", ALIAS, workload.user)))
    if answer.status != 0:
        raise WorkloadError(f"the call to read the user of {workload.name} after its create failed with exit status {answer.status}")
    status, held, groups = parse_user_info(answer.output, workload.user)
    if status != "enabled" or held or groups:
        raise WorkloadError(
            f"the user of {workload.name} that the step created does not read back enabled with no policy and no group: it is not given its policy"
        )


def parse_holders(text: str, policy: str) -> tuple[list[str], list[str]]:
    """The users and the groups of the whole answer of ``mc admin policy entities --policy``. The pinned server leaves the mapping out when nobody holds the
    policy. A mapping that is there must be the one of this policy and name somebody, and no name twice; anything else is not that answer."""
    try:
        mappings = accepted_json(HOLDERS, text)["result"].get("policyMappings")
    except ReplyError:
        raise WorkloadError("the answer for the holders of a policy is not in its documented form") from None
    if mappings is None:
        return [], []
    held, groups = mappings[0]["users"] or [], mappings[0]["groups"] or []
    names = [*held, *groups]
    if len(mappings) != 1 or mappings[0]["policy"] != policy or not names or len(set(held)) != len(held) or len(set(groups)) != len(groups):
        raise WorkloadError("the answer for the holders of a policy is not the whole answer for that policy")
    return held, groups


def holders(runner: Runner, policy: str) -> tuple[list[str], list[str]]:
    """The users and the groups that hold the policy, from root's ``mc --json admin policy entities --policy``."""
    answer = runner(Call("read", ("admin", "policy", "entities", ALIAS, "--policy", policy)))
    if answer.status != 0:
        raise WorkloadError(f"the call to read who holds a policy failed with exit status {answer.status}")
    return parse_holders(answer.output, policy)


def user_state(runner: Runner, workload: Workload) -> tuple[str, list[str]] | None:
    """Root's read of the workload's user, made now: None when the server answers in its own code that the user does not exist, and otherwise the user's
    status, one of the server's two words, and its policies. A user that holds a policy that is not its own or is in a group stops the step
    (``FOREIGN``), whatever its status."""
    answer = runner(Call("read", ("admin", "user", "info", ALIAS, workload.user)))
    if error_code(answer) == NO_SUCH_USER:
        return None
    if answer.status != 0:
        raise WorkloadError(f"the call to read the user failed with exit status {answer.status}")
    status, held, groups = parse_user_info(answer.output, workload.user)
    if groups or any(other != workload.policy for other in held):
        raise Refusal(FOREIGN, workload.name)
    return status, held


def stop_on_shared(runner: Runner, workload: Workload, held: list[str]) -> None:
    """Who holds the policy's name, read now, whether the policy exists or not: a user that is not the workload's own, or a group, stops the step
    (``SHARED``), since a write of the document would change what that holder may do. An answer that leaves out the workload's own user, which the
    user's answer showed holding the policy (``held``), is not whole and stops the step too."""
    named, grouped = holders(runner, workload.policy)
    if grouped or any(user != workload.user for user in named):
        raise Refusal(SHARED, workload.name)
    if workload.policy in held and workload.user not in named:
        raise WorkloadError(f"the answer for the holders of the policy of {workload.name} leaves out its own user, which holds it, so it is not whole")


def own_alone(runner: Runner, workload: Workload) -> str:
    """The status of the workload's user, once reads made now show that an enable or an attach can give it nothing but its own policy: the user is there,
    holds no policy that is not its own and is in no group (``user_state``), and the policy holds the grants file's document."""
    found = user_state(runner, workload)
    if found is None:
        raise WorkloadError(f"the user of {workload.name} is not there, so it is not enabled or given its policy")
    if root_policy(runner, workload) is not True:
        raise WorkloadError(f"the policy of {workload.name} does not hold the grants file's document, so its user is not enabled or given its policy")
    return found[0]


def look(runner: Runner, workload: Workload) -> tuple[bool | None, tuple[str, list[str]] | None]:
    """The read-only look at one workload account, with the checks that the writes make again right before their calls: whether its policy holds the
    grants file's document (None when it is absent), and its user's status and policies (``user_state``: None for a user that is not there). It stops
    the step when the user holds a policy that is not its own or is in a group, and when the policy would be written, because it is absent or differs,
    while a user that is not the workload's own, or a group, holds its name (``stop_on_shared``)."""
    matches = root_policy(runner, workload)
    found = user_state(runner, workload)
    if matches is not True:
        stop_on_shared(runner, workload, found[1] if found else [])
    return matches, found


def write_policy(runner: Runner, workload: Workload, held: list[str]) -> None:
    """The one function that writes a policy's document. It makes the call only after its own read of who holds the policy's name
    (``stop_on_shared``), and reads the document back."""
    stop_on_shared(runner, workload, held)
    write(runner, Call("policy_create", (workload.policy,), json.dumps(workload.document)), "create the policy")
    if root_policy(runner, workload) is not True:
        raise WorkloadError(
            f"the policy of {workload.name} was acknowledged but a read of it does not give back the grants file's document: its user is not created,"
            " enabled or given its policy"
        )


def add_user(runner: Runner, workload: Workload) -> None:
    """The one function that creates a user. It makes the call, which would set the password of a user that is there, only after its own read gave the
    server's answer, in the server's own code, that the user does not exist, and reads the user back (``created_read_back``)."""
    if error_code(runner(Call("read", ("admin", "user", "info", ALIAS, workload.user)))) != NO_SUCH_USER:
        raise WorkloadError(f"the server did not answer that the user of {workload.name} does not exist, so it is not created")
    write(runner, Call("user_add", (workload.user,), workload.password + "\n"), "create the user")
    created_read_back(runner, workload)


def enable_user(runner: Runner, workload: Workload) -> None:
    """The one function that enables a user. It makes the call only after its own reads (``own_alone``)."""
    own_alone(runner, workload)
    write(runner, Call("read", ("admin", "user", "enable", ALIAS, workload.user)), "enable the user")


def attach_policy(runner: Runner, workload: Workload) -> None:
    """The one function that attaches a policy: the workload's own, to its own user. It makes the call only after its own reads (``own_alone``) show
    the user enabled, which the pinned server needs for an attach."""
    if own_alone(runner, workload) != "enabled":
        raise WorkloadError(f"the user of {workload.name} is not enabled, so it is not given its policy")
    write(runner, Call("read", ("admin", "policy", "attach", ALIAS, workload.policy, "--user", workload.user)), "attach the policy")


def root_step(runner: Runner, workload: Workload) -> list[str]:
    """Make the workload's policy, user and attachment match with root's calls, and return what changed. The password goes to a user that is absent only.

    The step takes nothing away: a fresh look at the account (``look``) stops it before its first write to the account when the user holds a policy that
    is not its own or is in a group, or when the policy that it would write is held by another user or a group. Each write is made by the one function
    of its kind, which holds its own check. The policy gets the grants file's document where it is absent or differs, and that is read back. Only then is
    a user that is absent created (it reads back with no policy and no group) or one that is disabled enabled, and the policy is attached last."""
    actions: list[str] = []
    matches, found = look(runner, workload)
    held = found[1] if found else []
    if matches is True and found == ("enabled", [workload.policy]):
        return actions
    if matches is not True:
        actions.append(f"create the policy of {workload.name}")
        write_policy(runner, workload, held)
    if found is None:
        actions.append(f"create the user of {workload.name}")
        add_user(runner, workload)
    elif found[0] == "disabled":
        actions.append(f"enable the user of {workload.name}")
        enable_user(runner, workload)
    if workload.policy not in held:
        actions.append(f"attach the policy to the user of {workload.name}")
        attach_policy(runner, workload)
    return actions


def settle(runner: Runner, workload: Workload) -> list[str]:
    """Find the password of the workload's user that signs in and keep it in OpenBao. OpenBao's sign-in is tried first and the password file's next, and OpenBao
    is written with a pair only after that pair has signed in. When nothing signs in, the run refuses, an approved repair too: no run sets the password of
    a user that is there."""
    stored = workload.store.read()
    kept = kept_sign_in(stored, workload.user)
    candidates = ([kept] if kept else []) + ([workload.password] if workload.password != kept else [])
    working = next((password for password in candidates if signs_in(runner, workload, password)), None)
    if working is None:
        raise Refusal(NO_SIGN_IN, workload.name)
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
        problems = [(workload.name, line) for workload in workloads for line in differences(runner, audit, workload)]
        if problems:
            raise Refusal(DIFFERS, problems[0][0], " (" + "; ".join(f"{name}: {line}" for name, line in problems) + ")")
        for workload in workloads:
            if not signs_in(runner, workload, kept_sign_in(workload.store.read(), workload.user) or ""):
                raise Refusal(KEPT_REFUSED, workload.name)
        return []
    if not check_only:
        # Every account is looked at before the first write of the run, so one that stops the step stops it with nothing written.
        for workload in workloads:
            look(runner, workload)
    for workload in workloads:
        actions.extend(root_step(runner, workload) if not check_only else [f"check {workload.name}"])
    if not check_only:
        # A write that the server acknowledged is trusted only after the live state is read again as the audit identity.
        drift = [f"{workload.name}: {line}" for workload in workloads for line in differences(runner, audit, workload)]
        if drift:
            raise WorkloadError("a write was acknowledged but the live AIStor state still differs from the workload grants (" + "; ".join(drift) + ")")
        for workload in workloads:
            actions.extend(settle(runner, workload))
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
            raise Refusal(LEGACY_RECORD)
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
        raise Refusal(NO_AUDIT)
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
        # The task shows the notice and hides every other message: only ``Refusal`` fills it, with fixed text.
        module.fail_json(msg=str(error), **({"notice": error.notice} if error.notice is not None else {}))


if __name__ == "__main__":
    main()

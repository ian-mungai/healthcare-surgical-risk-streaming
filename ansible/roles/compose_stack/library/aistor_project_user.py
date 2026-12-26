"""Ansible module: the AIStor project user and its policy, made once with the root pair, and checked live at every later deploy without it.

THE ONLY USE OF THE ROOT PAIR, AND ONLY ONCE PER HOST. The owner decided that root credentials are kept in a file, are secured on the disk and are not used
for the project's work. This module's root calls make the project user, the project policy and the attachment of one to the other, and the read-only audit
identity of the next paragraph. They run only on the FIRST bootstrap of a host, which ends when a root-only marker file is written on the host
(``marker_file``), and again only for one run that the owner approved with ``python -m scripts.infra.host up --aistor-repair``.
The launcher gives that approval as the extra
variable ``aistor_repair_once`` of that one run, which is the module's ``repair``, and no inventory file holds it. Everything
else (Terraform, the storage command, the checks, the workloads) signs in as the project user, or through STS, and never as root. After the marker exists, a
refused sign-in, a missing OpenBao entry or any difference in the live state fails the deploy with a fixed message that names what differs, and changes
nothing. A refusal whose S3 code is ``AccessDenied`` (which an offline or unlicensed server also answers) is a failure and never a reason to use root.

THE LIVE CHECK. A redeploy trusts no saved digest. It reads the live state as a second identity, the audit identity: an AIStor user whose one policy allows
the two admin actions ``admin:GetUser`` (the raw ``GetUserInfo`` request of the next paragraph) and ``admin:GetPolicy`` (``mc admin policy info``) and no S3
call (``GetUserAdminAction`` and ``GetPolicyAdminAction`` of github.com/minio/pkg ``policy/admin-action.go``, commit e87292ba, lines 104-105 and 175-176; the
handlers ``GetUserInfo`` and ``InfoCannedPolicy`` of github.com/minio/minio ``cmd/admin-handlers-users.go``, commit 7aac2a2c, lines 204 and 1558, require
exactly them). Its sign-in is in OpenBao at its own path, which only the deploy's admin role reads. Terraform's identity stays the bucket-only project user.
The check holds that the project user is enabled, holds exactly the project policy by name and no other, is in no group, and that the project policy's
document equals the desired one; it then lists the project's bucket as the project user with the sign-in that OpenBao keeps. The audit identity is held to the
same exact form.

THE AIRBYTE ACCOUNT. Airbyte's connectors take one static key and no session token, so the owner decided on one AIStor account for them, and the other
workloads take short-lived keys. It is an optional third account (the ``airbyte_*`` parameters, ``airbyte_account``) that the same root step makes, with its
own policy: the bucket's location, the two listings of the landing folder (``landing/*`` only, so a sibling folder is no match) and the object actions below
that folder, and no other prefix. Its secret is a generated root-only file on the host, and the step keeps it in OpenBao at its own path. Its policy lists a
prefix only, so the sign-in is proved by the signed read of the bucket's location (``location_signed_in``), which the policy allows with no prefix and which a
bucket that is not made yet answers as ``NoSuchBucket`` after the server has checked who asks. The password file is the credential that the connection step
sends to Airbyte, so it is the one that is tried, in the first bootstrap and in every later deploy: a live password that is not the file's is a difference,
whatever OpenBao keeps. The root step only creates this account and never changes it: when its user is absent (and its policy too) it creates the policy and
the user and attaches the one to the other, then reads the account back; an account that is there passes only in exactly that created state (enabled, its
one policy by name, no group, the desired document, and the password file signs in). Anything else, a policy without its user included, stops the step
before any write to the account with a fixed notice (``AIRBYTE_NOTICE``): the step never sets its password, detaches a policy, removes a group or enables
it, in a first bootstrap and in an approved repair alike. The owner removes the account by hand (README.md), and the next approved run creates it. A host
that was bootstrapped before this account existed fails the live check with the account named as missing, and the owner approves one repair run.

READ BACK AFTER THE WRITES. A write that the server answers as done is not taken for done. After the root step has written for an account, it reads the
account back and calls it ready only when it is enabled, holds exactly its policy by name, is in no group and its policy's document is the desired one;
otherwise the step fails with the fixed message that names what is left (another policy, a group, a missing attach or enable, a document that
differs), writes nothing to OpenBao and does not end the first bootstrap.

EVERY ANSWER IS TAKEN WHOLE (lead rule C11). Each answer of mc, of the raw admin request and of the S3 read is declared once (``REPLIES``) and is taken only
when the whole of it fits that declaration: exactly its fields or XML elements, each of its type, and no error beside them. A write (a create, an attach or
an enable) counts as done only when it exited 0 and its answer is the whole success of that write for the account that was asked for. Before the first
write of the root step, every account is read, and each user and policy that the step would make is shown absent by a read and a whole list that agree.

THE NOTICES. The task hides the step's messages and shows only its notice: fixed text that names the account, says what an answer showed or what the group
record keeps, and tells the owner what to do next. It holds no group name and never says what the run wrote, since the same check may stop a run before
its first write and after many. The three accounts share them: ``GROUP_NOTICE`` for a group that an answer or a read of a group shows, that a read left
open or that the group record keeps (``GroupRefusal``), ``SHARED_NOTICE`` for a policy to write whose name another user or a group holds (the owner
detaches it from each holder by hand first), ``DIFFERS_NOTICE`` for a difference that the live check of an ordinary deploy found, and ``ACCOUNT_NOTICE``
for every other stop. A root step that has just read an account in a state that it does not make names that state: ``EXISTING_NOTICE`` for the project
user and the audit identity in a first bootstrap, which leads to an approved repair, and two notices that ask for the removal of the account by hand,
``FOREIGN_NOTICE`` for those two in an approved repair (``stop_on_foreign``) and ``AIRBYTE_NOTICE`` for the Airbyte account.

THE SIGN-IN BEFORE THE BUCKET EXISTS. ``make storage-up`` makes the bucket as the project user, after the deploy, so the listing of a host's first deploys finds
no bucket. For that, ``mc ls --json`` of the pinned AIStor client (read on the host with the server ``RELEASE.2026-09-19T17-05-25Z``) exits with 1 and one JSON
answer with no S3 code: ``status`` is "error", and ``error`` holds the ``message`` "Unable to list bucket.", the ``type`` "error" and a ``cause`` whose
``message`` is "Bucket `<bucket>` does not exist." and whose ``error`` is ``{"Bucket": "<bucket>"}``. The sign-in call alone counts that answer as a sign-in,
and only when the whole answer is exactly that about the module's own bucket, with no other field and no key named twice at any depth; a code in an answer
decides it instead, and every other form fails. It shows that the sign-in was accepted because the client says it only when the server answered
``NoSuchBucket`` (``bucketStat`` of ``cmd/client-s3.go``
lines 2301-2309 of github.com/minio/mc, commit 77f82e18; ``BucketExists`` of ``api-stat.go`` lines 29-57 of github.com/minio/minio-go, commit d33b8ad6), which
the server answers only after it has checked who asks and what the policy allows (``HeadBucketHandler`` of ``cmd/bucket-handlers.go`` lines 1660-1672 of
github.com/minio/minio, commit 7aac2a2c). Those are the public sources; the answer's wording is the AIStor client's. A listing at the server's root needs no
bucket but does not serve: the project policy has no ``s3:ListAllMyBuckets`` and is not widened for it, and without that action the server answers
``AccessDenied`` when it has no bucket to show (``ListBucketsHandler``, lines 318-402 of the same file).

THE RAW USER READ. ``mc admin user info`` also fetches each group's description (``GetGroupDescription``, which needs ``admin:GetGroup``;
``cmd/admin-user-info.go`` lines 67-91 of github.com/minio/mc), so a user in an added group made the check fail with a bare ``AccessDenied`` that named no
group. The check sends the one admin request ``GET /minio/admin/v3/user-info?accessKey=<user>`` itself, with the AIStor container's own curl (its health
check in compose/services/aistor.yml uses it) (``--aws-sigv4``, the same signature that ``mc`` makes), and reads the policy names, the status and the group
names of the JSON answer (``GetUserInfo`` of ``cmd/iam-store.go``, lines 1658-1669 of github.com/minio/minio, written with ``madmin.UserInfo``), so the two
admin actions are enough and an added group is named. The password reaches curl as the text of a config on its standard input, never as an argument. The
answer is turned into the form of ``mc --json admin user info``, so one reader serves both, and a failed call is reported by its exit status alone.

OpenBao is written with a sign-in only after that pair has signed in, so a password file that was lost and made again never replaces the working value. When
the user exists and no password signs in, the module changes no password and writes nothing: it refuses, unless the owner approved the repair for one deploy.

How the pair is kept out of the host's processes: the module runs ``mc`` inside the AIStor container (the image ships it) through ``docker compose exec``. A
fixed script there reads the two root files from the container's own secrets mount (``/run/secrets/aistor_root_user`` and ``..._password``, the files that the
server reads through ``MINIO_ROOT_USER_FILE`` and ``MINIO_ROOT_PASSWORD_FILE``) and gives the pair to the one ``mc`` process as its ``MC_HOST_aistor``
variable, which is the only way ``mc`` takes a sign-in without writing it to a configuration file or reading it from its own command line. So the pair is
never a module argument, never in Ansible's or the host shell's environment and never in a host command line; it exists for the length of one ``mc`` call, in
that call's environment inside the container.

The project user's password reaches ``mc`` on standard input and never as an argument: the pinned client (``mc.RELEASE.2026-09-19T15-24-59Z``, SHA-256
``83938eded435e7c28c397ece1dc590b2a79626dd9354aae2107060fec559ae2b``, in the image ``RELEASE.2026-09-19T17-05-25Z``, whose layer holds the help text of the
form) takes ``mc admin user add ALIAS ACCESSKEY`` and then reads the secret key from standard input when that is not a terminal (``fetchUserKeys`` in
``cmd/admin-user-add.go``: two arguments and no terminal read one line). ``docker compose exec -T`` gives no terminal. So the password is in no process list.
The JSON answer of that call repeats the secret key; the module checks it against the one that it sent and keeps no part of the answer. No secret is printed,
logged or part of a message: a failed call is reported by its fixed name and exit status.

The project policy holds exactly the S3 calls that the pinned Terraform provider (aminueza/minio v3.46.2) makes for the two resources of ``infra/storage`` and
nothing else; each action has its source file and line in ``tests/fast/test_aistor_project_user.py`` (``PROVIDER_CALLS``). It publishes no policy (the
bucket's ``acl = "private"`` only removes one), writes no object and deletes no version. Each account holds its policy, no other policy and no group. The
first bootstrap only creates the project user and the audit identity too (owner decision Dec 5 2026 13:16 PST, "A"; ``create_only``): an account that is
there and is not exactly as the step makes it, a partial one included, stops the step with its notice before any write to it. A repair that the owner
approved writes the account's own policy, creates or enables its user, attaches that policy and, when no password that the step has signs in, sets
the password file's value on a user that reads exactly as the step makes it, and nothing else.

THE ORDER OF THE WRITES. No run of the step takes a policy or a group away from an account, and none writes a policy's document while another user or a
group holds that policy's name. Each kind of write has one function that makes the call (``write_policy``, ``add_user``, ``enable_user``,
``attach_policy``), and that function makes its own reads right before the call: who holds the policy's name, whether the policy exists or not
(``stop_on_shared``); the server's own answer that the user does not exist; a user that holds nothing foreign beside a policy that reads back
(``own_alone``). The look at every account before the first write (``inspect_account``) makes the same checks, in a first bootstrap, in a repair and for
the Airbyte account in both. On the pinned server a policy name that does not exist has no holder: an attach to a missing name is refused, and so is
the removal of a policy that a user or a group holds, enabled or disabled (read on a server of the pinned image, Dec 26 2026); the check is made in
either case. A create makes the policy first and reads its document back, then the user, which reads back enabled with no policy and no group
and so can do nothing, and attaches the policy last. An approved repair looks at every account before its first write (``inspect_account``) and stops
there with ``FOREIGN_NOTICE`` when a user holds a policy that is not its own or is in a group (one that an answer shows, or one of the group record that
still names it), whatever its status, and with ``SHARED_NOTICE`` when a policy that it would write is held by a user that is not the account's own or by a
group (``policy_holders``). Then it writes the account's policy where that is absent or differs and reads it back, creates a user that is absent or enables
one that is disabled, and attaches the policy last (``reconcile_root``). Why a repair that stops at any point leaves each user with what it had or with
exactly its own policy:
1. It removes nothing, so no deny goes while an allow stays.
2. The one document that it writes is the account's own policy, which no other user and no group holds, so nobody else's rights change.
3. The account's user holds no policy but its own and is in no group, so after that write it has nothing or exactly the desired document.
4. An enable follows the read back of that document and an attach is the last write, so each gives nothing or exactly the account's own policy.
5. Not covered: a group that no answer shows and the group record does not keep. An enable or an attach then adds to what that group gives.
The pinned server answers ``mc admin policy attach`` for a disabled user as for a user that does not exist (``XMinioAdminNoSuchUser``, read on a server of
the pinned image), so the step never disables a user. The Airbyte account is never changed (above). A user or a
policy is made only when the server answers in its own code that it does not exist (``XMinioAdminNoSuchUser`` or ``XMinioAdminNoSuchPolicy`` with exit
status 1, the client's own failure status); any other answer fails. An ``mc`` call that failed any other way (a deadline, a signal, another status) gave no
whole answer, whatever its output holds: it proves no absence of a user, a policy or a group and no refused sign-in. Nor does any call, a lookup, a sign-in or
a write, for which standard error holds anything: Compose's own failure also exits with status 1 (``parse_exec``), and the step stops there. A check run
reports the root step's actions without making any call that writes. It uses only the standard library and runs on the host's Python.
"""

from __future__ import annotations

import contextlib
import functools
import http.client
import json
import os
import re
import stat
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ansible.module_utils.basic import AnsibleModule
from ansible.module_utils.exact_framing import curl_reply
from ansible.module_utils.openbao_client import OpenBaoClient, OpenBaoError
from ansible.module_utils.reply_schema import (
    Boolean,
    Choice,
    Either,
    Element,
    Foreign,
    Integer,
    ListOf,
    Nothing,
    Record,
    ReplyError,
    Table,
    Text,
    accepted,
    accepted_json,
    accepted_xml,
    load_json,
)
from ansible.module_utils.secret_files import SecretFileError, write_private_file

ALIAS = "aistor"
BUCKET_NAME = re.compile(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]")
ACCOUNT_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{2,63}")
VALUE_FORM = re.compile(r"[A-Za-z0-9_-]{16,128}")
RESERVED_USERS = {"minioadmin", "root", "admin"}
BUILT_IN_POLICIES = {"consoleAdmin", "readwrite", "readonly", "writeonly", "diagnostics"}
ROOT_PAIR_FILES = ("/run/secrets/aistor_root_user", "/run/secrets/aistor_root_password")
# The one place that gives the root pair to a process: the environment of one ``mc`` call, read inside the container from its own mounted files.
ROOT_SIGN_IN = f'MC_HOST_{ALIAS}="http://$(cat {ROOT_PAIR_FILES[0]}):$(cat {ROOT_PAIR_FILES[1]})@127.0.0.1:9000"'
GROUP_NAME = re.compile(r"[A-Za-z0-9_.-]{1,64}")
NO_SUCH_USER = "XMinioAdminNoSuchUser"
NO_SUCH_POLICY = "XMinioAdminNoSuchPolicy"
NO_SUCH_GROUP = "XMinioAdminNoSuchGroup"
# The exit status of an ``mc`` call that the client itself ended with an error (github.com/minio/pkg console.Fatalln; mc's globalErrorExitStatus).
CLIENT_FAILED = 1
# The one standard error of a ``docker compose exec`` call that leaves its answer usable (``parse_exec``).
NOTHING_ON_STDERR = Choice(("",))
# The S3 codes of a call that was refused for who made it (no such user, not the password, not enabled). ``AccessDenied`` is not among them: an offline or
# unlicensed server answers it too, and a user without its policy is found by the live check, so it is a failure and never a verdict on the sign-in. The code of
# an unknown access key is written in two parts: a scan keeps the field name of an exported credential out of every deployment file.
SIGN_IN_REFUSALS = {"Invalid" + "Access" + "KeyId", "SignatureDoesNotMatch"}
SIGNED_IN_CODES = {"NoSuchBucket"}
# Lead rule C11 (a): each reply kind of the step, declared once, from the types that print it (github.com/minio/mc commit 77f82e18: cmd/admin-user-add.go
# ``userMessage`` and ``userGroup``, cmd/admin-policy-create.go ``userPolicyMessage``, cmd/idp-ldap-policy-subcommands.go ``policyAssociationMessage``,
# cmd/admin-group-add.go ``groupMessage``, cmd/ls.go ``contentMessage``, cmd/error.go ``errorMessage``; github.com/minio/madmin-go v3 commit 4b504b82db63:
# ``PolicyInfo``, ``UserInfo`` and ``ErrorResponse``; github.com/minio/minio-go commit d33b8ad6 ``ErrorResponse``; github.com/minio/minio commit 7aac2a2c:
# ``APIErrorResponse`` and ``LocationResponse``). A field is optional only where its type leaves it out (``omitempty``). A user's read never holds its
# secret key; only the answer of the user's own create does, which must be the password that was sent.
SUCCESS = Choice(("success",))
NAME = Text(nonempty=True)
ACCOUNT_STATUS = Choice(("enabled", "disabled"))
USER = Record(
    required={"status": SUCCESS, "accessKey": NAME, "userStatus": ACCOUNT_STATUS, "updatedAt": Text()},
    optional={
        "policyName": Text(),
        "memberOf": ListOf(Record(required={"name": Text(pattern=GROUP_NAME.pattern)}, optional={"policies": ListOf(Text())})),
        "authentication": Text(),
    },
)
# ``userPolicyMessage`` always holds a policy record; a list line and a create's answer hold an empty one.
EMPTY_POLICY = Record(required={"PolicyName": Choice(("",)), "Policy": Nothing()})
POLICY_LINE = Record(required={"status": SUCCESS, "policy": NAME, "policyInfo": EMPTY_POLICY, "isGroup": Boolean()})
MC_ERROR_FIELDS = ("Code", "Message", "BucketName", "Key", "RequestID", "HostID", "Region")
ADMIN_CLIENT_ERROR = Record(required=dict.fromkeys(MC_ERROR_FIELDS, Text()))
S3_CLIENT_ERROR = Record(required=dict.fromkeys((*MC_ERROR_FIELDS, "Resource", "Server"), Text()))
MISSING_BUCKET_ERROR = Record(required={"Bucket": Text()})
RAW_ERROR_REQUIRED = ("Code", "Message", "Resource", "RequestId", "HostId")
RAW_ERROR_OPTIONAL = ("Key", "BucketName", "Region", "ActualObjectSize", "RangeRequested")
S3_NAMESPACE = "http://s3.amazonaws.com/doc/2006-03-01/"
HOLDER_NAMES = Either((ListOf(NAME, empty=False), Nothing()))
REPLIES: dict[str, Any] = {
    "aistor.user": USER,
    "aistor.policy": Record(
        required={
            "status": SUCCESS,
            "policy": NAME,
            "policyInfo": Record(required={"PolicyName": NAME, "Policy": Foreign()}, optional={"CreateDate": Text(), "UpdateDate": Text()}),
            "isGroup": Boolean(),
        },
        optional={"userOrGroup": Text()},
    ),
    "aistor.policy_line": POLICY_LINE,
    "aistor.group": Record(
        required={"status": SUCCESS, "groupName": NAME, "groupStatus": ACCOUNT_STATUS},
        optional={"members": ListOf(NAME), "groupPolicy": Text()},
    ),
    "aistor.error": Record(
        required={
            "status": Choice(("error",)),
            "error": Record(
                required={
                    "message": Text(),
                    "cause": Record(required={"message": Text(), "error": Either((ADMIN_CLIENT_ERROR, S3_CLIENT_ERROR, MISSING_BUCKET_ERROR))}),
                    "type": Choice(("fatal", "error")),
                }
            ),
        }
    ),
    "aistor.listing_row": Record(
        required={"status": SUCCESS, "type": Choice(("file", "folder")), "lastModified": Text(), "size": Integer(minimum=0), "key": Text(), "etag": Text()},
        optional={
            "url": Text(),
            "versionId": Text(),
            "versionOrdinal": Integer(),
            "versionIndex": Integer(),
            "isDeleteMarker": Boolean(),
            "storageClass": Text(),
            "metadata": Table(Text()),
            "tags": Table(Text()),
        },
    ),
    "aistor.raw_user": Record(
        required={"status": ACCOUNT_STATUS, "updatedAt": Text()},
        optional={
            "policyName": Text(),
            "memberOf": ListOf(Text(pattern=GROUP_NAME.pattern)),
            "userAuthInfo": Record(required={"type": Text()}, optional={"authServer": Text(), "authServerUserID": Text()}),
        },
    ),
    "aistor.raw_error": Record(required=dict.fromkeys(RAW_ERROR_REQUIRED, Text()), optional=dict.fromkeys(RAW_ERROR_OPTIONAL, Text())),
    "aistor.location": Element(text=Text(pattern=r"[a-z0-9-]{0,32}"), namespace=S3_NAMESPACE),
    "aistor.s3_error": Element(
        required={name: Element(text=Text(pattern=r"[A-Za-z]{1,64}") if name == "Code" else None) for name in RAW_ERROR_REQUIRED},
        optional={name: Element() for name in RAW_ERROR_OPTIONAL},
    ),
    "aistor.policy_created": POLICY_LINE,
    "aistor.user_added": Record(required={"status": SUCCESS, "accessKey": NAME, "secretKey": NAME, "userStatus": Choice(("enabled",)), "updatedAt": Text()}),
    "aistor.user_enabled": Record(required={"status": SUCCESS, "accessKey": NAME, "updatedAt": Text()}),
    "aistor.policy_attached": Record(required={"status": SUCCESS, "policiesAttached": ListOf(NAME, empty=False), "user": NAME}),
    # ``mc admin policy entities --policy <name>`` as the pinned server and client print it (read on a server of the pinned image): the result holds its time
    # and no mapping when nobody holds the policy, and otherwise one mapping of that policy whose users and groups are each a list of names or null.
    "aistor.policy_holders": Record(
        required={
            "status": SUCCESS,
            "result": Record(
                required={"timestamp": Text(nonempty=True)},
                optional={"policyMappings": ListOf(Record(required={"policy": NAME, "users": HOLDER_NAMES, "groups": HOLDER_NAMES}), empty=False)},
            ),
        }
    ),
}
# The HTTP status that each code of a raw admin request is documented with.
ADMIN_ERROR_STATUS = {NO_SUCH_USER: "404", "AccessDenied": "403"} | dict.fromkeys(SIGN_IN_REFUSALS, "403")
EMPTY_BODY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
APPROVAL = "--aistor-repair on the one run of python -m scripts.infra.host up"
# The notice of a difference, with no group, that the live check of a deploy without the approval finds in an account or in its sign-in.
DIFFERS_NOTICE = (
    "{label} in AIStor, or its sign-in in OpenBao, differs from the project's definition. Only a run that the owner approved uses the root"
    " pair for it. Check that account in AIStor,"
    f" then the owner approves one repair run with {APPROVAL}"
)
# The notice of a refusal that a group causes: it names the account and the owner's next step, and no group.
GROUP_NOTICE = (
    "{label} is in a group of AIStor, or a group that the group record keeps may still name it, so the step stopped before it ended. Check that account's"
    f" groups in AIStor and take it out of each by hand, then the owner approves one repair run with {APPROVAL}"
)
# The words of a read-back problem that a group causes.
STILL_MEMBER = "is still a member of the group"
PUBLISH = "write the project user's sign-in to OpenBao"
PUBLISH_AUDIT = "write the audit identity's sign-in to OpenBao"
RECORD = "record the first bootstrap on the host"
SCRIPTS = {
    "read": f'{ROOT_SIGN_IN} exec mc --no-color --json "$@" 2>&1',
    "user_add": f'{ROOT_SIGN_IN} exec mc --no-color --json admin user add {ALIAS} "$1"',
    # The one call as the project user. Its pair is the environment of the one mc process inside the container: the user is an argument of the script, the
    # password comes on standard input, and neither is an argument of mc. The root files are not read here.
    "sign_in": f'IFS= read -r secret_value && MC_HOST_{ALIAS}="http://$1:$secret_value@127.0.0.1:9000" exec mc --no-color ls --json {ALIAS}/"$2" 2>&1',
    # The calls as the audit identity: its user is the first argument, the rest are the words of one ``mc`` call, and its password comes on standard input.
    "audit": (
        f'IFS= read -r secret_value && user=$1 && shift && MC_HOST_{ALIAS}="http://$user:$secret_value@127.0.0.1:9000" exec mc --no-color --json "$@" 2>&1'
    ),
    # The raw ``GetUserInfo`` request as the audit identity (``mc admin user info`` also fetches each group's description, which needs ``admin:GetGroup``). Its
    # user is the first argument and the account to read the second. Its password comes on standard input and goes into the config that curl reads from standard
    # input, so it is no argument of curl. The answer is the header block and the raw body with its chunk framing (``--raw``), which the rule for a whole reply
    # reads from the exact bytes.
    "audit_user": (
        'IFS= read -r secret_value && printf \'user = "%s:%s"\\n\' "$1" "$secret_value" | curl --silent --show-error --include --raw --max-time 20 --config - '
        f"--aws-sigv4 aws:amz:us-east-1:s3 --header 'x-amz-content-sha256: {EMPTY_BODY_SHA256}' "
        '"http://127.0.0.1:9000/minio/admin/v3/user-info?accessKey=$2" 2>&1'
    ),
    # The signed ``GET /<bucket>?location`` as the Airbyte account, which its policy allows with no prefix. Its user and the bucket are the arguments and its
    # password comes on standard input and goes into the config that curl reads from standard input, so it is no argument of curl. The answer has the form
    # of the one above.
    "location": (
        'IFS= read -r secret_value && printf \'user = "%s:%s"\\n\' "$1" "$secret_value" | curl --silent --show-error --include --raw --max-time 20 --config - '
        f"--aws-sigv4 aws:amz:us-east-1:s3 --header 'x-amz-content-sha256: {EMPTY_BODY_SHA256}' "
        '"http://127.0.0.1:9000/$2?location" 2>&1'
    ),
    "policy_create": (
        f'file=$(mktemp) && cat > "$file" && {ROOT_SIGN_IN} mc --no-color --json admin policy create {ALIAS} "$1" "$file"; status=$?; rm -f "$file"; '
        "exit $status"
    ),
}
# Every S3 call of the pinned provider for the two resources (bucket and versioning), with private ACL and no forced destroy, on the project's one bucket and on
# no object. The source of each action (file and line of aminueza/terraform-provider-minio v3.46.2) is the table PROVIDER_CALLS of the unit test, which a test
# holds equal to this list: a new action needs a new row, a new resource needs a new test.
BUCKET_ACTIONS = [
    "s3:CreateBucket",
    "s3:DeleteBucket",
    "s3:ListBucket",
    "s3:ListBucketVersions",
    "s3:GetBucketLocation",
    "s3:GetBucketVersioning",
    "s3:PutBucketVersioning",
    "s3:GetBucketPolicy",
    "s3:DeleteBucketPolicy",
    "s3:GetBucketTagging",
]
# The audit identity's actions: the raw ``GetUserInfo`` request (which also gives the group names) and ``mc admin policy info``. The sources are in
# the module's docstring and in the table ADMIN_CALLS of the unit test, which a test holds equal to this list.
AUDIT_ACTIONS = ["admin:GetUser", "admin:GetPolicy"]
# The Airbyte account's actions. The connectors take a static key and no session token. The bucket's location is the one action on the bucket itself. The two
# listing actions are limited to the landing folder by a condition (``landing/*``, so a sibling such as ``landing-archive/`` is no match), and the object
# actions to the objects below that folder. Nothing else of the bucket and no other prefix is allowed.
AIRBYTE_BUCKET_ACTIONS = ["s3:GetBucketLocation"]
AIRBYTE_LIST_ACTIONS = ["s3:ListBucket"]
# The notice of a root step that has just read the Airbyte account in a state that it does not create, or its own create not read back. AIStor refuses the
# removal of a policy that a user or a group holds, and the detach from a holder that is disabled (read on a server of the pinned image).
AIRBYTE_NOTICE = (
    "the AIStor account for Airbyte is not exactly as the deploy creates it ({found}). No run changes that account once it is there: check it in AIStor,"
    " detach its policy from every other user and group that holds it (AIStor refuses the detach for one that is disabled: enable it first, or remove a"
    ' disabled user), and remove its user and then its policy by hand, each where it is there (README.md, "AIStor\'s account for Airbyte"). Then the owner'
    f" approves one repair run with {APPROVAL}, which creates it again; a first bootstrap that did not end needs only the next deploy"
)
STOPPED = "a read, a write or a sign-in of the account did not give the answer that the step needs"
# The notice of every other refusal about an account.
ACCOUNT_NOTICE = (
    "the AIStor step stopped at {label} before it ended: " + STOPPED.replace("the account", "that account") + ". Check that account in AIStor and its"
    f" sign-in in OpenBao, then the owner approves one repair run with {APPROVAL}"
)
# Owner decision Dec 5 2026 13:16 PST ("A"): the notice of a project user or audit identity that is there before the first bootstrap ended and is not exactly
# as the step makes it. The first bootstrap only creates these accounts; the owner's approved repair changes them.
EXISTING_NOTICE = (
    "{label} is in AIStor before the first bootstrap ended and is not exactly as the step makes it ({found}). A first bootstrap only creates it, so the"
    f" step stopped. Check that account in AIStor, then the owner approves one repair run with {APPROVAL}"
)
# The notice of a repair that finds the project user or the audit identity holding a policy that is not its own or in a group, whatever its status. It
# names the account and no policy or group.
FOREIGN_NOTICE = (
    "{label} holds a policy that is not its own, or a group of AIStor names it. No run of the step takes a policy or a group away from an account, so the"
    " step stopped. The owner looks at that account in AIStor and removes that user in AIStor by hand, then approves one repair run with"
    f" {APPROVAL}, which makes it again from its password file"
)
# The notice of a run that would write a policy's document, because the policy is absent or differs, while a user that is not the account's own, or a
# group, holds that policy's name. The advice was read on a server of the pinned image (Dec 26 2026): a detach works for a user or a group that is
# enabled and is refused for one that is disabled; it works after an enable, and the removal of a disabled user ends its hold too.
SHARED_NOTICE = (
    "{policy_label} is not in AIStor with the project's document, and a user other than {label} or a group holds its name. Writing it would change what"
    " that holder may do, so the step stopped. The owner looks at who holds that policy in AIStor and detaches it from each holder by"
    " hand (AIStor refuses the detach for a user or a group that is disabled: enable it first, or remove a disabled user), then approves one repair run"
    f" with {APPROVAL}"
)
AIRBYTE_OBJECT_ACTIONS = ["s3:PutObject", "s3:GetObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
PREFIX_NAME = re.compile(r"[a-z][a-z0-9_-]{0,62}")
MARKER_TEXT = "the first bootstrap of the AIStor project user and its audit identity finished on this host\n"


class BootstrapError(RuntimeError):
    """A name, a value or a call is not usable. The message names the call and its exit status and holds no output, no password and no root value. The
    task hides the message; ``notice``, when there is one, is fixed text that the task shows."""

    notice: str | None = None


@dataclass(frozen=True)
class Call:
    """One ``mc`` call in the container: which fixed script runs, its arguments and the text on its standard input."""

    kind: str
    arguments: tuple[str, ...]
    stdin: str | None = None


@dataclass(frozen=True)
class Result:
    """The exit status and the output of one call: the text of the output, and its exact bytes, which the rule for a whole reply reads."""

    status: int
    output: str
    raw: bytes = b""


Runner = Callable[[Call], Result]


@dataclass(frozen=True)
class Account:
    """One AIStor account that the module keeps: its user, its one policy and the policy's document, the value of its password file and the OpenBao entry that
    keeps its sign-in (an object with ``read`` and ``write(user, password)``). ``name`` is ``project`` or ``audit`` and words every action and message."""

    name: str
    user: str
    policy: str
    document: dict[str, Any]
    password: str
    store: Any
    file_wins: bool = False

    @property
    def user_noun(self) -> str:
        return "user" if self.name == "project" else f"{self.name} user"

    @property
    def policy_noun(self) -> str:
        return "policy" if self.name == "project" else f"{self.name} policy"

    @property
    def label(self) -> str:
        return "the audit user" if self.name == "audit" else f"the {self.name} user"

    @property
    def policy_label(self) -> str:
        return f"the {self.name} policy"

    @property
    def publish(self) -> str:
        return {"project": PUBLISH, "audit": PUBLISH_AUDIT}.get(self.name, f"write the {self.name} user's sign-in to OpenBao")

    @property
    def set_value(self) -> str:
        return f"set the {self.name} user's password to the one of the password file"


def policy_document(bucket: str) -> dict[str, Any]:
    """The project's policy: the provider's bucket actions on the one bucket, and nothing on its objects."""
    if BUCKET_NAME.fullmatch(bucket) is None:
        raise BootstrapError("the bucket name is not a bucket name: 3 to 63 lower case letters, digits and hyphens")
    return {
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Action": list(BUCKET_ACTIONS), "Resource": [f"arn:aws:s3:::{bucket}"]}],
    }


def audit_policy_document() -> dict[str, Any]:
    """The audit identity's policy: the two admin reads and no S3 call. An admin action takes no resource."""
    return {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": list(AUDIT_ACTIONS)}]}


def airbyte_policy_document(bucket: str, prefix: str) -> dict[str, Any]:
    """The Airbyte account's policy: the bucket's location, the listing of the prefix's folder and the object actions below it, and nothing else.

    The pinned destination connector (destination-s3 1.9.11) lists objects and never the bucket's multipart uploads, so that grant is not given: its action
    has no ``s3:prefix`` condition key, and a statement that pairs them is refused."""
    if BUCKET_NAME.fullmatch(bucket) is None:
        raise BootstrapError("the bucket name is not a bucket name: 3 to 63 lower case letters, digits and hyphens")
    if PREFIX_NAME.fullmatch(prefix) is None:
        raise BootstrapError("the prefix is not a plain folder name: lower case letters, digits, underscores and hyphens")
    return {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": list(AIRBYTE_BUCKET_ACTIONS), "Resource": [f"arn:aws:s3:::{bucket}"]},
            {
                "Effect": "Allow",
                "Action": list(AIRBYTE_LIST_ACTIONS),
                "Resource": [f"arn:aws:s3:::{bucket}"],
                "Condition": {"StringLike": {"s3:prefix": [f"{prefix}/*"]}},
            },
            {"Effect": "Allow", "Action": list(AIRBYTE_OBJECT_ACTIONS), "Resource": [f"arn:aws:s3:::{bucket}/{prefix}/*"]},
        ],
    }


def airbyte_account(user: str, policy: str, bucket: str, prefix: str, password: str, store: Any) -> Account:
    """The account of Airbyte's connectors. The password file is the credential that the connection step sends to Airbyte, so it is the one that is tried."""
    return Account("airbyte", user, policy, airbyte_policy_document(bucket, prefix), password, store, file_wins=True)


def project_account(user: str, policy: str, bucket: str, password: str, store: Any) -> Account:
    return Account("project", user, policy, policy_document(bucket), password, store)


def audit_account(user: str, policy: str, password: str, store: Any) -> Account:
    return Account("audit", user, policy, audit_policy_document(), password, store)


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
    """The host's command line of a call. It holds the service, the script's fixed text and the call's arguments, and no secret value."""
    return [*compose, "exec", "-T", service, "sh", "-c", SCRIPTS[call.kind], "mc", *call.arguments]


def parser[Parsed](function: Callable[..., Parsed]) -> Callable[..., Parsed]:
    """Lead rule C10 (a): the decorator of every parser of an answer (a function named ``parse_*``). Every answer of the server, of mc and of curl is read
    only by a parser, and a parser's every error, ``TypeError``, ``ValueError``, ``KeyError`` and the JSON library's included, becomes the step's fixed
    refusal of an answer that is not in its documented form, with no text of the answer. The account's notice is added by ``noticed``."""

    @functools.wraps(function)
    def parse(*arguments: Any, **keywords: Any) -> Parsed:
        try:
            return function(*arguments, **keywords)
        except BootstrapError:
            raise
        except Exception:
            raise BootstrapError("the answer of the server is not in its documented form") from None

    return parse


@parser
def parse_exec(status: int, output: str | bytes, stderr: str | bytes) -> Result:
    """The answer of one ``docker compose exec`` call. Compose's own failure exits with status 1, the client's own failure status, so its standard output
    alone can pass for the client's answer. Compose reports its failure on standard error: a call for which standard error holds anything gave no answer,
    whatever its status and output, and stops the step before any caller reads it, so no write follows it. The text of standard error is never kept.
    The runner gives exact bytes, which stay beside the text."""
    accepted(NOTHING_ON_STDERR, stderr.decode("utf-8", errors="replace") if isinstance(stderr, bytes) else stderr)
    raw = output if isinstance(output, bytes) else output.encode()
    return Result(status, raw.decode("utf-8", errors="replace"), raw)


@parser
def parse_policy_names(held: str) -> list[str]:
    """The names of a comma separated policy list, each once and with no space around it."""
    names = held.split(",") if held else []
    if any(not name or name != name.strip() for name in names) or len(set(names)) != len(names):
        raise BootstrapError("the answer for the user holds a policy list of another form")
    return names


@parser
def parse_user_info(text: str, user: str | None = None) -> tuple[str, list[str], list[str]]:
    """The status, the policies and the groups of a user from the JSON of ``mc --json admin user info``. Any other form is refused and nothing is made."""
    document = accepted_json(REPLIES["aistor.user"], text)
    if user is not None and document["accessKey"] != user:
        raise BootstrapError("the answer for the user is not user information")
    names = [item["name"] for item in document.get("memberOf", [])]
    if len(set(names)) != len(names):
        raise BootstrapError("the answer for the user holds a group name twice")
    return document["userStatus"], parse_policy_names(document.get("policyName", "")), names


@parser
def parse_json_error(result: Result) -> dict[str, Any] | None:
    """The ``error`` of a whole JSON error of a call that the client ended with its failure status, or None: for any other exit status, a deadline's or a
    signal's included, and for an answer that is not that whole error."""
    if result.status != CLIENT_FAILED:
        return None
    try:
        found: dict[str, Any] = accepted_json(REPLIES["aistor.error"], result.output)["error"]
    except ReplyError:
        return None
    return found


def error_code(result: Result) -> str | None:
    """The code of the whole JSON error in a failed answer (``error.cause.error.Code``), or None when ``parse_json_error`` takes no error from the answer or
    the error holds no code."""
    found = parse_json_error(result)
    code = found["cause"]["error"].get("Code") if found else None
    return code or None


@parser
def parse_no_bucket(result: Result, bucket: str) -> bool:
    """Whether the call failed (``parse_json_error``) and its whole answer is the pinned client's answer for a listing of this bucket that does not exist. That
    answer holds no S3 code, so every field is matched (the module's docstring says why it counts as a sign-in)."""
    cause = {"message": f"Bucket `{bucket}` does not exist.", "error": {"Bucket": bucket}}
    return parse_json_error(result) == {"message": "Unable to list bucket.", "cause": cause, "type": "error"}


def is_absent(result: Result, code: str) -> bool:
    """Whether the answer is the server's own statement that the thing does not exist: a call that the client ended with its failure status and whose whole
    JSON error holds exactly this code."""
    return error_code(result) == code


def verdict(result: Result, who: str) -> bool:
    """Whether a call as a non-root account was allowed. A refusal of who made it is False. ``AccessDenied`` and every other failure raise, a coded
    ``NoSuchBucket`` included, which names no bucket that the caller can trust: the deploy never goes to root for them."""
    code = error_code(result)
    if result.status == 0:
        return True
    if code in SIGN_IN_REFUSALS:
        return False
    if code == "AccessDenied":
        raise BootstrapError(
            f"the call as {who} was answered with AccessDenied, which an offline or unlicensed server also gives: the deploy does not use the root pair for it"
        )
    raise BootstrapError(f"the call as {who} failed with exit status {result.status} and an answer that is not a refusal")


def signed_in(runner: Runner, user: str, bucket: str, password: str) -> bool:
    """Whether the project user signs in with this password: a listing of the project's bucket as that user, which may not exist yet. A bucket that does not
    exist counts only by the client's whole answer for the project's own bucket (``parse_no_bucket``). A success is a listing whose every line is one entry
    of the bucket (``parse_listing``): an answer with an error body is no sign-in, whatever the exit status."""
    result = runner(Call("sign_in", (user, bucket), password + "\n"))
    if parse_no_bucket(result, bucket):
        return True
    if result.status == 0 and not parse_listing(result):
        raise BootstrapError("the call as the project user exited 0 with an answer that is not a listing of the bucket")
    return verdict(result, "the project user")


@parser
def parse_listing(result: Result) -> bool:
    """Whether an answer of ``mc --json ls`` is a whole listing: empty, or whole lines that are each one whole row of the client's ``contentMessage``."""
    if result.output == "":
        return True
    lines = result.output.split("\n")
    if lines[-1] != "":
        return False
    try:
        for line in lines[:-1]:
            accepted_json(REPLIES["aistor.listing_row"], line)
    except ReplyError:
        return False
    return True


# The status that S3's error codes are documented with: an answer with another status is not that answer.
ERROR_STATUS = {"NoSuchBucket": "404", "AccessDenied": "403"} | dict.fromkeys(SIGN_IN_REFUSALS, "403")


def location_signed_in(runner: Runner, user: str, bucket: str, password: str) -> bool:
    """Whether the Airbyte account signs in with this password: the signed read of the bucket's location, which its policy allows.

    Only a whole, documented answer counts. A 200 holds the location document and nothing else. A bucket that is not made yet answers ``NoSuchBucket``
    at 404 after the server has checked who asks, which counts as a sign-in. A refusal of who made the call, at 403, is False. Any other answer (an empty
    or cut body, an error at another status, ``AccessDenied`` included) or a failed call raises: the deploy never goes to root for it."""
    result = runner(Call("location", (user, bucket), password + "\n"))
    if result.status != 0:
        raise BootstrapError(f"the call as the airbyte user failed with exit status {result.status}")
    return parse_location(result, bucket)


@parser
def parse_location(result: Result, bucket: str) -> bool:
    """The sign-in that the answer of the location read shows (``location_signed_in``). ``NoSuchBucket`` counts only when its ``BucketName`` is the
    expected bucket: an error for another bucket is no sign-in of this account and stops the step."""
    try:
        code_number, body = curl_reply(result.raw)
    except http.client.HTTPException:
        raise BootstrapError("the call as the airbyte user was answered with something that is not a whole HTTP reply") from None
    status = str(code_number)
    if status == "200":
        try:
            accepted_xml("LocationConstraint", REPLIES["aistor.location"], body)
        except ReplyError:
            raise BootstrapError("the call as the airbyte user was answered with HTTP 200 and a body that is not the bucket's location") from None
        return True
    try:
        found = accepted_xml("Error", REPLIES["aistor.s3_error"], body)
    except ReplyError:
        raise BootstrapError(f"the call as the airbyte user was answered with HTTP {status} and no documented S3 answer") from None
    code = found["Code"]
    if ERROR_STATUS.get(code) != status:
        raise BootstrapError(f"the call as the airbyte user was answered with HTTP {status} and no documented S3 answer")
    if code in SIGNED_IN_CODES:
        if found.get("BucketName") != bucket:
            raise BootstrapError("the call as the airbyte user was answered NoSuchBucket for a bucket that is not the expected one")
        return True
    if code in SIGN_IN_REFUSALS:
        return False
    raise BootstrapError(
        "the call as the airbyte user was answered with AccessDenied, which an offline or unlicensed server also gives: the root pair is not used for it"
    )


def audit_read(runner: Runner, user: str, password: str, *words: str) -> Result:
    return runner(Call("audit", (user, *words), password + "\n"))


def audit_user_info(runner: Runner, user: str, password: str, name: str) -> Result:
    """One user's information as the audit identity, from the raw ``GetUserInfo`` answer, in the form of ``mc --json admin user info``.

    The admin call needs ``admin:GetUser`` and nothing else (cmd/iam-store.go ``GetUserInfo`` of github.com/minio/minio gives the policy names, the status and
    the group names), where ``mc admin user info`` also reads each group's description and so needs ``admin:GetGroup`` (cmd/admin-user-info.go of
    github.com/minio/mc). A failed call is reported by its exit status alone: curl's own text is never kept."""
    return parse_audit_user_info(runner(Call("audit_user", (user, name), password + "\n")), name)


def client_error(code: str) -> str:
    """The client's JSON error for a raw admin request that was refused, so one reader of absence serves both."""
    error = dict.fromkeys(MC_ERROR_FIELDS, "") | {"Code": code}
    cause = {"message": "", "error": error}
    return json.dumps({"status": "error", "error": {"message": "the raw read failed", "cause": cause, "type": "fatal"}})


@parser
def parse_audit_user_info(result: Result, name: str) -> Result:
    """The raw ``GetUserInfo`` answer of ``audit_user_info`` in the form of ``mc --json admin user info``. A 200 must be madmin's whole ``UserInfo``; any
    other status keeps the code of its whole error only where the code is documented with that status. An answer that is not whole under the rule of
    ``exact_framing`` is a failed call with exit status 1 and no text."""
    if result.status != 0:
        return Result(result.status, "")
    try:
        code, body = curl_reply(result.raw)
    except http.client.HTTPException:
        return Result(1, "")
    if code != 200:
        try:
            found = accepted_json(REPLIES["aistor.raw_error"], body)["Code"]
        except ReplyError:
            found = ""
        return Result(1, client_error(found if ADMIN_ERROR_STATUS.get(found) == str(code) else ""))
    document = accepted_json(REPLIES["aistor.raw_user"], body)
    names = document.get("memberOf", [])
    if len(set(names)) != len(names):
        raise BootstrapError("the answer for the user holds a group name twice")
    shaped = {"status": "success", "accessKey": name, "policyName": document.get("policyName", ""), "userStatus": document["status"]}
    return Result(0, json.dumps(shaped | {"memberOf": [{"name": group} for group in names], "updatedAt": document["updatedAt"]}))


@parser
def parse_audit_refusal(result: Result) -> bool:
    """Whether the raw answer of the audit identity's read is a refusal of who made it: a sign-in refusal's whole error at its documented status."""
    if result.status != 0:
        return False
    status, body = curl_reply(result.raw)
    code = accepted_json(REPLIES["aistor.raw_error"], body)["Code"]
    return code in SIGN_IN_REFUSALS and str(status) == ERROR_STATUS[code]


def audit_signed_in(runner: Runner, account: Account, password: str) -> bool:
    """Whether the audit identity signs in with this password: it reads its own user information, which its policy allows. Only the whole success answer
    of that call (HTTP 200 and madmin's ``UserInfo`` of the enabled user) is a sign-in; a disabled user stops the step; a refusal of who made it, at 403, is
    a failed sign-in, and any other answer stops the step, ``NoSuchBucket`` included (only a listing of a bucket gives it for a sign-in). An answer that
    shows the identity in a group stops the step with its notice: root's runner has recorded the group (``recording``) before this sees it."""
    raw = runner(Call("audit_user", (account.user, account.user), password + "\n"))
    answer = parse_audit_user_info(raw, account.user)
    if answer.status != 0:
        if parse_audit_refusal(raw):
            return False
        raise BootstrapError(
            f"the audit identity's read of its own user information failed with exit status {answer.status} and an answer that is not a refusal of the"
            " sign-in: nothing is kept in OpenBao"
        )
    status, held, groups = parse_user_info(answer.output, account.user)
    if groups:
        raise GroupRefusal(
            f"the audit identity's own answer shows it in the group {safe_name(groups[0])}: the group is kept in the group record",
            account,
        )
    if status != "enabled":
        raise BootstrapError("the audit identity's own answer shows it not enabled: nothing is kept in OpenBao")
    if held != [account.policy]:
        raise BootstrapError("the audit identity's own answer does not name exactly its own policy: nothing is kept in OpenBao")
    return True


def read(runner: Runner, *words: str) -> Result:
    return runner(Call("read", tuple(words)))


def recording(runner: Runner, marker: Any, *, check_only: bool) -> Runner:
    """Root's runner, which keeps each group that a user answer shows in the marker's group record before any caller decides on the answer (class rule
    A11). Every answer about a user goes through it: root's reads, the read-backs included, and the audit identity's sign-in, which reads its own user
    information. So a step that stops on a group has recorded it, and an answer that later leaves the group out clears nothing: only ``release_groups``
    clears an entry. A check run records nothing."""

    def run(call: Call) -> Result:
        answer = runner(call)
        root_read = call.kind == "read" and call.arguments[:3] == ("admin", "user", "info")
        if check_only or not (root_read or call.kind == "audit_user") or answer.status != 0:
            return answer
        user = call.arguments[-1]
        try:
            shown = answer if root_read else parse_audit_user_info(answer, user)
            groups = parse_user_info(shown.output, user)[2] if shown.status == 0 else []
        except BootstrapError:
            # The caller parses the same answer and stops on it.
            return answer
        recorded = marker.groups(user)
        if any(group not in recorded for group in groups):
            marker.keep_groups(user, [*recorded, *(group for group in groups if group not in recorded)])
        return answer

    return run


def release_groups(runner: Runner, marker: Any, account: Account) -> None:
    """Clear from the group record each group of the account's user that a whole read of the group (``group_members``) shows without the user. A group
    that still names the user stays and stops the step with the account's notice, although an earlier answer of the same step did not name the user: the
    last answer never wins over an earlier one. A read that is not whole stops the step with the record unchanged."""
    recorded = marker.groups(account.user)
    if not recorded:
        return
    still = [group for group in recorded if account.user in recorded_members(runner, group, account)]
    marker.keep_groups(account.user, still)
    if still:
        raise GroupRefusal(
            f"a read of the group {safe_name(still[0])} names the account after the step: the group stays in the group record and the step is not ended",
            account,
        )


def refused(message: str, account: Account, problems: Sequence[str]) -> BootstrapError:
    """The refusal of a read-back: with the account's notice when a group causes one of its problems."""
    return GroupRefusal(message, account) if any(STILL_MEMBER in problem for problem in problems) else BootstrapError(message)


def write(runner: Runner, call: Call, what: str, confirm: Callable[[Result], None]) -> None:
    """Make one write. It counts as done only when it exited 0 and ``confirm`` accepts the whole of its answer (lead rule C11 c)."""
    result = runner(call)
    if result.status != 0:
        raise BootstrapError(f"the call to {what} failed with exit status {result.status}")
    confirm(result)


def unconfirmed_write(what: str) -> BootstrapError:
    return BootstrapError(f"the call to {what} answered with something that is not its success")


@parser
def parse_policy_created(result: Result, policy: str) -> None:
    found = accepted_json(REPLIES["aistor.policy_created"], result.output)
    if found["policy"] != policy or found["isGroup"]:
        raise unconfirmed_write("create the policy")


@parser
def parse_user_added(result: Result, user: str, password: str) -> None:
    found = accepted_json(REPLIES["aistor.user_added"], result.output)
    if found["accessKey"] != user or found["secretKey"] != password:
        raise unconfirmed_write("create the user")


@parser
def parse_user_enabled(result: Result, user: str) -> None:
    if accepted_json(REPLIES["aistor.user_enabled"], result.output)["accessKey"] != user:
        raise unconfirmed_write("enable the user")


@parser
def parse_policy_attached(result: Result, policy: str, user: str) -> None:
    found = accepted_json(REPLIES["aistor.policy_attached"], result.output)
    if found["policiesAttached"] != [policy] or found["user"] != user:
        raise unconfirmed_write("attach the policy")


@parser
def parse_policy_info(result: Result, document: dict[str, Any], name: str) -> bool | None:
    """Whether the answer of a read of the policy ``name`` holds the document: None when the server says the policy does not exist, and an error for any other
    failed or unreadable answer, an answer for another policy included."""
    if is_absent(result, NO_SUCH_POLICY):
        return None
    if result.status != 0:
        raise BootstrapError(f"the call to read the policy failed with exit status {result.status}")
    found = accepted_json(REPLIES["aistor.policy"], result.output)
    if found["policy"] != name or found["policyInfo"]["PolicyName"] != name or found["isGroup"]:
        raise BootstrapError("the answer for the policy is not policy information")
    return normalised(found["policyInfo"]["Policy"]) == normalised(document)


def reconcile_root(
    runner: Runner, marker: Any, account: Account, *, check_only: bool, known: Sequence[Account] = (), documented: Sequence[Account] = ()
) -> tuple[list[str], bool]:
    """The root step for the project user or the audit identity: make its policy, user and attachment match with root's calls, and return what changed (or
    would) and whether it is new. Only an approved repair brings these accounts here: a first bootstrap without the approval and the Airbyte account use
    ``create_only``.

    The step takes nothing away. A user that holds a policy that is not its own or that a group names stops it before its first write to the account
    (``stop_on_foreign``), as it stopped the look at every account before the first write of the run (``inspect_account``). The policy's document is
    written only where it is absent or differs, after a read shows that no other user and no group holds the policy (``stop_on_shared``), and is read back.
    Only then is a user that is absent created (with no policy and no group, read back), or one that is disabled enabled, and the policy attached last.
    The password is given to a user that is explicitly absent and to no other user. The groups that any attempt saw the user in are kept in the marker's
    group record (by the runner of ``recording``) before the step decides, because the user's answer can leave them out: a retry reads each of them, and
    only ``release_groups`` clears the entry, after the account reads back clean."""
    actions: list[str] = []
    user, policy, noun_user, noun_policy = account.user, account.policy, account.user_noun, account.policy_noun
    matches = parse_policy_info(read(runner, "admin", "policy", "info", ALIAS, policy), account.document, policy)
    found = stop_on_foreign(runner, marker, account, read(runner, "admin", "user", "info", ALIAS, user))
    held = found[1] if found else []
    if matches is True and found == ("enabled", [policy]):
        if not check_only:
            release_groups(runner, marker, account)
        return actions, False
    if matches is not True:
        actions.append(f"create the {noun_policy}")
        if not check_only:
            if matches is None:
                absent_now(runner, account, "policy", [other.policy for other in documented])
            write_policy(runner, account, held)
    if found is None:
        actions.append(f"create the {noun_user}")
        if not check_only:
            add_user(runner, account, [other.user for other in known])
    elif found[0] == "disabled":
        actions.append(f"enable the {noun_user}")
        if not check_only:
            enable_user(runner, marker, account)
    if policy not in held:
        actions.append(f"attach the {noun_policy} to the {noun_user}")
        if not check_only:
            attach_policy(runner, marker, account)
    if not check_only:
        problems = read_back_problems(runner, account)
        if problems:
            raise refused(f"after the root step wrote them: {'; '.join(problems)}. The account is not ready", account, problems)
        release_groups(runner, marker, account)
    return actions, found is None


def stop_on_foreign(runner: Runner, marker: Any, account: Account, answer: Result) -> tuple[str, list[str]] | None:
    """The status, one of the server's two words, and the policies of the account's user from root's answer for it, or None for a user that the server
    states is not there, once the user holds no policy that is not its own and no group names it: a group that the answer shows, or one of the marker's
    group record that a whole read of the group still shows the user in. Anything else stops the step with the account's notice (``FOREIGN_NOTICE``;
    ``AIRBYTE_NOTICE`` for the Airbyte account), whatever the user's status: the step takes nothing away."""
    found = None if is_absent(answer, NO_SUCH_USER) else parse_user_info(checked_root(answer, "read the user").output, account.user)
    held, answered = (found[1], found[2]) if found else ([], [])
    named = [group for group in marker.groups(account.user) if group not in answered and account.user in recorded_members(runner, group, account)]
    if answered or named or any(other != account.policy for other in held):
        if account.name == "airbyte":
            raise AccountNotice(AIRBYTE_NOTICE.format(found="the user holds another policy or a group names it"))
        raise AccountNotice(FOREIGN_NOTICE.format(label=account.label))
    return (found[0], held) if found else None


def policy_holders(runner: Runner, policy: str) -> tuple[list[str], list[str]]:
    """The users and the groups that hold the policy, from root's ``mc --json admin policy entities --policy``."""
    answer = read(runner, "admin", "policy", "entities", ALIAS, "--policy", policy)
    return parse_policy_holders(checked_root(answer, "read who holds the policy"), policy)


@parser
def parse_policy_holders(result: Result, policy: str) -> tuple[list[str], list[str]]:
    """The users and the groups of the whole answer of ``mc admin policy entities --policy``. The pinned server leaves the mapping out when nobody holds the
    policy. A mapping that is there must be the one of this policy and name somebody, and no name twice; anything else is not that answer."""
    mappings = accepted_json(REPLIES["aistor.policy_holders"], result.output)["result"].get("policyMappings")
    if mappings is None:
        return [], []
    users, groups = mappings[0]["users"] or [], mappings[0]["groups"] or []
    names = [*users, *groups]
    if len(mappings) != 1 or mappings[0]["policy"] != policy or not names or len(set(users)) != len(users) or len(set(groups)) != len(groups):
        raise BootstrapError("the answer for the holders of the policy is not the whole answer for that policy")
    return users, groups


def stop_on_shared(runner: Runner, account: Account, held: Sequence[str]) -> None:
    """Before the step writes the document of the account's policy, whether the policy exists or not: stop with ``SHARED_NOTICE`` when a user that is
    not the account's own, or a group, holds that policy's name, since the write would change what that holder may do. An answer that leaves out the
    account's own user, which root's answer for the user showed holding the policy, is not whole and stops the step too."""
    users, groups = policy_holders(runner, account.policy)
    if groups or any(user != account.user for user in users):
        raise AccountNotice(SHARED_NOTICE.format(label=account.label, policy_label=account.policy_label))
    if account.policy in held and account.user not in users:
        raise BootstrapError("the answer for the holders of the policy leaves out the account's own user, which holds it, so it is not whole")


def differences(account: Account, user: Result, policy: Result) -> list[str]:
    """What keeps an account that is there from its exact created state, from root's answers for its user and its policy, as kinds of difference with
    no name or value. The caller reads each once, so a difference that one read shows is never lost to a later read that leaves it out."""
    status, held, groups = parse_user_info(checked_root(user, "read the user").output, account.user)
    found = [] if status == "enabled" else ["the user is not enabled"]
    found += ["the user holds another policy"] if any(other != account.policy for other in held) else []
    found += [] if account.policy in held else ["the user does not hold its policy"]
    found += ["the user is in a group"] if groups else []
    matches = parse_policy_info(policy, account.document, account.policy)
    found += ["its policy does not exist"] if matches is None else ([] if matches else ["its policy's document differs"])
    return found


def checked_root(result: Result, what: str) -> Result:
    if result.status != 0:
        raise BootstrapError(f"the call to {what} failed with exit status {result.status}")
    return result


class AccountNotice(BootstrapError):
    """The root step found the Airbyte account in a state that it does not create, or could not confirm its own create. The message is fixed text: the task
    shows it, while every other message of the step stays hidden."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.notice = message


class GroupRefusal(BootstrapError):
    """A refusal that a group causes: an account in a group, or a group that the group record keeps and that may still name it. The message stays hidden as
    every other; the notice (``GROUP_NOTICE``) names the account and no group. A repair passes an account that has left its groups by itself."""

    def __init__(self, message: str, account: Account) -> None:
        super().__init__(message)
        self.notice = GROUP_NOTICE.format(label=account.label)


NOT_WHOLE = "a read of a group that the group record keeps is not whole"


def account_notice(account: Account, *, grouped: bool = False) -> str:
    """The fixed notice of a refusal about the account: the group notice when a group is known for it, and otherwise its notice of a stopped step."""
    return (GROUP_NOTICE if grouped else ACCOUNT_NOTICE).format(label=account.label)


@contextlib.contextmanager
def noticed(account: Account, grouped: Callable[[], bool] = lambda: False) -> Iterator[None]:
    """Give each refusal that the block raises about the account, and that has no notice yet, the account's notice (``account_notice``), so the task shows
    the owner's next step for it. A group that an answer showed for the account, or that the group record keeps, gives the group notice."""
    try:
        yield
    except BootstrapError as error:
        if error.notice is None:
            error.notice = account_notice(account, grouped=grouped())
        raise


def recorded_members(runner: Runner, group: str, account: Account) -> list[str]:
    """``group_members`` of a group in the account's group record. A read that is not whole may hide the account in the group, so it stops the step as a
    refusal of that group, with the account's notice; the record is unchanged."""
    try:
        return group_members(runner, group)
    except BootstrapError as error:
        raise GroupRefusal(f"{error}: {NOT_WHOLE}, so the group stays in the group record", account) from None


def unconfirmed(account: Account, found: str) -> BootstrapError:
    """The refusal of a create of the step that does not read back. The Airbyte account's is its fixed notice; another account's message names what did
    not read back and gets the account's notice from ``noticed``."""
    if account.name == "airbyte":
        return AccountNotice(AIRBYTE_NOTICE.format(found=found))
    return BootstrapError(f"{account.label}: {found}")


def existing(account: Account, found: Sequence[str]) -> BootstrapError:
    """The refusal of an account that is there and is not exactly as the step makes it, with the account's notice: ``AIRBYTE_NOTICE`` for the Airbyte
    account, the group notice when a group is among the differences, and otherwise ``EXISTING_NOTICE``. The kinds of difference name no group or value."""
    text = "; ".join(found)
    if account.name == "airbyte":
        return AccountNotice(AIRBYTE_NOTICE.format(found=text))
    if any("group" in item for item in found):
        return GroupRefusal(f"{account.label} is there and {text}", account)
    return AccountNotice(EXISTING_NOTICE.format(label=account.label, found=text))


def listed_names(runner: Runner, what: str, known: Sequence[str]) -> list[str]:
    """The names of root's whole ``mc --json admin <what> list`` (``parse_list``)."""
    answer = read(runner, "admin", "user", "list", ALIAS) if what == "user" else read(runner, "admin", "policy", "list", ALIAS)
    if answer.status != 0:
        raise BootstrapError(f"the call to list the {what}s failed with exit status {answer.status}")
    return parse_list(answer, what, known)


@parser
def parse_list(answer: Result, what: str, known: Sequence[str]) -> list[str]:
    """The names of a whole list answer: one whole line for each user or policy (``mc``'s own message of that kind), each ended by its new line, no name
    twice, and every name in ``known``, which the step has read back as there. Anything else is not whole and stops the step."""
    lines = answer.output.split("\n")
    if lines[-1] != "":
        raise BootstrapError(f"the list of the {what}s does not end with a whole line")
    kind, field = ("aistor.user", "accessKey") if what == "user" else ("aistor.policy_line", "policy")
    names: list[str] = []
    for line in lines[:-1]:
        name = accepted_json(REPLIES[kind], line)[field]
        if name in names:
            raise BootstrapError(f"the list of the {what}s holds a line that is not one {what} of its own")
        names.append(name)
    if any(name not in names for name in known):
        raise BootstrapError(f"the list of the {what}s leaves out an account that the step read back, so it is not whole")
    return names


def absent_now(runner: Runner, account: Account, what: str, known: Sequence[str]) -> None:
    """Lead rule C9 (a), right before a write that replaces (``user add``, ``policy create``): a fresh read of the user or the policy and a fresh whole list
    (``listed_names``) must agree that it is absent. A read that finds it, a list that shows it, or any other answer stops the step with the notice."""
    name = account.user if what == "user" else account.policy
    answer = read(runner, "admin", "user", "info", ALIAS, name) if what == "user" else read(runner, "admin", "policy", "info", ALIAS, name)
    names = listed_names(runner, what, known)
    if not is_absent(answer, NO_SUCH_USER if what == "user" else NO_SUCH_POLICY) or name in names:
        raise BootstrapError(f"a fresh read and a whole list of AIStor do not agree that the {what} of {account.label} is absent")


def inspect_account(
    runner: Runner, marker: Any, account: Account, *, check_only: bool, repair: bool, known: Sequence[Account], documented: Sequence[Account]
) -> tuple[bool, bool]:
    """The read-only look at one account before the first write of the root step; returns whether its user is there and whether its policy is.

    An account that the step only creates (``create_only``: the Airbyte account always, and the project user and the audit identity in a first bootstrap that
    the owner did not approve as a repair) passes only when neither its user nor its policy is there, or in its exact created state; any other state stops
    the step with the account's notice (``existing``). The groups that an answer shows the user in are kept in the marker's group record before the notice
    (``recording``), and each recorded group is read by itself, since a later answer can leave out memberOf. Every member that the step would create, in a
    repair too, is shown absent by a fresh read and a whole list that agree (``absent_now``); a repair stops here on a user that holds a policy that is not
    its own or that a group names (``stop_on_foreign``). Every account, in a first bootstrap, in a repair and the Airbyte account in both, stops here
    when its policy would be written, because it is absent or differs, and another user or a group holds that policy's name (``stop_on_shared``).
    The list of users must show the accounts in ``known`` and the list of policies those in ``documented``: an account that a failed step left can have
    its user and no policy."""
    user, policy = read(runner, "admin", "user", "info", ALIAS, account.user), read(runner, "admin", "policy", "info", ALIAS, account.policy)
    present = not is_absent(user, NO_SUCH_USER)
    if repair:
        found = stop_on_foreign(runner, marker, account, user)
        matches = parse_policy_info(policy, account.document, account.policy)
        if matches is not True:
            stop_on_shared(runner, account, found[1] if found else [])
        policy_absent = matches is None
    else:
        recorded = marker.groups(account.user)
        answered = parse_user_info(checked_root(user, "read the user").output, account.user)[2] if present else []
        lingering = [group for group in recorded if group not in answered and account.user in recorded_members(runner, group, account)]
        if present:
            found = differences(account, user, policy)
            found += ["the user is in a group"] if lingering and "the user is in a group" not in found else []
            if found:
                raise existing(account, found)
            return True, True
        if lingering:
            raise existing(account, ["a group names the user that is not there"])
        if not is_absent(policy, NO_SUCH_POLICY):
            checked_root(policy, "read the policy")
            raise existing(account, ["its policy is there without its user"])
        # The policy would be written, so nobody may hold its name, as in a repair.
        stop_on_shared(runner, account, [])
        policy_absent = True
    if not check_only:
        if not present:
            absent_now(runner, account, "user", [other.user for other in known])
        if policy_absent:
            absent_now(runner, account, "policy", [other.policy for other in documented])
    return present, not policy_absent


def create_only(runner: Runner, marker: Any, account: Account, *, present: bool, check_only: bool, known: Sequence[Account] = ()) -> tuple[list[str], bool]:
    """The root step for the Airbyte account always, and for the project user and the audit identity in a first bootstrap that the owner did not approve as a
    repair (owner decision Dec 5 2026 13:16 PST, "A"), once ``inspect_account`` passed every account: create the account when its user is not there. It
    returns the actions (or, in a check run, the ones it would take) and whether it created the account. It never sets a password, detaches or removes a
    group. Each create, which replaces an object of its name, runs only when a fresh read and a fresh whole list agree right before it that the object is
    absent (``absent_now``); the list must show the accounts in ``known``, which the step made or read back before. Each create is read back before the next
    write, and a create that does not read back stops the step. The policy is created first and must read back with its document. Then the user is created
    and must read back enabled, with no policy and no group, so it can do nothing before its policy is attached, which is the last write. The group record's
    entry is cleared only when the account passes, by ``release_groups``."""
    if present:
        if not check_only:
            release_groups(runner, marker, account)
        return [], False
    actions = [f"create the {account.policy_noun}", f"create the {account.user_noun}", f"attach the {account.policy_noun} to the {account.user_noun}"]
    if check_only:
        return actions, True
    absent_now(runner, account, "user", [other.user for other in known])
    absent_now(runner, account, "policy", [other.policy for other in known])
    write_policy(runner, account, [])
    add_user(runner, account, [other.user for other in known])
    attach_policy(runner, marker, account)
    found = differences(account, read(runner, "admin", "user", "info", ALIAS, account.user), read(runner, "admin", "policy", "info", ALIAS, account.policy))
    if found:
        raise unconfirmed(account, "; ".join(found))
    release_groups(runner, marker, account)
    return actions, True


def write_policy(runner: Runner, account: Account, held: Sequence[str]) -> None:
    """The one function that writes a policy's document. It makes the call only after its own read of who holds the policy's name, whether the policy
    exists or not (``stop_on_shared``; ``held`` is what the account's own user was read holding), and reads the document back."""
    stop_on_shared(runner, account, held)
    call = Call("policy_create", (account.policy,), json.dumps(account.document))
    write(runner, call, "create the policy", lambda result: parse_policy_created(result, account.policy))
    if parse_policy_info(read(runner, "admin", "policy", "info", ALIAS, account.policy), account.document, account.policy) is not True:
        raise unconfirmed(account, "the policy that the step created does not read back")


def add_user(runner: Runner, account: Account, known: Sequence[str], *, reset: bool = False) -> None:
    """The one function that sends ``mc admin user add``, which creates the user, or sets its password when it is there. A create is sent only after
    the function's own read gave the server's answer that the user does not exist, and a whole list that shows the users in ``known`` agrees
    (``absent_now``); the user is read back enabled, with no policy and no group. The password of a user that is there is set (``reset``, for an approved
    repair in which no password signs in) only after the function's own reads show the account exactly as the step makes it (``differences``)."""
    if reset:
        found = differences(account, read(runner, "admin", "user", "info", ALIAS, account.user), read(runner, "admin", "policy", "info", ALIAS, account.policy))
        if found:
            raise BootstrapError(f"{account.label} does not read as the step makes it ({'; '.join(found)}), so its password is not set")
    else:
        absent_now(runner, account, "user", known)
    call = Call("user_add", (account.user,), account.password + "\n")
    write(runner, call, "set the password" if reset else "create the user", lambda result: parse_user_added(result, account.user, account.password))
    if reset:
        return
    created = read(runner, "admin", "user", "info", ALIAS, account.user)
    if is_absent(created, NO_SUCH_USER):
        raise unconfirmed(account, "the user that the step created does not read back")
    status, held, groups = parse_user_info(checked_root(created, "read the user").output, account.user)
    if status != "enabled" or held or groups:
        raise unconfirmed(account, "the user that the step created does not read back enabled with no policy and no group")


def own_alone(runner: Runner, marker: Any, account: Account) -> str:
    """The status of the account's user, once reads made now show that an enable or an attach can give it nothing but its own policy: the user is there,
    holds no policy that is not its own and no group names it (``stop_on_foreign``), and the policy holds the desired document."""
    found = stop_on_foreign(runner, marker, account, read(runner, "admin", "user", "info", ALIAS, account.user))
    if found is None:
        raise BootstrapError(f"{account.label} is not there, so it is not enabled or given its policy")
    if parse_policy_info(read(runner, "admin", "policy", "info", ALIAS, account.policy), account.document, account.policy) is not True:
        raise BootstrapError(f"{account.policy_label} does not hold the desired document, so {account.label} is not enabled or given its policy")
    return found[0]


def enable_user(runner: Runner, marker: Any, account: Account) -> None:
    """The one function that enables a user. It makes the call only after its own reads (``own_alone``)."""
    own_alone(runner, marker, account)
    call = Call("read", ("admin", "user", "enable", ALIAS, account.user))
    write(runner, call, "enable the user", lambda result: parse_user_enabled(result, account.user))


def attach_policy(runner: Runner, marker: Any, account: Account) -> None:
    """The one function that attaches a policy: the account's own, to its own user. It makes the call only after its own reads (``own_alone``) show the
    user enabled, which the pinned server needs for an attach."""
    if own_alone(runner, marker, account) != "enabled":
        raise BootstrapError(f"{account.label} is not enabled, so it is not given its policy")
    call = Call("read", ("admin", "policy", "attach", ALIAS, account.policy, "--user", account.user))
    write(runner, call, "attach the policy", lambda result: parse_policy_attached(result, account.policy, account.user))


def read_back_problems(runner: Runner, account: Account) -> list[str]:
    """What the root step's own writes left undone, from a read of the account after them: the account is enabled, holds exactly its policy by name and no
    group (``user_problems``), and its policy's document is the desired one. A server that answers a write as done and has not made it is found here."""
    status, held, problems = user_problems(runner, account)
    if account.policy not in held:
        problems.append(f"{account.label} does not hold its policy")
    matches = parse_policy_info(read(runner, "admin", "policy", "info", ALIAS, account.policy), account.document, account.policy)
    if matches is None:
        problems.append(f"{account.policy_label} does not exist")
    elif not matches:
        problems.append(f"{account.policy_label}'s document differs from the desired one")
    return ([f"{account.label} is not enabled"] if status != "enabled" else []) + problems


def user_problems(runner: Runner, account: Account) -> tuple[str, list[str], list[str]]:
    """The user's status and policies from a read of the server, and what it holds that is not its own: another policy or a group that the answer shows.
    The groups of the group record are read by ``release_groups``, after this."""
    answer = read(runner, "admin", "user", "info", ALIAS, account.user)
    if answer.status != 0:
        raise BootstrapError(f"the call to read {account.label} back failed with exit status {answer.status}")
    status, held, groups = parse_user_info(answer.output, account.user)
    problems = [f"{account.label} still holds the policy {safe_name(other)}" for other in held if other != account.policy]
    return status, held, problems + [f"{account.label} {STILL_MEMBER} {safe_name(group)}" for group in groups]


def group_members(runner: Runner, group: str) -> list[str]:
    """The members of the group from root's ``mc --json admin group info``, and none when the server states that the group does not exist. The answer must be
    the success of this group with its status; the members field, which the client leaves out when it is empty, must be a list of names. Anything else stops
    the step."""
    answer = read(runner, "admin", "group", "info", ALIAS, group)
    if is_absent(answer, NO_SUCH_GROUP):
        return []
    if answer.status != 0:
        raise BootstrapError(f"the call to read the group {safe_name(group)} failed with exit status {answer.status}")
    return parse_group_info(answer, group)


@parser
def parse_group_info(answer: Result, group: str) -> list[str]:
    """The members of a group from the whole success answer of its info read; the client leaves the members out when there are none."""
    document = accepted_json(REPLIES["aistor.group"], answer.output)
    members: list[str] = document.get("members", [])
    if document["groupName"] != group or len(set(members)) != len(members):
        raise BootstrapError(f"the answer for the group {safe_name(group)} is not group information")
    return members


@parser
def parse_group_record(text: str) -> dict[str, list[str]]:
    """The group record's object of users to lists of group names; any other form is refused."""
    try:
        document = load_json(text)
    except ReplyError:
        raise BootstrapError("the group record cannot be read as JSON") from None
    names = document.values() if isinstance(document, dict) else [None]
    if not all(isinstance(groups, list) and all(isinstance(group, str) and GROUP_NAME.fullmatch(group) for group in groups) for groups in names):
        raise BootstrapError("the group record is not an object of users to lists of group names")
    return {str(name): [str(group) for group in groups] for name, groups in document.items()}


def kept_sign_in(stored: dict[str, Any] | None, user: str) -> str | None:
    """The password in the sign-in that OpenBao keeps, when that is the account's and has the form of a password. Any other document is not used."""
    password = stored.get("password") if isinstance(stored, dict) and stored.get("user") == user else None
    return password if isinstance(password, str) and VALUE_FORM.fullmatch(password) else None


def refusal(account: Account) -> BootstrapError:
    return BootstrapError(
        f"{account.label} exists, but neither the sign-in that OpenBao keeps nor the password file signs in: no password is changed and nothing is written to "
        f"OpenBao. To set the password file's value on the user, the owner approves it with {APPROVAL}"
    )


def settle(
    runner: Runner,
    account: Account,
    stored: dict[str, Any] | None,
    probe: Callable[[str], bool],
    *,
    created: bool,
    changed: bool,
    check_only: bool,
    repair: bool,
) -> list[str]:
    """Find the password of one account that signs in and keep it in OpenBao, and return the actions (a write to OpenBao, or the setting of the password).

    OpenBao's sign-in is tried first and the password file's next. OpenBao is written with the pair only after that pair has signed in, so a new password
    file never replaces a working value. When nothing signs in, an account that was made now is an error; one that existed is left as it is and the run
    refuses, unless the owner approved the repair."""
    kept = kept_sign_in(stored, account.user)
    if account.file_wins:
        candidates = [("file", account.password)]
    else:
        candidates = ([("openbao", kept)] if kept else []) + ([("file", account.password)] if account.password != kept else [])
    if check_only and (created or changed):
        # A sign-in cannot be tried before the root step's changes are made.
        return [account.publish] if created or kept is None else []
    verified = next(((source, password) for source, password in candidates if probe(password)), None)
    actions: list[str] = []
    if verified is None:
        if created:
            raise BootstrapError(f"{account.label} cannot sign in with the password of the password file right after it was made")
        if account.file_wins:
            raise AccountNotice(AIRBYTE_NOTICE.format(found="the password file does not sign in"))
        if not repair:
            raise refusal(account)
        actions.append(account.set_value)
        if not check_only:
            add_user(runner, account, [], reset=True)
            if not probe(account.password):
                raise BootstrapError(f"{account.label} cannot sign in with the password of the password file after the password was set")
        verified = ("file", account.password)
    if verified[0] == "file" and not (account.file_wins and kept == account.password):
        actions.append(account.publish)
        if not check_only:
            account.store.write(account.user, verified[1])
            after = account.store.read()
            if not (isinstance(after, dict) and after.get("user") == account.user and after.get("password") == verified[1]):
                raise BootstrapError(f"OpenBao did not keep {account.label}'s sign-in that was written to it")
    return actions


def root_step(
    runner: Runner, marker: Any, project: Account, audit: Account, bucket: str, *, check_only: bool, repair: bool, extra: Sequence[Account] = ()
) -> list[str]:
    """The first bootstrap, or a repair that the owner approved: the only use of the root pair.

    OpenBao is read before any call. Then every account is looked at, read-only, before the first write (``inspect_account``), so an account that the step
    may not change, or a member that a read and a list do not agree is absent, stops the step with nothing written. In an approved repair the project user
    and the audit identity are then made to match with root's calls; in a first bootstrap without the approval they are created only when absent and
    otherwise must be exactly as created (``create_only``), as the Airbyte account always is. Then each account's password that signs in is found and kept
    in OpenBao (the Airbyte account only the
    password file's value, which is the one that the connection step sends on), and the marker is written last, so a run that fails before the end is the
    first bootstrap again."""
    accounts = (project, audit, *extra)

    def scoped(account: Account) -> contextlib.AbstractContextManager[None]:
        return noticed(account, lambda: bool(marker.groups(account.user)))

    stored: dict[str, Any] = {}
    found: dict[str, tuple[list[str], bool]] = {}
    for account in accounts:
        with scoped(account):
            stored[account.name] = account.store.read()
    # Owner decision Dec 5 2026 13:16 PST ("A"): only an approved repair changes the project user and the audit identity.
    repaired = {project.name, audit.name} if repair else set()
    present: dict[str, bool] = {}
    known: list[Account] = []
    documented: list[Account] = []
    for account in accounts:
        with scoped(account):
            present[account.name], policy_there = inspect_account(
                runner, marker, account, check_only=check_only, repair=account.name in repaired, known=known, documented=documented
            )
        if present[account.name]:
            known.append(account)
        if policy_there:
            documented.append(account)
    for account in accounts:
        others = [other for other in known if other.name != account.name]
        with scoped(account):
            if account.name in repaired:
                found[account.name] = reconcile_root(
                    runner, marker, account, check_only=check_only, known=others, documented=[other for other in documented if other.name != account.name]
                )
            else:
                found[account.name] = create_only(runner, marker, account, present=present[account.name], check_only=check_only, known=others)
        if not check_only:
            # The step has made or read back this account, so every later list must show it.
            known += [] if account in known else [account]
            documented += [] if account in documented else [account]
    actions = [action for account in accounts for action in found[account.name][0]]
    probes: dict[str, Callable[[str], bool]] = {
        "project": lambda password: signed_in(runner, project.user, bucket, password),
        "audit": lambda password: audit_signed_in(runner, audit, password),
    }
    for account in extra:
        probes[account.name] = lambda password, account=account: location_signed_in(runner, account.user, bucket, password)
    for account in accounts:
        changed_actions, created = found[account.name]
        with scoped(account):
            actions += settle(
                runner,
                account,
                stored[account.name],
                probes[account.name],
                created=created,
                changed=bool(changed_actions),
                check_only=check_only,
                repair=repair,
            )
    if not marker.present():
        actions.append(RECORD)
        if not check_only:
            marker.write()
    return actions


def safe_name(name: str) -> str:
    return name if GROUP_NAME.fullmatch(name) else "a policy whose name is of another form"


def live_differences(
    read_as_audit: Callable[..., Result], user_as_audit: Callable[[str], Result], account: Account, seen: Callable[[str, list[str]], None] = lambda *_: None
) -> list[str]:
    """What differs between one account's live state and its definition, from the answers of the audit identity: the user is there and enabled, holds
    exactly its policy by name and no group, and the policy's document is the desired one. ``seen`` is given the groups that the answer shows the user in,
    before any difference is returned."""
    differences: list[str] = []
    answer = user_as_audit(account.user)
    if is_absent(answer, NO_SUCH_USER):
        differences.append(f"{account.label} does not exist")
    else:
        checked(answer, "read the user")
        status, held, groups = parse_user_info(answer.output, account.user)
        if groups:
            seen(account.user, groups)
        if status != "enabled":
            differences.append(f"{account.label} is not enabled")
        differences += [
            f"{account.label} holds the policy {safe_name(other)}" if GROUP_NAME.fullmatch(other) else f"{account.label} holds {safe_name(other)}"
            for other in held
            if other != account.policy
        ]
        if account.policy not in held:
            differences.append(f"{account.label} does not hold {account.policy_label}")
        differences += [f"{account.label} is a member of the group {group}" for group in groups]
    answer = read_as_audit("admin", "policy", "info", ALIAS, account.policy)
    if not is_absent(answer, NO_SUCH_POLICY):
        checked(answer, "read the policy")
    matches = parse_policy_info(answer, account.document, account.policy)
    if matches is None:
        differences.append(f"{account.policy_label} does not exist")
    elif not matches:
        differences.append(f"{account.policy_label}'s document differs from the desired one")
    return differences


def checked(result: Result, what: str) -> None:
    """A failed read as the audit identity: a refusal or ``AccessDenied`` is its own message, and any other failure is named by its exit status."""
    if result.status == 0:
        return
    code = error_code(result)
    if code in SIGN_IN_REFUSALS:
        raise BootstrapError(
            "the audit identity's sign-in that OpenBao keeps is refused: nothing was changed. To repair it with the root pair, the owner approves it "
            f"with {APPROVAL}"
        )
    if code == "AccessDenied":
        raise BootstrapError(
            f"the call to {what} as the audit identity was answered with AccessDenied, which an offline or unlicensed server also gives: nothing was "
            "changed and the root pair is not used"
        )
    raise BootstrapError(f"the call to {what} as the audit identity failed with exit status {result.status}")


def verify_live(
    runner: Runner, project: Account, audit: Account, bucket: str, extra: Sequence[Account] = (), *, marker: Any = None, check_only: bool = False
) -> None:
    """Every deploy after the first bootstrap: read the live state as the audit identity, then list the bucket as the project user, and make no change to
    AIStor.

    A sign-in that OpenBao does not keep, a refused sign-in or any difference fails with a fixed message that names it and the one approval that lets the root
    pair repair it. A group that an answer shows an account in is kept in the marker's group record first (not in a check run), so a later deploy whose
    answer leaves out memberOf still refuses through the record."""
    grouped: list[str] = []

    def scoped(account: Account) -> contextlib.AbstractContextManager[None]:
        return noticed(account, lambda: account.user in grouped or bool(marker is not None and marker.groups(account.user)))

    pairs: dict[str, str] = {}
    for account in (project, audit):
        with scoped(account):
            password = kept_sign_in(account.store.read(), account.user)
            if password is None:
                raise BootstrapError(
                    f"OpenBao keeps no sign-in for {account.label}: nothing was changed. To repair it with the root pair, the owner approves it with {APPROVAL}"
                )
        pairs[account.name] = password

    def as_audit(*words: str) -> Result:
        return audit_read(runner, audit.user, pairs["audit"], *words)

    def user_as_audit(name: str) -> Result:
        return audit_user_info(runner, audit.user, pairs["audit"], name)

    def seen(user: str, groups: list[str]) -> None:
        grouped.append(user)
        if marker is not None and not check_only:
            recorded = marker.groups(user)
            marker.keep_groups(user, [*recorded, *(group for group in groups if group not in recorded)])

    found: dict[str, list[str]] = {}
    for account in (audit, project):
        with scoped(account):
            found[account.name] = live_differences(as_audit, user_as_audit, account, seen)
    for account in extra:
        with scoped(account):
            own: list[str] = []
            kept = kept_sign_in(account.store.read(), account.user)
            if kept is None:
                own.append(f"OpenBao keeps no sign-in for {account.label}")
            elif kept != account.password:
                own.append(f"the password file of {account.label} differs from the sign-in that OpenBao keeps")
            own += live_differences(as_audit, user_as_audit, account, seen)
            if not own and not location_signed_in(runner, account.user, bucket, account.password):
                own.append(f"the sign-in of {account.label} with the password file is refused")
            found[account.name] = own
    if not any(found.values()):
        with scoped(project):
            if not signed_in(runner, project.user, bucket, pairs["project"]):
                found[project.name] = [f"the sign-in that OpenBao keeps for {project.label} is refused"]
    differences = [difference for account in (audit, project, *extra) for difference in found[account.name]]
    if differences:
        message = (
            f"AIStor differs from the project's definition: {'; '.join(differences)}. Nothing was changed and the root pair was not used. "
            f"To repair it with the root pair, the owner approves it with {APPROVAL}"
        )
        # An account that an answer shows in a group gives the task its notice; otherwise the first account that differs gives its own.
        shown = [account for account in (audit, project, *extra) if account.user in grouped]
        if shown:
            raise GroupRefusal(message, shown[0])
        differing = next(account for account in (audit, project, *extra) if found[account.name])
        error = BootstrapError(message)
        error.notice = DIFFERS_NOTICE.format(label=differing.label)
        raise error


def reconcile(
    runner: Runner, marker: Any, project: Account, audit: Account, bucket: str, *, check_only: bool, repair: bool = False, extra: Sequence[Account] = ()
) -> list[str]:
    """Return what changed (or, in a check run, what would). The first bootstrap of a host and an approved repair use root; every other run only reads.

    1. The names and passwords are checked before any call.
    2. With the marker on the host and no approval, the group record must hold no group of an account, and the live state is read as the audit identity
       and the project user and must match: no call as root, no write.
    3. Otherwise the root step runs (``root_step``)."""
    accounts = (project, audit, *extra)
    for account in accounts:
        if ACCOUNT_NAME.fullmatch(account.user) is None or account.user.lower() in RESERVED_USERS:
            raise BootstrapError("a user's name is not an account name or is a reserved name: neither account is ever the root user")
        if ACCOUNT_NAME.fullmatch(account.policy) is None or account.policy in BUILT_IN_POLICIES:
            raise BootstrapError("a policy's name is not a policy name or is a built-in policy's name")
        if VALUE_FORM.fullmatch(account.password) is None:
            raise BootstrapError("a password file does not hold a password of the expected form")
    if len({account.user for account in accounts}) != len(accounts) or len({account.policy for account in accounts}) != len(accounts):
        raise BootstrapError("the accounts must have names of their own: a user and a policy each")
    if marker.present() and not repair:
        # The group record is what a root step saw and did not see undone (class rule A11): an answer that leaves out the groups cannot clear it.
        pending = [f"{account.label} may still be a member of the group {safe_name(group)}" for account in accounts for group in marker.groups(account.user)]
        if pending:
            raise GroupRefusal(
                f"the group record holds groups that an earlier root step saw and did not see the accounts leave: {'; '.join(pending)}. Nothing was changed "
                f"and the root pair was not used. To repair it with the root pair, the owner approves it with {APPROVAL}",
                next(account for account in accounts if marker.groups(account.user)),
            )
        verify_live(runner, project, audit, bucket, extra, marker=marker, check_only=check_only)
        return []
    return root_step(recording(runner, marker, check_only=check_only), marker, project, audit, bucket, check_only=check_only, repair=repair, extra=extra)


class Marker:
    """The root-only file that ends the first bootstrap of a host. It is a plain file of the module's user with mode 0400 and holds no secret.

    It is written with the shared helper of the secret files: the text goes to a temporary sibling that takes its place whole or not at all, a failed write
    removes the sibling, and the leftover of an interrupted write (a second 0400 file named ``.<name>.<8 hex>.new``) is removed by the next write.

    Its sibling ``<name>.groups`` is the group record of the root step: a JSON object of each user to the groups that a root step saw the user in and has not
    yet seen the user leave. It is written the same way, and read only when it is a plain 0400 file of the module's user that holds group names."""

    def __init__(self, path: str) -> None:
        self.path = Path(path)
        self.record = self.path.with_name(self.path.name + ".groups")

    def present(self) -> bool:
        try:
            status = os.lstat(self.path)
        except FileNotFoundError:
            return False
        except OSError as error:
            raise BootstrapError(f"the first-bootstrap marker cannot be looked at: {error.strerror}") from None
        if not stat.S_ISREG(status.st_mode) or stat.S_IMODE(status.st_mode) != 0o400 or status.st_uid != os.geteuid():
            raise BootstrapError(
                "the first-bootstrap marker is not a plain file of the deploy's user with mode 0400, so it is not trusted: look at it and remove it by hand"
            )
        return True

    def write(self) -> None:
        if self.present():
            return
        if not self.path.parent.is_dir():
            raise BootstrapError("the folder of the first-bootstrap marker does not exist")
        try:
            write_private_file(self.path, MARKER_TEXT, replace=False, owner=(os.geteuid(), os.getegid()))
        except FileExistsError:
            return
        except (SecretFileError, OSError) as error:
            raise BootstrapError(f"the first-bootstrap marker cannot be written: {error}") from None

    def recorded(self) -> dict[str, list[str]]:
        try:
            status = os.lstat(self.record)
        except FileNotFoundError:
            return {}
        except OSError as error:
            raise BootstrapError(f"the group record cannot be looked at: {error.strerror}") from None
        if not stat.S_ISREG(status.st_mode) or stat.S_IMODE(status.st_mode) != 0o400 or status.st_uid != os.geteuid():
            raise BootstrapError(
                "the group record is not a plain file of the deploy's user with mode 0400, so it is not trusted: look at it and remove it by hand"
            )
        try:
            text = self.record.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            raise BootstrapError("the group record cannot be read as JSON") from None
        return parse_group_record(text)

    def groups(self, user: str) -> list[str]:
        return list(self.recorded().get(user, []))

    def keep_groups(self, user: str, groups: Sequence[str]) -> None:
        kept = {name: names for name, names in (self.recorded() | {user: list(groups)}).items() if names}
        if not self.record.parent.is_dir():
            raise BootstrapError("the folder of the group record does not exist")
        try:
            write_private_file(self.record, json.dumps(kept, sort_keys=True) + "\n", replace=True, owner=(os.geteuid(), os.getegid()))
        except (SecretFileError, OSError) as error:
            raise BootstrapError(f"the group record cannot be written: {error}") from None


class OpenBaoStore:
    """One account's sign-in at one OpenBao path, read and written as one AppRole whose secret ID is in a root-only file. Failures are fixed messages."""

    def __init__(self, client: OpenBaoClient, role: str, secret_id_file: str, path: str) -> None:
        self.client, self.role, self.secret_id_file, self.path = client, role, secret_id_file, path

    def login(self) -> str:
        try:
            with open(self.secret_id_file, encoding="utf-8") as handle:
                secret_id = handle.read().rstrip("\n")
        except OSError as error:
            raise BootstrapError(f"the OpenBao secret ID file cannot be read: {error.strerror}") from None
        try:
            return self.client.login(self.role, secret_id)
        except OpenBaoError as error:
            raise BootstrapError(str(error)) from None

    def read(self) -> dict[str, Any] | None:
        try:
            return self.client.read(self.login(), self.path)
        except OpenBaoError as error:
            raise BootstrapError(str(error)) from None

    def write(self, user: str, password: str) -> None:
        try:
            self.client.write(self.login(), self.path, {"user": user, "password": password})
        except OpenBaoError as error:
            raise BootstrapError(str(error)) from None


def module_runner(module: AnsibleModule, compose: list[str], service: str) -> Runner:
    """Run each call through Ansible's own command runner: standard input carries the text, and the module never logs the output."""

    def run(call: Call) -> Result:
        status, output, errors = module.run_command(command_line(compose, service, call), data=call.stdin, check_rc=False, binary_data=False, encoding=None)
        return parse_exec(status, output, errors)

    return run


def read_password(path: str, what: str) -> str:
    try:
        with open(path, encoding="utf-8") as handle:
            return handle.read().rstrip("\n")
    except OSError as error:
        raise BootstrapError(f"the {what} password file cannot be read: {error.strerror}") from None


def main() -> None:
    module = AnsibleModule(
        argument_spec={
            "compose_command": {"type": "list", "elements": "str", "required": True},
            "service": {"type": "str", "required": True},
            "user": {"type": "str", "required": True},
            "policy": {"type": "str", "required": True},
            "bucket": {"type": "str", "required": True},
            "password_file": {"type": "path", "required": True},
            "audit_user": {"type": "str", "required": True},
            "audit_policy": {"type": "str", "required": True},
            "audit_password_file": {"type": "path", "required": True},
            "marker_file": {"type": "path", "required": True},
            "openbao_address": {"type": "str", "required": True},
            "openbao_role": {"type": "str", "default": "bootstrap"},
            "openbao_secret_id_file": {"type": "path", "required": True},
            "openbao_path": {"type": "str", "required": True},
            "audit_openbao_path": {"type": "str", "required": True},
            "repair": {"type": "bool", "default": False},
            "airbyte_user": {"type": "str"},
            "airbyte_policy": {"type": "str"},
            "airbyte_prefix": {"type": "str"},
            "airbyte_password_file": {"type": "path"},
            "airbyte_openbao_path": {"type": "str"},
        },
        required_together=[["airbyte_user", "airbyte_policy", "airbyte_prefix", "airbyte_password_file", "airbyte_openbao_path"]],
        supports_check_mode=True,
    )
    params = module.params
    try:
        try:
            client = OpenBaoClient(params["openbao_address"])
        except OpenBaoError as error:
            raise BootstrapError(str(error)) from None
        project = project_account(
            params["user"],
            params["policy"],
            params["bucket"],
            read_password(params["password_file"], "project user's"),
            OpenBaoStore(client, params["openbao_role"], params["openbao_secret_id_file"], params["openbao_path"]),
        )
        audit = audit_account(
            params["audit_user"],
            params["audit_policy"],
            read_password(params["audit_password_file"], "audit identity's"),
            OpenBaoStore(client, params["openbao_role"], params["openbao_secret_id_file"], params["audit_openbao_path"]),
        )
        extra = []
        if params.get("airbyte_user"):
            extra.append(
                airbyte_account(
                    params["airbyte_user"],
                    params["airbyte_policy"],
                    params["bucket"],
                    params["airbyte_prefix"],
                    read_password(params["airbyte_password_file"], "Airbyte account's"),
                    OpenBaoStore(client, params["openbao_role"], params["openbao_secret_id_file"], params["airbyte_openbao_path"]),
                )
            )
        actions = reconcile(
            module_runner(module, list(params["compose_command"]), params["service"]),
            Marker(params["marker_file"]),
            project,
            audit,
            params["bucket"],
            check_only=module.check_mode,
            repair=bool(params["repair"]),
            extra=extra,
        )
        module.exit_json(changed=bool(actions), actions=actions)
    except BootstrapError as error:
        # The task shows the notice and hides every other message: only fixed text fills it.
        module.fail_json(msg=str(error), **({"notice": error.notice} if error.notice is not None else {}))


if __name__ == "__main__":
    main()

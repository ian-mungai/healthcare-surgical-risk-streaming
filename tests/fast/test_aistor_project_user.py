"""The AIStor bootstrap uses the root pair once per host, and every later deploy checks the live state as a read-only audit identity.

This is the only use of the root pair: the module's root calls run ``mc`` inside the AIStor container, which reads the root files from its own secrets
mount, so the root pair is never an argument, never in the module's environment and never on the host's command line. The root step makes the project user,
its policy and the read-only audit identity, and only on the first bootstrap of a host (the marker file is absent) or for one deploy that the owner
approved (``repair``). After that a redeploy reads the live state as the audit identity and the project user, makes no call as root and no write, and fails
with a fixed message that names each difference. The cases hold what the bootstrap can get wrong: a policy wider than what the pinned Terraform provider
calls, a root value or a password on the host's command line, a user that is created again when it already matches, a user or a policy that is made because
a read failed and not because it is absent, a user that keeps a policy or a group that is not its own (a group that the user's answer leaves out included),
a disabled user that is enabled before its extra access is gone, a drifted live state that a redeploy accepts because of a saved digest, a refused sign-in
or ``AccessDenied`` that sends the deploy to root, a write in a check run and a failure message that carries output. The stand-in server answers the
module's calls and keeps what the calls changed, so a second run shows that nothing changes. The real ``mc`` calls are the host run's job.
"""

from __future__ import annotations

import ast
import contextlib
import copy
import functools
import importlib.util
import itertools
import json
import os
import re
import stat
import sys
import tempfile
import traceback
import unittest
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

from scripts.exact_framing import curl_reply
from tests.fast.ansible_paths import shared_module
from tests.fast.framing_wire import curl_like, declared
from tests.fast.notice_claims import CLAIMS, TRUE_TEXTS, claims_a_write

ROOT = Path(__file__).resolve().parents[2]
MODULE = ROOT / "ansible" / "roles" / "compose_stack" / "library" / "aistor_project_user.py"
BUCKET = "example-project"
USER = "project_user"
POLICY = "project_bucket"
AUDIT_USER = "project_audit"
AUDIT_POLICY = "project_audit_read"
PROJECT_VALUE = "example-project-password-0123456789abcdef"
AUDIT_VALUE = "example-audit-password-0123456789abcdef"
ROOT_FIRST = "example-root-user-0123456789abcdef"
ROOT_SECOND = "example-root-password-0123456789abcdef"
COMPOSE = ["docker", "compose", "--project-directory", "/opt/platform/compose"]


def mc_error(code: str, message: str = "text") -> str:
    """The client's JSON error of a refused admin call: ``cause.error`` is madmin's whole ``ErrorResponse``."""
    error = {"Code": code, "Message": message, "BucketName": "", "Key": "", "RequestID": "0", "HostID": "0", "Region": ""}
    cause = {"message": message, "error": error}
    return json.dumps({"status": "error", "error": {"message": "Unable to read.", "cause": cause, "type": "fatal"}})


NO_SUCH_USER = mc_error("XMinioAdminNoSuchUser", "The specified user does not exist.")
NO_SUCH_POLICY = mc_error("XMinioAdminNoSuchPolicy", "The canned policy does not exist.")
NO_SUCH_GROUP = mc_error("XMinioAdminNoSuchGroup", "The specified group does not exist.")
EMPTY_POLICY = {"PolicyName": "", "Policy": None}
NOT_AN_ANSWER = "mc: <ERROR> Unable to initialize admin connection. Get http://127.0.0.1:9000: connection refused"

# Each action of the project's policy with the call of the pinned provider (aminueza/minio v3.46.2, files under minio/) that needs it, and nothing else. A call
# that is not in this table is not in the policy. Bucket: resource_minio_s3_bucket.go. Versioning: resource_minio_s3_bucket_versioning.go. The minio-go calls
# named are the library's own S3 requests for each client call.
PROVIDER_CALLS = {
    "s3:CreateBucket": "bucket:197 MakeBucket",
    "s3:ListBucket": "bucket:191 and bucket:361 BucketExists (HeadBucket), versioning:151 BucketExists, bucket:832 ListObjects without versions",
    "s3:ListBucketVersions": "bucket:812 and bucket:835 ListObjects with WithVersions, before RemoveBucket",
    "s3:GetBucketLocation": "bucket:788 waitForBucketReady (GetBucketLocation), called by bucket:217 and versioning:92",
    "s3:GetBucketTagging": "bucket:327 GetBucketTagging when the resource is read",
    "s3:GetBucketPolicy": "versioning:120 and versioning:123 GetBucketPolicy after SetBucketVersioning (an error is ignored there)",
    "s3:DeleteBucketPolicy": "bucket:658 SetBucketPolicy with an empty policy, which minio-go sends as a DELETE of the policy: acl = private",
    "s3:GetBucketVersioning": "versioning:164 and versioning:179 GetBucketVersioning",
    "s3:PutBucketVersioning": "versioning:98 SetBucketVersioning and versioning:231 SuspendVersioning",
    "s3:DeleteBucket": "bucket:478 RemoveBucket when the bucket is destroyed (force_destroy = false)",
}
# The audit identity's actions, each with the handler that needs it. The raw GetUserInfo request (``mc admin user info`` is not used: it also needs
# admin:GetGroup) gives the groups too; ``mc admin policy info`` calls InfoCannedPolicy. Sources: github.com/minio/pkg policy/admin-action.go (commit
# e87292ba) and github.com/minio/minio cmd/admin-handlers-users.go (commit 7aac2a2c). No other admin action and no S3 action is in the policy.
ADMIN_CALLS = {
    "admin:GetUser": "admin-action.go:104-105 GetUserAdminAction, required by GetUserInfo (admin-handlers-users.go:204) for the raw user-info request",
    "admin:GetPolicy": "admin-action.go:175-176 GetPolicyAdminAction, required by InfoCannedPolicy (admin-handlers-users.go:1558) for mc admin policy info",
}


def load_module() -> ModuleType:
    shared_module("openbao_client")
    shared_module("secret_files")
    spec = importlib.util.spec_from_file_location("aistor_project_user", MODULE)
    if spec is None or spec.loader is None:
        raise ImportError(str(MODULE))
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


bootstrap: Any = load_module()


AUTH_ERROR = "InvalidAccessKeyId"
BUILT_IN = ("consoleAdmin", "diagnostics", "readonly", "readwrite", "writeonly")
PUBLISH = "write the project user's sign-in to OpenBao"
PUBLISH_AUDIT = "write the audit identity's sign-in to OpenBao"
RECORD = "record the first bootstrap on the host"
SET_VALUE = "set the project user's password to the one of the password file"
SET_AUDIT_VALUE = "set the audit user's password to the one of the password file"
FIRST_ACTIONS = [
    "create the policy",
    "create the user",
    "attach the policy to the user",
    "create the audit policy",
    "create the audit user",
    "attach the audit policy to the audit user",
    PUBLISH,
    PUBLISH_AUDIT,
    RECORD,
]
AIRBYTE_USER = "airbyte_landing"
AIRBYTE_POLICY = "airbyte_landing_prefix"
AIRBYTE_VALUE = "example-airbyte-password-0123456789abcdef"
AIRBYTE_PREFIX = "landing"
AIRBYTE_PUBLISH = "write the airbyte user's sign-in to OpenBao"
OTHER_VALUE = "example-older-password-0123456789abcdef"
LOST_VALUE = "example-regenerated-password-0123456789abcdef"
APPROVAL = "--aistor-repair"


def printed(status: int, body: str) -> Any:
    """What the raw request's curl prints, with exit status 0, for a whole answer of ``status`` with ``body``: its header block and the body, as exact bytes."""
    return bootstrap.Result(0, "", curl_like(declared(status, body.encode()), include=True, write_out=False, raw=True))


def printed_as(text: str) -> Any:
    """``printed`` for a case written as the body, a new line and the status; a case with no HTTP status at its end is what curl printed, and no reply."""
    body, _, status = text.rpartition("\n")
    return printed(int(status), body) if re.fullmatch(r"[1-5][0-9]{2}", status) and "\n" in text else bootstrap.Result(0, text, text.encode())


def user_body(body: dict[str, Any]) -> str:
    """The raw ``GetUserInfo`` body: madmin's ``UserInfo`` always writes ``updatedAt``."""
    return json.dumps({"updatedAt": "2026-11-25T00:00:00Z"} | body)


def s3_client_error(code: str, bucket: str = "") -> Any:
    """A failed ``mc ls`` whose ``cause.error`` is minio-go's whole ``ErrorResponse`` with this code."""
    error = {name: "" for name in ("Message", "Key", "Resource", "RequestID", "HostID", "Region", "Server")} | {"Code": code, "BucketName": bucket}
    cause = {"message": "text", "error": error}
    return bootstrap.Result(1, json.dumps({"status": "error", "error": {"message": "Unable to list folder.", "cause": cause, "type": "error"}}))


S3_REST = "<Resource>/r</Resource><RequestId>0</RequestId><HostId>0</HostId>"


def whole_error(body: str) -> str:
    """An S3 error body with the elements that the server always writes, where the case leaves them out."""
    return body if "<Resource>" in body else body.replace("</Error>", S3_REST + "</Error>")


def raw_error(code: str, status: int) -> Any:
    """The answer of a raw admin request that the server refused: its JSON error (``writeErrorResponseJSON``) with the HTTP status."""
    body = {"Code": code, "Message": "text", "Resource": "/minio/admin/v3/user-info", "RequestId": "0", "HostId": "0"}
    return printed(status, json.dumps(body))


def error_answer(code: str) -> Any:
    return bootstrap.Result(1, mc_error(code))


# The client's time of an answer that reads no user record (a write, a list line), and of one that does, as the pinned client prints them.
NO_TIME = "0001-01-01T00:00:00Z"
READ_TIME = "2026-11-25T00:00:00.000000000Z"
# The pinned server's refusal of a policy attach for a user that is disabled: the client's failure status and this whole answer.
DISABLED_REFUSAL = json.dumps(
    {
        "status": "error",
        "error": {
            "message": "Unable to make user/group policy association.",
            "cause": json.loads(mc_error("XMinioAdminNoSuchUser", "The specified user does not exist."))["error"]["cause"],
            "type": "fatal",
        },
    }
)


# The answers of the pinned server and client (mc RELEASE.2026-09-19T15-24-59Z, minio RELEASE.2026-09-19T17-05-25Z) as a run against the pinned image
# printed them, each with the form of ``REPLIES`` that takes it and the exit status of its call. Every name, time, request and host identifier is made up,
# and the password that the answer of a user's create repeats is ``<VALUE>``. A raw answer is the whole output of ``curl --include --raw``.
REAL: dict[str, tuple[str, int, str]] = {
    "user new": ("aistor.user", 0, ('{"status":"success","accessKey":"project_user","userStatus":"enabled","updatedAt":"2026-11-25T00:00:00.111111111Z"}\n')),
    "user disabled with policies and a group": (
        "aistor.user",
        0,
        (
            '{"status":"success","accessKey":"project_user","policyName":"project_bucket,readonly","userStatus":"disabled",'
            '"memberOf":[{"name":"example_group"}],"updatedAt":"2026-11-25T00:00:00.111111111Z"}\n'
        ),
    ),
    "user in a group": (
        "aistor.user",
        0,
        (
            '{"status":"success","accessKey":"project_user","userStatus":"enabled","memberOf":[{"name":"example_group"}],"u'
            'pdatedAt":"2026-11-25T00:00:00.111111111Z"}\n'
        ),
    ),
    "user with its policy": (
        "aistor.user",
        0,
        ('{"status":"success","accessKey":"project_user","policyName":"project_bucket","userStatus":"enabled","updatedAt":"2026-11-25T00:00:00.111111111Z"}\n'),
    ),
    "user list": (
        "aistor.user",
        0,
        (
            '{"status":"success","accessKey":"project_audit","userStatus":"enabled","updatedAt":"0001-01-01T00:00:00Z"}\n{"s'
            'tatus":"success","accessKey":"project_user","userStatus":"enabled","updatedAt":"0001-01-01T00:00:00Z"}\n'
        ),
    ),
    "policy": (
        "aistor.policy",
        0,
        (
            '{"status":"success","policy":"project_bucket","policyInfo":{"PolicyName":"project_bucket","Policy":{"Version":'
            '"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutBucketVersioning","s3:DeleteBucket","s3:DeleteBuc'
            'ketPolicy","s3:GetBucketPolicy","s3:GetBucketTagging","s3:GetBucketVersioning","s3:ListBucket","s3:CreateBucke'
            't","s3:GetBucketLocation","s3:ListBucketVersions"],"Resource":["arn:aws:s3:::example-project"]}]},"CreateDate"'
            ':"2026-11-25T00:00:00.111Z","UpdateDate":"2026-11-25T00:00:00.111Z"},"isGroup":false}\n'
        ),
    ),
    "policy list": (
        "aistor.policy_line",
        0,
        (
            '{"status":"success","policy":"consoleAdmin","policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"st'
            'atus":"success","policy":"consolereadonly","policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"sta'
            'tus":"success","policy":"diagnostics","policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"status":'
            '"success","policy":"readonly","policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"status":"success'
            '","policy":"tablesReadOnly","policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"status":"success",'
            '"policy":"project_audit_read","policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"status":"success'
            '","policy":"readwrite","policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"status":"success","poli'
            'cy":"tablesReadWrite","policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"status":"success","polic'
            'y":"writeonly","policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"status":"success","policy":"iam'
            'Admin","policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"status":"success","policy":"infraAdmin"'
            ',"policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"status":"success","policy":"replicationAdmin"'
            ',"policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"status":"success","policy":"project_bucket","'
            'policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"status":"success","policy":"securityAuditAdmin"'
            ',"policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n{"status":"success","policy":"tablesAdmin","pol'
            'icyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n'
        ),
    ),
    "group": ("aistor.group", 0, '{"status":"success","groupName":"example_group","members":["project_user"],"groupStatus":"enabled"}\n'),
    "group with no member": ("aistor.group", 0, '{"status":"success","groupName":"example_group","groupStatus":"enabled"}\n'),
    "no such user": (
        "aistor.error",
        1,
        (
            '{"status":"error","error":{"message":"Unable to get user info.","cause":{"message":"The specified user does no'
            't exist.","error":{"Code":"XMinioAdminNoSuchUser","Message":"The specified user does not exist.","BucketName":'
            '"","Key":"","RequestID":"18F4A00000000001","HostID":"000000000000000000000000000000000000000000000000000000000'
            '0000001","Region":""}},"type":"fatal"}}\n\n'
        ),
    ),
    "no such policy": (
        "aistor.error",
        1,
        (
            '{"status":"error","error":{"message":"Unable to fetch policy.","cause":{"message":"The canned policy does not '
            'exist.","error":{"Code":"XMinioAdminNoSuchPolicy","Message":"The canned policy does not exist.","BucketName":"'
            '","Key":"","RequestID":"18F4A00000000001","HostID":"0000000000000000000000000000000000000000000000000000000000'
            '000001","Region":""}},"type":"fatal"}}\n\n'
        ),
    ),
    "no such group": (
        "aistor.error",
        1,
        (
            '{"status":"error","error":{"message":"Unable to fetch group info.","cause":{"message":"The specified group doe'
            's not exist.","error":{"Code":"XMinioAdminNoSuchGroup","Message":"The specified group does not exist.","Bucket'
            'Name":"","Key":"","RequestID":"18F4A00000000001","HostID":"000000000000000000000000000000000000000000000000000'
            '0000000000001","Region":""}},"type":"fatal"}}\n\n'
        ),
    ),
    "attach refused for a disabled user": (
        "aistor.error",
        1,
        (
            '{"status":"error","error":{"message":"Unable to make user/group policy association.","cause":{"message":"The s'
            'pecified user does not exist.","error":{"Code":"XMinioAdminNoSuchUser","Message":"The specified user does not '
            'exist.","BucketName":"","Key":"","RequestID":"18F4A00000000001","HostID":"000000000000000000000000000000000000'
            '0000000000000000000000000001","Region":""}},"type":"fatal"}}\n\n'
        ),
    ),
    "listing refused": (
        "aistor.error",
        1,
        (
            '{"status":"error","error":{"message":"Unable to list folder.","cause":{"message":"Access Denied.","error":{"Co'
            'de":"AccessDenied","Message":"Access Denied.","BucketName":"example-project","Key":"","Resource":"","RequestID'
            '":"18F4A00000000001","HostID":"0000000000000000000000000000000000000000000000000000000000000001","Region":"","'
            'Server":""}},"type":"error"}}\n'
        ),
    ),
    "bucket refused without a license": (
        "aistor.error",
        1,
        (
            '{"status":"error","error":{"message":"Unable to make bucket `aistor/example-project`.","cause":{"message":"Acc'
            "ess denied. No license is installed. Please install a valid license using 'mc license update' to enable servic"
            'e.","error":{"Code":"AccessDenied","Message":"Access denied. No license is installed. Please install a valid l'
            'icense using \'mc license update\' to enable service.","BucketName":"","Key":"","Resource":"/example-project/","'
            'RequestID":"18F4A00000000001","HostID":"0000000000000000000000000000000000000000000000000000000000000001","Reg'
            'ion":"","Server":"MinIO AIStor"}},"type":"error"}}\n'
        ),
    ),
    "raw user": (
        "aistor.raw_user",
        0,
        (
            "HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Length: 65\r\nContent-Type: application/json\r\nServer: MinIO AISto"
            "r\r\nStrict-Transport-Security: max-age=31536000; includeSubDomains\r\nVary: Origin\r\nVary: Accept-Encoding\r\nX-Amz-"
            "Id-2: 0000000000000000000000000000000000000000000000000000000000000001\r\nX-Amz-Request-Id: 18F4A00000000001\r\nX-"
            'Content-Type-Options: nosniff\r\nX-Xss-Protection: 1; mode=block\r\nDate: Wed, 25 Nov 2026 00:00:00 GMT\r\n\r\n{"statu'
            's":"enabled","updatedAt":"2026-11-25T00:00:00.111111111Z"}'
        ),
    ),
    "raw user with its policy": (
        "aistor.raw_user",
        0,
        (
            "HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Length: 95\r\nContent-Type: application/json\r\nServer: MinIO AISto"
            "r\r\nStrict-Transport-Security: max-age=31536000; includeSubDomains\r\nVary: Origin\r\nVary: Accept-Encoding\r\nX-Amz-"
            "Id-2: 0000000000000000000000000000000000000000000000000000000000000001\r\nX-Amz-Request-Id: 18F4A00000000001\r\nX-"
            'Content-Type-Options: nosniff\r\nX-Xss-Protection: 1; mode=block\r\nDate: Wed, 25 Nov 2026 00:00:00 GMT\r\n\r\n{"polic'
            'yName":"project_bucket","status":"enabled","updatedAt":"2026-11-25T00:00:00.111111111Z"}'
        ),
    ),
    "raw access denied": (
        "aistor.raw_error",
        0,
        (
            "HTTP/1.1 403 Forbidden\r\nAccept-Ranges: bytes\r\nContent-Length: 197\r\nContent-Type: application/json\r\nServer: Min"
            "IO AIStor\r\nStrict-Transport-Security: max-age=31536000; includeSubDomains\r\nVary: Origin\r\nVary: Accept-Encoding"
            "\r\nX-Amz-Id-2: 0000000000000000000000000000000000000000000000000000000000000001\r\nX-Amz-Request-Id: 18F4A0000000"
            "0001\r\nX-Content-Type-Options: nosniff\r\nX-Xss-Protection: 1; mode=block\r\nDate: Wed, 25 Nov 2026 00:00:00 GMT\r\n\r"
            '\n{"Code":"AccessDenied","Message":"Access Denied.","Resource":"/minio/admin/v3/user-info","RequestId":"18F4A00'
            '000000001","HostId":"0000000000000000000000000000000000000000000000000000000000000001"}\n'
        ),
    ),
    "raw wrong password": (
        "aistor.raw_error",
        0,
        (
            "HTTP/1.1 403 Forbidden\r\nAccept-Ranges: bytes\r\nContent-Length: 305\r\nContent-Type: application/json\r\nServer: Min"
            "IO AIStor\r\nStrict-Transport-Security: max-age=31536000; includeSubDomains\r\nVary: Origin\r\nVary: Accept-Encoding"
            "\r\nX-Amz-Id-2: 0000000000000000000000000000000000000000000000000000000000000001\r\nX-Amz-Request-Id: 18F4A0000000"
            "0001\r\nX-Content-Type-Options: nosniff\r\nX-Xss-Protection: 1; mode=block\r\nDate: Wed, 25 Nov 2026 00:00:00 GMT\r\n\r"
            '\n{"Code":"SignatureDoesNotMatch","Message":"The request signature we calculated does not match the signature y'
            'ou provided. Check your key and signing method.","Resource":"/minio/admin/v3/user-info","RequestId":"18F4A0000'
            '0000001","HostId":"0000000000000000000000000000000000000000000000000000000000000001"}\n'
        ),
    ),
    "raw disabled": (
        "aistor.raw_error",
        0,
        (
            "HTTP/1.1 403 Forbidden\r\nAccept-Ranges: bytes\r\nContent-Length: 249\r\nContent-Type: application/json\r\nServer: Min"
            "IO AIStor\r\nStrict-Transport-Security: max-age=31536000; includeSubDomains\r\nVary: Origin\r\nVary: Accept-Encoding"
            "\r\nX-Amz-Id-2: 0000000000000000000000000000000000000000000000000000000000000001\r\nX-Amz-Request-Id: 18F4A0000000"
            "0001\r\nX-Content-Type-Options: nosniff\r\nX-Xss-Protection: 1; mode=block\r\nDate: Wed, 25 Nov 2026 00:00:00 GMT\r\n\r"
            '\n{"Code":"InvalidAccessKeyId","Message":"Your account is disabled; please contact your administrator.","Resour'
            'ce":"/minio/admin/v3/user-info","RequestId":"18F4A00000000001","HostId":"0000000000000000000000000000000000000'
            '000000000000000000000000001"}\n'
        ),
    ),
    "location refused without a license": (
        "aistor.s3_error",
        0,
        (
            "HTTP/1.1 403 Forbidden\r\nAccept-Ranges: bytes\r\nContent-Length: 378\r\nContent-Type: application/xml\r\nServer: MinI"
            "O AIStor\r\nStrict-Transport-Security: max-age=31536000; includeSubDomains\r\nX-Amz-Id-2: 000000000000000000000000"
            "0000000000000000000000000000000000000001\r\nX-Amz-Request-Id: 18F4A00000000001\r\nX-Content-Type-Options: nosniff\r"
            '\nX-Xss-Protection: 1; mode=block\r\nDate: Wed, 25 Nov 2026 00:00:00 GMT\r\n\r\n<?xml version="1.0" encoding="UTF-8"?'
            ">\n<Error><Code>AccessDenied</Code><Message>Access denied. No license is installed. Please install a valid lice"
            "nse using &#39;mc license update&#39; to enable service.</Message><Resource>/example-project</Resource><Reques"
            "tId>18F4A00000000001</RequestId><HostId>0000000000000000000000000000000000000000000000000000000000000001</Host"
            "Id></Error>"
        ),
    ),
    "policy created": (
        "aistor.policy_created",
        0,
        '{"status":"success","policy":"project_bucket","policyInfo":{"PolicyName":"","Policy":null},"isGroup":false}\n',
    ),
    "user added": (
        "aistor.user_added",
        0,
        ('{"status":"success","accessKey":"project_user","secretKey":"<VALUE>","userStatus":"enabled","updatedAt":"0001-01-01T00:00:00Z"}\n'),
    ),
    "user enabled": ("aistor.user_enabled", 0, '{"status":"success","accessKey":"project_user","updatedAt":"0001-01-01T00:00:00Z"}\n'),
    "policy attached": ("aistor.policy_attached", 0, '{"status":"success","policiesAttached":["project_bucket"],"user":"project_user"}\n'),
    "holders of a policy that nobody holds": ("aistor.policy_holders", 0, '{"status":"success","result":{"timestamp":"2026-11-25T00:00:00.111111111Z"}}\n'),
    "holders one user": (
        "aistor.policy_holders",
        0,
        '{"status":"success","result":{"timestamp":"2026-11-25T00:00:00.11111111Z","policyMappings":[{"policy":"p_one","users":["user_one"],"groups":null}]}}\n',
    ),
    "holders two users": (
        "aistor.policy_holders",
        0,
        (
            '{"status":"success","result":{"timestamp":"2026-11-25T00:00:00.111111111Z","policyMappings":'
            '[{"policy":"p_one","users":["user_one","user_two"],"groups":null}]}}\n'
        ),
    ),
    "holders two users and a group": (
        "aistor.policy_holders",
        0,
        (
            '{"status":"success","result":{"timestamp":"2026-11-25T00:00:00.111111111Z","policyMappings":'
            '[{"policy":"p_one","users":["user_one","user_two"],"groups":["group_one"]}]}}\n'
        ),
    ),
}
# The forms for which that run holds no answer: a server without a license lists no bucket and gives no location.
NOT_IN_EVIDENCE = {"aistor.listing_row", "aistor.location"}
REAL_GROUP = "example_group"


def real(name: str, value: str = PROJECT_VALUE) -> Any:
    """The call's result for the real answer ``name``, with ``value`` as the password that a create's answer repeats."""
    _, status, text = REAL[name]
    text = text.replace("<VALUE>", value)
    return bootstrap.Result(status, text, text.encode())


def real_documents(name: str) -> list[str]:
    """The documents of the real answer ``name`` that its form takes one by one: the body of a raw answer, each line of a list, or the whole text."""
    answer = real(name)
    if answer.output.startswith("HTTP/"):
        return [curl_reply(answer.raw)[1]]
    return answer.output.splitlines() if name.endswith(" list") else [answer.output]


# The whole answer of ``mc ls --json`` for a bucket that does not exist, as the pinned AIStor client gave it on the host; only the bucket's name is masked.
LIVE_NO_BUCKET = (
    '{"status": "error", "error": {"message": "Unable to list bucket.", '
    '"cause": {"message": "Bucket `<BUCKET>` does not exist.", "error": {"Bucket": "<BUCKET>"}}, "type": "error"}}'
)
REMOVED = object()


def no_bucket_answer(bucket: str, status: int = 1) -> Any:
    return bootstrap.Result(status, LIVE_NO_BUCKET.replace("<BUCKET>", bucket) + "\n")


def changed_answer(*path: str, to: Any) -> Any:
    """The live answer for the project's bucket with one field set to another value, added or removed."""
    document = json.loads(no_bucket_answer(BUCKET).output)
    holder = document
    for key in path[:-1]:
        holder = holder[key]
    if to is REMOVED:
        del holder[path[-1]]
    else:
        holder[path[-1]] = to
    return bootstrap.Result(1, json.dumps(document) + "\n")


def written(call: Any) -> dict[str, Any]:
    """The success answer of a write: ``userPolicyMessage``, ``userMessage`` or ``policyAssociationMessage`` of the client."""
    words = list(call.arguments)
    if call.kind == "policy_create":
        return {"status": "success", "policy": words[0], "policyInfo": EMPTY_POLICY, "isGroup": False}
    if call.kind == "user_add":
        return {"status": "success", "accessKey": words[0], "secretKey": call.stdin.rstrip("\n"), "userStatus": "enabled", "updatedAt": NO_TIME}
    if words[:3] == ["admin", "policy", "attach"]:
        return {"status": "success", "policiesAttached": [words[4]], "user": words[6]}
    return {"status": "success", "accessKey": words[4], "updatedAt": NO_TIME}


@dataclass
class Server:
    """A stand-in for the calls of the module: it keeps the policies, the users, each user's policies, groups, status and password, as AIStor would.

    A call of the kind ``audit`` is answered as AIStor answers an admin call of that user: an unknown or disabled user or a wrong password is an S3 error
    code, and a user whose policies do not allow the admin action is ``AccessDenied``."""

    policies: dict[str, dict[str, Any]] = field(default_factory=dict)
    users: dict[str, dict[str, Any]] = field(default_factory=dict)
    calls: list[Any] = field(default_factory=list)
    fail_on: str = ""
    fail_words: tuple[str, ...] = ()
    unreadable: tuple[str, ...] = ()
    order: list[str] = field(default_factory=list)
    bucket_exists: bool = True
    sign_in_answer: Any = None
    audit_answer: Any = None
    # Writes, by their first three words (or a call kind of one word, such as policy_create), that the server acknowledges (exit status 0) and does not apply.
    acknowledged_only: tuple[tuple[str, ...], ...] = ()
    # A policy read that answers with another name and document than the policy holds: policy -> (the name answered, the document answered).
    answered: dict[str, tuple[str, dict[str, Any]]] = field(default_factory=dict)
    # Writes that the server answers as done and does not make: any of "policy_create", "attach", "enable".
    stuck: set[str] = field(default_factory=set)
    # Every user answer leaves out memberOf, as an answer of a deploy without the approval can, and a forced answer of ``admin group info``.
    omits_groups: bool = False
    group_answer: Any = None
    known_groups: set[str] = field(default_factory=set)
    # The policies that each group holds (a group that is not named here holds readwrite), and a forced answer of ``admin policy entities``.
    group_policies: dict[str, list[str]] = field(default_factory=dict)
    holders_answer: Any = None

    def __call__(self, call: Any) -> Any:
        self.calls.append(call)
        words = list(call.arguments)
        kind = call.kind
        if self.fail_on and self.fail_on == kind:
            return bootstrap.Result(1, f"leaked {ROOT_SECOND} {PROJECT_VALUE}")
        if kind == "read" and self.fail_words and tuple(words[: len(self.fail_words)]) == self.fail_words:
            return bootstrap.Result(1, f"leaked {ROOT_SECOND} {PROJECT_VALUE}")
        if kind == "read" and self.unreadable and tuple(words[: len(self.unreadable)]) == self.unreadable:
            return bootstrap.Result(1, NOT_AN_ANSWER)
        if kind == "sign_in":
            return self.sign_in(words, call.stdin.rstrip("\n"))
        if kind == "audit":
            return self.audit(words[0], words[1:], call.stdin.rstrip("\n"))
        if kind == "audit_user":
            return self.raw_user(words[0], words[1], call.stdin.rstrip("\n"))
        if kind == "location":
            return self.location(words[0], call.stdin.rstrip("\n"), words[1])
        if kind == "read" and words[:3] in (["admin", "user", "list"], ["admin", "policy", "list"]):
            return self.listing(words[1])
        if kind == "read" and words[:3] in (["admin", "policy", "info"], ["admin", "user", "info"]):
            return self.info(words)
        if kind == "read" and words[:3] == ["admin", "group", "info"]:
            return self.group_info(words[4])
        if kind == "read" and words[:3] == ["admin", "policy", "entities"]:
            return self.holders(words[5])
        self.order.append(kind if kind != "read" else " ".join(words[:3]))
        if kind == "read" and words[:3] == ["admin", "policy", "attach"] and self.users[words[6]]["status"] == "disabled":
            return bootstrap.Result(1, DISABLED_REFUSAL + "\n")
        if (kind == "read" and tuple(words[:3]) in self.acknowledged_only) or (kind,) in self.acknowledged_only:
            return bootstrap.Result(0, json.dumps(written(call)) + "\n")
        if kind == "policy_create":
            if "policy_create" not in self.stuck:
                self.policies[words[0]] = json.loads(call.stdin)
        elif kind == "user_add":
            existing = self.users.get(words[0])
            if existing is not None:
                existing["password"] = call.stdin.rstrip("\n")
            else:
                self.users[words[0]] = {"status": "enabled", "policies": [], "groups": [], "password": call.stdin.rstrip("\n")}
        elif kind == "read" and words[:3] == ["admin", "policy", "attach"]:
            if "attach" not in self.stuck:
                self.users[words[6]]["policies"].append(words[4])
        elif kind == "read" and words[:3] == ["admin", "user", "enable"]:
            if "enable" not in self.stuck:
                self.users[words[4]]["status"] = "enabled"
        else:
            raise AssertionError(f"the module made a call that the stand-in does not know: {kind} {words}")
        return bootstrap.Result(0, json.dumps(written(call)) + "\n")

    def info(self, words: list[str]) -> Any:
        """The answer of ``mc --json admin user info`` or ``admin policy info``."""
        if words[:3] == ["admin", "policy", "info"]:
            document = self.policies.get(words[4])
            if document is None:
                return bootstrap.Result(1, NO_SUCH_POLICY)
            name, document = self.answered.get(words[4], (words[4], document))
            info = {"PolicyName": name, "Policy": document}
            return bootstrap.Result(0, json.dumps({"status": "success", "policy": name, "policyInfo": info, "isGroup": False}))
        user = self.users.get(words[4])
        if user is None:
            return bootstrap.Result(1, NO_SUCH_USER)
        groups = [{"name": name, "policies": ["readwrite"]} for name in user["groups"]]
        body = {"status": "success", "accessKey": words[4], "policyName": ",".join(user["policies"]), "userStatus": user["status"], "memberOf": groups}
        body["updatedAt"] = READ_TIME
        if self.omits_groups:
            del body["memberOf"]
        return bootstrap.Result(0, json.dumps(body))

    def listing(self, what: str) -> Any:
        """The answer of ``mc --json admin user list`` or ``admin policy list``: one JSON line for each user or policy, the built-in policies included."""
        if what == "user":
            lines = [
                {"status": "success", "accessKey": name, "policyName": ",".join(user["policies"]), "userStatus": user["status"], "updatedAt": NO_TIME}
                for name, user in self.users.items()
            ]
        else:
            names = [*sorted(BUILT_IN), *self.policies]
            lines = [{"status": "success", "policy": name, "policyInfo": EMPTY_POLICY, "isGroup": False} for name in names]
        return bootstrap.Result(0, "".join(json.dumps(line) + "\n" for line in lines))

    def group_info(self, group: str) -> Any:
        """The answer of ``mc --json admin group info``: a group stays after its last member leaves, and its members field is left out when it has none."""
        if self.group_answer is not None:
            return self.group_answer
        members = sorted(name for name, user in self.users.items() if group in user["groups"])
        if not members and group not in self.known_groups:
            return bootstrap.Result(1, NO_SUCH_GROUP)
        body: dict[str, Any] = {"status": "success", "groupName": group, "groupStatus": "enabled", "groupPolicy": "readwrite"}
        if members:
            body["members"] = members
        return bootstrap.Result(0, json.dumps(body))

    def holders(self, policy: str) -> Any:
        """The answer of ``mc --json admin policy entities --policy``: one mapping of the policy with its users and its groups, each a list or null, and
        no mapping at all when nobody holds it, as the pinned server answers."""
        if self.holders_answer is not None:
            return self.holders_answer
        users = sorted(name for name, user in self.users.items() if policy in user["policies"])
        groups = sorted(name for name, held in self.group_policies.items() if policy in held)
        result: dict[str, Any] = {"timestamp": READ_TIME}
        if users or groups:
            result["policyMappings"] = [{"policy": policy, "users": users or None, "groups": groups or None}]
        return bootstrap.Result(0, json.dumps({"status": "success", "result": result}) + "\n")

    def sign_in(self, words: list[str], password: str) -> Any:
        """The answer of a call made as the project user: the S3 error code that AIStor gives for each reason that a sign-in fails."""
        if self.sign_in_answer is not None:
            return self.sign_in_answer
        user = self.users.get(words[0])
        if user is None:
            return error_answer(AUTH_ERROR)
        if user["password"] != password:
            return error_answer("SignatureDoesNotMatch")
        if user["status"] != "enabled":
            return error_answer(AUTH_ERROR)
        if not user["policies"]:
            return error_answer("AccessDenied")
        return bootstrap.Result(0, "") if self.bucket_exists else no_bucket_answer(words[1])

    def location(self, name: str, password: str, bucket: str) -> Any:
        """The answer of the signed ``GET /<bucket>?location`` as the Airbyte account, as curl prints it: its header block and the body."""
        user = self.users.get(name)
        if user is None or user["status"] != "enabled":
            return xml_error(AUTH_ERROR, 403)
        if user["password"] != password:
            return xml_error("SignatureDoesNotMatch", 403)
        if not self.allows(user, "s3:GetBucketLocation"):
            return xml_error("AccessDenied", 403)
        return printed(200, "<LocationConstraint></LocationConstraint>") if self.bucket_exists else xml_error("NoSuchBucket", 404, bucket)

    def allows(self, user: dict[str, Any], action: str) -> bool:
        """Whether one of the policies that the user holds allows the action, as AIStor decides an admin call."""
        for name in user["policies"]:
            for statement in self.policies.get(name, {}).get("Statement", []):
                if statement.get("Effect") == "Allow" and (action in statement.get("Action", []) or "admin:*" in statement.get("Action", [])):
                    return True
        return False

    def audit(self, name: str, words: list[str], password: str) -> Any:
        """The answer of an admin call that the audit identity makes: ``words`` are the words of the ``mc`` call."""
        if self.audit_answer is not None:
            return self.audit_answer
        user = self.users.get(name)
        if user is None or user["status"] != "enabled":
            return error_answer(AUTH_ERROR)
        if user["password"] != password:
            return error_answer("SignatureDoesNotMatch")
        needed = {"user": "admin:GetUser", "policy": "admin:GetPolicy"}[words[1]]
        if words[0] != "admin" or words[2] != "info" or not self.allows(user, needed):
            return error_answer("AccessDenied")
        if words[1] == "user" and self.users.get(words[4], {}).get("groups") and not self.allows(user, "admin:GetGroup"):
            # ``mc admin user info`` also fetches each group's description (GetGroupDescription, which needs admin:GetGroup) and stops with that error.
            return error_answer("AccessDenied")
        return self.info(words)

    def raw_user(self, name: str, target: str, password: str) -> Any:
        """The answer of the raw ``GetUserInfo`` request that the audit identity makes, as the host's curl prints it: its header block and the body.

        The handler allows a user to read its own record without the action (``checkDenyOnly``) and needs ``admin:GetUser`` for any other. It gives the policy
        names, the status and the group names, and reads no group: ``admin:GetGroup`` is not needed."""
        forced = self.audit_answer
        if forced is not None:
            code = bootstrap.error_code(forced)
            return raw_error(code, 403) if code else bootstrap.Result(forced.status, forced.output)
        user = self.users.get(name)
        if user is None or user["status"] != "enabled":
            return raw_error(AUTH_ERROR, 403)
        if user["password"] != password:
            return raw_error("SignatureDoesNotMatch", 403)
        if target != name and not self.allows(user, "admin:GetUser"):
            return raw_error("AccessDenied", 403)
        found = self.users.get(target)
        if found is None:
            return raw_error("XMinioAdminNoSuchUser", 404)
        body: dict[str, Any] = {"policyName": ",".join(found["policies"]), "status": found["status"], "updatedAt": "2026-11-25T00:00:00Z"}
        if found["groups"] and not self.omits_groups:
            body["memberOf"] = list(found["groups"])
        return printed(200, json.dumps(body))

    def root_calls(self) -> list[Any]:
        return [call for call in self.calls if call.kind not in ("sign_in", "audit", "audit_user", "location")]

    def writes(self) -> list[str]:
        return [call.kind if call.kind != "read" else " ".join(call.arguments[:3]) for call in self.calls if self.is_write(call)]

    @staticmethod
    def is_write(call: Any) -> bool:
        written = {("admin", "policy", "attach"), ("admin", "user", "enable")}
        return call.kind not in ("read", "sign_in", "audit", "audit_user", "location") or tuple(call.arguments[:3]) in written


@dataclass
class Bao:
    """A stand-in for the sign-in that OpenBao keeps at one path: ``read`` gives None for a path that holds nothing."""

    stored: dict[str, Any] | None = None
    written: list[dict[str, Any]] = field(default_factory=list)
    unreadable: bool = False
    lose_writes: bool = False

    def read(self) -> dict[str, Any] | None:
        if self.unreadable:
            raise bootstrap.BootstrapError("OpenBao refused the read of the project user's sign-in (HTTP 503)")
        return None if self.stored is None else dict(self.stored)

    def write(self, user: str, password: str) -> None:
        self.written.append({"user": user, "password": password})
        if not self.lose_writes:
            self.stored = {"user": user, "password": password}


@dataclass
class FakeMarker:
    """A stand-in for the first-bootstrap marker on the host."""

    exists: bool = False
    writes: int = 0
    before_write: list[Callable[[], None]] = field(default_factory=list)
    # The group record beside the marker: the groups that a root step saw each user in, kept across runs as the file on the host keeps them.
    recorded: dict[str, list[str]] = field(default_factory=dict)

    def present(self) -> bool:
        return self.exists

    def groups(self, user: str) -> list[str]:
        return list(self.recorded.get(user, []))

    def keep_groups(self, user: str, groups: list[str]) -> None:
        self.recorded = {name: kept for name, kept in (self.recorded | {user: list(groups)}).items() if kept}

    def write(self) -> None:
        for check in self.before_write:
            check()
        self.writes += 1
        self.exists = True


@dataclass
class World:
    """One host: the server, the two sign-ins that OpenBao keeps, the marker, and the run of the module against them."""

    server: Server = field(default_factory=Server)
    bao: Bao = field(default_factory=Bao)
    audit_bao: Bao = field(default_factory=Bao)
    airbyte_bao: Bao = field(default_factory=Bao)
    marker: FakeMarker = field(default_factory=FakeMarker)
    airbyte: bool = False

    def run(
        self,
        *,
        check_only: bool = False,
        repair: bool = False,
        password: str = PROJECT_VALUE,
        audit_password: str = AUDIT_VALUE,
        airbyte_password: str = AIRBYTE_VALUE,
        runner: Callable[[Any], Any] | None = None,
    ) -> list[str]:
        project = bootstrap.project_account(USER, POLICY, BUCKET, password, self.bao)
        audit = bootstrap.audit_account(AUDIT_USER, AUDIT_POLICY, audit_password, self.audit_bao)
        extra = [bootstrap.airbyte_account(AIRBYTE_USER, AIRBYTE_POLICY, BUCKET, AIRBYTE_PREFIX, airbyte_password, self.airbyte_bao)] if self.airbyte else []
        return list(bootstrap.reconcile(runner or self.server, self.marker, project, audit, BUCKET, check_only=check_only, repair=repair, extra=extra))

    def settle(self) -> World:
        """Forget the calls of earlier runs, so a case sees only what its own run does."""
        self.server.calls.clear()
        self.server.order.clear()
        self.bao.written.clear()
        self.audit_bao.written.clear()
        self.airbyte_bao.written.clear()
        self.marker.writes = 0
        return self


def deployed(*, airbyte: bool = False) -> World:
    """A host after its first bootstrap: the accounts made, their sign-ins in OpenBao, the marker written."""
    world = World(airbyte=airbyte)
    world.run()
    if not (world.marker.exists and world.bao.stored and world.audit_bao.stored and (world.airbyte_bao.stored or not airbyte)):
        raise AssertionError("the first bootstrap did not finish")
    return world.settle()


def xml_error(code: str, status: int, bucket: str | None = None) -> Any:
    """An S3 error answer as curl prints it (exit 0): its header block with the HTTP status and the XML body. An error about a bucket
    names it (``BucketName``)."""
    named = "" if bucket is None else f"<BucketName>{bucket}</BucketName>"
    rest = "<Resource>/r</Resource><RequestId>0</RequestId><HostId>0</HostId>"
    return printed(status, f"<Error><Code>{code}</Code><Message>m</Message>{named}{rest}</Error>")


def kinds(server: Server) -> list[str]:
    return [call.kind if call.kind != "read" else " ".join(call.arguments[:3]) for call in server.calls]


class PolicyTest(unittest.TestCase):
    def actions(self) -> set[str]:
        return {action for statement in bootstrap.policy_document(BUCKET)["Statement"] for action in statement["Action"]}

    def test_the_policy_reaches_only_the_projects_bucket(self) -> None:
        document = bootstrap.policy_document(BUCKET)
        resources = {resource for statement in document["Statement"] for resource in statement["Resource"]}
        self.assertEqual({f"arn:aws:s3:::{BUCKET}"}, resources)

    def test_the_policy_holds_no_admin_action_no_wildcard_action_and_no_other_effect_than_allow(self) -> None:
        document = bootstrap.policy_document(BUCKET)
        for statement in document["Statement"]:
            self.assertEqual("Allow", statement["Effect"])
            self.assertNotIn("Principal", statement)
            for action in statement["Action"]:
                self.assertRegex(action, r"^s3:[A-Za-z]+$")
                self.assertNotIn("*", action)
        text = json.dumps(document)
        self.assertNotIn("admin:", text)
        self.assertNotIn("kms:", text)

    def test_the_policy_holds_exactly_the_calls_that_the_pinned_provider_makes_for_the_two_resources_and_each_has_its_source(self) -> None:
        self.assertEqual(set(PROVIDER_CALLS), self.actions())

    def test_the_project_user_can_never_publish_an_anonymous_policy_or_change_a_policy_other_than_removing_it(self) -> None:
        self.assertNotIn("s3:PutBucketPolicy", self.actions())
        self.assertNotIn("s3:PutBucketAcl", self.actions())
        self.assertNotIn("s3:PutBucketPublicAccessBlock", self.actions())
        self.assertIn("s3:DeleteBucketPolicy", self.actions(), "acl = private removes the bucket policy: the provider makes that call")

    def test_the_project_user_can_never_delete_a_version_write_an_object_or_change_an_object_lock(self) -> None:
        for action in self.actions():
            self.assertNotRegex(action, r"Object|Multipart", action)
        self.assertNotIn("s3:DeleteObjectVersion", self.actions())
        self.assertNotIn("s3:PutObject", self.actions())
        self.assertNotIn("s3:BypassGovernanceRetention", self.actions())

    def test_a_bucket_name_that_is_not_a_bucket_name_is_refused_so_no_wildcard_reaches_a_resource(self) -> None:
        for name in ("*", "a*", "Bad_Name", "", "a/b", "ab", "-start-hyphen"):
            with self.subTest(name=name), self.assertRaises(bootstrap.BootstrapError):
                bootstrap.policy_document(name)

    def test_two_policies_are_equal_when_only_the_order_of_their_lists_differs(self) -> None:
        document = bootstrap.policy_document(BUCKET)
        shuffled = json.loads(json.dumps(document))
        for statement in shuffled["Statement"]:
            statement["Action"].reverse()
        shuffled["Statement"].reverse()
        self.assertEqual(bootstrap.normalised(document), bootstrap.normalised(shuffled))
        widened = json.loads(json.dumps(document))
        widened["Statement"][0]["Resource"].append("arn:aws:s3:::*")
        self.assertNotEqual(bootstrap.normalised(document), bootstrap.normalised(widened))


class ProviderSourceTest(unittest.TestCase):
    """The table above is the policy's source. These cases tie it to the Terraform root that it serves, so a new resource or argument needs a new row."""

    def files(self) -> dict[str, str]:
        return {path.name: path.read_text() for path in (ROOT / "infra" / "storage").glob("*.tf")}

    def test_the_root_declares_only_the_bucket_and_its_versioning_with_a_private_acl_and_no_forced_destroy(self) -> None:
        text = "\n".join(self.files().values())
        self.assertEqual(["minio_s3_bucket", "minio_s3_bucket_versioning"], sorted(re.findall(r'^resource "(\w+)"', text, re.MULTILINE)))
        self.assertRegex(text, r'acl\s*=\s*"private"')
        self.assertRegex(text, r"force_destroy\s*=\s*false")

    def test_the_root_sets_no_tag_lifecycle_policy_quota_or_object_lock_that_the_policy_would_need_a_write_action_for(self) -> None:
        text = re.sub(r"(?m)^\s*#.*$", "", "\n".join(self.files().values()))
        for argument in ("tags", "quota", "object_locking", "policy", "lifecycle"):
            self.assertNotRegex(text, rf"(?m)^\s*{argument}\s*=", argument)

    def test_the_provider_is_pinned_to_the_version_that_the_table_cites(self) -> None:
        self.assertRegex(self.files()["versions.tf"], r'version\s*=\s*"= 3\.46\.2"')
        self.assertIn("v3.46.2", MODULE.read_text())


class AuditPolicyTest(unittest.TestCase):
    """The audit identity may read a user and a policy and do nothing else: no S3 call, no write and no other admin action."""

    def document(self) -> dict[str, Any]:
        document: dict[str, Any] = bootstrap.audit_policy_document()
        return document

    def test_the_policy_holds_exactly_the_two_admin_reads_and_each_has_its_source(self) -> None:
        actions = {action for statement in self.document()["Statement"] for action in statement["Action"]}
        self.assertEqual(set(ADMIN_CALLS), actions)
        self.assertEqual(sorted(ADMIN_CALLS), sorted(bootstrap.AUDIT_ACTIONS))

    def test_the_policy_allows_no_s3_call_no_wildcard_no_write_action_and_names_no_resource(self) -> None:
        document = self.document()
        for statement in document["Statement"]:
            self.assertEqual("Allow", statement["Effect"])
            self.assertNotIn("Resource", statement, "an admin action has no resource, and a resource would add no S3 reach")
            for action in statement["Action"]:
                self.assertRegex(action, r"^admin:(Get|List)[A-Za-z]+$")
                self.assertNotIn("*", action)
        text = json.dumps(document)
        for forbidden in ("s3:", "kms:", "Create", "Delete", "Update", "Add", "Set", "Put", "Attach", "Detach", "Enable", "Disable"):
            self.assertNotIn(forbidden, text)

    def test_the_audit_policy_is_not_the_projects_policy_and_reaches_no_bucket(self) -> None:
        self.assertNotEqual(bootstrap.normalised(self.document()), bootstrap.normalised(bootstrap.policy_document(BUCKET)))

    def test_the_audit_identity_cannot_read_a_bucket_and_the_project_user_cannot_read_a_user_in_the_stand_in(self) -> None:
        world = deployed()
        self.assertFalse(world.server.allows(world.server.users[AUDIT_USER], "s3:ListBucket"))
        self.assertTrue(world.server.allows(world.server.users[AUDIT_USER], "admin:GetUser"))
        self.assertFalse(world.server.allows(world.server.users[USER], "admin:GetUser"))


class CommandLineTest(unittest.TestCase):
    """The host's command line holds the container's service and the script's fixed text and arguments, and no secret value."""

    def calls(self) -> list[Any]:
        world = World()
        world.run()
        return world.server.calls

    def test_root_enters_only_as_a_read_of_the_containers_own_secret_files_in_the_script_and_never_as_a_value(self) -> None:
        for call in self.calls():
            line = bootstrap.command_line(COMPOSE, "aistor", call)
            text = "\n".join(line)
            self.assertEqual([*COMPOSE, "exec", "-T", "aistor", "sh", "-c"], line[: len(COMPOSE) + 5])
            if call.kind in ("sign_in", "audit", "audit_user"):
                self.assertNotIn("/run/secrets/aistor_root", text, "the sign-in as the project user or the audit identity never reads the root pair")
                continue
            self.assertIn("/run/secrets/aistor_root_user", text)
            self.assertIn("/run/secrets/aistor_root_password", text)
            for value in (ROOT_FIRST, ROOT_SECOND):
                self.assertNotIn(value, text)

    def test_the_passwords_travel_on_standard_input_and_never_in_the_host_command_line(self) -> None:
        calls = self.calls()
        adds = [call for call in calls if call.kind == "user_add"]
        self.assertEqual([PROJECT_VALUE + "\n", AUDIT_VALUE + "\n"], [call.stdin for call in adds])
        for call in calls:
            for value in (PROJECT_VALUE, AUDIT_VALUE):
                self.assertNotIn(value, "\n".join(bootstrap.command_line(COMPOSE, "aistor", call)))

    def test_the_user_add_script_gives_mc_the_access_key_alone_so_the_password_is_not_an_argument_of_the_container_process(self) -> None:
        script = bootstrap.SCRIPTS["user_add"]
        self.assertIn('admin user add {ALIAS} "$1"', script.replace(bootstrap.ALIAS, "{ALIAS}"))
        self.assertNotRegex(script, r"secret_value|read -r|\"\$2\"|\"\$\{?2")
        words = re.findall(r"admin user add \S+((?: \S+)*)", script)
        self.assertEqual(
            ['"$1"'], [word.strip() for word in words], "mc takes the secret key on standard input when it has the access key and no more arguments"
        )

    def test_the_sign_in_script_gives_the_project_users_pair_to_one_mc_process_as_its_environment_and_not_as_an_argument(self) -> None:
        script = bootstrap.SCRIPTS["sign_in"]
        self.assertIn("IFS= read -r secret_value", script)
        self.assertRegex(script, r'MC_HOST_aistor="http://\$1:\$secret_value@127\.0\.0\.1:9000" exec mc ')
        self.assertNotRegex(script, r'mc [^"]*\$secret_value')
        self.assertNotIn("aistor_root", script)
        self.assertIn('ls --json aistor/"$2"', script, "the call is a listing of the project's bucket, which the project's policy allows")

    def test_the_audit_script_gives_the_audit_identitys_pair_to_one_mc_process_as_its_environment_and_takes_the_words_of_the_call_after_the_user(self) -> None:
        script = bootstrap.SCRIPTS["audit"]
        self.assertIn("IFS= read -r secret_value", script)
        self.assertRegex(script, r'MC_HOST_aistor="http://\$user:\$secret_value@127\.0\.0\.1:9000" exec mc ')
        self.assertIn("shift", script)
        self.assertNotRegex(script, r'mc [^"]*\$secret_value')
        self.assertNotIn("aistor_root", script)
        self.assertNotIn("ROOT_SIGN_IN", script)

    def test_the_raw_user_script_reads_one_users_record_with_curl_and_takes_the_password_from_standard_input_into_curls_own_config_and_never_an_argument(
        self,
    ) -> None:
        script = bootstrap.SCRIPTS["audit_user"]
        self.assertIn("IFS= read -r secret_value", script)
        self.assertIn('printf \'user = "%s:%s"\\n\' "$1" "$secret_value" | curl', script, "the pair is the text of a config on curl's standard input")
        self.assertIn("--config -", script)
        self.assertIn("--include --raw", script, "the chunk framing stays in the output, where the rule for a whole reply checks it")
        self.assertIn("--aws-sigv4 aws:amz:us-east-1:s3", script)
        self.assertIn('"http://127.0.0.1:9000/minio/admin/v3/user-info?accessKey=$2"', script, "the admin call GetUserInfo, which reads no group")
        self.assertNotRegex(script, r"--user|-u |--data|\$secret_value[^\"]", "the password is in no argument of curl")
        self.assertNotIn("aistor_root", script)
        self.assertNotIn("ROOT_SIGN_IN", script)
        self.assertNotIn("--fail", script, "an answer of a refused call keeps its body, which holds the S3 code")

    def test_the_audit_call_holds_the_user_and_the_words_as_arguments_and_the_password_on_standard_input(self) -> None:
        world = deployed()
        world.run()
        first = world.server.calls[0]
        self.assertEqual(("audit_user", AUDIT_VALUE + "\n"), (first.kind, first.stdin))
        self.assertEqual((AUDIT_USER, AUDIT_USER), first.arguments)
        self.assertNotIn(AUDIT_VALUE, "\n".join(bootstrap.command_line(COMPOSE, "aistor", first)))
        policy_read = world.server.calls[1]
        self.assertEqual(("audit", AUDIT_VALUE + "\n"), (policy_read.kind, policy_read.stdin))
        self.assertEqual((AUDIT_USER, "admin", "policy", "info", "aistor", AUDIT_POLICY), policy_read.arguments)

    def test_the_sign_in_call_holds_the_user_and_the_bucket_as_arguments_and_the_password_on_standard_input(self) -> None:
        world = deployed()
        world.run()
        call = world.server.calls[-1]
        self.assertEqual(("sign_in", (USER, BUCKET), PROJECT_VALUE + "\n"), (call.kind, call.arguments, call.stdin))
        self.assertNotIn(PROJECT_VALUE, "\n".join(bootstrap.command_line(COMPOSE, "aistor", call)))

    def test_the_policy_text_travels_on_standard_input_and_not_in_the_command_line(self) -> None:
        creates = [call for call in self.calls() if call.kind == "policy_create"]
        self.assertEqual([bootstrap.policy_document(BUCKET), bootstrap.audit_policy_document()], [json.loads(call.stdin) for call in creates])
        for call in creates:
            self.assertNotIn("Statement", "\n".join(bootstrap.command_line(COMPOSE, "aistor", call)))


class FirstBootstrapTest(unittest.TestCase):
    """The first bootstrap of a host is the one run that uses root: it makes both accounts, keeps both sign-ins in OpenBao and ends with the marker."""

    def test_a_fresh_server_gets_both_policies_both_users_and_both_attachments_then_openbao_keeps_both_sign_ins_and_the_marker_is_written_last(self) -> None:
        world = World()
        world.marker.before_write.append(lambda: self.assertTrue(world.bao.written and world.audit_bao.written, "the marker follows both writes to OpenBao"))
        self.assertEqual(FIRST_ACTIONS, world.run())
        self.assertEqual(bootstrap.normalised(bootstrap.policy_document(BUCKET)), bootstrap.normalised(world.server.policies[POLICY]))
        self.assertEqual(bootstrap.normalised(bootstrap.audit_policy_document()), bootstrap.normalised(world.server.policies[AUDIT_POLICY]))
        self.assertEqual(
            {
                USER: {"status": "enabled", "policies": [POLICY], "groups": [], "password": PROJECT_VALUE},
                AUDIT_USER: {"status": "enabled", "policies": [AUDIT_POLICY], "groups": [], "password": AUDIT_VALUE},
            },
            world.server.users,
        )
        self.assertEqual([{"user": USER, "password": PROJECT_VALUE}], world.bao.written)
        self.assertEqual([{"user": AUDIT_USER, "password": AUDIT_VALUE}], world.audit_bao.written)
        self.assertEqual(1, world.marker.writes)

    def test_a_failure_before_the_end_leaves_no_marker_so_the_next_deploy_is_still_the_first_bootstrap(self) -> None:
        cases: list[tuple[str, Callable[[Any], object]]] = [
            ("a failed policy call", lambda world: setattr(world.server, "fail_on", "policy_create")),
            ("a failed user call", lambda world: setattr(world.server, "fail_on", "user_add")),
            ("a write to OpenBao that is not kept", lambda world: setattr(world.audit_bao, "lose_writes", True)),
            ("an OpenBao that cannot be read", lambda world: setattr(world.bao, "unreadable", True)),
        ]
        for label, change in cases:
            with self.subTest(label):
                world = World()
                change(world)
                with self.assertRaises(bootstrap.BootstrapError):
                    world.run()
                self.assertEqual(0, world.marker.writes)
                self.assertFalse(world.marker.exists)

    def test_a_read_of_openbao_that_fails_stops_the_first_bootstrap_before_any_call_to_aistor(self) -> None:
        for which in ("bao", "audit_bao"):
            with self.subTest(which):
                world = World()
                getattr(world, which).unreadable = True
                with self.assertRaises(bootstrap.BootstrapError):
                    world.run()
                self.assertEqual([], world.server.calls)

    def test_the_run_after_a_failed_one_finishes_and_a_run_after_that_uses_no_root(self) -> None:
        """Owner decision Dec 5 2026 13:16 PST ("A"): the user that the failed run left without its policy is a partial account, which a first
        bootstrap does not complete; the owner's approved repair finishes it."""
        world = World()
        world.server.fail_words = ("admin", "policy", "attach")
        with self.assertRaises(bootstrap.BootstrapError):
            world.run()
        self.assertEqual({"status": "enabled", "policies": [], "groups": [], "password": PROJECT_VALUE}, world.server.users[USER])
        world.server.fail_words = ()
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.settle().run()
        self.assertIn("--aistor-repair", caught.exception.notice or "")
        self.assertEqual([], world.server.writes(), "a first bootstrap without the approval does not complete a partial account")
        world.run(repair=True)
        self.assertTrue(world.marker.exists)
        world.settle()
        self.assertEqual([], world.run())
        self.assertEqual([], world.server.root_calls())

    def test_a_check_run_names_the_actions_and_writes_nothing(self) -> None:
        world = World()
        self.assertEqual(FIRST_ACTIONS, world.run(check_only=True))
        self.assertEqual([], world.server.writes())
        self.assertEqual({}, world.server.users)
        self.assertEqual(([], [], 0), (world.bao.written, world.audit_bao.written, world.marker.writes))

    def test_a_host_made_before_the_marker_existed_gets_the_marker_with_one_run_and_nothing_else_changes(self) -> None:
        world = deployed()
        world.marker.exists = False
        self.assertEqual([RECORD], world.run())
        self.assertEqual(1, world.marker.writes)
        self.assertEqual(([], []), (world.bao.written, world.audit_bao.written))
        self.assertEqual([], world.server.writes())

    def test_the_names_that_are_the_root_user_a_built_in_policy_or_shared_between_the_two_accounts_are_refused_before_any_call(self) -> None:
        cases = {
            "root user": (("minioadmin", POLICY, AUDIT_USER, AUDIT_POLICY)),
            "empty user": (("", POLICY, AUDIT_USER, AUDIT_POLICY)),
            "built-in project policy": ((USER, "consoleAdmin", AUDIT_USER, AUDIT_POLICY)),
            "root audit user": ((USER, POLICY, "root", AUDIT_POLICY)),
            "built-in audit policy": ((USER, POLICY, AUDIT_USER, "readwrite")),
            "same user": ((USER, POLICY, USER, AUDIT_POLICY)),
            "same policy": ((USER, POLICY, AUDIT_USER, POLICY)),
        }
        for label, (user, policy, audit_user, audit_policy) in cases.items():
            with self.subTest(label):
                server = Server()
                project = bootstrap.project_account(user, policy, BUCKET, PROJECT_VALUE, Bao())
                audit = bootstrap.audit_account(audit_user, audit_policy, AUDIT_VALUE, Bao())
                with self.assertRaises(bootstrap.BootstrapError):
                    bootstrap.reconcile(server, FakeMarker(), project, audit, BUCKET, check_only=False, repair=False)
                self.assertEqual([], server.calls)

    def test_a_failed_call_is_a_fixed_message_with_the_exit_status_and_no_output_text(self) -> None:
        for kind in ("policy_create", "user_add"):
            with self.subTest(kind=kind):
                world = World(server=Server(fail_on=kind))
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run()
                for value in (ROOT_SECOND, PROJECT_VALUE, AUDIT_VALUE, "leaked"):
                    self.assertNotIn(value, str(caught.exception))
                self.assertIn("exit status 1", str(caught.exception))

    def test_a_password_of_another_form_is_refused_before_any_call(self) -> None:
        for password in ("", "short", "has a space-0123456789", "line\nbreak-0123456789"):
            for which in ("password", "audit_password"):
                with self.subTest(password=password, which=which):
                    world = World()
                    with self.assertRaises(bootstrap.BootstrapError):
                        world.run(password=password) if which == "password" else world.run(audit_password=password)
                    self.assertEqual([], world.server.calls)


class AbsenceTest(unittest.TestCase):
    """A user or a policy is made only when the server says in its own words that it does not exist. Any other answer fails and makes nothing."""

    def refused(self, world: World, answer: Any) -> None:
        with self.assertRaises(bootstrap.BootstrapError):
            world.run(repair=True, runner=answer)
        self.assertEqual([], world.server.writes())

    def test_a_user_read_that_fails_for_another_reason_makes_no_user_and_no_write(self) -> None:
        world = deployed()
        world.server.unreadable = ("admin", "user", "info")
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(repair=True)
        self.assertEqual([], world.server.writes())
        self.assertNotIn("connection refused", str(caught.exception))

    def test_a_policy_read_that_fails_for_another_reason_makes_no_policy_and_no_write(self) -> None:
        world = deployed()
        world.server.unreadable = ("admin", "policy", "info")
        with self.assertRaises(bootstrap.BootstrapError):
            world.run(repair=True)
        self.assertEqual([], world.server.writes())

    def test_an_answer_that_is_not_the_documented_form_makes_nothing(self) -> None:
        for broken in ("", "not json", "[]", "{}", json.dumps({"status": "success"}), json.dumps({"status": "success", "userStatus": "enabled"})):
            with self.subTest(broken=broken):
                world = deployed()

                def answer(call: Any, world: World = world, broken: str = broken) -> Any:
                    if call.kind == "read" and call.arguments[:3] == ("admin", "user", "info"):
                        return bootstrap.Result(0, broken)
                    return world.server(call)

                self.refused(world, answer)

    def test_a_failure_whose_text_only_mentions_the_words_is_not_evidence_of_absence(self) -> None:
        world = deployed()

        def answer(call: Any) -> Any:
            if call.kind == "read" and call.arguments[:3] == ("admin", "user", "info"):
                return bootstrap.Result(1, "the specified user does not exist; XMinioAdminNoSuchUser is only in this sentence, not in an answer")
            return world.server(call)

        self.refused(world, answer)

    def test_an_exit_status_of_zero_with_the_absence_code_is_not_absence(self) -> None:
        world = deployed()

        def answer(call: Any) -> Any:
            if call.kind == "read" and call.arguments[:3] == ("admin", "policy", "info"):
                return bootstrap.Result(0, NO_SUCH_POLICY)
            return world.server(call)

        self.refused(world, answer)


class GrantsTest(unittest.TestCase):
    """In the root step each account ends with exactly its policy and no group: an added policy or group stops the repair before any write, and a
    disabled user is enabled only when it holds nothing that is not its own."""

    def test_a_user_whose_status_is_neither_enabled_nor_disabled_stops_the_repair_before_any_write(self) -> None:
        world = deployed()
        world.server.users[USER].update(status="pending", policies=["consoleAdmin", POLICY])
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(repair=True)
        self.assertIn("the project user", caught.exception.notice or "")
        self.assertEqual([], world.server.writes(), "an answer outside its declaration is never the ground of a write")
        self.assertEqual((["consoleAdmin", POLICY], "pending"), (world.server.users[USER]["policies"], world.server.users[USER]["status"]))

    def test_a_disabled_user_that_holds_nothing_is_enabled_and_gets_its_policy_last(self) -> None:
        world = deployed()
        world.server.users[USER].update(status="disabled", policies=[])
        world.server.order.clear()
        actions = world.run(repair=True)
        self.assertEqual(["enable the user", "attach the policy to the user"], actions)
        self.assertEqual(["admin user enable", "admin policy attach"], world.server.order)
        self.assertEqual({"status": "enabled", "policies": [POLICY], "groups": [], "password": PROJECT_VALUE}, world.server.users[USER])

    def test_a_disabled_user_that_holds_its_own_policy_alone_is_enabled_after_its_drifted_policy_reads_back(self) -> None:
        world = deployed()
        world.server.users[USER]["status"] = "disabled"
        world.server.policies[POLICY]["Statement"].append(WIDER)
        world.server.order.clear()
        self.assertEqual(["create the policy", "enable the user"], world.run(repair=True))
        self.assertEqual(["policy_create", "admin user enable"], world.server.order)
        create, enable = (
            next(n for n, call in enumerate(world.server.calls) if call.kind == "policy_create"),
            next(n for n, call in enumerate(world.server.calls) if call.kind == "read" and tuple(call.arguments[:3]) == ("admin", "user", "enable")),
        )
        reads = [call for call in world.server.calls[create + 1 : enable] if call.kind == "read" and tuple(call.arguments[:3]) == ("admin", "policy", "info")]
        self.assertEqual(2, len(reads), "the policy's document is read back, and read again by the enable itself, before the user is enabled")

    def test_a_user_that_holds_another_policy_and_is_in_a_group_stops_the_repair_before_any_write_to_any_account(self) -> None:
        for user, policy, other, label in ((USER, POLICY, AUDIT_USER, "the project user"), (AUDIT_USER, AUDIT_POLICY, USER, "the audit user")):
            for own, status in (([], "disabled"), ([policy], "disabled"), ([policy], "enabled")):
                for check_only in (False, True):
                    with self.subTest(user=user, own=own, status=status, check_only=check_only):
                        world = deployed()
                        world.server.users[user].update(status=status, policies=[*own, "consoleAdmin"], groups=["admins"])
                        world.server.users[other]["policies"] = []
                        world.server.policies[policy]["Statement"].append(WIDER)
                        before = json.loads(json.dumps([world.server.users, world.server.policies]))
                        with self.assertRaises(bootstrap.BootstrapError) as caught:
                            world.run(repair=True, check_only=check_only)
                        self.assertEqual(bootstrap.FOREIGN_NOTICE.format(label=label), caught.exception.notice)
                        self.assertIn("removes that user in AIStor by hand", caught.exception.notice or "")
                        self.assertIn(APPROVAL, caught.exception.notice or "")
                        self.assertEqual([], world.server.writes())
                        self.assertEqual(before, [world.server.users, world.server.policies])

    def test_a_wider_policy_under_the_accounts_name_whose_replacement_is_acknowledged_but_not_applied_leaves_a_disabled_account_disabled(self) -> None:
        for user, policy, label in ((USER, POLICY, "the project user"), (AUDIT_USER, AUDIT_POLICY, "the audit user")):
            with self.subTest(user=user):
                world = deployed()
                world.server.users[user]["status"] = "disabled"
                world.server.policies[policy]["Statement"].append(WIDER)
                world.server.acknowledged_only = (("policy_create",),)
                world.server.order.clear()
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run(repair=True)
                self.assertEqual("disabled", world.server.users[user]["status"])
                self.assertEqual(["policy_create"], world.server.order)
                self.assertIn(f"{label}: the policy that the step created does not read back", str(caught.exception))

    def test_an_attach_acknowledged_but_not_applied_is_no_pass_and_leaves_the_account_with_no_policy(self) -> None:
        for status in ("enabled", "disabled"):
            with self.subTest(status=status):
                world = deployed()
                world.server.users[USER].update(status=status, policies=[])
                world.server.acknowledged_only = (("admin", "policy", "attach"),)
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run(repair=True)
                self.assertIn("the project user does not hold its policy", str(caught.exception))
                self.assertEqual([], world.server.users[USER]["policies"])
                self.assertEqual([], world.bao.written)

    def test_a_check_run_names_the_enabling_and_the_attach_and_writes_nothing(self) -> None:
        world = deployed()
        world.server.users[USER].update(status="disabled", policies=[])
        actions = world.run(repair=True, check_only=True)
        self.assertEqual(["enable the user", "attach the policy to the user"], actions)
        self.assertEqual([], world.server.writes())

    def test_the_group_names_that_the_server_gives_are_checked_before_they_reach_a_command(self) -> None:
        world = deployed()
        world.server.users[USER]["groups"] = ["bad group; rm"]
        with self.assertRaises(bootstrap.BootstrapError):
            world.run(repair=True)
        self.assertEqual([], world.server.writes())

    def test_a_policy_that_drifted_is_written_again_and_the_user_stays_when_the_root_step_runs(self) -> None:
        world = deployed()
        world.server.policies[POLICY]["Statement"][0]["Resource"].append("arn:aws:s3:::*")
        world.server.users[USER]["policies"] = []
        self.assertEqual(["create the policy", "attach the policy to the user"], world.run(repair=True))
        self.assertEqual(["policy_create", "admin policy attach"], world.server.writes())
        self.assertNotIn("arn:aws:s3:::*", json.dumps(world.server.policies[POLICY]))

    def test_a_user_without_the_policy_gets_it_attached_and_is_not_created_again(self) -> None:
        world = deployed()
        world.server.users[USER]["policies"] = []
        self.assertEqual(["attach the policy to the user"], world.run(repair=True))
        self.assertNotIn("user_add", world.server.writes())


WIDER = {"Effect": "Allow", "Action": ["s3:*"], "Resource": ["arn:aws:s3:::*"]}
HALF_MADE = {"status": "enabled", "policies": [], "groups": [], "password": PROJECT_VALUE}


class RepairOrderTest(unittest.TestCase):
    """A repair writes the policy and reads it back by its exact name with its document, and only then creates or enables the user and attaches the
    policy. No write disables a user: the pinned server answers a policy attach for a disabled user as for a user that does not exist, as the stand-in
    does."""

    def refused_and_disabled(self, world: World, user: str) -> None:
        world.server.order.clear()
        with self.assertRaises(bootstrap.BootstrapError):
            world.run(repair=True)
        self.assertEqual("disabled", world.server.users[user]["status"])
        self.assertNotIn("admin user enable", world.server.order)

    def test_a_policy_read_that_answers_the_wanted_document_under_another_name_never_enables_the_account(self) -> None:
        for user, policy, document in ((USER, POLICY, bootstrap.policy_document(BUCKET)), (AUDIT_USER, AUDIT_POLICY, bootstrap.audit_policy_document())):
            with self.subTest(user=user):
                world = deployed()
                world.server.users[user]["status"] = "disabled"
                world.server.policies[policy]["Statement"].append(WIDER)
                world.server.answered = {policy: ("consoleAdmin", document)}
                world.server.acknowledged_only = (("policy_create",),)
                self.refused_and_disabled(world, user)

    def test_a_missing_user_is_not_created_when_its_wider_policy_was_not_replaced(self) -> None:
        world = deployed()
        del world.server.users[USER]
        world.server.policies[POLICY]["Statement"].append(WIDER)
        world.server.acknowledged_only = (("policy_create",),)
        world.server.order.clear()
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(repair=True)
        self.assertIn("the policy that the step created does not read back", str(caught.exception))
        self.assertEqual(["policy_create"], world.server.order)
        self.assertNotIn(USER, world.server.users)

    def test_an_enabled_account_with_a_drifted_policy_whose_user_read_fails_gets_no_write(self) -> None:
        for user, policy in ((USER, POLICY), (AUDIT_USER, AUDIT_POLICY)):
            with self.subTest(user=user):
                world = deployed()
                world.server.policies[policy]["Statement"].append(WIDER)
                world.server.fail_words = ("admin", "user", "info", bootstrap.ALIAS, user)
                with self.assertRaises(bootstrap.BootstrapError):
                    world.run(repair=True)
                self.assertEqual([], world.server.order, "no policy is created or attached before the account's user is read")
                self.assertIn(WIDER, world.server.policies[policy]["Statement"])
                self.assertEqual("enabled", world.server.users[user]["status"])

    def test_a_drifted_policy_of_an_enabled_account_is_replaced_and_read_back_and_nothing_else_is_written(self) -> None:
        world = deployed()
        world.server.policies[POLICY]["Statement"].append(WIDER)
        self.assertEqual(["create the policy"], world.run(repair=True))
        self.assertEqual(["policy_create"], world.server.order)
        create = next(n for n, call in enumerate(world.server.calls) if call.kind == "policy_create")
        self.assertEqual(("admin", "policy", "info"), tuple(world.server.calls[create + 1].arguments[:3]), "the policy is read back right after its create")
        self.assertNotIn(WIDER, world.server.policies[POLICY]["Statement"])

    def test_a_user_that_is_gone_is_created_after_its_policy_reads_back_and_gets_the_policy_last(self) -> None:
        world = deployed()
        del world.server.users[USER]
        world.server.policies[POLICY]["Statement"].append(WIDER)
        world.run(repair=True)
        self.assertEqual(["policy_create", "user_add", "admin policy attach"], world.server.order)

    def test_a_host_whose_first_bootstrap_stopped_after_it_made_the_project_user_is_finished_by_one_approved_repair(self) -> None:
        world = World(airbyte=True)
        world.server.bucket_exists = False
        world.server.users[USER] = dict(HALF_MADE, policies=[], groups=[])
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run()
        self.assertIn("is in AIStor before the first bootstrap ended and is not exactly as the step makes it", caught.exception.notice or "")
        self.assertEqual([], world.server.writes(), "a plain deploy only creates, so it writes nothing to an account that is there")
        actions = world.run(repair=True)
        self.assertEqual(
            [
                "create the policy",
                "attach the policy to the user",
                "create the audit policy",
                "create the audit user",
                "attach the audit policy to the audit user",
                "create the airbyte policy",
                "create the airbyte user",
                "attach the airbyte policy to the airbyte user",
                PUBLISH,
                PUBLISH_AUDIT,
                AIRBYTE_PUBLISH,
                RECORD,
            ],
            actions,
        )
        made = ["policy_create", "admin policy attach", *["policy_create", "user_add", "admin policy attach"] * 2]
        self.assertEqual(made, world.server.writes())
        self.assertEqual(PROJECT_VALUE, world.server.users[USER]["password"], "the user that was there keeps its password")
        self.assertTrue(world.marker.exists)
        self.assertEqual([{"user": USER, "password": PROJECT_VALUE}], world.bao.written)
        self.assertEqual([], world.settle().run())
        self.assertEqual([], world.server.root_calls(), "the deploy after the repair uses no root")


DENY_ALL = {"Version": "2012-10-17", "Statement": [{"Effect": "Deny", "Action": ["s3:*"], "Resource": ["arn:aws:s3:::*"]}]}
SECOND = "synthetic-second"
REPAIRED = ((USER, POLICY, "the project user"), (AUDIT_USER, AUDIT_POLICY, "the audit user"))


class Stopped(BaseException):
    """The run ended at a call, as a deploy that is cut off does."""


def stopping(world: World, after: int) -> Callable[[Any], Any]:
    """The world's server for a run that is cut off at the write that follows ``after`` writes of this run."""
    world.settle()

    def run(call: Any) -> Any:
        if Server.is_write(call) and len(world.server.writes()) >= after:
            raise Stopped
        return world.server(call)

    return run


def changing(world: World, target: tuple[str, ...], change: Callable[[], None], at: int = 2) -> Callable[[Any], Any]:
    """The world's server, where ``change`` is made right before the answer of the root read ``target`` that is number ``at``."""
    seen: list[Any] = []

    def run(call: Any) -> Any:
        if call.kind == "read" and tuple(call.arguments[: len(target)]) == target:
            seen.append(call)
            if len(seen) == at:
                change()
        return world.server(call)

    return run


def rights(server: Server, name: str) -> frozenset[str]:
    """What a user may do, as the set of the documents that reach it through its policies and its groups: nothing unless it is there and enabled."""
    user = server.users.get(name)
    if user is None or user["status"] != "enabled":
        return frozenset()
    names = [*user["policies"], *(policy for group in user["groups"] for policy in server.group_policies.get(group, ["readwrite"]))]
    held = {bootstrap.normalised(server.policies[policy]) for policy in names if policy in server.policies}
    return frozenset(held | {f"built-in {policy}" for policy in names if policy in BUILT_IN and policy not in server.policies})


def kept_state(world: World) -> Any:
    return json.loads(json.dumps([world.server.users, world.server.policies, world.server.group_policies]))


class NoRemovalTest(unittest.TestCase):
    """No run of the step takes a policy or a group away from an account, and none writes a policy's document while another user or a group holds that
    policy: a repair that finds either stops before its first write with a fixed notice.

    Failure modes: a repair takes a deny off and stops with readwrite left; it rewrites a policy that a second user or a group holds; it takes a holders
    answer that leaves out the account's own user, or one of another policy, as nobody holding it; it removes a group that the server confirms and does
    not make, and enables the user when the next answer leaves the groups out; a policy or a holder that appears after the look is written over."""

    def assert_stopped(self, world: World, notice: str) -> None:
        before = kept_state(world)
        for check_only in (True, False):
            world.settle()
            with self.assertRaises(bootstrap.BootstrapError) as caught:
                world.run(repair=True, check_only=check_only)
            self.assertEqual([], world.server.writes(), "the step stopped before its first write")
            self.assertEqual(before, kept_state(world))
            self.assertEqual(notice, caught.exception.notice)

    def test_a_deny_and_readwrite_beside_the_own_policy_stay_when_a_repair_is_cut_off_and_stop_it_before_any_write(self) -> None:
        for user, policy, label in REPAIRED:
            for status in ("enabled", "disabled"):
                with self.subTest(user=user, status=status):
                    world = deployed()
                    world.server.policies["deny_all"] = json.loads(json.dumps(DENY_ALL))
                    world.server.users[user].update(status=status, policies=["deny_all", "readwrite", policy])
                    with self.assertRaises((Stopped, bootstrap.BootstrapError)):
                        world.run(repair=True, runner=stopping(world, 1))
                    self.assertEqual(["deny_all", "readwrite", policy], world.server.users[user]["policies"], "a run that is cut off took the deny off")
                    self.assert_stopped(world, bootstrap.FOREIGN_NOTICE.format(label=label))

    def test_a_policy_that_a_second_user_or_a_group_holds_is_not_written_again(self) -> None:
        for user, policy, label in REPAIRED:
            for holder in ("user", "group", "disabled user"):
                with self.subTest(user=user, holder=holder):
                    world = deployed()
                    world.server.policies[policy]["Statement"].append(WIDER)
                    if holder == "group":
                        world.server.group_policies["analysts"] = [policy]
                    else:
                        status = "disabled" if holder == "disabled user" else "enabled"
                        world.server.users[SECOND] = {"status": status, "policies": ["readonly", policy], "groups": [], "password": OTHER_VALUE}
                    before = json.loads(json.dumps(world.server.policies[policy]))
                    with self.assertRaises(bootstrap.BootstrapError):
                        world.settle().run(repair=True)
                    self.assertEqual(before, world.server.policies[policy], "the document that the other holder uses was written again")
                    self.assert_stopped(world, bootstrap.SHARED_NOTICE.format(label=label, policy_label=f"the {'project' if user == USER else 'audit'} policy"))

    def test_a_group_is_never_removed_so_a_later_answer_that_leaves_the_groups_out_enables_nothing(self) -> None:
        for user, _, label in REPAIRED:
            with self.subTest(user=user):
                world = deployed()
                world.server.users[user].update(status="disabled", groups=["admins"])
                with self.assertRaises(bootstrap.BootstrapError):
                    world.settle().run(repair=True)
                self.assertEqual([], world.server.writes(), "a removal from a group was sent")
                self.assertEqual(("disabled", ["admins"]), (world.server.users[user]["status"], world.server.users[user]["groups"]))
                self.assertEqual(["admins"], world.marker.recorded.get(user), "the group that the answer showed is kept in the group record")
                world.server.omits_groups = True
                self.assert_stopped(world, bootstrap.FOREIGN_NOTICE.format(label=label))

    def test_a_group_that_the_record_keeps_and_that_no_longer_names_the_account_lets_the_repair_go_on_and_leaves_the_record(self) -> None:
        world = deployed()
        world.server.users[USER].update(status="disabled", policies=[])
        world.marker.recorded = {USER: ["admins"]}
        world.server.known_groups.add("admins")
        self.assertEqual(["enable the user", "attach the policy to the user"], world.run(repair=True))
        self.assertEqual({}, world.marker.recorded)

    def test_a_holders_answer_that_is_not_whole_or_is_of_another_policy_stops_the_repair_before_any_write(self) -> None:
        def holders(result: dict[str, Any]) -> Any:
            return bootstrap.Result(0, json.dumps({"status": "success", "result": {"timestamp": READ_TIME} | result}) + "\n")

        answers = {
            "the mapping left out while the account's user holds the policy": holders({}),
            "a mapping without the account's own user": holders({"policyMappings": [{"policy": POLICY, "users": [SECOND], "groups": None}]}),
            "a mapping of another policy": holders({"policyMappings": [{"policy": "readonly", "users": [USER], "groups": None}]}),
            "two mappings": holders({"policyMappings": [{"policy": POLICY, "users": [USER], "groups": None}] * 2}),
            "a mapping that names nobody": holders({"policyMappings": [{"policy": POLICY, "users": None, "groups": None}]}),
            "a mapping without its groups": holders({"policyMappings": [{"policy": POLICY, "users": [USER]}]}),
            "a user named twice": holders({"policyMappings": [{"policy": POLICY, "users": [USER, USER], "groups": None}]}),
            "a failed call": bootstrap.Result(1, NOT_AN_ANSWER),
            "an error of the client": bootstrap.Result(1, NO_SUCH_POLICY),
            "an empty answer": bootstrap.Result(0, ""),
        }
        # Each answer is given once while the account's user holds the policy and once while it holds nothing, where only the answer's own form can stop
        # the step. The mapping left out is then the real answer for a policy that nobody holds.
        for name, answer in answers.items():
            for held in ([POLICY], list[str]()):
                if not held and name.startswith("the mapping left out"):
                    continue
                with self.subTest(name, held=held):
                    world = deployed()
                    world.server.policies[POLICY]["Statement"].append(WIDER)
                    world.server.users[USER]["policies"] = held
                    world.server.holders_answer = answer
                    notice = bootstrap.SHARED_NOTICE if name == "a mapping without the account's own user" else bootstrap.ACCOUNT_NOTICE
                    self.assert_stopped(world, notice.format(label="the project user", policy_label="the project policy"))

    def test_a_policy_that_only_the_accounts_own_user_holds_or_that_nobody_holds_is_written_again(self) -> None:
        for held in ([POLICY], []):
            with self.subTest(held=held):
                world = deployed()
                world.server.policies[POLICY]["Statement"].append(WIDER)
                world.server.users[USER]["policies"] = list(held)
                world.run(repair=True)
                self.assertEqual(bootstrap.policy_document(BUCKET), world.server.policies[POLICY])
                self.assertEqual([POLICY], world.server.users[USER]["policies"])
                asked = [call.arguments for call in world.server.calls if call.kind == "read" and call.arguments[:3] == ("admin", "policy", "entities")]
                self.assertEqual({("admin", "policy", "entities", bootstrap.ALIAS, "--policy", POLICY)}, set(asked))

    def test_a_policy_or_a_holder_that_appears_after_the_look_stops_the_account_before_its_first_write(self) -> None:
        def foreign(world: World) -> None:
            world.server.users[USER]["policies"].append("readwrite")

        def second(world: World) -> None:
            world.server.users[SECOND] = {"status": "enabled", "policies": [POLICY], "groups": [], "password": OTHER_VALUE}

        cases = (
            (("admin", "user", "info", bootstrap.ALIAS, USER), foreign, bootstrap.FOREIGN_NOTICE),
            (("admin", "policy", "entities"), second, bootstrap.SHARED_NOTICE),
        )
        for target, change, notice in cases:
            with self.subTest(target=target):
                world = deployed()
                world.server.policies[POLICY]["Statement"].append(WIDER)
                world.settle()
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run(repair=True, runner=changing(world, target, functools.partial(change, world)))
                self.assertEqual([], world.server.writes())
                self.assertIn(WIDER, world.server.policies[POLICY]["Statement"])
                self.assertEqual(notice.format(label="the project user", policy_label="the project policy"), caught.exception.notice)

    def test_the_notices_name_the_account_the_owners_step_and_the_approval_and_no_foreign_name(self) -> None:
        world = deployed()
        world.server.users[USER]["policies"] = ["readwrite", POLICY]
        world.server.users[USER]["groups"] = ["admins"]
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(repair=True)
        notice = caught.exception.notice or ""
        for words in ("the project user", "removes that user in AIStor by hand", APPROVAL, "makes it again from its password file"):
            self.assertIn(words, notice)
        for name in ("readwrite", "admins"):
            self.assertNotIn(name, notice)


class NoticeClaimTest(unittest.TestCase):
    """A notice says what an answer showed and what the owner does next. The place that raises it cannot know what the run wrote before: the same text may
    stop a run before its first write and after many (round 3 of the review)."""

    def notices(self) -> dict[str, str]:
        return {name: text for name, text in vars(bootstrap).items() if name.endswith("_NOTICE")}

    def test_no_notice_says_what_the_run_wrote(self) -> None:
        self.assertEqual(7, len(self.notices()))
        for name, text in self.notices().items():
            with self.subTest(name):
                self.assertFalse(claims_a_write(text))

    def test_the_words_of_a_claim_about_writes_are_told_from_true_texts(self) -> None:
        self.assertEqual([True] * len(CLAIMS), [claims_a_write(text) for text in CLAIMS])
        self.assertEqual([False] * len(TRUE_TEXTS), [claims_a_write(text) for text in TRUE_TEXTS])

    def test_a_group_record_of_an_account_that_left_the_group_leads_to_the_repair_that_reads_the_group_again(self) -> None:
        """Finding 1 of round 4: the record says only that the user may still be a member. The deploy said that a group names it and to remove the account."""
        for user, label in ((USER, "the project user"), (AUDIT_USER, "the audit user"), (AIRBYTE_USER, "the airbyte user")):
            with self.subTest(label):
                world = deployed(airbyte=True)
                world.marker.recorded = {user: ["admins"]}
                world.server.known_groups.add("admins")
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run()
                self.assertEqual(bootstrap.GROUP_NOTICE.format(label=label), caught.exception.notice)
                self.assertIn("may still name it", caught.exception.notice or "")
                before = copy.deepcopy(world.server.users)
                world.run(repair=True)
                self.assertEqual(before, world.server.users)
                self.assertEqual([], [group for groups in world.marker.recorded.values() for group in groups])
                self.assertEqual([], world.run())

    def test_a_repair_whose_airbyte_policy_does_not_read_back_says_nothing_of_the_first_bootstrap_that_ended(self) -> None:
        """Finding 2 of round 4: the marker stands, so a plain deploy never makes the account."""
        world = deployed(airbyte=True)
        world.server.users.pop(AIRBYTE_USER)
        world.server.policies.pop(AIRBYTE_POLICY)

        def runner(call: Any) -> Any:
            answer = world.server(call)
            if call.kind == "policy_create" and call.arguments[0] == AIRBYTE_POLICY:
                world.server.policies.pop(AIRBYTE_POLICY)
            return answer

        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(repair=True, runner=runner)
        self.assertEqual(
            bootstrap.AIRBYTE_NOTICE.format(found="the policy that the step created does not read back"),
            caught.exception.notice,
        )
        self.assertNotIn("bootstrap is not ended", str(caught.exception))
        self.assertTrue(world.marker.exists)
        world.run(repair=True)
        self.assertEqual([], world.run())

    def test_only_a_state_that_the_step_just_read_tells_the_owner_to_remove_the_airbyte_account(self) -> None:
        """A failed read, a difference of the sign-in in OpenBao or a group record is no reason to remove the account: the next repair passes it as it is."""

        def unread(world: World) -> Any:
            return lambda call: error_answer("AccessDenied") if call.kind == "audit" and call.arguments[-1] == AIRBYTE_POLICY else world.server(call)

        def lost_sign_in(world: World) -> Any:
            world.airbyte_bao.stored = None
            return world.server

        for case, change, notice in (("a failed read", unread, bootstrap.ACCOUNT_NOTICE), ("no sign-in in OpenBao", lost_sign_in, bootstrap.DIFFERS_NOTICE)):
            with self.subTest(case):
                world = deployed(airbyte=True)
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run(runner=change(world))
                self.assertEqual(notice.format(label="the airbyte user"), caught.exception.notice)
                before = copy.deepcopy(world.server.users)
                world.run(repair=True)
                self.assertEqual(before, world.server.users)
                self.assertEqual([], world.run())

    def test_the_owner_can_follow_the_airbyte_notice_to_the_end(self) -> None:
        """AIStor refuses the removal of a policy that another user or a group holds, and only a run that the owner approved makes the account again on a
        host whose first bootstrap ended."""
        readme = " ".join((ROOT / "README.md").read_text().split())
        text = self.notices()["AIRBYTE_NOTICE"]
        steps = ("detach its policy from every other user and group that holds it", "remove its user and then its policy by hand", APPROVAL)
        places = [text.find(step) for step in steps]
        self.assertNotIn(-1, places)
        self.assertEqual(sorted(places), places)
        self.assertIn("enable it first, or remove a disabled user", text)
        self.assertEqual(2, readme.count("detach the policy `airbyte_landing_prefix` from every other user and group that holds it"))


START_STATUS = ("absent", "enabled", "disabled")
START_POLICY = ("absent", "other", "other held", "right", "right held")
START_FOREIGN: tuple[tuple[str, ...], ...] = ((), ("readwrite",), ("deny_all", "readwrite"))
START_GROUP = ("none", "shown", "recorded only")
# Who else holds the account's own policy by its name: nobody, a second user, or a group that has a member of its own.
START_SECOND = ("nobody", "user", "group")
THIRD = "synthetic-third"
ACCOUNTS = (*REPAIRED, (AIRBYTE_USER, AIRBYTE_POLICY, "the airbyte user"))
PASSWORDS = {USER: PROJECT_VALUE, AUDIT_USER: AUDIT_VALUE, AIRBYTE_USER: AIRBYTE_VALUE}
MODES = ("first bootstrap", "repair")
State = tuple[str, str, tuple[str, ...], str, str]
CREATED: State = ("enabled", "right held", (), "none", "nobody")


def start_states() -> Iterator[State]:
    """Every start state of one account: its user's status, its own policy (absent, with another document or the right one, held by the user or not), the
    foreign policies that the user holds, its group (none, one that the answer shows, one that the answer leaves out and the record keeps) and who else
    holds the account's own policy by its name, also while that policy is missing. A user that is absent holds nothing."""
    for status in START_STATUS:
        for policy in START_POLICY:
            if status == "absent" and policy.endswith("held"):
                continue
            for foreign in START_FOREIGN if status != "absent" else START_FOREIGN[:1]:
                for group in START_GROUP if status != "absent" else START_GROUP[:1]:
                    for second in START_SECOND:
                        yield status, policy, foreign, group, second


def documents() -> dict[str, dict[str, Any]]:
    """The document of each account's own policy, by its user."""
    return {
        USER: bootstrap.policy_document(BUCKET),
        AUDIT_USER: bootstrap.audit_policy_document(),
        AIRBYTE_USER: bootstrap.airbyte_policy_document(BUCKET, AIRBYTE_PREFIX),
    }


def host_of(mode: str) -> World:
    """The host that a run of ``mode`` starts on: a new one for a first bootstrap, one whose first bootstrap ended for a repair."""
    return World(airbyte=True) if mode == "first bootstrap" else deployed(airbyte=True)


def started(base: World, user: str, policy: str, state: State) -> World:
    """A copy of ``base`` whose account ``user`` is in the start state."""
    status, own, foreign, group, second = state
    world = copy.deepcopy(base)
    server = world.server
    server.policies["deny_all"] = json.loads(json.dumps(DENY_ALL))
    server.policies.pop(policy, None)
    if own != "absent":
        server.policies[policy] = documents()[user]
        if own.startswith("other"):
            server.policies[policy]["Statement"].append(WIDER)
    server.users.pop(user, None)
    if status != "absent":
        held = [*foreign, *([policy] if own.endswith("held") else [])]
        server.users[user] = {"status": status, "policies": held, "groups": [] if group == "none" else ["admins"], "password": PASSWORDS[user]}
    if group == "recorded only":
        server.omits_groups = True
        world.marker.recorded = {user: ["admins"]}
    if second == "user":
        server.users[SECOND] = {"status": "enabled", "policies": [policy], "groups": [], "password": OTHER_VALUE}
    elif second == "group":
        server.group_policies["analysts"] = [policy]
        server.users[THIRD] = {"status": "enabled", "policies": [], "groups": ["analysts"], "password": OTHER_VALUE}
    return world


def labels(user: str) -> dict[str, str]:
    """The words of a notice for the account of ``user``."""
    name = {USER: "project", AUDIT_USER: "audit", AIRBYTE_USER: "airbyte"}[user]
    return {"label": f"the {name} user", "policy_label": f"the {name} policy"}


class EveryStartStateTest(unittest.TestCase):
    """The rule over every start state of the stand-in server, for each of the three accounts, in a first bootstrap and in an approved repair, for a run
    that ends and for one that is cut off after each of its writes: no user loses a policy or a group, no policy that is not the account's own changes,
    and what each user of the server may do afterwards is what it could do before or exactly the account's own policy.

    Failure modes: a write takes a policy or a group away; a run that stops between two writes leaves an account with more than before; a write of a
    policy's document, also of one that was missing, changes what a second user or a group's member may do; an enable makes a foreign policy or a
    group's policy usable; the path that only creates, or the Airbyte account's, writes where the repair's path stops."""

    def judge(self, mode: str) -> int:
        base, wanted = host_of(mode), {name: frozenset({bootstrap.normalised(document)}) for name, document in documents().items()}
        runs = 0
        for user, policy, _ in ACCOUNTS:
            for state in start_states():
                whole = started(base, user, policy, state)
                with contextlib.suppress(bootstrap.BootstrapError):
                    whole.settle().run(repair=mode == "repair")
                for cut in (None, *range(len(whole.server.writes()))):
                    world = whole if cut is None else started(base, user, policy, state)
                    before = started(base, user, policy, state)
                    if cut is not None:
                        with self.assertRaises(Stopped):
                            world.run(repair=mode == "repair", runner=stopping(world, cut))
                    runs += 1
                    with self.subTest(mode=mode, user=user, state=state, cut=cut):
                        for name, found in before.server.users.items():
                            after = world.server.users.get(name)
                            if after is None:
                                self.fail("a user was removed")
                            self.assertLessEqual(set(found["policies"]), set(after["policies"]), "a policy was taken away")
                            self.assertLessEqual(set(found["groups"]), set(after["groups"]), "a group was taken away")
                        for name in {*before.server.users, *world.server.users}:
                            allowed = {rights(before.server, name)} | ({wanted[name]} if name in wanted else set())
                            self.assertIn(rights(world.server, name), allowed, f"{name} may do more than before and not exactly its own policy")
                        for name, document in before.server.policies.items():
                            if name != policy:
                                self.assertEqual(document, world.server.policies.get(name), "a policy that is not the account's own changed")
        return runs

    def test_no_first_bootstrap_leaves_any_user_with_more_than_before_or_than_exactly_its_own_policy(self) -> None:
        self.assertGreater(self.judge("first bootstrap"), 800)

    def test_no_repair_leaves_any_user_with_more_than_before_or_than_exactly_its_own_policy(self) -> None:
        self.assertGreater(self.judge("repair"), 800)

    def test_a_missing_policy_name_that_a_second_user_or_a_group_holds_stops_every_run_before_any_write_with_the_notice(self) -> None:
        for mode in MODES:
            for user, policy, _ in ACCOUNTS:
                for second in START_SECOND[1:]:
                    for check_only in (True, False):
                        with self.subTest(mode=mode, user=user, second=second, check_only=check_only):
                            world = started(host_of(mode), user, policy, ("absent", "absent", (), "none", second))
                            before = kept_state(world.settle())
                            with self.assertRaises(bootstrap.BootstrapError) as caught:
                                world.run(repair=mode == "repair", check_only=check_only)
                            self.assertEqual(([], before), (world.server.writes(), kept_state(world)), "the step wrote while another holds the name")
                            self.assertEqual(bootstrap.SHARED_NOTICE.format(**labels(user)), caught.exception.notice)

    def test_a_found_user_whose_status_is_not_one_of_the_servers_two_words_stops_every_run_before_any_write(self) -> None:
        for mode in MODES:
            for user, policy, _ in ACCOUNTS:
                for word, differs in itertools.product(("absent", "pending", "", "Enabled", "DISABLED"), (False, True)):
                    with self.subTest(mode=mode, user=user, word=word, differs=differs):
                        world = started(host_of(mode), user, policy, CREATED)
                        world.server.users[user]["status"] = word
                        if differs:
                            world.server.policies[policy]["Statement"].append(WIDER)
                        before = kept_state(world.settle())
                        with self.assertRaises(bootstrap.BootstrapError):
                            world.run(repair=mode == "repair")
                        self.assertEqual(([], before), (world.server.writes(), kept_state(world)))

    def test_each_of_the_servers_two_status_words_is_read_as_itself_and_absence_is_no_status(self) -> None:
        for word in ("enabled", "disabled"):
            world = started(host_of("repair"), USER, POLICY, (word, "right held", (), "none", "nobody"))
            answer = world.server(bootstrap.Call("read", ("admin", "user", "info", bootstrap.ALIAS, USER)))
            self.assertEqual(word, bootstrap.parse_user_info(answer.output, USER)[0])
            raw = printed(200, user_body({"status": word, "policyName": POLICY}))
            self.assertEqual(word, bootstrap.parse_user_info(bootstrap.parse_audit_user_info(raw, USER).output, USER)[0])
        for word in ("absent", "pending", "", "Enabled"):
            with self.subTest(word=word):
                shaped = {"status": "success", "accessKey": USER, "userStatus": word, "policyName": POLICY, "updatedAt": "2026-11-25T00:00:00Z"}
                with self.assertRaises(bootstrap.BootstrapError):
                    bootstrap.parse_user_info(json.dumps(shaped), USER)
                with self.assertRaises(bootstrap.BootstrapError):
                    bootstrap.parse_audit_user_info(printed(200, user_body({"status": word, "policyName": POLICY})), USER)
        for path in (MODULE, MODULE.with_name("aistor_workload_users.py")):
            words = [node.value for node in ast.walk(ast.parse(path.read_text())) if isinstance(node, ast.Constant)]
            self.assertNotIn("absent", words, f"{path.name} holds a status word that means absence")


WRITE_WORDS = {"policy_create": "write_policy", "user_add": "add_user", "enable": "enable_user", "attach": "attach_policy"}


def write_sites(source: str) -> dict[str, set[str]]:
    """Each kind of write of a module (the script of a policy's document, the script that adds a user, and the words ``enable`` and ``attach`` of an
    ``mc`` call) with the name of every function whose text holds it, and ``<module>`` for text outside a function. The keys of ``SCRIPTS`` are the
    scripts' own names and are not counted."""
    tree = ast.parse(source)
    scripts = {
        id(key)
        for node in tree.body
        if isinstance(node, ast.Assign) and [getattr(target, "id", None) for target in node.targets] == ["SCRIPTS"] and isinstance(node.value, ast.Dict)
        for key in node.value.keys
    }
    found: dict[str, set[str]] = {kind: set() for kind in WRITE_WORDS}

    def visit(node: ast.AST, owner: str) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.Constant) and child.value in found and id(child) not in scripts:
                found[child.value].add(owner)
            visit(child, child.name if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)) else owner)

    visit(tree, "<module>")
    return found


class WriteProofTest(unittest.TestCase):
    """Each kind of write (a policy's document, a user's create, an enable, an attach) has one function that makes the call, and that function makes it
    only after its own fresh reads: of who holds the policy's name, of the server's answer that the user does not exist, of a user that holds nothing
    foreign beside a policy that reads back.

    Failure modes: a path writes a policy while another user or a group holds its name, creates over a user that is there, enables or attaches for a
    user that holds a foreign policy or that a group names, or makes one of these calls outside its one function."""

    def setUp(self) -> None:
        self.world = deployed()
        self.account = bootstrap.project_account(USER, POLICY, BUCKET, PROJECT_VALUE, self.world.bao)

    def refused(self, call: Callable[[], None], notice: str | None = None) -> None:
        before = kept_state(self.world.settle())
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            call()
        self.assertEqual(([], before), (self.world.server.writes(), kept_state(self.world)), "the function wrote without its proof")
        if notice is not None:
            self.assertEqual(notice.format(**labels(USER)), caught.exception.notice)

    def test_each_kind_of_write_is_made_in_one_function_of_its_own_in_both_modules(self) -> None:
        wanted = {kind: {name} for kind, name in WRITE_WORDS.items()}
        for path in (MODULE, MODULE.with_name("aistor_workload_users.py")):
            with self.subTest(path.name):
                self.assertEqual(wanted, write_sites(path.read_text()))

    def test_the_search_finds_a_write_of_each_kind_outside_its_function(self) -> None:
        planted = (
            'SCRIPTS = {"user_add": "x", "policy_create": "y"}\n'
            'def add_user():\n    return Call("user_add", ())\n'
            'def other():\n    return [Call("user_add", ()), Call("policy_create", ()), Call("read", ("admin", "user", "enable"))]\n'
            'def third():\n    return ("admin", "policy", "attach")\n'
            'LATER = Call("read", ("admin", "policy", "attach"))\n'
        )
        self.assertEqual(
            {"user_add": {"add_user", "other"}, "policy_create": {"other"}, "enable": {"other"}, "attach": {"third", "<module>"}}, write_sites(planted)
        )

    def test_a_policys_document_is_not_written_while_another_user_or_a_group_holds_its_name_whether_the_policy_exists_or_not(self) -> None:
        server = self.world.server
        for there in (True, False):
            for second in ("user", "group", "an answer that is not whole"):
                with self.subTest(there=there, second=second):
                    self.setUp()
                    server = self.world.server
                    if there:
                        server.policies[POLICY]["Statement"].append(WIDER)
                    else:
                        del server.policies[POLICY]
                    server.users[USER]["policies"] = []
                    if second == "user":
                        server.users[SECOND] = {"status": "disabled", "policies": [POLICY], "groups": [], "password": OTHER_VALUE}
                    elif second == "group":
                        server.group_policies["analysts"] = [POLICY]
                    else:
                        server.holders_answer = bootstrap.Result(1, NOT_AN_ANSWER)
                    self.refused(
                        lambda: bootstrap.write_policy(self.world.server, self.account, []), None if second.startswith("an answer") else bootstrap.SHARED_NOTICE
                    )

    def test_a_policys_document_that_nobody_else_holds_is_written_and_read_back(self) -> None:
        self.world.server.policies[POLICY]["Statement"].append(WIDER)
        bootstrap.write_policy(self.world.settle().server, self.account, [POLICY])
        self.assertEqual((["policy_create"], bootstrap.policy_document(BUCKET)), (self.world.server.writes(), self.world.server.policies[POLICY]))

    def test_a_user_is_created_only_after_the_servers_own_answer_that_it_does_not_exist(self) -> None:
        self.refused(lambda: bootstrap.add_user(self.world.server, self.account, []))
        self.world.server.users[USER]["status"] = "disabled"
        self.refused(lambda: bootstrap.add_user(self.world.server, self.account, []))
        del self.world.server.users[USER]
        self.world.server.unreadable = ("admin", "user", "info", bootstrap.ALIAS, USER)
        self.refused(lambda: bootstrap.add_user(self.world.server, self.account, []))
        self.world.server.unreadable = ()
        bootstrap.add_user(self.world.settle().server, self.account, [AUDIT_USER])
        self.assertEqual(["user_add"], self.world.server.writes())
        self.assertEqual(("enabled", [], []), tuple(self.world.server.users[USER][key] for key in ("status", "policies", "groups")))

    def test_a_password_is_set_only_on_a_user_that_reads_as_exactly_made(self) -> None:
        user = self.world.server.users[USER]
        changes: tuple[dict[str, Any], ...] = ({"status": "disabled"}, {"policies": ["readwrite", POLICY]}, {"policies": []}, {"groups": ["admins"]})
        for change in changes:
            with self.subTest(change=change):
                kept = dict(user)
                user.update(change)
                self.refused(lambda: bootstrap.add_user(self.world.server, self.account, [], reset=True))
                user.update(kept)
        del self.world.server.users[USER]
        self.refused(lambda: bootstrap.add_user(self.world.server, self.account, [], reset=True))
        self.setUp()
        changed = bootstrap.project_account(USER, POLICY, BUCKET, LOST_VALUE, self.world.bao)
        bootstrap.add_user(self.world.settle().server, changed, [], reset=True)
        self.assertEqual((["user_add"], LOST_VALUE), (self.world.server.writes(), self.world.server.users[USER]["password"]))

    def unclean(self) -> Iterator[tuple[str, str | None]]:
        """Each state in which neither an enable nor an attach may be sent for the project user, with its notice."""
        user = self.world.server.users[USER]
        yield "a foreign policy", bootstrap.FOREIGN_NOTICE
        user["policies"] = ["readwrite"]
        yield "a foreign policy", bootstrap.FOREIGN_NOTICE
        user.update(policies=[], groups=["admins"])
        yield "a group that the answer shows", bootstrap.FOREIGN_NOTICE
        self.world.server.omits_groups = True
        self.world.marker.recorded = {USER: ["admins"]}
        yield "a group that the record keeps", bootstrap.FOREIGN_NOTICE
        user["groups"] = []
        self.world.marker.recorded = {}
        self.world.server.policies[POLICY]["Statement"].append(WIDER)
        yield "a document that differs", None
        del self.world.server.policies[POLICY]
        yield "a policy that is missing", None
        self.world.server.policies[POLICY] = bootstrap.policy_document(BUCKET)
        del self.world.server.users[USER]
        yield "a user that is not there", None

    def test_a_user_is_enabled_only_when_it_holds_nothing_foreign_and_its_policy_reads_back(self) -> None:
        self.world.server.users[USER].update(status="disabled", policies=["readwrite", POLICY])
        for name, notice in self.unclean():
            with self.subTest(name):
                self.refused(lambda: bootstrap.enable_user(self.world.server, self.world.marker, self.account), notice)
        self.setUp()
        self.world.server.users[USER].update(status="disabled", policies=[])
        bootstrap.enable_user(self.world.settle().server, self.world.marker, self.account)
        self.assertEqual((["admin user enable"], "enabled"), (self.world.server.writes(), self.world.server.users[USER]["status"]))

    def test_a_policy_is_attached_only_to_an_enabled_user_that_holds_nothing_foreign_and_only_when_it_reads_back(self) -> None:
        self.world.server.users[USER]["policies"] = ["readwrite", POLICY]
        for name, notice in self.unclean():
            with self.subTest(name):
                self.refused(lambda: bootstrap.attach_policy(self.world.server, self.world.marker, self.account), notice)
        self.setUp()
        self.world.server.users[USER].update(status="disabled", policies=[])
        self.refused(lambda: bootstrap.attach_policy(self.world.server, self.world.marker, self.account))
        self.world.server.users[USER]["status"] = "enabled"
        bootstrap.attach_policy(self.world.settle().server, self.world.marker, self.account)
        self.assertEqual((["admin policy attach"], [POLICY]), (self.world.server.writes(), self.world.server.users[USER]["policies"]))


class LiveCheckTest(unittest.TestCase):
    """A redeploy reads the live state, not a saved digest: any difference fails with a fixed message that names it, with no change and no root call."""

    def differs(self, mutate: Callable[[Server], object], *phrases: str, check_only: bool = False) -> str:
        world = deployed()
        mutate(world.server)
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(check_only=check_only)
        message = str(caught.exception)
        for phrase in phrases:
            self.assertIn(phrase, message)
        self.assertIn(APPROVAL, message, "the message names the one approval that lets the root pair repair it")
        self.assertEqual([], world.server.root_calls(), "no call as root")
        self.assertEqual([], world.server.writes())
        self.assertTrue(set(kinds(world.server)) <= {"audit", "audit_user", "sign_in", "location"})
        self.assertEqual(([], []), (world.bao.written, world.audit_bao.written))
        for value in (PROJECT_VALUE, AUDIT_VALUE, ROOT_SECOND):
            self.assertNotIn(value, message)
        return message

    def test_the_reviewers_probe_console_admin_attached_is_found_although_the_sign_in_works_and_the_policy_document_is_right(self) -> None:
        self.differs(lambda server: server.users[USER]["policies"].append("consoleAdmin"), "the project user holds the policy consoleAdmin")

    def test_the_reviewers_probe_a_group_added_is_found(self) -> None:
        self.differs(lambda server: server.users[USER]["groups"].append("admins"), "the project user is a member of the group admins")

    def test_the_reviewers_probe_the_group_description_lookup_of_mc_needs_admin_getgroup_so_the_check_reads_the_raw_user_answer_and_names_the_group(
        self,
    ) -> None:
        world = deployed()
        world.server.users[USER]["groups"].append("admins")
        mc_call = bootstrap.Call("audit", (AUDIT_USER, "admin", "user", "info", "aistor", USER), AUDIT_VALUE + "\n")
        self.assertEqual("AccessDenied", bootstrap.error_code(world.server(mc_call)), "the probe: mc stops at the group's description without admin:GetGroup")
        self.assertEqual(["admin:GetUser", "admin:GetPolicy"], bootstrap.AUDIT_ACTIONS, "the grant stays the two actions")
        world.server.calls.clear()
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run()
        self.assertIn("the project user is a member of the group admins", str(caught.exception))
        self.assertNotIn("AccessDenied", str(caught.exception))
        through_mc = [call for call in world.server.calls if call.kind == "audit" and call.arguments[1:4] == ("admin", "user", "info")]
        self.assertEqual([], through_mc, "no call reads a user through mc")

    def test_the_raw_answer_is_turned_into_the_form_that_the_rest_of_the_check_reads_and_a_failed_call_keeps_no_output(self) -> None:
        body = json.dumps({"policyName": f"{POLICY},b", "status": "disabled", "memberOf": ["g1", "g2"], "updatedAt": "2026-11-25T00:00:00Z"})
        done = bootstrap.audit_user_info(lambda call: printed(200, body), AUDIT_USER, AUDIT_VALUE, USER)
        self.assertEqual((0, ("disabled", [POLICY, "b"], ["g1", "g2"])), (done.status, bootstrap.parse_user_info(done.output, USER)))
        bare = bootstrap.audit_user_info(lambda call: printed(200, user_body({"status": "enabled"})), AUDIT_USER, AUDIT_VALUE, USER)
        self.assertEqual(("enabled", [], []), bootstrap.parse_user_info(bare.output, USER))
        for code in ("XMinioAdminNoSuchUser", "AccessDenied", "SignatureDoesNotMatch"):
            with self.subTest(code=code):
                status = 404 if code == "XMinioAdminNoSuchUser" else 403
                answer = bootstrap.audit_user_info(lambda call, code=code, status=status: raw_error(code, status), AUDIT_USER, AUDIT_VALUE, USER)
                self.assertEqual(code, bootstrap.error_code(answer))
        failed = bootstrap.audit_user_info(lambda call: bootstrap.Result(7, f"curl: (7) {NOT_AN_ANSWER} {AUDIT_VALUE}"), AUDIT_USER, AUDIT_VALUE, USER)
        self.assertEqual((7, ""), (failed.status, failed.output))
        shaped = {"policyName": POLICY, "status": "enabled"}
        planted = tuple((user_body({**shaped, "memberOf": value}), 200) for value in (False, 0, "", "g", {}, {"name": "g"}))
        misshapen = (
            ("<html>gateway</html>", 502),
            ("garbage", 200),
            ("[]", 200),
            (user_body({"status": 5}), 200),
            (user_body({"status": "enabled", "memberOf": "g"}), 200),
            *planted,
        )
        for body, status in misshapen:
            with self.subTest(body=body, status=status), self.assertRaises(bootstrap.BootstrapError):
                answer = bootstrap.audit_user_info(lambda call, body=body, status=status: printed(status, body), AUDIT_USER, AUDIT_VALUE, USER)
                self.assertIsNone(bootstrap.error_code(answer))
                bootstrap.checked(answer, "read the user") if answer.status else bootstrap.parse_user_info(answer.output, USER)

    def test_the_reviewers_probe_a_removed_bucket_versioning_read_in_the_policy_is_found(self) -> None:
        def mutate(server: Server) -> None:
            server.policies[POLICY]["Statement"][0]["Action"].remove("s3:GetBucketVersioning")

        self.differs(mutate, "the project policy's document differs from the desired one")

    def test_the_reviewers_probe_a_renamed_policy_with_an_identical_document_is_found_because_the_user_must_hold_exactly_the_project_policy_by_name(
        self,
    ) -> None:
        def mutate(server: Server) -> None:
            server.policies["renamed_policy"] = json.loads(json.dumps(server.policies[POLICY]))
            server.users[USER]["policies"] = ["renamed_policy"]

        self.differs(mutate, "the project user holds the policy renamed_policy", "the project user does not hold the project policy")

    def test_a_widened_policy_a_missing_policy_a_missing_user_and_a_disabled_user_are_each_found(self) -> None:
        def widen(server: Server) -> None:
            server.policies[POLICY]["Statement"][0]["Resource"].append("arn:aws:s3:::*")

        self.differs(widen, "the project policy's document differs from the desired one")
        self.differs(lambda server: server.policies.pop(POLICY), "the project policy does not exist")
        self.differs(lambda server: server.users.pop(USER), "the project user does not exist")
        self.differs(lambda server: server.users[USER].update(status="disabled"), "the project user is not enabled")

    def test_the_audit_identity_is_held_to_the_same_form_so_a_widened_auditor_is_found(self) -> None:
        self.differs(lambda server: server.users[AUDIT_USER]["policies"].append("consoleAdmin"), "the audit user holds the policy consoleAdmin")
        self.differs(lambda server: server.users[AUDIT_USER]["groups"].append("admins"), "the audit user is a member of the group admins")

        def widen(server: Server) -> None:
            server.policies[AUDIT_POLICY]["Statement"][0]["Action"].append("admin:*")

        self.differs(widen, "the audit policy's document differs from the desired one")

    def test_every_difference_is_named_in_one_message(self) -> None:
        def mutate(server: Server) -> None:
            server.users[USER]["policies"].append("consoleAdmin")
            server.users[USER]["groups"].append("admins")
            server.policies[POLICY]["Statement"][0]["Action"].remove("s3:ListBucket")

        self.differs(
            mutate,
            "the project user holds the policy consoleAdmin",
            "the project user is a member of the group admins",
            "the project policy's document differs from the desired one",
        )

    def test_a_policy_name_of_another_form_is_not_repeated_in_the_message(self) -> None:
        def mutate(server: Server) -> None:
            server.users[USER]["policies"] = ["bad name; rm -rf", POLICY]

        message = self.differs(mutate, "the project user holds a policy whose name is of another form")
        self.assertNotIn("rm -rf", message)

    def test_a_check_run_finds_the_same_differences(self) -> None:
        self.differs(lambda server: server.users[USER]["policies"].append("consoleAdmin"), "consoleAdmin", check_only=True)

    def test_a_matching_redeploy_reads_four_answers_as_the_audit_identity_lists_the_bucket_as_the_project_user_and_makes_no_root_call_and_no_write(
        self,
    ) -> None:
        world = deployed()
        self.assertEqual([], world.run())
        self.assertEqual(["audit_user", "audit", "audit_user", "audit", "sign_in"], [call.kind for call in world.server.calls])
        self.assertEqual([], world.server.root_calls())
        self.assertEqual([], world.server.writes())
        self.assertEqual(([], [], 0), (world.bao.written, world.audit_bao.written, world.marker.writes))

    def test_the_sign_ins_are_the_ones_that_openbao_keeps_and_the_password_files_are_not_used(self) -> None:
        world = deployed()
        self.assertEqual([], world.run(password=LOST_VALUE, audit_password=OTHER_VALUE))
        self.assertEqual([AUDIT_VALUE + "\n"] * 4 + [PROJECT_VALUE + "\n"], [call.stdin for call in world.server.calls])

    def test_a_bucket_that_does_not_exist_yet_still_counts_as_a_sign_in_because_the_listing_was_allowed_and_found_no_bucket(self) -> None:
        world = deployed()
        world.server.bucket_exists = False
        self.assertEqual([], world.run())
        self.assertEqual([], world.server.root_calls())

    def test_a_missing_bucket_hides_no_refused_sign_in_and_no_user_without_a_policy(self) -> None:
        cases: list[tuple[str, Callable[[Any], object]]] = [
            ("another password", lambda server: server.users[USER].update(password=OTHER_VALUE)),
            ("no policy", lambda server: server.users[USER].update(policies=[])),
        ]
        for label, change in cases:
            with self.subTest(label):
                world = deployed()
                world.server.bucket_exists = False
                change(world.server)
                with self.assertRaises(bootstrap.BootstrapError):
                    world.run()
                self.assertEqual([], world.server.root_calls())

    def test_a_refused_sign_in_of_the_project_user_fails_closed_without_root(self) -> None:
        world = deployed()
        world.server.users[USER]["password"] = OTHER_VALUE
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run()
        self.assertIn("the sign-in that OpenBao keeps for the project user is refused", str(caught.exception))
        self.assertIn(APPROVAL, str(caught.exception))
        self.assertEqual([], world.server.root_calls())
        self.assertEqual([], world.server.writes())
        self.assertEqual(([], []), (world.bao.written, world.audit_bao.written))

    def test_access_denied_of_an_offline_or_unlicensed_server_is_a_failure_and_never_a_reason_to_use_root(self) -> None:
        cases: list[tuple[str, Callable[[Any], object]]] = [
            ("the S3 sign-in", lambda server: setattr(server, "sign_in_answer", error_answer("AccessDenied"))),
            ("the audit reads", lambda server: setattr(server, "audit_answer", error_answer("AccessDenied"))),
        ]
        for label, change in cases:
            with self.subTest(label):
                world = deployed()
                change(world.server)
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run()
                self.assertIn("AccessDenied", str(caught.exception))
                self.assertEqual([], world.server.root_calls())
                self.assertEqual([], world.server.writes())

    def test_a_sign_in_that_is_neither_a_success_nor_a_refusal_fails_without_root_and_without_the_output(self) -> None:
        for answer in (bootstrap.Result(1, NOT_AN_ANSWER), bootstrap.Result(1, ""), bootstrap.Result(1, "[]"), error_answer("InternalError")):
            for which in ("sign_in_answer", "audit_answer"):
                with self.subTest(answer=answer, which=which):
                    world = deployed()
                    setattr(world.server, which, answer)
                    with self.assertRaises(bootstrap.BootstrapError) as caught:
                        world.run()
                    self.assertEqual([], world.server.root_calls())
                    self.assertNotIn("connection refused", str(caught.exception))
                    self.assertNotIn(PROJECT_VALUE, str(caught.exception))

    def test_a_refused_audit_sign_in_fails_closed_and_says_which_identity(self) -> None:
        world = deployed()
        world.server.users[AUDIT_USER]["password"] = OTHER_VALUE
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run()
        self.assertIn("the audit identity's sign-in that OpenBao keeps is refused", str(caught.exception))
        self.assertIn(APPROVAL, str(caught.exception))
        self.assertEqual([], world.server.root_calls())

    def test_a_sign_in_that_openbao_does_not_keep_fails_closed_before_any_call_to_aistor(self) -> None:
        cases: list[tuple[str, Callable[[Any], object]]] = [
            ("no project sign-in", lambda world: setattr(world.bao, "stored", None)),
            ("no audit sign-in", lambda world: setattr(world.audit_bao, "stored", None)),
            ("a sign-in of another user", lambda world: setattr(world.bao, "stored", {"user": "someone_else", "password": OTHER_VALUE})),
            ("a document of another form", lambda world: setattr(world.audit_bao, "stored", {"user": AUDIT_USER, "password": 5})),
        ]
        for label, change in cases:
            with self.subTest(label):
                world = deployed()
                change(world)
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run()
                self.assertIn(APPROVAL, str(caught.exception))
                self.assertEqual([], world.server.calls)

    def test_a_read_of_openbao_that_fails_stops_before_any_call_to_aistor(self) -> None:
        for which in ("bao", "audit_bao"):
            with self.subTest(which):
                world = deployed()
                getattr(world, which).unreadable = True
                with self.assertRaises(bootstrap.BootstrapError):
                    world.run()
                self.assertEqual([], world.server.calls)

    def test_a_live_state_check_after_a_host_made_with_the_old_digest_needs_no_digest(self) -> None:
        world = deployed()
        world.bao.stored = {"user": USER, "password": PROJECT_VALUE, "policy_sha256": "0" * 64}
        self.assertEqual([], world.run())


class RootOnlyOnceTest(unittest.TestCase):
    """Root runs on the first bootstrap of a host and after that only for one deploy that the owner approved."""

    def test_the_run_after_the_first_bootstrap_makes_no_call_as_root_whatever_differs(self) -> None:
        cases: list[tuple[str, Callable[[Any], object]]] = [
            ("a user that is gone", lambda server: server.users.pop(USER)),
            ("a policy that is gone", lambda server: server.policies.pop(POLICY)),
            ("an extra policy", lambda server: server.users[USER]["policies"].append("consoleAdmin")),
            ("a changed password", lambda server: server.users[USER].update(password=OTHER_VALUE)),
        ]
        for label, mutate in cases:
            with self.subTest(label):
                world = deployed()
                mutate(world.server)
                with self.assertRaises(bootstrap.BootstrapError):
                    world.run()
                self.assertEqual([], world.server.root_calls())

    def test_the_approval_runs_the_root_step_once_and_the_run_after_it_matches_without_root(self) -> None:
        world = deployed()
        world.server.users[USER]["policies"] = []
        world.server.policies[POLICY]["Statement"][0]["Action"].remove("s3:GetBucketVersioning")
        self.assertEqual(["create the policy", "attach the policy to the user"], world.run(repair=True))
        world.settle()
        self.assertEqual([], world.run())
        self.assertEqual([], world.server.root_calls())

    def test_the_approval_on_a_host_that_matches_changes_nothing_and_writes_no_marker(self) -> None:
        world = deployed()
        self.assertEqual([], world.run(repair=True))
        self.assertEqual([], world.server.writes())
        self.assertEqual(0, world.marker.writes)
        self.assertEqual(([], []), (world.bao.written, world.audit_bao.written))

    def test_a_user_that_is_gone_is_made_again_only_with_the_approval(self) -> None:
        world = deployed()
        del world.server.users[USER]
        self.assertEqual(["create the user", "attach the policy to the user"], world.run(repair=True))
        self.assertEqual(PROJECT_VALUE, world.server.users[USER]["password"])

    def test_a_sign_in_that_openbao_lost_is_written_again_only_with_the_approval_after_a_sign_in_with_the_files_password(self) -> None:
        world = deployed()
        world.bao.stored = None
        world.audit_bao.stored = None
        self.assertEqual([PUBLISH, PUBLISH_AUDIT], world.run(repair=True))
        self.assertEqual([{"user": USER, "password": PROJECT_VALUE}], world.bao.written)
        self.assertEqual([{"user": AUDIT_USER, "password": AUDIT_VALUE}], world.audit_bao.written)
        world.settle()
        self.assertEqual([], world.run())

    def test_access_denied_in_the_first_bootstrap_is_a_failure_and_leaves_no_marker(self) -> None:
        world = World()
        world.server.sign_in_answer = error_answer("AccessDenied")
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run()
        self.assertIn("AccessDenied", str(caught.exception))
        self.assertFalse(world.marker.exists)
        self.assertEqual(([], []), (world.bao.written, world.audit_bao.written))


class MissingBucketTest(unittest.TestCase):
    """The first deploy of a host runs before ``make storage-up`` makes the bucket. The client's answer for that holds no S3 code."""

    def answered(self, result: Any) -> Any:
        return bootstrap.signed_in(lambda call: result, USER, BUCKET, PROJECT_VALUE)

    def refused_as_unknown(self, result: Any) -> None:
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            self.answered(result)
        message = str(caught.exception)
        for text in (BUCKET, PROJECT_VALUE, "does not exist", "leaked"):
            self.assertNotIn(text, message)

    def test_the_first_bootstrap_of_a_host_without_the_bucket_finishes_keeps_both_sign_ins_and_writes_the_marker(self) -> None:
        world = World()
        world.server.bucket_exists = False
        self.assertEqual(FIRST_ACTIONS, world.run())
        self.assertEqual((1, 1, 1), (len(world.bao.written), len(world.audit_bao.written), world.marker.writes))
        self.assertEqual([], world.run(), "the next deploy, still without the bucket, matches")

    def test_the_clients_answer_for_the_projects_missing_bucket_is_a_sign_in(self) -> None:
        self.assertIs(True, self.answered(no_bucket_answer(BUCKET)))

    def test_a_code_decides_it_only_in_the_clients_whole_error(self) -> None:
        for code in ("InvalidAccessKeyId", "SignatureDoesNotMatch"):
            with self.subTest(code=code):
                self.assertIs(False, self.answered(s3_client_error(code, BUCKET)))
                self.refused_as_unknown(changed_answer("error", "cause", "error", "Code", to=code))
        for other in ("AccessDenied", "InternalError", ""):
            with self.subTest(code=other):
                self.refused_as_unknown(s3_client_error(other, BUCKET))

    def test_any_other_form_that_speaks_of_a_missing_bucket_is_not_a_sign_in(self) -> None:
        sentence = f"Bucket `{BUCKET}` does not exist."
        good = no_bucket_answer(BUCKET).output
        documents: list[tuple[str, Any]] = [
            ("another bucket", no_bucket_answer("another-bucket")),
            ("a bucket whose name holds the project's", no_bucket_answer(BUCKET + "-copy")),
            ("another exit status", no_bucket_answer(BUCKET, status=2)),
            ("a killed call", no_bucket_answer(BUCKET, status=137)),
            ("a status of success", changed_answer("status", to="success")),
            ("no status", changed_answer("status", to=REMOVED)),
            ("a field beside the error", changed_answer("other", to="text")),
            ("the sentence in the message", changed_answer("error", "message", to="Unable to list bucket. " + sentence)),
            ("another message", changed_answer("error", "message", to="Unable to list folder.")),
            ("no message", changed_answer("error", "message", to=REMOVED)),
            ("another type", changed_answer("error", "type", to="fatal")),
            ("no type", changed_answer("error", "type", to=REMOVED)),
            ("a field in the error", changed_answer("error", "other", to="text")),
            ("no cause", changed_answer("error", "cause", to=REMOVED)),
            ("a cause that is null", changed_answer("error", "cause", to=None)),
            ("a cause that is text", changed_answer("error", "cause", to=sentence)),
            ("the cause's message of another bucket", changed_answer("error", "cause", "message", to="Bucket `another-bucket` does not exist.")),
            ("text after the cause's message", changed_answer("error", "cause", "message", to=sentence + " Access Denied.")),
            ("no cause's message", changed_answer("error", "cause", "message", to=REMOVED)),
            ("a field in the cause", changed_answer("error", "cause", "other", to="text")),
            ("no cause's error", changed_answer("error", "cause", "error", to=REMOVED)),
            ("a cause's error that is null", changed_answer("error", "cause", "error", to=None)),
            ("a cause's error that is text", changed_answer("error", "cause", "error", to="InvalidAccessKeyId")),
            ("an empty cause's error", changed_answer("error", "cause", "error", to={})),
            ("the cause's error of another bucket", changed_answer("error", "cause", "error", "Bucket", to="another-bucket")),
            ("a field in the cause's error", changed_answer("error", "cause", "error", "Key", to="text")),
            ("an error that is text", changed_answer("error", to=sentence)),
            ("the message alone", bootstrap.Result(1, json.dumps({"status": "error", "error": {"message": "Unable to list bucket. " + sentence}}))),
            ("a second line", bootstrap.Result(1, good + good)),
            ("a line before the answer", bootstrap.Result(1, "leaked\n" + good)),
            ("the words alone", bootstrap.Result(1, sentence)),
        ]
        for label, result in documents:
            with self.subTest(label):
                self.refused_as_unknown(result)

    def test_an_answer_that_names_a_key_twice_is_no_sign_in_whichever_value_comes_last(self) -> None:
        good = no_bucket_answer(BUCKET).output.strip()
        status, kind, bucket = '"status": "error"', '"type": "error"', f'"error": {{"Bucket": "{BUCKET}"}}'
        documents = [
            ("the status twice with one value", good.replace(status, f"{status}, {status}", 1)),
            ("the type twice with one value", good.replace(kind, f"{kind}, {kind}", 1)),
            ("the bucket twice with one value", good.replace(bucket, f'"error": {{"Bucket": "{BUCKET}", "Bucket": "{BUCKET}"}}', 1)),
            ("a status of success before the last", good.replace(status, f'"status": "success", {status}', 1)),
            ("another type before the last", good.replace(kind, f'"type": "fatal", {kind}', 1)),
            ("another bucket before the last", good.replace(bucket, f'"error": {{"Bucket": "another-bucket", "Bucket": "{BUCKET}"}}', 1)),
        ]
        for label, text in documents:
            with self.subTest(label):
                self.assertNotEqual(good, text)
                self.refused_as_unknown(bootstrap.Result(1, text + "\n"))

    def test_the_missing_bucket_answer_is_no_sign_in_of_the_audit_identity_and_no_answer_to_its_reads(self) -> None:
        with self.assertRaises(bootstrap.BootstrapError):
            bootstrap.audit_signed_in(lambda call: no_bucket_answer(BUCKET), bootstrap.audit_account(AUDIT_USER, AUDIT_POLICY, AUDIT_VALUE, None), AUDIT_VALUE)
        with self.assertRaises(bootstrap.BootstrapError):
            bootstrap.checked(no_bucket_answer(BUCKET), "read the policy")


class SignInTest(unittest.TestCase):
    def test_each_answer_of_a_sign_in_is_a_success_a_refusal_or_a_failure_and_access_denied_is_a_failure(self) -> None:
        def answered(result: Any) -> Any:
            return bootstrap.signed_in(lambda call: result, USER, BUCKET, PROJECT_VALUE)

        self.assertIs(True, answered(bootstrap.Result(0, "")))
        self.assertIs(True, answered(no_bucket_answer(BUCKET)), "the client's whole answer for the project's own bucket")
        for code in ("InvalidAccessKeyId", "SignatureDoesNotMatch"):
            with self.subTest(code=code):
                self.assertIs(False, answered(error_answer(code)))
        # A coded NoSuchBucket names no bucket that the step can trust (lead rule C9 c): it is a failure.
        for result in (error_answer("NoSuchBucket"), error_answer("AccessDenied"), error_answer("InternalError"), bootstrap.Result(1, NOT_AN_ANSWER)):
            with self.subTest(result=result), self.assertRaises(bootstrap.BootstrapError):
                answered(result)

    def test_each_answer_of_an_audit_sign_in_is_the_same(self) -> None:
        def answered(result: Any) -> Any:
            return bootstrap.audit_signed_in(lambda call: result, bootstrap.audit_account(AUDIT_USER, AUDIT_POLICY, AUDIT_VALUE, None), AUDIT_VALUE)

        self.assertIs(True, answered(printed(200, user_body({"status": "enabled", "policyName": AUDIT_POLICY}))))
        for code in ("InvalidAccessKeyId", "SignatureDoesNotMatch"):
            with self.subTest(code=code):
                self.assertIs(False, answered(raw_error(code, 403)))
        for result in (raw_error("AccessDenied", 403), raw_error("InternalError", 500), bootstrap.Result(1, NOT_AN_ANSWER)):
            with self.subTest(result=result), self.assertRaises(bootstrap.BootstrapError):
                answered(result)

    def test_a_bucket_answer_or_a_success_status_that_is_no_user_status_is_no_audit_sign_in(self) -> None:
        # A user read answers with user information or a refusal: a bucket code, or a 200 whose status is no account status, is neither, and stops the
        # bootstrap before the audit credential is published or the marker written.
        def answered(result: Any) -> Any:
            return bootstrap.audit_signed_in(lambda call: result, bootstrap.audit_account(AUDIT_USER, AUDIT_POLICY, AUDIT_VALUE, None), AUDIT_VALUE)

        for label, result in (
            ("a 404 with NoSuchBucket", raw_error("NoSuchBucket", 404)),
            ("a 200 with an error status", printed(200, user_body({"status": "error", "policyName": AUDIT_POLICY}))),
            ("a 200 with another status word", printed(200, user_body({"status": "success", "policyName": AUDIT_POLICY}))),
        ):
            with self.subTest(label), self.assertRaises(bootstrap.BootstrapError):
                answered(result)


class VerifyBeforePublishTest(unittest.TestCase):
    """OpenBao is written only with a password that has just signed in. A password that nothing has verified never replaces the one that works."""

    def test_a_new_password_file_never_replaces_the_working_password_in_openbao(self) -> None:
        world = deployed()
        self.assertEqual([], world.run(password=LOST_VALUE, repair=True))
        self.assertEqual(([], []), (world.bao.written, world.audit_bao.written))
        self.assertEqual(PROJECT_VALUE, world.bao.stored["password"] if world.bao.stored else None)
        self.assertNotIn("user_add", world.server.writes())

    def test_openbao_that_holds_nothing_is_given_the_files_password_after_it_signed_in_and_not_before(self) -> None:
        world = deployed()
        world.bao.stored = None
        world.audit_bao.stored = None
        world.marker.exists = False
        self.assertEqual([PUBLISH, PUBLISH_AUDIT, RECORD], world.run())
        self.assertEqual(
            {"sign_in", "audit_user"}, {kind for kind in kinds(world.server) if kind in ("sign_in", "audit", "audit_user")}, "the passwords signed in"
        )

    def test_a_sign_in_in_openbao_that_no_longer_works_is_replaced_by_the_files_password_when_that_one_signs_in(self) -> None:
        world = deployed()
        world.bao.stored = {"user": USER, "password": OTHER_VALUE}
        self.assertEqual([PUBLISH], world.run(repair=True))
        self.assertEqual(PROJECT_VALUE, world.bao.stored["password"] if world.bao.stored else None)

    def test_a_sign_in_of_another_user_in_openbao_is_not_used_and_is_replaced_after_a_verified_sign_in(self) -> None:
        world = deployed()
        world.bao.stored = {"user": "someone_else", "password": OTHER_VALUE}
        self.assertEqual([PUBLISH], world.run(repair=True))
        self.assertEqual(USER, world.bao.stored["user"] if world.bao.stored else None)
        self.assertNotIn(OTHER_VALUE, [call.stdin.rstrip("\n") for call in world.server.calls if call.stdin])

    def test_a_document_in_openbao_of_another_form_is_not_used_and_is_replaced_after_a_verified_sign_in(self) -> None:
        for stored in ({}, {"user": USER}, {"password": 5, "user": USER}, {"user": 7, "password": "x"}):
            with self.subTest(stored=stored):
                world = deployed()
                world.bao.stored = stored
                self.assertEqual([PUBLISH], world.run(repair=True))
                self.assertEqual(PROJECT_VALUE, world.bao.stored["password"] if world.bao.stored else None)

    def test_nothing_that_signs_in_with_a_user_that_exists_refuses_by_name_of_the_approval_and_changes_no_password_and_no_openbao_value(self) -> None:
        for which, user, kept in (("the project user", USER, "bao"), ("the audit user", AUDIT_USER, "audit_bao")):
            with self.subTest(which):
                world = deployed()
                world.marker.exists = False
                world.server.users[user]["password"] = OTHER_VALUE
                getattr(world, kept).stored = {"user": user, "password": LOST_VALUE}
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run()
                message = str(caught.exception)
                self.assertIn(APPROVAL, message)
                for value in (PROJECT_VALUE, AUDIT_VALUE, OTHER_VALUE, LOST_VALUE):
                    self.assertNotIn(value, message)
                self.assertNotIn("user_add", world.server.writes())
                self.assertEqual([], getattr(world, kept).written)
                self.assertEqual(OTHER_VALUE, world.server.users[user]["password"])
                self.assertEqual(0, world.marker.writes)

    def test_the_approved_repair_sets_the_files_password_on_the_user_and_then_keeps_it_in_openbao_after_a_sign_in(self) -> None:
        for user, kept, action, value, publish in (
            (USER, "bao", SET_VALUE, PROJECT_VALUE, PUBLISH),
            (AUDIT_USER, "audit_bao", SET_AUDIT_VALUE, AUDIT_VALUE, PUBLISH_AUDIT),
        ):
            with self.subTest(user):
                world = deployed()
                world.server.users[user]["password"] = OTHER_VALUE
                getattr(world, kept).stored = {"user": user, "password": LOST_VALUE}
                self.assertEqual([action, publish], world.run(repair=True))
                self.assertEqual(value, world.server.users[user]["password"])
                self.assertEqual(value, getattr(world, kept).stored["password"])
                add = next(call for call in world.server.calls if call.kind == "user_add")
                self.assertEqual(value + "\n", add.stdin)

    def test_a_user_that_was_made_in_this_run_and_cannot_sign_in_fails_and_publishes_nothing(self) -> None:
        world = World()
        original = Server.sign_in

        def never(self: Server, words: list[str], password: str) -> Any:
            return error_answer("SignatureDoesNotMatch")

        Server.sign_in = never  # type: ignore[method-assign]
        try:
            with self.assertRaises(bootstrap.BootstrapError):
                world.run()
        finally:
            Server.sign_in = original  # type: ignore[method-assign]
        self.assertEqual(([], [], 0), (world.bao.written, world.audit_bao.written, world.marker.writes))

    def test_the_audit_user_that_was_made_in_this_run_and_cannot_sign_in_fails_and_leaves_no_marker(self) -> None:
        world = World()
        world.server.audit_answer = error_answer("SignatureDoesNotMatch")
        with self.assertRaises(bootstrap.BootstrapError):
            world.run()
        self.assertEqual(0, world.marker.writes)
        self.assertEqual([], world.audit_bao.written)

    def test_a_write_that_openbao_did_not_keep_is_found_by_the_read_back_and_fails(self) -> None:
        world = World()
        world.bao.lose_writes = True
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run()
        self.assertNotIn(PROJECT_VALUE, str(caught.exception))

    def test_a_check_run_does_not_write_openbao_and_names_the_writes(self) -> None:
        world = deployed()
        world.bao.stored = None
        world.audit_bao.stored = None
        world.marker.exists = False
        self.assertEqual([PUBLISH, PUBLISH_AUDIT, RECORD], world.run(check_only=True))
        self.assertEqual(([], [], 0), (world.bao.written, world.audit_bao.written, world.marker.writes))
        self.assertEqual([], world.server.writes())


class MainWiringTest(unittest.TestCase):
    """``main`` gives ``reconcile`` the approval, the check mode and the marker exactly as the task's parameters name them, and the passwords from the files."""

    def run_main(self, *, repair: bool, check_mode: bool, airbyte: bool = False, raised: Exception | None = None) -> dict[str, Any]:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        folder = Path(directory.name)
        (folder / "project").write_text(PROJECT_VALUE + "\n")
        (folder / "audit").write_text(AUDIT_VALUE + "\n")
        (folder / "airbyte").write_text(AIRBYTE_VALUE + "\n")
        params = {
            "compose_command": COMPOSE,
            "service": "aistor",
            "user": USER,
            "policy": POLICY,
            "bucket": BUCKET,
            "password_file": str(folder / "project"),
            "audit_user": AUDIT_USER,
            "audit_policy": AUDIT_POLICY,
            "audit_password_file": str(folder / "audit"),
            "marker_file": str(folder / "marker"),
            "openbao_address": "http://127.0.0.1:8200",
            "openbao_role": "bootstrap",
            "openbao_secret_id_file": str(folder / "secret_id"),
            "openbao_path": "secret/data/services/aistor/aistor",
            "audit_openbao_path": "secret/data/services/aistor/audit",
            "repair": repair,
        }
        if airbyte:
            params |= {
                "airbyte_user": AIRBYTE_USER,
                "airbyte_policy": AIRBYTE_POLICY,
                "airbyte_prefix": AIRBYTE_PREFIX,
                "airbyte_password_file": str(folder / "airbyte"),
                "airbyte_openbao_path": "secret/data/services/airbyte/aistor",
            }
        seen: dict[str, Any] = {}

        class FakeModule:
            def __init__(self, **_: Any) -> None:
                self.params = params
                self.check_mode = check_mode

            def exit_json(self, **fields: Any) -> None:
                seen["exit"] = fields

            def fail_json(self, **fields: Any) -> None:
                seen["fail"] = fields

        def fake_reconcile(runner: Any, marker: Any, project: Any, audit: Any, bucket: str, *, check_only: bool, repair: bool, extra: Any = ()) -> list[str]:
            seen.update(marker=marker.path, project=project, audit=audit, bucket=bucket, check_only=check_only, repair=repair, extra=list(extra))
            if raised is not None:
                raise raised
            return []

        original = (bootstrap.AnsibleModule, bootstrap.reconcile)
        bootstrap.AnsibleModule, bootstrap.reconcile = FakeModule, fake_reconcile
        try:
            bootstrap.main()
        finally:
            bootstrap.AnsibleModule, bootstrap.reconcile = original
        seen["folder"] = folder
        return seen

    def test_only_the_airbyte_account_notice_is_given_to_the_task_as_its_notice(self) -> None:
        """The task shows the field ``notice`` and hides every other message: only the fixed notice of AIStor's Airbyte account may fill it."""
        notice = self.run_main(repair=False, check_mode=False, raised=bootstrap.AccountNotice("synthetic fixed notice"))["fail"]
        self.assertEqual({"msg": "synthetic fixed notice", "notice": "synthetic fixed notice"}, notice)
        other = self.run_main(repair=False, check_mode=False, raised=bootstrap.BootstrapError("synthetic other message"))["fail"]
        self.assertEqual({"msg": "synthetic other message"}, other)

    def test_the_approval_and_the_check_mode_are_passed_as_they_are_given(self) -> None:
        for repair in (False, True):
            for check_mode in (False, True):
                with self.subTest(repair=repair, check_mode=check_mode):
                    seen = self.run_main(repair=repair, check_mode=check_mode)
                    self.assertEqual((repair, check_mode), (seen["repair"], seen["check_only"]))
                    self.assertNotIn("fail", seen)

    def test_each_account_gets_its_own_password_file_and_its_own_openbao_path_and_the_marker_is_the_named_file(self) -> None:
        seen = self.run_main(repair=False, check_mode=False)
        self.assertEqual(
            (USER, POLICY, PROJECT_VALUE, "secret/data/services/aistor/aistor"),
            (seen["project"].user, seen["project"].policy, seen["project"].password, seen["project"].store.path),
        )
        self.assertEqual(
            (AUDIT_USER, AUDIT_POLICY, AUDIT_VALUE, "secret/data/services/aistor/audit"),
            (seen["audit"].user, seen["audit"].policy, seen["audit"].password, seen["audit"].store.path),
        )
        self.assertEqual(str(seen["folder"] / "marker"), str(seen["marker"]))
        self.assertEqual(BUCKET, seen["bucket"])

    def test_the_airbyte_account_is_made_only_when_its_parameters_are_given_and_has_its_own_file_policy_prefix_and_openbao_path(self) -> None:
        self.assertEqual([], self.run_main(repair=False, check_mode=False)["extra"])
        (account,) = self.run_main(repair=False, check_mode=False, airbyte=True)["extra"]
        self.assertEqual(
            (AIRBYTE_USER, AIRBYTE_POLICY, AIRBYTE_VALUE, "secret/data/services/airbyte/aistor", True),
            (account.user, account.policy, account.password, account.store.path, account.file_wins),
        )
        self.assertEqual(bootstrap.airbyte_policy_document(BUCKET, AIRBYTE_PREFIX), account.document)


class EffectiveGrantsTest(unittest.TestCase):
    """A write that the server reports as done is not taken for done: the root step reads the account back and calls it ready only when it holds exactly its
    policy, no group and is enabled, and the policy's document is the desired one."""

    # The Airbyte account is never repaired: AirbyteAccountTest holds it to its exact created state.
    ACCOUNTS = (("the project user", USER, False), ("the audit user", AUDIT_USER, False))

    def host(self, user: str, **change: Any) -> World:
        """A host after its first bootstrap whose ``user`` was changed by someone, so the next root run has something to stop on or to give back."""
        world = deployed(airbyte=True)
        world.server.users[user].update(change)
        return world

    def refuse(self, world: World, phrase: str, *, repair: bool = True) -> str:
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(repair=repair)
        message = str(caught.exception)
        self.assertIn(phrase, message)
        for value in (AIRBYTE_VALUE, PROJECT_VALUE, AUDIT_VALUE, ROOT_SECOND):
            self.assertNotIn(value, message)
        return message

    def test_an_ordinary_deploy_refuses_while_the_group_record_holds_a_group_of_an_account_although_the_user_answer_leaves_out_the_groups(self) -> None:
        """Class rule A11: the record of the groups that a root step saw is durable state, so a deploy without the approval reads it too."""
        for label, user, _ in self.ACCOUNTS:
            with self.subTest(label):
                world = self.host(user, groups=["admins"])
                self.refuse(world, f"{label} holds a policy that is not its own, or a group of AIStor names it")
                self.assertEqual({user: ["admins"]}, world.marker.recorded)
                world.server.omits_groups = True
                world.settle()
                message = self.refuse(world, "admins", repair=False)
                self.assertIn(label, message)
                self.assertIn(bootstrap.APPROVAL, message)
                self.assertEqual([], world.server.root_calls())
                self.assertEqual([], world.server.writes())
                self.refuse(world, f"{label} holds a policy that is not its own, or a group of AIStor names it")
                self.assertEqual([], world.server.writes(), "a repair whose answers leave the group out stops on the recorded group")
                world.server.users[user]["groups"] = []
                world.server.known_groups.add("admins")
                world.run(repair=True)
                world.settle()
                self.assertEqual([], world.run(), "control: once the group no longer names the account, the record is cleared and an ordinary deploy passes")

    def test_a_recorded_group_counts_as_left_only_on_a_complete_group_answer_and_a_group_that_is_gone_counts_as_left(self) -> None:
        for answer in (
            bootstrap.Result(0, json.dumps({"status": "success", "groupName": "another", "groupStatus": "enabled"})),
            bootstrap.Result(0, json.dumps({"status": "success", "groupName": "admins", "groupStatus": "enabled", "members": USER})),
            bootstrap.Result(0, json.dumps({"status": "success", "groupName": "admins", "groupStatus": "enabled", "members": [5]})),
            bootstrap.Result(0, json.dumps({"status": "success", "groupName": "admins"})),
            bootstrap.Result(0, "[]"),
            bootstrap.Result(1, NOT_AN_ANSWER),
            error_answer("AccessDenied"),
        ):
            with self.subTest(answer=answer.output):
                world = self.host(USER, status="disabled")
                world.marker.recorded, world.server.group_answer = {USER: ["admins"]}, answer
                with self.assertRaises(bootstrap.BootstrapError):
                    world.run(repair=True)
                self.assertEqual("disabled", world.server.users[USER]["status"])
                self.assertEqual([], world.server.writes())
        world = self.host(USER, status="disabled")
        world.marker.recorded, world.server.group_answer = {USER: ["admins"]}, bootstrap.Result(1, NO_SUCH_GROUP)
        world.run(repair=True)
        self.assertEqual("enabled", world.server.users[USER]["status"])

    def test_an_attach_or_an_enable_that_is_reported_and_not_made_fails_the_repair(self) -> None:
        for label, user, _ in self.ACCOUNTS:
            with self.subTest(label, what="attach"):
                world = self.host(user, policies=[])
                world.server.stuck = {"attach"}
                self.refuse(world, f"{label} does not hold its policy")
            with self.subTest(label, what="enable"):
                world = self.host(user, status="disabled")
                world.server.stuck = {"enable"}
                self.refuse(world, f"{label} is not enabled")

    def test_a_disabled_account_is_not_enabled_while_a_read_shows_a_document_that_is_not_its_own_for_each_account(self) -> None:
        own = {USER: POLICY, AUDIT_USER: AUDIT_POLICY}
        for label, user, _ in self.ACCOUNTS:
            cases: tuple[tuple[str, dict[str, Any], str], ...] = (("policy_create", {}, f"{label}: the policy that the step created does not read back"),)
            for stuck, change, phrase in cases:
                with self.subTest(label, stuck=stuck):
                    world = self.host(user, status="disabled", **change)
                    if stuck == "policy_create":
                        world.server.policies[own[user]]["Statement"].append({"Effect": "Allow", "Action": ["admin:*"]})
                    world.server.stuck = {stuck}
                    world.server.order.clear()
                    self.refuse(world, phrase)
                    self.assertEqual("disabled", world.server.users[user]["status"], "an acknowledged write is not a grant that was taken away")
                    self.assertNotIn("admin user enable", world.server.order)

    def test_a_disabled_account_whose_grants_read_back_as_its_own_is_enabled_last(self) -> None:
        for label, user, _ in self.ACCOUNTS:
            with self.subTest(label):
                world = self.host(user, status="disabled")
                world.server.order.clear()
                world.run(repair=True)
                self.assertEqual("enabled", world.server.users[user]["status"])
                self.assertEqual("admin user enable", world.server.order[-1])

    def test_the_marker_and_the_openbao_writes_wait_for_the_read_back(self) -> None:
        world = World(airbyte=True)
        world.server.stuck = {"attach"}
        with self.assertRaises(bootstrap.BootstrapError):
            world.run()
        self.assertEqual(0, world.marker.writes)
        self.assertFalse(world.marker.exists)
        self.assertEqual([], world.airbyte_bao.written, "OpenBao is not given a sign-in of an account that is not ready")

    def test_a_clean_repair_reads_each_account_back_and_passes_and_a_check_run_makes_no_read_back_of_its_own_writes(self) -> None:
        world = self.host(USER, policies=[])
        actions = world.run(repair=True)
        self.assertEqual(["attach the policy to the user"], actions)
        self.assertEqual([POLICY], world.server.users[USER]["policies"])
        checking = self.host(USER, policies=[])
        checking.run(repair=True, check_only=True)
        self.assertEqual([], checking.server.users[USER]["policies"], "a check run changes nothing")

    def test_a_policy_that_was_created_and_does_not_read_back_as_the_desired_document_fails_the_step(self) -> None:
        world = World(airbyte=True)
        original = world.server.__call__

        def drop_policy_document(call: Any) -> Any:
            result = original(call)
            if call.kind == "policy_create":
                world.server.policies[call.arguments[0]] = {"Version": "2012-10-17", "Statement": []}
            return result

        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(runner=drop_policy_document)
        self.assertIn("the policy that the step created does not read back", str(caught.exception))
        self.assertFalse(world.marker.exists)


AIRBYTE_NOTICE = "remove its user and then its policy by hand"


class AirbyteAccountTest(unittest.TestCase):
    """Airbyte's connectors take one static key. Its account is made in the one root step, limited to the landing prefix, kept in OpenBao, and checked live."""

    FIRST = [
        *FIRST_ACTIONS[:6],
        "create the airbyte policy",
        "create the airbyte user",
        "attach the airbyte policy to the airbyte user",
        PUBLISH,
        PUBLISH_AUDIT,
        AIRBYTE_PUBLISH,
        RECORD,
    ]

    def test_the_policy_allows_the_bucket_location_the_listing_of_the_prefix_folder_and_the_objects_below_it_and_nothing_else(self) -> None:
        document = bootstrap.airbyte_policy_document(BUCKET, AIRBYTE_PREFIX)
        bucket, listing, objects = document["Statement"]
        self.assertEqual("2012-10-17", document["Version"])
        self.assertEqual((["s3:GetBucketLocation"], [f"arn:aws:s3:::{BUCKET}"]), (bucket["Action"], bucket["Resource"]))
        self.assertNotIn("Condition", bucket)
        self.assertEqual((["s3:ListBucket"], [f"arn:aws:s3:::{BUCKET}"]), (listing["Action"], listing["Resource"]))
        self.assertNotIn(
            "s3:ListBucketMultipartUploads",
            json.dumps(document),
            "destination-s3 1.9.11 never lists the bucket's multipart uploads, and s3:prefix is no condition key of that action",
        )
        self.assertEqual(
            {"StringLike": {"s3:prefix": [f"{AIRBYTE_PREFIX}/*"]}},
            listing["Condition"],
            "the folder only: another folder of the same first letters is no match",
        )
        self.assertEqual([f"arn:aws:s3:::{BUCKET}/{AIRBYTE_PREFIX}/*"], objects["Resource"])
        self.assertEqual(
            {"s3:PutObject", "s3:GetObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"},
            set(objects["Action"]),
        )
        for statement in document["Statement"]:
            self.assertEqual("Allow", statement["Effect"])
            for action in statement["Action"]:
                self.assertNotIn("*", action)
                self.assertTrue(action.startswith("s3:"), "no admin action")
        for forbidden in ("s3:DeleteObjectVersion", "s3:PutBucketPolicy", "s3:DeleteBucket", "s3:PutBucketVersioning", "s3:GetObjectVersion"):
            self.assertNotIn(forbidden, json.dumps(document))
        self.assertEqual(f"arn:aws:s3:::{BUCKET}/{AIRBYTE_PREFIX}/*", objects["Resource"][0], "no object outside the prefix")

    def test_every_listing_grant_of_the_bucket_resource_holds_the_prefix_condition_and_the_condition_matches_the_folder_and_no_sibling(self) -> None:
        import fnmatch

        document = bootstrap.airbyte_policy_document(BUCKET, AIRBYTE_PREFIX)
        for statement in document["Statement"]:
            actions = set(statement["Action"])
            if actions & {"s3:ListBucket", "s3:ListBucketMultipartUploads"}:
                self.assertEqual(actions & {"s3:GetBucketLocation"}, set(), "the location grant has no listing action")
                patterns = statement["Condition"]["StringLike"]["s3:prefix"]
                for prefix, expected in (
                    (f"{AIRBYTE_PREFIX}/", True),
                    (f"{AIRBYTE_PREFIX}/a/b", True),
                    (AIRBYTE_PREFIX, False),
                    (f"{AIRBYTE_PREFIX}-archive/", False),
                    ("", False),
                    ("other/", False),
                ):
                    with self.subTest(prefix=prefix):
                        self.assertIs(expected, any(fnmatch.fnmatchcase(prefix, pattern) for pattern in patterns))

    def test_a_bucket_or_a_prefix_of_another_form_is_refused(self) -> None:
        for prefix in ("", "Landing", "a/b", "../x", "*", "landing/", " landing", "1landing", "x" * 64):
            with self.subTest(prefix=prefix), self.assertRaises(bootstrap.BootstrapError):
                bootstrap.airbyte_policy_document(BUCKET, prefix)
        for bucket in ("", "Upper", "a", "has space", "a/b"):
            with self.subTest(bucket=bucket), self.assertRaises(bootstrap.BootstrapError):
                bootstrap.airbyte_policy_document(bucket, AIRBYTE_PREFIX)

    def test_a_fresh_server_gets_the_airbyte_account_in_the_first_bootstrap_and_openbao_keeps_the_password_files_value(self) -> None:
        world = World(airbyte=True)
        world.marker.before_write.append(lambda: self.assertTrue(world.airbyte_bao.written, "the marker follows the write of the Airbyte sign-in"))
        self.assertEqual(self.FIRST, world.run())
        self.assertEqual(
            bootstrap.normalised(bootstrap.airbyte_policy_document(BUCKET, AIRBYTE_PREFIX)), bootstrap.normalised(world.server.policies[AIRBYTE_POLICY])
        )
        self.assertEqual({"status": "enabled", "policies": [AIRBYTE_POLICY], "groups": [], "password": AIRBYTE_VALUE}, world.server.users[AIRBYTE_USER])
        self.assertEqual([{"user": AIRBYTE_USER, "password": AIRBYTE_VALUE}], world.airbyte_bao.written)
        self.assertEqual(1, world.marker.writes)

    def test_the_airbyte_account_signs_in_with_the_password_file_before_openbao_keeps_it_and_the_other_accounts_are_made_as_before(self) -> None:
        world = World(airbyte=True)
        world.marker.before_write.append(lambda: self.assertTrue(world.airbyte_bao.written))
        world.run()
        probes = [call for call in world.server.calls if call.kind == "location"]
        self.assertEqual([(AIRBYTE_USER, BUCKET)], [call.arguments for call in probes])
        self.assertEqual(
            [AIRBYTE_VALUE + "\n"],
            [call.stdin for call in probes],
            "the file's password is the one that the connection step uses, so it is the one that is tried",
        )
        for call in world.server.calls:
            if call.kind in ("sign_in", "audit", "audit_user"):
                self.assertNotIn(AIRBYTE_USER, call.arguments)
        alone = World()
        alone.run()
        self.assertEqual(FIRST_ACTIONS, World().run(), "a run with no Airbyte account is the run of before")
        for name in (USER, AUDIT_USER):
            self.assertEqual(alone.server.users[name], world.server.users[name])

    def test_a_missing_bucket_is_a_sign_in_but_a_refused_key_and_every_other_answer_are_not(self) -> None:
        for label, exists, answer, expected in (
            ("the bucket is not made yet", False, None, True),
            ("the bucket exists", True, None, True),
            ("an unknown key", True, xml_error("InvalidAccessKeyId", 403), False),
            ("a wrong secret", True, xml_error("SignatureDoesNotMatch", 403), False),
        ):
            with self.subTest(label):
                server = Server(bucket_exists=exists)
                server.users[AIRBYTE_USER] = {"status": "enabled", "policies": [AIRBYTE_POLICY], "groups": [], "password": AIRBYTE_VALUE}
                server.policies[AIRBYTE_POLICY] = bootstrap.airbyte_policy_document(BUCKET, AIRBYTE_PREFIX)
                runner = server if answer is None else (lambda call, forced=answer: forced)
                self.assertIs(expected, bootstrap.location_signed_in(runner, AIRBYTE_USER, BUCKET, AIRBYTE_VALUE if answer is None else "x"))
        server = Server()
        server.users[AIRBYTE_USER] = {"status": "enabled", "policies": [], "groups": [], "password": AIRBYTE_VALUE}
        for label, forced in (
            ("a user without its policy", None),
            ("a server that answers something else", xml_error("InternalError", 500)),
            ("a failed curl", bootstrap.Result(7, "")),
        ):
            with self.subTest(label), self.assertRaises(bootstrap.BootstrapError) as caught:
                bootstrap.location_signed_in(server if forced is None else (lambda call, answer=forced: answer), AIRBYTE_USER, BUCKET, AIRBYTE_VALUE)
            self.assertNotIn(AIRBYTE_VALUE, str(caught.exception))

    def test_every_condition_holds_only_actions_whose_documented_condition_keys_include_it(self) -> None:
        # MinIO's condition map (policy/action.go of github.com/minio/pkg): s3:prefix is a key of ListBucket and ListBucketVersions only.
        prefix_actions = {"s3:ListBucket", "s3:ListBucketVersions"}
        for statement in bootstrap.airbyte_policy_document(BUCKET, AIRBYTE_PREFIX)["Statement"]:
            if "Condition" in statement:
                self.assertLessEqual(set(statement["Action"]), prefix_actions)

    def test_only_a_complete_documented_answer_counts_as_a_sign_in_and_every_other_answer_stops_the_run(self) -> None:
        declared = '<?xml version="1.0" encoding="UTF-8"?>\n<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>'
        for label, output, expected in (
            ("the server's location answer", declared + "\n200", True),
            ("an empty location", "<LocationConstraint></LocationConstraint>\n200", True),
            ("a location of no region", '<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>\n200', True),
            ("a bucket that is not made yet", f"<Error><Code>NoSuchBucket</Code><Message>m</Message><BucketName>{BUCKET}</BucketName></Error>\n404", True),
            (
                "the server's whole answer for a bucket that is not made yet",
                '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message>'
                f"<Key></Key><BucketName>{BUCKET}</BucketName><Resource>/b</Resource><Region>us-east-1</Region><RequestId>1</RequestId><HostId>h</HostId></Error>\n404",
                True,
            ),
            ("an unknown key", "<Error><Code>InvalidAccessKeyId</Code><Message>m</Message></Error>\n403", False),
        ):
            with self.subTest(label):
                reply = whole_error(output)
                self.assertIs(expected, bootstrap.location_signed_in(lambda call, out=reply: printed_as(out), AIRBYTE_USER, BUCKET, "x"))
        for label, output in (
            ("an empty 200", "\n200"),
            ("a 200 and nothing else", "200"),
            ("an auth error at 200", "<Error><Code>InvalidAccessKeyId</Code><Message>m</Message></Error>\n200"),
            ("a signature error at 200", "<Error><Code>SignatureDoesNotMatch</Code></Error>\n200"),
            ("a missing bucket with no bucket name", "<Error><Code>NoSuchBucket</Code><Message>m</Message></Error>\n404"),
            ("a missing bucket of another bucket", "<Error><Code>NoSuchBucket</Code><BucketName>synthetic-other</BucketName></Error>\n404"),
            (
                "a missing bucket named twice",
                f"<Error><Code>NoSuchBucket</Code><BucketName>{BUCKET}</BucketName><BucketName>{BUCKET}</BucketName></Error>\n404",
            ),
            ("a missing bucket at 503", "<Error><Code>NoSuchBucket</Code><Message>m</Message></Error>\n503"),
            ("a missing bucket at 200", "<Error><Code>NoSuchBucket</Code></Error>\n200"),
            ("a refusal at 500", "<Error><Code>InvalidAccessKeyId</Code></Error>\n500"),
            ("a cut location", "<LocationConstraint>\n200"),
            ("a cut error", "<Error><Code>NoSuchBucket</Code>\n404"),
            ("an error of two codes", "<Error><Code>NoSuchBucket</Code><Code>AccessDenied</Code></Error>\n404"),
            ("a missing bucket with an element that is not closed", "<Error><Code>NoSuchBucket</Code><Message>m</Error>\n404"),
            ("a missing bucket with an element closed by another name", "<Error><Code>NoSuchBucket</Code><Message>m</Key></Error>\n404"),
            ("a missing bucket with an element in an element", "<Error><Code>NoSuchBucket</Code><Message><Key>k</Key></Message></Error>\n404"),
            ("a document type", '<!DOCTYPE Error [<!ENTITY m "m">]><Error><Code>NoSuchBucket</Code><Message>&m;</Message></Error>\n404'),
            ("a missing bucket whose message holds a NUL", "<Error><Code>NoSuchBucket</Code><Message>m\x00</Message></Error>\n404"),
            ("a missing bucket whose message holds a control character", "<Error><Code>NoSuchBucket</Code><Message>m\x0b</Message></Error>\n404"),
            ("a missing bucket whose message holds a noncharacter", "<Error><Code>NoSuchBucket</Code><Message>m\ufffe</Message></Error>\n404"),
            ("a missing bucket with a NUL after the document", "<Error><Code>NoSuchBucket</Code><Message>m</Message></Error>\x00\n404"),
            ("a page that is not S3", "<html>ok</html>\n200"),
            ("no status", "<LocationConstraint></LocationConstraint>"),
            ("a status of another form", "<LocationConstraint></LocationConstraint>\n2OO"),
        ):
            with self.subTest(label), self.assertRaises(bootstrap.BootstrapError) as caught:
                reply = whole_error(output)
                bootstrap.location_signed_in(lambda call, out=reply: printed_as(out), AIRBYTE_USER, BUCKET, AIRBYTE_VALUE)
            self.assertNotIn(AIRBYTE_VALUE, str(caught.exception))

    def test_the_location_call_holds_the_user_and_the_bucket_as_arguments_and_the_password_on_standard_input_only(self) -> None:
        script = bootstrap.SCRIPTS["location"]
        self.assertIn("--aws-sigv4", script)
        self.assertIn("IFS= read -r secret_value", script)
        self.assertIn('printf \'user = "%s:%s"\\n\' "$1" "$secret_value" | curl', script, "the pair is the text of a config on curl's standard input")
        self.assertNotRegex(script, r"--user|-u |--data|\$secret_value[^\"]", "the password is in no argument of curl")
        line = bootstrap.command_line(COMPOSE, "aistor", bootstrap.Call("location", (AIRBYTE_USER, BUCKET), AIRBYTE_VALUE + "\n"))
        self.assertNotIn(AIRBYTE_VALUE, " ".join(line))
        self.assertEqual([AIRBYTE_USER, BUCKET], line[-2:])

    def test_the_run_after_the_first_bootstrap_reads_only_and_finds_nothing_to_change(self) -> None:
        world = deployed(airbyte=True)
        self.assertEqual([], world.run())
        self.assertEqual([], world.server.root_calls())
        self.assertEqual([], world.server.writes())
        self.assertEqual(([], [], []), (world.bao.written, world.audit_bao.written, world.airbyte_bao.written))

    def differs(self, mutate: Callable[[World], object], *phrases: str, password: str = AIRBYTE_VALUE) -> str:
        world = deployed(airbyte=True)
        mutate(world)
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(airbyte_password=password)
        message = str(caught.exception)
        for phrase in phrases:
            self.assertIn(phrase, message)
        self.assertIn(APPROVAL, message)
        self.assertEqual([], world.server.root_calls(), "no call as root")
        self.assertEqual([], world.server.writes())
        self.assertEqual([], world.airbyte_bao.written)
        for value in (AIRBYTE_VALUE, PROJECT_VALUE, AUDIT_VALUE, ROOT_SECOND, OTHER_VALUE):
            self.assertNotIn(value, message)
        return message

    def test_the_live_check_names_a_widened_policy_an_extra_policy_a_group_a_disabled_user_and_a_missing_user_or_policy(self) -> None:
        widened = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": ["s3:*"], "Resource": [f"arn:aws:s3:::{BUCKET}/*"]}]}
        self.differs(lambda world: world.server.policies.__setitem__(AIRBYTE_POLICY, widened), "the airbyte policy's document differs from the desired one")
        self.differs(lambda world: world.server.users[AIRBYTE_USER]["policies"].append("consoleAdmin"), "the airbyte user holds the policy consoleAdmin")
        self.differs(lambda world: world.server.users[AIRBYTE_USER]["groups"].append("admins"), "the airbyte user is a member of the group admins")
        self.differs(lambda world: world.server.users[AIRBYTE_USER].update(status="disabled"), "the airbyte user is not enabled")
        self.differs(lambda world: world.server.users.pop(AIRBYTE_USER), "the airbyte user does not exist")
        self.differs(lambda world: world.server.policies.pop(AIRBYTE_POLICY), "the airbyte policy does not exist")

    def test_the_live_check_names_a_password_file_that_is_not_the_sign_in_that_openbao_keeps_and_an_openbao_that_keeps_none(self) -> None:
        self.differs(lambda world: None, "the password file of the airbyte user differs from the sign-in that OpenBao keeps", password=OTHER_VALUE)
        self.differs(lambda world: setattr(world.airbyte_bao, "stored", None), "OpenBao keeps no sign-in for the airbyte user")
        self.differs(
            lambda world: setattr(world.airbyte_bao, "stored", {"user": "someone_else", "password": AIRBYTE_VALUE}),
            "OpenBao keeps no sign-in for the airbyte user",
        )

    def test_a_live_password_that_is_not_the_files_is_found_although_the_file_and_the_openbao_copy_agree_and_nothing_is_changed(self) -> None:
        self.differs(
            lambda world: world.server.users[AIRBYTE_USER].update(password=OTHER_VALUE), "the sign-in of the airbyte user with the password file is refused"
        )

    def test_the_live_check_signs_in_with_the_password_file_after_it_found_no_other_difference_and_not_for_an_account_that_is_missing(self) -> None:
        world = deployed(airbyte=True)
        world.run()
        self.assertEqual([AIRBYTE_VALUE + "\n"], [call.stdin for call in world.server.calls if call.kind == "location"])
        world.settle()
        world.server.users.pop(AIRBYTE_USER)
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run()
        self.assertNotIn(
            "the sign-in of the airbyte user with the password file is refused", str(caught.exception), "an account that is not there is named once, as missing"
        )
        self.assertEqual([], [call for call in world.server.calls if call.kind == "location"])

    def test_a_host_that_was_bootstrapped_before_the_account_existed_is_refused_until_the_owner_approves_the_repair_and_only_the_new_account_changes(
        self,
    ) -> None:
        world = deployed()
        world.airbyte = True
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run()
        self.assertIn("the airbyte user does not exist", str(caught.exception))
        self.assertIn(APPROVAL, str(caught.exception))
        self.assertEqual([], world.server.writes())
        world.settle()
        actions = world.run(repair=True)
        self.assertEqual(["create the airbyte policy", "create the airbyte user", "attach the airbyte policy to the airbyte user", AIRBYTE_PUBLISH], actions)
        self.assertEqual([{"user": AIRBYTE_USER, "password": AIRBYTE_VALUE}], world.airbyte_bao.written)
        self.assertEqual(([], []), (world.bao.written, world.audit_bao.written))
        world.settle()
        self.assertEqual([], world.run())

    def test_a_password_file_that_was_made_again_is_refused_without_the_approval_and_changes_nothing(self) -> None:
        world = deployed(airbyte=True)
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(repair=False, airbyte_password=OTHER_VALUE)
        self.assertIn("the password file of the airbyte user differs from the sign-in that OpenBao keeps", str(caught.exception))
        self.assertEqual(AIRBYTE_VALUE, world.server.users[AIRBYTE_USER]["password"])

    def test_a_password_file_that_was_made_again_is_refused_by_a_root_step_too_and_the_password_is_never_set(self) -> None:
        world = deployed(airbyte=True)
        self.stopped(world, repair=True, airbyte_password=OTHER_VALUE)
        self.assertEqual(AIRBYTE_VALUE, world.server.users[AIRBYTE_USER]["password"])
        self.assertEqual({"user": AIRBYTE_USER, "password": AIRBYTE_VALUE}, world.airbyte_bao.stored)

    def test_a_root_step_with_a_file_that_already_signs_in_and_an_openbao_copy_that_agrees_writes_nothing(self) -> None:
        world = deployed(airbyte=True)
        self.assertEqual([], world.run(repair=True))
        self.assertEqual([], world.airbyte_bao.written)
        self.assertEqual([], world.server.writes())

    def test_a_first_bootstrap_that_stopped_before_openbao_kept_the_sign_in_finishes_with_the_password_that_the_file_signs_in_with(self) -> None:
        world = World(airbyte=True)
        world.airbyte_bao.lose_writes = True
        with self.assertRaises(bootstrap.BootstrapError):
            world.run()
        self.assertFalse(world.marker.exists)
        world.airbyte_bao.lose_writes = False
        world.run()
        self.assertEqual({"user": AIRBYTE_USER, "password": AIRBYTE_VALUE}, world.airbyte_bao.stored)
        self.assertTrue(world.marker.exists)

    def test_a_user_that_exists_with_a_password_that_the_file_does_not_sign_in_with_is_refused_in_a_first_bootstrap_and_in_a_repair(self) -> None:
        for repair in (False, True):
            with self.subTest(repair=repair):
                world = World(airbyte=True)
                world.server.policies[AIRBYTE_POLICY] = bootstrap.airbyte_policy_document(BUCKET, AIRBYTE_PREFIX)
                world.server.users[AIRBYTE_USER] = {"status": "enabled", "policies": [AIRBYTE_POLICY], "groups": [], "password": OTHER_VALUE}
                self.stopped(world, repair=repair)
                self.assertFalse(world.marker.exists)
                self.assertEqual(OTHER_VALUE, world.server.users[AIRBYTE_USER]["password"])

    def airbyte_writes(self, world: World) -> list[Any]:
        """Every write that names the Airbyte account's user or policy."""
        return [call for call in world.server.calls if world.server.is_write(call) and {AIRBYTE_USER, AIRBYTE_POLICY} & set(call.arguments)]

    def stopped(self, world: World, **run: Any) -> str:
        """The root step stops with the fixed notice and sends no write to the Airbyte account, whatever it found."""
        before = len(world.server.calls)
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(**run)
        message = str(caught.exception)
        self.assertIn(AIRBYTE_NOTICE, message)
        for value in (AIRBYTE_VALUE, OTHER_VALUE, PROJECT_VALUE, AUDIT_VALUE, ROOT_SECOND, AIRBYTE_USER, AIRBYTE_POLICY, "consoleAdmin", "admins", BUCKET):
            self.assertNotIn(value, message, "the notice names kinds of difference and no name, value or path")
        self.assertEqual([], [call for call in world.server.calls[before:] if call in self.airbyte_writes(world)])
        self.assertFalse(any(call.kind == "user_add" and call.arguments == (AIRBYTE_USER,) for call in world.server.calls[before:]), "no password is set")
        return message

    SINGLE_DIFFERENCES: dict[str, Callable[[World], object]] = {
        "a widened policy": lambda world: world.server.policies[AIRBYTE_POLICY]["Statement"].append({"Effect": "Allow", "Action": ["s3:*"]}),
        "another policy held": lambda world: world.server.users[AIRBYTE_USER]["policies"].append("consoleAdmin"),
        "its policy not held": lambda world: world.server.users[AIRBYTE_USER].update(policies=[]),
        "a group": lambda world: world.server.users[AIRBYTE_USER]["groups"].append("admins"),
        "a disabled user": lambda world: world.server.users[AIRBYTE_USER].update(status="disabled"),
        "the policy missing": lambda world: world.server.policies.pop(AIRBYTE_POLICY),
        "the user missing and its policy there": lambda world: world.server.users.pop(AIRBYTE_USER),
    }

    def test_an_existing_account_passes_a_root_step_only_in_its_exact_created_state_and_each_single_difference_stops_with_no_write_to_it(self) -> None:
        for repair in (False, True):
            with self.subTest("control: the exact created state", repair=repair):
                world = deployed(airbyte=True)
                if not repair:
                    world.marker.exists = False
                self.assertEqual([] if repair else [bootstrap.RECORD], world.run(repair=repair))
                self.assertEqual([], self.airbyte_writes(world))
            for label, change in self.SINGLE_DIFFERENCES.items():
                with self.subTest(label, repair=repair):
                    world = deployed(airbyte=True)
                    # Without the approval, a root step runs only on a first bootstrap: a host whose marker is gone.
                    world.marker.exists = repair
                    change(world)
                    snapshot = json.dumps([world.server.users.get(AIRBYTE_USER), world.server.policies.get(AIRBYTE_POLICY)], sort_keys=True)
                    self.stopped(world, repair=repair)
                    after = json.dumps([world.server.users.get(AIRBYTE_USER), world.server.policies.get(AIRBYTE_POLICY)], sort_keys=True)
                    self.assertEqual(snapshot, after, "the account is as it was")
                    self.assertFalse(world.marker.writes, "the first bootstrap is not ended")

    def test_a_created_account_that_does_not_read_back_in_its_exact_state_stops_the_step(self) -> None:
        for stuck in ("attach", "policy_create"):
            with self.subTest(stuck=stuck):
                world = World(airbyte=True)
                original = world.server.__call__

                def only_airbyte(call: Any, stuck: str = stuck, original: Any = original, world: World = world) -> Any:
                    world.server.stuck = {stuck} if {AIRBYTE_USER, AIRBYTE_POLICY} & set(call.arguments) else set()
                    return original(call)

                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run(runner=only_airbyte)
                self.assertIn(AIRBYTE_NOTICE, str(caught.exception))
                self.assertFalse(world.marker.exists)
                self.assertEqual([], world.airbyte_bao.written)

    def test_a_check_run_reports_the_actions_and_makes_no_call_that_writes(self) -> None:
        world = World(airbyte=True)
        self.assertEqual(self.FIRST, world.run(check_only=True))
        self.assertEqual([], world.server.writes())
        self.assertEqual(([], [], []), (world.bao.written, world.audit_bao.written, world.airbyte_bao.written))

    def test_the_accounts_must_have_names_of_their_own_and_none_is_the_root_user_or_a_built_in_policy(self) -> None:
        for user, policy in (
            (USER, AIRBYTE_POLICY),
            (AUDIT_USER, AIRBYTE_POLICY),
            (AIRBYTE_USER, POLICY),
            (AIRBYTE_USER, AUDIT_POLICY),
            ("root", AIRBYTE_POLICY),
            (AIRBYTE_USER, "readwrite"),
        ):
            with self.subTest(user=user, policy=policy):
                world = World()
                extra = [bootstrap.airbyte_account(user, policy, BUCKET, AIRBYTE_PREFIX, AIRBYTE_VALUE, world.airbyte_bao)]
                project = bootstrap.project_account(USER, POLICY, BUCKET, PROJECT_VALUE, world.bao)
                audit = bootstrap.audit_account(AUDIT_USER, AUDIT_POLICY, AUDIT_VALUE, world.audit_bao)
                with self.assertRaises(bootstrap.BootstrapError):
                    bootstrap.reconcile(world.server, world.marker, project, audit, BUCKET, check_only=False, extra=extra)
                self.assertEqual([], world.server.calls, "refused before any call")


def two_codes(absent: str) -> Any:
    """A failed answer whose error holds two codes, the server's statement of absence last: a JSON reader that keeps the last key would read it as absence."""
    return bootstrap.Result(1, '{"status":"error","error":{"cause":{"error":{"Code":"AccessDenied","Code":"' + absent + '"}}}}')


class StrictAnswerTest(unittest.TestCase):
    """Lead rule C7: a decision is taken only from whole answers that agree. An answer with a key twice, a field of another type or another object's name is
    not whole, and a created object is read back before the next write."""

    def answering(self, world: World, change: Callable[[Any, Any], Any]) -> Callable[[Any], Any]:
        def runner(call: Any) -> Any:
            return change(call, world.server(call))

        return runner

    def test_an_answer_with_two_error_codes_and_absence_last_is_refused_before_any_write_for_each_account(self) -> None:
        absent = {AIRBYTE_USER: "XMinioAdminNoSuchUser", AIRBYTE_POLICY: "XMinioAdminNoSuchPolicy", USER: "XMinioAdminNoSuchUser"}
        absent |= {POLICY: "XMinioAdminNoSuchPolicy"}
        for label, airbyte, names in (
            ("the Airbyte user and policy", True, (AIRBYTE_USER, AIRBYTE_POLICY)),
            ("the project user", False, (USER,)),
            ("the project policy", False, (POLICY,)),
        ):
            with self.subTest(label):
                world = deployed(airbyte=airbyte)

                def change(call: Any, answer: Any, names: tuple[str, ...] = names) -> Any:
                    if call.kind == "read" and call.arguments[2:3] == ("info",) and call.arguments[-1] in names:
                        return two_codes(absent[call.arguments[-1]])
                    return answer

                with self.assertRaises(bootstrap.BootstrapError):
                    world.run(repair=True, airbyte_password=OTHER_VALUE, runner=self.answering(world, change))
                self.assertEqual([], [kind for kind in world.server.writes() if kind in ("policy_create", "user_add")], "no policy or password write")
                user, value = (AIRBYTE_USER, AIRBYTE_VALUE) if airbyte else (USER, PROJECT_VALUE)
                self.assertEqual(value, world.server.users[user]["password"], "the password is not set")

    def test_a_policy_create_that_does_not_read_back_stops_before_the_user_is_created(self) -> None:
        world = World(airbyte=True)

        def change(call: Any, answer: Any) -> Any:
            if call.kind == "policy_create" and call.arguments == (AIRBYTE_POLICY,):
                world.server.policies.pop(AIRBYTE_POLICY)
                return bootstrap.Result(0, '{"status":')
            return answer

        with self.assertRaises(bootstrap.BootstrapError):
            world.run(runner=self.answering(world, change))
        airbyte = [call.kind for call in world.server.calls if world.server.is_write(call) and {AIRBYTE_USER, AIRBYTE_POLICY} & set(call.arguments)]
        self.assertEqual(["policy_create"], airbyte, "the user is not created and nothing is attached")
        self.assertNotIn(AIRBYTE_USER, world.server.users)

    def test_a_user_create_that_does_not_read_back_stops_before_the_policy_is_attached(self) -> None:
        world = World(airbyte=True)

        def runner(call: Any) -> Any:
            attach = call.kind == "read" and call.arguments[:3] == ("admin", "policy", "attach") and call.arguments[-1] == AIRBYTE_USER
            if attach and AIRBYTE_USER not in world.server.users:
                world.server.calls.append(call)
                return bootstrap.Result(0, "")
            answer = world.server(call)
            if call.kind == "user_add" and call.arguments == (AIRBYTE_USER,):
                world.server.users.pop(AIRBYTE_USER)
            return answer

        with self.assertRaises(bootstrap.AccountNotice) as caught:
            world.run(runner=runner)
        self.assertIn("the user that the step created does not read back", str(caught.exception))
        airbyte = [call.kind for call in world.server.calls if world.server.is_write(call) and {AIRBYTE_USER, AIRBYTE_POLICY} & set(call.arguments)]
        self.assertEqual(["policy_create", "user_add"], airbyte)

    def test_a_group_that_one_root_read_names_stops_the_step_although_a_later_read_leaves_out_the_groups(self) -> None:
        world = deployed(airbyte=True)
        world.server.users[AIRBYTE_USER]["groups"] = ["admins"]
        reads: list[int] = []

        def change(call: Any, answer: Any) -> Any:
            if call.kind == "read" and call.arguments[:3] == ("admin", "user", "info") and call.arguments[-1] == AIRBYTE_USER:
                reads.append(1)
                if len(reads) > 1:
                    body = json.loads(answer.output)
                    body.pop("memberOf", None)
                    return bootstrap.Result(answer.status, json.dumps(body))
            return answer

        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(repair=True, runner=self.answering(world, change))
        self.assertIn("the user is in a group", str(caught.exception))
        self.assertEqual([], world.server.writes())

    def test_an_audit_answer_whose_groups_are_not_a_list_is_refused(self) -> None:
        values: tuple[object, ...] = (False, None, "admins", {})
        for value in values:
            with self.subTest(member_of=value):
                world = deployed(airbyte=True)
                world.server.users[AIRBYTE_USER]["groups"] = ["admins"]

                def change(call: Any, answer: Any, value: Any = value) -> Any:
                    if call.kind == "audit_user" and call.arguments[-1] == AIRBYTE_USER:
                        code, body = curl_reply(answer.raw)
                        parsed = json.loads(body)
                        parsed["memberOf"] = value
                        return printed(code, json.dumps(parsed))
                    return answer

                with self.assertRaises(bootstrap.BootstrapError):
                    world.run(runner=self.answering(world, change))
                self.assertEqual([], world.server.writes())

    def test_a_policy_answer_that_names_another_policy_is_refused_as_root_and_as_the_audit_identity(self) -> None:
        for kind, repair in (("read", True), ("audit", False)):
            for field_name in ("policy", "PolicyName"):
                with self.subTest(kind=kind, field=field_name):
                    world = deployed(airbyte=True)

                    def change(call: Any, answer: Any, kind: str = kind, field_name: str = field_name) -> Any:
                        if call.kind == kind and call.arguments[-1] == AIRBYTE_POLICY and "info" in call.arguments and answer.status == 0:
                            parsed = json.loads(answer.output)
                            if field_name == "policy":
                                parsed["policy"] = "synthetic-other-policy"
                            else:
                                parsed["policyInfo"]["PolicyName"] = "synthetic-other-policy"
                            return bootstrap.Result(0, json.dumps(parsed))
                        return answer

                    with self.assertRaises(bootstrap.BootstrapError):
                        world.run(repair=repair, runner=self.answering(world, change))
                    self.assertEqual([], world.server.writes())

    def test_a_user_answer_with_a_key_twice_is_refused(self) -> None:
        world = deployed(airbyte=True)

        def change(call: Any, answer: Any) -> Any:
            if call.kind == "read" and call.arguments[:3] == ("admin", "user", "info") and call.arguments[-1] == AIRBYTE_USER:
                return bootstrap.Result(0, answer.output[:-1] + ', "userStatus": "enabled"}')
            return answer

        with self.assertRaises(bootstrap.BootstrapError):
            world.run(repair=True, runner=self.answering(world, change))
        self.assertEqual([], world.server.writes())

    def test_the_airbyte_account_notice_is_its_own_error_so_the_task_can_show_it_and_hide_every_other_message(self) -> None:
        world = deployed(airbyte=True)
        world.server.users[AIRBYTE_USER]["status"] = "disabled"
        with self.assertRaises(bootstrap.AccountNotice) as caught:
            world.run(repair=True)
        self.assertIn(AIRBYTE_NOTICE, str(caught.exception))
        self.assertIsInstance(caught.exception, bootstrap.BootstrapError)


class GroupRecordTest(unittest.TestCase):
    """A group that one answer showed is kept in the marker's group record before the step stops, because a later answer can leave out memberOf: the
    Airbyte account in the root step, and any account in the read-only check of a deploy without the approval."""

    ACCOUNTS = (("the project user", USER), ("the audit identity", AUDIT_USER), ("the Airbyte account", AIRBYTE_USER))

    def test_the_airbyte_account_in_a_group_is_recorded_before_its_notice_and_a_retry_whose_answer_omits_the_groups_stops(self) -> None:
        world = deployed(airbyte=True)
        world.server.users[AIRBYTE_USER]["groups"] = ["admins"]
        with self.assertRaises(bootstrap.AccountNotice) as caught:
            world.run(repair=True)
        self.assertIn("the user is in a group", str(caught.exception))
        self.assertEqual({AIRBYTE_USER: ["admins"]}, world.marker.recorded, "the group is recorded before the notice")
        world.server.omits_groups = True
        world.settle()
        with self.assertRaises(bootstrap.AccountNotice) as caught:
            world.run(repair=True)
        self.assertIn("the user is in a group", str(caught.exception))
        self.assertEqual([], world.server.writes())
        with self.assertRaises(bootstrap.BootstrapError) as refused:
            world.settle().run()
        self.assertIn("admins", str(refused.exception), "a deploy without the approval refuses through the record")
        self.assertEqual([], world.server.root_calls())
        world.server.users[AIRBYTE_USER]["groups"] = []
        world.settle().run(repair=True)
        self.assertEqual({}, world.marker.recorded, "control: a read of the recorded group that no longer names the account clears its entry")
        self.assertEqual([], world.settle().run())

    def test_a_group_in_the_read_of_the_created_airbyte_user_is_recorded_before_the_step_stops(self) -> None:
        world = World(airbyte=True)

        def runner(call: Any) -> Any:
            answer = world.server(call)
            if call.kind == "user_add" and call.arguments[0] == AIRBYTE_USER:
                world.server.users[AIRBYTE_USER]["groups"] = ["admins"]
            return answer

        with self.assertRaises(bootstrap.AccountNotice):
            world.run(runner=runner)
        self.assertEqual({AIRBYTE_USER: ["admins"]}, world.marker.recorded)

    def test_a_group_that_the_read_after_the_attachment_shows_is_recorded_and_a_retry_whose_answers_omit_it_stops(self) -> None:
        world = World(airbyte=True)

        def runner(call: Any) -> Any:
            answer = world.server(call)
            if call.kind == "read" and call.arguments[:3] == ("admin", "policy", "attach") and call.arguments[-1] == AIRBYTE_USER:
                world.server.users[AIRBYTE_USER]["groups"] = ["admins"]
            return answer

        with self.assertRaises(bootstrap.AccountNotice):
            world.run(runner=runner)
        self.assertEqual({AIRBYTE_USER: ["admins"]}, world.marker.recorded)
        world.server.omits_groups = True
        with self.assertRaises(bootstrap.AccountNotice):
            world.settle().run()
        self.assertFalse(world.marker.exists, "the first bootstrap is not ended")
        self.assertIsNone(world.airbyte_bao.stored, "no sign-in of the account is kept")
        self.assertEqual({AIRBYTE_USER: ["admins"]}, world.marker.recorded)

    def test_a_group_first_seen_in_the_read_back_of_a_root_repair_is_recorded_and_a_later_deploy_whose_answers_omit_it_refuses(self) -> None:
        for label, user in (("the project user", USER), ("the audit identity", AUDIT_USER)):
            with self.subTest(label):
                world = deployed()
                world.server.users[user]["policies"] = []
                world.server.users[user]["groups"] = ["admins"]
                reads: list[int] = []

                def runner(call: Any, world: World = world, user: str = user, reads: list[int] = reads) -> Any:
                    answer = world.server(call)
                    if call.kind == "read" and call.arguments[:3] == ("admin", "user", "info") and call.arguments[-1] == user:
                        reads.append(1)
                        # The look at the account and the repair's own read leave out the group; the read back shows it.
                        if len(reads) <= 2:
                            body = json.loads(answer.output)
                            body.pop("memberOf", None)
                            return bootstrap.Result(answer.status, json.dumps(body))
                    return answer

                with self.assertRaises(bootstrap.BootstrapError):
                    world.run(repair=True, runner=runner)
                self.assertEqual({user: ["admins"]}, world.marker.recorded, "the read-back's group is recorded before the step stops")
                world.server.omits_groups = True
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.settle().run()
                self.assertIn("admins", str(caught.exception))
                self.assertEqual([], world.server.root_calls())

    def test_a_recorded_group_is_cleared_only_by_a_whole_read_of_the_group_that_does_not_name_the_user(self) -> None:
        world = deployed(airbyte=True)
        world.marker.recorded = {AIRBYTE_USER: ["admins"]}
        world.server.known_groups.add("admins")
        world.server.group_answer = bootstrap.Result(0, json.dumps({"status": "success", "groupName": "admins"}))
        with self.assertRaises(bootstrap.BootstrapError):
            world.run(repair=True)
        self.assertEqual({AIRBYTE_USER: ["admins"]}, world.marker.recorded, "a group answer that is not whole clears nothing")
        world.server.group_answer = None
        world.settle().run(repair=True)
        self.assertEqual({}, world.marker.recorded, "control: a whole read of the group without the user clears the entry")

    def test_an_answer_that_shows_a_new_group_and_leaves_out_a_recorded_one_keeps_both_in_the_record(self) -> None:
        world = deployed(airbyte=True)
        world.marker.recorded = {AIRBYTE_USER: ["admins"]}
        world.server.known_groups.add("admins")
        world.server.users[AIRBYTE_USER]["groups"] = ["readers"]
        with self.assertRaises(bootstrap.AccountNotice):
            world.run(repair=True)
        self.assertEqual({AIRBYTE_USER: ["admins", "readers"]}, world.marker.recorded, "an answer that leaves a recorded group out clears nothing")

    def test_a_group_read_that_names_the_user_after_an_earlier_one_did_not_stops_the_step_and_stays_in_the_record(self) -> None:
        """Any reply of a sequence that names the account in a group stops the step after it is recorded: the last reply never wins over an earlier one."""
        for label, user in self.ACCOUNTS:
            with self.subTest(label):
                world = deployed(airbyte=True)
                world.marker.recorded = {user: ["admins"]}
                world.server.known_groups.add("admins")
                reads: list[int] = []
                later: list[str] = []

                def runner(call: Any, world: World = world, user: str = user, reads: list[int] = reads, later: list[str] = later) -> Any:
                    if call.kind == "read" and call.arguments[:3] == ("admin", "group", "info") and call.arguments[-1] == "admins":
                        reads.append(1)
                        if len(reads) > 1:
                            body = {"status": "success", "groupName": "admins", "groupStatus": "enabled", "members": [user]}
                            return bootstrap.Result(0, json.dumps(body))
                    elif len(reads) > 1:
                        later.append(call.kind)
                    return world.server(call)

                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run(repair=True, runner=runner)
                self.assertIn("a group", caught.exception.notice or "")
                self.assertLessEqual(2, len(reads), "the step reads the group, and a later read names the user")
                self.assertEqual({user: ["admins"]}, world.marker.recorded, "only a whole read of the group without the user clears the entry")
                self.assertEqual([], later, "the step stops at the read that names the user")

    def test_a_group_that_only_the_audit_sign_in_shows_is_recorded_and_the_first_bootstrap_is_not_ended(self) -> None:
        world = deployed(airbyte=True)
        world.marker.exists = False
        world.server.users[AUDIT_USER]["groups"] = ["admins"]

        def runner(call: Any) -> Any:
            answer = world.server(call)
            if call.kind == "read" and call.arguments[:3] == ("admin", "user", "info") and call.arguments[-1] == AUDIT_USER:
                body = json.loads(answer.output)
                body.pop("memberOf", None)
                return bootstrap.Result(answer.status, json.dumps(body))
            return answer

        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(runner=runner)
        self.assertIn("admins", str(caught.exception))
        self.assertTrue(any(call.kind == "audit_user" for call in world.server.calls), "the audit identity's sign-in answered")
        self.assertEqual({AUDIT_USER: ["admins"]}, world.marker.recorded, "the sign-in's group is recorded before the step stops")
        self.assertFalse(world.marker.exists, "the first bootstrap is not ended")
        world.server.omits_groups = True
        with self.assertRaises(bootstrap.GroupRefusal):
            world.settle().run()
        self.assertEqual(["admins"], world.server.users[AUDIT_USER]["groups"], "a first bootstrap without the approval removes no group")
        with self.assertRaises(bootstrap.AccountNotice) as stopped:
            world.settle().run(repair=True)
        self.assertEqual(bootstrap.FOREIGN_NOTICE.format(label="the audit user"), stopped.exception.notice)
        self.assertEqual((["admins"], []), (world.server.users[AUDIT_USER]["groups"], world.server.writes()), "the approved repair removes no group")
        world.server.users[AUDIT_USER]["groups"] = []
        world.server.known_groups.add("admins")
        world.settle().run(repair=True)
        self.assertEqual({}, world.marker.recorded, "control: once the group no longer names the identity, the repair ends and clears the record")
        self.assertTrue(world.marker.exists)

    def test_a_check_run_of_the_root_step_records_no_group(self) -> None:
        world = deployed(airbyte=True)
        world.server.users[AIRBYTE_USER]["groups"] = ["admins"]
        with self.assertRaises(bootstrap.AccountNotice):
            world.run(repair=True, check_only=True)
        self.assertEqual({}, world.marker.recorded)

    def test_the_airbyte_account_removed_by_hand_is_created_again_once_its_recorded_group_no_longer_names_it(self) -> None:
        world = deployed(airbyte=True)
        world.server.users.pop(AIRBYTE_USER)
        world.server.policies.pop(AIRBYTE_POLICY)
        world.marker.recorded = {AIRBYTE_USER: ["admins"]}
        world.server.known_groups.add("admins")
        world.run(repair=True)
        self.assertIn(AIRBYTE_USER, world.server.users)
        self.assertEqual({}, world.marker.recorded)

    def test_a_recorded_group_that_still_names_the_airbyte_user_removed_by_hand_stops_the_create(self) -> None:
        world = deployed(airbyte=True)
        world.server.users.pop(AIRBYTE_USER)
        world.server.policies.pop(AIRBYTE_POLICY)
        world.marker.recorded = {AIRBYTE_USER: ["admins"]}
        body = {"status": "success", "groupName": "admins", "groupStatus": "enabled", "members": [AIRBYTE_USER]}
        world.server.group_answer = bootstrap.Result(0, json.dumps(body))
        with self.assertRaises(bootstrap.AccountNotice) as caught:
            world.run(repair=True)
        self.assertIn("a group names the user", str(caught.exception))
        self.assertNotIn(AIRBYTE_USER, world.server.users)
        self.assertEqual({AIRBYTE_USER: ["admins"]}, world.marker.recorded)

    def test_a_deploy_without_the_approval_that_sees_any_account_in_a_group_records_it_and_a_later_answer_that_omits_the_groups_still_refuses(self) -> None:
        for label, user in self.ACCOUNTS:
            with self.subTest(label):
                world = deployed(airbyte=True)
                world.server.users[user]["groups"] = ["admins"]
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run()
                self.assertIn("admins", str(caught.exception))
                self.assertEqual({user: ["admins"]}, world.marker.recorded, "the read-only check records the group it saw")
                world.server.omits_groups = True
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.settle().run()
                self.assertIn("admins", str(caught.exception))
                self.assertIn(bootstrap.APPROVAL, str(caught.exception))
                self.assertEqual([], world.server.root_calls())
                self.assertEqual([], world.server.writes())

    def test_a_check_run_without_the_approval_records_no_group(self) -> None:
        world = deployed(airbyte=True)
        world.server.users[USER]["groups"] = ["admins"]
        with self.assertRaises(bootstrap.BootstrapError):
            world.run(check_only=True)
        self.assertEqual({}, world.marker.recorded)

    def test_the_created_airbyte_user_must_read_back_enabled_with_no_policy_and_no_group_before_the_policy_is_attached(self) -> None:
        for name, field_name, value in (
            ("disabled", "userStatus", "disabled"),
            ("a policy", "policyName", "consoleAdmin"),
            ("a group", "memberOf", [{"name": "admins", "policies": ["readwrite"]}]),
        ):
            with self.subTest(name):
                world = World(airbyte=True)
                reads: list[int] = []

                def runner(call: Any, world: World = world, reads: list[int] = reads, field_name: str = field_name, value: Any = value) -> Any:
                    answer = world.server(call)
                    if call.kind == "read" and call.arguments[:3] == ("admin", "user", "info") and call.arguments[-1] == AIRBYTE_USER:
                        reads.append(1)
                        # The look at the account and its absence, the fresh reads before the policy's and the user's creates, then the read back.
                        if AIRBYTE_USER in world.server.users and len(reads) == 5:
                            body = json.loads(answer.output)
                            body[field_name] = value
                            return bootstrap.Result(answer.status, json.dumps(body))
                    return answer

                with self.assertRaises(bootstrap.AccountNotice) as caught:
                    world.run(runner=runner)
                self.assertIn("the user that the step created", str(caught.exception))
                airbyte = [call.kind for call in world.server.calls if world.server.is_write(call) and {AIRBYTE_USER, AIRBYTE_POLICY} & set(call.arguments)]
                self.assertEqual(["policy_create", "user_add"], airbyte, "nothing is attached")


class MarkerTest(unittest.TestCase):
    """The marker is a root-only plain file beside the AIStor state. It holds no secret, is written whole or not at all and is checked before it is trusted."""

    def folder(self) -> Path:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        return Path(directory.name)

    def test_an_absent_marker_is_absent_and_a_written_one_is_a_root_only_plain_file_without_a_secret(self) -> None:
        path = self.folder() / "aistor.bootstrap"
        marker = bootstrap.Marker(str(path))
        self.assertIs(False, marker.present())
        marker.write()
        self.assertIs(True, marker.present())
        status = path.lstat()
        self.assertEqual((stat.S_IFREG, 0o400, os.geteuid()), (stat.S_IFMT(status.st_mode), stat.S_IMODE(status.st_mode), status.st_uid))
        self.assertEqual("the first bootstrap of the AIStor project user and its audit identity finished on this host\n", path.read_text())

    def test_a_second_write_changes_nothing(self) -> None:
        path = self.folder() / "aistor.bootstrap"
        marker = bootstrap.Marker(str(path))
        marker.write()
        before = path.lstat()
        marker.write()
        after = path.lstat()
        self.assertEqual((before.st_ino, before.st_mtime_ns), (after.st_ino, after.st_mtime_ns))

    def test_a_marker_that_is_not_a_root_only_plain_file_is_refused_and_never_taken_for_absent(self) -> None:
        folder = self.folder()
        loose = folder / "loose"
        loose.write_text("x")
        loose.chmod(0o644)
        link = folder / "link"
        link.symlink_to(loose)
        directory = folder / "directory"
        directory.mkdir()
        for label, path in (("a mode of 0644", loose), ("a link", link), ("a folder", directory)):
            with self.subTest(label), self.assertRaises(bootstrap.BootstrapError):
                bootstrap.Marker(str(path)).present()

    def test_a_marker_of_another_owner_is_refused(self) -> None:
        path = self.folder() / "aistor.bootstrap"
        bootstrap.Marker(str(path)).write()
        original = os.geteuid
        os.geteuid = lambda: original() + 1
        try:
            with self.assertRaises(bootstrap.BootstrapError):
                bootstrap.Marker(str(path)).present()
        finally:
            os.geteuid = original

    def test_the_group_record_beside_the_marker_is_a_root_only_file_that_a_new_marker_object_reads_back(self) -> None:
        folder = self.folder()
        path = folder / "aistor.bootstrap"
        self.assertEqual([], bootstrap.Marker(str(path)).groups("synthetic-user"))
        bootstrap.Marker(str(path)).keep_groups("synthetic-user", ["admins", "readers"])
        bootstrap.Marker(str(path)).keep_groups("other-user", ["admins"])
        self.assertEqual(["admins", "readers"], bootstrap.Marker(str(path)).groups("synthetic-user"))
        record = folder / "aistor.bootstrap.groups"
        status = record.lstat()
        self.assertEqual((stat.S_IFREG, 0o400, os.geteuid()), (stat.S_IFMT(status.st_mode), stat.S_IMODE(status.st_mode), status.st_uid))
        self.assertIs(False, bootstrap.Marker(str(path)).present(), "the record is not the marker")
        bootstrap.Marker(str(path)).keep_groups("synthetic-user", [])
        self.assertEqual(([], ["admins"]), (bootstrap.Marker(str(path)).groups("synthetic-user"), bootstrap.Marker(str(path)).groups("other-user")))

    def test_a_group_record_that_is_not_a_root_only_file_of_group_names_is_refused_and_never_read_as_empty(self) -> None:
        for label, text, mode in (
            ("a mode of 0644", '{"synthetic-user": ["admins"]}', 0o644),
            ("not JSON", "admins", 0o400),
            ("not an object", '["admins"]', 0o400),
            ("a group name of another form", '{"synthetic-user": ["a b"]}', 0o400),
            ("groups that are not a list", '{"synthetic-user": "admins"}', 0o400),
        ):
            with self.subTest(label):
                folder = self.folder()
                record = folder / "aistor.bootstrap.groups"
                record.write_text(text)
                record.chmod(mode)
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    bootstrap.Marker(str(folder / "aistor.bootstrap")).groups("synthetic-user")
                self.assertIn("group record", str(caught.exception))

    def test_a_marker_that_cannot_be_looked_at_is_a_failure_and_not_absence(self) -> None:
        path = self.folder() / "missing_folder" / "aistor.bootstrap"
        self.assertIs(False, bootstrap.Marker(str(path)).present(), "a missing file is absent")
        with self.assertRaises(bootstrap.BootstrapError):
            bootstrap.Marker(str(path)).write()

    def test_the_sibling_that_an_interrupted_write_left_is_removed_at_the_next_write_and_a_failed_write_leaves_none(self) -> None:
        folder = self.folder()
        path = folder / "aistor.bootstrap"
        sibling = folder / ".aistor.bootstrap.0123abcd.new"
        sibling.write_text("left behind")
        sibling.chmod(0o400)
        bootstrap.Marker(str(path)).write()
        self.assertEqual(["aistor.bootstrap"], sorted(entry.name for entry in folder.iterdir()))
        path.unlink()
        original = os.link

        def failing(source: str, target: str) -> None:
            raise OSError(5, "input/output error")

        os.link = failing  # type: ignore[assignment]
        try:
            with self.assertRaises(bootstrap.BootstrapError):
                bootstrap.Marker(str(path)).write()
        finally:
            os.link = original
        self.assertEqual([], sorted(entry.name for entry in folder.iterdir()))


class UserInfoTest(unittest.TestCase):
    def info(self, **fields: Any) -> str:
        return json.dumps({"status": "success", "accessKey": USER, "updatedAt": READ_TIME, **fields})

    def test_the_status_the_policies_and_the_groups_are_read_from_the_json_answer(self) -> None:
        text = self.info(policyName=POLICY, userStatus="enabled", memberOf=[{"name": "g", "policies": ["readwrite"]}])
        self.assertEqual(("enabled", [POLICY], ["g"]), bootstrap.parse_user_info(text))
        self.assertEqual(("disabled", [], []), bootstrap.parse_user_info(self.info(userStatus="disabled")))
        self.assertEqual(("enabled", ["a", "b"], []), bootstrap.parse_user_info(self.info(userStatus="enabled", policyName="a,b")))

    def test_an_answer_that_is_not_user_information_is_refused(self) -> None:
        for text in ("something else\n", "", "[]", json.dumps({"status": "success"}), json.dumps({"status": "error", "userStatus": "enabled"})):
            with self.subTest(text=text), self.assertRaises(bootstrap.BootstrapError):
                bootstrap.parse_user_info(text)


class AuditSignInTest(unittest.TestCase):
    """The audit identity signs in only by the whole success answer of its own user information. A sign-in refusal is a failed sign-in; any other answer
    (NoSuchBucket, which only a bucket's listing gives for a sign-in, AccessDenied or another error) stops the step: nothing is kept in OpenBao and the first
    bootstrap is not ended. Failure mode: a 404 NoSuchBucket of the user-information call confirms a password."""

    def test_an_answer_of_the_user_information_call_other_than_its_success_never_confirms_a_password(self) -> None:
        for code, status in (("NoSuchBucket", 404), ("AccessDenied", 403), ("InternalError", 500), ("NoSuchKey", 404)):
            with self.subTest(code):
                world = deployed(airbyte=True)
                world.marker.exists = False
                world.audit_bao.stored = None
                world.server.users[AUDIT_USER]["password"] = OTHER_VALUE

                def reply(call: Any, world: World = world, code: str = code, status: int = status) -> Any:
                    return raw_error(code, status) if call.kind == "audit_user" else world.server(call)

                with self.assertRaises(bootstrap.BootstrapError):
                    world.run(audit_password=LOST_VALUE, runner=reply)
                self.assertEqual([], world.audit_bao.written)
                self.assertFalse(world.marker.exists)


class GroupNoticeTest(unittest.TestCase):
    """Every refusal that a group causes gives the task the account's fixed notice, which the task shows while every other message stays hidden: it names
    the account and the approval of a repair, and holds no group name. The step's own message is unchanged."""

    ACCOUNTS = (("the project user", USER), ("the audit user", AUDIT_USER), ("the airbyte user", AIRBYTE_USER))

    def notice_of(self, raised: Exception) -> str:
        wiring = MainWiringTest()
        self.addCleanup(wiring.doCleanups)
        fields = wiring.run_main(repair=True, check_mode=False, airbyte=True, raised=raised)["fail"]
        self.assertIn("notice", fields, "the task hides a message that has no notice field")
        notice: str = fields["notice"]
        return notice

    def assert_notice(self, label: str, notice: str) -> None:
        self.assertNotIn("admins", notice)
        self.assertIn(label, notice)
        self.assertIn(bootstrap.APPROVAL, notice)

    def refused(self, world: World, **run: Any) -> Exception:
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(**run)
        raised: Exception = caught.exception
        return raised

    def test_a_later_read_of_a_recorded_group_that_names_the_account_gives_its_notice(self) -> None:
        for label, user in self.ACCOUNTS:
            with self.subTest(label):
                world = deployed(airbyte=True)
                world.marker.recorded = {user: ["admins"]}
                world.server.known_groups.add("admins")
                reads: list[int] = []

                def runner(call: Any, world: World = world, user: str = user, reads: list[int] = reads) -> Any:
                    if call.kind == "read" and call.arguments[:3] == ("admin", "group", "info") and call.arguments[-1] == "admins":
                        reads.append(1)
                        if len(reads) > 1:
                            body = {"status": "success", "groupName": "admins", "groupStatus": "enabled", "members": [user]}
                            return bootstrap.Result(0, json.dumps(body))
                    return world.server(call)

                self.assert_notice(label, self.notice_of(self.refused(world, repair=True, runner=runner)))

    def test_a_read_of_a_recorded_group_of_the_airbyte_account_that_is_not_whole_gives_its_notice_and_keeps_the_record(self) -> None:
        cut = {"status": "success", "groupName": "admins"}
        replies = (
            ("a cut JSON answer", bootstrap.Result(0, '{"status": "success", "groupName": "adm')),
            ("an answer without the group status", bootstrap.Result(0, json.dumps(cut))),
            ("a failed call", bootstrap.Result(1, "")),
        )
        for state in ("the account is there", "the account was removed by hand"):
            for form, reply in replies:
                with self.subTest(f"{state}: {form}"):
                    world = deployed(airbyte=True)
                    if state == "the account was removed by hand":
                        world.server.users.pop(AIRBYTE_USER)
                        world.server.policies.pop(AIRBYTE_POLICY)
                    world.marker.recorded = {AIRBYTE_USER: ["admins"]}
                    world.server.group_answer = reply
                    notice = self.notice_of(self.refused(world, repair=True))
                    self.assertEqual(bootstrap.GROUP_NOTICE.format(label="the airbyte user"), notice)
                    self.assertEqual({AIRBYTE_USER: ["admins"]}, world.marker.recorded)
                    self.assertEqual([], world.server.writes())

    def test_a_release_read_of_a_recorded_group_that_is_not_whole_gives_the_accounts_notice_and_keeps_the_record(self) -> None:
        for label, user in self.ACCOUNTS:
            with self.subTest(label):
                world = deployed(airbyte=True)
                world.marker.recorded = {user: ["admins"]}
                world.server.known_groups.add("admins")
                reads: list[int] = []

                def runner(call: Any, world: World = world, reads: list[int] = reads) -> Any:
                    if call.kind == "read" and call.arguments[:3] == ("admin", "group", "info") and call.arguments[-1] == "admins":
                        reads.append(1)
                        if len(reads) > 1:
                            return bootstrap.Result(0, '{"status": "success", "groupName": "adm')
                    return world.server(call)

                notice = self.notice_of(self.refused(world, repair=True, runner=runner))
                self.assert_notice(label, notice)
                self.assertEqual(2, len(reads), "the first read is whole and the release read is cut")
                self.assertEqual({user: ["admins"]}, world.marker.recorded)

    def test_the_first_read_of_a_recorded_group_that_is_not_whole_gives_each_accounts_notice_with_no_write(self) -> None:
        for label, user in self.ACCOUNTS:
            with self.subTest(label):
                world = deployed(airbyte=True)
                world.marker.recorded = {user: ["admins"]}
                world.server.group_answer = bootstrap.Result(0, '{"status": "success", "groupName": "adm')
                self.assert_notice(label, self.notice_of(self.refused(world, repair=True)))
                self.assertEqual({user: ["admins"]}, world.marker.recorded)
                self.assertEqual([], world.server.writes())

    def test_a_recorded_group_whose_own_answer_is_malformed_or_still_names_the_user_stops_the_repair_with_its_notice_and_no_write(self) -> None:
        """The user's own answer shows no group; the group record keeps one, so the repair reads that group by itself before any write."""
        malformed = bootstrap.Result(0, '{"status": "success", "groupName": "adm')
        for label, user in self.ACCOUNTS[:2]:
            for case, group_answer, wanted in (("malformed", malformed, bootstrap.GROUP_NOTICE), ("still names the user", None, bootstrap.FOREIGN_NOTICE)):
                with self.subTest(label, case=case):
                    world = deployed(airbyte=True)
                    world.server.users[user].update(groups=["admins"], status="disabled")
                    world.server.omits_groups = True
                    world.marker.recorded = {user: ["admins"]}
                    world.server.group_answer = group_answer
                    before = kept_state(world.settle())
                    notice = self.notice_of(self.refused(world, repair=True))
                    self.assert_notice(label, notice)
                    self.assertEqual(wanted.format(label=labels(user)["label"]), notice)
                    self.assertIn(["admin", "group", "info", bootstrap.ALIAS, "admins"], [list(call.arguments) for call in world.server.calls])
                    self.assertEqual(([], before), (world.server.writes(), kept_state(world)), "the repair wrote, or took the user out of its group")
                    self.assertEqual({user: ["admins"]}, world.marker.recorded)

    def test_an_ordinary_deploy_that_finds_an_account_differing_without_a_group_gives_that_accounts_notice(self) -> None:
        for label, policies, name in (
            ("the airbyte user", "policies", AIRBYTE_POLICY),
            ("the project user", "policies", POLICY),
        ):
            with self.subTest(label):
                world = deployed(airbyte=True)
                getattr(world.server, policies)[name] = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": ["s3:GetObject"]}]}
                notice = self.notice_of(self.refused(world))
                self.assertEqual(bootstrap.DIFFERS_NOTICE.format(label=label), notice)
                self.assertNotIn("group", notice)
                self.assertEqual([], world.server.writes())

    def test_a_group_of_an_account_stops_the_repair_with_the_notice_that_names_no_group(self) -> None:
        for label, user in self.ACCOUNTS[:2]:
            with self.subTest(label):
                world = deployed(airbyte=True)
                world.server.users[user]["groups"] = ["admins"]
                notice = self.notice_of(self.refused(world, repair=True))
                self.assertEqual(bootstrap.FOREIGN_NOTICE.format(label=label), notice)
                self.assertNotIn("admins", notice)

    def test_a_group_that_only_the_audit_sign_in_shows_gives_its_notice(self) -> None:
        world = deployed(airbyte=True)
        world.marker.exists = False
        world.server.users[AUDIT_USER]["groups"] = ["admins"]

        def runner(call: Any) -> Any:
            answer = world.server(call)
            if call.kind == "read" and call.arguments[:3] == ("admin", "user", "info") and call.arguments[-1] == AUDIT_USER:
                body = json.loads(answer.output)
                body.pop("memberOf", None)
                return bootstrap.Result(answer.status, json.dumps(body))
            return answer

        self.assert_notice("the audit user", self.notice_of(self.refused(world, runner=runner)))

    def test_a_deploy_without_the_approval_that_sees_a_group_or_holds_one_in_the_record_gives_the_accounts_notice(self) -> None:
        for label, user in self.ACCOUNTS:
            with self.subTest(f"{label}: the live check"):
                world = deployed(airbyte=True)
                world.server.users[user]["groups"] = ["admins"]
                self.assert_notice(label, self.notice_of(self.refused(world)))
            with self.subTest(f"{label}: the group record"):
                world = deployed(airbyte=True)
                world.marker.recorded = {user: ["admins"]}
                self.assert_notice(label, self.notice_of(self.refused(world)))


def first_bootstrap() -> World:
    """A host whose project user and audit identity a first bootstrap made, before the Airbyte account: the marker is not there."""
    world = deployed(airbyte=True)
    world.marker.exists = False
    world.server.users.pop(AIRBYTE_USER)
    world.server.policies.pop(AIRBYTE_POLICY)
    world.airbyte_bao.stored = None
    return world.settle()


def stale_once(world: World, words: tuple[str, ...], answer: Any) -> tuple[Callable[[Any], Any], list[int]]:
    """A runner whose first answer to the read of ``words`` is ``answer`` and whose other answers are the server's."""
    used: list[int] = []

    def run(call: Any) -> Any:
        if not used and call.kind == "read" and tuple(call.arguments[: len(words)]) == words:
            used.append(1)
            return answer
        return world.server(call)

    return run, used


class AirbyteCreateOnlyTest(unittest.TestCase):
    """Lead rule C9 (a): the Airbyte account's ``user add`` and ``policy create``, which both replace, run only when a fresh read of the object and a fresh
    whole list agree that it is absent; any disagreement or failed read stops the step with the account's notice, and the write is read back.
    Failure mode: one stale "no such user" or "no such policy" answer replaces an existing password or policy."""

    def stopped(self, world: World, runner: Callable[[Any], Any]) -> str:
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(runner=runner)
        notice = caught.exception.notice or ""
        self.assertEqual(bootstrap.ACCOUNT_NOTICE.format(label="the airbyte user"), notice)
        self.assertFalse(world.marker.exists)
        return notice

    def test_a_stale_no_such_user_answer_never_replaces_an_existing_airbyte_password(self) -> None:
        world = first_bootstrap()
        world.server.users[AIRBYTE_USER] = {"status": "enabled", "policies": [], "groups": [], "password": OTHER_VALUE}
        runner, used = stale_once(world, ("admin", "user", "info", "aistor", AIRBYTE_USER), bootstrap.Result(1, NO_SUCH_USER))
        self.stopped(world, runner)
        self.assertEqual(([1], OTHER_VALUE), (used, world.server.users[AIRBYTE_USER]["password"]))
        self.assertNotIn("user_add", world.server.writes())

    def test_a_stale_no_such_policy_answer_never_replaces_an_existing_airbyte_policy(self) -> None:
        world = first_bootstrap()
        earlier = bootstrap.audit_policy_document()
        world.server.policies[AIRBYTE_POLICY] = earlier
        runner, used = stale_once(world, ("admin", "policy", "info", "aistor", AIRBYTE_POLICY), bootstrap.Result(1, NO_SUCH_POLICY))
        self.stopped(world, runner)
        self.assertEqual(([1], earlier), (used, world.server.policies[AIRBYTE_POLICY]))
        self.assertNotIn("policy_create", world.server.writes())

    def test_a_list_that_shows_the_object_stops_although_every_read_of_it_says_absent(self) -> None:
        for what, name in (("policy", AIRBYTE_POLICY), ("user", AIRBYTE_USER)):
            with self.subTest(what):
                world = first_bootstrap()
                real = world.server.listing

                def listed(kind: str, real: Any = real, what: str = what, name: str = name) -> Any:
                    answer = real(kind)
                    line = {"status": "success", "accessKey": name} if kind == "user" else {"status": "success", "policy": name, "isGroup": False}
                    return bootstrap.Result(0, answer.output + json.dumps(line) + "\n") if kind == what else answer

                world.server.listing = listed  # type: ignore[method-assign, assignment]
                self.stopped(world, world.server)
                self.assertNotIn("user_add", world.server.writes())
                if what == "policy":
                    self.assertNotIn("policy_create", world.server.writes())

    def test_a_list_that_is_not_whole_stops_before_the_write(self) -> None:
        cut_line = '{"status":"success","acc'
        for what in ("policy", "user"):
            for label, change in (
                ("cut", lambda text: text + cut_line),
                ("a failed list", None),
                ("a line of another form", lambda text: text + json.dumps({"status": "error"}) + "\n"),
                ("a name listed twice", lambda text: text + text.splitlines(keepends=True)[-1]),
                ("a list without the accounts that the step made", lambda text: ""),
            ):
                with self.subTest(what=what, label=label):
                    world = first_bootstrap()
                    real = world.server.listing

                    def listed(kind: str, real: Any = real, what: str = what, change: Any = change) -> Any:
                        answer = real(kind)
                        if kind != what:
                            return answer
                        return bootstrap.Result(1, NOT_AN_ANSWER) if change is None else bootstrap.Result(0, change(answer.output))

                    world.server.listing = listed  # type: ignore[method-assign, assignment]
                    self.stopped(world, world.server)
                    self.assertNotIn("user_add", world.server.writes())
                    if what == "policy":
                        self.assertNotIn("policy_create", world.server.writes())

    def test_each_write_is_preceded_by_a_fresh_read_and_a_fresh_list(self) -> None:
        world = first_bootstrap()
        world.run()
        names = [" ".join(call.arguments[:3]) if call.kind == "read" else call.kind for call in world.server.calls]
        # The policy's write also reads who holds its name, last, in the one function that makes the call.
        policy_reads = ("admin policy info", "admin policy list", "admin policy entities")
        for write, reads in (("policy_create", policy_reads), ("user_add", ("admin user info", "admin user list"))):
            with self.subTest(write):
                before = names[: names.index(write)]
                self.assertEqual(list(reads), before[-len(reads) :], "the reads right before the write")

    def test_control_a_first_bootstrap_creates_the_account_and_reads_it_back(self) -> None:
        world = first_bootstrap()
        world.run()
        self.assertTrue(world.marker.exists)
        self.assertEqual((AIRBYTE_VALUE, [AIRBYTE_POLICY]), (world.server.users[AIRBYTE_USER]["password"], world.server.users[AIRBYTE_USER]["policies"]))


# What a licensed server of the pinned image answered on Dec 26 2026 to the listing as a user (``mc ls --json``, exit status 1) and, as the body at HTTP
# 403, to the signed read of the bucket's location: a wrong password, a user that is not there and a disabled user with the right password.
LICENSED_LISTING = {
    "sign_in_wrong": (
        '{"status":"error","error":{"message":"Unable to list folder.","cause":{"message":"The request signature we cal'
        'culated does not match the signature you provided. Check your key and signing method.","error":{"Code":"Signat'
        'ureDoesNotMatch","Message":"The request signature we calculated does not match the signature you provided. Che'
        'ck your key and signing method.","BucketName":"example-project","Key":"","Resource":"/example-project/","Reque'
        'stID":"18F4AE218B0838D0","HostID":"dd9025bab4ad464b049177c95eb6ebf374d3b3fd1af9251148b658df7ac2e3e8","Region":'
        '"","Server":"MinIO AIStor"}},"type":"error"}}\n'
    ),
    "sign_in_absent": (
        '{"status":"error","error":{"message":"Unable to list folder.","cause":{"message":"The Access Key Id you provid'
        'ed does not exist in our records.","error":{"Code":"InvalidAccessKeyId","Message":"The Access Key Id you provi'
        'ded does not exist in our records.","BucketName":"example-project","Key":"","Resource":"/example-project/","Re'
        'questID":"18F4AE219B2743D3","HostID":"dd9025bab4ad464b049177c95eb6ebf374d3b3fd1af9251148b658df7ac2e3e8","Regio'
        'n":"","Server":"MinIO AIStor"}},"type":"error"}}\n'
    ),
    "sign_in_disabled": (
        '{"status":"error","error":{"message":"Unable to list folder.","cause":{"message":"Your account is disabled; pl'
        'ease contact your administrator.","error":{"Code":"InvalidAccessKeyId","Message":"Your account is disabled; pl'
        'ease contact your administrator.","BucketName":"example-project","Key":"","Resource":"/example-project/","Requ'
        'estID":"18F4AE21B4941F74","HostID":"dd9025bab4ad464b049177c95eb6ebf374d3b3fd1af9251148b658df7ac2e3e8","Region"'
        ':"","Server":"MinIO AIStor"}},"type":"error"}}\n'
    ),
}
LICENSED_LOCATION = {
    "location_wrong": (
        '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>SignatureDoesNotMatch</Code><Message>The request signature'
        " we calculated does not match the signature you provided. Check your key and signing method.</Message><BucketN"
        "ame>example-project</BucketName><Resource>/example-project</Resource><RequestId>18F4AE218EADC941</RequestId><H"
        "ostId>dd9025bab4ad464b049177c95eb6ebf374d3b3fd1af9251148b658df7ac2e3e8</HostId></Error>"
    ),
    "location_absent": (
        '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>InvalidAccessKeyId</Code><Message>The Access Key Id you pr'
        "ovided does not exist in our records.</Message><BucketName>example-project</BucketName><Resource>/example-proj"
        "ect</Resource><RequestId>18F4AE219EF3FE2C</RequestId><HostId>dd9025bab4ad464b049177c95eb6ebf374d3b3fd1af925114"
        "8b658df7ac2e3e8</HostId></Error>"
    ),
    "location_disabled": (
        '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>InvalidAccessKeyId</Code><Message>Your account is disabled'
        "; please contact your administrator.</Message><BucketName>example-project</BucketName><Resource>/example-proje"
        "ct</Resource><RequestId>18F4AE21B86A6004</RequestId><HostId>dd9025bab4ad464b049177c95eb6ebf374d3b3fd1af9251148"
        "b658df7ac2e3e8</HostId></Error>"
    ),
}


class LicensedRefusalTest(unittest.TestCase):
    """The refusals of a licensed server fit the declared forms as they are, and each is one answer to the module: the account does not sign in. The
    module never calls it a wrong password and decides nothing from it: the status of a user comes from root's or the audit identity's read, and the
    one write that a refused sign-in can lead to, the password of an approved repair, is sent only to a user that reads enabled
    (``WriteProofTest.test_a_password_is_set_only_on_a_user_that_reads_as_exactly_made``).

    Failure modes: a real refusal is not in the declared form, so a deploy stops with the reason of an offline server; a disabled account is given the
    password file's value."""

    def test_each_refusal_of_the_listing_and_of_the_location_read_is_a_sign_in_that_is_refused(self) -> None:
        for name, output in LICENSED_LISTING.items():
            with self.subTest(name):
                self.assertIs(False, bootstrap.signed_in(lambda call, output=output: bootstrap.Result(1, output), USER, "example-project", OTHER_VALUE))
        for name, body in LICENSED_LOCATION.items():
            with self.subTest(name):
                answer = printed(403, body)
                self.assertIs(False, bootstrap.location_signed_in(lambda call, answer=answer: answer, AIRBYTE_USER, "example-project", OTHER_VALUE))

    def test_a_disabled_account_whose_sign_in_is_refused_is_never_given_a_password_by_the_approved_repair(self) -> None:
        world = deployed()
        refused = bootstrap.Result(1, LICENSED_LISTING["sign_in_disabled"])

        def disabled_after_the_look(call: Any) -> Any:
            """The server, whose project user is disabled once the root step has read it, as a change by hand in the middle of a run would leave it."""
            if call.kind == "sign_in":
                world.server.users[USER]["status"] = "disabled"
                return refused
            return world.server(call)

        with self.assertRaises(bootstrap.BootstrapError):
            world.run(repair=True, runner=disabled_after_the_look)
        self.assertEqual([], world.server.writes())
        self.assertEqual(PROJECT_VALUE, world.server.users[USER]["password"])


class SignInAnswerTest(unittest.TestCase):
    """Lead rule C9 (c) for the sign-ins: the audit identity signs in only by HTTP 200 and the exact form of its user information, and the project user's
    listing counts a missing bucket only for the project's own bucket. Anything else stops: nothing is kept in OpenBao and the marker is not written."""

    def test_an_audit_answer_at_200_that_is_not_the_user_information_never_confirms_a_password(self) -> None:
        for label, body in (
            ("an error status", {"status": "error"}),
            ("another status", {"status": "unknown"}),
            ("a field that user information does not have", {"status": "enabled", "error": "text"}),
            ("a policy name that is not text", {"status": "enabled", "policyName": 5}),
        ):
            with self.subTest(label):
                world = deployed(airbyte=True)
                world.marker.exists = False
                world.audit_bao.stored = None
                world.server.users[AUDIT_USER]["password"] = OTHER_VALUE

                def reply(call: Any, world: World = world, body: dict[str, Any] = body) -> Any:
                    return printed(200, user_body(body)) if call.kind == "audit_user" else world.server(call)

                with self.assertRaises(bootstrap.BootstrapError):
                    world.run(audit_password=LOST_VALUE, runner=reply)
                self.assertEqual(([], False), (world.audit_bao.written, world.marker.exists))

    def test_a_sign_in_refusal_counts_only_at_its_documented_status(self) -> None:
        for code, status in (("SignatureDoesNotMatch", 200), ("SignatureDoesNotMatch", 400), ("SignatureDoesNotMatch", 500), ("InvalidAccessKeyId", 404)):
            with self.subTest(code=code, status=status):
                world = deployed(airbyte=True)
                world.marker.exists = False
                world.audit_bao.stored = None
                world.server.users[AUDIT_USER]["password"] = OTHER_VALUE

                def reply(call: Any, world: World = world, code: str = code, status: int = status) -> Any:
                    return raw_error(code, status) if call.kind == "audit_user" else world.server(call)

                with self.assertRaises(bootstrap.BootstrapError):
                    world.run(audit_password=LOST_VALUE, runner=reply)
                self.assertEqual(([], False), (world.audit_bao.written, world.marker.exists))

    def test_a_repair_run_sets_no_password_on_a_refusal_at_another_status(self) -> None:
        """A refusal at its documented status is a failed sign-in, which an approved repair answers by setting the password file's value; the same refusal
        at another status is no answer, so the run stops before that write."""
        for code, status, refused in (
            ("SignatureDoesNotMatch", 500, False),
            ("SignatureDoesNotMatch", 400, False),
            ("InvalidAccessKeyId", 404, False),
            ("SignatureDoesNotMatch", 403, True),
        ):
            with self.subTest(code=code, status=status):
                world = deployed(airbyte=True)
                world.audit_bao.stored = None

                def reply(call: Any, world: World = world, code: str = code, status: int = status) -> Any:
                    return raw_error(code, status) if call.kind == "audit_user" else world.server(call)

                if refused:
                    # Control: the documented refusal is a failed sign-in, and the repair goes on to set the password (the stand-in still refuses after it).
                    with self.assertRaises(bootstrap.BootstrapError) as raised:
                        world.run(repair=True, runner=reply)
                    self.assertIn("after the password was set", str(raised.exception))
                    continue
                with self.assertRaises(bootstrap.BootstrapError) as raised:
                    world.run(repair=True, runner=reply)
                self.assertNotIn("user_add", world.server.writes())
                self.assertNotIn("after the password was set", str(raised.exception))

    def test_control_the_whole_user_information_signs_the_audit_identity_in(self) -> None:
        # Round 16: the answer must name exactly the audit policy, so an answer with no policy is no longer a sign-in (ClosedReplyTest).
        for body in ({"policyName": AUDIT_POLICY, "status": "enabled"}, {"policyName": AUDIT_POLICY, "status": "enabled", "updatedAt": "2026-11-25T00:00:00Z"}):
            with self.subTest(body=body):
                self.assertTrue(bootstrap.audit_signed_in(lambda call, body=body: printed(200, user_body(body)), audit_of(), AUDIT_VALUE))

    def test_a_coded_no_such_bucket_or_one_for_another_bucket_never_confirms_the_project_password(self) -> None:
        for label, answer in (
            ("a coded NoSuchBucket of another bucket", s3_client_error("NoSuchBucket", "synthetic-other")),
            ("a coded NoSuchBucket of the project's bucket", s3_client_error("NoSuchBucket", BUCKET)),
            ("the client's answer for another bucket", no_bucket_answer("synthetic-other")),
        ):
            with self.subTest(label):
                world = deployed(airbyte=True)
                world.server.users[USER]["password"] = OTHER_VALUE

                def reply(call: Any, world: World = world, answer: Any = answer) -> Any:
                    return answer if call.kind == "sign_in" else world.server(call)

                with self.assertRaises(bootstrap.BootstrapError):
                    world.run(runner=reply)

    def test_control_the_clients_answer_for_the_projects_own_missing_bucket_signs_in(self) -> None:
        self.assertTrue(bootstrap.signed_in(lambda call: no_bucket_answer(BUCKET), USER, BUCKET, PROJECT_VALUE))


def audit_of() -> Any:
    return bootstrap.audit_account(AUDIT_USER, AUDIT_POLICY, AUDIT_VALUE, Bao())


class AccountNoticeTest(unittest.TestCase):
    """Every refusal that the step makes about an account gives the task that account's fixed notice; only a refusal that concerns no account (a name or a
    password file of the wrong form, the marker, OpenBao's client) gives none, and the task shows its generic text for it."""

    def notice(self, world: World, **run: Any) -> str:
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(**run)
        notice = caught.exception.notice
        self.assertIsNotNone(notice, str(caught.exception))
        return str(notice)

    def test_an_ordinary_deploy_whose_audit_policy_denies_its_reads_names_the_audit_user(self) -> None:
        world = deployed(airbyte=True)
        world.server.policies[AUDIT_POLICY] = bootstrap.policy_document(BUCKET)
        self.assertIn("the audit user", self.notice(world))
        self.assertEqual([], world.server.writes())

    def test_a_missing_openbao_entry_names_its_account(self) -> None:
        for entry, label in (("bao", "the project user"), ("audit_bao", "the audit user")):
            with self.subTest(entry):
                world = deployed(airbyte=True)
                getattr(world, entry).stored = None
                self.assertIn(label, self.notice(world))

    def test_a_group_seen_before_a_failed_read_of_the_same_account_keeps_the_group_notice(self) -> None:
        world = deployed(airbyte=True)
        world.server.users[AIRBYTE_USER]["groups"] = ["synthetic-group"]

        def reply(call: Any) -> Any:
            if call.kind == "audit" and call.arguments[-1] == AIRBYTE_POLICY:
                return error_answer("AccessDenied")
            return world.server(call)

        self.assertEqual(bootstrap.GROUP_NOTICE.format(label="the airbyte user"), self.notice(world, runner=reply))
        self.assertEqual({AIRBYTE_USER: ["synthetic-group"]}, world.marker.recorded)

    def test_a_first_read_of_the_airbyte_user_that_is_not_whole_gives_its_notice(self) -> None:
        world = first_bootstrap()
        runner, _ = stale_once(world, ("admin", "user", "info", "aistor", AIRBYTE_USER), bootstrap.Result(0, '{"status":"success"}'))
        self.assertEqual(bootstrap.ACCOUNT_NOTICE.format(label="the airbyte user"), self.notice(world, runner=runner))
        self.assertEqual([], world.server.writes())

    def test_every_failed_or_changed_answer_of_each_kind_of_run_gives_a_notice(self) -> None:
        """Each call of a first bootstrap, an approved repair and an ordinary deploy, with and without a group in the group record, is answered in turn with
        each kind of failure and each change of its own answer (once, or from then on), and each OpenBao entry is missing, unreadable or loses its write.
        Every refusal has a notice, and together the runs reach every raise of the account steps."""
        reached: set[int] = set()
        runs = 0
        for scenario in SCENARIOS:
            counted = scenario_world(scenario)
            counted.run(repair=scenario.startswith("repair"))
            for index, call in enumerate(counted.server.calls):
                for sticky, answer in variants():
                    world = scenario_world(scenario)
                    runs += 1
                    reached |= self.refusal_lines(world, scenario, failing(world, call, index, answer, sticky=sticky))
            for entry in ("bao", "audit_bao", "airbyte_bao"):
                for fault in ("missing", "unreadable", "lose_writes"):
                    world = scenario_world(scenario)
                    bao = getattr(world, entry)
                    if fault == "missing":
                        bao.stored = None
                    else:
                        setattr(bao, fault, True)
                    runs += 1
                    reached |= self.refusal_lines(world, scenario, world.server)
        self.assertGreater(runs, 1000)
        missing = sorted(account_raises() - reached)
        self.assertEqual([], missing, "raises of the account steps that no run reached")

    def refusal_lines(self, world: World, scenario: str, runner: Callable[[Any], Any]) -> set[int]:
        try:
            world.run(repair=scenario.startswith("repair"), runner=runner)
        except bootstrap.BootstrapError as error:
            self.assertIsNotNone(error.notice, f"{scenario}: {error}")
            return raise_lines(error)
        return set()


class ParsedAnswerTest(unittest.TestCase):
    """Lead rule C10 and Sol's round-15 findings: every answer is read by its parser, a mistyped answer gets the account's fixed notice, a sign-in counts only
    by the whole answer of this account and bucket, and the Airbyte account's user and policy are both shown absent before its first write."""

    def test_an_orphan_airbyte_user_that_a_stale_read_missed_stops_before_its_policy_is_created(self) -> None:
        world = deployed(airbyte=True)
        world.marker.exists = False
        del world.server.policies[AIRBYTE_POLICY]
        world.server.users[AIRBYTE_USER]["policies"] = []
        reply, intercepted = stale_once(world, ("admin", "user", "info", "aistor", AIRBYTE_USER), error_answer(bootstrap.NO_SUCH_USER))
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(runner=reply)
        self.assertEqual(bootstrap.ACCOUNT_NOTICE.format(label="the airbyte user"), caught.exception.notice)
        self.assertEqual([1], intercepted)
        self.assertEqual((False, False), (world.marker.exists, AIRBYTE_POLICY in world.server.policies))
        self.assertNotIn("user_add", world.server.writes())

    def test_a_mistyped_audit_status_gets_the_audit_identitys_fixed_notice(self) -> None:
        for body in ('{"status":[]}', '{"status":{}}', '{"memberOf":"admins","status":"enabled"}', '{"memberOf":[7],"status":"enabled"}'):
            with self.subTest(body):
                world = deployed(airbyte=True)
                world.marker.exists = False

                def reply(call: Any, world: World = world, body: str = body) -> Any:
                    return printed_as(body + "\n200") if call.kind == "audit_user" else world.server(call)

                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run(runner=reply)
                self.assertEqual(bootstrap.ACCOUNT_NOTICE.format(label="the audit user"), caught.exception.notice)

    def test_a_disabled_audit_identity_does_not_confirm_the_password_file(self) -> None:
        world = deployed(airbyte=True)
        world.marker.exists = False
        world.audit_bao.stored = None
        world.server.users[AUDIT_USER]["password"] = OTHER_VALUE

        def reply(call: Any) -> Any:
            if call.kind == "audit_user":
                return printed_as(user_body({"status": "disabled", "policyName": AUDIT_POLICY}) + "\n200")
            return world.server(call)

        with self.assertRaises(bootstrap.BootstrapError):
            world.run(audit_password=LOST_VALUE, runner=reply)
        self.assertEqual((False, False), (bool(world.audit_bao.written), world.marker.exists))

    def test_an_error_body_is_no_project_sign_in_whatever_the_exit_status(self) -> None:
        for answer in (bootstrap.Result(0, error_answer("AccessDenied").output), bootstrap.Result(0, '{"status":"success"}\n{"status":"error"}\n')):
            with self.subTest(answer.output):
                world = deployed(airbyte=True)
                world.server.users[USER]["password"] = OTHER_VALUE

                def reply(call: Any, world: World = world, answer: Any = answer) -> Any:
                    return answer if call.kind == "sign_in" else world.server(call)

                with self.assertRaises(bootstrap.BootstrapError):
                    world.run(runner=reply)

    def test_a_listing_of_whole_success_lines_is_a_project_sign_in(self) -> None:
        line = json.dumps(LISTING_ROW) + "\n"
        for output in ("", line, line * 2):
            with self.subTest(output):
                self.assertIs(True, bootstrap.signed_in(lambda call, output=output: bootstrap.Result(0, output), USER, BUCKET, "x"))

    def test_a_missing_bucket_of_another_bucket_is_no_airbyte_sign_in(self) -> None:
        world = deployed(airbyte=True)
        world.server.users[AIRBYTE_USER]["password"] = OTHER_VALUE

        def reply(call: Any) -> Any:
            if call.kind == "location":
                return printed_as("<Error><Code>NoSuchBucket</Code><BucketName>synthetic-other</BucketName></Error>\n404")
            return world.server(call)

        with self.assertRaises(bootstrap.BootstrapError):
            world.run(runner=reply)

    def test_every_parser_turns_an_error_of_its_own_into_the_fixed_refusal(self) -> None:
        for name, arguments in (
            ("parse_user_info", ('{"status":"success","accessKey":"u","userStatus":"enabled","memberOf":[{"name":1}]}',)),
            ("parse_policy_names", ("a,a",)),
            ("parse_list", (bootstrap.Result(0, '{"status":"success","accessKey":[]}\n'), "user", ())),
            ("parse_group_info", (bootstrap.Result(0, '{"status":"success","groupName":"g","groupStatus":"enabled","members":["a","a"]}'), "g")),
            ("parse_policy_info", (bootstrap.Result(0, '{"status":"success","policy":"p","policyInfo":[]}'), {}, "p")),
            ("parse_audit_user_info", (printed_as('{"status":[]}\n200'), "u")),
            ("parse_audit_refusal", (printed_as("[]\n403"),)),
            ("parse_location", (printed_as("<Error><Code>NoSuchBucket</Code></Error>\n404"), BUCKET)),
            ("parse_group_record", ('{"u": "g"}',)),
        ):
            with self.subTest(name), self.assertRaises(bootstrap.BootstrapError):
                getattr(bootstrap, name)(*arguments)

    def test_a_group_named_twice_or_an_error_with_another_status_is_not_the_answer(self) -> None:
        """From the round 15 plants: a user answer that names one group twice is not whole, and a failed answer whose status is not ``error`` holds no
        error code that the step may read."""
        info = {"status": "success", "accessKey": "u", "userStatus": "enabled", "policyName": "p", "updatedAt": READ_TIME}
        once, twice = [{"name": GROUP}], [{"name": GROUP}, {"name": GROUP}]
        self.assertEqual(("enabled", ["p"], [GROUP]), bootstrap.parse_user_info(json.dumps(info | {"memberOf": once})), "control: one group")
        with self.assertRaises(bootstrap.BootstrapError):
            bootstrap.parse_user_info(json.dumps(info | {"memberOf": twice}))
        self.assertEqual(0, bootstrap.parse_audit_user_info(printed_as(user_body({"status": "enabled", "memberOf": [GROUP]}) + "\n200"), "u").status)
        with self.assertRaises(bootstrap.BootstrapError):
            bootstrap.parse_audit_user_info(printed_as(user_body({"status": "enabled", "memberOf": [GROUP, GROUP]}) + "\n200"), "u")
        error = json.loads(mc_error(bootstrap.NO_SUCH_USER))
        self.assertEqual(bootstrap.NO_SUCH_USER, bootstrap.error_code(bootstrap.Result(1, json.dumps(error))), "control: an error")
        self.assertIsNone(bootstrap.parse_json_error(bootstrap.Result(1, json.dumps(error | {"status": "success"}))))


# The runs of the sweep: a first bootstrap of the Airbyte account and one of every account, an approved repair of a project user that is disabled or enabled,
# an ordinary deploy, and each with a group in the group record.
SCENARIOS = ("first", "first empty", "repair", "repair extra", "repair enabled", "deployed", "first grouped", "repair grouped")
GROUP = "synthetic-group"


def scenario_world(scenario: str) -> World:
    if scenario == "first empty":
        return World(airbyte=True)
    world = first_bootstrap() if scenario.startswith("first") else deployed(airbyte=True)
    if scenario == "repair enabled":
        world.server.policies[POLICY]["Statement"].append(WIDER)
    elif scenario.startswith("repair"):
        world.server.users[USER]["status"] = "disabled"
    if scenario == "repair extra":
        world.server.users[USER]["policies"] = []
        world.server.policies[POLICY]["Statement"].append(WIDER)
    if scenario.endswith("grouped"):
        world.marker.recorded = {USER: [GROUP], AIRBYTE_USER: [GROUP]}
        world.server.known_groups.add(GROUP)
    return world.settle()


def variants() -> list[tuple[bool, Any]]:
    """The answers that replace one call's own: failures of each form, and its own whole answer with one field changed, as (from then on, answer)."""
    failures = [
        bootstrap.Result(1, NOT_AN_ANSWER),
        bootstrap.Result(0, "not an answer"),
        bootstrap.Result(0, "[]"),
        bootstrap.Result(0, ""),
        bootstrap.Result(0, '{"status":"error"}\n'),
        error_answer("AccessDenied"),
        raw_error("InternalError", 500),
        printed_as("<a/>\n200"),
        printed_as(whole_error("<Error><Code>NoSuchKey</Code><Message>m</Message></Error>\n404")),
        printed_as(whole_error("<Error><Code>NoSuchBucket</Code><Message>m</Message><BucketName>synthetic-other</BucketName></Error>\n404")),
        xml_error("AccessDenied", 403),
        bootstrap.Result(1, NO_SUCH_USER),
        bootstrap.Result(1, NO_SUCH_POLICY),
    ]
    refusals = [error_answer("SignatureDoesNotMatch"), raw_error("SignatureDoesNotMatch", 403), xml_error("SignatureDoesNotMatch", 403)]
    found: list[tuple[bool, Any]] = [(False, answer) for answer in failures] + [(sticky, answer) for answer in refusals for sticky in (False, True)]
    # A change of the call's own answer (status -1): ``failing`` sets the field in the server's whole JSON answer. Status -2: its first line twice.
    return found + [(False, bootstrap.Result(-1, json.dumps(change))) for change in CHANGES] + [(False, bootstrap.Result(-2, ""))]


# Each change, applied to the call's real answer by ``failing``: a field and its new value.
CHANGES = (
    {"userStatus": "disabled"},
    {"userStatus": "enabled"},
    {"policyName": "consoleAdmin"},
    {"policyName": f"{POLICY},{POLICY}"},
    {"memberOf": [{"name": GROUP}]},
    {"memberOf": [{"name": GROUP}, {"name": GROUP}]},
    {"memberOf": [{"name": "a group name of another form!"}]},
    {"accessKey": "synthetic-other"},
    {"policy": "synthetic-other"},
    {"policyInfo": {"PolicyName": "synthetic-other", "Policy": {}}},
    {"groupName": "synthetic-other"},
    {"members": [USER, AUDIT_USER, AIRBYTE_USER]},
    {"status": "disabled"},
    {"raw memberOf": [GROUP]},
    {"raw memberOf": [GROUP, GROUP]},
    {"raw policyName": "consoleAdmin"},
    {"raw status": "disabled"},
    {"raw error": "a field that user information does not have"},
    # Round 16, closed schemas: an error beside the success, and a group entry with a field that the entry does not have.
    {"error": {"message": "synthetic"}},
    {"memberOf": [{"name": GROUP, "synthetic": 1}]},
    # Round 17: each write's answer for another user, group or policy.
    {"user": "synthetic-other"},
    {"policiesAttached": ["synthetic-other"]},
    # Each answer for the holders of a policy: nobody, another user, a group, another policy.
    {"result": {"timestamp": READ_TIME}},
    {"result": {"timestamp": READ_TIME, "policyMappings": [{"policy": POLICY, "users": [USER, "synthetic-other"], "groups": None}]}},
    {"result": {"timestamp": READ_TIME, "policyMappings": [{"policy": POLICY, "users": [USER], "groups": [GROUP]}]}},
    {"result": {"timestamp": READ_TIME, "policyMappings": [{"policy": "synthetic-other", "users": [USER], "groups": None}]}},
    {"secretKey": "synthetic-other"},
    {"isGroup": True},
)


def failing(world: World, target: Any, index: int, answer: Any, *, sticky: bool) -> Callable[[Any], Any]:
    """A runner that answers the call at ``index`` (and with ``sticky`` every later call of the same kind and arguments) with ``answer``. An answer of
    status -1 is a change of the call's own answer: the field it names is set in the server's JSON answer (``raw`` names one of the raw body)."""
    seen: list[int] = []

    def run(call: Any) -> Any:
        seen.append(1)
        here = len(seen) == index + 1 or (sticky and len(seen) > index + 1 and (call.kind, call.arguments) == (target.kind, target.arguments))
        try:
            real = world.server(call)
        except ValueError, KeyError:
            # A write that a changed answer led to and that the stand-in's state cannot take: the server answers it as done and changes nothing.
            real = bootstrap.Result(0, "")
        if not here:
            return real
        if answer.status == -2:
            return bootstrap.Result(real.status, real.output.partition("\n")[0] + "\n" + real.output)
        if answer.status != -1:
            return answer
        ((name, value),) = json.loads(answer.output).items()
        raw = name.startswith("raw ")
        if raw and not real.raw:
            return real
        status, text = curl_reply(real.raw) if raw else (0, real.output)
        # A list answer has one JSON line for each name: a change is made in its first line (round 16, closed schemas).
        first, newline, rest = text.partition("\n") if not raw and text.count("\n") > 1 else (text, "", "")
        try:
            document = json.loads(first)
        except ValueError:
            return real
        if not isinstance(document, dict) or (name.removeprefix("raw ") not in document and not raw and name not in ("memberOf", "members", "error")):
            return real
        document[name.removeprefix("raw ")] = value
        return printed(status, json.dumps(document)) if raw else bootstrap.Result(real.status, json.dumps(document) + newline + rest)

    return run


def raise_lines(error: BaseException | None) -> set[int]:
    """The lines of the module that raised the error and each error that it was raised in the handling of (its context, which ``from None`` keeps): the
    last frame of each traceback in the module's file."""
    lines: set[int] = set()
    while error is not None:
        frames = [frame for frame in traceback.extract_tb(error.__traceback__) if frame.filename == bootstrap.__file__]
        lines |= {frames[-1].lineno or 0} if frames else set()
        error = error.__context__
    return lines


def account_raises() -> set[int]:
    """The lines of every ``raise`` in the functions that the account steps run."""
    tree = ast.parse(Path(bootstrap.__file__ or "").read_text())
    lines: set[int] = set()
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in ACCOUNT_STEPS:
            lines |= {inner.lineno for inner in ast.walk(node) if isinstance(inner, ast.Raise)}
    return lines


# The functions that run for an account once the names and the files are checked.
ACCOUNT_STEPS = {
    "parse_policy_names",
    "parse_user_info",
    "verdict",
    "signed_in",
    "parse_listing",
    "location_signed_in",
    "parse_location",
    "parse_audit_user_info",
    "parse_audit_refusal",
    "audit_signed_in",
    "release_groups",
    "write",
    "parse_policy_created",
    "parse_user_added",
    "parse_user_enabled",
    "enable_user",
    "create_read_back_policy",
    "create_read_back_user",
    "parse_policy_attached",
    "stop_on_foreign",
    "policy_holders",
    "parse_policy_holders",
    "stop_on_shared",
    "parse_policy_info",
    "reconcile_root",
    "inspect_account",
    "create_only",
    "checked_root",
    "recorded_members",
    "read_back_problems",
    "user_problems",
    "group_members",
    "parse_group_info",
    "settle",
    "live_differences",
    "checked",
    "verify_live",
    "listed_names",
    "parse_list",
    "absent_now",
}
# Raises that a failed call cannot reach: the caller parses before it, or the raise needs a whole answer of another kind, which other tests drive.
UNREACHED_BY_FAULTS: set[int] = set()


class FirstBootstrapCreateOnlyTest(unittest.TestCase):
    """Owner decision Dec 5 2026 13:16 PST ("A"): with no bootstrap marker and no repair, the project user and the audit identity are created only. One
    that is there and differs from what the step would make (its user or its policy) stops the deploy with that account's fixed notice before any write to
    it; only ``--aistor-repair`` changes it. Lead rule C10 (c): both members of an account are shown absent before its first write.

    Failure modes: a first bootstrap overwrites an existing policy, enables a disabled user, detaches a policy or removes a group; a partial account (a
    policy without its user, a user without its policy) is completed; a stale read of the user lets the policy be created over a user that is there."""

    def stopped(self, world: World, runner: Callable[[Any], Any] | None = None) -> bootstrap.BootstrapError:
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(runner=runner)
        self.assertFalse(world.marker.exists, "the first bootstrap ended")
        return caught.exception

    def first(self) -> World:
        world = deployed(airbyte=True)
        world.marker.exists = False
        return world.settle()

    def test_an_existing_wrong_project_or_audit_policy_is_not_overwritten_without_approval(self) -> None:
        for policy, label in ((POLICY, "the project user"), (AUDIT_POLICY, "the audit user")):
            with self.subTest(label):
                world = self.first()
                wrong = bootstrap.audit_policy_document() if policy == POLICY else bootstrap.policy_document(BUCKET)
                world.server.policies[policy] = wrong
                error = self.stopped(world)
                self.assertEqual(wrong, world.server.policies[policy])
                self.assertEqual([], world.server.writes())
                self.assertIn(label, error.notice or "")
                self.assertIn("--aistor-repair", error.notice or "")

    def test_an_existing_account_in_another_state_is_not_changed_without_approval(self) -> None:
        changes: tuple[tuple[str, Callable[[World], object]], ...] = (
            ("disabled project user", lambda world: world.server.users[USER].update(status="disabled")),
            ("disabled audit user", lambda world: world.server.users[AUDIT_USER].update(status="disabled")),
            ("project user with another policy", lambda world: world.server.users[USER]["policies"].append(AUDIT_POLICY)),
            ("audit user without its policy", lambda world: world.server.users[AUDIT_USER].update(policies=[])),
        )
        for name, change in changes:
            with self.subTest(name):
                world = self.first()
                change(world)
                before = json.dumps(world.server.users, sort_keys=True)
                error = self.stopped(world)
                self.assertEqual(before, json.dumps(world.server.users, sort_keys=True))
                self.assertEqual([], world.server.writes())
                self.assertIsNotNone(error.notice)

    def test_an_existing_user_in_a_group_gives_the_group_notice_and_is_not_removed(self) -> None:
        world = self.first()
        world.server.users[USER]["groups"].append(GROUP)
        error = self.stopped(world)
        self.assertEqual(bootstrap.GROUP_NOTICE.format(label="the project user"), error.notice)
        self.assertEqual([], world.server.writes())

    def test_a_partial_account_stops_before_any_write(self) -> None:
        changes: tuple[tuple[str, Callable[[World], object], str, str], ...] = (
            ("project policy without its user", lambda world: world.server.users.pop(USER), "the project user", "its policy is there without its user"),
            ("audit user without its policy", lambda world: world.server.policies.pop(AUDIT_POLICY), "the audit user", "its policy does not exist"),
        )
        for name, change, label, found in changes:
            with self.subTest(name):
                world = self.first()
                change(world)
                error = self.stopped(world)
                self.assertEqual([], world.server.writes())
                self.assertEqual(bootstrap.EXISTING_NOTICE.format(label=label, found=found), error.notice, "the notice names the kind of partial state")

    def test_a_stale_read_of_an_existing_project_user_stops_before_its_policy_is_created(self) -> None:
        world = self.first()
        world.server.policies.pop(POLICY)
        world.server.users[USER]["policies"] = []
        reply, used = stale_once(world, ("admin", "user", "info", "aistor", USER), error_answer(bootstrap.NO_SUCH_USER))
        error = self.stopped(world, reply)
        self.assertEqual([1], used)
        self.assertNotIn(POLICY, world.server.policies)
        self.assertEqual([], world.server.writes())
        self.assertIn("the project user", error.notice or "")

    def test_control_an_exact_existing_account_passes_with_no_write_and_ends_the_first_bootstrap(self) -> None:
        world = self.first()
        world.run()
        self.assertTrue(world.marker.exists)
        self.assertEqual([], world.server.writes())

    def test_control_an_approved_repair_still_makes_the_wrong_policy_right(self) -> None:
        world = self.first()
        world.server.policies[POLICY] = bootstrap.audit_policy_document()
        world.run(repair=True)
        self.assertEqual(bootstrap.policy_document(BUCKET), world.server.policies[POLICY])
        self.assertTrue(world.marker.exists)

    def test_control_a_fresh_host_creates_both_accounts(self) -> None:
        world = World(airbyte=True)
        world.run()
        self.assertEqual({USER, AUDIT_USER, AIRBYTE_USER}, set(world.server.users))
        self.assertTrue(world.marker.exists)


# A whole row of ``mc --json ls`` (``contentMessage`` of cmd/ls.go, github.com/minio/mc commit 77f82e18): the fields that the client always prints.
LISTING_ROW = {"status": "success", "type": "file", "lastModified": "2026-12-05T00:00:00Z", "size": 2, "key": "synthetic.json", "etag": "e"}


class ClosedReplyTest(unittest.TestCase):
    """Lead rule C10 (a), closed schemas (round 16): every parser accepts only the field set of its reply kind, from the pinned client's own message types
    (github.com/minio/mc commit 77f82e18: ``userMessage``, ``userPolicyMessage``, ``groupMessage``, ``contentMessage``). An unknown or extra field, success
    beside an error, or a status-only row where a whole row is expected is a parse failure, so the fixed refusal comes before any dependent write.

    Failure modes: a listing row of a status alone signs in and a password is published; an inventory row that holds an error beside its success lets an
    account be created; the audit identity's own read that names another policy confirms its sign-in; an answer with an added field is read as whole."""

    def test_a_status_only_listing_row_is_no_sign_in_and_publishes_nothing(self) -> None:
        world = deployed(airbyte=True)
        world.marker.exists = False
        world.bao.stored = None
        world.server.users[USER]["password"] = OTHER_VALUE

        def reply(call: Any) -> Any:
            return bootstrap.Result(0, '{"status":"success"}\n') if call.kind == "sign_in" else world.server(call)

        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(runner=reply)
        self.assertIn("the project user", caught.exception.notice or "")
        self.assertEqual((False, []), (world.marker.exists, world.bao.written))

    def test_a_listing_row_is_whole_only_in_its_own_field_set(self) -> None:
        optional = {"url": "u", "versionId": "v", "versionOrdinal": 1, "versionIndex": 1, "isDeleteMarker": False, "storageClass": "STANDARD"}
        for label, row, whole in (
            ("control: the printed fields", LISTING_ROW, True),
            ("control: with the fields that the client may add", LISTING_ROW | optional | {"metadata": {}, "tags": {}}, True),
            ("a status alone", {"status": "success"}, False),
            ("a field missing", {key: value for key, value in LISTING_ROW.items() if key != "etag"}, False),
            ("an error beside the success", LISTING_ROW | {"error": {"message": "m"}}, False),
            ("an unknown field", LISTING_ROW | {"synthetic": 1}, False),
            ("a size that is text", LISTING_ROW | {"size": "2"}, False),
        ):
            with self.subTest(label):
                self.assertIs(whole, bootstrap.parse_listing(bootstrap.Result(0, json.dumps(row) + "\n")))

    def test_the_audit_identitys_own_read_must_name_exactly_its_policy(self) -> None:
        seen: list[Any] = []
        for held in ("synthetic-unexpected-policy", "", f"{AUDIT_POLICY},synthetic-unexpected-policy"):
            with self.subTest(held=held):
                world = deployed(airbyte=True)
                world.marker.exists = False
                world.audit_bao.stored = None

                def reply(call: Any, world: World = world, held: str = held) -> Any:
                    if call.kind == "audit_user" and call.arguments == (AUDIT_USER, AUDIT_USER):
                        seen.append((call.kind, call.arguments))
                        return printed_as(user_body({"status": "enabled", "policyName": held}) + "\n200")
                    return world.server(call)

                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run(runner=reply)
                self.assertIn("the audit user", caught.exception.notice or "")
                self.assertEqual((False, []), (world.marker.exists, world.audit_bao.written))
                self.assertIn(("audit_user", (AUDIT_USER, AUDIT_USER)), [(call.kind, call.arguments) for call in world.server.calls] + seen)
        world = deployed(airbyte=True)
        world.marker.exists = False
        world.audit_bao.stored = None
        answered: list[Any] = []

        def exact(call: Any) -> Any:
            if call.kind == "audit_user" and call.arguments == (AUDIT_USER, AUDIT_USER):
                answered.append((call.kind, call.arguments))
                return printed_as(user_body({"status": "enabled", "policyName": AUDIT_POLICY}) + "\n200")
            return world.server(call)

        world.run(runner=exact)
        self.assertEqual((True, [("audit_user", (AUDIT_USER, AUDIT_USER))]), (world.marker.exists, answered[:1]), "control: its exact policy signs in")

    def test_an_inventory_row_with_success_and_an_error_stops_before_any_create(self) -> None:
        world = World(airbyte=True)
        world.server.users["synthetic-existing"] = {"status": "enabled", "policies": [], "groups": [], "password": OTHER_VALUE}

        def reply(call: Any) -> Any:
            answer = world.server(call)
            if (call.kind, call.arguments) == ("read", ("admin", "user", "list", "aistor")) and not world.server.writes():
                (line,) = answer.output.splitlines()
                return bootstrap.Result(0, json.dumps(json.loads(line) | {"error": {"message": "synthetic inventory incomplete"}}) + "\n")
            return answer

        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(runner=reply)
        self.assertIn("the project user", caught.exception.notice or "")
        self.assertEqual([], world.server.writes())

    def test_each_answer_is_whole_only_in_its_own_field_set(self) -> None:
        user = {"status": "success", "accessKey": "u", "policyName": "p", "userStatus": "enabled", "memberOf": [{"name": GROUP, "policies": ["p"]}]}
        user["updatedAt"] = READ_TIME
        policy: dict[str, Any] = {
            "status": "success",
            "policy": "p",
            "isGroup": False,
            "policyInfo": {"PolicyName": "p", "Policy": {}, "CreateDate": "d", "UpdateDate": "d"},
        }
        group = {"status": "success", "groupName": "g", "groupStatus": "enabled", "groupPolicy": "readwrite", "members": ["a"]}
        user_row = {"status": "success", "accessKey": "u", "policyName": "p", "userStatus": "enabled", "updatedAt": NO_TIME}
        policy_row = {"status": "success", "policy": "p", "policyInfo": EMPTY_POLICY, "isGroup": False}

        def lines(*rows: dict[str, Any]) -> Any:
            return bootstrap.Result(0, "".join(json.dumps(row) + "\n" for row in rows))

        controls: list[tuple[str, Callable[[], Any]]] = [
            ("user info", lambda: bootstrap.parse_user_info(json.dumps(user), "u")),
            ("user info with its authentication", lambda: bootstrap.parse_user_info(json.dumps(user | {"authentication": "builtin"}), "u")),
            ("policy info", lambda: bootstrap.parse_policy_info(bootstrap.Result(0, json.dumps(policy)), {}, "p")),
            ("group info", lambda: bootstrap.parse_group_info(bootstrap.Result(0, json.dumps(group)), "g")),
            ("user list", lambda: bootstrap.parse_list(lines(user_row), "user", ())),
            ("policy list", lambda: bootstrap.parse_list(lines(policy_row, policy_row | {"policy": "q"}), "policy", ())),
        ]
        for label, call in controls:
            with self.subTest(label):
                call()
        refused: list[tuple[str, Callable[[], Any]]] = [
            ("user info with an unknown field", lambda: bootstrap.parse_user_info(json.dumps(user | {"synthetic": 1}), "u")),
            ("user info with an error beside it", lambda: bootstrap.parse_user_info(json.dumps(user | {"error": {}}), "u")),
            ("user info with a secret key", lambda: bootstrap.parse_user_info(json.dumps(user | {"secretKey": "k"}), "u")),
            ("a group entry with an unknown field", lambda: bootstrap.parse_user_info(json.dumps(user | {"memberOf": [{"name": GROUP, "x": 1}]}), "u")),
            ("policy info with an unknown field", lambda: bootstrap.parse_policy_info(bootstrap.Result(0, json.dumps(policy | {"x": 1})), {}, "p")),
            (
                "policy info whose info holds an unknown field",
                lambda: bootstrap.parse_policy_info(bootstrap.Result(0, json.dumps(policy | {"policyInfo": policy["policyInfo"] | {"x": 1}})), {}, "p"),
            ),
            ("group info with an unknown field", lambda: bootstrap.parse_group_info(bootstrap.Result(0, json.dumps(group | {"x": 1})), "g")),
            ("group info with an error beside it", lambda: bootstrap.parse_group_info(bootstrap.Result(0, json.dumps(group | {"error": {}})), "g")),
            ("a user row with an error beside it", lambda: bootstrap.parse_list(lines(user_row | {"error": {}}), "user", ())),
            ("a user row of a status alone", lambda: bootstrap.parse_list(lines({"status": "success"}), "user", ())),
            ("a user row with an unknown field", lambda: bootstrap.parse_list(lines(user_row | {"x": 1}), "user", ())),
            ("a policy row with an unknown field", lambda: bootstrap.parse_list(lines(policy_row | {"x": 1}), "policy", ())),
            ("a policy row with an error beside it", lambda: bootstrap.parse_list(lines(policy_row | {"error": {}}), "policy", ())),
            (
                "a policy row whose info holds an unknown field",
                lambda: bootstrap.parse_list(lines(policy_row | {"policyInfo": EMPTY_POLICY | {"x": 1}}), "policy", ()),
            ),
        ]
        for label, call in refused:
            with self.subTest(label), self.assertRaises(bootstrap.BootstrapError):
                call()

    def test_an_error_answer_with_another_field_holds_no_code(self) -> None:
        error: dict[str, Any] = json.loads(mc_error(bootstrap.NO_SUCH_USER))
        self.assertEqual(bootstrap.NO_SUCH_USER, bootstrap.error_code(bootstrap.Result(1, json.dumps(error))), "control: the client's error answer")
        self.assertIsNone(bootstrap.parse_json_error(bootstrap.Result(1, json.dumps(error | {"accessKey": "u"}))))
        self.assertIsNone(bootstrap.parse_json_error(bootstrap.Result(1, json.dumps(error | {"error": error["error"] | {"synthetic": 1}}))))
        cause = error["error"]["cause"] | {"synthetic": 1}
        self.assertIsNone(bootstrap.parse_json_error(bootstrap.Result(1, json.dumps(error | {"error": error["error"] | {"cause": cause}}))))


class SetupReplyRound17Test(unittest.TestCase):
    """Slice 4b round 17 (Sol's findings H1, M1 and M2 on 2d24b4ed): a reply with a part that it does not have, or a state that only a later account's read
    shows, stops the step before the write that would follow from it.

    Failure modes: an S3 error with an unknown element signs the Airbyte account in, so its password is published and the first bootstrap is ended; a
    first bootstrap writes the project and audit accounts and then refuses an Airbyte user that was already there; a list row with a status of another
    type, a create answered with success beside an error, or an error answer with an unknown field lets the next write follow; two copies of one policy
    name read as one grant."""

    def refuses(self, world: World, runner: Any, label: str) -> None:
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(runner=runner)
        self.assertIn(label, caught.exception.notice or "")

    def test_an_s3_error_with_an_unknown_element_is_no_sign_in_and_publishes_nothing(self) -> None:
        world = deployed(airbyte=True)
        world.marker.exists = False
        world.airbyte_bao.stored = None
        world.server.users[AIRBYTE_USER]["password"] = OTHER_VALUE

        def reply(call: Any) -> Any:
            if call.kind == "location":
                answer = xml_error("NoSuchBucket", 404, BUCKET)
                return bootstrap.Result(0, answer.output.replace("</Error>", "<SyntheticUnexpected/></Error>"))
            return world.server(call)

        self.refuses(world, reply, "the airbyte user")
        self.assertEqual((False, []), (world.marker.exists, world.airbyte_bao.written))

    def test_a_later_orphan_account_stops_a_first_bootstrap_before_any_account_write(self) -> None:
        for orphan in ("user", "policy"):
            with self.subTest(orphan=orphan):
                world = World(airbyte=True)
                if orphan == "user":
                    world.server.users[AIRBYTE_USER] = {"status": "enabled", "policies": [], "groups": [], "password": OTHER_VALUE}
                else:
                    world.server.policies[AIRBYTE_POLICY] = {"Version": "2012-10-17", "Statement": []}
                self.refuses(world, world.server, "Airbyte")
                self.assertEqual((False, []), (world.marker.exists, world.server.writes()))

    def test_every_proposed_user_and_policy_is_read_absent_by_name_and_in_a_list_before_the_first_write(self) -> None:
        world = World(airbyte=True)
        world.run()
        first = next(index for index, call in enumerate(world.server.calls) if world.server.is_write(call))
        reads = [call.arguments for call in world.server.calls[:first] if call.kind == "read"]
        for kind, names in (("user", (USER, AUDIT_USER, AIRBYTE_USER)), ("policy", (POLICY, AUDIT_POLICY, AIRBYTE_POLICY))):
            for name in names:
                with self.subTest(name=name):
                    by_name = ("admin", kind, "info", "aistor", name)
                    self.assertIn(by_name, reads)
                    self.assertIn(("admin", kind, "list", "aistor"), reads[reads.index(by_name) + 1 :])

    def test_a_user_list_row_with_a_status_of_another_type_stops_before_any_write(self) -> None:
        world = World(airbyte=True)
        world.server.users["synthetic-existing"] = {"status": "enabled", "policies": [], "groups": [], "password": OTHER_VALUE}

        def reply(call: Any) -> Any:
            answer = world.server(call)
            if (call.kind, call.arguments) == ("read", ("admin", "user", "list", "aistor")) and not world.server.writes():
                return bootstrap.Result(0, json.dumps(json.loads(answer.output) | {"userStatus": []}) + "\n")
            return answer

        self.refuses(world, reply, "the project user")
        self.assertEqual([], world.server.writes())

    def test_a_create_answered_with_success_beside_an_error_stops_before_the_next_write(self) -> None:
        for kind, expected in (("policy_create", ["policy_create"]), ("user_add", ["policy_create", "user_add"])):
            with self.subTest(kind=kind):
                world = World(airbyte=True)

                def reply(call: Any, world: World = world, kind: str = kind) -> Any:
                    answer = world.server(call)
                    if call.kind == kind:
                        return bootstrap.Result(0, json.dumps({"status": "success", "error": {"message": "synthetic"}}) + "\n")
                    return answer

                self.refuses(world, reply, "the project user")
                self.assertEqual(expected, world.server.writes())

    def test_an_absence_error_with_an_unknown_field_creates_nothing(self) -> None:
        world = World(airbyte=True)

        def reply(call: Any) -> Any:
            answer = world.server(call)
            if (call.kind, call.arguments) == ("read", ("admin", "user", "info", "aistor", USER)) and answer.status != 0:
                payload = json.loads(answer.output)
                payload["error"]["cause"]["error"]["syntheticUnexpected"] = 1
                return bootstrap.Result(answer.status, json.dumps(payload))
            return answer

        self.refuses(world, reply, "the project user")
        self.assertEqual([], world.server.writes())

    def test_two_copies_of_one_policy_name_are_not_one_grant(self) -> None:
        world = deployed(airbyte=True)
        world.server.users[USER]["policies"] = [POLICY, POLICY]
        with self.assertRaises(bootstrap.BootstrapError):
            world.run()

    def test_a_write_answered_for_another_account_policy_group_or_password_is_not_done_and_nothing_follows_it(self) -> None:
        def repaired(status: str) -> World:
            world = deployed(airbyte=True)
            world.server.users[USER].update(status=status, policies=[])
            return world.settle()

        for label, words, name, value, repair in (
            ("the policy create", ("policy_create",), "policy", "synthetic-other", ""),
            ("the policy create of a group", ("policy_create",), "isGroup", True, ""),
            ("the user add of another user", ("user_add",), "accessKey", "synthetic-other", ""),
            ("the user add of another password", ("user_add",), "secretKey", OTHER_VALUE, ""),
            ("the attach to another user", ("read", "attach"), "user", "synthetic-other", ""),
            ("the attach of another policy", ("read", "attach"), "policiesAttached", ["synthetic-other"], ""),
            ("the enable of another user", ("read", "enable"), "accessKey", "synthetic-other", "disabled"),
        ):
            with self.subTest(label):
                world = repaired(repair) if repair else World(airbyte=True)
                sent: list[int] = []

                def reply(call: Any, world: World = world, words: tuple[str, ...] = words, name: str = name, value: Any = value, sent: list[int] = sent) -> Any:
                    answer = world.server(call)
                    matches = call.kind == words[0] and (len(words) == 1 or call.arguments[2] == words[1])
                    if not sent and matches and world.server.is_write(call):
                        sent.append(len(world.server.writes()))
                        return bootstrap.Result(0, json.dumps(json.loads(answer.output) | {name: value}) + "\n")
                    return answer

                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    world.run(repair=bool(repair), runner=reply)
                self.assertIsNotNone(caught.exception.notice)
                self.assertEqual(sent, [len(world.server.writes())], "no write follows")

    def test_a_repair_sets_no_password_on_a_user_that_a_stale_read_calls_absent(self) -> None:
        world = deployed(airbyte=True)
        world.server.users[USER]["password"] = OTHER_VALUE
        reads: list[int] = []

        def reply(call: Any) -> Any:
            if (call.kind, call.arguments) == ("read", ("admin", "user", "info", "aistor", USER)):
                reads.append(1)
                if len(reads) == 2:
                    return bootstrap.Result(1, NO_SUCH_USER)
            return world.server(call)

        with self.assertRaises(bootstrap.BootstrapError):
            world.run(repair=True, runner=reply)
        self.assertEqual((OTHER_VALUE, []), (world.server.users[USER]["password"], world.server.writes()))

    def test_a_raw_read_names_an_absent_user_only_at_the_status_of_that_code(self) -> None:
        for status, absent in ((404, True), (403, False), (500, False)):
            with self.subTest(status=status):
                answer = bootstrap.audit_user_info(lambda call, status=status: raw_error(bootstrap.NO_SUCH_USER, status), AUDIT_USER, AUDIT_VALUE, USER)
                self.assertIs(absent, bootstrap.is_absent(answer, bootstrap.NO_SUCH_USER))

    def test_a_policy_read_that_calls_the_policy_a_groups_is_not_that_policy(self) -> None:
        reply = {"status": "success", "policy": "p", "isGroup": False, "policyInfo": {"PolicyName": "p", "Policy": {}}}
        self.assertIs(True, bootstrap.parse_policy_info(bootstrap.Result(0, json.dumps(reply)), {}, "p"), "control")
        with self.assertRaises(bootstrap.BootstrapError):
            bootstrap.parse_policy_info(bootstrap.Result(0, json.dumps(reply | {"isGroup": True})), {}, "p")


# The exit statuses of a call that did not end as the client ends a refusal (1): a deadline (124), a usage error, a killed call and a signal.
CUT_EXITS = (124, 2, 137, -9)


class ExitStatusOfALookupTest(unittest.TestCase):
    """Slice 4b round 18 (H1): the client's own failure exits with status 1. A call that ended any other way gave no whole answer, whatever error code its
    output holds, so it proves no absence and no refusal.

    Failure modes: a group read that was cut off with NoSuchGroup in its output counts as left, so a repair enables a user that is still in the group and
    clears the group record; a user or a policy read that was cut off counts as absent, so the step creates over it; a sign-in that was cut off counts as
    refused, so a repair sets the user's password."""

    def assert_nothing_written(self, world: World) -> None:
        self.assertEqual([], world.server.writes())
        self.assertEqual((0, [], []), (world.marker.writes, world.bao.written, world.audit_bao.written))

    def test_a_group_read_that_was_cut_off_keeps_the_user_disabled_and_the_group_record_in_a_repair(self) -> None:
        for user in (USER, AUDIT_USER):
            for status in (*CUT_EXITS, 1):
                with self.subTest(user=user, status=status):
                    world = deployed()
                    world.server.users[user]["status"] = "disabled"
                    world.server.users[user]["groups"] = ["admins"]
                    world.marker.keep_groups(user, ["admins"])
                    world.server.omits_groups = True
                    world.server.group_answer = bootstrap.Result(status, NO_SUCH_GROUP)
                    if status == 1:
                        world.run(repair=True)
                        self.assertEqual(("enabled", {}), (world.server.users[user]["status"], world.marker.recorded), "control: the group is gone")
                        continue
                    with self.assertRaises(bootstrap.GroupRefusal):
                        world.run(repair=True)
                    self.assertEqual(("disabled", {user: ["admins"]}), (world.server.users[user]["status"], world.marker.recorded))
                    self.assert_nothing_written(world)

    def test_a_user_or_policy_read_that_was_cut_off_is_no_absence_and_nothing_is_written(self) -> None:
        reads = ((("admin", "user", "info"), NO_SUCH_USER), (("admin", "policy", "info"), NO_SUCH_POLICY))
        for words, answer in reads:
            for status in CUT_EXITS:
                for repair in (False, True):
                    with self.subTest(read=words[1], status=status, repair=repair):
                        world = World()

                        def runner(call: Any, world: World = world, words: Any = words, answer: str = answer, status: int = status) -> Any:
                            reply = world.server(call)
                            if call.kind == "read" and call.arguments[:3] == words and reply.status == 1:
                                return bootstrap.Result(status, answer)
                            return reply

                        with self.assertRaises(bootstrap.BootstrapError):
                            world.run(repair=repair, runner=runner)
                        self.assert_nothing_written(world)

    def test_a_sign_in_that_was_cut_off_is_no_refusal_and_no_password_is_set(self) -> None:
        for status in CUT_EXITS:
            with self.subTest(status=status):
                world = deployed()
                world.server.sign_in_answer = bootstrap.Result(status, mc_error("SignatureDoesNotMatch", "m"))
                with self.assertRaises(bootstrap.BootstrapError):
                    world.run(repair=True)
                self.assert_nothing_written(world)


HOST_ERROR = "Error response from daemon: synthetic exec status read failed\n"
# The replies that the client could give with its own failure status, which Compose gives too: each absence and the refusal of a sign-in.
EXIT_ONE_REPLIES = (NO_SUCH_USER, NO_SUCH_POLICY, NO_SUCH_GROUP, mc_error("SignatureDoesNotMatch", "m"))


def through_compose(world: World, fault: Callable[[Any, Any], tuple[int, str | bytes, str] | None] = lambda *_: None) -> Callable[[Any], Any]:
    """The module's own runner over the stand-in server: Ansible's command runner gives an exit status, standard output and standard error, and ``fault``
    replaces what it gives for a call, from the call and the server's reply."""

    def run_command(arguments: list[str], *, data: str | None, **_: Any) -> tuple[int, bytes, bytes]:
        script_at = arguments.index("-c") + 1
        kind = next(name for name, script in bootstrap.SCRIPTS.items() if script == arguments[script_at])
        call = bootstrap.Call(kind, tuple(arguments[script_at + 2 :]), data)
        reply = world.server(call)
        status, output, errors = fault(call, reply) or (reply.status, reply.raw or reply.output, "")
        return status, output if isinstance(output, bytes) else output.encode(), errors.encode()

    runner: Callable[[Any], Any] = bootstrap.module_runner(SimpleNamespace(run_command=run_command), COMPOSE, "aistor")
    return runner


def kept(world: World) -> tuple[Any, ...]:
    """What the step keeps outside AIStor: the writes to OpenBao, the marker's writes and the group record."""
    bao = tuple(len(entry.written) for entry in (world.bao, world.audit_bao, world.airbyte_bao))
    return bao, world.marker.writes, dict(world.marker.recorded)


class ComposeErrorTest(unittest.TestCase):
    """Slice 4b round 19: the client runs through ``docker compose exec``, and Compose's own failure exits with status 1, the client's own. A call for which
    standard error holds anything gave no answer that the step can use.

    Failure modes: Compose fails with NoSuchGroup on standard output, so a repair enables a user that is still in the group; it fails with a refused sign-in
    there, so a repair sets the password of a user that signs in and publishes it; any other lookup, sign-in or write goes on to the next write; the text of
    standard error reaches a message."""

    def test_a_group_read_that_compose_reports_an_error_for_keeps_the_user_disabled_in_a_repair(self) -> None:
        for user in (USER, AUDIT_USER):
            with self.subTest(user=user):
                world = deployed()
                world.server.users[user].update({"status": "disabled", "groups": ["admins"]})
                world.server.known_groups.add("admins")
                world.server.omits_groups = True
                world.marker.keep_groups(user, ["admins"])

                def fault(call: Any, _: Any) -> tuple[int, str, str] | None:
                    return (1, NO_SUCH_GROUP, HOST_ERROR) if call.arguments[:3] == ("admin", "group", "info") else None

                with self.assertRaises(bootstrap.GroupRefusal):
                    world.run(repair=True, runner=through_compose(world, fault))
                self.assertEqual(("disabled", []), (world.server.users[user]["status"], world.server.writes()))
                self.assertEqual({user: ["admins"]}, world.marker.recorded)

    def test_a_sign_in_that_compose_reports_an_error_for_sets_and_publishes_no_password(self) -> None:
        world = deployed()

        def fault(call: Any, _: Any) -> tuple[int, str, str] | None:
            return (1, mc_error("SignatureDoesNotMatch", "m"), HOST_ERROR) if call.kind == "sign_in" else None

        with self.assertRaises(bootstrap.BootstrapError):
            world.run(repair=True, password=OTHER_VALUE, runner=through_compose(world, fault))
        self.assertEqual(([], PROJECT_VALUE), (world.server.writes(), world.server.users[USER]["password"]))
        self.assertEqual(((0, 0, 0), 0, {}), kept(world))

    def test_each_call_of_each_kind_of_run_that_compose_reports_an_error_for_is_the_last_call_and_nothing_more_is_kept(self) -> None:
        seen_kinds: set[str] = set()
        for scenario in SCENARIOS:
            repair = scenario.startswith("repair")
            counted = scenario_world(scenario)
            counted.run(repair=repair, runner=through_compose(counted))
            self.assertTrue(counted.server.calls, "control: the run calls the client when standard error is empty")
            for index, target in enumerate(counted.server.calls):
                seen_kinds.add(target.kind)
                for body in (None, *EXIT_ONE_REPLIES):
                    with self.subTest(scenario=scenario, index=index, kind=target.kind, words=target.arguments[:3], body=body):
                        self.stops_at(scenario_world(scenario), repair, index, body)
        self.assertEqual(set(bootstrap.SCRIPTS), seen_kinds, "the runs make every kind of call of the module")

    def stops_at(self, world: World, repair: bool, index: int, body: str | None) -> None:
        before: list[tuple[Any, ...]] = []

        def fault(_: Any, reply: Any) -> tuple[int, str | bytes, str] | None:
            if len(world.server.calls) != index + 1:
                return None
            before.append(kept(world))
            return (reply.status, reply.raw or reply.output, HOST_ERROR) if body is None else (1, body, HOST_ERROR)

        with self.assertRaises(bootstrap.BootstrapError) as caught:
            world.run(repair=repair, runner=through_compose(world, fault))
        self.assertEqual(index + 1, len(world.server.calls))
        self.assertEqual(before, [kept(world)])
        self.assertIsNotNone(caught.exception.notice)
        self.assertNotIn("synthetic exec status", f"{caught.exception} {caught.exception.notice}")


class RealAnswerTest(unittest.TestCase):
    """The live deploy stopped at the first answer of the real client, which held a field that no form declared. Every form of ``REPLIES`` that the run
    against the pinned image holds takes that run's answer (``REAL``), and each parser reads from it what the server said."""

    def test_every_form_that_the_run_holds_has_its_real_answer_and_takes_it_whole(self) -> None:
        self.assertEqual(set(bootstrap.REPLIES) - NOT_IN_EVIDENCE, {form for form, _, _ in REAL.values()})
        for name, (form, _, _) in REAL.items():
            for document in real_documents(name):
                with self.subTest(name):
                    if form == "aistor.s3_error":
                        self.assertEqual("AccessDenied", bootstrap.accepted_xml("Error", bootstrap.REPLIES[form], document)["Code"])
                    else:
                        self.assertIsInstance(bootstrap.accepted_json(bootstrap.REPLIES[form], document), dict)

    def test_the_reads_give_the_status_the_policies_and_the_groups_that_the_server_printed(self) -> None:
        expected = {
            "user new": ("enabled", [], []),
            "user disabled with policies and a group": ("disabled", [POLICY, "readonly"], [REAL_GROUP]),
            "user in a group": ("enabled", [], [REAL_GROUP]),
            "user with its policy": ("enabled", [POLICY], []),
        }
        for name, found in expected.items():
            with self.subTest(name):
                self.assertEqual(found, bootstrap.parse_user_info(real(name).output, USER))
        self.assertEqual([AUDIT_USER, USER], bootstrap.parse_list(real("user list"), "user", [USER, AUDIT_USER]))
        policies = bootstrap.parse_list(real("policy list"), "policy", [POLICY, AUDIT_POLICY])
        self.assertLessEqual({POLICY, AUDIT_POLICY, "readonly", "consoleAdmin"}, set(policies))
        self.assertIs(True, bootstrap.parse_policy_info(real("policy"), bootstrap.policy_document(BUCKET), POLICY))
        self.assertEqual([USER], bootstrap.parse_group_info(real("group"), REAL_GROUP))
        self.assertEqual([], bootstrap.parse_group_info(real("group with no member"), REAL_GROUP))

    def test_the_refusals_give_their_codes_and_a_refused_attach_for_a_disabled_user_is_no_absence_of_a_policy_or_group(self) -> None:
        codes = {
            "no such user": bootstrap.NO_SUCH_USER,
            "no such policy": bootstrap.NO_SUCH_POLICY,
            "no such group": bootstrap.NO_SUCH_GROUP,
            "attach refused for a disabled user": bootstrap.NO_SUCH_USER,
            "listing refused": "AccessDenied",
            "bucket refused without a license": "AccessDenied",
        }
        self.assertEqual(codes, {name: bootstrap.error_code(real(name)) for name in codes})
        self.assertIsNone(bootstrap.parse_policy_info(real("no such policy"), bootstrap.policy_document(BUCKET), POLICY))
        for name in ("listing refused", "bucket refused without a license"):
            with self.subTest(name), self.assertRaises(bootstrap.BootstrapError) as caught:
                bootstrap.verdict(real(name), "the project user")
            self.assertIn("AccessDenied", str(caught.exception))

    def test_the_holders_answers_give_the_users_and_the_groups_of_the_policy_that_was_asked_for_and_of_no_other(self) -> None:
        expected = {
            "holders of a policy that nobody holds": ([], []),
            "holders one user": (["user_one"], []),
            "holders two users": (["user_one", "user_two"], []),
            "holders two users and a group": (["user_one", "user_two"], ["group_one"]),
        }
        for name, found in expected.items():
            with self.subTest(name):
                self.assertEqual(found, bootstrap.parse_policy_holders(real(name), "p_one"))
        for name in list(expected)[1:]:
            with self.subTest(name, asked="another policy"), self.assertRaises(bootstrap.BootstrapError):
                bootstrap.parse_policy_holders(real(name), "p_two")

    def test_the_raw_answers_of_the_audit_identity_read_as_the_user_or_as_the_refusal_that_they_are(self) -> None:
        self.assertEqual(("enabled", [], []), bootstrap.parse_user_info(bootstrap.parse_audit_user_info(real("raw user"), USER).output, USER))
        shaped = bootstrap.parse_audit_user_info(real("raw user with its policy"), USER)
        self.assertEqual(("enabled", [POLICY], []), bootstrap.parse_user_info(shaped.output, USER))
        refused = {"raw access denied": ("AccessDenied", False), "raw wrong password": ("SignatureDoesNotMatch", True), "raw disabled": (AUTH_ERROR, True)}
        for name, (code, sign_in_refused) in refused.items():
            with self.subTest(name):
                self.assertEqual(code, bootstrap.error_code(bootstrap.parse_audit_user_info(real(name), USER)))
                self.assertIs(sign_in_refused, bootstrap.parse_audit_refusal(real(name)))
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            bootstrap.parse_location(real("location refused without a license"), BUCKET)
        self.assertIn("AccessDenied", str(caught.exception))

    def test_the_answer_of_each_write_confirms_that_write_and_no_other(self) -> None:
        writes: dict[str, tuple[Callable[..., None], tuple[str, ...], tuple[str, ...]]] = {
            "policy created": (bootstrap.parse_policy_created, (POLICY,), (AUDIT_POLICY,)),
            "user added": (bootstrap.parse_user_added, (USER, PROJECT_VALUE), (USER, AUDIT_VALUE)),
            "user enabled": (bootstrap.parse_user_enabled, (USER,), (AUDIT_USER,)),
            "policy attached": (bootstrap.parse_policy_attached, (POLICY, USER), (AUDIT_POLICY, USER)),
        }
        for name, (parse, sent, other) in writes.items():
            with self.subTest(name):
                self.assertIsNone(parse(real(name), *sent))
                with self.assertRaises(bootstrap.BootstrapError) as caught:
                    parse(real(name), *other)
                self.assertNotIn(PROJECT_VALUE, str(caught.exception))


if __name__ == "__main__":
    unittest.main()

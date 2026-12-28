"""The end-to-end runners' access to AIStor as one workload of the deploy: the words of a one-off that hold exactly what the deploy gives the workload's own
service, the guard that starts no call which could reach another store, AIStor's own answers, and the calls that prove whose session a workload holds.

AIStor has no call that names the caller: its STS documentation lists only the ``AssumeRole`` family
(https://docs.min.io/aistor/developers/security-token-service/), and no code of this project reads an identity from it. So a session is proved by the
grants of ``compose/workload_grants.json``: AIStor lets the workload's own calls through and refuses calls that another workload's grants hold
(``proof_plan``). A session whose grants all lie within the workload's own, and which lists the same prefixes, gives the same answers: the plan names it.
"""

from __future__ import annotations

import importlib.util
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from scripts.ingestion.closed import APPROVED_STORAGE_ENDPOINT
from tests.e2e.run_record import output_lines
from tests.fast.closed_reply import strict_document
from tests.fast.run_registry import listed_versions
from tests.fast.tool_reply import own_failure

ROOT = Path(__file__).resolve().parents[2]
GRANTS_FILE = ROOT / "compose" / "workload_grants.json"
GRANTS_READER = ROOT / "ansible" / "roles" / "compose_stack" / "module_utils" / "aistor_workload_grants.py"
CLIENT_CONFIG = "/etc/workload_access/client_config"
CREDENTIALS_FOLDER = "/run/workload_access"
MODES = ("read", "write", "delete")
RECORDS_INPUT = "records_input"
# The AWS command line's exit when the service answered the request with an error.
SERVICE_ERROR_EXIT = 254
ERROR_START = "An error occurred"
# The MD5 of a text that no call sends. S3 stores an object only when its content has the digest that the request names, so a write with this digest and an
# empty body stores nothing also where a wrong grant lets it through.
OTHER_CONTENT_MD5 = "xE+Bbg/oRpdjtmWNHnX5+w=="
NO_SUCH_VERSION = "00000000-0000-4000-8000-000000000000"
# The options of ``docker run`` that give a container settings, files or a network. The guard reads the first three and refuses every other form.
READ_OPTIONS = ("--env", "--network", "--volume")
OTHER_OPTIONS = re.compile(r"-e.*|-v.*|--(?:env|network|volume|net)=.*|--(?:env-file|mount|net|volumes-from|network-alias|add-host|link)(?:=.*)?")
# A word of the command line that names another endpoint, account or signature than the workload's own.
OVERRIDES = re.compile(r"--(?:endpoint-url|profile|no-sign-request|region|ca-bundle|no-verify-ssl)\b|\bAWS_|\benv\b")
SCRIPT_CALL = re.compile(r"\baws\s+(\S+)")


class StorageRefused(RuntimeError):
    """A one-off's command that is not a call to AIStor with exactly one workload's own access. Nothing was started."""


@dataclass(frozen=True)
class Plan:
    """The calls that prove a workload's session: the prefixes that it must list, the (mode, prefix) calls that AIStor must refuse, and the workloads whose
    session would give the same answers."""

    permitted: tuple[str, ...]
    refused: tuple[tuple[str, str], ...]
    alike: tuple[str, ...]


def workload_grants() -> dict[str, dict[str, list[str]]]:
    """Each deployed workload's prefixes and modes, from the deploy's own file through the deploy's own reader, which refuses any other form."""
    spec = importlib.util.spec_from_file_location("aistor_workload_grants", GRANTS_READER)
    if spec is None or spec.loader is None:
        raise ImportError("the reader of the workload grants cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    grants: dict[str, dict[str, list[str]]] = module.load_grants(GRANTS_FILE.read_text())
    return grants


def access_words(project: str, workload: str) -> list[str]:
    """The ``docker run`` options that give a one-off the storage access of ``workload``'s own service: the network of the deployed Compose project, AIStor's
    address there, no instance metadata, the client configuration and the workload's own credential folder, both read-only."""
    return [
        "--network",
        f"{project}_default",
        "--volume",
        f"{CREDENTIALS_FOLDER}/{workload}:{CREDENTIALS_FOLDER}:ro",
        "--volume",
        f"{CLIENT_CONFIG}:{CLIENT_CONFIG}:ro",
        "--env",
        f"AWS_ENDPOINT_URL_S3={APPROVED_STORAGE_ENDPOINT}",
        "--env",
        f"AWS_CONFIG_FILE={CLIENT_CONFIG}",
        "--env",
        "AWS_EC2_METADATA_DISABLED=true",
    ]


def option_values(words: Sequence[str]) -> list[tuple[str, str]]:
    """Each option of ``READ_OPTIONS`` in ``words`` with its value, in a fixed order."""
    return sorted((word, words[index + 1] if index + 1 < len(words) else "") for index, word in enumerate(words) if word in READ_OPTIONS)


def require_aistor(words: Sequence[str], project: str, workload: str, image: str) -> None:
    """Refuse the finished command of a one-off, before it starts, unless it can reach only AIStor with only ``workload``'s own access: its settings, mounts
    and network are exactly ``access_words``, it runs the AWS command line of ``image`` itself or in one shell script, every call is of ``s3api``, which is
    the service that ``AWS_ENDPOINT_URL_S3`` names the address of, and no word overrides that address or the credentials. The AWS command line sends a call
    with no endpoint to AWS, so a command that is not proved to name AIStor is never sent."""
    if list(words).count(image) != 1:
        raise StorageRefused("a storage call must name its image once")
    at = list(words).index(image)
    options, program = words[:at], words[at + 1 :]
    if option_values(options) != option_values(access_words(project, workload)) or any(OTHER_OPTIONS.fullmatch(word) for word in options):
        raise StorageRefused("a storage call must hold AIStor's address, the project's network and only the workload's own access")
    entry = options[options.index("--entrypoint") + 1] if "--entrypoint" in options[:-1] else "aws"
    services: list[str] = []
    if entry == "aws":
        services = list(program[:1])
    elif entry == "sh" and len(program) == 2 and program[0] == "-c":
        services = SCRIPT_CALL.findall(program[1])
    if set(services) != {"s3api"} or any(OVERRIDES.search(word) for word in program):
        raise StorageRefused("a storage call must be of s3api alone and must not override AIStor's address or the workload's credentials")


def access_denied(error: str, operation: str) -> bool:
    """The error output of the AWS command line holds one error, on one whole line, with the code AccessDenied for this operation: no other code, no other
    operation. The program that runs is the one of the image, release 2.42.1 in each image that these calls use, which writes the error alone. The releases
    since 2.43 write their name and level before it, and a call with a limit of attempts says after the operation how many retries it made: both are read,
    so a newer image needs no setting here."""
    errors = [line for line in (output_lines(error) or []) if ERROR_START in line]
    form = rf"(?:aws: \[ERROR\]: )?An error occurred \(AccessDenied\) when calling the {operation} operation(?: \(reached max retries: \d+\))?: .+"
    return len(errors) == 1 and errors[0].count(ERROR_START) == 1 and re.fullmatch(form, errors[0]) is not None


def refused(code: int, error: str, operation: str) -> bool:
    """Whether AIStor itself refused ``operation``: the exit of a service's error and its whole AccessDenied answer. A lost connection, a missing bucket, a
    bad command and a deadline are no refusal."""
    return own_failure(code, SERVICE_ERROR_EXIT) and access_denied(error, operation)


def listing_page(code: int, text: str, bucket: str, prefix: str, token: str | None) -> tuple[list[str], str | None] | None:
    """One page of a listing of ``prefix`` in ``bucket`` in its whole form, or ``None``: it exited 0 and printed one JSON document, each field once, with its
    newline; the page names exactly that bucket and prefix, and the continuation token that asked for it (none on the first page); its ``KeyCount`` is the
    whole number of the keys of its ``Contents`` (which the store leaves out when there is none), each key under the prefix; its ``IsTruncated`` is true or
    false and it names its next page's token exactly when it is true. Returns the page's keys and that token (``None`` on the last page)."""
    document = strict_document(text) if code == 0 and text.endswith("\n") else None
    if not isinstance(document, dict) or document.get("Name") != bucket or document.get("Prefix") != prefix or document.get("ContinuationToken") != token:
        return None
    count, truncated, following = document.get("KeyCount"), document.get("IsTruncated"), document.get("NextContinuationToken")
    contents = document.get("Contents") if "Contents" in document else []
    if type(count) is not int or type(truncated) is not bool or not isinstance(contents, list) or ("Contents" in document and not contents):
        return None
    keys = [item.get("Key") for item in contents if isinstance(item, dict)]
    if len(keys) != count or len(contents) != count or not all(isinstance(key, str) and key.startswith(prefix) for key in keys):
        return None
    if truncated != (isinstance(following, str) and bool(following)) or (not truncated and "NextContinuationToken" in document):
        return None
    return [str(key) for key in keys], str(following) if truncated else None


def version_page(code: int, text: str, bucket: str, key: str) -> dict[str, bool] | None:
    """The versions of exactly ``key`` from S3's own page of them (``proven_gate.version_listing``), each with whether it is a delete marker, or ``None`` when
    the page is not whole: it exited 0 and printed one JSON document with its newline, which names that bucket and that key as its prefix, says that no page
    follows and gives each version its key and its ID, once (``run_registry.listed_versions``)."""
    document = strict_document(text) if code == 0 and text.endswith("\n") else None
    if not isinstance(document, dict) or document.get("Name") != bucket or document.get("Prefix") != key or document.get("IsTruncated") is not False:
        return None
    return listed_versions(document, key)


def holds(access: Mapping[str, Sequence[str]], mode: str, prefix: str) -> bool:
    """Whether grants let a call of ``mode`` on ``prefix`` through: one of them gives the mode on that prefix or on a prefix above it."""
    return any(mode in modes and (prefix == granted or prefix.startswith(f"{granted}/")) for granted, modes in access.items())


def held_only_by_others(name: str, mode: str, prefix: str, grants: Mapping[str, Mapping[str, Sequence[str]]]) -> bool:
    """Whether a refusal of ``mode`` on ``prefix`` proves something of the session of ``name``: the grants name that workload and do not hold the call for
    it, and they hold it for another workload."""
    return name in grants and not holds(grants[name], mode, prefix) and any(holds(access, mode, prefix) for access in grants.values())


def leaves_a_marker(mode: str, prefix: str) -> bool:
    """Whether a call of ``call_of`` that a wrong grant lets through changes the bucket: only a delete that names a key alone, which adds a delete marker on
    that key. The deploy's policies grant a delete of a version (``s3:DeleteObjectVersion``) on the read copies alone and a delete of a key
    (``s3:DeleteObject``) on the warehouse folders alone, so a delete in a warehouse folder that names a version is refused to every workload, also to the
    folder's own, and its refusal would say nothing of the session."""
    return mode == "delete" and prefix != RECORDS_INPUT


def proof_plan(name: str, grants: Mapping[str, Mapping[str, Sequence[str]]]) -> Plan:
    """The fewest calls, chosen in a fixed order, that prove the session of ``name`` by its grants: one list that they hold, one refused call of each mode
    that they do not hold on a prefix where another workload's do, and then one more call for each workload whose session would still give the same answers.
    The refused delete is of a read copy where it can be, because that call names one version and so has no effect at all. The one workload that may delete
    the read copies has a delete that can leave a marker (``leaves_a_marker``), which its caller registers and settles."""
    own = grants[name]
    listed = sorted(prefix for prefix, modes in own.items() if "read" in modes)
    others = {other: access for other, access in sorted(grants.items()) if other != name}
    wanted = {(mode, prefix) for access in others.values() for prefix, modes in access.items() for mode in modes if not holds(own, mode, prefix)}
    candidates = sorted(wanted, key=lambda call: (MODES.index(call[0]), leaves_a_marker(*call), call[1]))
    permitted = listed[:1]
    asked = [next(call for call in candidates if call[0] == mode) for mode in MODES if any(call[0] == mode for call in candidates)]
    alike = []
    for other, access in others.items():
        if any(not holds(access, "read", prefix) for prefix in permitted) or any(holds(access, *call) for call in asked):
            continue
        call = next((call for call in candidates if holds(access, *call)), None)
        prefix = next((prefix for prefix in listed if not holds(access, "read", prefix)), None)
        if call is not None:
            asked.append(call)
        elif prefix is not None:
            permitted.append(prefix)
        else:
            alike.append(other)
    return Plan(tuple(permitted), tuple(asked), tuple(alike))


def call_of(mode: str, bucket: str, prefix: str, token: str) -> tuple[str, list[str]]:
    """The operation and the AWS command line's words of one call of ``mode`` on ``prefix``. A write and a delete name a key of the run (``token``) that holds
    no object. The write stores nothing (``OTHER_CONTENT_MD5``). The delete of a read copy names one version that does not exist, as the policy of that
    prefix asks, and has no effect. A delete elsewhere names the key alone, because the policies grant no other there, and one that a wrong grant let through
    leaves a delete marker on that key and removes no object (``leaves_a_marker``)."""
    if mode == "read":
        words = ["s3api", "list-objects-v2", "--bucket", bucket, "--prefix", f"{prefix}/", "--max-keys", "1", "--no-paginate", "--output", "json"]
        return "ListObjectsV2", words
    target = ["--bucket", bucket, "--key", f"{prefix}/workload_probe_{token}"]
    if mode == "write":
        return "PutObject", ["s3api", "put-object", *target, "--content-md5", OTHER_CONTENT_MD5]
    return "DeleteObject", ["s3api", "delete-object", *target, *([] if leaves_a_marker(mode, prefix) else ["--version-id", NO_SUCH_VERSION])]

"""The record that every end-to-end run writes under ``runs/``, passing or failing."""

from __future__ import annotations

import contextlib
import errno
import ipaddress
import json
import math
import os
import re
import socket
import sys
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, overload

from scripts.aws_cli import AWS_TIMEOUT_SECONDS
from scripts.infra.host import RELEASE_DEADLINE_SECONDS
from scripts.infra.state_bootstrap import location_names
from scripts.infra.teardown import GONE_DEADLINE_SECONDS
from scripts.infra.terraform_wrapper import APPLY_TIMEOUT_SECONDS, INIT_TIMEOUT_SECONDS, PLAN_TIMEOUT_SECONDS
from scripts.process import CompletedProcess, TimeoutExpired, run_command, timeout_text
from tests.fast import data_cache
from tests.fast.sealed_record import mint_written, sealed_observed

ROOT = Path(__file__).resolve().parents[2]
RUN_PAYLOAD_CLASS = 3
PASSED_END = "the result is verified and its work is pushed to hosted CI"
FAILED_END = "the failure is fixed and the fix is pushed to hosted CI"
BLOCKED_PREFIX = "blocked: "
VERDICT_FILES = ("record.json", "retention.json", "record.json.part", "retention.json.part")
NO_RUN_OBSERVATION = "the run made an observation"
NO_OBSERVATION_SEEN = "no observation was made"
# The development data check of a run (``tests.fast.run_data``) is no observation of the run itself.
ADMIT_CASE = "the development data check"


def proven_absent(path: Path) -> bool:
    """True only when ``path`` is shown not to be there: its look-up says that the name or a part of its path does not exist. A look-up that fails for any other
    reason (a folder that cannot be searched, an input or output error) proves nothing, so the path is not called gone. A name that is there is not absent."""
    try:
        path.lstat()
    except FileNotFoundError, NotADirectoryError:
        return True
    except OSError:
        return False
    return False


def remove_verified(folder: Path, names: tuple[str, ...] = VERDICT_FILES) -> list[str]:
    """Remove those of the files ``names`` of ``folder`` that this run's creation journal holds and that are still there with the identity that they were made
    with (``data_cache.remove_created``), and give back every name that could not be removed or is not proven absent afterwards (``proven_absent``): a removal
    is checked, never assumed, and a check that fails counts as a file that may still be there. A name that holds a file or a link that this run did not make
    (also one that an earlier run of the process made) is left, and given back."""
    failed: set[str] = set()
    for name in names:
        try:
            if data_cache.remove_created(folder / name):
                failed.add(name)
        except OSError, data_cache.DataCacheError:
            failed.add(name)
    return [name for name in names if name in failed or not proven_absent(folder / name)]


class StopRun(Exception):
    """Raised inside the steps of a run to end them early. The run's own cleanup then runs, and only after it the record is closed, so no record is saved
    with its cleanup still pending."""


CREATE_STEP = "scripts.infra.state_bootstrap create"
CREATE_ATTEMPTED = "attempted"
CREATE_NONE = "none"
CREATE_CREATED = "created"
MARGIN_SECONDS = 10 * AWS_TIMEOUT_SECONDS
# The S3 requests of the teardown's data cleanup, each of which can take ``AWS_TIMEOUT_SECONDS`` (a drift check in the fast tests counts them again
# in ``scripts/infra/teardown.py``): the requests that do not depend on the bucket's contents (the listings, the owner checks, the bucket's deletion), and the
# most requests that one object version can cost (a data version is deleted). Terraform's state is a local file, so the destroy writes nothing into the bucket.
S3_FIXED_CALLS = 8
S3_CALLS_PER_VERSION = 1
# The seconds that a command's own bounded steps can take in all, counted from the commands' Terraform calls (a drift check in the fast tests counts them
# again): the wrapper's plan is the init, the workspace check, the plan and two shows; its apply is two shows and the apply; the inventory is the init, the
# workspace check and a show; the teardown's plan is a wrapper plan (its state reads are of the local file); its destroy is a show, the apply, the Tailscale
# release and the waits for the bucket and for the removal checks, and the S3 requests that do not depend on the bucket's contents. The requests for each
# version in the bucket come on top (``command_deadline``).
STEP_SECONDS: dict[tuple[str, str], int] = {
    ("scripts.infra.terraform_wrapper", "plan"): INIT_TIMEOUT_SECONDS + 4 * PLAN_TIMEOUT_SECONDS,
    ("scripts.infra.terraform_wrapper", "apply"): 2 * PLAN_TIMEOUT_SECONDS + APPLY_TIMEOUT_SECONDS,
    ("scripts.infra.inventory", ""): INIT_TIMEOUT_SECONDS + 2 * PLAN_TIMEOUT_SECONDS,
    ("scripts.infra.teardown", "plan"): INIT_TIMEOUT_SECONDS + 4 * PLAN_TIMEOUT_SECONDS,
    ("scripts.infra.teardown", "destroy"): PLAN_TIMEOUT_SECONDS
    + APPLY_TIMEOUT_SECONDS
    + RELEASE_DEADLINE_SECONDS
    + 2 * GONE_DEADLINE_SECONDS
    + S3_FIXED_CALLS * AWS_TIMEOUT_SECONDS,
}


class StepTimedOut(Exception):
    """A step's outer deadline passed. It is not a ``RuntimeError``, so a handler that catches a failed step never takes it for one: a child of the step can
    still run, and what it is changing is not known. The runner records the failed step and closes the record. Whether the binding of its bucket is kept
    depends on the step: the create step's timeout keeps it with no removal tried (``settle_binding``), and each runner that stops its cleanup on any timeout
    says so itself. ``step`` names the step that timed out."""

    step: str = ""


def command_deadline(module: str, arguments: Sequence[str], default: float, versions: int = 0) -> float:
    """The outer deadline of a command that a runner starts: more than the sum of the command's own bounded steps (``STEP_SECONDS``) by ``MARGIN_SECONDS``,
    so the runner never stops a command that is still inside its own deadline. The teardown's destroy also counts the S3 requests of each of the
    ``versions`` object versions that its bucket holds. A command with no Terraform step keeps the runner's ``default``."""
    key = (module, arguments[0] if arguments else "")
    steps = STEP_SECONDS.get(key)
    if steps is None:
        return default
    return steps + MARGIN_SECONDS + (versions * S3_CALLS_PER_VERSION * AWS_TIMEOUT_SECONDS if key == ("scripts.infra.teardown", "destroy") else 0)


def timed_command(step: str, program: str, args: Sequence[str], **options: Any) -> CompletedProcess[str]:
    """``run_command`` whose timeout is a ``StepTimedOut`` that names ``step`` and the deadline and never the arguments, which can hold private names."""
    try:
        return run_command(program, args, keep_newlines=True, **options)
    except TimeoutExpired:
        failure = StepTimedOut(timeout_text(step, options["timeout"]))
        failure.step = step
        raise failure from None


# The one strict JSON read of the runners and their shared helpers (``tests.fast.closed_reply`` reads replies through it): a key twice, a number that
# standard JSON does not have or one out of range is no document. It is here, not in ``closed_reply``, because ``closed_reply`` imports this module.


def no_repeats(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    found = dict(pairs)
    if len(found) != len(pairs):
        raise ValueError("a key twice")
    return found


def not_standard(_: str) -> None:
    raise ValueError("a number that standard JSON does not have")


def finite_number(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("a number too large")
    return value


def whole_number(text: str) -> int:
    value = int(text)
    if not -(2**63) <= value < 2**63:
        raise ValueError("a whole number too large")
    return value


def strict_document(text: str) -> object:
    """The one JSON document of ``text``, or ``None`` when it is not one document of standard JSON with each key once and each number in range: a fraction
    that is finite and a whole number of at most 64 bits, the largest that a table holds."""
    try:
        return json.loads(text, object_pairs_hook=no_repeats, parse_constant=not_standard, parse_float=finite_number, parse_int=whole_number)
    except ValueError, RecursionError:
        return None


def strict_json(text: str) -> Any:
    """The parse of ``parsed`` for a JSON read: the one document of ``text`` (``strict_document``), or a ``ValueError`` for any other text, so the
    read is an ``Unread``. A key twice is never read as its last value."""
    document = strict_document(text)
    if document is None and text.strip() != "null":
        raise ValueError("not one JSON document with each key once")
    return document


def output_lines(output: str) -> list[str] | None:
    """The lines of a program's whole output, or ``None`` when its last line has no newline: the output was cut there, perhaps inside a line, and none of it
    counts. The one rule of the runners' line reads (``tests.fast.closed_reply.read_reply`` takes a reply line only whole too)."""
    return output.split("\n")[:-1] if output.endswith("\n") else None


def whole_line(output: str) -> str:
    """The one line of a reply that is exactly one line ended by its newline, with no carriage return in it, else ``"unreadable"``: a reply cut before its
    newline, one with a second line or one whose line ends in a carriage return is no state that a runner reads (a container's health)."""
    lines = output_lines(output)
    return lines[0] if lines is not None and len(lines) == 1 and "\r" not in lines[0] else "unreadable"


def read_binding(path: Path) -> dict[str, Any] | None:
    """The run binding that a runner's command wrote at ``path``: None only when there is no file, and an empty dict when something is there that cannot be
    read as a JSON object with each key once (a corrupt file, a failed read, a folder), so such a binding is never taken for an absent one."""
    try:
        loaded = strict_document(path.read_text())
    except FileNotFoundError:
        return None
    except OSError, ValueError:
        return {}
    return loaded if isinstance(loaded, dict) else {}


def named_bucket(binding: dict[str, Any] | None) -> str | None:
    """The bucket that a binding, read once with ``read_binding``, names. None when there is no binding: the commands write the binding before they create
    anything, so a finished command that left no file created no bucket. An empty string when there is a binding that names none that can be read: what it
    names is not known."""
    if binding is None:
        return None
    bucket = binding.get("bucket")
    return bucket if isinstance(bucket, str) else ""


def settle_binding(
    binding_path: Path, project_bucket: str, remove: Callable[[str], tuple[str, bool]], *, started: bool, timed_out: StepTimedOut | None = None
) -> tuple[str, bool]:
    """What a runner records as its cleanup when it closes, and whether its recovery binding at ``binding_path`` can be removed.

    The binding is read once, so the bucket and how it was created come from one answer: a second read that fails must never hide what the first one showed.
    The binding goes only when every resource that it names is confirmed gone or was never this run's: nothing was started, a finished create step left no
    binding (the commands write the binding before they create anything), the binding says that this run created nothing (``bucket_creation`` is ``none``:
    the create step refused a bucket that already existed, so no bucket and no object is removed, because none is this run's), or ``remove`` (the runner's
    removal of the bucket named by the binding, returning its text and whether S3 reported the bucket gone) confirmed it. ``remove`` is called only for a
    binding whose ``bucket_creation`` is ``created`` and whose ``bucket_location`` is the Location that the run's own create call answered for that bucket
    (``location_names``): the bucket's creation identity from the create's own reply. Every other path keeps the binding
    and says that resources may remain: a create step that timed out, because a child of it may still be creating the bucket, so no removal is tried; a
    binding whose ``bucket_creation`` is ``attempted``, because the create call was sent and its outcome is not known (it may have timed out and still
    land), so a later answer that S3 has no such bucket proves nothing and no removal is tried; a binding that cannot be read for any reason or names a
    bucket that is no short-lived test bucket of this project; a removal that could not confirm. No path claims that no bucket was created unless it
    confirmed that.
    """
    if not started:
        return "no bucket was created", True
    name = binding_path.name
    binding = read_binding(binding_path)
    named = named_bucket(binding)
    if timed_out is not None and timed_out.step == CREATE_STEP:
        where = f"the binding {name} is kept" if named is not None else "no binding was written"
        return f"the create step timed out and a child of it may still run, so no removal was tried: the test bucket may remain ({where})", False
    if binding is None or named is None:
        return "no bucket was created: the create step finished and wrote no binding", True
    if binding.get("bucket_creation") == CREATE_ATTEMPTED:
        return (
            f"the bucket create was attempted and its outcome is not known, so no removal was tried: the test bucket may remain (the binding {name} is kept)",
            False,
        )
    if not named.startswith(f"{project_bucket}-test-"):
        return f"the binding {name} names no short-lived test bucket that can be read: nothing was removed and resources may remain; binding kept", False
    if binding.get("bucket_creation") == CREATE_NONE:
        return "no bucket was created by this run: the create step refused a bucket that already existed, so no bucket and no object was removed", True
    if binding.get("bucket_creation") != CREATE_CREATED or not location_names(binding.get("bucket_location"), named):
        # The bucket goes only by its creation record: the Location that this run's own create call answered for it (``location_names``). A field that
        # says "created" with no such reply proves nothing, so nothing is removed.
        return (
            f"the binding {name} holds no identity of the bucket from its create call's own reply, so no removal was tried: the test bucket may remain; "
            "binding kept",
            False,
        )
    text, gone = remove(named)
    return (text, True) if gone else (f"{text}; resources may remain; the binding {name} is kept", False)


class Unread:
    """A read that failed. It is never equal to anything, itself included, and it is false, so a failed read is no answer: two failed reads are not
    "unchanged", a failed listing is not "none left" and a failed scan is not "nothing found". ``reason`` holds the exit code or the kind of error and never
    any of the output."""

    __slots__ = ("reason",)

    def __init__(self, reason: str) -> None:
        self.reason = reason

    def __eq__(self, other: object) -> bool:
        return False

    def __hash__(self) -> int:
        return id(self)

    def __bool__(self) -> bool:
        return False

    def __str__(self) -> str:
        return f"unread ({self.reason})"

    __repr__ = __str__


@overload
def parsed(code: int, output: str) -> str | Unread: ...


@overload
def parsed[T](code: int, output: str, parse: Callable[[str], T]) -> T | Unread: ...


def parsed(code: int, output: str, parse: Callable[[str], Any] = str) -> Any:
    """The stripped standard output of a read, through ``parse``, when the command exited 0 and printed something that parses, else an ``Unread``."""
    if code != 0:
        return Unread(f"exit {code}")
    text = output.strip()
    if not text:
        return Unread("empty")
    try:
        return parse(text)
    except (ValueError, KeyError, TypeError, IndexError, StopIteration) as error:
        return Unread(type(error).__name__)


RFC3339 = re.compile(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(\.\d{1,9})?(Z|[+-](\d{2}):(\d{2}))")
CONTAINER_ID = re.compile(r"[0-9a-f]{64}")
NEVER_STARTED_YEAR = 1
OPEN, REFUSED, DROPPED = "open", "refused", "dropped"


def rfc3339_text(text: str) -> str:
    """``text`` itself when it is an RFC 3339 timestamp of a real moment, with up to nine fractional digits and a ``Z`` or an offset, else a ``ValueError``.

    The text is kept, not a ``datetime``, so every fractional digit of Docker's ``StartedAt`` takes part in a comparison. The zero time that Docker prints for
    a container that never started is no start time.
    """
    found = RFC3339.fullmatch(text)
    if found is None:
        raise ValueError("not an RFC 3339 timestamp")
    year, month, day, hour, minute, second = (int(found.group(index)) for index in range(1, 7))
    datetime(year, month, day, hour, minute, second)
    if found.group(9) is not None and (int(found.group(9)) > 23 or int(found.group(10)) > 59):
        raise ValueError("the offset is not a real one")
    if year == NEVER_STARTED_YEAR:
        raise ValueError("the container never started")
    return text


def container_id(text: str) -> str:
    """``text`` itself when it is a full Docker container ID (64 lower case hexadecimal digits), else a ``ValueError``."""
    if CONTAINER_ID.fullmatch(text) is None:
        raise ValueError("not a container ID")
    return text


def tcp_state(address: str, port: int, timeout: float) -> str | Unread:
    """What the TCP connect to ``address`` and ``port`` alone says, whatever a TLS or HTTP exchange would do after it.

    ``OPEN`` when the connect succeeds. ``REFUSED`` for a refusal or a reset (there was no data to reset). ``DROPPED`` when it times out. Any other error, such
    as an unreachable network or host, a name that does not resolve or a permission error, is an ``Unread`` that names the error: it says nothing about the
    port.
    """
    try:
        family, _, _, _, target = socket.getaddrinfo(address, port, 0, socket.SOCK_STREAM, 0, socket.AI_NUMERICHOST)[0]
    except socket.gaierror:
        return Unread("not an address")
    try:
        with socket.socket(family, socket.SOCK_STREAM) as probe:
            probe.settimeout(timeout)
            probe.connect(target)
    except ConnectionRefusedError, ConnectionResetError:
        return REFUSED
    except TimeoutError:
        return DROPPED
    except OSError as error:
        if error.errno == errno.ECONNREFUSED:
            return REFUSED
        return Unread(errno.errorcode.get(error.errno or 0, type(error).__name__))
    return OPEN


LOOPBACK = "127.0.0.1"
LOOPBACK6 = "::1"
# The two inventories of a computer's addresses of both families, from separate sources, for each platform, each a list of commands: on Linux the ``ip``
# listing, and the kernel's own tables of its local IPv4 and IPv6 addresses; on macOS ``ifconfig``, and ``netstat``'s table of the interfaces' IPv4
# addresses. ``netstat`` cuts long IPv6 addresses, so on macOS the IPv6 addresses come from ``ifconfig`` alone.
LINUX_INVENTORIES = ((("ip", "-o", "addr", "show"),), (("cat", "/proc/net/fib_trie"), ("cat", "/proc/net/if_inet6")))
MACOS_INVENTORIES = ((("ifconfig",),), (("netstat", "-in", "-f", "inet"),))
IPV4 = re.compile(r"\d{1,3}(?:\.\d{1,3}){3}")
# A whole row of each listing that names an address: an ``ip -o`` row ends with the address's lifetimes, an ``ifconfig`` row has its netmask (after a
# point-to-point row's peer) or prefix length after the address, a kernel IPv6 row has each of its six fields and a ``netstat`` row its nine.
IP_ROW = re.compile(r"\d+: ([^\s@]+)(?:@\S+)?\s+(inet6?) ([0-9a-f.:]+)/\d+ .*valid_lft \S+ preferred_lft \S+")
IFCONFIG_INET = re.compile(r"\s+inet (\S+)(?: --> \S+)? netmask 0x[0-9a-f]{8}(?: .*)?")
IFCONFIG_INET6 = re.compile(r"\s+inet6 (\S+) prefixlen \d+(?: .*)?")
IF_INET6_ROW = re.compile(r"([0-9a-f]{32}) [0-9a-f]{2,8} [0-9a-f]{2} ([0-9a-f]{2}) [0-9a-f]{2}\s+(\S+)")
LINK_SCOPE = "20"


def address_text(text: str, device: str = "") -> str:
    """One address in one form: an IPv4 address as written, an IPv6 address compressed, and a link-local IPv6 address with its device (``%device``), which
    a connect to it needs. A ``ValueError`` when ``text`` is no address."""
    base, _, scope = text.partition("%")
    address = ipaddress.ip_address(base)
    if address.version == 6 and address.is_link_local:
        return f"{address.compressed}%{scope or device}"
    return address.compressed


def listed_addresses(program: str, text: str) -> set[str] | None:
    """The addresses that one inventory command printed, each read in that command's own form (``address_text``), or ``None`` when the listing is not whole:
    a listing that does not end with its newline, or a row of an address that is not whole (its form above). Rows that name no address are passed over."""
    if not text.endswith("\n"):
        return None
    lines = output_lines(text) or []
    try:
        if program == "ip":
            rows = [IP_ROW.fullmatch(line) for line in lines]
            if not all(rows):
                return None
            return {address_text(row.group(3), row.group(1)) for row in rows if row}
        if program == "ifconfig":
            return ifconfig_addresses(lines)
        if program == "netstat":
            split = [line.split() for line in lines[1:]]
            if any(len(fields) > 3 and IPV4.fullmatch(fields[3]) and len(fields) != 9 for fields in split):
                return None
            return {fields[3] for fields in split if len(fields) > 3 and IPV4.fullmatch(fields[3])}
        if program == "if_inet6":
            matched = [IF_INET6_ROW.fullmatch(line) for line in lines]
            if not all(matched):
                return None
            return {
                address_text(str(ipaddress.IPv6Address(int(row.group(1), 16))), row.group(3) if row.group(2) == LINK_SCOPE else "") for row in matched if row
            }
    except ValueError:
        return None
    # The kernel's table: each leaf line names an address, and the address is the computer's own when a ``/32 host LOCAL`` line follows it.
    found, leaf = set(), ""
    for line in lines:
        named = re.fullmatch(r"\s*\|-- (\d+\.\d+\.\d+\.\d+)", line)
        if named:
            leaf = named.group(1)
        elif leaf and re.fullmatch(r"\s*/32 host LOCAL", line):
            found.add(leaf)
    return found


def ifconfig_addresses(lines: list[str]) -> set[str] | None:
    """The addresses of ``ifconfig``'s listing, each with the device whose block holds it; ``None`` when an address row is not whole."""
    found, device = set(), ""
    for line in lines:
        header = re.match(r"(\S+): flags=", line)
        if header:
            device = header.group(1)
        elif line.lstrip().startswith(("inet ", "inet6 ")):
            row = IFCONFIG_INET.fullmatch(line) or IFCONFIG_INET6.fullmatch(line)
            if row is None:
                return None
            found.add(address_text(row.group(1), device))
    return found


def inventory_text(run: Callable[[list[str]], tuple[int, str]], words: tuple[str, ...]) -> set[str] | None:
    """The addresses that one command lists, or ``None`` when it did not exit 0 or its listing is not whole."""
    try:
        code, text = run(list(words))
    except OSError, TimeoutExpired:
        return None
    program = "if_inet6" if words[-1] == "/proc/net/if_inet6" else words[0]
    return listed_addresses(program, text) if code == 0 else None


def address_inventory(run: Callable[[list[str]], tuple[int, str]], linux: bool) -> list[str] | None:
    """Every IPv4 and IPv6 address of a computer but the loopback ones, read by ``run`` (the exit code and standard output of a command), or ``None`` when
    the two inventories of its platform are no complete answer: each command must exit 0 with a whole listing, each inventory must list the loopback
    addresses, which every complete listing holds, and both must list the same addresses, so an address that one of them leaves out is never left untried.
    On macOS the second inventory lists IPv4 addresses alone, and the IPv6 addresses are the first inventory's."""
    found: list[set[str]] = []
    for commands in LINUX_INVENTORIES if linux else MACOS_INVENTORIES:
        addresses: set[str] = set()
        for words in commands:
            listed = inventory_text(run, words)
            if listed is None:
                return None
            addresses |= listed
        found.append(addresses)
    loopbacks = {LOOPBACK, LOOPBACK6} if linux else {LOOPBACK}
    if not all(loopbacks <= addresses for addresses in found) or LOOPBACK6 not in found[0]:
        return None
    if (found[0] if linux else {item for item in found[0] if "." in item}) != found[1]:
        return None
    return sorted(address for address in found[0] if not address.startswith("127.") and address != LOOPBACK6)


def default_host_port(service_file: Path, container_port: int) -> int:
    """The host port on which a tracked Compose service file publishes ``container_port`` when its setting is not given: the default of its one line
    ``127.0.0.1:${SETTING:-PORT}:CONTAINER_PORT``."""
    found = re.findall(rf"^\s*- 127\.0\.0\.1:\$\{{[A-Z_]+:-(\d+)\}}:{container_port}$", service_file.read_text(), re.MULTILINE)
    if len(found) != 1:
        raise ValueError("the service file publishes the port on no one line of the form 127.0.0.1:${SETTING:-PORT}:PORT")
    return int(found[0])


def only_binding(ports: object, container_port: int, host_port: int) -> bool:
    """Whether a ``docker inspect`` reply of ``.NetworkSettings.Ports`` publishes exactly one binding: ``container_port`` on 127.0.0.1 at ``host_port``. An
    exposed port with no binding (null or an empty list) publishes nothing; a second binding, a repeated one, another address or port, or another port that
    is published, is not the one binding."""
    if not isinstance(ports, dict):
        return False
    published = {key: value for key, value in ports.items() if value not in (None, [])}
    return published == {f"{container_port}/tcp": [{"HostIp": LOOPBACK, "HostPort": str(host_port)}]}


def state_counts(states: dict[str, str | Unread]) -> str:
    """How many of ``states`` are refused, dropped, open and unread, for an observation."""
    unread = sum(isinstance(state, Unread) for state in states.values())
    return ", ".join([*(f"{name}: {list(states.values()).count(name)}" for name in (REFUSED, DROPPED, OPEN)), f"unread: {unread}"])


def all_closed(states: dict[str, str | Unread]) -> bool:
    """True when there is at least one state and each is a refusal or a drop: no connect succeeded and none is unread."""
    return bool(states) and all(state in (REFUSED, DROPPED) for state in states.values())


def remove_scratch(record: Record, scratch: Path) -> bool:
    """Remove the run's scratch folder and record the result as an assertion. Only a folder that the run journaled when it made it, with that identity, is
    removed (``data_cache.remove_created``), with the links that its programs made there; another thing at its name, a link or a file left in its place counts
    as left (``lexists``)."""
    record.require_observation()
    left = data_cache.remove_created(scratch, links=True)
    gone = not left and not os.path.lexists(scratch)
    return record.expect("scratch folder removed", "control", "the scratch folder of the run is gone", f"removed: {gone}", gone)


def cleanup_step(record: Record, case: str, expected: str, label: str, action: Callable[[], bool]) -> bool:
    """Run one clean-up step and record it as an assertion named ``case``. A step that returns False, or raises anything but an interrupt (a command that
    timed out, a failed removal), fails the record with the error's type and never stops the steps after it."""
    record.require_observation()
    try:
        done = action()
        observed = f"{label}: {done}"
    except Exception as error:
        done, observed = False, f"{type(error).__name__} stopped the step: {str(error)[:200]}"
    return record.expect(case, "control", expected, observed, done)


def clean_up(record: Record, steps: Sequence[tuple[str, str, str, Callable[[], bool]]], scratch: Path | None = None) -> str:
    """Run every clean-up step in order, then remove and verify the scratch folder in a ``finally`` path, also when a step is interrupted, and set and
    return the record's clean-up text.

    Each step is ``(case, expected, label, action)``. The text names each step and starts with ``cleanup failed`` and the failed steps when one did not work,
    so a record never reads as clean (or stays ``pending``) after a step that failed or timed out.
    """
    record.require_observation()
    results: list[tuple[str, bool]] = []
    try:
        for case, expected, label, action in steps:
            results.append((case, cleanup_step(record, case, expected, label, action)))
    finally:
        if scratch is not None:
            gone = cleanup_step(record, "scratch folder removed", "the scratch folder of the run is gone", "removed", lambda: _scratch_gone(scratch))
            results.append(("scratch folder removed", gone))
        text = "; ".join(f"{case}: {done}" for case, done in results)
        failed = [case for case, done in results if not done]
        record.cleanup = f"cleanup failed ({', '.join(failed)}): {text}" if failed else text
    return record.cleanup


def _scratch_gone(scratch: Path) -> bool:
    """Remove the folder, only as the run journaled it when it made it (``data_cache.remove_created``), and check it: another thing at its name, a link or a
    file left in its place counts as left (``lexists``)."""
    left = data_cache.remove_created(scratch, links=True)
    return not left and not os.path.lexists(scratch)


def listed_words(code: int, output: str) -> list[str] | Unread:
    """The words of a listing that exited 0, one on each whole line (an empty list when it printed nothing), else an ``Unread``: a listing that failed is not
    an empty one, and one whose last line was cut (a name cut inside a word too), or that holds a blank line or a line of more than one word, is no proved
    read (rule S8)."""
    if code != 0:
        return Unread(f"exit {code}")
    lines = output_lines(output) if output else []
    if lines is None or not all(re.fullmatch(r"\S+", line) for line in lines):
        return Unread("not one word on each whole line")
    return lines


def readable(value: object) -> bool:
    """True when ``value`` is a read that succeeded: not a failure, not empty, and for a table or a collection of reads none of its items is one either."""
    if isinstance(value, dict):
        return bool(value) and all(readable(item) for item in value.values())
    if isinstance(value, (set, frozenset, list, tuple)):
        return bool(value) and all(readable(item) for item in value)
    return not isinstance(value, Unread) and value is not None and value != ""


def unchanged(before: object, after: object) -> bool:
    """True only when both reads succeeded and are equal. A read that failed, on either side or on both, is never "unchanged"."""
    return readable(before) and readable(after) and before == after


@dataclass
class Observation:
    case: str
    step: str
    expected: str
    observed: str
    passed: bool


@dataclass
class Record:
    feature: str
    slug: str
    rerun: str
    mode: str = "full"
    environment: dict[str, str] = field(default_factory=dict)
    revision: str = "no commit"
    tree_sha256: str = ""
    started_utc: str = field(default_factory=lambda: datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"))
    commands: list[str] = field(default_factory=list)
    observations: list[Observation] = field(default_factory=list)
    outcome: str = "blocked"
    limits: list[str] = field(default_factory=list)
    cleanup: str = "pending"
    # The folders that the run left for its owner and the count of the registry names that the report dropped. Only the finalization of a minimal run sets them,
    # from the one report (``tests.fast.run_minimal.leftover_report``); a record that holds anything else is withheld.
    left_for_owner: tuple[str, ...] = ()
    left_dropped: int = 0

    def expect(self, case: str, step: str, expected: str, observed: str, passed: bool) -> bool:
        # A text keeps its type: the shared save tells a sealed value of a sealed run from a free text (``tests.fast.run_data``).
        self.observations.append(Observation(case, step, expected, observed if isinstance(observed, str) else str(observed), passed))
        return passed

    def require_observation(self) -> None:
        """Add a failing observation to a record that holds none of its own (the development data check is not one). Every cleanup and every save calls this
        before it adds observations of its own, so that a run that ended before it saw anything cannot pass on them."""
        if all(item.case == ADMIT_CASE for item in self.observations):
            case, step = mint_written(NO_RUN_OBSERVATION), mint_written("control")
            self.expect(case, step, mint_written("the run made at least one observation before its cleanup and its save"), NO_OBSERVATION_SEEN, False)

    def close_after(self, cleanup: Callable[[], None], log: list[str], *, blocked: str | Callable[[], str] = "") -> int:
        """Run the cleanup, then close the record, also when the cleanup fails or is interrupted.

        A failed cleanup is a failed assertion. An interrupt marks the run blocked, and the interrupt propagates after the record is written. ``blocked`` may be
        a function, read after the cleanup, for a reason that the cleanup itself can set. A function is read again after the record is written: a reason that
        appeared during the write (an interrupt that arrived then) is written into the same folder before the result is printed.
        """
        self.require_observation()
        interrupted = False
        try:
            cleanup()
        except KeyboardInterrupt:
            interrupted = True
            self.cleanup = "cleanup interrupted"
            self.expect("cleanup", "stop", "the cleanup completes", self.cleanup, False)
            raise
        except Exception as error:
            self.cleanup = f"cleanup failed: {type(error).__name__}"
            self.expect("cleanup", "stop", "the cleanup completes", self.cleanup, False)
        finally:

            def reason() -> str:
                return (blocked() if callable(blocked) else blocked) or ("interrupted" if interrupted else "")

            code = self.close(log, blocked=reason(), recheck=reason)
        return code

    def settle(self, blocked: str = "") -> None:
        """Set the outcome from the observations so far: blocked with its reason, else pass when every observation passed, else fail."""
        self.outcome = f"{BLOCKED_PREFIX}{blocked}" if blocked else ("pass" if self.observations and all(item.passed for item in self.observations) else "fail")

    def invalidate(self, folder: Path) -> None:
        """Remove the earlier record, label and part files of ``folder`` and check that they are gone, so that no earlier verdict stays beside a rewrite that
        is stopped. An ``OSError`` is raised when one of them cannot be removed, and, with the fixed text ``data_cache.PRESENT``, when one is there that the run
        did not write: nothing is removed then."""
        if any(data_cache.foreign(folder / name) for name in VERDICT_FILES):
            raise OSError(errno.EEXIST, data_cache.PRESENT)
        left = remove_verified(folder)
        if left:
            raise OSError(f"cannot remove {', '.join(left)}")

    def write_record(self, folder: Path) -> None:
        """Write the retention label and then the record in ``folder`` as they are now. The earlier verdict that this run wrote is removed first
        (``invalidate``), so that a stop between the two files leaves no earlier pass beside the label; one that it did not write is never replaced. Each file
        is made whole under its name by one exclusive link from a part file (``data_cache.publish``), and a part file is removed when its write fails or is
        interrupted. An ``OSError`` is raised at the first file that cannot be written."""
        self.invalidate(folder)
        label = {
            "class": RUN_PAYLOAD_CLASS,
            "purpose": self.feature,
            "created": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "end_condition": PASSED_END if self.outcome == "pass" else FAILED_END,
        }
        for name, document in (("retention.json", label), ("record.json", asdict(self))):
            staged = folder / f"{name}.part"
            try:
                data_cache.write_new(staged, json.dumps(document, indent=2) + "\n")
                data_cache.publish(staged, folder / name)
            except BaseException:
                with contextlib.suppress(OSError, data_cache.DataCacheError):
                    data_cache.remove_created(staged)
                raise

    def discard(self, folder: Path, earlier: str = "pass") -> bool:
        """Remove the record and the label of ``folder``, check that they are gone and say so on the error output; give back whether they are gone. A record
        that cannot be brought to its final verdict must not stay with an earlier pass: when it cannot be removed either, the message says that it stays."""
        left = remove_verified(folder)
        said = (
            f"{self.slug}: the record cannot be written again after a failed print, so there is no record\n"
            if not left
            else f"{self.slug}: the record cannot be written again after a failed print and cannot be removed or checked ({', '.join(left)}): "
            f"it may still say {earlier}\n"
        )
        with contextlib.suppress(OSError, ValueError, AttributeError):
            sys.stderr.write(said)
        return not left

    def report_lines(self, folder: Path | None = None) -> list[str]:
        """The exact lines that ``report`` prints: one for each assertion and, with the record's ``folder``, the line that holds the outcome."""
        lines = [f"{'PASS' if item.passed else 'FAIL'} {item.case} ({item.step}): {item.observed}\n" for item in self.observations]
        return lines if folder is None else [*lines, self.verdict_line(folder)]

    def verdict_line(self, folder: Path) -> str:
        return f"{self.outcome}: record in {folder.relative_to(ROOT)}\n"

    def report(self, folder: Path, rewrite: Callable[[Path], None] | None = None) -> int:
        """Print each assertion and the outcome, flushed, and return the exit code.

        A print or flush that fails (stdout closed, broken or None) is itself a failed assertion. One guarded path then saves the result: ``rewrite`` (this
        record's ``write_record`` when not given) writes the label and the record again in ``folder`` and says fail (or keeps the blocked reason), so a record
        never claims a pass that the run could not print. The earlier record and label are removed first and checked, so that no earlier pass stays beside a
        rewrite that is stopped. When the rewrite fails, the record and the label are removed again, and the removal is checked: when a file
        cannot be removed, the message on the error output says that it stays and may still say the earlier outcome.
        """
        try:
            if sys.stdout is None:
                raise OSError("standard output is closed")
            for line in self.report_lines(folder):
                sys.stdout.write(line)
            sys.stdout.flush()
        except (OSError, ValueError) as error:
            earlier = self.outcome
            blocked = earlier.removeprefix(BLOCKED_PREFIX) if earlier.startswith(BLOCKED_PREFIX) else ""
            # Proven texts, so that a sealed run keeps its record when only its console failed.
            case, step, expected = mint_written("run"), mint_written("output"), mint_written("the result is printed")
            self.expect(case, step, expected, sealed_observed(error=error), False)
            self.settle(blocked)
            try:
                self.invalidate(folder)
                (rewrite or self.write_record)(folder)
            except OSError, ValueError:
                self.discard(folder, earlier)
            return 1
        return 0 if self.outcome == "pass" else 1

    def close(self, log: list[str], *, blocked: str = "", recheck: Callable[[], str] | None = None) -> int:
        """Save the run through the shared save (``tests.fast.run_save.save_run``), in a new folder under ``runs/``: the log first, read back, then the
        retention label, and ``record.json`` last, from the final verdict. Each assertion is printed and the exit code returned.

        ``blocked`` is the reason for a blocked run. ``recheck`` gives a reason that can arrive during the save: it is read again after the record is written,
        so the saved record never says pass for a run that an interrupt reached.
        """
        from tests.fast.run_save import save_run

        def reason() -> str:
            return blocked or (recheck() if recheck is not None else "")

        return save_run(self, log, {}, blocked=reason, runs=ROOT / "runs")

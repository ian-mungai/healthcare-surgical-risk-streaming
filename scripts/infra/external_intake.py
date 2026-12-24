"""Give the host's OpenBao each external secret that is still empty there, from the source that ``.env`` names (``EXTERNAL_SECRETS_SOURCE``).

``compose/external_secrets.txt`` declares each external secret by name, consumer, OpenBao path and form check, never its value. Only a declaration
with an OpenBao path is handled here (``parse_external``). A declaration with the sink word ``file`` has no OpenBao path and its own placement code
reads it (``scripts/infra/tailscale_key.py``). For each one, the launcher asks the host's intake script whether the path is empty. A path that holds a
value is left alone and the source is not touched, so a second run asks for nothing and writes nothing. For an empty path, the value comes from the
source, is checked against its form here, and goes to the script on standard input only (never in an argument, the environment, a file, an output or
an error text). The script writes it when the path is still empty, reads it back and compares it by SHA-256.

The two sources: ``openbao`` reads the value from this computer's local OpenBao (``references/local_machine.md``: the loopback server, the Keychain
item ``openbao-owner-token`` and the secret ``secret/<name>`` with the value in the field ``value``); ``prompt`` asks once on the terminal with no
echo and keeps nothing. Every refusal is a fixed message that names the secret and, at most, the source kind.
"""

from __future__ import annotations

import getpass
import http.client
import importlib.util
import json
import os
import re
import select
import sys
import termios
from collections.abc import Callable, Mapping
from pathlib import Path
from types import ModuleType
from typing import Any
from urllib.parse import urlsplit

from scripts.exact_framing import WholeResponse, whole_reply
from scripts.ingestion.closed import strict_json
from scripts.process import Deadline, TimeoutExpired, run_command
from scripts.project_config import ROOT

HELPER = ROOT / "ansible" / "roles" / "secret_files" / "module_utils" / "external_secrets.py"
LIST_FILE = ROOT / "compose" / "external_secrets.txt"
LOCAL_ADDRESS = "http://127.0.0.1:8200"
KEYCHAIN_ITEM = "openbao-owner-token"
KEYCHAIN_SECONDS = 30
HTTP_SECONDS = 10
PROMPT_POLL_SECONDS = 0.05
LOOPBACK = ("127.0.0.1", "localhost", "::1")
TOKEN_FORM = re.compile(r"[A-Za-z0-9\-._~+/]+=*")
TIMED_OUT = 124
# The status of a session whose script never printed its ready line: no value was read and none was sent.
NOT_READY = 125
GOOD_CODES = ("empty", "present", "written", "unchanged")
MESSAGES = {
    "no_terminal": (
        "external secret {name} is empty in the host's OpenBao and EXTERNAL_SECRETS_SOURCE is prompt, but this command has no "
        "terminal to ask on: run it in a terminal or set EXTERNAL_SECRETS_SOURCE=openbao in .env"
    ),
    "no_answer": "no value was given for external secret {name}",
    "no_hiding": (
        "the terminal cannot hide what is typed for external secret {name}, so nothing was read: run the command in a terminal that hides typing "
        "or set EXTERNAL_SECRETS_SOURCE=openbao in .env"
    ),
    "no_input": "no value was entered for external secret {name}: the input ended or was stopped",
    "no_terminal_to_ask": (
        "this command has no terminal to ask for external secret {name} on: run it in a terminal or set EXTERNAL_SECRETS_SOURCE=openbao in .env"
    ),
    "no_answer_in_time": "no value was entered for external secret {name} in time: the prompt was ended and the terminal's settings were put back",
    "answer_not_text": "the value entered for external secret {name} is not UTF-8 text, so it was not used",
    "bad_form": "the value for external secret {name} is not in the form of its check, so nothing was sent",
    "not_found": (
        "external secret {name} is empty in the host's OpenBao and this computer's OpenBao holds none under that name: store it "
        "there or set EXTERNAL_SECRETS_SOURCE=prompt in .env"
    ),
    "denied": "this computer's OpenBao refused the owner's login when asked for external secret {name}",
    "no_server": ("this computer's OpenBao did not answer when asked for external secret {name}: start it or set EXTERNAL_SECRETS_SOURCE=prompt in .env"),
    "no_keychain": "the owner's OpenBao login is not in the Keychain, so external secret {name} cannot be read from this computer's OpenBao",
    "bad_stored": "this computer's OpenBao holds a value for external secret {name} that is not text or is empty",
    "ssh_timeout": "the intake of external secret {name} did not finish in time; run the command again, which completes the write",
    "no_ready": (
        "the intake script on the host did not say it was ready for external secret {name}, so no value was read or sent: check that the login user may run "
        "it with sudo without a password (the host playbook installs the policy), then run the command again"
    ),
    "ssh_failed": "the intake of external secret {name} could not reach the host (exit status {status})",
    "script_unknown": "the intake script on the host answered with something that this program does not know, for external secret {name}",
    "script_oversized": "the intake script on the host refused the document for external secret {name}: it is larger than the script accepts",
    "script_not_json": "the intake script on the host refused the document for external secret {name}: it is not a JSON object",
    "script_bad_keys": "the intake script on the host refused the document for external secret {name}: it does not hold exactly a name and a value",
    "script_unknown_name": ("the host's copy of the list of external secrets does not declare {name}: the host playbook places the list, so run it first"),
    "script_bad_form": "the intake script on the host refused the value of external secret {name}: it is not in the form of its check",
    "script_stored_bad_form": "the value that the host's OpenBao holds for external secret {name} is not in the form of its check",
    "script_no_login": (
        "the intake script on the host could not log in to its OpenBao to store external secret {name}: the host playbook makes the login, so run it first"
    ),
    "script_not_allowed": (
        "the intake role of the host's OpenBao does not allow external secret {name}: the host playbook writes its policy from the list at every deploy, "
        "so run it first"
    ),
    "script_no_answer": ("the host's OpenBao did not answer the intake script for external secret {name}; run the command again, which completes the write"),
    "script_mismatch": (
        "the host's OpenBao stored another text than the one sent for external secret {name}; a read showed the path empty after the removal, "
        "so run the command again"
    ),
    "script_mismatch_kept": (
        "the host's OpenBao stored another text than the one sent for external secret {name}, and no read showed that the stored version was removed: "
        "remove that path's data in the host's OpenBao, then run the command again"
    ),
    "script_stored_mismatch": (
        "the value that the host's OpenBao holds for external secret {name} does not match the SHA-256 stored beside it, so it is not used: "
        "remove that path's data in the host's OpenBao, then run the command again"
    ),
    "script_cannot_write": "the intake script on the host could not store external secret {name}",
    "written": "external secret {name} is stored in the host's OpenBao",
    "present": "external secret {name} is in the host's OpenBao and unchanged",
}
Source = Callable[[Any], str]
# A source that is given the deadline of its answer and has stopped, and put back what it changed, when the deadline passes or is ended.
TimedSource = Callable[[Any, Deadline], str]
# One session with the host's intake script for the named secret: the document it is given comes from the callable, which the session calls only after the
# script's ready line. The result is the exit status and the script's output.
Session = Callable[[str, Callable[[Deadline], str]], tuple[int, str]]


class IntakeError(RuntimeError):
    """A refusal with a fixed message that names the secret and never a value."""


def helper() -> ModuleType:
    """The shared list module of the role ``secret_files``, loaded by its path: it is the one parser that the launcher, the host script and the module use."""
    spec = importlib.util.spec_from_file_location("external_secrets", HELPER)
    if spec is None or spec.loader is None:
        raise ImportError(str(HELPER))
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("external_secrets", module)
    spec.loader.exec_module(module)
    return module


def declared_secrets(path: Path = LIST_FILE) -> list[Any]:
    try:
        text = path.read_text()
    except OSError, UnicodeDecodeError:
        raise IntakeError("the list of external secrets cannot be read") from None
    try:
        return list(helper().parse_external(text))
    except ValueError as error:
        raise IntakeError(f"the list of external secrets cannot be used: {error}") from None


def write_line(text: str) -> None:
    sys.stdout.write(f"{text}\n")


def open_terminal() -> int:
    """The controlling terminal, opened for reading only: its settings change through it, and the prompt is shown on standard error."""
    return os.open("/dev/tty", os.O_RDONLY | os.O_NOCTTY)


def show_prompt(text: str) -> None:
    sys.stderr.write(text)
    sys.stderr.flush()


def hidden_line(terminal: int, prompt: str, deadline: Deadline, show: Callable[[str], None] = show_prompt) -> bytes | None:
    """One line typed on ``terminal`` with the echo off, as bytes, or None when the deadline passed or was ended first. The terminal's saved settings
    are put back before it returns, also on an error; typing that waited before the prompt is dropped. The settings change at once (TCSANOW) and never
    wait for output to drain, which a paused terminal never does, so nothing here outlasts the deadline."""
    saved = termios.tcgetattr(terminal)
    hidden = list(saved)
    hidden[3] &= ~termios.ECHO
    termios.tcsetattr(terminal, termios.TCSANOW, hidden)
    try:
        termios.tcflush(terminal, termios.TCIFLUSH)
        show(prompt)
        line = b""
        while not line.endswith(b"\n"):
            if deadline.left() <= 0:
                return None
            if not select.select([terminal], [], [], min(deadline.left(), PROMPT_POLL_SECONDS))[0]:
                continue
            chunk = os.read(terminal, 1)
            if not chunk:
                raise EOFError
            line += chunk
        return line
    finally:
        termios.tcsetattr(terminal, termios.TCSANOW, saved)
        show("\n")


def timed_prompt_source(open_terminal: Callable[[], int] = open_terminal, show: Callable[[str], None] = show_prompt) -> TimedSource:
    """A source that asks on the terminal with no echo until the deadline it is given. It keeps nothing: the answer is returned and forgotten. A
    deadline that passes or is ended stops the read and puts the terminal's settings back before the source returns, so no read is left behind."""

    def ask(item: Any, deadline: Deadline) -> str:
        try:
            terminal = open_terminal()
        except OSError:
            raise IntakeError(MESSAGES["no_terminal_to_ask"].format(name=item.name)) from None
        try:
            line = hidden_line(terminal, f"Value of external secret {item.name} (hidden, kept in no file): ", deadline, show)
        except EOFError, OSError, termios.error:
            raise IntakeError(MESSAGES["no_input"].format(name=item.name)) from None
        finally:
            os.close(terminal)
        if line is None:
            raise IntakeError(MESSAGES["no_answer_in_time"].format(name=item.name))
        try:
            answer = line.decode("utf-8").strip()
        except UnicodeDecodeError:
            raise IntakeError(MESSAGES["answer_not_text"].format(name=item.name)) from None
        if not answer:
            raise IntakeError(MESSAGES["no_answer"].format(name=item.name))
        return answer

    return ask


def keychain_token(environment: Mapping[str, str] | None = None) -> str:
    """The owner's login token for this computer's OpenBao, from the login Keychain. The token is never printed. ``environment`` is the environment of the
    ``security`` program, or None for this process's own."""
    try:
        result = run_command(
            "security", ["find-generic-password", "-a", getpass.getuser(), "-s", KEYCHAIN_ITEM, "-w"], env=environment, timeout=KEYCHAIN_SECONDS
        )
    except TimeoutExpired, FileNotFoundError:
        raise IntakeError("no_keychain") from None
    token = result.stdout.strip()
    if result.returncode != 0 or not token:
        raise IntakeError("no_keychain")
    return token


def openbao_source(address: str = LOCAL_ADDRESS, token: Callable[[], str] = keychain_token) -> Source:
    """A source that reads ``secret/<name>`` (field ``value``) from this computer's local OpenBao. The address must be plain HTTP on the loopback interface."""
    parts = urlsplit(address)
    host = parts.hostname or ""
    if parts.scheme != "http" or host not in LOOPBACK:
        raise IntakeError("the address of this computer's OpenBao must be plain HTTP on the loopback interface, so the login never leaves the computer")

    def read(item: Any) -> str:
        name = item.name
        try:
            login = token()
        except IntakeError:
            raise IntakeError(MESSAGES["no_keychain"].format(name=name)) from None
        if TOKEN_FORM.fullmatch(login) is None:
            raise IntakeError(MESSAGES["denied"].format(name=name))
        connection = http.client.HTTPConnection(host, parts.port or 80, timeout=HTTP_SECONDS)
        connection.response_class = WholeResponse
        try:
            connection.request("GET", f"/v1/secret/data/{name}", headers={"X-Vault-Token": login})
            with connection.getresponse() as response:
                status, raw = whole_reply(response)
        except OSError, http.client.HTTPException:
            raise IntakeError(MESSAGES["no_server"].format(name=name)) from None
        finally:
            connection.close()
        if status == 404:
            raise IntakeError(MESSAGES["not_found"].format(name=name))
        if status != 200:
            raise IntakeError(MESSAGES["denied"].format(name=name))
        try:
            value = strict_json(raw.decode("utf-8"))["data"]["data"]["value"]
        except ValueError, KeyError, TypeError:
            value = None
        if not isinstance(value, str) or not value.strip():
            raise IntakeError(MESSAGES["bad_stored"].format(name=name))
        return value.strip()

    return read


def openbao_within(address: str = LOCAL_ADDRESS, token: Callable[[], str] = keychain_token) -> TimedSource:
    """The OpenBao source as a source with a deadline. Its own deadlines (the Keychain and the HTTP request) bound it; the session's deadline ends the session
    if it is later, and the read has no terminal state to put back."""
    read = openbao_source(address, token)

    def within(item: Any, deadline: Deadline) -> str:
        return read(item)

    return within


def reply_code(name: str, reply: tuple[int, str]) -> str:
    """The code of one answer of the host's script: a good code, or a refusal as ``IntakeError`` with its fixed message."""
    status, output = reply
    code = output.strip()
    if status == 0 and code in GOOD_CODES:
        return code
    if status == 3 and f"script_{code}" in MESSAGES:
        raise IntakeError(MESSAGES[f"script_{code}"].format(name=name))
    if status == TIMED_OUT:
        raise IntakeError(MESSAGES["ssh_timeout"].format(name=name))
    if status == NOT_READY:
        raise IntakeError(MESSAGES["no_ready"].format(name=name))
    if status not in (0, 3):
        raise IntakeError(MESSAGES["ssh_failed"].format(name=name, status=status))
    raise IntakeError(MESSAGES["script_unknown"].format(name=name))


def run_intake(declared: list[Any], ask_host: Session, send_value: Session, source: TimedSource, write: Callable[[str], None]) -> None:
    """For each declared secret, in list order: leave a filled path alone, and fill an empty one from the source.

    Both calls are sessions that give the host's script a document only after its ready line. The first asks whether the path is filled and holds no value. The
    second reads the value from the source inside its session, so a sudo that refuses the script, which never says it is ready, leaves the source unread."""
    form_ok = helper().form_ok
    for item in declared:

        def question(deadline: Deadline, item: Any = item) -> str:
            return json.dumps({"name": item.name, "value": None})

        if reply_code(item.name, ask_host(item.name, question)) == "present":
            write(MESSAGES["present"].format(name=item.name))
            continue

        def document(deadline: Deadline, item: Any = item) -> str:
            value = source(item, deadline)
            if not form_ok(item.check, value):
                raise IntakeError(MESSAGES["bad_form"].format(name=item.name))
            return json.dumps({"name": item.name, "value": value})

        code = reply_code(item.name, send_value(item.name, document))
        write(MESSAGES["written" if code == "written" else "present"].format(name=item.name))

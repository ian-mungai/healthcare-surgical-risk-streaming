"""The machine that a live check runs on: the one place where a runner of ``tests/e2e`` gets its address, its login and its SSH words.

The EC2 host is the default: the peer ``platform-<ENVIRONMENT>`` of the Terraform binding's run, with the login of its image (``scripts.infra.host``). A
machine that ``scripts.infra.vm_deploy`` deployed is the target only when the operator names it with the words of that command, all three of them:

``--address <MACHINE> --user <LOGIN> --host-key-fingerprint <SHA256_FINGERPRINT>``

It is then found and reached as the deploy does it: by its one online Tailscale peer, with its approved host key pinned for this run alone and no other
source of a host key. The pin goes when the run ends (``HostTarget`` as a context). ``--ec2`` names the default in words. These are refused before a run
starts: both targets at once, a part of the machine's words, a machine named by the variables that the inventories read (``MACHINE_VARIABLES``), which no
runner reads, and any of the words with a mode that reaches no live host.

``asked`` only takes the words of the target apart. The runner's own parser reads the rest and decides whether the mode is live, and ``Asked.target`` then
settles the target: the place of a word decides nothing. Every machine comes from a target that was settled as live (``HostTarget.machine``), so no launch on a
live host goes around the refusals.

No name, address, login or fingerprint is printed or kept: a refusal is a fixed text, and a record names the kind of the target alone (``HostTarget.kind``)."""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Sequence
from typing import Any, NamedTuple

from scripts.held_output import show_error
from scripts.infra.host import Connection, HostError, host_peer, login_user, ssh_arguments
from scripts.infra.state_bootstrap import DEFAULT_BINDING
from scripts.infra.terraform_wrapper import load_run
from scripts.infra.vm_deploy import ADDRESS_FORM, FINGERPRINT_FORM, USER_FORM, VM_RUN_ID, ExistingMachine, pin_host_key
from scripts.project_config import load_configuration

EC2_WORD = "--ec2"
# The words that name an existing machine, each with the form of its value: the ones of ``scripts.infra.vm_deploy``.
MACHINE_WORDS = {"--address": ADDRESS_FORM, "--user": USER_FORM, "--host-key-fingerprint": FINGERPRINT_FORM}
MACHINE_VARIABLES = ("PLATFORM_HOST", "PLATFORM_USER")
EC2_HOST = "live host"
EXISTING_MACHINE = "live host: an existing machine, named again for a rerun with --address, --user and --host-key-fingerprint"
PARTLY_NAMED = (
    "an existing machine is named with --address, --user and --host-key-fingerprint, all three, once each and in the form that the VM deploy takes: "
    "nothing was started\n"
)
BOTH_NAMED = "--ec2 names the EC2 host and --address, --user and --host-key-fingerprint name an existing machine: give one of the two; nothing was started\n"
NAMED_BY_VARIABLE = (
    "PLATFORM_HOST or PLATFORM_USER is set, which this check does not read: unset both and name an existing machine with --address, --user and "
    "--host-key-fingerprint; nothing was started\n"
)
MACHINE_USAGE = (
    "a mode of the live host runs on the EC2 host; for a machine that the VM deploy set up, add --address <MACHINE> --user <LOGIN> "
    "--host-key-fingerprint <SHA256_FINGERPRINT>\n"
)
WORD_OF_THE_MODE = "a word that this mode reads for itself is given once, with its value and in the form that the VM deploy takes: nothing was started\n"
NO_LIVE_MODE = "the words that name a machine belong to a mode that runs on the live host: nothing was started\n"


def started_here(function: Callable[..., Any], *arguments: Any) -> Any:
    """The start of a lookup by a runner that marks no start of its own."""
    return function(*arguments)


class Machine(NamedTuple):
    """A machine that was found: its address, the folder below ``runs/`` that its SSH files are in and, for an existing machine, its pinned connection."""

    address: str
    run_id: str
    connection: Connection | None = None

    def ssh_words(self) -> list[str]:
        """The words of an ``ssh`` command before the command that runs on the machine."""
        return [*ssh_arguments(self.run_id, self.connection), f"{login_user(self.connection)}@{self.address}"]


class HostTarget:
    """The target that a command named (``Asked.target``). It is looked up at the first ``machine`` and never when the command is read, so a run holds the
    lookup as a step. A target that was not settled as live has no machine."""

    def __init__(self, existing: ExistingMachine | None = None, *, live: bool = False) -> None:
        self.existing = existing
        self.live = live
        self.kind = EC2_HOST if existing is None else EXISTING_MACHINE
        self._machine: Machine | None = None

    def __enter__(self) -> HostTarget:
        return self

    def __exit__(self, *_: object) -> None:
        if self.existing is not None:
            self.existing.release()

    def machine(self, start: Callable[..., Any] = started_here) -> Machine:
        """The machine, looked up once. Each command of the lookup starts through ``start``, the caller's own admission of a start."""
        if not self.live:
            raise ValueError("this command was not settled as one of the live host")
        if self._machine is None:
            self._machine = self._ec2_host(start) if self.existing is None else self._existing_machine(self.existing, start)
        return self._machine

    def run_folder(self) -> str:
        """The name of the machine's folder below ``runs/``, from this computer's own files: no call leaves it."""
        return load_run(DEFAULT_BINDING).run_id if self.existing is None else VM_RUN_ID

    @staticmethod
    def _ec2_host(start: Callable[..., Any]) -> Machine:
        configuration = load_configuration()
        run_id = load_run(DEFAULT_BINDING).run_id
        return Machine(start(host_peer, f"platform-{configuration['ENVIRONMENT']}").address, run_id)

    @staticmethod
    def _existing_machine(existing: ExistingMachine, start: Callable[..., Any]) -> Machine:
        try:
            peer = start(existing.peer)
            connection = start(pin_host_key, peer.address, existing.host_key_fingerprint, existing.user)
        except HostError as error:
            # The record names only the kind of the error, so the operator reads the reason here: a fixed row of the result table.
            show_error(error)
            raise
        existing.pins.append(connection.pinned_known_hosts)
        return Machine(peer.address, VM_RUN_ID, connection)


class Asked:
    """The words of a command: ``rest``, which the runner's own parser reads, and apart from it the ones that name a target."""

    def __init__(self, rest: list[str], named: list[tuple[str, str]], *, ec2: bool) -> None:
        self.rest = rest
        self._named = named
        self._ec2 = ec2
        self._refused = False

    def take(self, name: str) -> str:
        """The value of the word ``name`` for a mode that reads it as an option of its own, which that mode needs. It names no machine from then
        on. A word that is not given, has no value, is given twice or has another form makes ``target`` refuse the command."""
        values = [value for word, value in self._named if word == name]
        self._named = [(word, value) for word, value in self._named if word != name]
        if len(values) == 1 and MACHINE_WORDS[name].fullmatch(values[0]):
            return values[0]
        self._refused = True
        return ""

    def target(self, *, live: bool) -> HostTarget | None:
        """The target of the command, once the runner's parser decided whether its mode is live; or None after a fixed refusal on standard error."""
        named = dict(self._named)
        whole = sorted(name for name, _ in self._named) == sorted(MACHINE_WORDS) and all(MACHINE_WORDS[name].fullmatch(named[name]) for name in named)
        if self._refused:
            sys.stderr.write(WORD_OF_THE_MODE)
        elif not live and (self._ec2 or named):
            sys.stderr.write(NO_LIVE_MODE)
        elif live and any(os.environ.get(name) for name in MACHINE_VARIABLES):
            sys.stderr.write(NAMED_BY_VARIABLE)
        elif self._ec2 and named:
            sys.stderr.write(BOTH_NAMED)
        elif named and not whole:
            sys.stderr.write(PARTLY_NAMED)
        else:
            return HostTarget(ExistingMachine(*(named[name] for name in MACHINE_WORDS)) if named else None, live=live)
        return None


def asked(words: Sequence[str]) -> Asked:
    """The words of a command, with the ones that name its target apart, wherever they stand. A word right before another option has no value."""
    rest: list[str] = []
    named: list[tuple[str, str]] = []
    ec2 = False
    left = list(words)
    while left:
        word = left.pop(0)
        name, equals, value = word.partition("=")
        if word == EC2_WORD:
            ec2 = True
        elif name in MACHINE_WORDS:
            named.append((name, value if equals else left.pop(0) if left and not left[0].startswith("--") else ""))
        else:
            rest.append(word)
    return Asked(rest, named, ec2=ec2)

"""The list of external secrets and the named form checks. It is a module of the role ``secret_files``, beside ``secret_files.py``.

An external secret is one that a third party issues (the first is the host's read-only Docker Hub token). ``compose/external_secrets.txt`` declares each
by name, consumer, OpenBao path and form check, and never its value. Three programs read the same file: the launcher on the owner's computer (before it
sends a value), the intake script on the host (before it writes a value) and the OpenBao module (which gives each consumer's policy its own paths and the
intake role's policy all of them). A line whose consumer is the word ``file`` names a machine kind where the path would be and has no OpenBao path: its
secret is put in a root-only file on a machine of that kind before OpenBao exists there, so ``parse_external`` leaves it out and ``parse_file_secrets``
returns it. It uses only the standard library.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass

NAME_FORM = re.compile(r"[a-z][a-z0-9_]{0,30}")
PATH_PREFIX = "secret/data/external/"
# The word that takes the consumer's place on a line whose secret goes to a file, and the machine kinds that such a line can name: ``ec2`` (a host that
# Terraform makes on AWS) and ``existing`` (a machine that the owner gives, reached by address).
FILE_SINK = "file"
MACHINE_KINDS = ("ec2", "existing")
# The AppRole of the intake script that runs on the host: its policy writes the declared paths, and it is written at every deploy from the list, so a host whose
# OpenBao was made before the list existed gets it too.
INTAKE_ROLE = "external_intake"
# The closed set of named checks. A value is one line: no white space and no character outside the set.
FORM_CHECKS = {"dockerhub_token": re.compile(r"dckr_pat_[A-Za-z0-9_-]{20,100}"), "tailscale_auth_key": re.compile(r"tskey-auth-[A-Za-z0-9-]{20,150}")}


class ExternalSecretError(ValueError):
    """The list or a check name is not usable. The message never holds a secret value."""


@dataclass(frozen=True)
class ExternalSecret:
    name: str
    consumer: str
    path: str
    check: str


@dataclass(frozen=True)
class ExternalFile:
    """A secret that the launcher puts in a root-only file on a machine of one kind, before OpenBao exists there. No OpenBao policy reads it."""

    name: str
    machine_kind: str
    check: str


def parse_declarations(text: str) -> tuple[list[ExternalSecret], list[ExternalFile]]:
    """The declarations of the list: one for each line of four words, with comments and blank lines ignored.

    An OpenBao line is name, consumer, path and check. A file line is name, the word ``file``, a machine kind and check. A line that cannot be used is
    reported by its number alone, because any word of it can be a secret that was pasted into the list by mistake."""
    secrets: list[ExternalSecret] = []
    files: list[ExternalFile] = []
    names: list[str] = []
    for number, line in enumerate(text.splitlines(), 1):
        words = line.split("#", 1)[0].split()
        if not words:
            continue
        if len(words) != 4:
            raise ExternalSecretError(f"line {number} of the list must hold four words: name, consumer, path and check")
        name, consumer, path, check = words
        if not NAME_FORM.fullmatch(name):
            raise ExternalSecretError(f"line {number}: the name must be 1 to 31 lower case letters, digits or underscores and start with a letter")
        if not NAME_FORM.fullmatch(consumer):
            raise ExternalSecretError(f"line {number}: the consumer is not a service name")
        if consumer == FILE_SINK:
            if path not in MACHINE_KINDS:
                raise ExternalSecretError(f"line {number}: a file line names one machine kind: {', '.join(MACHINE_KINDS)}")
        elif path != f"{PATH_PREFIX}{name}":
            raise ExternalSecretError(f"line {number}: the path must be {PATH_PREFIX}<the name>")
        if check not in FORM_CHECKS:
            raise ExternalSecretError(f"line {number}: the check is not one of the named checks: {', '.join(sorted(FORM_CHECKS))}")
        if name in names:
            raise ExternalSecretError(f"line {number}: the name is listed more than once")
        names.append(name)
        if consumer == FILE_SINK:
            files.append(ExternalFile(name, path, check))
        else:
            secrets.append(ExternalSecret(name, consumer, path, check))
    if not names:
        raise ExternalSecretError("the list names no external secret")
    return secrets, files


def parse_external(text: str) -> list[ExternalSecret]:
    """The secrets that go to OpenBao. The launcher's intake, the host's intake script and the OpenBao module read only these."""
    return parse_declarations(text)[0]


def parse_file_secrets(text: str) -> list[ExternalFile]:
    """The secrets that go to a root-only file on the machine, for the launcher's join of a machine to Tailscale."""
    return parse_declarations(text)[1]


def form_ok(check: str, value: str) -> bool:
    """Whether ``value`` has the form that the named check asks for."""
    if check not in FORM_CHECKS:
        raise ExternalSecretError(f"{check!r} is not a named check")
    return FORM_CHECKS[check].fullmatch(value) is not None


def value_digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()

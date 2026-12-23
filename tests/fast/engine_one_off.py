"""A stand-in Docker engine for the gate's one-offs (``proven_gate.one_off``), for tests.

The gate creates a one-off, starts it attached, reads its state by its ID and removes it. ``OneOffEngine`` answers those four commands as the engine does,
here or over SSH (``sudo docker ...``), and gives each started one-off's command to ``job`` in the form that the runner gave it (``run --rm ...``).
``shown`` maps the exit that the job's process reported to the exit that the engine then shows for the container, so a test can make the two differ.
The read that the shared launch makes of a one-off's name before its create (``run_registry.name_free``) shows it free, unless the name is in ``taken``, and
each create starts one real process, so the launch marks the entry as sent as it does for the engine's own client (``admitted_launch.dispatched``).
Every other command goes to ``other``, and so does the volume listing when ``own_volumes`` is false.
"""

from __future__ import annotations

import json
import shlex
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

from scripts import process
from tests.fast import run_registry
from tests.fast.gate_stand_in import bare_words

# The program of the one real process that stands for the client of a create: it does nothing and exits 0.
CLIENT = "/usr/bin/true"
CLIENT_SECONDS = 60

Job = Callable[[list[str], str | None], tuple[int, str, str]]


def reply(code: int = 0, out: str = "", err: str = "") -> SimpleNamespace:
    return SimpleNamespace(returncode=code, stdout=out, stderr=err)


def docker_words(program: str, args: list[str]) -> tuple[list[str], bool]:
    """The words after ``docker`` of a command run here or over SSH with sudo, and whether it came over SSH."""
    if program == "ssh":
        words = shlex.split(args[-1])
        if words[:2] != ["sudo", "docker"]:
            raise AssertionError("an SSH command that is not sudo docker")
        return words[2:], True
    if program != "docker":
        raise AssertionError(f"a program that is not docker: {program}")
    # The Docker step gate names the record's daemon in the words of a local command (rule G1).
    return bare_words(program, args), False


class OneOffEngine:
    """Answers ``create``, ``start``, ``inspect`` (the one-off's state) and ``rm`` of the gate's one-offs. ``sent`` holds every command's words."""

    def __init__(
        self,
        job: Job,
        *,
        other: Callable[[list[str]], tuple[int, str, str]] | None = None,
        shown: Callable[[int], int] | None = None,
        document: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
        remote_lost: int | None = None,
        own_volumes: bool = True,
    ) -> None:
        self.job = job
        self.other = other
        self.shown = shown or (lambda code: code)
        self.document = document or (lambda found: found)
        # The exit of a lost SSH connection: a one-off started over SSH that ends with it has no state that the engine shows here; its reads go to
        # ``other``, as do the reads of a one-off whose start raised.
        self.remote_lost = remote_lost
        self.own_volumes = own_volumes
        # The container names that another resource holds: the read before a launch shows them taken.
        self.taken: set[str] = set()
        self.asked_free = ""
        self.created: dict[str, list[str]] = {}
        self.exits: dict[str, int] = {}
        self.sent: list[list[str]] = []
        self.over_ssh: list[bool] = []
        # The options of the command being answered, which ``wrapping`` hands to the launcher that it wraps.
        self.options: dict[str, Any] = {}

    @classmethod
    def wrapping(
        cls,
        launcher: Callable[..., Any],
        *,
        shown: Callable[[int], int] | None = None,
        document: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    ) -> OneOffEngine:
        """An engine whose one-offs and other commands are answered by ``launcher``, a stand-in of ``run_command`` written for a one-off's ``run --rm``:
        it gets the one-off's command in that form, and its exit is the exit that the engine then shows (``shown`` and ``document`` as for the engine)."""
        engine: OneOffEngine

        def answer(words: list[str], stdin: str | None = None) -> tuple[int, str, str]:
            options = {key: value for key, value in engine.options.items() if key != "input_text"}
            done = launcher("docker", words, input_text=stdin, **options)
            return done.returncode, done.stdout, done.stderr

        engine = cls(answer, other=answer, shown=shown, document=document)
        return engine

    def name_read(self, words: list[str]) -> SimpleNamespace | None:
        """The answer to the two reads of a one-off's name before its launch, the inspect and then the exact-name listing, or None for another command."""
        if words[:4] == run_registry.inspect_words("container", words[-1])[:4]:
            self.asked_free = "" if words[-1] in self.taken else words[-1]
            return reply(1, "", f"Error response from daemon: No such container: {words[-1]}\n") if self.asked_free else reply(0, "{}\n")
        if self.asked_free and words == run_registry.listing_words("container", self.asked_free):
            self.asked_free = ""
            return reply(0, "")
        return None

    def __call__(self, program: str, args: list[str], **options: Any) -> SimpleNamespace:
        words, remote = docker_words(program, list(args))
        self.options = dict(options)
        self.sent.append(words)
        self.over_ssh.append(remote)
        name_answer = self.name_read(words)
        if name_answer is not None:
            return name_answer
        if words[:1] == ["create"]:
            process.run_command(CLIENT, [], timeout=CLIENT_SECONDS)
            container = f"{len(self.created) + 1:064x}"
            self.created[container] = words
            return reply(0, container + "\n")
        if words[:1] == ["start"] and words[-1] in self.created:
            created = [word for word in self.created[words[-1]][1:] if word != "--interactive"]
            code, out, err = self.job(["run", "--rm", *created], options.get("input_text"))
            if not (remote and self.remote_lost is not None and code == self.remote_lost):
                self.exits[words[-1]] = self.shown(code)
            return reply(code, out, err)
        if words[:1] == ["inspect"] and words[-1] in self.exits and '"ExitCode"' in words[words.index("--format") + 1]:
            created = self.created[words[-1]]
            key, _, value = created[created.index("--label") + 1].partition("=")
            found = {
                "Id": words[-1],
                "Name": f"/{created[created.index('--name') + 1]}",
                "Status": "exited",
                "Running": False,
                "ExitCode": self.exits[words[-1]],
                "Labels": {key: value},
            }
            return reply(0, json.dumps(self.document(found)) + "\n")
        if words[:1] == ["rm"] and words[-1] in self.exits:
            return reply(0, words[-1] + "\n")
        if words[:2] == ["volume", "ls"] and self.own_volumes:
            return reply(0, "")
        if self.other is None:
            raise AssertionError(f"an unexpected engine command: {words[:3]}")
        return reply(*self.other(words))

"""A stand-in for one Docker daemon that several Compose projects and Airbyte's k3s workloads share, for the tests of the runners' stops.

The daemon keeps each container with its project, service and state, answers the reads of ``docker ps`` and ``docker compose ps`` that a runner makes, and
carries out the stops that a runner sends: ``compose stop`` of named services, ``compose down`` of a project, ``docker stop`` and ``docker rm`` of a container
and the group command (``python -m scripts.stack.groups down <group> [--only <service>]``), which stops the named services of a group (the whole group with no
name); it starts a group (``up``, with ``--runner`` for a runner's start) and ends it with the warning rows of what it confirmed that it scaled up from zero and
what it could not confirm and then its last row (``rows_reply``). So a test
states which workloads ran before a run, drives the runner, and reads which of them still run: the stand-in holds no rule about what a runner may stop.
``groups`` maps a group to its services, ``wanted`` is the set of k3s workloads that want a replica.
"""

from __future__ import annotations

import json
import subprocess
from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from scripts import results
from scripts.process import TimeoutExpired
from tests.fast import inherited_workloads, run_registry
from tests.fast.gate_stand_in import bare_words

ALIVE = frozenset({"running", "paused", "restarting"})
# The words of a command that stops a workload, takes it down and up, or replaces it: ``restart`` and ``--force-recreate`` stop it for a moment.
STOPPING_WORDS = frozenset({"stop", "down", "kill", "rm", "restart", "--force-recreate"})
COMPOSE_OPTIONS = frozenset({"--project-name", "-p", "--profile", "--project-directory", "--file", "-f", "--env-file", "--ansi", "--progress", "--parallel"})
VALUE_OPTIONS = frozenset({"--timeout", "-t", "--time", "--wait-timeout", "--filter", "--format"})


def rows_reply(row: str, *, scaled: Collection[str] = (), unconfirmed: Collection[str] = (), product: str = "") -> tuple[int, str, str]:
    """The whole reply of a group command that ends with ``row``, as its boundary writes it: the exit status of the row, ``product`` on standard output only
    when that status is 0, and on standard error the warning rows of the start's report and then the row."""
    warnings = [f"groups_scaled_from_zero_{name}" for name in sorted(scaled)] + [f"groups_scale_not_confirmed_{name}" for name in sorted(unconfirmed)]
    status = results.TABLE[row].status
    return status, "" if status else product, "".join(results.line(code) for code in (*warnings, row))


@dataclass
class Box:
    identifier: str
    project: str
    service: str
    state: str
    # How often it was started again, and its environment (of the last recreate).
    starts: int = 0
    environment: list[str] = field(default_factory=list)
    # The run that its label names, empty for a container that no run made.
    run: str = ""

    @property
    def name(self) -> str:
        return f"{self.project}-{self.service}-1"


@dataclass
class Daemon:
    """One engine. ``sent`` holds each command as it was given, ``fail``, ``diagnostic``, ``cut`` and ``hangs`` are the faults of a read of the listing."""

    boxes: list[Box] = field(default_factory=list)
    groups: dict[str, tuple[str, ...]] = field(default_factory=dict)
    wanted: set[str] = field(default_factory=set)
    # The replicas that a k3s workload of ``wanted`` wants, where it is not one (the group command's start works on these through the real control).
    replicas: dict[str, int] = field(default_factory=dict)
    sent: list[list[str]] = field(default_factory=list)
    fail: bool = False
    diagnostic: str = ""
    cut: bool = False
    # A listing that ends after its first whole row, as a reply cut at a line break: its last line is whole and nothing in it shows that rows are missing.
    cut_rows: bool = False
    hangs: bool = False
    refuse_stop: bool = False
    next_number: int = 1
    # The services of ``groups`` that run in k3s (the others run in Compose, in ``group_project``).
    k3s: set[str] = field(default_factory=set)
    group_project: str = ""
    # The environment of the last command that ``completed`` ran: ``make`` takes a variable from it when the command line holds none.
    environment: dict[str, str] = field(default_factory=dict)
    # A group start that makes nothing and fails, or that makes its workloads and then fails.
    start_fails: bool = False
    start_partial: bool = False
    # A stale reply of the cluster that is a well-formed NotFound for Airbyte's server, on the first read of it that a start makes.
    stale_server_404: bool = False
    # The k3s workloads that the first two reads of a start show at zero although they want a replica now (stale replies).
    stale_zero: set[str] = field(default_factory=set)
    # The k3s workloads whose scale the start's request sends and whose answer is lost: the scale lands, and the start fails with no answer of the API.
    lost_scale_answer: set[str] = field(default_factory=set)
    # Whether the standard error of a start is cut before its last row, so that only its warning rows arrive.
    cut_report: bool = False

    def add(self, project: str, service: str, state: str = "running", *, run: str = "") -> Box:
        box = Box(f"{self.next_number:064x}", project, service, state, run=run)
        self.next_number += 1
        self.boxes.append(box)
        return box

    def state_of(self, project: str, service: str) -> str:
        found = [box.state for box in self.boxes if box.project == project and box.service == service]
        return found[0] if found else "absent"

    def alive(self, project: str) -> set[str]:
        return {box.service for box in self.boxes if box.project == project and box.state in ALIVE}

    def stops(self) -> list[list[str]]:
        """The commands that were sent and that stop, remove or scale down something."""
        return [words for words in self.sent if any(word in STOPPING_WORDS for word in words) or self.is_group_down(words)]

    @staticmethod
    def is_group_down(words: list[str]) -> bool:
        return "scripts.stack.groups" in words and "down" in words

    def count(self, words: list[str]) -> tuple[int, str, str]:
        """``docker info --format {{.Containers}}``: the containers of the engine in every state, which a whole listing of all of them must show."""
        if self.hangs:
            raise TimeoutExpired(words, 1.0)
        if self.fail:
            return 1, "", ""
        return 0, f"{len(self.boxes)}\n", self.diagnostic

    def listing(self, words: list[str]) -> tuple[int, str, str]:
        if self.hangs:
            raise TimeoutExpired(words, 1.0)
        if self.fail:
            return 1, "", ""
        if any("{{.State}}" in word for word in words):
            return self.whole_listing()
        if words[-1] == run_registry.LISTINGS["container"][1]:
            return self.named_listing(words)
        filters = [words[number + 1] for number, word in enumerate(words) if word == "--filter" and number + 1 < len(words)]
        label = "label=com.docker.compose.project="
        projects = {item.removeprefix(label) for item in filters if item.startswith(label)}
        rows = [box for box in self.boxes if box.state in ALIVE and (not projects or box.project in projects)]
        text = "".join(f"{box.identifier}|{box.project}|{box.service}\n" for box in rows)
        if self.cut_rows and text:
            text = text[: text.index("\n") + 1]
        if self.cut and text:
            text = text[: len(text) // 2]
        return 0, text, self.diagnostic

    def whole_listing(self) -> tuple[int, str, str]:
        """``docker ps --all`` with ``inherited_workloads.LISTING_FORMAT``: every container of the engine, with its state, project and service."""
        text = "".join(f"{box.identifier}|{box.state}|{box.project}|{box.service}\n" for box in self.boxes)
        if self.cut_rows:
            text = text[: text.index("\n") + 1]
        if self.cut and text:
            text = text[: len(text) // 2]
        return 0, text, self.diagnostic

    def named_listing(self, words: list[str]) -> tuple[int, str, str]:
        """``docker ps --all`` of one project with the names alone, as the Docker step gate reads what a stop can reach (``docker_gate.Gate.listed``)."""
        names = [box.name for box in self.boxes if f"label={run_registry.COMPOSE_LABEL}={box.project}" in words]
        return 0, "".join(f"{name}\n" for name in names[: 1 if self.cut_rows else None]), self.diagnostic

    def owner(self, name: str) -> tuple[int, str, str]:
        """``docker container inspect`` of one container's exact name with its labels (``run_registry.owner_words``)."""
        found = [box for box in self.boxes if box.name == name]
        if not found:
            return 1, "", "no such object\n"
        labels = {run_registry.COMPOSE_LABEL: found[0].project, **({run_registry.RUN_LABEL: found[0].run} if found[0].run else {})}
        return 0, json.dumps({"Name": f"/{name}", "Labels": labels}) + "\n", ""

    def positional(self, words: list[str], start: int) -> list[str]:
        found: list[str] = []
        index = start
        while index < len(words):
            word = words[index]
            if word in VALUE_OPTIONS:
                index += 2
                continue
            if not word.startswith("-"):
                found.append(word)
            index += 1
        return found

    def stop(self, project: str | None, services: Collection[str] | None) -> None:
        for box in self.boxes:
            if (project is None or box.project == project) and (services is None or box.service in services) and box.state in ALIVE:
                box.state = "exited"

    def stop_members(self, members: set[str]) -> None:
        for box in self.boxes:
            if box.service in members and box.state in ALIVE and (not self.group_project or box.project == self.group_project):
                box.state = "exited"
        self.wanted -= members
        for member in members:
            self.replicas.pop(member, None)

    def group_down(self, words: list[str]) -> tuple[int, str, str]:
        index = words.index("down")
        named = [word for word in words[index + 1 :] if not word.startswith("-")]
        only = [words[number + 1] for number, word in enumerate(words) if word == "--only" and number + 1 < len(words)]
        group = next((word for word in named if word in self.groups), "")
        if not group:
            return rows_reply("unknown_group")
        if any(name not in self.groups[group] for name in only):
            return rows_reply("a_name_given_to_only_is")
        self.stop_members(set(only) if only else set(self.groups[group]))
        return rows_reply("groups_down_stopped", product=f"groups: group {group} is down\n")

    def group_up(self, words: list[str]) -> tuple[int, str, str]:
        index = words.index("up")
        group = next((word for word in words[index + 1 :] if word in self.groups), "")
        if not group:
            return rows_reply("unknown_group")
        if self.start_fails and not self.start_partial:
            return rows_reply("group_error")
        failure, scaled, unconfirmed = self.scale_up([service for service in self.groups[group] if service in self.k3s], "--runner" in words)
        for service in self.groups[group]:
            if service not in self.k3s and service not in self.alive(self.group_project):
                self.add(self.group_project, service)
        # As the command ends: the rows of what it confirmed that it scaled up from zero and of what it could not confirm come before the last row of every up,
        # also of a refusal and a failure, and the product says which workloads came up or that there was nothing to start.
        brought = sorted({*scaled, *unconfirmed})
        started = f": started {', '.join(brought)}" if brought else ": nothing to start"
        row = failure or ("group_error" if self.start_fails else "groups_up_started" if brought else "groups_up_nothing_to_start")
        code, out, err = rows_reply(row, scaled=scaled, unconfirmed=unconfirmed, product=f"groups: group {group} is up{started}\n")
        return code, out, err.removesuffix(results.line(row)) if self.cut_report else err

    def scale_up(self, members: list[str], runner: bool = False) -> tuple[str, list[str], list[str]]:
        """The start of the k3s workloads ``members`` by the real control (``scripts.stack.groups_k3s.KubernetesControl.start``) over the stand-in of the
        Kubernetes API of ``tests.fast.test_groups_k3s``, which holds the replicas that each workload wants now. The first answer is the
        row that the command ends with for its refusal or failure, empty for none; what it scaled stays scaled, as in a cluster. The second is what the start
        confirmed that it scaled up from zero, the third what it could not confirm, and ``runner`` is the command's ``--runner``."""
        from scripts.held_output import describe
        from scripts.stack.group_errors import GroupError
        from scripts.stack.groups_k3s import SCALED, object_name
        from tests.fast.test_groups_k3s import Cluster, control

        cluster = Cluster()
        for entry, kind in SCALED.items():
            wanted = self.replicas.get(entry, 1) if entry in self.wanted else 0
            cluster.objects[(kind, object_name("airbyte", entry))] = {"desired": wanted, "ready": wanted}
        if self.stale_server_404:
            cluster.stale["airbyte-server"] = [None]
        for entry in self.stale_zero:
            cluster.stale[object_name("airbyte", entry)] = [{"desired": 0, "ready": 0}, {"desired": 0, "ready": 0}]
        kubernetes = control(cluster)[0]
        if self.lost_scale_answer:
            request = cluster.request

            def answered(method: str, path: str, body: Any = None, *, timeout: float | None = None) -> tuple[int, Any]:
                reply = request(method, path, body, timeout=timeout)
                if method == "PATCH" and any(object_name("airbyte", entry) in path for entry in self.lost_scale_answer):
                    raise GroupError("the Kubernetes API did not answer: TimeoutError")
                return reply

            kubernetes.transport = SimpleNamespace(request=answered)
        failure = ""
        scaled: list[str] = []
        unconfirmed: list[str] = []
        try:
            kubernetes.start(tuple(members), 60, refuse_live=runner, scaled=scaled, unconfirmed=unconfirmed)
        except GroupError as error:
            failure = describe(error)
        for entry, kind in SCALED.items():
            desired = cluster.objects[(kind, object_name("airbyte", entry))]["desired"]
            if desired > 0:
                self.wanted.add(entry)
                self.replicas[entry] = desired
            else:
                self.wanted.discard(entry)
        return failure, scaled, unconfirmed

    def make(self, words: list[str]) -> tuple[int, str, str]:
        """``make group-down GROUP=<group> [ONLY="<service> <service>"]`` and ``make group-up GROUP=<group>``, as the Makefile runs them."""
        group = next((word.removeprefix("GROUP=") for word in words if word.startswith("GROUP=")), "")
        given = [word for word in words if word.startswith("ONLY=")]
        # As make does: a variable of the command line wins over the environment, which holds it only when the command line does not. An ``ONLY`` that names
        # nothing is refused by the Makefile, so it stops nothing.
        only = [name for word in given for name in word.removeprefix("ONLY=").split()] if given else self.environment.get("ONLY", "").split()
        if "group-down" in words:
            if given and not only:
                return 2, "", "Makefile: ONLY names no service: leave it out to stop the whole group\n"
            return self.group_down(["down", group, *[part for name in only for part in ("--only", name)]])
        return self.group_up(["up", group])

    def wanted_reply(self) -> tuple[int, str, str]:
        if self.fail:
            return 1, '{"status": "failed"}\n', ""
        return 0, json.dumps({"status": "ok", "workloads": sorted(self.wanted)}) + "\n", ""

    def compose(self, words: list[str]) -> tuple[int, str, str]:
        index = words.index("compose") + 1
        project: str | None = None
        while index < len(words) and words[index].startswith("-"):
            if words[index] == "--project-name":
                project = words[index + 1]
            index += 2 if words[index] in COMPOSE_OPTIONS else 1
        verb = words[index]
        names = self.positional(words, index + 1)
        if verb == "stop":
            if self.refuse_stop:
                return 1, "", "refused\n"
            self.stop(project, names or None)
        elif verb == "down":
            self.stop(project, None)
            self.boxes = [box for box in self.boxes if box.project != project]
        elif verb == "start":
            for box in self.boxes:
                if box.project == project and (not names or box.service in names):
                    box.state = "running"
        elif verb == "up":
            for service in names:
                if all(not (box.project == project and box.service == service) for box in self.boxes):
                    self.add(project or "", service)
                else:
                    for box in self.boxes:
                        if box.project == project and box.service == service:
                            box.state = "running"
                            if "--force-recreate" in words:
                                self.recreate(box, words)
        elif verb == "ps" and "--quiet" in words:
            return 0, "".join(f"{box.identifier}\n" for box in self.boxes if box.project == project and box.service in names), ""
        elif verb == "ps":
            return self.listing(["ps", "--filter", f"label=com.docker.compose.project={project}"])
        return 0, "", ""

    def recreate(self, box: Box, words: list[str]) -> None:
        """Another container in the place of ``box``, with the settings of the command's environment files."""
        box.identifier = f"{self.next_number:064x}"
        self.next_number += 1
        files = [Path(words[number + 1]) for number, word in enumerate(words) if word == "--env-file"]
        box.environment = [line for file in files if file.is_file() for line in file.read_text().splitlines()]

    def inspected(self, identifier: str) -> tuple[int, str, str]:
        """``docker inspect --format`` of one container: its state, its labels and its environment as one JSON line."""
        found = [box for box in self.boxes if box.identifier == identifier]
        if not found:
            return 1, "", "no such object\n"
        labels = {"com.docker.compose.project": found[0].project, "com.docker.compose.service": found[0].service}
        state = {"StartedAt": f"2026-01-01T00:00:{found[0].starts:02d}Z", "Running": found[0].state == "running"}
        return 0, json.dumps({"Id": identifier, **state, "Env": found[0].environment, "Labels": labels}) + "\n", ""

    def __call__(self, words: list[str]) -> tuple[int, str, str]:
        """The reader of the run (``tests.fast.run_registry.Reader``): the words after ``docker``, or a whole command line."""
        argv = list(words)
        self.sent.append(argv)
        if argv and argv[0] == "docker":
            argv = argv[1:]
        if argv and argv[0] == "make":
            return self.make(argv)
        if "scripts.stack.groups" in argv:
            return self.group_down(argv) if "down" in argv else self.group_up(argv)
        if "-c" in argv and any("wanted_snapshot" in word for word in argv):
            return self.wanted_reply()
        if not argv:
            return 1, "", ""
        if argv[0] == "info" and inherited_workloads.COUNT_FORMAT in argv:
            return self.count(argv)
        if argv[0] == "ps":
            return self.listing(argv)
        if argv[0] == "compose" or "compose" in argv[:2]:
            return self.compose(argv)
        if argv[0] == "inspect":
            return self.inspected(argv[-1])
        if argv[:-1] == run_registry.owner_words("container", "")[:-1]:
            return self.owner(argv[-1])
        if argv[0] == "restart":
            for box in self.boxes:
                if box.identifier in argv[1:]:
                    box.starts += 1
            return 0, "", ""
        if argv[0] in {"stop", "kill", "rm"}:
            identifiers = [word for word in argv[1:] if not word.startswith("-")]
            for box in self.boxes:
                if box.identifier in identifiers or box.name in identifiers:
                    box.state = "exited"
            return 0, "", ""
        return 0, "", ""

    def completed(self, program: str, words: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        """The same engine as a ``run_command`` that a runner imported: a command of the Docker step gate without the gate's own daemon option."""
        self.environment = dict(options.get("env") or {})
        code, out, err = self([program, *bare_words(program, words)])
        return subprocess.CompletedProcess([program, *words], code, out, err)


Replies = Callable[[list[str]], tuple[int, str, str]]


def asks_for_running(words: Sequence[str]) -> bool:
    """Whether ``words`` are one of the two reads of the running workloads of a project (``inherited_workloads.LISTING_FORMAT`` and ``COUNT_FORMAT``): the
    stand-in engine of a whole run that answers every ``docker ps`` with a list of names gives these reads their own answer, of an engine in which nothing
    ran before the run (``nothing_ran``)."""
    return inherited_workloads.LISTING_FORMAT in words or inherited_workloads.COUNT_FORMAT in words


def nothing_ran(words: Sequence[str]) -> tuple[int, str, str]:
    """The answer of an engine with no container at all to a read of ``asks_for_running``: an empty listing and a count of none."""
    return 0, "0\n" if inherited_workloads.COUNT_FORMAT in words else "", ""

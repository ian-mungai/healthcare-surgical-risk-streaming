"""The created-container check of the one start guard (``scripts/stack/guard/compose_guard.py``), with a stand-in Docker engine.

The guard has Compose create the selected services' containers without starting them, reads each created container with one ``docker inspect``, and starts
only when every container's mounts, environment and labels match host.env, limits.env, the four env files the deploy writes, the service's own Compose
file and the image's own settings. A refusal removes only the containers that this call created. The stand-in engine below answers each call from the
case's synthetic containers, so each case of the round 30 review (an ``extends`` file, a ``label_file``, a linked env file, a Docker client variable, a
folder in place of a socket, ``volumes_from``) is one changed container. The values are synthetic.
"""

from __future__ import annotations

import copy
import json
import os
import signal
import socket
import tempfile
import unittest
from collections.abc import Callable, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.stack.guard import compose_guard as guard

PROJECT = "guardcase"
DAEMON = "unix:///synthetic/docker.sock"
IMAGE = "sha256:" + "a" * 64
IMAGE_ENV = ["PATH=/usr/local/bin:/usr/bin:/bin", "LANG=C.UTF-8"]
IMAGE_LABELS = {"org.opencontainers.image.title": "synthetic"}
OLD_ID = "f" * 64
PLANTED = "synthetic-planted-value-4c1d"
SERVICE_FILE = """services:
  alpha:
    image: example.invalid/alpha:1
    user: "{owner}"
    environment:
      MODE: plain
      NAME_OF_PROJECT: ${{COMPOSE_PROJECT_NAME}}
      COMMIT: ${{PLATFORM_COMMIT:-unknown}}
      LISTEN: ${{LISTEN_ADDRESS:-0.0.0.0}}
      LITERAL: "$$HOME"
    depends_on: [beta]
  beta:
    image: example.invalid/beta:1
"""


def compose_text(model: dict[str, Any]) -> str:
    return json.dumps({"name": PROJECT, **model})


def filtered(words: list[str], key: str) -> str | None:
    """The value of the label filter ``key`` among the words of a listing, if any."""
    prefix = f"label={key}="
    return next((word[len(prefix) :] for word in words if word.startswith(prefix)), None)


def project_of(container: dict[str, Any]) -> str:
    return str(container["Config"]["Labels"].get("com.docker.compose.project"))


class Engine:
    """A stand-in Docker engine and Compose: it logs each call and answers from the case's containers, images and volumes."""

    def __init__(self, case: Case) -> None:
        self.case = case
        self.calls: list[list[str]] = []
        self.containers: dict[str, dict[str, Any]] = {}
        self.started: list[str] = []
        self.removed: list[str] = []
        self.counter = 0
        # A kind of call whose exit code and standard error are replaced, with its own standard output kept.
        self.replies: dict[str, tuple[int, str]] = {}
        # Kinds of inspect call whose reply repeats its first entry.
        self.doubled: set[str] = set()
        # Services whose create fails before it creates anything, fails after it created their container, or creates two containers.
        self.failing_up: set[str] = set()
        self.failing_after_create: set[str] = set()
        self.created_twice: set[str] = set()
        # The standard input of each call.
        self.inputs: list[str | None] = []
        # The project of each removed container, the networks and volumes that each project's creates made (name: project), those removed, the
        # model of each create by its project, and the kinds of call (first words) that raise an error for a project.
        self.removed_projects: dict[str, str] = {}
        self.networks: dict[str, str] = {}
        self.volumes: dict[str, str] = {}
        self.removed_networks: list[str] = []
        self.removed_volumes: list[str] = []
        self.up_models: list[tuple[str, dict[str, Any]]] = []
        self.exploding: set[tuple[str, str]] = set()
        # Kinds (network, volume) whose removal fails, and kinds whose listing ends without a line feed (a cut reply).
        self.failing_removals: set[str] = set()
        self.cut_listings: set[str] = set()
        # The container IDs that a start by ID named, and whether such a start fails.
        self.started_ids: list[str] = []
        self.failing_start = False

    def __call__(self, arguments: list[str], data: str | None, seconds: float) -> tuple[int, str, str]:
        del seconds
        self.calls.append(list(arguments))
        self.inputs.append(data)
        if arguments[:3] != [str(self.case.docker), "--host", DAEMON]:
            raise AssertionError(f"a call without the docker program and daemon: {arguments}")
        words = arguments[3:]
        if words[0] == "compose":
            project = words[words.index("--project-name") + 1]
            tail = words[words.index("--project-name") + 2 :]
            if tail[:2] == ["--profile", "*"]:
                tail = tail[2:]
            if (project, tail[0]) in self.exploding:
                raise RuntimeError("a planted error of the engine")
            return self.compose(tail, data, project)
        if words[:3] == ["inspect", "--type", "container"] and {(project_of(self.containers[name]), "inspect") for name in words[4:]} & self.exploding:
            raise RuntimeError("a planted error of the engine")
        code, output, stderr = self.docker(words, data)
        # The replies and doubles stand for the reads of the check: an inspect, an image inspect or a volume inspect, never a listing or a removal.
        reading = words[1:2] not in (["ls"], ["rm"])
        if reading and words[0] in self.doubled:
            reply = json.loads(output)
            output = json.dumps([*reply, reply[0]])
        if reading and words[0] in self.replies:
            code, stderr = self.replies[words[0]]
        return code, output, stderr

    def docker(self, words: list[str], data: str | None) -> tuple[int, str, str]:
        if words[:1] == ["ps"]:
            project = filtered(words, "com.docker.compose.project")
            service = filtered(words, "com.docker.compose.service")
            found = [key for key, value in self.containers.items() if project in (None, project_of(value))]
            found = [key for key in found if service in (None, self.containers[key]["Config"]["Labels"].get("com.docker.compose.service"))]
            return 0, "".join(f"{name}\n" for name in found), ""
        if words[:2] in (["network", "ls"], ["volume", "ls"]):
            project = filtered(words, "com.docker.compose.project")
            made = self.networks if words[0] == "network" else self.volumes
            listing = "".join(f"{name}\n" for name, owner in made.items() if owner == project)
            return 0, listing[:-1] if words[0] in self.cut_listings else listing, ""
        if words[:2] in (["network", "rm"], ["volume", "rm"]):
            made, removed = (self.networks, self.removed_networks) if words[0] == "network" else (self.volumes, self.removed_volumes)
            if words[0] in self.failing_removals:
                return 1, "", "the removal failed"
            for name in words[words.index("--") + 1 :]:
                made.pop(name)
                removed.append(name)
            return 0, "", ""
        if words[:3] == ["inspect", "--type", "container"]:
            return 0, json.dumps([self.containers[name] for name in words[4:]]), ""
        if words[:2] == ["image", "inspect"]:
            return 0, json.dumps([{"Id": IMAGE, "Config": {"Env": IMAGE_ENV, "Labels": IMAGE_LABELS}}]), ""
        if words[:2] == ["volume", "inspect"]:
            return 0, json.dumps([self.case.volume(name) for name in words[3:]]), ""
        if words[:1] == ["start"]:
            if self.failing_start:
                return 1, "", "the start failed"
            self.started_ids.extend(words[words.index("--") + 1 :])
            return 0, "", ""
        if words[:1] == ["rm"]:
            for name in words[words.index("--") + 1 :]:
                self.removed.append(name)
                if name in self.containers:
                    self.removed_projects[name] = project_of(self.containers.pop(name))
            return 0, "", ""
        raise AssertionError(f"unexpected call {words}")

    def compose(self, tail: list[str], data: str | None, project: str) -> tuple[int, str, str]:
        if tail[0] == "config":
            text = data if data is not None else compose_text(self.case.model)
            model = json.loads(text)
            if "--" in tail:
                wanted = set(tail[tail.index("--") + 1 :])
                for name in list(wanted):
                    wanted |= set(model["services"][name].get("depends_on") or {})
                model["services"] = {name: value for name, value in model["services"].items() if name in wanted}
            return 0, json.dumps(model), ""
        if tail[0] == "up":
            if "--no-start" not in tail:
                raise AssertionError(f"a Compose up that starts: {tail}")
            if self.failing_up & set(tail[tail.index("--") + 1 :]):
                return 1, "", "the create failed"
            model = json.loads(data or "{}")
            self.up_models.append((project, model))
            for kind, made in (("networks", self.networks), ("volumes", self.volumes)):
                for key, definition in (model.get(kind) or {}).items():
                    if not (definition or {}).get("external"):
                        made.setdefault(str((definition or {}).get("name", f"{project}_{key}")), project)
            for name in tail[tail.index("--") + 1 :]:
                if "--force-recreate" in tail:
                    for key in [key for key, value in self.containers.items() if self.holds(value, name, project)]:
                        del self.containers[key]
                to_create = [name] if "--no-deps" in tail else [name, *(self.case.model["services"][name].get("depends_on") or {})]
                for service in to_create:
                    self.create(service, project)
                if name in self.created_twice:
                    self.counter += 1
                    self.containers[f"{self.counter:064x}"] = self.made(name, project) | {"Id": f"{self.counter:064x}"}
            if self.failing_after_create & set(tail[tail.index("--") + 1 :]):
                return 1, "", "the create failed"
            return 0, "", ""
        if tail[0] == "start":
            self.started.extend(tail[tail.index("--") + 1 :])
            return 0, "", ""
        raise AssertionError(f"unexpected compose call {tail}")

    @staticmethod
    def holds(container: dict[str, Any], service: str, project: str) -> bool:
        return container["Config"]["Labels"].get("com.docker.compose.service") == service and project_of(container) == project

    def made(self, service: str, project: str) -> dict[str, Any]:
        """The container that Compose makes for ``service`` in ``project``: the case's container with the project's labels and volume names (a label or
        a volume name that a case planted for another project is kept)."""
        container = copy.deepcopy(self.case.created[service])
        labels = container["Config"]["Labels"]
        if labels.get("com.docker.compose.project") == PROJECT:
            labels["com.docker.compose.project"] = project
        for mount in container["Mounts"]:
            if mount.get("Type") == "volume" and str(mount.get("Name")).startswith(f"{PROJECT}_"):
                mount["Name"] = f"{project}_{str(mount['Name'])[len(PROJECT) + 1 :]}"
        return container

    def create(self, service: str, project: str) -> None:
        if any(self.holds(value, service, project) for value in self.containers.values()):
            return
        self.counter += 1
        identifier = f"{self.counter:064x}"
        self.containers[identifier] = self.made(service, project) | {"Id": identifier}


class Case:
    """A compose folder with host.env, limits.env, the service file and a secret file, and the containers that Compose would create for it."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.compose = folder / "compose"
        (self.compose / "services").mkdir(parents=True)
        self.secrets = folder / "secrets"
        self.secrets.mkdir()
        # A new file takes the group of its folder on macOS and the user's group on Linux; the folder's group is the file's group on both here.
        self.owner = f"{os.getuid()}:{self.secrets.stat().st_gid}"
        self.secret = self.secrets / "alpha_key"
        self.secret.write_text(PLANTED)
        self.secret.chmod(0o400)
        self.access = folder / "access"
        self.access.mkdir()
        self.socket_path = folder / "engine.sock"
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listener.bind(str(self.socket_path))
        self.docker = folder / "docker"
        self.docker.write_text("#!/bin/sh\nexit 0\n")
        self.docker.chmod(0o755)
        (self.compose / "compose.yml").write_text(f"name: {PROJECT}\ninclude:\n  - services/alpha.yml\n")
        (self.compose / "services" / "alpha.yml").write_text(SERVICE_FILE.format(owner=self.owner))
        (self.compose / "limits.env").write_text("")
        self.host = {"PLATFORM_COMMIT": "abc123", "SECRETS_DIR": str(self.secrets), "RECORDS_ACCESS_DIR": str(self.access)}
        self.write_host()
        self.model: dict[str, Any] = {
            "services": {
                "alpha": {
                    "image": "example.invalid/alpha:1",
                    "user": self.owner,
                    "depends_on": {"beta": {}},
                    "volumes": [
                        {"type": "volume", "source": "access", "target": "/access", "volume": {}},
                        {"type": "volume", "source": "data", "target": "/data"},
                        {"type": "volume", "source": "shared", "target": "/shared", "read_only": True},
                    ],
                },
                "beta": {"image": "example.invalid/beta:1"},
            },
            # As Compose renders them: each name pinned to the project, and one external volume that no project owns.
            "volumes": {
                "access": {"name": f"{PROJECT}_access", "driver": "local", "driver_opts": {"type": "none", "o": "bind", "device": str(self.access)}},
                "data": {"name": f"{PROJECT}_data"},
                "shared": {"name": "synthetic_shared", "external": True},
            },
            "networks": {"default": {"name": f"{PROJECT}_default", "ipam": {}}},
        }
        self.volumes: dict[str, Any] = {
            f"{PROJECT}_access": {
                "Name": f"{PROJECT}_access",
                "Driver": "local",
                "Options": {"type": "none", "o": "bind", "device": str(self.access)},
                "Labels": {"com.docker.compose.project": PROJECT},
            },
            f"{PROJECT}_data": {"Name": f"{PROJECT}_data", "Driver": "local", "Options": None, "Labels": {"com.docker.compose.project": PROJECT}},
        }
        self.created = {"alpha": self.container("alpha"), "beta": self.container("beta")}
        self.engine = Engine(self)

    def volume(self, name: str) -> dict[str, Any]:
        """A volume as Docker shows it: the case's volume, or for another project's name the case's volume of that key with that project's label."""
        if name in self.volumes:
            return dict(self.volumes[name])
        project, key = name.rsplit("_", 1)
        volume: dict[str, Any] = copy.deepcopy(self.volumes[f"{PROJECT}_{key}"]) | {"Name": name}
        volume["Labels"] = {"com.docker.compose.project": project}
        return volume

    def close(self) -> None:
        self.listener.close()

    def write_host(self) -> None:
        (self.compose / "host.env").write_text("".join(f"{name}={value}\n" for name, value in self.host.items()))

    def container(self, service: str) -> dict[str, Any]:
        labels = {
            "com.docker.compose.project": PROJECT,
            "com.docker.compose.service": service,
            "com.docker.compose.oneoff": "False",
            "com.docker.compose.project.config_files": "-",
            **IMAGE_LABELS,
        }
        environment = [*IMAGE_ENV]
        mounts: list[dict[str, Any]] = []
        if service == "alpha":
            environment += [
                "MODE=plain",
                f"NAME_OF_PROJECT={PROJECT}",
                "COMMIT=abc123",
                "LISTEN=0.0.0.0",
                "LITERAL=$HOME",
                f"SECRETS_DIR={self.secrets}",
            ]
            mounts = [
                {"Type": "bind", "Source": str(self.secret), "Destination": "/run/secrets/alpha_key", "RW": False},
                {"Type": "bind", "Source": str(self.socket_path), "Destination": "/var/run/docker.sock", "RW": False},
                {"Type": "volume", "Name": f"{PROJECT}_access", "Source": "/var/lib/docker/volumes/a/_data", "Destination": "/access"},
                {"Type": "volume", "Name": f"{PROJECT}_data", "Source": "/var/lib/docker/volumes/b/_data", "Destination": "/data"},
            ]
        return {
            "Image": IMAGE,
            "Config": {"Env": environment, "Labels": labels, "User": self.owner if service == "alpha" else ""},
            "HostConfig": {"VolumesFrom": None},
            "Mounts": mounts,
            "State": {"Status": "created"},
        }

    def request(self, step: str = "start", services: tuple[str, ...] = ("alpha",)) -> guard.Request:
        return guard.Request(
            step=step,
            compose_directory=self.compose,
            project=PROJECT,
            docker=str(self.docker),
            docker_host=DAEMON,
            limits_text="",
            services=services,
            secret_users={},
            root_owner=self.owner,
            host_paths={str(self.socket_path): "socket"},
        )

    def run(self, step: str = "start", services: tuple[str, ...] = ("alpha",)) -> list[str]:
        return guard.start(self.engine, self.request(step, services))


def timed(case: Case, now: list[float], given: list[float], seconds_of_a_create: float) -> guard.Runner:
    """The case's engine on a clock (``now``) that each create moves on. ``given`` gets the deadline of each create and start."""

    def call(arguments: list[str], data: str | None, seconds: float) -> tuple[int, str, str]:
        if "up" in arguments or "start" in arguments:
            given.append(seconds)
        if "up" in arguments:
            now[0] += seconds_of_a_create
        return case.engine(arguments, data, seconds)

    return call


class CreatedCheckTest(unittest.TestCase):
    def case(self) -> Case:
        scratch = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(scratch.cleanup)
        case = Case(Path(scratch.name))
        self.addCleanup(case.close)
        return case

    def refused(self, case: Case, change: Callable[[Case], None] | None = None, before: dict[str, dict[str, Any]] | None = None) -> str:
        """Run the start after ``change`` and assert that it refused, started nothing and removed exactly the containers that it created."""
        if change is not None:
            change(case)
        case.engine.containers.update(before or {})
        with self.assertRaises(guard.Refusal) as caught:
            case.run()
        message = str(caught.exception)
        self.assertEqual([], case.engine.started, "a container started after the check refused")
        created = [name for name in (f"{index:064x}" for index in range(1, case.engine.counter + 1))]
        self.assertTrue(created, "the guard refused before Compose created any container")
        self.assertEqual(sorted(created), sorted(case.engine.removed), "the refusal did not remove exactly the containers that this call created")
        for text in (PLANTED, str(case.folder), "alpha", "beta"):
            self.assertNotIn(text, message, "the refusal names a path, a value or a name")
        return message

    def test_a_valid_start_checks_the_created_containers_and_starts_only_the_selected_services(self) -> None:
        case = self.case()
        self.assertEqual(["alpha"], case.run())
        self.assertEqual(["alpha", "beta"], sorted(case.engine.started))
        self.assertEqual([], [key for key, project in case.engine.removed_projects.items() if project == PROJECT], "a real container was removed")
        compose_calls = [call[call.index("--project-name") + 2 :] for call in case.engine.calls if "compose" in call and PROJECT in call]
        create = next(call for call in compose_calls if call[0] == "up")
        self.assertEqual(["--", "alpha"], create[-2:], "the create does not name the services after --")
        real = [call for call in case.engine.calls if TRIAL not in call and not any(TRIAL in str(word) for word in call)]
        real = real[next(index for index, call in enumerate(real) if "compose" in call and "up" in call) :]
        order = [call[3] if call[3] != "compose" else call[call.index("--project-name") + 2] for call in real]
        self.assertLess(order.index("up"), order.index("inspect"))
        self.assertLess(order.index("inspect"), order.index("start"))
        self.assertEqual(1, order.count("inspect"), "the containers were not read with one inspect")

    def test_an_extended_file_s_environment_refuses(self) -> None:
        self.refused(self.case(), lambda case: case.created["alpha"]["Config"]["Env"].append("REVIEW_KEY=review_value"))

    def test_a_label_file_s_label_refuses(self) -> None:
        self.refused(self.case(), lambda case: case.created["alpha"]["Config"]["Labels"].update({"review.label": "review_value"}))

    def test_a_label_of_another_project_a_one_off_or_an_unknown_service_is_a_labels_problem(self) -> None:
        """The listing of the project's containers already filters by the project and one-off labels, so these are held at the rule itself."""
        case = self.case()
        request = case.request()
        image = {"Config": {"Labels": IMAGE_LABELS}}
        model = {"services": case.model["services"]}
        self.assertFalse(guard.labels_problem(case.created["beta"], image, model, request))
        for key, value in (("com.docker.compose.project", "other"), ("com.docker.compose.oneoff", "True"), ("com.docker.compose.service", "unknown")):
            with self.subTest(key):
                container = copy.deepcopy(case.created["beta"])
                container["Config"]["Labels"][key] = value
                self.assertTrue(guard.labels_problem(container, image, model, request))

    def test_a_linked_env_file_refuses_and_its_values_are_no_source(self) -> None:
        def change(case: Case) -> None:
            alternate = case.folder / "alternate.env"
            alternate.write_text("REVIEW_KEY=review_value\n")
            (case.compose / "heavy.env").symlink_to(alternate)
            case.created["alpha"]["Config"]["Env"].append("REVIEW_KEY=review_value")

        case = self.case()
        change(case)
        with self.assertRaises(guard.Refusal) as caught:
            case.run()
        self.assertEqual("settings", caught.exception.code)
        self.assertEqual((0, []), (case.engine.counter, case.engine.started), "the linked file was read or a container was created")
        (case.compose / "heavy.env").unlink()
        self.refused(case)

    def test_a_docker_client_variable_that_compose_read_refuses(self) -> None:
        def change(case: Case) -> None:
            path = case.compose / "services" / "alpha.yml"
            path.write_text(path.read_text().replace("MODE: plain", "MODE: ${DOCKER_CLI_PLUGIN_ORIGINAL_CLI_COMMAND}"))
            environment = case.created["alpha"]["Config"]["Env"]
            environment[environment.index("MODE=plain")] = "MODE=/usr/local/bin/docker"

        self.refused(self.case(), change)

    def test_a_value_that_differs_from_its_setting_refuses(self) -> None:
        def change(case: Case) -> None:
            environment = case.created["alpha"]["Config"]["Env"]
            environment[environment.index("COMMIT=abc123")] = "COMMIT=unknown"

        self.refused(self.case(), change)

    def test_a_folder_in_place_of_a_socket_refuses(self) -> None:
        def change(case: Case) -> None:
            case.listener.close()
            case.socket_path.unlink()
            case.socket_path.mkdir()

        self.refused(self.case(), change)

    def test_volumes_from_refuses(self) -> None:
        self.refused(self.case(), lambda case: case.created["alpha"]["HostConfig"].update({"VolumesFrom": ["other_fixture"]}))

    def test_a_bind_outside_the_allowed_roots_refuses(self) -> None:
        def change(case: Case) -> None:
            outside = case.folder / "outside.txt"
            outside.write_text(PLANTED)
            case.created["alpha"]["Mounts"].append({"Type": "bind", "Source": str(outside), "Destination": "/outside"})

        self.refused(self.case(), change)

    def test_the_record_folder_of_the_secrets_folder_is_the_one_folder_there_that_a_service_mounts_whole(self) -> None:
        def mounted(name: str) -> Callable[[Case], None]:
            def change(case: Case) -> None:
                case.created["alpha"]["Mounts"].append({"Type": "bind", "Source": str(case.secrets / name), "Destination": "/run/record", "RW": False})

            return change

        good = self.case()
        (good.secrets / guard.RECORD_FOLDER).mkdir()
        mounted(guard.RECORD_FOLDER)(good)
        self.assertEqual(["alpha"], good.run())
        for label, name in (("missing", guard.RECORD_FOLDER), ("link", guard.RECORD_FOLDER), ("file", guard.RECORD_FOLDER), ("another folder", "other_state")):
            with self.subTest(case=label):
                case = self.case()
                if label == "link":
                    (case.folder / "real").mkdir()
                    (case.secrets / name).symlink_to(case.folder / "real")
                if label == "file":
                    (case.secrets / name).write_text(PLANTED)
                if label == "another folder":
                    (case.secrets / name).mkdir()
                self.refused(case, mounted(name))

    def test_a_start_that_leaves_every_service_out_refuses_before_any_create(self) -> None:
        case = self.case()
        with self.assertRaises(guard.Refusal) as caught:
            guard.start(case.engine, replace(case.request(services=()), leave_out=("alpha", "beta")))
        self.assertEqual("nothing_left", caught.exception.code)
        self.assertEqual((0, []), (case.engine.counter, case.engine.started))
        one = self.case()
        self.assertEqual(["alpha"], guard.start(one.engine, replace(one.request(services=()), leave_out=("beta",))))

    def test_one_deadline_bounds_the_creates_and_the_start_and_none_is_sent_after_it(self) -> None:
        """The clock of the guard moves with the calls: each create or start gets only the time left, and past the deadline the start is refused."""
        for label, seconds_of_a_create, code in (
            ("in time", 100.0, None),
            ("the trial took it all", 600.0, "create"),
            ("the creates took it all", 300.0, "late"),
        ):
            with self.subTest(case=label):
                case = self.case()
                now = [1000.0]
                given: list[float] = []

                call = timed(case, now, given, seconds_of_a_create)
                request = replace(case.request(), start_seconds=600)
                with mock.patch("scripts.stack.guard.compose_guard.time.monotonic", side_effect=lambda now=now: now[0]):
                    if code is None:
                        self.assertEqual(["alpha"], guard.start(call, request))
                        self.assertEqual([600.0, 500.0, 400.0], given)
                        continue
                    with self.assertRaises(guard.Refusal) as caught:
                        guard.start(call, request)
                self.assertEqual(code, caught.exception.code)
                self.assertEqual([], case.engine.started)
                self.assertEqual({}, case.engine.containers, "a container of this start is left")

    def test_a_missing_or_linked_or_open_secret_file_refuses(self) -> None:
        for fault in ("missing", "link", "mode"):
            with self.subTest(fault=fault):
                case = self.case()
                if fault == "missing":
                    case.secret.unlink()
                elif fault == "link":
                    other = case.secrets / "other"
                    case.secret.rename(other)
                    case.secret.symlink_to(other)
                else:
                    case.secret.chmod(0o440)
                self.refused(case)

    def test_a_bind_volume_whose_folder_is_missing_or_not_a_setting_s_folder_refuses(self) -> None:
        for fault in ("missing", "other"):
            with self.subTest(fault=fault):
                case = self.case()
                if fault == "missing":
                    case.access.rmdir()
                else:
                    other = case.folder / "other"
                    other.mkdir()
                    case.volumes[f"{PROJECT}_access"]["Options"]["device"] = str(other)
                self.refused(case)

    def test_an_inspect_reply_that_is_not_whole_refuses(self) -> None:
        for kind, reply in (("inspect", (0, "a warning")), ("inspect", (1, "")), ("image", (0, "a warning")), ("volume", (1, ""))):
            with self.subTest(kind=kind, reply=reply):
                case = self.case()
                case.engine.replies[kind] = reply
                self.refused(case)

    def test_an_inspect_reply_with_a_repeated_entry_refuses(self) -> None:
        for kind in ("inspect", "image", "volume"):
            with self.subTest(kind=kind):
                case = self.case()
                case.engine.doubled.add(kind)
                self.assertIn("(refusal read)", self.refused(case))

    def test_a_mount_of_another_type_than_a_bind_a_volume_or_tmpfs_refuses(self) -> None:
        for kind in ("image", "npipe", "cluster"):
            with self.subTest(kind=kind):
                change = lambda case, kind=kind: case.created["alpha"]["Mounts"].append({"Type": kind, "Source": "", "Destination": "/other"})  # noqa: E731
                self.assertIn("(refusal volume)", self.refused(self.case(), change))

    def test_the_start_names_only_the_services_that_compose_selected(self) -> None:
        case = self.case()
        case.model["services"]["gamma"] = {"image": "example.invalid/gamma:1"}
        self.assertEqual(["alpha"], case.run())
        self.assertEqual(["alpha", "beta"], sorted(case.engine.started), "the start names a service that Compose did not select")

    def test_an_unreadable_services_folder_or_a_file_in_its_place_refuses(self) -> None:
        def unreadable(case: Case) -> None:
            (case.compose / "services").chmod(0)
            self.addCleanup((case.compose / "services").chmod, 0o755)

        def replaced(case: Case) -> None:
            (case.compose / "services" / "alpha.yml").unlink()
            (case.compose / "services").rmdir()
            (case.compose / "services").write_text("")

        for label, change in (("unreadable", unreadable), ("file in place", replaced)):
            with self.subTest(label):
                self.assertIn("(refusal environment)", self.refused(self.case(), change))

    def test_a_refusal_removes_only_the_containers_of_this_call(self) -> None:
        case = self.case()
        old = case.container("beta")
        old["Id"] = OLD_ID
        old["State"]["Status"] = "running"
        case.created["alpha"]["Config"]["Env"].append("REVIEW_KEY=review_value")
        self.refused(case, before={OLD_ID: old})
        self.assertIn(OLD_ID, case.engine.containers)
        self.assertNotIn(OLD_ID, case.engine.removed)

    def test_a_refusal_before_the_create_creates_and_removes_nothing(self) -> None:
        case = self.case()
        (case.compose / "host.env").write_text("BAD LINE\n")
        with self.assertRaises(guard.Refusal):
            case.run()
        self.assertEqual(0, case.engine.counter)
        self.assertEqual([], case.engine.removed)


class JobStepTest(unittest.TestCase):
    """The ``job`` step of a one-off (owner decision of Dec 8 2026, Q9): the named service alone is created anew, with no service it depends on, checked
    as every start is, handed to the caller's hook by its container ID, and then started by that ID without a wait."""

    def case(self) -> Case:
        scratch = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(scratch.cleanup)
        case = Case(Path(scratch.name))
        self.addCleanup(case.close)
        return case

    def real(self, case: Case) -> list[str]:
        return [key for key, value in case.engine.containers.items() if project_of(value) == PROJECT]

    def compose_calls(self, case: Case, project: str, verb: str) -> list[list[str]]:
        tails = [call[call.index("--project-name") + 2 :] for call in case.engine.calls if "--project-name" in call and project in call]
        return [tail for tail in tails if tail[0] == verb]

    def test_the_service_alone_is_created_checked_and_started_by_its_id_without_a_wait(self) -> None:
        case = self.case()
        seen: list[tuple[list[str], list[str]]] = []

        def hook(created: Sequence[str]) -> None:
            seen.append((list(created), list(case.engine.started_ids)))

        self.assertEqual(["alpha"], guard.start(case.engine, case.request("job"), before_start=hook))
        for project, flag in ((TRIAL, "--no-recreate"), (PROJECT, "--no-recreate")):
            with self.subTest(project):
                (create,) = self.compose_calls(case, project, "up")
                self.assertEqual(["up", "--no-start", flag, "--no-deps", "--", "alpha"], create)
        (identifier,) = self.real(case)
        self.assertEqual([([identifier], [])], seen, "the hook did not get the created container before its start")
        self.assertEqual([identifier], case.engine.started_ids)
        self.assertEqual(([], []), (case.engine.started, self.compose_calls(case, PROJECT, "start")), "a dependency or a wait came with the start")
        self.assertEqual(["alpha"], [value["Config"]["Labels"]["com.docker.compose.service"] for value in case.engine.containers.values()])

    def test_a_container_of_the_service_that_this_start_did_not_create_refuses_the_job_and_stays(self) -> None:
        for state in ("exited", "created", "running"):
            with self.subTest(state):
                case = self.case()
                old = case.engine.made("alpha", PROJECT) | {"Id": OLD_ID}
                old["State"]["Status"] = state
                case.engine.containers[OLD_ID] = old
                seen: list[Sequence[str]] = []
                with self.assertRaises(guard.Refusal) as caught:
                    guard.start(case.engine, case.request("job"), before_start=seen.append)
                self.assertEqual("exists", caught.exception.code)
                self.assertEqual(([], [], [OLD_ID]), (seen, case.engine.started_ids, self.real(case)))
                self.assertNotIn(OLD_ID, case.engine.removed)
                self.assertEqual([], self.compose_calls(case, PROJECT, "up"), "the real project was created beside the earlier container")

    def test_a_create_that_makes_two_containers_refuses_the_job_and_removes_both(self) -> None:
        case = self.case()
        case.engine.created_twice.add("alpha")
        with self.assertRaises(guard.Refusal) as caught:
            guard.start(case.engine, case.request("job"))
        self.assertEqual(("create", [], []), (caught.exception.code, case.engine.started_ids, self.real(case)))

    def test_a_dependency_s_running_container_is_neither_checked_nor_touched(self) -> None:
        """The job starts no dependency, so what an earlier start left of one neither refuses the job nor changes."""
        case = self.case()
        other = case.engine.made("beta", PROJECT) | {"Id": OLD_ID}
        other["Config"]["Env"].append("REVIEW_KEY=review_value")
        case.engine.containers[OLD_ID] = other
        self.assertEqual(["alpha"], guard.start(case.engine, case.request("job")))
        self.assertNotIn(OLD_ID, [*case.engine.started_ids, *case.engine.removed])
        self.assertIn(OLD_ID, case.engine.containers)

    def test_a_refused_check_calls_no_hook_and_starts_nothing(self) -> None:
        case = self.case()
        case.created["alpha"]["Config"]["Env"].append("REVIEW_KEY=review_value")
        seen: list[Sequence[str]] = []
        with self.assertRaises(guard.Refusal) as caught:
            guard.start(case.engine, case.request("job"), before_start=seen.append)
        self.assertEqual(("environment", [], [], []), (caught.exception.code, seen, case.engine.started_ids, self.real(case)))

    def test_a_hook_that_raises_removes_the_created_container_and_starts_nothing(self) -> None:
        for error in (RuntimeError("a planted error of the hook"), SystemExit(1)):
            with self.subTest(error=type(error).__name__):
                case = self.case()

                def hook(created: Sequence[str], error: BaseException = error) -> None:
                    raise error

                with self.assertRaises(type(error)):
                    guard.start(case.engine, case.request("job"), before_start=hook)
                self.assertEqual(([], []), (case.engine.started_ids, self.real(case)))

    def test_an_error_that_is_no_refusal_after_the_real_create_removes_what_the_call_made(self) -> None:
        case = self.case()
        case.engine.exploding.add((PROJECT, "inspect"))
        with self.assertRaises(RuntimeError):
            guard.start(case.engine, case.request("job"))
        self.assertEqual(([], []), (case.engine.started_ids, self.real(case)))

    def test_a_failed_start_by_id_is_the_start_refusal(self) -> None:
        case = self.case()
        case.engine.failing_start = True
        with self.assertRaises(guard.Refusal) as caught:
            guard.start(case.engine, case.request("job"))
        self.assertEqual("start", caught.exception.code)

    def test_a_job_names_one_service_exactly(self) -> None:
        for services in ((), ("alpha", "beta")):
            with self.subTest(services=services):
                case = self.case()
                with self.assertRaises(guard.Refusal) as caught:
                    guard.start(case.engine, case.request("job", services))
                self.assertEqual(("request", []), (caught.exception.code, case.engine.calls))


def changed_reply(case: Case, kind: list[str], edit: Callable[[dict[str, Any]], object]) -> None:
    """Change what the engine replies to the inspect ``kind`` about the real project's objects; the engine's own state stays."""
    ordinary = case.engine.docker

    def docker(words: list[str], data: str | None) -> tuple[int, str, str]:
        status, output, errors = ordinary(words, data)
        if words[: len(kind)] != kind:
            return status, output, errors
        found = copy.deepcopy(json.loads(output))
        for item in found:
            if (item.get("Labels") or (item.get("Config") or {}).get("Labels") or {}).get("com.docker.compose.project") == PROJECT:
                edit(item)
        return status, json.dumps(found), errors

    case.engine.docker = docker  # type: ignore[method-assign]


class IncompleteReplyTest(unittest.TestCase):
    """Round 1 of the Q9 review (H1): a reply that leaves out a field the check reads skips that check, so it refuses before any start."""

    def case(self) -> Case:
        scratch = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(scratch.cleanup)
        case = Case(Path(scratch.name))
        self.addCleanup(case.close)
        return case

    def refused(self, kind: list[str], edit: Callable[[dict[str, Any]], object]) -> None:
        for step in ("job", "start"):
            with self.subTest(step=step):
                case = self.case()
                changed_reply(case, kind, edit)
                with self.assertRaises(guard.Refusal) as caught:
                    guard.start(case.engine, case.request(step))
                self.assertEqual("read", caught.exception.code)
                self.assertEqual(([], []), (case.engine.started_ids, case.engine.started))
                self.assertEqual([], [key for key, value in case.engine.containers.items() if project_of(value) == PROJECT])

    def test_a_container_reply_that_omits_a_field_refuses(self) -> None:
        omissions: dict[str, Callable[[dict[str, Any]], object]] = {
            "the service label": lambda item: item["Config"]["Labels"].pop("com.docker.compose.service"),
            "the environment": lambda item: item["Config"].pop("Env"),
            "the host settings": lambda item: item.pop("HostConfig"),
            "the volumes taken from another": lambda item: item["HostConfig"].pop("VolumesFrom"),
            "the mounts": lambda item: item.pop("Mounts"),
            "a mount's type": lambda item: [mount.pop("Type") for mount in item["Mounts"]] or item.pop("Mounts"),
            "a mount's destination": lambda item: [mount.pop("Destination") for mount in item["Mounts"]] or item.pop("Mounts"),
        }
        for label, edit in omissions.items():
            with self.subTest(label):
                self.refused(["inspect", "--type", "container"], edit)

    def test_a_volume_reply_that_omits_its_options_refuses(self) -> None:
        ordinary = self.case

        def case() -> Case:
            made = ordinary()
            for volume in made.volumes.values():
                volume.pop("Options")
            return made

        self.case = case  # type: ignore[method-assign]
        self.refused(["image", "none"], lambda item: None)

    def test_a_created_container_that_the_reply_gives_to_another_service_refuses(self) -> None:
        case = self.case()
        changed_reply(case, ["inspect", "--type", "container"], lambda item: item["Config"]["Labels"].update({"com.docker.compose.service": "other"}))
        with self.assertRaises(guard.Refusal) as caught:
            guard.start(case.engine, case.request("job"))
        self.assertEqual(("read", []), (caught.exception.code, case.engine.started_ids))


def signal_during_removal(case: Case, project: str) -> None:
    """A termination signal arrives while the engine removes a container of ``project``."""
    ordinary = case.engine.docker

    def docker(words: list[str], data: str | None) -> tuple[int, str, str]:
        if words[:1] == ["rm"] and [name for name in words if name in case.engine.containers and project_of(case.engine.containers[name]) == project]:
            signal.raise_signal(signal.SIGTERM)
        return ordinary(words, data)

    case.engine.docker = docker  # type: ignore[method-assign]


class InterruptedCreateTest(unittest.TestCase):
    """Round 1 of the Q9 review (M1): a create that succeeded before its client raised, and a stop signal during a removal, leave no container, or the
    refusal says that the removal is unproven."""

    def case(self) -> Case:
        scratch = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(scratch.cleanup)
        case = Case(Path(scratch.name))
        self.addCleanup(case.close)
        return case

    def raising_after_create(self, case: Case, failing: str, error: BaseException) -> None:
        creating = case.engine.compose

        def compose(tail: list[str], data: str | None, project: str) -> tuple[int, str, str]:
            reply = creating(tail, data, project)
            if project == failing and tail[0] == "up":
                raise error
            return reply

        case.engine.compose = compose  # type: ignore[method-assign]

    def left(self, case: Case, project: str) -> list[str]:
        return [key for key, value in case.engine.containers.items() if project_of(value) == project]

    def test_a_create_whose_client_raised_leaves_no_container_in_either_project(self) -> None:
        for step in ("job", "group"):
            for project in (PROJECT, TRIAL):
                for error in (RuntimeError("a planted error of the client"), SystemExit(1)):
                    with self.subTest(step=step, project=project, error=type(error).__name__):
                        case = self.case()
                        self.raising_after_create(case, project, error)
                        with self.assertRaises(type(error)):
                            guard.start(case.engine, case.request(step))
                        self.assertEqual(([], []), (self.left(case, project), case.engine.started_ids))

    def test_a_removal_that_fails_after_such_a_create_is_the_removal_refusal(self) -> None:
        case = self.case()
        self.raising_after_create(case, PROJECT, RuntimeError("a planted error of the client"))
        ordinary = case.engine.docker

        def docker(words: list[str], data: str | None) -> tuple[int, str, str]:
            if words[:1] == ["rm"] and set(words) & set(self.left(case, PROJECT)):
                return 1, "", "the removal failed"
            return ordinary(words, data)

        case.engine.docker = docker  # type: ignore[method-assign]
        with self.assertRaises(guard.Refusal) as caught:
            guard.start(case.engine, case.request("job"))
        self.assertEqual("removal", caught.exception.code)

    def test_a_stop_signal_during_the_trial_s_network_removal_is_delivered_after_its_volumes_are_removed_too(self) -> None:
        case = self.case()

        def stopped(number: int, _frame: object) -> None:
            signal.signal(number, signal.SIG_IGN)
            raise SystemExit(1)

        previous = signal.signal(signal.SIGTERM, stopped)
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        ordinary = case.engine.docker

        def docker(words: list[str], data: str | None) -> tuple[int, str, str]:
            if words[:2] == ["network", "rm"]:
                signal.raise_signal(signal.SIGTERM)
            return ordinary(words, data)

        case.engine.docker = docker  # type: ignore[method-assign]
        with self.assertRaises(SystemExit):
            guard.start(case.engine, case.request("job"))
        self.assertEqual(sorted([f"{TRIAL}_access", f"{TRIAL}_data"]), sorted(case.engine.removed_volumes))
        self.assertEqual([], [key for key, value in case.engine.containers.items() if project_of(value) == PROJECT], "the real project was created")

    def test_a_cleanup_that_cannot_list_the_containers_is_the_removal_refusal(self) -> None:
        for label, reply in (("a failed listing", (1, "", "no daemon")), ("a client that raises", None)):
            with self.subTest(label):
                case = self.case()
                self.raising_after_create(case, PROJECT, RuntimeError("a planted error of the client"))
                ordinary = case.engine.docker

                def docker(
                    words: list[str], data: str | None, case: Case = case, reply: tuple[int, str, str] | None = reply, ordinary: Any = ordinary
                ) -> tuple[int, str, str]:
                    if words[:1] == ["ps"] and f"label=com.docker.compose.project={PROJECT}" in words and self.left(case, PROJECT):
                        if reply is None:
                            raise OSError("a planted error of the client")
                        return reply
                    listing: tuple[int, str, str] = ordinary(words, data)
                    return listing

                case.engine.docker = docker  # type: ignore[method-assign]
                with self.assertRaises(guard.Refusal) as caught:
                    guard.start(case.engine, case.request("job"))
                self.assertEqual("removal", caught.exception.code)

    def test_a_stop_signal_during_a_removal_is_delivered_after_it(self) -> None:
        for project in (PROJECT, TRIAL):
            with self.subTest(project):
                case = self.case()

                def stopped(number: int, _frame: object) -> None:
                    signal.signal(number, signal.SIG_IGN)
                    raise SystemExit(1)

                previous = signal.signal(signal.SIGTERM, stopped)
                self.addCleanup(signal.signal, signal.SIGTERM, previous)
                signal_during_removal(case, project)

                def hook(created: Sequence[str]) -> None:
                    raise RuntimeError("a planted error of the hook")

                with self.assertRaises(SystemExit):
                    guard.start(case.engine, case.request("job"), before_start=hook)
                self.assertEqual([], self.left(case, project), "the stop signal cut the removal short")


TRIAL = f"{PROJECT}-guardtrial"


LEFT_ID = "e" * 64


class TrialProjectTest(unittest.TestCase):
    """Owner decision of Dec 5 2026 13:43 PST: the guard first creates the selected services from the same render in the trial project
    ``<project>-guardtrial``, checks those containers and removes them, with the networks and volumes that create made, by their IDs and names, also on
    a refusal or any error; only after they pass does it create (replacing a running container) and start in the real project and check again."""

    def case(self) -> Case:
        scratch = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(scratch.cleanup)
        case = Case(Path(scratch.name))
        self.addCleanup(case.close)
        return case

    def running_alpha(self, case: Case) -> None:
        old = case.engine.made("alpha", PROJECT) | {"Id": OLD_ID}
        old["State"]["Status"] = "running"
        case.engine.containers[OLD_ID] = old

    def test_a_valid_start_checks_the_trial_first_removes_all_it_made_and_then_creates_checks_and_starts_the_real_project(self) -> None:
        case = self.case()
        self.assertEqual(["alpha"], case.run())
        projects = [project for project, _ in case.engine.up_models]
        self.assertEqual([TRIAL, PROJECT], projects, "the trial was not created before the real project, or not once")
        trial_ids = [key for key, project in case.engine.removed_projects.items() if project == TRIAL]
        self.assertEqual(2, len(trial_ids), "the trial's two containers were not removed")
        self.assertEqual([], [key for key, project in case.engine.removed_projects.items() if project != TRIAL], "a real container was removed")
        self.assertEqual([], [key for key, value in case.engine.containers.items() if project_of(value) == TRIAL], "a trial container is left")
        self.assertEqual([f"{TRIAL}_default"], case.engine.removed_networks)
        self.assertEqual(sorted([f"{TRIAL}_access", f"{TRIAL}_data"]), sorted(case.engine.removed_volumes))
        self.assertEqual({f"{PROJECT}_default": PROJECT, f"{PROJECT}_access": PROJECT, f"{PROJECT}_data": PROJECT}, case.engine.networks | case.engine.volumes)
        words = [" ".join(call[3:]) for call in case.engine.calls]
        trial_create = next(index for index, text in enumerate(words) if f"--project-name {TRIAL}" in text and " up " in text)
        removal = next(index for index, text in enumerate(words) if text.startswith("rm "))
        real_create = next(index for index, text in enumerate(words) if f"--project-name {PROJECT} " in text and " up " in text)
        real_start = next(index for index, text in enumerate(words) if " start " in f" {text} " and "--attach" not in text)
        self.assertLess(trial_create, removal)
        self.assertLess(removal, real_create, "the real project was created before the trial was removed")
        self.assertLess(real_create, real_start)
        self.assertEqual(2, sum(1 for text in words if text.startswith("inspect --type container")), "the trial and the real create are not each read")
        self.assertEqual(["alpha", "beta"], sorted(case.engine.started))

    def test_the_trial_create_replaces_no_container_and_names_the_services_after_a_double_dash(self) -> None:
        for step, services, flags in (
            ("start", ("alpha",), ["--no-recreate", "--", "alpha"]),
            ("group", ("alpha",), ["--no-recreate", "--", "alpha"]),
            ("recreate", ("alpha",), ["--no-recreate", "--no-deps", "--", "alpha"]),
            ("job", ("alpha",), ["--no-recreate", "--no-deps", "--", "alpha"]),
        ):
            with self.subTest(step):
                case = self.case()
                case.run(step, services)
                trial = next(call for call in case.engine.calls if f"{TRIAL}" in call and "up" in call)
                self.assertEqual(flags, trial[trial.index("--no-start") + 1 :])

    def test_the_trial_render_is_the_real_one_with_the_trial_s_own_networks_and_volumes_and_no_copy_into_a_volume(self) -> None:
        """Compose's render pins each network and volume name to the real project; the trial's copy names them for the trial so its create never
        creates or changes a real one, keeps an external volume by its name, and adds nocopy to every volume mount so the create copies no image data
        into a volume. Nothing else of the render changes."""
        case = self.case()
        case.run()
        trial = next(model for project, model in case.engine.up_models if project == TRIAL)
        real = next(model for project, model in case.engine.up_models if project == PROJECT)
        self.assertEqual({"default": {"name": f"{TRIAL}_default", "ipam": {}}}, trial["networks"])
        self.assertEqual(f"{TRIAL}_access", trial["volumes"]["access"]["name"])
        self.assertEqual(real["volumes"]["access"]["driver_opts"], trial["volumes"]["access"]["driver_opts"])
        self.assertEqual(f"{TRIAL}_data", trial["volumes"]["data"]["name"])
        self.assertEqual({"name": "synthetic_shared", "external": True}, trial["volumes"]["shared"])
        mounts = trial["services"]["alpha"]["volumes"]
        self.assertEqual([True, True, True], [mount["volume"]["nocopy"] for mount in mounts])
        self.assertEqual(True, mounts[2]["read_only"])
        for model in (trial, real):
            for mount in model["services"]["alpha"]["volumes"]:
                mount.pop("volume", None)
            model.pop("networks")
            model.pop("volumes")
        self.assertEqual(real, trial, "the trial's render differs from the real one in more than its networks, volumes and nocopy")

    def test_a_refused_trial_keeps_the_running_container_of_a_changed_service_and_never_creates_in_the_real_project(self) -> None:
        case = self.case()
        self.running_alpha(case)
        case.created["alpha"]["Config"]["Env"].append("REVIEW_KEY=review_value")
        with self.assertRaises(guard.Refusal) as caught:
            case.run()
        self.assertEqual("environment", caught.exception.code)
        self.assertIn(OLD_ID, case.engine.containers, "the running container of the refused service is gone")
        self.assertEqual("running", case.engine.containers[OLD_ID]["State"]["Status"])
        self.assertEqual([TRIAL], [project for project, _ in case.engine.up_models], "the real project was created after a refused trial")
        self.assertEqual([], case.engine.started)
        self.assertEqual({TRIAL}, set(case.engine.removed_projects.values()))
        self.assertEqual([], [key for key, value in case.engine.containers.items() if project_of(value) == TRIAL])
        self.assertEqual([f"{TRIAL}_default"], case.engine.removed_networks)

    def test_an_error_during_the_trial_still_removes_everything_the_trial_made(self) -> None:
        case = self.case()
        case.engine.exploding.add((TRIAL, "inspect"))
        with self.assertRaises(RuntimeError):
            case.run()
        self.assertEqual([], [key for key, value in case.engine.containers.items() if project_of(value) == TRIAL])
        self.assertEqual([f"{TRIAL}_default"], case.engine.removed_networks)
        self.assertEqual(sorted([f"{TRIAL}_access", f"{TRIAL}_data"]), sorted(case.engine.removed_volumes))
        self.assertEqual([TRIAL], [project for project, _ in case.engine.up_models])

    def test_a_failed_trial_create_refuses_and_removes_what_it_made(self) -> None:
        case = self.case()
        case.engine.failing_after_create.add("alpha")
        with self.assertRaises(guard.Refusal) as caught:
            case.run()
        self.assertEqual("create", caught.exception.code)
        self.assertEqual([TRIAL], [project for project, _ in case.engine.up_models])
        self.assertEqual({TRIAL}, set(case.engine.removed_projects.values()))
        self.assertEqual([f"{TRIAL}_default"], case.engine.removed_networks)

    def test_a_network_or_volume_of_the_trial_that_an_earlier_call_left_is_kept_and_only_this_call_s_are_removed(self) -> None:
        case = self.case()
        case.engine.volumes[f"{TRIAL}_data"] = TRIAL
        case.run()
        self.assertEqual([f"{TRIAL}_access"], case.engine.removed_volumes)
        self.assertIn(f"{TRIAL}_data", case.engine.volumes)

    def test_a_failed_removal_of_a_trial_network_or_volume_refuses_before_the_real_project(self) -> None:
        for kind in ("network", "volume"):
            with self.subTest(kind):
                case = self.case()
                case.engine.failing_removals.add(kind)
                with self.assertRaises(guard.Refusal) as caught:
                    case.run()
                self.assertEqual("removal", caught.exception.code)
                self.assertEqual([TRIAL], [project for project, _ in case.engine.up_models], "the real project was created after a failed removal")
                self.assertEqual([], case.engine.started)

    def test_a_container_of_the_trial_project_that_an_earlier_call_left_is_kept(self) -> None:
        case = self.case()
        left = case.engine.made("alpha", TRIAL) | {"Id": LEFT_ID}
        left["Config"]["Labels"]["com.docker.compose.service"] = "left_behind"
        case.engine.containers[LEFT_ID] = left
        self.assertEqual(["alpha"], case.run())
        self.assertIn(LEFT_ID, case.engine.containers, "the trial removed a container that an earlier call left")
        self.assertNotIn(LEFT_ID, case.engine.removed)

    def test_a_container_of_a_selected_service_that_an_earlier_trial_left_refuses_the_start_and_is_neither_replaced_nor_removed(self) -> None:
        # Compose selects beta for each step but a job, which names its one service alone.
        for service, steps in (("alpha", ("start", "group", "recreate", "job")), ("beta", ("start", "group", "recreate"))):
            for step in steps:
                with self.subTest(service=service, step=step):
                    case = self.case()
                    case.engine.containers[LEFT_ID] = case.engine.made(service, TRIAL) | {"Id": LEFT_ID}
                    self.running_alpha(case)
                    with self.assertRaises(guard.Refusal) as caught:
                        case.run(step)
                    self.assertEqual("create", caught.exception.code)
                    self.assertIn(LEFT_ID, case.engine.containers, "the trial replaced or removed a container that an earlier call left")
                    self.assertNotIn(LEFT_ID, case.engine.removed)
                    self.assertEqual({TRIAL}, set(case.engine.removed_projects.values()) | {TRIAL}, "a container of the real project was removed")
                    self.assertEqual([TRIAL], [project for project, _ in case.engine.up_models], "the real project was created after a refused trial")
                    held = {LEFT_ID, OLD_ID}
                    self.assertEqual(held, set(case.engine.containers), "a container that this call's trial made is left")

    def test_a_listing_of_the_trial_project_with_a_name_of_another_form_or_a_cut_end_refuses_before_any_create(self) -> None:
        for kind, name in (("network", "-planted"), ("volume", "planted/name"), ("volume", "planted\tname")):
            with self.subTest(kind=kind, name=name):
                case = self.case()
                (case.engine.networks if kind == "network" else case.engine.volumes)[name] = TRIAL
                with self.assertRaises(guard.Refusal) as caught:
                    case.run()
                self.assertEqual("read", caught.exception.code)
                self.assertEqual([], case.engine.up_models, "a create ran after a listing that names a resource of another form")
        for kind in ("network", "volume"):
            with self.subTest(cut=kind):
                case = self.case()
                (case.engine.networks if kind == "network" else case.engine.volumes)[f"{TRIAL}_left"] = TRIAL
                case.engine.cut_listings.add(kind)
                with self.assertRaises(guard.Refusal) as caught:
                    case.run()
                self.assertEqual("read", caught.exception.code)
                self.assertEqual([], case.engine.up_models, "a create ran after a listing that was cut")

    def test_the_trial_s_refusal_names_no_project_path_or_value(self) -> None:
        case = self.case()
        case.created["alpha"]["Config"]["Env"].append(f"REVIEW_KEY={PLANTED}")
        with self.assertRaises(guard.Refusal) as caught:
            case.run()
        for text in (PLANTED, TRIAL, PROJECT, str(case.folder)):
            self.assertNotIn(text, str(caught.exception))


if __name__ == "__main__":
    unittest.main()

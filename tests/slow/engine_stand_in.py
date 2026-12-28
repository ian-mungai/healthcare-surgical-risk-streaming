"""A stand-in Docker engine for the guard's create, read, start and removal calls, for the slow tests' stand-in ``docker`` scripts.

``python -I engine_stand_in.py <folder> <docker arguments>`` answers one call of the guard (``scripts/stack/guard/compose_guard.py``) from the state
file ``engine.json`` in ``<folder>`` and exits with 0, or with 2 for a call that it does not answer. It is a stand-in, not a model of Docker: Compose's
``up --no-start`` creates, from the rendered model on standard input, one container for each named service and each dependency (none with
``--no-deps``), keeps a service's container that exists (a new one with ``--force-recreate``) and gives each container what Docker would show of it: the
environment of the service with the lines of its env files, Compose's labels and the service's own, a bind for each bind mount and each file of a secret
or a config, a volume mount for each volume, and ``volumes_from``. Images have an empty environment and no labels. Real containers are the job of
``tests/slow/test_created_check_docker.py``. Each started service is logged in ``started.log`` and each removed container in ``removed.log``.
"""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path
from typing import Any

LABEL = "com.docker.compose."


def load(folder: Path) -> dict[str, Any]:
    path = folder / "engine.json"
    state = json.loads(path.read_text()) if path.exists() else {"containers": {}, "volumes": {}, "counter": 0}
    state.setdefault("networks", {})
    return state


def save(folder: Path, state: dict[str, Any]) -> None:
    (folder / "engine.json").write_text(json.dumps(state))


def after(words: list[str], marker: str) -> list[str]:
    return words[words.index(marker) + 1 :] if marker in words else []


def label_filter(words: list[str]) -> str | None:
    """The project that a listing filters on, if any."""
    prefix = f"label={LABEL}project="
    return next((word[len(prefix) :] for word in words if word.startswith(prefix)), None)


class MissingEnvFile(Exception):
    """A required env file of a service is missing: Compose's create fails."""


def env_lines(service: dict[str, Any]) -> list[str]:
    lines: list[str] = []
    for entry in service.get("env_file") or []:
        path = Path(entry if isinstance(entry, str) else entry["path"])
        if path.is_file():
            lines += [line for line in path.read_text().splitlines() if line and not line.startswith("#")]
        elif isinstance(entry, str) or entry.get("required", True):
            raise MissingEnvFile
    environment = service.get("environment") or {}
    lines += [f"{name}={value}" for name, value in environment.items() if value is not None]
    return lines


def mounts(model: dict[str, Any], service: dict[str, Any]) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    for volume in service.get("volumes") or []:
        if volume.get("type") == "bind":
            found.append({"Type": "bind", "Source": volume["source"], "Destination": volume["target"]})
        elif volume.get("type") == "volume":
            name = (model.get("volumes") or {}).get(volume["source"], {}).get("name", volume["source"])
            found.append({"Type": "volume", "Name": name, "Destination": volume["target"]})
    for kind in ("secrets", "configs"):
        for entry in service.get(kind) or []:
            source = entry if isinstance(entry, str) else entry["source"]
            file = ((model.get(kind) or {}).get(source) or {}).get("file")
            if file:
                found.append({"Type": "bind", "Source": file, "Destination": f"/run/{kind}/{source}"})
    return found


def container(project: str, name: str, model: dict[str, Any]) -> dict[str, Any]:
    service = model["services"][name]
    labels = {f"{LABEL}project": project, f"{LABEL}service": name, f"{LABEL}oneoff": "False", f"{LABEL}project.config_files": "-"}
    own = service.get("labels") or {}
    labels |= dict(item.split("=", 1) for item in own) if isinstance(own, list) else own
    return {
        "Image": "sha256:" + hashlib.sha256(str(service.get("image")).encode()).hexdigest(),
        "Config": {"Env": env_lines(service), "Labels": labels, "User": str(service.get("user") or "")},
        "HostConfig": {"VolumesFrom": service.get("volumes_from") or None},
        "Mounts": mounts(model, service),
        "State": {"Status": "created"},
    }


def create(folder: Path, state: dict[str, Any], words: list[str], model: dict[str, Any]) -> None:
    project = words[words.index("--project-name") + 1]
    named = after(words, "--")
    wanted = list(named)
    if "--no-deps" not in words:
        # Compose leaves out an optional dependency that has profiles, unless one of them is active. Naming a service activates its profiles, and no call of the
        # guard turns another one on.
        services = model["services"]
        profiles = {name: set(service.get("profiles") or []) for name, service in services.items()}
        active = set().union(*(profiles[name] for name in named))
        for name in named:
            needs = (services[name].get("depends_on") or {}).items()
            wanted += [key for key, how in needs if key not in wanted and (how["required"] or not profiles[key] or profiles[key] & active)]
    for key, definition in (model.get("volumes") or {}).items():
        name = definition.get("name", key)
        labels = {} if definition.get("external") else {f"{LABEL}project": project}
        if name not in state["volumes"] and not definition.get("external"):
            state["volumes"][name] = {"Name": name, "Driver": definition.get("driver") or "local", "Options": definition.get("driver_opts"), "Labels": labels}
    networks = model.get("networks") or {"default": {"name": f"{project}_default"}}
    for key, definition in networks.items():
        if not (definition or {}).get("external"):
            state["networks"].setdefault(str((definition or {}).get("name", f"{project}_{key}")), project)
    for name in wanted:
        existing = [
            key
            for key, value in state["containers"].items()
            if value["Config"]["Labels"][f"{LABEL}service"] == name and value["Config"]["Labels"][f"{LABEL}project"] == project
        ]
        if existing and "--force-recreate" not in words:
            continue
        for key in existing:
            del state["containers"][key]
        state["counter"] += 1
        identifier = hashlib.sha256(f"{folder}:{state['counter']}".encode()).hexdigest()
        state["containers"][identifier] = container(project, name, model) | {"Id": identifier}


def main(folder: Path, words: list[str]) -> int:
    state = load(folder)
    words = words[2:] if words[:1] == ["--host"] else words
    if words[:1] == ["compose"]:
        verb = next((word for word in ("up", "start") if word in words), None)
        if verb == "up" and "--no-start" in words:
            try:
                create(folder, state, words, json.loads(sys.stdin.read()))
            except MissingEnvFile:
                sys.stderr.write("env file not found\n")
                save(folder, state)
                return 1
        elif verb == "start":
            with (folder / "started.log").open("a") as log:
                log.write(" ".join(after(words, "--")) + "\n")
        else:
            return 2
    elif words[:1] == ["ps"]:
        project = label_filter(words)
        listed = [key for key, value in state["containers"].items() if project in (None, value["Config"]["Labels"][f"{LABEL}project"])]
        sys.stdout.write("".join(f"{key}\n" for key in listed))
    elif words[:2] == ["network", "ls"]:
        sys.stdout.write("".join(f"{name}\n" for name, owner in state["networks"].items() if owner == label_filter(words)))
    elif words[:2] == ["volume", "ls"]:
        project = label_filter(words)
        sys.stdout.write("".join(f"{name}\n" for name, value in state["volumes"].items() if value["Labels"].get(f"{LABEL}project") == project))
    elif words[:2] in (["network", "rm"], ["volume", "rm"]):
        with (folder / "removed.log").open("a") as log:
            for name in after(words, "--"):
                state[f"{words[0]}s"].pop(name)
                log.write(f"{words[0]} {name}\n")
    elif words[:3] == ["inspect", "--type", "container"]:
        sys.stdout.write(json.dumps([state["containers"][key] for key in after(words, "--")]))
    elif words[:2] == ["image", "inspect"]:
        sys.stdout.write(json.dumps([{"Id": key, "Config": {"Env": [], "Labels": {}}} for key in after(words, "--")]))
    elif words[:2] == ["volume", "inspect"]:
        sys.stdout.write(json.dumps([state["volumes"][key] for key in after(words, "--")]))
    elif words[:1] == ["rm"]:
        with (folder / "removed.log").open("a") as log:
            for key in after(words, "--"):
                state["containers"].pop(key, None)
                log.write(key + "\n")
    else:
        return 2
    save(folder, state)
    return 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]), sys.argv[2:]))

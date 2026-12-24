"""Ansible module: the services that run with an older copy of a configuration or secret file than the one placed on the host.

Compose compares a service's definition when it starts the stack, not the content of the files that its ``configs`` and its ``secrets`` name, so a changed or
replaced file leaves the running container on the old copy. The module reads the files that each service mounts from the resolved Compose file, the same
file that the start checked and started from (``compose_start``), and the start time of each container, and names the services that have a container and
a file newer than that container's start. A service with no container yet is not named, because its first start reads the file. The module
changes nothing, writes nothing to the system log (whatever the task's no_log) and names no path in a message or a result. It uses only the
standard library and runs on the host's Python.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from ansible.module_utils.basic import AnsibleModule

# One fixed word for the text that docker prints on standard error. The text can hold a socket path, a registry address or a token, so none of it is shown.
REASONS = (
    ("refused", ("permission denied", "unauthorized", "access denied")),
    ("unreachable", ("Cannot connect to the Docker daemon", "error during connect", "connection refused", "no such host", "i/o timeout")),
    ("not found", ("No such container", "No such object", "no such service", "is not running", "executable file not found")),
)


# The one message of a resolved file or a mounted file that cannot be read: the error of the system names the path.
UNREADABLE = "the resolved Compose file or a file that a service mounts could not be read"
NO_DOCKER = "the docker program was not found"


class QuietModule(AnsibleModule):
    """An AnsibleModule that writes nothing to the system log, whatever the task's no_log: its arguments hold the host's paths."""

    def _log_invocation(self) -> None:
        return None

    def log(self, msg: str, log_args: Any = None) -> None:
        del msg, log_args


class StaleError(RuntimeError):
    """The output of Docker is not what the module reads. The message holds no file content and no text of docker."""


def service_files(config: Any) -> dict[str, list[Path]]:
    """The files of the ``configs`` and then of the ``secrets`` of each service in a ``docker compose config`` document. One with no file is not watched."""
    if not isinstance(config, dict) or not isinstance(config.get("services"), dict):
        raise StaleError("the resolved Compose file holds no services")
    files: dict[str, list[Path]] = {}
    for name, service in config["services"].items():
        files[name] = []
        for kind in ("configs", "secrets"):
            defined = config.get(kind) or {}
            for entry in (service or {}).get(kind) or []:
                source = entry if isinstance(entry, str) else entry.get("source") if isinstance(entry, dict) else None
                if not isinstance(source, str) or source not in defined:
                    raise StaleError(f"service {name} names a {kind[:-1]} that the configuration does not define")
                file = defined[source].get("file")
                if file:
                    files[name].append(Path(file))
    return files


def parse_started(text: str) -> float:
    """The seconds since the epoch of a container's start time, as Docker prints it (nanoseconds and a zone letter)."""
    try:
        return datetime.fromisoformat(text.strip()).timestamp()
    except ValueError as error:
        raise StaleError("a container start time is not a time") from error


def parse_containers(text: str) -> dict[str, str]:
    """The container of each service from ``docker compose ps --format json``, printed as one document or as one document for each line."""
    if not text.strip():
        return {}
    try:
        document = json.loads(text)
        items = document if isinstance(document, list) else [document]
    except ValueError:
        try:
            items = [json.loads(line) for line in text.splitlines() if line.strip()]
        except ValueError as error:
            raise StaleError("the container list is not JSON") from error
    containers: dict[str, str] = {}
    for item in items:
        if not isinstance(item, dict) or not isinstance(item.get("Service"), str) or not isinstance(item.get("ID"), str):
            raise StaleError("a container of the list names no service or no identifier")
        containers[item["Service"]] = item["ID"]
    return containers


def stale_services(files: dict[str, list[Path]], started: dict[str, float], modified: Callable[[Path], float], targets: Sequence[str] = ()) -> list[str]:
    """The services, in list order, that have a container and a file modified after that container started.

    With ``targets`` only those services are looked at, and no file of another service is read, so a file that another service mounts and that is not there yet
    cannot stop a start that does not name it. A service of the list that has a container and mounts a file that is not there is a ``StaleError``, whatever
    its other files are: every file is looked at before the service is judged.
    """
    found: list[str] = []
    for name, paths in files.items():
        if name not in started or (targets and name not in targets):
            continue
        try:
            times = [modified(path) for path in paths]
        except FileNotFoundError:
            raise StaleError(f"service {name} mounts a file that is not there") from None
        if any(moment > started[name] for moment in times):
            found.append(name)
    return found


def reason(error: str) -> str:
    """The one word of ``REASONS`` whose text docker's standard error holds, or ``failed``."""
    return next((word for word, texts in REASONS if any(text in error for text in texts)), "failed")


def run(module: AnsibleModule, arguments: list[str]) -> str:
    code, output, error = module.run_command(arguments, check_rc=False)
    if code != 0:
        step = next((word for word in arguments if word in ("config", "ps", "inspect")), "command")
        raise StaleError(f"docker {step} exited with {code} (reason: {reason(error)})")
    return str(output)


def main() -> None:
    module = QuietModule(
        argument_spec={
            "compose_command": {"type": "list", "elements": "str", "required": True},
            "docker_command": {"type": "str", "required": True},
            "services": {"type": "list", "elements": "str", "default": []},
            "resolved_file": {"type": "path", "required": True},
        },
        supports_check_mode=True,
        no_log=True,
    )
    # The result shows only the arguments that hold no path, in place of every argument that Ansible would otherwise add to it.
    shown = {"module_args": {"services": module.params["services"]}}
    command: list[str] = module.params["compose_command"]
    docker = module.get_bin_path(module.params["docker_command"]) or ""
    targets: list[str] = module.params["services"]
    try:
        # Ansible's run_command fails a missing program with its path and arguments in the result, so both programs are found first.
        wrapper, *_ = command or [""]
        if not docker or not module.get_bin_path(wrapper):
            raise StaleError(NO_DOCKER)
        files = service_files(json.loads(Path(module.params["resolved_file"]).read_text(encoding="utf-8")))
        containers = parse_containers(run(module, [*command, "ps", "--all", "--format", "json"]))
        started: dict[str, float] = {}
        if containers:
            lines = run(module, [docker, "inspect", "--format", "{{ .Id }} {{ .State.StartedAt }}", *containers.values()]).splitlines()
            by_id = dict(line.split(" ", 1) for line in lines if " " in line)
            for service, identifier in containers.items():
                moment = next((text for full, text in by_id.items() if full.startswith(identifier) or identifier.startswith(full)), None)
                if moment is not None:
                    started[service] = parse_started(moment)
        names = stale_services(files, started, lambda path: os.stat(path).st_mtime, targets)
    except StaleError as error:
        module.fail_json(msg=str(error), invocation=shown)
    except (ValueError, OSError):
        module.fail_json(msg=UNREADABLE, invocation=shown)
    module.exit_json(changed=False, stale=names, invocation=shown)


if __name__ == "__main__":
    main()

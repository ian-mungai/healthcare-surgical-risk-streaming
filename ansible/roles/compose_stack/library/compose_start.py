"""Ansible module: the one way the deploy starts or recreates Compose services. Each call renders the project, has Compose create the containers
without starting them, checks each created container and starts only those that match, from the same bytes.

The checks and the start are the shared guard's (``scripts/stack/guard/compose_guard.py``, which ansible.cfg's module_utils path hands this module as
``ansible.module_utils.compose_guard``), the same code that the group command runs. This module adds what only the deploy needs, in the same call, so no
task order, block or keyword around the call can start a service from an older render or without the checks:

1. Remove the saved resolved file first, so a call that refuses leaves no file that a later task could read.
2. Run every Compose call of the guard with an empty environment (``/usr/bin/env -i`` before the absolute docker program), so no setting of the play,
   the login or Docker's client can give Compose a value.
3. Write the rendered model, mode 0600, with its owner and group, before the create; the stale check reads it. A refusal before the start removes it
   again, so only a call whose containers passed the check (or whose start Compose failed) leaves it.

Every failure is a fixed message that names a service and a key of the Compose files at most, never a path, a setting or Compose's own error. The
module writes nothing to the system log, whatever the task's no_log (Ansible's controller hands every module ``_ansible_no_log``, false by default,
which would otherwise log every argument), and its result shows only the arguments that hold no path (``HIDDEN``); an argument is not hidden by its own
no_log, because Ansible would then mask each of its words, such as ``sh``, in every later output of the play.
"""

from __future__ import annotations

import contextlib
import grp
import os
import pwd
from collections.abc import Callable
from pathlib import Path
from typing import Any

from ansible.module_utils.basic import AnsibleModule
from ansible.module_utils.compose_guard import Refusal, Request, refusal, start

# The program that clears the environment of every Compose call: the same path on Ubuntu and macOS.
CLEAR = "/usr/bin/env"
# The arguments that hold a path or the limits, which the module's result never shows.
HIDDEN = ("compose_directory", "resolved_file", "docker_command", "docker_host", "limits_text")


class QuietModule(AnsibleModule):
    """An AnsibleModule that writes nothing to the system log: its arguments hold the host's paths."""

    def _log_invocation(self) -> None:
        return None

    def log(self, msg: str, log_args: Any = None) -> None:
        del msg, log_args


def ids(owner: str, group: str) -> tuple[int, int]:
    """The user and group IDs of ``owner`` and ``group``, each a name or a number."""
    try:
        uid = int(owner) if owner.isdigit() else pwd.getpwnam(owner).pw_uid
        gid = int(group) if group.isdigit() else grp.getgrnam(group).gr_gid
    except KeyError:
        raise refusal("write") from None
    return uid, gid


def writer(target: Path, owner: str, group: str) -> Callable[[str], None]:
    def save(text: str) -> None:
        """Write the resolved file through a new file of mode 0600 beside it, with its owner and group, then put it in place."""
        uid, gid = ids(owner, group)
        partial = target.with_name(f".{target.name}.partial")
        try:
            if os.path.lexists(partial):
                partial.unlink()
            descriptor = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(text.encode())
            os.chown(partial, uid, gid)
            os.replace(partial, target)
        except OSError:
            raise refusal("write") from None

    return save


def run(module: AnsibleModule) -> list[str]:
    params = module.params
    target = Path(params["resolved_file"])
    try:
        target.unlink()
    except FileNotFoundError:
        pass
    except OSError:
        raise refusal("write") from None
    docker = module.get_bin_path(params["docker_command"]) or ""
    if not docker or not os.access(CLEAR, os.X_OK):
        raise refusal("docker")

    def compose(arguments: list[str], data: str | None, seconds: float) -> tuple[int, str, str]:
        del seconds  # the task's own timeout bounds the call: Ansible's run_command takes none
        code, output, errors = module.run_command([CLEAR, "-i", *arguments], data=data, binary_data=True, check_rc=False)
        return code, str(output), str(errors)

    request = Request(
        step=params["step"],
        compose_directory=Path(params["compose_directory"]),
        project=params["project"],
        docker=docker,
        docker_host=params["docker_host"],
        limits_text=params["limits_text"],
        services=tuple(params["services"]),
        leave_out=tuple(params["except"]),
        health_deadline_seconds=params["health_deadline_seconds"],
        secret_users=params["secret_users"],
        root_owner=params["root_owner"],
    )
    try:
        return start(compose, request, writer(target, params["owner"], params["group"]))
    except Refusal as refused:
        # A refusal before or during the check leaves no resolved file for a later task; a start that Compose failed keeps the file it started from.
        if refused.code != "start":
            with contextlib.suppress(OSError):
                target.unlink()
        raise


def main() -> None:
    module = QuietModule(
        argument_spec={
            "step": {"type": "str", "required": True, "choices": ["start", "recreate"]},
            "compose_directory": {"type": "path", "required": True},
            "resolved_file": {"type": "path", "required": True},
            "limits_text": {"type": "str", "default": "", "no_log": True},
            "owner": {"type": "str", "required": True},
            "group": {"type": "str", "required": True},
            "docker_command": {"type": "str", "default": "docker"},
            "docker_host": {"type": "str", "required": True},
            "project": {"type": "str", "required": True},
            "services": {"type": "list", "elements": "str", "default": []},
            "except": {"type": "list", "elements": "str", "default": []},
            "health_deadline_seconds": {"type": "int", "default": 60},
            "secret_users": {"type": "dict", "default": {}},
            "root_owner": {"type": "str", "default": "0:0"},
        },
        supports_check_mode=False,
        no_log=True,
    )
    shown = {"module_args": {name: value for name, value in module.params.items() if name not in HIDDEN}}
    try:
        started = run(module)
    except Refusal as refusal:
        module.fail_json(msg=str(refusal), checked_before_start=refusal.code != "start", invocation=shown)
    module.exit_json(changed=bool(started), services=started, invocation=shown)


if __name__ == "__main__":
    main()

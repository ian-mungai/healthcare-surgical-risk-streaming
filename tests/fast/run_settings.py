"""A runner's own settings and files in its scratch Compose folder, for a run that starts services through the start guard.

A guarded start reads only the Compose folder: Compose renders with an empty environment, and the guard compares each container with the folder's files
(``scripts/stack/guard/compose_guard.py``). A runner's own port, folder or service file therefore has to stand in the scratch folder itself, after the
deploy role wrote its files there and before a start. Each function here takes the playbook step of the role that writes and returns it with the runner's
own tasks around it:

1. Before the role writes, the runner's lines or files are taken out again, so the role finds what it wrote last and reports a change only for its own.
2. The role writes.
3. The runner's lines are put after the role's (the last line of a name wins) and its files over the role's.

The runner's own tasks never report a change. No tracked file or role variable is needed for a run's setting.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from pathlib import Path

from scripts.stack.guard.compose_guard import SETTING

COMPOSE_NAME = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)")
FOLDER = "{{ compose_stack_compose_directory }}"


def lines(settings: Mapping[str, str]) -> str:
    """The lines of ``settings`` for host.env. One that the guard would refuse there is a ``ValueError`` that names the setting and not its value."""
    for name, value in settings.items():
        if not SETTING.fullmatch(f"{name}={value}".encode()):
            raise ValueError(f"the setting {name!r} is no plain line of a settings file")
    return "".join(f"{name}={value}\n" for name, value in settings.items())


def settings_task(text: str, *, put: bool) -> str:
    """One task that leaves host.env without ``text`` at its end, or with it there once."""
    kept = "lookup('ansible.builtin.file', run_settings_file, rstrip=false).removesuffix(run_settings_lines)"
    content = f"{kept} ~ run_settings_lines" if put else kept
    return (
        f'    - ansible.builtin.copy:\n        dest: "{{{{ run_settings_file }}}}"\n        content: "{{{{ {content} }}}}"\n'
        '        mode: "0644"\n      when: run_settings_file is ansible.builtin.exists\n      changed_when: false\n'
        f'      vars:\n        run_settings_file: "{FOLDER}/host.env"\n        run_settings_lines: !unsafe {json.dumps(text)}\n'
    )


def with_settings(render: str, settings: Mapping[str, str]) -> str:
    """``render``, the role's step that writes host.env, with the lines of ``settings`` last in the file after it."""
    text = lines(settings)
    return settings_task(text, put=False) + render + settings_task(text, put=True)


def file_task(source: Path, name: str, *, back: bool) -> str:
    """One task that copies ``source`` to ``name`` in the Compose folder; with ``back`` only over a file that is there."""
    there = f"      when: \"(compose_stack_compose_directory ~ '/{name}') is ansible.builtin.exists\"\n" if back else ""
    return (
        f'    - ansible.builtin.copy:\n        src: {json.dumps(str(source))}\n        dest: "{FOLDER}/{name}"\n        mode: "0644"\n'
        f"{there}      changed_when: false\n"
    )


def with_files(place: str, tracked: Path, own: Path, names: Sequence[str]) -> str:
    """``place``, the role's step that places the files of ``tracked``, with the runner's files ``names`` of ``own`` in the folder after it. Before it, each
    of them that is a tracked file is the tracked one again; one that the project does not track stays."""
    before = "".join(file_task(tracked / name, name, back=True) for name in names if (tracked / name).is_file())
    return before + place + "".join(file_task(own / name, name, back=False) for name in names)


def compose_names(compose: Path) -> set[str]:
    """The names that the Compose files of ``compose`` read from their settings (``${NAME...}``)."""
    return {name for path in sorted(compose.rglob("*.yml")) for name in COMPOSE_NAME.findall(path.read_text())}

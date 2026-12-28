"""What Compose and Ansible themselves load from the extracted snapshot of the index (``tests/fast/git_fixture.py``, ``staged_snapshot``).

The deploy checks ask the tools instead of re-reading their files: Compose's model is ``docker compose config --format json`` of the snapshot's
``compose`` folder (the Docker command-line tool only: it reaches no daemon, starts no container and pulls nothing), so every ``include``, ``extends``,
profile, dependency, limit and image is what Compose resolves; Ansible's variables of a host are ``ansible-inventory --host`` with the snapshot's
inventory, so every group and host variable is what Ansible loads there. Each tool runs with a scratch home and temporary folder and an environment that
holds nothing of the caller's.

The tools' messages can quote a file, so they never leave this module: a refusal names the file (by its path in the snapshot) and a fixed reason.
"""

from __future__ import annotations

import hashlib
import json
import re
import shutil
import tempfile
from pathlib import Path
from typing import Any, cast

from scripts.images import pins
from scripts.process import CompletedProcess
from scripts.stack.limits import Limits, LimitsError, parse_limits, render_environment
from tests.fast.git_fixture import ScanRefusal
from tests.fast.read_audit import PROGRAMS, run_tool
from tests.fast.scan_forms import text_of, yaml_document, yaml_documents
from tests.fast.snapshot_gate import gate

TOOL_SECONDS = 120
# The host settings that the Compose files require and that only the host renders: synthetic values, so that Compose resolves the model.
HOST_SETTINGS = {
    "SECRETS_DIR": "/run/synthetic_secrets",
    "AISTOR_LICENCE_FILE": "/run/synthetic_secrets/aistor/licence",
    "OPENBAO_UNLOCK_KEY_FILE": "/run/synthetic_secrets/openbao/unlock.env",
    "DOCKER_SOCKET_GID": "990",
}
# The inventory and host whose variables are the defaults of every target, and those of the existing machine.
DEFAULT_HOST = ("inventory.yml", "platform")
MACHINE_HOST = ("inventory_vm.yml", "platform")
# The settings files that the host renders beside the Compose files (``ansible/roles/compose_stack/tasks/render_environment.yml`` and ``caddy_host.yml``),
# each with synthetic values of the names that the host writes: Compose reads them as the services' settings files.
HOST_RENDERED = {
    "compose/heavy.env": "HEAVY_MEMORY_MIB=1024\n",
    "compose/host.env": "".join(f"{name}={value}\n" for name, value in HOST_SETTINGS.items()),
    "compose/caddy/host.env": "TS_HOST_NAME=host.example.invalid\nTS_ADDRESS=192.0.2.10\n",
}
# The names of those files' settings: the host's own settings, which the role renders and its tests hold, not values that a Compose file writes.
HOST_RENDERED_NAMES = frozenset(line.partition("=")[0] for text in HOST_RENDERED.values() for line in text.splitlines())
MODELS: dict[tuple[Path, bool], dict[str, Any]] = {}
RENDERED: dict[Path, tempfile.TemporaryDirectory[str]] = {}
FILES: dict[tuple[Path, str], dict[str, Any]] = {}
RESOLVED: dict[tuple[Path, str], tuple[dict[str, Any], dict[str, Any]]] = {}
VARIABLES: dict[tuple[Path, str, str], dict[str, Any]] = {}
LAYERS: dict[tuple[Path, str], tuple[dict[str, Any], dict[str, dict[str, Any]], dict[str, dict[str, Any]]]] = {}


def scratch_environment(scratch: Path) -> dict[str, str]:
    return {"PATH": "/usr/bin:/bin", "HOME": str(scratch), "TMPDIR": str(scratch), "LC_CTYPE": "C.UTF-8"}


def host_variables(tree: Path, inventory: str, host: str) -> dict[str, Any]:
    """The variables that Ansible gives ``host`` of the inventory ``ansible/<inventory>`` of the snapshot ``tree`` (``ansible-inventory --host``, which
    adds the snapshot's group variables): values as the files hold them, a template unrendered. A file that Ansible does not load is refused by the
    inventory's path; Ansible's messages are never shown."""
    key = (tree, inventory, host)
    gate(tree)
    if key not in VARIABLES:
        with tempfile.TemporaryDirectory(prefix="ansible_inventory_") as scratch:
            environment = scratch_environment(Path(scratch)) | {"ANSIBLE_HOME": scratch, "ANSIBLE_LOCAL_TEMP": scratch}
            result = run_tool(
                str(PROGRAMS / "ansible-inventory"),
                ["-i", inventory, "--host", host],
                cwd=tree / "ansible",
                env=environment | {"ANSIBLE_CONFIG": str(tree / "ansible" / "ansible.cfg"), "ANSIBLE_NOCOLOR": "1"},
                timeout=TOOL_SECONDS,
                places=(tree, Path(scratch)),
            )
        try:
            answer = json.loads(result.stdout)
        except ValueError:
            answer = None
        if result.returncode != 0 or not isinstance(answer, dict):
            raise ScanRefusal(
                f"ansible/{inventory}: an inventory that Ansible does not load for {host}; its messages are not shown, because they can quote a file"
            )
        VARIABLES[key] = cast(dict[str, Any], answer)
    return VARIABLES[key]


def inventory_layers(tree: Path, inventory: str) -> tuple[dict[str, Any], dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Ansible's own layers of the inventory ``ansible/<inventory>`` of the snapshot ``tree`` (``ansible-inventory --list --export``): the variables of
    the group ``all`` (the snapshot's ``group_vars/all.yml`` with any that the inventory gives the group); each host's variables as the inventory file
    declares them for it, under the host or under any group that holds it, ``all`` included (listed with Ansible's variables plugins off, so no
    ``host_vars`` or ``group_vars`` file is merged in); and each host's own variables as the export gives them with those plugins on (``host_vars``
    merged in). A file that Ansible does not load is refused by the
    inventory's path; Ansible's messages are never shown."""
    key = (tree, inventory)
    gate(tree)
    if key not in LAYERS:
        exported = inventory_export(tree, inventory, plugins=True)
        declared = inventory_export(tree, inventory, plugins=False)
        LAYERS[key] = (dict(exported["all"].get("vars") or {}), declared_of(declared, inventory), hosts_of(exported))
    return LAYERS[key]


def hosts_of(answer: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Every host of an export with its own variables: each host under ``hostvars``, and each host that a group lists as a member with none."""
    listed: dict[str, dict[str, Any]] = {
        str(host): {} for group, entry in answer.items() if group != "_meta" and isinstance(entry, dict) for host in entry.get("hosts") or []
    }
    return listed | {str(host): dict(own) for host, own in answer["_meta"]["hostvars"].items()}


def members(answer: dict[str, Any], group: str, seen: frozenset[str] = frozenset()) -> set[str]:
    """Every host of ``group`` in an export: its own hosts and those of its children at any depth."""
    held = answer.get(group)
    entry: dict[str, Any] = held if isinstance(held, dict) else {}
    found = {str(host) for host in entry.get("hosts") or []}
    for child in entry.get("children") or []:
        if child not in seen | {group}:
            found |= members(answer, str(child), seen | {group})
    return found


def declared_of(answer: dict[str, Any], inventory: str) -> dict[str, dict[str, Any]]:
    """Each host's variables as an export with the variables plugins off declares them in the inventory file: those of every group that holds the host
    (``all`` and any other, at any depth), then the host's own. Two groups that hold one host and give one variable different values (a child group
    and its parent, or two groups of one depth) are refused by the inventory's path: the order that Ansible takes between them is not read here."""
    groups: dict[str, dict[str, Any]] = {}
    for group, entry in answer.items():
        if group != "_meta" and isinstance(entry, dict):
            for host in members(answer, str(group)):
                held = groups.setdefault(host, {})
                for name, value in dict(entry.get("vars") or {}).items():
                    if name in held and held[name] != value:
                        raise ScanRefusal(f"ansible/{inventory}: two groups that hold one host give one variable different values; neither is shown")
                    held[name] = value
    return {host: groups.get(host, {}) | own for host, own in hosts_of(answer).items()}


def inventory_export(tree: Path, inventory: str, plugins: bool) -> dict[str, Any]:
    """``ansible-inventory --list --export`` of ``ansible/<inventory>`` of the snapshot ``tree``, with Ansible's variables plugins on or off (an empty
    ``ANSIBLE_VARS_ENABLED``); refused by the inventory's path when Ansible does not list it."""
    with tempfile.TemporaryDirectory(prefix="ansible_inventory_") as scratch:
        environment = scratch_environment(Path(scratch)) | {"ANSIBLE_HOME": scratch, "ANSIBLE_LOCAL_TEMP": scratch}
        result = run_tool(
            str(PROGRAMS / "ansible-inventory"),
            ["-i", inventory, "--list", "--export"],
            cwd=tree / "ansible",
            env=environment
            | {"ANSIBLE_CONFIG": str(tree / "ansible" / "ansible.cfg"), "ANSIBLE_NOCOLOR": "1"}
            | ({} if plugins else {"ANSIBLE_VARS_ENABLED": ""}),
            timeout=TOOL_SECONDS,
            places=(tree, Path(scratch)),
        )
    try:
        answer = json.loads(result.stdout)
        hosts_of(answer)
        dict(answer["all"].get("vars") or {})
    except ValueError, KeyError, TypeError, AttributeError:
        answer = None
    if result.returncode != 0 or not isinstance(answer, dict):
        raise ScanRefusal(f"ansible/{inventory}: an inventory that Ansible does not list; its messages are not shown, because they can quote a file")
    return answer


def staged_limits_text(tree: Path) -> str:
    """The text of the snapshot's limits file, refused by its place when the strict reader does not load it."""
    data = (tree / "compose" / "limits.yml").read_bytes()
    yaml_document("compose/limits.yml", data)
    return text_of("compose/limits.yml", data)


def synthetic_environment(tree: Path) -> str:
    """The settings file that Compose reads for the snapshot ``tree``: each service's limit rendered from the snapshot's limits file as the host renders
    it, one synthetic digest for each project image of the snapshot's ``compose_stack_built_images`` (as Ansible loads it) and the synthetic host
    settings ``HOST_SETTINGS``. A service that reads a limit or an image that the snapshot does not name stops Compose."""
    limits = render_environment(staged_limits(tree))
    built = host_variables(tree, *DEFAULT_HOST).get("compose_stack_built_images")
    if not isinstance(built, list) or not all(isinstance(image, dict) and isinstance(image.get("name"), str) for image in built):
        raise ScanRefusal("ansible/group_vars/all.yml: compose_stack_built_images is not a list of named images")
    images = "".join(f"{pins.variable_name(name)}={synthetic_image(name)}\n" for name in sorted(str(image["name"]) for image in built))
    return limits + images + "".join(f"{name}={value}\n" for name, value in HOST_SETTINGS.items())


def synthetic_image(name: str) -> str:
    """The synthetic pin of the project image ``name``: a digest that names the image, so the model shows which image a service reads."""
    return f"example.invalid/project@sha256:{hashlib.sha256(name.encode()).hexdigest()}"


def compose_model(tree: Path, interpolate: bool = True) -> dict[str, Any]:
    """Compose's model of the snapshot ``tree``: ``docker compose config --format json`` of ``compose/compose.yml`` with every profile. Interpolated, it is
    the effective model: Compose reads the snapshot's synthetic settings (``synthetic_environment``) and each service's settings files, the host's rendered
    ones synthetic (``rendered_copy``), and holds the values that Compose would run with (limits in bytes, image pins, each service's whole environment);
    not interpolated (``--no-interpolate --no-normalize --no-path-resolution --no-env-resolution``), it holds each field as the files write it after every
    ``include`` and ``extends`` is resolved, for the checks of how a field is written, except in a file that a nested ``include`` under an explicit
    ``project_directory`` loads, where Compose's written model does not keep a braced or escaped variable as the file writes it: a check of
    whether a field names a variable reads the field's declaration in the file itself. The boundary gate (``snapshot_gate.gate``) runs first. A file that
    Compose loads and the snapshot does not hold, or that Compose does not parse, is refused by its path (and the line that Compose names); any other
    refusal of Compose by the root file's path. Compose's messages are never shown."""
    key = (tree, interpolate)
    gate(tree)
    if key not in MODELS:
        root = rendered_copy(tree) if interpolate else tree
        written = [] if interpolate else ["--no-interpolate", "--no-normalize", "--no-path-resolution", "--no-env-resolution"]
        result = run_compose(tree, root, root / "compose", root / "compose" / "compose.yml", written)
        try:
            answer = json.loads(result.stdout) if result.returncode == 0 else None
        except ValueError:
            answer = None
        if not isinstance(answer, dict) or not isinstance(answer.get("services"), dict):
            raise ScanRefusal(compose_refusal(tree, result.stderr))
        MODELS[key] = cast(dict[str, Any], answer)
    return MODELS[key]


def file_model(tree: Path, relative: str) -> dict[str, Any]:
    """Compose's written model of the one Compose file ``relative`` of the snapshot ``tree`` alone (``--no-interpolate --no-normalize
    --no-path-resolution --no-env-resolution``): the services, volumes, secrets and configs that the file itself declares, each ``extends`` resolved.
    The boundary gate runs first; a file that Compose does not load alone is refused by its path and a fixed reason."""
    gate(tree)
    key = (tree, relative)
    if key not in FILES:
        options = ["--no-interpolate", "--no-normalize", "--no-path-resolution", "--no-env-resolution"]
        result = run_compose(tree, tree, tree / "compose", tree / relative, options)
        try:
            answer = json.loads(result.stdout) if result.returncode == 0 else None
        except ValueError:
            answer = None
        if not isinstance(answer, dict):
            raise ScanRefusal(f"{relative}: a Compose file that Compose does not load alone; its messages are not shown, because they can quote a file")
        FILES[key] = cast(dict[str, Any], answer)
    return FILES[key]


def run_compose(tree: Path, root: Path, project: Path, file: Path, options: list[str]) -> CompletedProcess[str]:
    """``docker compose config --format json`` of ``file`` in ``project`` with every profile and the synthetic settings of ``tree``, run in ``root`` (the
    snapshot or its rendered copy), with no daemon and an environment that holds nothing of the caller's. The paths of ``root`` in its output are given
    as paths of ``tree``."""
    docker = shutil.which("docker")
    if docker is None:
        raise ScanRefusal("compose/compose.yml: the Docker command-line tool is not installed, and only Compose reads the Compose files")
    with tempfile.TemporaryDirectory(prefix="compose_model_") as scratch:
        settings_file = Path(scratch) / "synthetic.env"
        settings_file.write_text("" if "--no-interpolate" in options else synthetic_environment(tree))
        environment = scratch_environment(Path(scratch)) | {"DOCKER_CONFIG": scratch, "DOCKER_HOST": f"unix://{scratch}/no_daemon.sock"}
        arguments = ["compose", "--project-directory", str(project), "--env-file", str(settings_file), "-f", str(file), "--profile", "*", "config"]
        result = run_tool(
            docker, [*arguments, "--format", "json", *options], cwd=root, env=environment, timeout=TOOL_SECONDS, places=(tree, root, Path(scratch))
        )
    if root != tree:
        for written in sorted({str(root.resolve()), str(root)}, key=len, reverse=True):
            result = CompletedProcess(result.args, result.returncode, result.stdout.replace(written, str(tree)), result.stderr.replace(written, str(tree)))
    return result


def rendered_copy(tree: Path) -> Path:
    """A copy of the snapshot ``tree`` with the settings files that the host renders beside the Compose files (``HOST_RENDERED``, synthetic values), kept
    for the run: Compose reads each service's settings files from it, as it reads them on the host."""
    key = tree.resolve()
    if key not in RENDERED:
        folder = tempfile.TemporaryDirectory(prefix="compose_rendered_")
        copy = Path(folder.name) / "tree"
        shutil.copytree(key, copy, symlinks=True)
        for relative, text in HOST_RENDERED.items():
            (copy / relative).parent.mkdir(parents=True, exist_ok=True)
            (copy / relative).write_text(text)
        RENDERED[key] = folder
    return Path(RENDERED[key].name) / "tree"


def compose_resolved(tree: Path, name: str, service: dict[str, Any], volumes: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """The service ``service`` (fields as written) and the declared ``volumes`` as Compose resolves them with the snapshot's synthetic settings, its
    settings files read from the project folder of the rendered copy (``rendered_copy``), where the written model names them: Compose's answer of the
    values that a check of a service reads, for a service of the snapshot or a planted copy. The boundary gate runs first; a service that Compose does
    not resolve is refused by the service's file and a fixed reason, never by Compose's message."""
    gate(tree)
    request = json.dumps({"services": {name: service}, "volumes": volumes}, sort_keys=True)
    key = (tree, request)
    if key not in RESOLVED:
        folder = rendered_copy(tree) / "compose"
        with tempfile.NamedTemporaryFile("w", suffix=".yml", prefix="resolved_", dir=folder, delete=True) as probe:
            probe.write(request)
            probe.flush()
            result = run_compose(tree, rendered_copy(tree), folder, Path(probe.name), [])
        try:
            answer = json.loads(result.stdout) if result.returncode == 0 else None
        except ValueError:
            answer = None
        if not isinstance(answer, dict) or not isinstance((answer.get("services") or {}).get(name), dict):
            raise ScanRefusal(
                f"compose/services/{name}.yml: a service whose fields Compose does not resolve; its messages are not shown, because they can quote a file"
            )
        RESOLVED[key] = (answer["services"][name], answer.get("volumes") or {})
    return RESOLVED[key]


def compose_refusal(tree: Path, message: str) -> str:
    """The refusal of a Compose run that gave no model, by place only: the file of the snapshot that Compose did not parse, with the line that the strict
    reader names for it or else the highest line of Compose's message; a file that Compose loads and the snapshot does not hold; or the root file."""
    for root in {str(tree), str(tree.resolve())}:
        if parsed := re.search(rf"{re.escape(root)}/(\S+?): yaml: (.*)", message):
            relative = parsed.group(1)
            if inside(tree, relative) and (tree / relative).is_file():
                try:
                    yaml_documents(relative, (tree / relative).read_bytes())
                except ScanRefusal as refused:
                    return f"{refused}; Compose does not parse it either"
            lines = [int(number) for number in re.findall(r"\bline (\d+)", parsed.group(2))]
            return f"{relative}{f':{max(lines)}' if lines else ''}: a Compose file that Compose does not parse"
        for found in re.finditer(rf"{re.escape(root)}/([\w./-]+)", message):
            relative = found.group(1).rstrip(".:")
            if not inside(tree, relative) or not (tree / relative).exists():
                return f"{relative}: a file that Compose loads and the snapshot does not hold"
    return "compose/compose.yml: a Compose project that `docker compose config` does not load; its messages are not shown, because they can quote a file"


def inside(tree: Path, relative: str) -> bool:
    """Whether ``relative`` names a place in ``tree`` without leaving it: a reader opens no other path that a tool's message names."""
    return not relative.startswith(("/", "~")) and (tree / relative).resolve().is_relative_to(tree.resolve())


def short_volume(entry: object) -> str:
    """A volume entry of the written model in the short form ``source:target`` (``:ro`` when read-only), as the property checks read it."""
    if not isinstance(entry, dict):
        return str(entry)
    return f"{entry.get('source', '')}:{entry.get('target', '')}{':ro' if entry.get('read_only') else ''}"


def staged_limits(tree: Path) -> Limits:
    """The limits of the snapshot's ``compose/limits.yml``, read by the project's reader after the strict reader: a file that does not load is refused by
    its place and a file that the project's reader refuses by its path, never with a value."""
    try:
        return parse_limits(staged_limits_text(tree))
    except LimitsError:
        raise ScanRefusal("compose/limits.yml: a limits file that the project's reader refuses; its message is not shown") from None

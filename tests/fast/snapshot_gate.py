"""The boundary gate of an extracted snapshot of the index (``tests/fast/git_fixture.py``, ``staged_snapshot``): one walk of the whole tree that every
reader of the snapshot runs before it starts a tool.

Compose, Ansible and the deploy read files by the paths that the staged files name, and a tool that is given a path outside the snapshot reads it, or
quotes it in an error message. The gate reads the staged files themselves, before any tool runs, and refuses by the staged file, its line and a fixed
reason: every symbolic link in the tree, and, in every YAML file of the tree wherever it stands, every path of every form that Compose or Ansible
accepts. A file is read for the forms of both tools, because Compose and Ansible load a file by the path that another file names, not by its folder. The
gate also reads every file that a Compose ``include`` or ``extends.file`` or an Ansible task, variable or playbook include names, whatever its suffix,
because the tools load it by that name: a Compose file is read against the folders that Compose resolves its paths against (an include's
``project_directory``, else the folder of the include's first file, and the file's own folder; for a file that a check names directly, the project
folder that the checks give Compose, ``compose``, for its read forms), and a path is refused when it leaves the snapshot from any of them.

- Read forms, whose file a tool or a check opens: Compose's top-level ``include`` (a path, a list, or a mapping's ``path``, ``env_file`` and
  ``project_directory``), and a service's ``extends.file``, ``env_file`` (a path, a list or a mapping's ``path``), ``label_file`` and ``build`` (a path
  or its ``context``), each in its own place of the file (a key of the same name elsewhere, such as an environment setting, names no file); Ansible's
  task, variable and playbook imports and includes (a path, ``file=`` or ``dir=`` free form, quoted or not, as Ansible's own splitter reads it, a
  mapping's ``file`` or ``dir``, under ``args``, or through ``action:`` and ``local_action:`` in free form or with ``module:``), role imports and
  includes (a ``name`` that is a path, ``tasks_from`` and the other ``*_from``), ``vars_files``, a role of ``roles`` or ``dependencies`` that is a path,
  ``with_file``, ``with_fileglob``, ``with_first_found`` and ``with_template``, every argument of each ``lookup`` or ``query`` of ``file``,
  ``template``, ``fileglob`` or ``first_found`` in any value (as Jinja parses the template), and each path setting of ``ansible/ansible.cfg`` that the
  controller reads. Each is refused when it is absolute (``/`` or ``~`` first), when it leaves the snapshot from a folder that the tool resolves it
  against, or when it holds a template (``{{``, ``{%`` or ``$``), which the gate cannot place. The one exception is a leading ``{{ role_path }}`` or
  ``{{ playbook_dir }}``, which the gate puts in.
- Run-time forms, whose file only a running deploy opens, never a check or a tool that a check starts (``docker compose config``, Ansible's loader,
  ``--list-tasks``, ``ansible-inventory``): the ``file`` of a top-level Compose ``configs`` or ``secrets`` entry, the source of a bind volume, and the
  ``src`` of Ansible's ``copy``, ``template`` and ``unarchive`` without ``remote_src``. The checks compare them as text. Only a relative path that leaves
  the snapshot is refused (after a leading ``{{ role_path }}`` or ``{{ playbook_dir }}`` is put in), and so is one whose fixed folders before a
  template leave it, so the host's secrets folder, its sockets, a configuration file named by a variable and a scratch file that the deploy makes pass.

A path in any form that carries a YAML tag other than a plain string, number, boolean or null (``!!binary``) is refused, because its text is not the
path that the tool reads.
"""

from __future__ import annotations

import configparser
import importlib
import os
import re
import warnings
from collections.abc import Iterator
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import jinja2
import jinja2.nodes
import yaml
from yaml.constructor import SafeConstructor

from tests.fast.git_fixture import ScanRefusal
from tests.fast.scan_forms import yaml_documents


def ansible(module: str, name: str) -> Any:
    """``name`` of the Ansible module ``module``. Ansible ships no type information, so it is imported by name, as ``tests/fast/ansible_paths.py`` does."""
    return getattr(importlib.import_module(module), name)


parse_kv = ansible("ansible.parsing.splitter", "parse_kv")
AnsibleError = ansible("ansible.errors", "AnsibleError")

# The project folder that every check gives Compose (``--project-directory``): a Compose file that a check names directly resolves its paths against it too.
PROJECT = "compose"
SYMBOLIC_LINK = "a symbolic link, which no check follows"
ABSOLUTE = "an absolute path, which no check reads"
OUTSIDE = "a relative path that leaves the snapshot, which no check reads"
VARIABLE = "a path that names a variable, which the gate cannot place"
TAGGED = "a path with a YAML tag, which the gate cannot place"
# Each form that the gate reads and its class: a read form's file is opened by a check or a tool that a check starts, a run-time form's file only by a
# running deploy. A run-time form refuses only a relative path that leaves the snapshot; RUN_TIME_STRICT = True would refuse its absolute and variable
# paths as a read form does.
READ = "read"
RUN_TIME = "run time"
FORMS = {
    "compose include": READ,
    "compose extends file": READ,
    "compose env_file or label_file": READ,
    "compose build context": READ,
    "compose configs or secrets file": RUN_TIME,
    "compose bind source": RUN_TIME,
    "ansible task, variable or playbook include": READ,
    "ansible role include": READ,
    "ansible role entry": READ,
    "ansible role vars_files or role path": READ,
    "ansible file loop or lookup": READ,
    "ansible free-form arguments": READ,
    "ansible controller copy src": RUN_TIME,
    "ansible.cfg setting": READ,
}
RUN_TIME_STRICT = False
TEMPLATE = ("{{", "{%", "$")
# The YAML tags of a scalar whose text is the value that a tool reads.
PLAIN_TAGS = {f"tag:yaml.org,2002:{name}" for name in ("str", "int", "float", "bool", "null")}
YAML = (".yml", ".yaml")
TASK_INCLUDES = {"import_tasks", "include_tasks", "import_playbook", "include_vars", "include"}
ROLE_INCLUDES = {"import_role", "include_role"}
# Each file key of a role import or include and the role folder that Ansible loads its file from, by the name as written or with one of Ansible's
# suffixes (``ROLE_SUFFIXES``).
ROLE_FILES = {"tasks_from": "tasks", "vars_from": "vars", "defaults_from": "defaults", "handlers_from": "handlers"}
ROLE_SUFFIXES = ("", ".yml", ".yaml", ".json")
# Ansible's order for a role's entry file ``main`` when no ``*_from`` names another (``Role._load_role_yaml``): the name with no suffix comes last.
ENTRY_SUFFIXES = (".yml", ".yaml", ".json", "")
# Each part of a role whose entry file ``main`` Ansible loads for a role that a play, a dependency or a role import names, and the key that names
# another file of the part instead (none for ``meta``).
ROLE_ENTRIES: dict[str, str | None] = {"tasks": "tasks_from", "handlers": "handlers_from", "vars": "vars_from", "defaults": "defaults_from", "meta": None}
# The folders of a role whose files Ansible loads or a role's file names, and the keys of a play: a file with a play in its first sequence is a playbook.
ROLE_PARTS = {"tasks", "handlers", "vars", "defaults", "meta", "templates", "files"}
PLAY_KEYS = {"hosts", "import_playbook", "ansible.builtin.import_playbook", "ansible.legacy.import_playbook"}
CONTROLLER_COPIES = {"copy", "template", "unarchive"}
FILE_LOOPS = {"with_file", "with_fileglob", "with_first_found", "with_template"}
LOOKUPS = {"lookup", "query", "q"}
FILE_LOOKUPS = {"file", "template", "fileglob", "first_found"}
LOOKUP_CALL = re.compile(r"\b(?:lookup|query|q)\s*\(")
SETTINGS = {
    "inventory",
    "roles_path",
    "collections_path",
    "collections_paths",
    "library",
    "module_utils",
    "home",
    "local_tmp",
    "playbook_dir",
    "vault_password_file",
    "action_plugins",
    "become_plugins",
    "cache_plugins",
    "callback_plugins",
    "cliconf_plugins",
    "connection_plugins",
    "doc_fragment_plugins",
    "filter_plugins",
    "httpapi_plugins",
    "inventory_plugins",
    "lookup_plugins",
    "netconf_plugins",
    "strategy_plugins",
    "terminal_plugins",
    "test_plugins",
    "vars_plugins",
}
GATES: dict[Path, str | None] = {}
Bases = tuple[Path, ...]


@dataclass(frozen=True)
class Found:
    """A path that a staged file names: its line, its text, the folders that the tool resolves it against and its form (``FORMS``); ``tagged`` when its
    YAML tag is not a plain one, and ``then`` when the tool reads the file at the path itself as a Compose file (the folders that its own relative paths
    are then resolved against, besides its own folder) or as an Ansible file (``then`` empty)."""

    line: int
    text: str
    bases: Bases
    form: str
    tagged: bool = False
    then: Bases | None = None


def gate(tree: Path) -> None:
    """Refuse the snapshot ``tree`` when ``boundary_refusals`` finds anything; the walk runs once for each tree, and each later call gives its answer."""
    key = tree.resolve()
    if key not in GATES:
        GATES[key] = "; ".join(boundary_refusals(key)) or None
    if GATES[key] is not None:
        raise ScanRefusal(str(GATES[key]))


def boundary_refusals(tree: Path) -> list[str]:
    """Every refusal of the snapshot ``tree``, each ``file:line: reason`` (the file alone for a symbolic link), sorted: every YAML file is read, and so is
    every file that a read file names for a tool to load, against each set of folders that the tool resolves its paths against."""
    tree = tree.resolve()
    found: set[str] = set()
    walked: list[str] = []
    for folder, folders, files in os.walk(tree, followlinks=False):
        for name in [*folders, *files]:
            path = Path(folder) / name
            relative = path.relative_to(tree).as_posix()
            if path.is_symlink():
                found.add(f"{relative}: {SYMBOLIC_LINK}")
            elif path.is_file() and relative.endswith(YAML):
                walked.append(relative)
    plays = playbook_folders(tree, walked)
    included: frozenset[str] = frozenset()
    for _ in range(8):
        refused, loaded = walk_files(tree, walked, plays, included)
        if loaded == included:
            break
        included = loaded
    else:
        raise ScanRefusal("compose/compose.yml: Compose includes whose files the gate cannot settle")
    found |= refused
    if (tree / "ansible" / "ansible.cfg").is_file() and not (tree / "ansible" / "ansible.cfg").is_symlink():
        found |= settings_refusals(tree)
    return sorted(found)


def walk_files(tree: Path, walked: list[str], plays: Bases, included: frozenset[str]) -> tuple[set[str], frozenset[str]]:
    """The refusals of each YAML file of ``walked`` and of each file that one names for a tool to load, and the files that a Compose ``include`` loads
    (other than a file that a check names directly, ``entry_file``). A file of ``included`` is read for its Compose forms only as its include loads
    it, against the include's project folder, as Compose resolves them, never against its own folder; its Ansible forms are read wherever it stands.
    A walked file searches for roles beside each playbook folder of ``plays``, since the gate does not know which play loads it; a file that another
    names searches beside the playbook folders of the file that names it, and a file that holds a play beside its own folder (``yaml_refusals``)."""
    found: set[str] = set()
    loaded: set[str] = set()
    pending: list[tuple[str, Bases | None, Bases]] = [(relative, None, plays) for relative in walked]
    seen: set[tuple[str, Bases | None, Bases]] = set()
    while pending:
        item = pending.pop()
        if item in seen:
            continue
        seen.add(item)
        relative, bases, searched = item
        refused, targets, includes = yaml_refusals(tree, relative, bases, plays=searched, compose=bases is not None or relative not in included)
        found |= refused
        pending += targets
        loaded |= {relative for relative in includes if not entry_file(relative)}
    return found, frozenset(loaded)


def playbook_folders(tree: Path, files: list[str]) -> Bases:
    """The folders whose roles a walked file that holds no play searches for a role that it names, since the gate does not know which play loads it:
    ``ansible/`` (the folder that the checks run Ansible in) and the folder of each YAML file of ``files``, wherever it stands, that holds a play
    (``holds_play``). A play's own roles are searched only beside its own file, whatever its suffix (``yaml_refusals``). A file that the strict reader
    does not load, or whose merge key it cannot expand, is refused by ``yaml_refusals``."""
    folders = {tree / "ansible"}
    for relative in files:
        try:
            documents = list(yaml.compose_all((tree / relative).read_text(encoding="utf-8"), Loader=yaml.CSafeLoader))
            if any(holds_play(document) for document in documents):
                folders.add((tree / relative).parent)
        except yaml.YAMLError, UnicodeDecodeError:
            continue
    return tuple(sorted(folders))


def holds_play(document: yaml.Node | None) -> bool:
    """Whether the YAML document is a playbook: a sequence with a mapping that has ``hosts`` or an ``import_playbook``, a YAML merge key's included."""
    return isinstance(document, yaml.SequenceNode) and any(PLAY_KEYS & set(merged(entry)) for entry in document.value)


def yaml_refusals(
    tree: Path, relative: str, bases: Bases | None = None, *, plays: Bases = (), compose: bool = True
) -> tuple[set[str], list[tuple[str, Bases | None, Bases]], set[str]]:
    """The refusals of the YAML file ``relative``, read for the forms of Compose (its paths resolved against ``bases``; when None, against its own folder,
    and, for a file that a check names directly (``entry_file``), its read forms and the folders of its includes also against the project folder that
    the checks give Compose, ``PROJECT``) and of Ansible, and the files in the snapshot that it names for a tool to load, each with the folders of its
    Compose paths and the playbook folders it searches for roles. A file that the strict reader does not load is refused by its place, because no
    reader can see which paths it names. Every YAML merge key (``<<``) is expanded before the walk, as Compose's and Ansible's readers expand it.
    A role that the file names is searched for beside each playbook folder of ``plays``, as Ansible searches beside the playbook that loads it; in a
    file that holds a play (``holds_play``), only beside the file's own folder, which Ansible makes the base folder of each of its plays (``Playbook``
    loads an imported playbook, and ``PlaybookExecutor`` runs its plays, from the imported file's folder). Each file that it names keeps those folders.
    Without ``compose``, only the Ansible forms are read. The third answer is each file that a Compose ``include`` of the file loads."""
    data = (tree / relative).read_bytes()
    try:
        yaml_documents(relative, data)
    except ScanRefusal as refused:
        return {str(refused)}, [], set()
    found: set[str] = set()
    targets: list[tuple[str, Bases | None, Bases]] = []
    includes: set[str] = set()
    own = ((tree / relative).parent,)
    project = (tree / PROJECT,) if bases is None and entry_file(relative) and (tree / PROJECT).is_dir() else ()
    for document in yaml.compose_all(data.decode("utf-8"), Loader=yaml.CSafeLoader):
        if document is None:
            continue
        try:
            for mapping in list(mappings(document)):
                SafeConstructor().flatten_mapping(mapping)
        except yaml.constructor.ConstructorError as error:
            line = error.problem_mark.line + 1 if error.problem_mark else 0
            return {f"{relative}:{line}: a YAML merge key that the gate cannot expand"}, [], set()
        paths = compose_paths(document, bases or own, bases or (*own, *project)) if compose else iter(())
        composed = [replace(path, bases=(*path.bases, *project)) if FORMS[path.form] == READ else path for path in paths]
        searched = own if holds_play(document) else plays or (tree / "ansible",)
        for path in [*composed, *ansible_paths(tree, relative, document, searched)]:
            if reason := path_refusal(tree, path):
                found.add(f"{relative}:{path.line}: {reason}")
            elif path.then is not None:
                loads = loaded_files(tree, path)
                targets += [(target, folders, searched) for target, folders in loads]
                includes |= {target for target, _ in loads} if path.form == "compose include" else set()
    return found, targets, includes


def entry_file(relative: str) -> bool:
    """Whether ``relative`` is a Compose file that a check names directly, with the project folder ``PROJECT`` (``tool_answers.compose_model`` and
    ``file_model``): ``compose/compose.yml`` or a ``.yml`` file directly in ``compose/services``."""
    parts = Path(relative).parts
    return relative == f"{PROJECT}/compose.yml" or (len(parts) == 3 and parts[:2] == (PROJECT, "services") and parts[2].endswith(".yml"))


def loaded_files(tree: Path, path: Found) -> list[tuple[str, Bases | None]]:
    """Each regular file of ``tree`` that ``path`` names from one of its folders, with the folders of its own Compose paths (``Found.then``: an included
    file's paths only against its include's project folder, as Compose resolves them; an extended file's also against its own folder; None for an
    Ansible file, which is read from its own place). A role's file is the one that Ansible loads (``role_files``)."""
    found: list[tuple[str, Bases | None]] = []
    for base in path.bases:
        if path.form in ("ansible role include", "ansible role entry"):
            targets = role_files(base, path.text.strip(), ENTRY_SUFFIXES if path.form == "ansible role entry" else ROLE_SUFFIXES)
        else:
            targets = [Path(os.path.normpath(base / path.text.strip()))]
        for target in targets:
            if target.is_relative_to(tree) and target.is_file() and not target.is_symlink():
                own = () if path.form == "compose include" and path.then else (target.parent,)
                folders = (*(path.then or ()), *own) if path.form.startswith("compose") else None
                found.append((target.relative_to(tree).as_posix(), folders))
    return found


def role_files(base: Path, text: str, suffixes: tuple[str, ...]) -> list[Path]:
    """The files that Ansible loads from the role folder ``base`` for the name ``text``: the first of the name with each suffix of ``suffixes``, in
    Ansible's order (``ROLE_SUFFIXES`` for a ``*_from``, ``ENTRY_SUFFIXES`` for the entry file ``main``), that exists, never an unused sibling of
    another suffix; a folder of that name counts only under ``vars`` or ``defaults``, as each file in it at any depth that Ansible reads
    (``folder_files``)."""
    for suffix in suffixes:
        target = Path(os.path.normpath(base / f"{text}{suffix}"))
        if target.is_dir():
            if base.name in ("vars", "defaults"):
                return folder_files(target)
            continue
        if target.exists():
            return [target]
    return []


def folder_files(folder: Path) -> list[Path]:
    """Each file of ``folder`` at any depth that Ansible's loader reads for a folder of variables: never a hidden file or a backup (``~``), and only a
    file with no suffix or one of ``ROLE_SUFFIXES``."""
    found: list[Path] = []
    for path in sorted(folder.iterdir()):
        if path.name.startswith(".") or path.name.endswith("~"):
            continue
        if path.is_dir() and not path.suffix:
            found += folder_files(path)
        elif path.is_file() and path.suffix in ROLE_SUFFIXES:
            found.append(path)
    return found


def path_refusal(tree: Path, path: Found) -> str | None:
    """The reason to refuse ``path``, or None for a path that stays in ``tree``: a run-time form refuses only a tagged path and a relative path that
    leaves (unless ``RUN_TIME_STRICT``), the fixed folders before a template included."""
    value = path.text.strip()
    strict = RUN_TIME_STRICT or FORMS[path.form] == READ
    if path.tagged:
        return TAGGED
    if any(mark in value for mark in TEMPLATE):
        if strict:
            return VARIABLE
        fixed = value[: min(value.index(mark) for mark in TEMPLATE if mark in value)].rpartition("/")[0]
        return leaves(tree, fixed, path.bases) if fixed else None
    if value.startswith(("/", "~")):
        return ABSOLUTE if strict else None
    return leaves(tree, value, path.bases)


def leaves(tree: Path, value: str, bases: Bases) -> str | None:
    """``OUTSIDE`` when the relative path ``value`` leaves ``tree`` from any folder of ``bases``."""
    if value.startswith(("/", "~")):
        return None
    for base in bases:
        if not Path(os.path.normpath(base / value)).is_relative_to(tree):
            return OUTSIDE
    return None


def scalars(node: yaml.Node | None) -> Iterator[yaml.ScalarNode]:
    """Each scalar of ``node``: itself, or the items of a sequence at any depth."""
    if isinstance(node, yaml.ScalarNode):
        yield node
    elif isinstance(node, yaml.SequenceNode):
        for item in node.value:
            yield from scalars(item)


def every_scalar(node: yaml.Node) -> Iterator[yaml.ScalarNode]:
    """Each scalar of ``node`` at any depth, keys and values, each once."""
    pending, seen = [node], set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, yaml.ScalarNode):
            yield current
        elif isinstance(current, yaml.MappingNode):
            pending += [child for pair in current.value for child in pair]
        elif isinstance(current, yaml.SequenceNode):
            pending += current.value


def mappings(node: yaml.Node) -> Iterator[yaml.MappingNode]:
    """Each mapping of ``node`` at any depth, each once."""
    pending, seen = [node], set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, yaml.MappingNode):
            yield current
            pending += [child for pair in current.value for child in pair]
        elif isinstance(current, yaml.SequenceNode):
            pending += current.value


def keyed(node: yaml.Node | None) -> dict[str, yaml.Node]:
    return {str(key.value): value for key, value in node.value if isinstance(key, yaml.ScalarNode)} if isinstance(node, yaml.MappingNode) else {}


def merged(node: yaml.Node | None) -> dict[str, yaml.Node]:
    """``keyed`` of a mapping with its YAML merge keys (``<<``) put in, as Compose's YAML reader puts them in."""
    if isinstance(node, yaml.MappingNode):
        SafeConstructor().flatten_mapping(node)
    return keyed(node)


def items(node: yaml.Node | None) -> list[yaml.Node]:
    """A sequence's items, or the node alone."""
    return list(node.value) if isinstance(node, yaml.SequenceNode) else [node] if node is not None else []


def at(node: yaml.Node, text: str, bases: Bases, form: str, then: Bases | None = None) -> Found:
    return Found(node.start_mark.line + 1, text, bases, form, node.tag not in PLAIN_TAGS, then)


def compose_paths(document: yaml.Node, bases: Bases, working: Bases) -> Iterator[Found]:
    """Each path that Compose reads from a Compose file, each in its own place of the file, with the folders ``bases`` that Compose resolves it against:
    the top-level ``include`` (whose files Compose reads with the include's ``project_directory``, else with the folder of the include's first file, for
    every file of the include, each from the folders ``working`` that Compose resolves the include against: the project folder too for a file that a
    check names directly), ``configs`` and ``secrets``, and each service's ``extends``, settings files, build and bind volumes."""
    root = merged(document)
    for entry in items(root.get("include")):
        fields = merged(entry)
        project = fields.get("project_directory")
        files = [entry] if isinstance(entry, yaml.ScalarNode) else list(scalars(fields.get("path")))
        if isinstance(project, yaml.ScalarNode):
            folders = tuple(Path(os.path.normpath(base / str(project.value))) for base in working)
        else:
            folders = tuple(Path(os.path.normpath(base / str(files[0].value))).parent for base in working) if files else ()
        for node in files:
            yield at(node, str(node.value), bases, "compose include", folders)
        for node in [found for name in ("env_file", "project_directory") for found in scalars(fields.get(name))]:
            yield at(node, str(node.value), bases, "compose include")
    for key in ("configs", "secrets"):
        for entry in merged(root.get(key)).values():
            for node in scalars(merged(entry).get("file")):
                yield at(node, str(node.value), bases, "compose configs or secrets file")
    for service in merged(root.get("services")).values():
        yield from service_paths(merged(service), bases)


def service_paths(fields: dict[str, yaml.Node], bases: Bases) -> Iterator[Found]:
    """Each path of one Compose service: ``extends.file`` (read with the declaring file's folders), settings and label files, build and bind sources."""
    for node in scalars(merged(fields.get("extends")).get("file")):
        yield at(node, str(node.value), bases, "compose extends file", bases)
    for key in ("env_file", "label_file"):
        for entry in items(fields.get(key)):
            for node in [entry] if isinstance(entry, yaml.ScalarNode) else list(scalars(merged(entry).get("path"))):
                yield at(node, str(node.value), bases, "compose env_file or label_file")
    build = fields.get("build")
    for node in [build] if isinstance(build, yaml.ScalarNode) else list(scalars(merged(build).get("context"))):
        yield at(node, str(node.value), bases, "compose build context")
    volumes = fields.get("volumes")
    for entry in volumes.value if isinstance(volumes, yaml.SequenceNode) else []:
        if isinstance(entry, yaml.ScalarNode) and str(entry.value).startswith((".", "/", "~", "$")):
            yield at(entry, str(entry.value).split(":", 1)[0] if not str(entry.value).startswith("$") else str(entry.value), bases, "compose bind source")
        elif str(getattr(merged(entry).get("type"), "value", "")) == "bind":
            for node in scalars(merged(entry).get("source")):
                yield at(node, str(node.value), bases, "compose bind source")


def roles_paths(ansible: Path) -> list[Path]:
    """The relative folders of ``roles_path`` in ``ansible.cfg``, each from ``ansible`` (an absolute one is refused by ``settings_refusals``)."""
    settings = configparser.ConfigParser(interpolation=None)
    try:
        settings.read_string((ansible / "ansible.cfg").read_text(encoding="utf-8", errors="replace") if (ansible / "ansible.cfg").is_file() else "")
    except configparser.Error:
        return []
    written = settings.get("defaults", "roles_path", fallback="")
    return [ansible / part.strip() for part in written.split(":") if part.strip() and not part.strip().startswith(("/", "~"))]


def role_folders_of(ansible: Path, name: str, plays: Bases, owner: Path | None) -> list[Path]:
    """The folders of the role ``name`` as Ansible finds it (``RoleDefinition._load_role_path``) for each playbook folder of ``plays``: the first that
    exists of ``roles/<name>`` beside the playbook, ``<name>`` in each folder of ``roles_path`` (from ``ansible``), ``<name>`` in the folder that holds
    the owning role ``owner`` and ``<name>`` beside the playbook. Each playbook folder that finds one adds it, since any of them may load the file."""
    found: list[Path] = []
    for play in plays:
        folders = [play / "roles", *roles_paths(ansible), *([owner.parent] if owner else []), play]
        target = next((Path(os.path.normpath(folder / name)) for folder in folders if (folder / name).exists()), None)
        if target is not None and target not in found:
            found.append(target)
    return found


def role_folder(tree: Path, relative: str, plays: Bases) -> Path | None:
    """The role folder that holds the file ``relative``: the nearest folder above it from which the file is in one of a role's parts
    (``ROLE_PARTS``) and that stands where Ansible searches for roles (``roles`` beside a playbook folder of ``plays``, a ``roles_path`` folder or a
    playbook folder itself); None for a file of no role."""
    path = tree / relative
    parents = {folder for play in plays for folder in (play / "roles", play)} | set(roles_paths(tree / "ansible"))
    for folder in path.parents:
        if folder == tree:
            return None
        if folder.parent in parents and path.relative_to(folder).parts[0] in ROLE_PARTS and len(path.relative_to(folder).parts) > 1:
            return folder
    return None


def placed(found: Found, role: Path | None, ansible: Path) -> Found:
    """``found`` with a leading ``{{ role_path }}`` or ``{{ playbook_dir }}`` put in: the rest of the text against that folder alone."""
    text = found.text.strip()
    for name, folder in (("role_path", role), ("playbook_dir", ansible)):
        if folder is not None and (match := re.match(rf"\{{\{{\s*{name}\s*\}}\}}/?", text)):
            return Found(found.line, text[match.end() :] or ".", (folder,), found.form, found.tagged, found.then)
    return found


def words(text: str) -> dict[str, str] | None:
    """The arguments of a free-form text as Ansible's own splitter reads them (``key=value`` words, quoted or not, and the rest as ``_raw_params``), or
    None for a text that the splitter refuses."""
    try:
        return {str(key): str(value) for key, value in parse_kv(text).items()}
    except AnsibleError:
        return None


def split_module(text: str) -> tuple[str, str]:
    """A module call written as text: the module's name without its collection, and the rest, split at the first white space of any kind."""
    module, _, rest = text.strip().replace("\t", " ").replace("\n", " ").partition(" ")
    return module.rsplit(".", 1)[-1], rest


def arguments(fields: dict[str, yaml.Node]) -> Iterator[tuple[str, yaml.Node, dict[str, str] | None, dict[str, yaml.Node]]]:
    """Each module call of the task ``fields``: its name without a collection, its node, its free-form words (None when Ansible's splitter refuses them)
    and its mapping arguments (with ``args``)."""
    extra = keyed(fields.get("args"))
    for key, value in fields.items():
        if key in {"action", "local_action"}:
            if isinstance(value, yaml.ScalarNode):
                module, rest = split_module(str(value.value))
                yield module, value, words(rest), extra
            elif isinstance(value, yaml.MappingNode):
                inner = keyed(value)
                module, rest = split_module(str(getattr(inner.get("module"), "value", "")))
                yield module, inner.get("module") or value, words(rest), {**inner, **extra}
        elif isinstance(value, yaml.ScalarNode):
            yield key.rsplit(".", 1)[-1], value, words(str(value.value) or ""), extra
        else:
            yield key.rsplit(".", 1)[-1], value, {}, {**keyed(value), **extra}


def lookup_paths(text: str) -> list[str | None]:
    """Every path argument of each ``lookup``, ``query`` or ``q`` of a file plugin in the template ``text``, as Jinja parses it: a literal string, or None
    for an argument that the gate cannot place (a variable or an expression), a plugin named by a variable and a template that Jinja does not parse."""
    try:
        with warnings.catch_warnings(record=True):
            parsed = jinja2.Environment(autoescape=True).parse(text)
    except jinja2.TemplateSyntaxError:
        return [None] if LOOKUP_CALL.search(text) else []
    found: list[str | None] = []
    for call in parsed.find_all(jinja2.nodes.Call):
        if not (isinstance(call.node, jinja2.nodes.Name) and call.node.name in LOOKUPS and call.args):
            continue
        plugin = call.args[0]
        if not isinstance(plugin, jinja2.nodes.Const):
            found.append(None)
        elif str(plugin.value).removeprefix("ansible.builtin.").removeprefix("ansible.legacy.") in FILE_LOOKUPS:
            found += [path for argument in [*call.args[1:], *(keyword.value for keyword in call.kwargs)] for path in literal_paths(argument)]
            found += [None] if call.dyn_args is not None or call.dyn_kwargs is not None else []
    return found


def literal_paths(node: jinja2.nodes.Node) -> list[str | None]:
    """The strings of a lookup argument: a string, the items of a list or the values of a mapping; None for anything that is not a literal."""
    if isinstance(node, jinja2.nodes.Const):
        return [node.value] if isinstance(node.value, str) else []
    if isinstance(node, (jinja2.nodes.List, jinja2.nodes.Tuple)):
        return [path for item in node.items for path in literal_paths(item)]
    if isinstance(node, jinja2.nodes.Dict):
        return [path for pair in node.items for path in literal_paths(pair.value)]
    return [None]


def ansible_paths(tree: Path, relative: str, document: yaml.Node, plays: Bases) -> Iterator[Found]:
    """Each path that Ansible or the deploy reads from the file ``relative``, with the folders that Ansible searches for it; a role is searched for
    beside each playbook folder of ``plays``."""
    ansible = tree / "ansible"
    role = role_folder(tree, relative, plays)
    bases = ((tree / relative).parent, *((role / "tasks", role / "files", role / "templates", role / "vars") if role else ()))
    found: list[Found] = []
    for mapping in mappings(document):
        found += task_paths(keyed(mapping), bases, ansible, plays, role)
    for value in every_scalar(document):
        if any(mark in str(value.value) for mark in ("{{", "{%")):
            for text in lookup_paths(str(value.value)):
                found.append(at(value, text if text is not None else "{{ variable }}", bases, "ansible file loop or lookup"))
    for path in found:
        yield placed(path, role, ansible)


def task_paths(fields: dict[str, yaml.Node], bases: Bases, ansible: Path, plays: Bases, owner: Path | None) -> list[Found]:
    """Each path that one task, play or role entry (``fields``) names: includes and imports, roles, variable files, controller copies and file loops. A
    role's ``*_from`` file is resolved in each folder of the role that Ansible may find (``role_folders_of``) for the playbook folders ``plays`` and
    the owning role ``owner``."""
    found: list[Found] = []
    for module, node, free, named in arguments(fields):
        if free is None and module in TASK_INCLUDES | ROLE_INCLUDES | CONTROLLER_COPIES:
            found.append(at(node, "{{ unread }}", bases, "ansible free-form arguments"))
            continue
        free = free or {}
        if module in TASK_INCLUDES:
            form = "ansible task, variable or playbook include"
            if isinstance(node, yaml.ScalarNode):
                found.append(at(node, free.get("file") or free.get("dir") or free.get("_raw_params") or "", bases, form, ()))
            found += [at(each, str(each.value), bases, form, ()) for name in ("file", "dir", "_raw_params") for each in scalars(named.get(name))]
        elif module in ROLE_INCLUDES:
            name = named.get("name") or named.get("role")
            if isinstance(name, yaml.ScalarNode) and ("/" in str(name.value) or str(name.value).startswith("~") or any(m in str(name.value) for m in TEMPLATE)):
                found.append(at(name, str(name.value), bases, "ansible role include"))
            targets = role_folders_of(ansible, str(name.value), plays, owner) if isinstance(name, yaml.ScalarNode) else []
            found += [
                at(each, str(each.value), tuple(target / folder for target in targets) or bases, "ansible role include", ())
                for key, folder in ROLE_FILES.items()
                for each in scalars(named.get(key))
            ]
            found += entry_files(name, named, ansible, plays, owner)
        elif module in CONTROLLER_COPIES:
            remote = named.get("remote_src")
            if not (isinstance(remote, yaml.ScalarNode) and str(remote.value).lower() in {"true", "yes", "1", "on"}) and "true" not in free.get(
                "remote_src", ""
            ):
                if "src" in free:
                    found.append(at(node, free["src"], bases, "ansible controller copy src"))
                found += [at(each, str(each.value), bases, "ansible controller copy src") for each in scalars(named.get("src"))]
    for key in FILE_LOOPS & set(fields):
        found += [at(each, str(each.value), bases, "ansible file loop or lookup") for each in scalars(fields[key])]
    found += [at(each, str(each.value), bases, "ansible role vars_files or role path") for each in scalars(fields.get("vars_files"))]
    for key in ("roles", "dependencies"):
        for entry in items(fields.get(key)) if isinstance(fields.get(key), yaml.SequenceNode) else []:
            name = keyed(entry).get("role") or keyed(entry).get("name") if isinstance(entry, yaml.MappingNode) else entry
            if isinstance(name, yaml.ScalarNode) and ("/" in str(name.value) or str(name.value).startswith("~") or any(m in str(name.value) for m in TEMPLATE)):
                found.append(at(name, str(name.value), bases, "ansible role vars_files or role path"))
            found += entry_files(name, {}, ansible, plays, owner)
    return found


def entry_files(name: yaml.Node | None, named: dict[str, yaml.Node], ansible: Path, plays: Bases, owner: Path | None) -> list[Found]:
    """The entry file ``main`` of each part of the role ``name`` that Ansible loads (``ROLE_ENTRIES``) in each folder of the role that it may find
    (``role_folders_of``), as it loads it: the first that exists with ``.yml``, ``.yaml``, ``.json`` or no suffix (``ENTRY_SUFFIXES``); a part
    whose ``*_from`` of ``named`` names another file is loaded from that file instead. Each is placed at the line of the role's name."""
    if not isinstance(name, yaml.ScalarNode) or not str(name.value) or any(mark in str(name.value) for mark in TEMPLATE):
        return []
    targets = role_folders_of(ansible, str(name.value), plays, owner)
    parts = [part for part, key in ROLE_ENTRIES.items() if key is None or key not in named]
    return [at(name, "main", tuple(target / part for target in targets), "ansible role entry", ()) for part in parts] if targets else []


def settings_refusals(tree: Path) -> set[str]:
    """The refusals of ``ansible/ansible.cfg``: each path setting that the controller reads, resolved against ``ansible/``. A file that the settings reader
    does not load is refused by its path."""
    relative = "ansible/ansible.cfg"
    text = (tree / relative).read_text(encoding="utf-8", errors="replace")
    settings = configparser.ConfigParser(interpolation=None)
    try:
        settings.read_string(text)
    except configparser.Error:
        return {f"{relative}: settings that the gate does not read"}
    lines = text.splitlines()
    found: set[str] = set()
    for section in settings.sections():
        for key, value in settings.items(section):
            if key not in SETTINGS:
                continue
            line = next((number for number, written in enumerate(lines, start=1) if re.match(rf"\s*{re.escape(key)}\s*[=:]", written)), 0)
            for path in filter(None, (part.strip() for part in re.split(r"[:,]", value))):
                if reason := path_refusal(tree, Found(line, path, (tree / "ansible",), "ansible.cfg setting")):
                    found.add(f"{relative}:{line}: {reason}")
    return found

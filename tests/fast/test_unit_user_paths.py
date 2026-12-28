"""A systemd unit that runs as another user than the owner starts only programs, and names only files, that this user can reach.

systemd starts a socket or a timer without a look at the program of its service, so a program below a folder that the service's user cannot enter fails only
at the first request, long after the deploy passed. Every unit of the deploy is read here as Ansible loads it (``loads``, with the variables that each
include gives), and so is each folder and file that a task of the deploy makes, with its owner, group and mode (root's where a task names none). A unit with
``DynamicUser=`` or a ``User=`` other than root is judged by the one class of rights that Linux gives its user: the owner's, else the group's, else the others',
even where a later class allows more. Its groups are ``Group=`` (else the group of the user's own name) and ``SupplementaryGroups=``.

Failure modes, each with a planted case: a folder on the way that the user cannot enter, a folder on the way whose mode nothing here fixes, a program that
the user cannot start, a file that the user cannot read, a file that no task places, a working folder that the user cannot enter, a user that a drop-in gives
and a path that the variables do not decide. A folder on the way passes only when every task that makes it gives the user the right to enter it, or when it is
one of Ubuntu's own (``SYSTEM_FOLDERS``).

A unit is read as systemd reads it (systemd.syntax(7), systemd.service(5)): spaces around ``=``, a line that goes on after a backslash with comments in between,
a list that each line of its name adds to and an empty value clears, a drop-in after the unit's own file whatever the order of the tasks, every command of each
``Exec`` line, and a command that ``+`` or ``!`` runs as root whatever the unit's user. Each of these has a planted case, and so have the script that an
interpreter is given (a relative one is in the working folder) and a folder that others can list and not enter. One function (``pieces``) reads the words of
every value, with systemd's quotation marks and escapes. systemd removes them in a command and in ``Environment=`` only (``extract_first_word`` of systemd
255, Ubuntu 24.04's): in a user, a group or a folder they stay part of the name, so there they are a finding, and the check still judges the name in them.

Limits: a group that only the host's own user database gives the user, and a user or group that one side names and the other gives as a number, are not known
here. A file that systemd itself reads as root (``EnvironmentFile=``, ``LoadCredential=``) is not judged, nor is a file that a program opens by a name of its
own. A module or a text that an interpreter is given in place of a script is a finding, because no file is named that could be judged.
"""

from __future__ import annotations

import copy
import itertools
import posixpath
import re
import unittest
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

import jinja2
from jinja2.sandbox import SandboxedEnvironment

from tests.fast.test_vm_target_switches import loads, snapshot
from tests.fast.tool_answers import DEFAULT_HOST, MACHINE_HOST, host_variables

# Folders of Ubuntu 24.04 that every user can enter. A folder of the deploy is never listed: its task gives its mode.
SYSTEM_FOLDERS = frozenset(
    ("/", "/bin", "/etc", "/etc/systemd", "/etc/systemd/system", "/opt", "/run", "/sbin", "/usr", "/usr/bin", "/usr/lib", "/usr/lib/systemd")
    + ("/usr/local", "/usr/local/bin", "/usr/local/sbin", "/usr/sbin")
)
# Folders whose files come from Ubuntu's packages, for every user. A file below /usr/local is the deploy's own, so a task must place it.
PACKAGE_FOLDERS = ("/bin/", "/sbin/", "/usr/bin/", "/usr/lib/", "/usr/sbin/")
SERVICE_HEADER = re.compile(r"^\s*\[Service\]\s*$", re.MULTILINE)
COMMANDS = ("ExecCondition", "ExecStartPre", "ExecStart", "ExecStartPost", "ExecReload", "ExecStop", "ExecStopPost")
FOLDERS = ("RootDirectory", "WorkingDirectory")
# The settings whose value systemd takes with its quotation marks and backslashes.
AS_WRITTEN = ("User", "Group", "SupplementaryGroups", "DynamicUser", *FOLDERS)
# An escape of systemd.syntax(7), and the semicolon that a command escapes to have it as a word of its own.
ESCAPE = re.compile(r"\\(?:([abfnrtvs\\\"']|;(?!\S))|x([0-9A-Fa-f]{2})|([0-7]{3})|u([0-9A-Fa-f]{4})|U([0-9A-Fa-f]{8}))")
NAMED_ESCAPES = dict(zip("abfnrtvs\\\"';", "\a\b\f\n\r\t\v \\\"';", strict=True))
# A backslash at the end of a line continues it, unless another backslash escapes it.
CONTINUED = re.compile(r"(?<!\\)(?:\\\\)*\\$")
# Each kind of interpreter: its names, its options that take the next word, and those that give it a module or a text in place of a script.
INTERPRETERS = (
    (re.compile(r"python[0-9.]*"), ("-W", "-X"), re.compile(r"-[bBdEiIOPqRsSuvx]*[cm].*")),
    (re.compile(r"(?:ba|da|z)?sh"), ("-o", "-O"), re.compile(r"-[A-Za-z]*c[A-Za-z]*")),
    (re.compile(r"perl|ruby|node"), (), re.compile(r"-[A-Za-z]*e|--eval")),
)
OWNER_NAMES = ("", "0", "root")
SWITCHED_OFF = ("", "0", "false", "f", "n", "no", "off")
JOIN_UNIT = "infra/modules/host/tailscale_join.sh.tftpl"
PLACING = ("copy", "file", "get_url", "template")
ENTER, READ = 0o1, 0o4
PUBLISHER = "airbyte-publisher-route.service"


@dataclass(frozen=True)
class Need:
    """A path that a unit names, and what its user must be able to do there: start a program, read a file or enter a folder."""

    path: str
    use: str


@dataclass(frozen=True)
class Rights:
    """What one task gives a folder or a file: its owner, its group and its mode, which is None when it is not an octal number."""

    owner: str
    group: str
    mode: int | None

    def of(self, user: str, groups: frozenset[str]) -> int:
        """The bits of the one class that ``user`` with ``groups`` has, or 0 where the variables do not decide the class or the mode."""
        if self.mode is None or "{" in self.owner + self.group:
            return 0
        shift = 6 if user == self.owner else 3 if self.group in groups else 0
        return self.mode >> shift & 0o7


@dataclass
class Unit:
    """The ``[Service]`` settings of one unit: those of its own file, then those of its drop-ins by name, as systemd reads them."""

    parts: list[tuple[str, list[tuple[str, str]]]] = field(default_factory=list)
    files: set[str] = field(default_factory=set)

    def settings(self) -> Iterator[tuple[str, str]]:
        for _, settings in sorted(self.parts, key=lambda part: part[0]):
            yield from settings

    def last(self, name: str) -> str:
        return ([""] + [value for key, value in self.settings() if key == name])[-1]

    def one(self, name: str) -> str:
        """The value of a setting that has one: the last of them, or nothing after an empty one."""
        return " ".join(words(self.last(name)))

    def every(self, name: str) -> list[str]:
        """The values of a list: an empty one clears those before it."""
        found: list[str] = []
        for key, value in self.settings():
            if key == name:
                found = [*found, value] if value else []
        return found

    def user(self) -> str:
        """The name of the user that the unit runs as, or nothing for a throwaway user, who owns nothing."""
        return "" if self.one("User") in OWNER_NAMES else self.one("User")

    def groups(self) -> frozenset[str]:
        """The groups that the unit gives its user. A throwaway user's own group owns nothing either, so it is left out."""
        named = [self.one("Group") or self.user(), *(group for line in self.every("SupplementaryGroups") for group in words(line))]
        return frozenset(account(group) for group in named if group)

    def other_user(self) -> bool:
        return self.one("DynamicUser").lower() not in SWITCHED_OFF or self.one("User") not in OWNER_NAMES


@dataclass
class Deploy:
    units: dict[str, Unit] = field(default_factory=dict)
    # Each folder and file that a task makes, with what each of those tasks gives.
    rights: dict[str, list[Rights]] = field(default_factory=dict)
    folders: set[str] = field(default_factory=set)


def pieces(value: str) -> Iterator[tuple[str, str]]:
    """Each word of a unit's value as (its text in the file, the word that systemd reads there). A value that systemd does not read is an error."""
    place = 0
    while place < len(value):
        start, read, quote = place, "", ""
        while place < len(value) and (quote or not value[place].isspace()):
            if value[place] == "\\":
                found = ESCAPE.match(value, place)
                if found is None:
                    raise ValueError(f"systemd does not read this value: {value}")
                name, hexadecimal, octal, *longer = found.groups()
                read += NAMED_ESCAPES[name] if name else chr(int(octal, 8) if octal else int(hexadecimal or "".join(filter(None, longer)), 16))
                place = found.end()
                continue
            letter = value[place]
            place += 1
            if letter == quote:
                quote = ""
            elif not quote and letter in "\"'":
                quote = letter
            else:
                read += letter
        if quote:
            raise ValueError(f"systemd does not read this value: {value}")
        if place > start:
            yield value[start:place], read
        place += 1


def words(value: str) -> list[str]:
    return [word for _, word in pieces(value)]


def account(name: str) -> str:
    """The name of a user or a group, with root's number and an owner that a task does not name as root."""
    return "root" if name in OWNER_NAMES else name


def environment() -> SandboxedEnvironment:
    made = SandboxedEnvironment(
        undefined=jinja2.StrictUndefined, autoescape=jinja2.select_autoescape(default_for_string=False), trim_blocks=True, keep_trailing_newline=True
    )
    made.filters |= {"basename": posixpath.basename, "dirname": posixpath.dirname}
    return made


def rendered(value: object, variables: dict[str, Any]) -> str:
    """``value`` with the variables put in until no template is left; the text stays a template where the variables do not decide it."""
    text = str(value)
    for _ in range(10):
        if "{{" not in text and "{%" not in text:
            return text
        try:
            text = environment().from_string(text).render(variables)
        except jinja2.TemplateError, TypeError, ValueError:
            return text
    return text


def items(loop: object, variables: dict[str, Any]) -> list[object]:
    """The items of a task's loop: a list as it is, or the list that a variable holds. Any other loop gives one item that no template can render."""
    if isinstance(loop, str) and (name := re.fullmatch(r"\{\{ *(\w+) *\}\}", loop)):
        loop = variables.get(name.group(1))
    return loop if isinstance(loop, list) else [jinja2.StrictUndefined(name="item")]


def logical_lines(text: str) -> Iterator[str]:
    """The lines of a unit file with each continued line joined to the next; a comment is left out, between continued lines too."""
    held = ""
    for line in text.splitlines():
        part = line.lstrip()
        if part.startswith(("#", ";")):
            continue
        if CONTINUED.search(part):
            held += part[:-1] + " "
            continue
        yield (held + part).strip()
        held = ""
    if held:
        yield held.strip()


def service_settings(text: str) -> list[tuple[str, str]]:
    found, inside = [], False
    for line in logical_lines(text):
        name, equals, value = line.partition("=")
        if line.startswith("["):
            inside = line == "[Service]"
        elif inside and equals:
            found.append((name.strip(), value.strip()))
    return found


def unit_name(place: str) -> str:
    """The unit that the file ``place`` belongs to: its own name, or the name of the ``.d`` folder that holds a drop-in."""
    folder = posixpath.basename(posixpath.dirname(place))
    return folder.removesuffix(".d") if folder.endswith(".service.d") else posixpath.basename(place)


def read_deploy(records: list[dict[str, Any]], host: dict[str, Any]) -> Deploy:
    """The units, folders and files that the tasks ``records`` make on a host with the variables ``host``."""
    deploy = Deploy()
    for record in records:
        module = str(record["own"].get("action", "")).rpartition(".")[2] if record["kind"] == "task" else ""
        given = record["own"].get("args", {})
        if module not in PLACING or given.get("state") == "absent":
            continue
        variables = host | record["vars"]
        for item in items(record["own"]["loop"], variables) if "loop" in record["own"] else [None]:
            named = variables | {"item": item}
            values = {key: rendered(given.get(key, ""), named) for key in ("dest", "path", "owner", "group", "mode", "content")}
            place = values["path"] or values["dest"]
            mode = int(values["mode"], 8) if re.fullmatch(r"[0-7]{3,4}", values["mode"]) else None
            deploy.rights.setdefault(place, []).append(Rights(account(values["owner"]), account(values["group"]), mode))
            if given.get("state") == "directory":
                deploy.folders.add(place)
            if SERVICE_HEADER.search(values["content"]):
                add_unit(deploy, place, values["content"], f"ansible/{record['file']}")
    return deploy


def add_unit(deploy: Deploy, place: str, text: str, file: str) -> None:
    unit = deploy.units.setdefault(unit_name(place), Unit())
    unit.parts.append(("" if posixpath.basename(place) == unit_name(place) else posixpath.basename(place), service_settings(text)))
    unit.files.add(file)


def commands(unit: Unit) -> Iterator[list[str]]:
    """The words of each command that the unit's user starts, the program first. A command with ``+`` or a single ``!`` runs as root, so it is left out."""
    for name in COMMANDS:
        for value in unit.every(name):
            command: list[str] = []
            for written, word in [*pieces(value), (";", ";")]:
                if written != ";":
                    command.append(word)
                    continue
                if command:
                    prefix = re.match(r"[-@:+!|]*", command[0])
                    marks = prefix.group() if prefix else ""
                    program = [command[0][len(marks) :], *command[2 if "@" in marks else 1 :]]
                    if "+" not in marks and marks.count("!") != 1:
                        yield program
                command = []


def script_of(command: list[str], folder: str) -> Iterator[Need]:
    """The script that the ``command`` gives its interpreter, or nothing when its program is none."""
    kinds = [(valued, inline) for names, valued, inline in INTERPRETERS if names.fullmatch(posixpath.basename(command[0]))]
    rest = iter(command[1:] if kinds else [])
    for word in rest:
        valued, inline = kinds[0]
        if inline.fullmatch(word):
            yield Need(f"{command[0]} {word}", "judge")
            return
        if word in valued:
            next(rest, None)
        elif not word.startswith("-"):
            yield Need(word if re.match(r"/|\{\{|\$", word) else posixpath.join(folder or "/", word), "read")
            return


def needs(unit: Unit) -> Iterator[Need]:
    """Each path that the unit names and that its user needs."""
    folder = unit.one("WorkingDirectory").removeprefix("-")
    for name in FOLDERS:
        if value := unit.one(name).removeprefix("-"):
            yield Need(value, "enter")
    for value in unit.every("Environment"):
        yield from (Need(part, "read") for word in words(value) for part in named(word))
    for command in commands(unit):
        yield Need(command[0], "start")
        yield from (Need(part, "read") for word in command[1:] for part in named(word))
        if posixpath.basename(command[0]) == "env":
            command = list(itertools.dropwhile(lambda word: re.match(r"-|\w+=", word), command[1:]))
            if command and "/" in command[0]:
                yield Need(command[0], "start")
        if command:
            yield from script_of(command, folder)


def named(word: str) -> list[str]:
    """The absolute paths in one word, and the parts of it that the variables do not decide."""
    return [part for part in re.split(r"[=:]", word) if part.startswith("/") or "{{" in part]


def path_problem(need: Need, unit: Unit, deploy: Deploy) -> str:
    """Why the unit's user cannot use the path of ``need``, or an empty text."""
    path, user, groups = need.path, unit.user(), unit.groups()
    if need.use == "judge":
        return f"{path}: it names no script that this check can judge"
    if not path.startswith("/") or "{{" in path or "{%" in path or "$" in path:
        return f"{path}: the variables do not decide this path"
    path = posixpath.normpath(path)
    for folder in reversed(ancestors(path)):
        given = deploy.rights.get(folder)
        if given is None and folder not in SYSTEM_FOLDERS:
            return f"{path}: no task sets the mode of the folder {folder}"
        if any(not rights.of(user, groups) & ENTER for rights in given or []):
            return f"{path}: the unit's user cannot enter the folder {folder}"
    given = deploy.rights.get(path)
    if given is None:
        return "" if path in SYSTEM_FOLDERS or path.startswith(PACKAGE_FOLDERS) else f"{path}: no task places this file"
    needed = {"start": READ | ENTER, "enter": ENTER, "read": READ}[need.use] | (ENTER if path in deploy.folders else 0)
    use = "enter" if path in deploy.folders else need.use
    return f"{path}: the unit's user cannot {use} it" if any(rights.of(user, groups) & needed != needed for rights in given) else ""


def ancestors(path: str) -> list[str]:
    """The folders above ``path``, the nearest first."""
    found = [posixpath.dirname(path)]
    while found[-1] != "/":
        found.append(posixpath.dirname(found[-1]))
    return found


def problems(deploy: Deploy) -> list[str]:
    found = []
    for name, unit in sorted(deploy.units.items()):
        found += [
            f"{name}: {setting}={value}: systemd keeps the quotation marks and the backslashes of this setting"
            for setting, value in unit.settings()
            if setting in AS_WRITTEN and re.search(r"[\"'\\\\]", value)
        ]
        if not unit.other_user():
            continue
        if not unit.every("ExecStart"):
            found.append(f"{name}: it runs as another user, and no task of the deploy names its program")
        found += list(dict.fromkeys(f"{name}: {problem}" for need in needs(unit) if (problem := path_problem(need, unit, deploy))))
    return found


class UnitUserPathsTest(unittest.TestCase):
    def deploy(self, change: Callable[[dict[str, Any]], None] | None = None, host: tuple[str, str] = DEFAULT_HOST) -> Deploy:
        """The staged deploy, with ``change`` made to a copy of each task before it is read."""
        records = copy.deepcopy(loads())
        for record in records:
            if change is not None and record["kind"] == "task":
                change(record["own"].get("args", {}))
        deploy = read_deploy(records, host_variables(snapshot(), *host))
        add_unit(deploy, "/etc/systemd/system/tailscale-join.service", (snapshot() / JOIN_UNIT).read_text(), JOIN_UNIT)
        return deploy

    def test_every_unit_that_runs_as_another_user_reaches_its_programs_and_files_on_both_kinds_of_host(self) -> None:
        for host in (DEFAULT_HOST, MACHINE_HOST):
            with self.subTest(host=host[0]):
                self.assertEqual([], problems(self.deploy(host=host)))

    def test_the_units_that_run_as_another_user_are_the_routes_of_airbyte_and_every_file_with_a_service_is_read(self) -> None:
        deploy = self.deploy()
        routes = {f"airbyte-{name}.service" for name in ("aistor-route", "api-route", "postgres", "publisher-route")}
        self.assertEqual(routes, {name for name, unit in deploy.units.items() if unit.other_user()})
        tree = snapshot()
        written = {
            str(path.relative_to(tree))
            for folder in ("ansible", "compose", "infra", "scripts")
            for path in (tree / folder).rglob("*")
            if path.is_file() and SERVICE_HEADER.search(path.read_text(errors="replace"))
        }
        self.assertEqual(written, {file for unit in deploy.units.values() for file in unit.files})

    def test_a_program_or_a_file_that_the_units_user_cannot_reach_is_named_with_its_cause(self) -> None:
        """Each change is made to the publisher's proxy, whose unit and script are right as they are, so its one problem is the planted one."""

        def script(place: str, mode: str = "0755") -> Callable[[dict[str, Any]], None]:
            def change(given: dict[str, Any]) -> None:
                if str(given.get("src", "")).endswith("/publisher_proxy.py"):
                    given |= {"dest": place, "mode": mode}
                self.service(given, lambda text: re.sub(r"ExecStart=.*", f"ExecStart=/usr/bin/python3 -I {place}", text))

            return change

        sbin = "/usr/local/sbin/proxy"
        cases = {
            "the folder of the stack": (
                script("/opt/platform/airbyte/proxy.py"),
                "/opt/platform/airbyte/proxy.py: the unit's user cannot enter the folder /opt/platform",
            ),
            "a folder that no task makes": (script("/srv/proxy.py"), "/srv/proxy.py: no task sets the mode of the folder /srv"),
            "a script of its owner alone": (script(sbin, "0700"), f"{sbin}: the unit's user cannot read it"),
            "a mode that is not a number": (script(sbin, "u=rwx"), f"{sbin}: the unit's user cannot read it"),
            "a path that the variables leave open": (script("/usr/local/sbin/{{ nowhere }}"), "/usr/local/sbin/{{: the variables do not decide this path"),
            "a script that no task places": (
                self.added("ExecStartPre=/usr/bin/python3 /usr/local/sbin/absent"),
                "/usr/local/sbin/absent: no task places this file",
            ),
            "a program that others can only read": (self.added("ExecStartPre=/etc/pod_guard/rule"), "/etc/pod_guard/rule: the unit's user cannot start it"),
            "a working folder below the stack's": (
                self.added("WorkingDirectory=/opt/platform/compose"),
                "/opt/platform/compose: the unit's user cannot enter the folder /opt/platform",
            ),
            "a file that a setting names": (
                self.added("Environment=KEY=/etc/workload_access/workloads.json"),
                "/etc/workload_access/workloads.json: the unit's user cannot read it",
            ),
        }
        self.assertEqual([], problems(self.deploy(script(sbin))), "the control: the same change with a place and a mode that are right")
        for label, (change, problem) in cases.items():
            with self.subTest(label=label):
                self.assertIn(f"{PUBLISHER}: {problem}", problems(self.deploy(change)))

    def test_a_unit_is_read_as_systemd_reads_it(self) -> None:
        """Lines that are added to the publisher's unit, and the one problem that they make, or none."""
        rule, listed = "/etc/pod_guard/rule", "/etc/workload_access/workloads.json"
        started, read = f"{rule}: the unit's user cannot start it", f"{listed}: the unit's user cannot read it"
        cases = {
            "spaces around the sign": (f"ExecStartPre = {rule}", [started]),
            "a continued line": (f"ExecStartPre=/usr/bin/cat \\\n  {listed}", [read]),
            "a continued line with a comment in it": (f"ExecStartPre=/usr/bin/cat \\\n# a comment\n; another\n  {listed}", [read]),
            "a comment with a backslash at its end": (f"# a comment \\\nExecStartPre={rule}", [started]),
            "a repeated name": (f"ExecStartPre={rule}\nExecStartPre=/usr/bin/true", [started]),
            "an empty value after it": (f"ExecStartPre={rule}\nExecStartPre=\nExecStartPre=/usr/bin/true", []),
            "an empty value with spaces": (f"Environment=KEY={listed}\nEnvironment = ", []),
            "an empty value before it": (f"ExecStartPre=\nExecStartPre={rule}", [started]),
            "an empty user": ("User=nobody\nUser=\nDynamicUser=\nExecStartPre=/etc/pod_guard/rule", []),
            "a second command of one line": (f"ExecStartPre=/usr/bin/true ; {rule}", [started]),
            "a second command that is no command, in quotation marks": (f'ExecStartPre=/usr/bin/true ";" {rule}', []),
            "a second command that is no command, after a backslash": (f"ExecStartPre=/usr/bin/true \\; {rule}", []),
            "a program in quotation marks": (f'ExecStartPre="{rule}"', [started]),
            "a program with an escape": (r"ExecStartPre=/etc/pod_guard/\x72ule", [started]),
            "a file in quotation marks": (f"ExecStartPre=/usr/bin/cat '{listed}'", [read]),
            "a setting in quotation marks": (f'Environment="KEY={listed}" OTHER=1', [read]),
            "a command before the start": (f"ExecCondition={rule}", [started]),
            "a command after the start": (f"ExecStartPost={rule}", [started]),
            "a command at the stop": (f"ExecStopPost=-{rule}", [started]),
            "a command with a name of its own": (f"ExecStartPre=-@{rule} name", [started]),
            "a command as root": (f"ExecStartPre=-+{rule}\nExecStartPre=!{rule}", []),
            "a command with the user's rights": (f"ExecStartPre=!!{rule}", [started]),
            "a list of places that is no command": ("ExecPaths=/srv\nExecSearchPath=/srv", []),
            "a relative script": ("WorkingDirectory=/etc/workload_access\nExecStartPre=/usr/bin/python3 -I -X dev workloads.json", [read]),
            "a relative script through env": ("WorkingDirectory=-/etc/workload_access\nExecStartPre=/usr/bin/env A=1 python3 workloads.json", [read]),
            "a relative script of a shell": ("WorkingDirectory=/etc/workload_access\nExecStartPre=/bin/bash -e -o pipefail workloads.json", [read]),
            "a module": ("ExecStartPre=/usr/bin/python3 -Im proxy", ["/usr/bin/python3 -Im: it names no script that this check can judge"]),
            "a text for a shell": ("ExecStartPre=/bin/sh -c 'exec proxy'", ["/bin/sh -c: it names no script that this check can judge"]),
            "a script that a variable names": ("ExecStartPre=/usr/bin/python3 ${SCRIPT}", ["${SCRIPT}: the variables do not decide this path"]),
        }
        for label, (text, expected) in cases.items():
            with self.subTest(label=label):
                self.assertEqual([f"{PUBLISHER}: {problem}" for problem in expected], problems(self.deploy(self.added(text))))

    def test_a_folder_that_others_can_list_and_not_enter_is_refused_on_the_way_and_as_the_working_folder(self) -> None:
        for text, problem in (
            ("ExecStartPre=/usr/bin/cat /etc/pod_guard/rule", "/etc/pod_guard/rule: the unit's user cannot enter the folder /etc/pod_guard"),
            ("WorkingDirectory=/etc/pod_guard", "/etc/pod_guard: the unit's user cannot enter it"),
            ("Environment=FOLDER=/etc/pod_guard", "/etc/pod_guard: the unit's user cannot enter it"),
        ):
            for mode, expected in (("0744", [f"{PUBLISHER}: {problem}"]), ("0755", [])):

                def change(given: dict[str, Any], text: str = text, mode: str = mode) -> None:
                    if given.get("path") == "{{ pod_guard_directory }}":
                        given["mode"] = mode
                    self.added(text)(given)

                with self.subTest(text=text, mode=mode):
                    self.assertEqual(expected, problems(self.deploy(change)))

    def test_the_one_class_of_rights_that_the_units_user_has_decides(self) -> None:
        """Linux takes the rights of the owner, else those of the group, else those of the others, and never adds a class to another."""
        cases = {
            "the group's, which are less than the others'": ("User=svc\nGroup=app", ("root", "app", "0705"), False),
            "the group's, which are more": ("User=svc\nGroup=app", ("root", "app", "0750"), True),
            "the group of the user's own name": ("User=svc", ("root", "svc", "0705"), False),
            "a second group": ("User=svc\nSupplementaryGroups=one app", ("root", "app", "0705"), False),
            "a second group in quotation marks": ('User=svc\nSupplementaryGroups="app"', ("root", "app", "0705"), False),
            "a second group in the other marks among several": ("User=svc\nSupplementaryGroups=one 'app' two", ("root", "app", "0705"), False),
            "a second group that a later line adds to": ("User=svc\nSupplementaryGroups=app\nSupplementaryGroups=one", ("root", "app", "0705"), False),
            "a group in quotation marks": ('User=svc\nGroup="app"', ("root", "app", "0705"), False),
            "a user in quotation marks": ('User="svc"', ("svc", "app", "0077"), False),
            "a second group that a later line clears": ("User=svc\nSupplementaryGroups=app\nSupplementaryGroups=", ("root", "app", "0705"), True),
            "root's group, which no task names": ("User=svc\nGroup=0", ("", "", "0705"), False),
            "a throwaway user in the group": ("Group=app", ("root", "app", "0705"), False),
            "a throwaway user in no group": ("", ("root", "app", "0750"), False),
            "the owner's, which are more": ("User=svc", ("svc", "app", "0700"), True),
            "the owner's, which are less than the group's and the others'": ("User=svc\nGroup=app", ("svc", "app", "0077"), False),
            "an owner that the variables leave open": ("User=svc", ("{{ nowhere }}", "root", "0755"), False),
        }
        for label, (user, (owner, group, mode), passes) in cases.items():
            for place, problem in (
                ("{{ airbyte_publisher_proxy_script }}", "/usr/local/sbin/publisher_proxy: the unit's user cannot read it"),
                ("{{ pod_guard_directory }}", "/etc/pod_guard/rule: the unit's user cannot enter the folder /etc/pod_guard"),
            ):

                def change(given: dict[str, Any], place: str = place, user: str = user, owner: str = owner, group: str = group, mode: str = mode) -> None:
                    if place in (given.get("path"), given.get("dest")):
                        given |= {"owner": owner, "group": group, "mode": mode}
                    if given.get("dest") == "{{ pod_guard_directory }}/rule":
                        given["mode"] = "0777"
                    self.added(f"{user}\nEnvironment=RULE=/etc/pod_guard/rule")(given)

                with self.subTest(label=label, place=place):
                    found = [text for text in problems(self.deploy(change)) if "quotation marks" not in text]
                    self.assertEqual([] if passes else [f"{PUBLISHER}: {problem}"], found)

    def test_a_name_or_a_folder_in_quotation_marks_is_named_because_systemd_keeps_the_marks(self) -> None:
        for setting in (
            'User="svc"',
            "User='root'",
            'Group="app"',
            'SupplementaryGroups=one "app"',
            'DynamicUser="yes"',
            'WorkingDirectory="/etc"',
            'RootDirectory="/"',
            r"User=s\x76c",
        ):
            with self.subTest(setting=setting):
                name, _, value = setting.partition("=")
                problem = f"{PUBLISHER}: {name}={value}: systemd keeps the quotation marks and the backslashes of this setting"
                self.assertIn(problem, problems(self.deploy(self.added(setting))))

    def test_words_are_read_with_the_marks_and_escapes_that_systemd_removes(self) -> None:
        cases = {
            "": [],
            "  one   two\tthree ": ["one", "two", "three"],
            '"one two" \'three "four"\'': ["one two", 'three "four"'],
            "o\"n\"e ''": ["one", ""],
            r"a\sb \x2fsrv \057srv '\'' \\ \u00e9": ["a b", "/srv", "/srv", "'", "\\", "\u00e9"],
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(expected, words(value))
        for value in ('"open', "'open", r"a\qb", "end\\"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                words(value)

    def added(self, text: str) -> Callable[[dict[str, Any]], None]:
        """The change that adds the lines ``text`` to the publisher's unit."""
        return lambda given: self.service(given, lambda unit: unit.replace("DynamicUser=yes", f"DynamicUser=yes\n{text}"))

    @staticmethod
    def service(given: dict[str, Any], change: Callable[[str], str]) -> None:
        if str(given.get("dest", "")).endswith("{{ airbyte_publisher_proxy_unit }}.service"):
            given["content"] = change(given["content"])

    def test_a_user_that_the_unit_or_a_drop_in_gives_is_judged_and_root_is_not(self) -> None:
        def unit(user: str) -> Callable[[dict[str, Any]], None]:
            def change(given: dict[str, Any]) -> None:
                if given.get("dest") == "/etc/systemd/system/workload-credentials.service":
                    given["content"] = given["content"].replace("[Service]\n", f"[Service]\n{user}\n")

            return change

        refused = "workload-credentials.service: /usr/local/sbin/workload_credentials: the unit's user cannot read it"
        for user in ("User=nobody", "DynamicUser=yes", "DynamicUser=1", "User=root\nDynamicUser=true"):
            with self.subTest(user=user):
                self.assertEqual([refused], problems(self.deploy(unit(user))))
        for user in ("User=root", "User=0", "DynamicUser=no", "User=nobody\nUser=root"):
            with self.subTest(user=user):
                self.assertEqual([], problems(self.deploy(unit(user))))
        deploy = self.deploy()
        add_unit(deploy, "/etc/systemd/system/workload-credentials.service.d/user.conf", "[Service]\nUser=nobody\n", "planted")
        self.assertEqual([refused], problems(deploy))
        add_unit(deploy, "/etc/systemd/system/packaged.service", "[Service]\nUser=nobody\n", "planted")
        self.assertIn("packaged.service: it runs as another user, and no task of the deploy names its program", problems(deploy))

    def test_a_drop_in_that_a_task_writes_before_the_unit_is_read_after_it(self) -> None:
        deploy = Deploy()
        add_unit(deploy, "/etc/systemd/system/planted.service.d/user.conf", "[Service]\nUser=nobody\n", "planted")
        add_unit(deploy, "/etc/systemd/system/planted.service", "[Service]\nUser=root\nExecStart=/srv/program\n", "planted")
        self.assertEqual(["planted.service: /srv/program: no task sets the mode of the folder /srv"], problems(deploy))


if __name__ == "__main__":
    unittest.main()

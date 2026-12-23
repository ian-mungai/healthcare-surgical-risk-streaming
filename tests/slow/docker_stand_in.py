"""A stand-in for the ``docker`` command, for the tests of the Docker read-back on a machine with no engine.

It models only the commands that the read-back and its plants send, with the behaviour of Docker Engine that the tests depend on:

- ``volume create`` succeeds when the name exists and leaves that volume as it was; ``container create`` and ``network create`` refuse a name that is taken.
- A name filter is a regular expression, and an image reference filter with no tag matches every tag of that repository.
- A container create that does not say ``--pull=never`` may pull from the network.
- A container list shows a container that is not running only with ``--all``, and an image list shows an untagged image that a child image is built on only
  with ``--all``. An ID is listed whole only with ``--no-trunc`` (an image's with the ``sha256:`` prefix).
- An import to a tag that an image holds moves the tag and leaves the old image untagged.
- An inspect template reads the label field of its own type: ``.Config.Labels`` for a container and an image, ``.Labels`` for a volume and a network.
- An image that a container references is not removed.

It tests the parser of the read-back only and proves no behavior of Docker. Every command, option, filter and template that it does not model fails the
test, and its answers are the tests' own. The real engine of the VM is what proves the plants and the read-back (``tests/slow/test_docker_read_back.py``).
"""

from __future__ import annotations

import hashlib
import re
import tarfile
from collections.abc import Callable, Sequence
from subprocess import CompletedProcess
from typing import Any

from scripts.stack.spark_slot import LISTING, OWNER_LABEL

KINDS = ("container", "volume", "network", "image")
VERSION = ["version", "--format", "{{.Server.Version}}"]
# The label field of each type in the answer of its inspect: a container's and an image's is in its config, a volume's and a network's is at the top.
INSPECT_LABEL = {
    "container": re.compile(r'\{\{index \.Config\.Labels "([^"]+)"\}\}'),
    "image": re.compile(r'\{\{index \.Config\.Labels "([^"]+)"\}\}'),
    "volume": re.compile(r'\{\{index \.Labels "([^"]+)"\}\}'),
    "network": re.compile(r'\{\{index \.Labels "([^"]+)"\}\}'),
}
# The templates and the filters of each listing that the stand-in models.
FORMATS = {
    "container": {"{{.Names}}", "{{.ID}}", LISTING},
    "volume": {"{{.Name}}"},
    "network": {"{{.Name}}", "{{.ID}}"},
    "image": {"{{.Repository}}:{{.Tag}}", "{{.ID}}"},
}
FILTERS = {"container": {"label", "name"}, "volume": {"label", "name"}, "network": {"label", "name"}, "image": {"label", "reference"}}
# A fault: a function of the arguments of one command that returns the reply to give instead of the model's, or ``None`` to let the model answer.
Fault = Callable[[list[str]], CompletedProcess[str] | Exception | None]


def require(condition: bool, text: str) -> None:
    """Fail the test that sent a command the model does not allow."""
    if not condition:
        raise AssertionError(text)


def reply(argv: Sequence[str], out: str = "", err: str = "", code: int = 0) -> CompletedProcess[str]:
    return CompletedProcess(list(argv), code, out, err)


class StandInEngine:
    def __init__(self) -> None:
        self.objects: dict[str, dict[str, dict[str, Any]]] = {kind: {} for kind in KINDS}
        self.sent: list[list[str]] = []
        self.faults: list[Fault] = []
        self._count = 0

    def add(self, kind: str, name: str, labels: dict[str, str] | None = None, state: str = "created", *, intermediate: bool = False) -> str:
        """Put an object in the engine as it was before the test, and return its ID (a volume's ID is its name). An ``intermediate`` image is one that a child
        image is built on."""
        self._count += 1
        ident = name if kind == "volume" else hashlib.sha256(f"{kind}{self._count}".encode()).hexdigest()
        self.objects[kind][ident] = {"name": name, "labels": dict(labels or {}), "state": state, "intermediate": intermediate}
        return ident

    def names(self, kind: str) -> list[str]:
        return [found["name"] for found in self.objects[kind].values()]

    def removals(self) -> list[list[str]]:
        return [words for words in self.sent if "rm" in words[:3]]

    def __call__(self, program: str, argv: Sequence[str], **_options: Any) -> CompletedProcess[str]:
        require(program == "docker", "the stand-in runs only docker")
        words = list(argv)
        self.sent.append(words)
        for fault in self.faults:
            made = fault(words)
            if isinstance(made, Exception):
                raise made
            if made is not None:
                return made
        return self._model(words)

    def answer(self, words: list[str]) -> CompletedProcess[str]:
        """The reply of the model itself, for a fault that changes only part of it."""
        return self._model(words)

    def _model(self, words: list[str]) -> CompletedProcess[str]:
        require(len(words) >= 2 or words == VERSION, "the stand-in does not model this command")
        if words == VERSION:
            return reply(words, "27.0.0-synthetic\n")
        require(words[0] in KINDS, "the stand-in does not model this command")
        kind, verb = words[0], words[1]
        if words[:2] == ["image", "import"]:
            return self._import(words)
        if verb == "ls":
            return self._list(kind, words)
        if verb == "create":
            return self._create(kind, words)
        if verb == "inspect":
            return self._inspect(kind, words)
        if verb == "rm":
            return self._remove(kind, words)
        raise AssertionError("the stand-in does not model this command")

    def _options(self, words: list[str], start: int, flags: dict[str, bool]) -> tuple[list[tuple[str, str]], list[str]]:
        """The options and the positional words of ``words`` from ``start``. ``flags`` maps each option that the stand-in models to whether it takes a value
        (``--flag value``, or ``--flag=value`` written whole as the key); any other option fails the test."""
        found: list[tuple[str, str]] = []
        rest: list[str] = []
        index = start
        while index < len(words):
            word = words[index]
            if word.startswith("--"):
                require(word in flags, "the stand-in does not model this argument")
                if flags[word]:
                    require(index + 1 < len(words), "the stand-in needs a value for this argument")
                    found.append((word, words[index + 1]))
                    index += 2
                    continue
                found.append((word, ""))
            else:
                rest.append(word)
            index += 1
        return found, rest

    def _list(self, kind: str, words: list[str]) -> CompletedProcess[str]:
        # docker volume ls has no --no-trunc: only the other kinds take it, as the real CLI does.
        flags = {"--filter": True, "--format": True}
        if kind != "volume":
            flags["--no-trunc"] = False
        if kind in ("container", "image"):
            flags["--all"] = False
        options, rest = self._options(words, 2, flags)
        require(not rest, "the stand-in lists with options only")
        formats = [value for flag, value in options if flag == "--format"]
        require(len(formats) == 1 and formats[0] in FORMATS[kind], "the stand-in does not model this template")
        form = formats[0]
        filters = [value for flag, value in options if flag == "--filter"]
        for wanted in filters:
            key, equals, value = wanted.partition("=")
            require(equals == "=" and key in FILTERS[kind], "the stand-in does not model this filter")
            require(key != "reference" or not set(value) & set("*?[\\"), "the stand-in does not model a pattern in a reference filter")
        every = any(flag == "--all" for flag, _ in options)
        whole = any(flag == "--no-trunc" for flag, _ in options)
        rows = []
        for ident, found in self.objects[kind].items():
            shown = "/" + found["name"] if kind == "container" else found["name"]
            hidden = (kind == "container" and found["state"] != "running") or (kind == "image" and found["intermediate"])
            if (every or not hidden) and all(self._matches(found, shown, wanted) for wanted in filters):
                if form == "{{.ID}}":
                    require(whole, "the stand-in lists an ID whole only with --no-trunc")
                    rows.append(("sha256:" if kind == "image" else "") + ident + "\n")
                elif form == LISTING:
                    rows.append(f"{ident}|{found['state']}|{found['labels'].get(OWNER_LABEL, '')}\n")
                else:
                    rows.append(found["name"] + "\n")
        return reply(words, "".join(rows))

    def _matches(self, found: dict[str, Any], shown: str, wanted: str) -> bool:
        key, _, value = wanted.partition("=")
        if key == "label":
            label, equals, expected = value.partition("=")
            return label in found["labels"] and (not equals or found["labels"][label] == expected)
        if key == "name":
            return re.search(value, shown) is not None
        # An image reference filter matches the whole reference, and a reference that holds no tag matches every tag of that repository.
        return found["name"] == value or (":" not in value.rpartition("/")[2] and found["name"].startswith(value + ":"))

    def _taken(self, kind: str, name: str) -> bool:
        return name in self.names(kind)

    def _create(self, kind: str, words: list[str]) -> CompletedProcess[str]:
        flags = {"--label": True, "--name": True, "--pull=never": False}
        if kind != "container":
            flags = {"--label": True}
        options, rest = self._options(words, 2, flags)
        labels: dict[str, str] = {}
        name = ""
        for flag, value in options:
            if flag == "--label":
                key, _, label = value.partition("=")
                labels[key] = label
            elif flag == "--name":
                name = value
        if kind != "container":
            require(len(rest) == 1, "a volume or a network create names one resource")
            name = rest[0]
        if kind == "volume":
            if name not in self.objects["volume"]:
                self.add("volume", name, labels)
            return reply(words, name + "\n")
        if self._taken(kind, name) and name:
            return reply(words, err=f"Error response from daemon: Conflict. The name {name} is already in use.\n", code=1)
        image = ""
        if kind == "container":
            require("--pull=never" in words, "a container create that does not forbid a pull may pull an image from the network")
            require(len(rest) >= 2, "an image made from an empty archive holds no command, so a container create names one")
            held = self._find("image", rest[0])
            if held is None:
                return reply(words, err="Error response from daemon: No such image\n", code=1)
            image = held
            name = name or "synthetic_" + hashlib.sha256(str(self._count).encode()).hexdigest()[:8]
        ident = self.add(kind, name, labels)
        if image:
            self.objects["container"][ident]["image"] = image
        return reply(words, ident + "\n")

    def _import(self, words: list[str]) -> CompletedProcess[str]:
        options, rest = self._options(words, 2, {"--change": True})
        labels: dict[str, str] = {}
        for _, value in options:
            require(value.startswith("LABEL "), "the stand-in models a LABEL change only")
            key, _, label = value.removeprefix("LABEL ").partition("=")
            labels[key] = label
        require(len(rest) == 2, "an import names its archive and its reference")
        source, name = rest
        with tarfile.open(source) as archive:
            require(not archive.getmembers(), "the fixture image is made from an empty archive")
        for held in self.objects["image"].values():
            if held["name"] == name:
                held["name"] = "<none>:<none>"
        return reply(words, "sha256:" + self.add("image", name, labels) + "\n")

    def _find(self, kind: str, ident: str) -> str | None:
        bare = ident.removeprefix("sha256:")
        for found_id, found in self.objects[kind].items():
            if bare in (found_id, found["name"]) or (kind == "container" and bare == found["name"]):
                return found_id
        return None

    def _inspect(self, kind: str, words: list[str]) -> CompletedProcess[str]:
        require(len(words) == 5 and words[2] == "--format", "the stand-in inspects with one template and one object")
        key = INSPECT_LABEL[kind].fullmatch(words[3])
        if key is None:
            raise AssertionError("the label field of this template is not the type's: .Config.Labels for a container or an image, .Labels otherwise")
        found_id = self._find(kind, words[4])
        if found_id is None:
            return reply(words, err="Error: No such object\n", code=1)
        return reply(words, self.objects[kind][found_id]["labels"].get(key.group(1), "") + "\n")

    def _remove(self, kind: str, words: list[str]) -> CompletedProcess[str]:
        options, rest = self._options(words, 2, {"--force": False} if kind == "container" else {})
        require(len(rest) == 1 and (kind == "container" or not options), "the stand-in removes one object by its ID")
        found_id = self._find(kind, rest[0])
        if found_id is None:
            return reply(words, err="Error: No such object\n", code=1)
        if kind == "image":
            users = [ident for ident, box in self.objects["container"].items() if box.get("image") == found_id]
            if users:
                return reply(
                    words,
                    err=f"Error response from daemon: conflict: unable to delete {found_id} (must be forced) - image is being used by container {users[0]}\n",
                    code=1,
                )
        del self.objects[kind][found_id]
        return reply(words, rest[0] + "\n")

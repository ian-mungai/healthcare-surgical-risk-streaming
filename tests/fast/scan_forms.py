"""The forms that the deploy's file scans read, and the refusal of every other form.

The name scan (``tests/fast/test_vm_deploy_names.py``) and the task count (``tests/fast/test_vm_target_switches.py``) read the text that they compare,
and the deploy's tests read the root Compose file's include list and the limits file, as UTF-8 text and YAML through ``yaml_documents``. Compose, Ansible
and Python answer every other check (``tests/fast/tool_answers.py``, ``tests/fast/ansible_load.py``, ``tests/fast/import_probe.py``); when one of them
refuses a file without naming its line, this reader names it. The reader is the safe loader of PyYAML, whose mappings must name each key once after
the loader decodes it (``true`` and ``yes`` are one key), the merge key ``<<`` too. Anything else stops the read with a ``ScanRefusal`` that names the
path and, where there is one, the line: never the text of the file or the loader's own message, which can hold a value that must not reach a log.
"""

from __future__ import annotations

from typing import Any, cast

import yaml

from tests.fast.git_fixture import ScanRefusal

# The errors that loading untrusted YAML can raise: the parser's own, and those of a tag whose text does not construct (int(), float(), a date, base64).
LOAD_ERRORS = (yaml.YAMLError, ValueError, TypeError, ArithmeticError, LookupError, AttributeError, RecursionError)


def text_of(path: str, data: bytes) -> str:
    """``data`` as UTF-8 text, refused when it is not UTF-8 or holds a NUL byte (as UTF-16 text does), where a word would fall apart unseen."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise ScanRefusal(f"{path}: not UTF-8 text, which the scan does not read") from None
    if "\0" in text:
        raise ScanRefusal(f"{path}: a NUL byte, which the scan does not read")
    return text


class StrictLoader(yaml.CSafeLoader):
    """The safe loader, which keeps the place of the node that it builds and refuses a mapping that names a key or the merge key twice."""

    path = ""
    place: yaml.Mark | None = None

    def construct_object(self, node: yaml.Node, deep: bool = False) -> Any:
        self.place = node.start_mark
        return super().construct_object(node, deep)

    def refuse_repeats(self, root: yaml.Node) -> None:
        """Refuse each mapping of the document ``root`` that names a key twice after the loader decodes it, or the merge key twice, by the line of the
        repeat. Each mapping's own keys are read as the text writes them, before any is built: building a mapping that merges another adds the merged
        keys to its node, and a key that overrides a merged key is no repeat."""
        mappings: list[list[tuple[yaml.Node, yaml.Node]]] = []
        pending, seen = [root], set()
        while pending:
            node = pending.pop()
            if id(node) in seen:
                continue
            seen.add(id(node))
            if isinstance(node, yaml.MappingNode):
                mappings.append(list(node.value))
                pending += [child for pair in node.value for child in pair]
            elif isinstance(node, yaml.SequenceNode):
                pending += node.value
        for pairs in mappings:
            keys: list[Any] = []
            merged = False
            for key_node, _ in pairs:
                if key_node.tag == "tag:yaml.org,2002:merge":
                    repeated, merged = merged, True
                else:
                    key = self.construct_object(key_node, deep=True)
                    repeated = key in keys
                    keys.append(key)
                if repeated:
                    raise ScanRefusal(f"{self.path}:{key_node.start_mark.line + 1}: a mapping that repeats a key")


def yaml_documents(path: str, data: bytes) -> list[object]:
    """Every document of the YAML file ``path`` that holds ``data``. Text that ``text_of`` refuses, that is not YAML, that uses a tag that safe loading does
    not know or whose text does not load, or whose mapping repeats a key after loading is refused with its path and line."""
    loader = StrictLoader(text_of(path, data))
    loader.path = path
    try:
        documents = []
        while loader.check_node():
            node = cast(yaml.Node, loader.get_node())
            loader.refuse_repeats(node)
            documents.append(loader.construct_document(node))
        return documents
    except yaml.MarkedYAMLError as error:
        mark = error.problem_mark or error.context_mark or loader.place
        raise ScanRefusal(f"{path}{f':{mark.line + 1}' if mark is not None else ''}: not YAML that the scan reads") from None
    except LOAD_ERRORS:
        mark = loader.place
        raise ScanRefusal(f"{path}{f':{mark.line + 1}' if mark is not None else ''}: not YAML that the scan reads") from None
    finally:
        loader.dispose()


def yaml_document(path: str, data: bytes) -> object:
    """The one document of the YAML file ``path``, or ``None`` for an empty file. A file of several documents is refused."""
    found = yaml_documents(path, data)
    if len(found) > 1:
        raise ScanRefusal(f"{path}: {len(found)} YAML documents where one is read")
    return found[0] if found else None

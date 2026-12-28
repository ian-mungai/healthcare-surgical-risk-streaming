"""One reader of the XML replies of AIStor's S3 and STS APIs for the modules of this role: a reply certifies something only when it is one whole document.

A reply parses to its end as one XML document with no document type and no entity declaration, or it is no reply at all. Each element keeps its local name
(the namespace that the server gives is dropped), its elements in order and its text. No part of a reply or of the parser's error is kept in an error, so a
caller's message holds only its own fixed text. It uses only the standard library and runs on the host's Python.
"""

from __future__ import annotations

from xml.parsers import expat


class Element:
    """One element of a parsed reply: its local name, its elements and its text."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.children: list[Element] = []
        self.text: list[str] = []

    def only(self, name: str) -> Element | None:
        """The one element of this name in this element, or None when there is none or more than one."""
        found = [child for child in self.children if child.name == name]
        return found[0] if len(found) == 1 else None

    def only_text(self, name: str) -> str | None:
        """The text of the one element of this name, when it holds text and no element, or None."""
        found = self.only(name)
        text = "".join(found.text) if found is not None and not found.children else ""
        return text or None


class Refused(Exception):
    """A document type or an entity declaration, which no reply of the server holds: it is refused before any entity is expanded."""


def parsed_reply(body: str) -> Element | None:
    """The root element of a reply that parses to its end as one XML document with no document type and no entity, or None."""
    parser = expat.ParserCreate(namespace_separator=" ")
    top = Element("")
    stack = [top]

    def start(name: str, _attributes: dict[str, str]) -> None:
        element = Element(name.rpartition(" ")[2])
        stack[-1].children.append(element)
        stack.append(element)

    def end(_name: str) -> None:
        stack.pop()

    def refuse(*_arguments: object) -> None:
        raise Refused

    parser.StartElementHandler = start
    parser.EndElementHandler = end
    parser.CharacterDataHandler = lambda data: stack[-1].text.append(data)
    parser.StartDoctypeDeclHandler = refuse
    parser.EntityDeclHandler = refuse
    try:
        parser.Parse(body, True)
    except (expat.ExpatError, Refused):
        return None
    return top.children[0] if len(top.children) == 1 else None

"""The one strict validator of the replies that a setup step reads (lead rule C11).

Each reply kind is declared once as data, in the ``REPLIES`` table of the module that reads it, and a reply is taken only when ``accepted``,
``accepted_json`` or ``accepted_xml`` accepts the whole of it by that declaration. A declaration is the exact set of a reply's fields, each with one exact
type:

- ``Text``: a text, optionally not empty or the whole of one pattern;
- ``Integer``: a whole number (never true or false), optionally within a minimum and a maximum;
- ``Boolean``, and ``Nothing`` (JSON null);
- ``Choice``: one of fixed texts;
- ``ListOf(row, empty)``: a list whose rows are each the declared row, with no row only where ``empty`` says that the producer may give none;
- ``Record(required, optional)``: an object with every required field, an optional one only where its producer leaves it out, and no other;
- ``Table(value, required)``: an object whose keys the producer chooses (labels, the data of a secret), each value of one type;
- ``Either(forms)``: one of the declared forms;
- ``Foreign``: an object that another party's schema shapes (a connector's configuration): any JSON object;
- ``Element(text, required, optional)``: an XML element with its text, or with exactly its child elements, each at most once, and no attribute.

A field is optional only where its producer's own declaration leaves it out (an ``omitempty`` or not required field of the source that the declaration
cites). A key ``error`` or ``errors`` refuses wherever the declaration does not name it, at any depth, so only a declared error reply holds one. A
``ReplyError`` names a field by the declaration's own names and holds no key and no value of the reply.

It uses only the standard library and runs on the host's Python.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any
from xml.parsers import expat

ERROR_KEYS = frozenset({"error", "errors"})


class ReplyError(ValueError):
    """A reply that its declaration does not accept."""


@dataclass(frozen=True)
class Text:
    nonempty: bool = False
    pattern: str | None = None


@dataclass(frozen=True)
class Integer:
    minimum: int | None = None
    maximum: int | None = None


@dataclass(frozen=True)
class Boolean:
    pass


@dataclass(frozen=True)
class Nothing:
    pass


@dataclass(frozen=True)
class Choice:
    values: tuple[str, ...]


@dataclass(frozen=True)
class ListOf:
    row: Any
    empty: bool = True


@dataclass(frozen=True)
class Record:
    required: Mapping[str, Any] = field(default_factory=dict)
    optional: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Table:
    value: Any
    required: tuple[str, ...] = ()


@dataclass(frozen=True)
class Either:
    forms: tuple[Any, ...]


@dataclass(frozen=True)
class Foreign:
    pass


@dataclass(frozen=True)
class Element:
    text: Any = None
    required: Mapping[str, Element] = field(default_factory=dict)
    optional: Mapping[str, Element] = field(default_factory=dict)
    namespace: str | None = None


def refuse(where: str, reason: str) -> ReplyError:
    return ReplyError(f"{where or 'the reply'} {reason}")


def unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    if len({key for key, _ in pairs}) != len(pairs):
        raise ReplyError("the reply names a key twice")
    return dict(pairs)


def no_constant(name: str) -> Any:
    raise ReplyError("the reply holds a number that standard JSON does not have")


def load_json(text: str) -> Any:
    """The JSON of a text with one meaning: no key twice and no ``NaN`` or ``Infinity``."""
    try:
        return json.loads(text, object_pairs_hook=unique_keys, parse_constant=no_constant)
    except ReplyError:
        raise
    except (ValueError, RecursionError):
        raise ReplyError("the reply is not JSON") from None


def check_open(value: Any, where: str) -> None:
    """An object or list whose fields another party chooses: no error key at any depth and no number that is not finite."""
    if isinstance(value, dict):
        if set(value) & ERROR_KEYS:
            raise refuse(where, "holds an error")
        for item in value.values():
            check_open(item, where)
    elif isinstance(value, list):
        for item in value:
            check_open(item, where)
    elif isinstance(value, float) and not math.isfinite(value):
        raise refuse(where, "holds a number that is not finite")


def check(spec: Any, value: Any, where: str) -> None:
    if isinstance(spec, Text):
        if type(value) is not str:
            raise refuse(where, "is not text")
        if spec.nonempty and not value:
            raise refuse(where, "is empty")
        if spec.pattern is not None and re.fullmatch(spec.pattern, value) is None:
            raise refuse(where, "does not have its form")
    elif isinstance(spec, Integer):
        if type(value) is not int or (spec.minimum is not None and value < spec.minimum) or (spec.maximum is not None and value > spec.maximum):
            raise refuse(where, "is not a whole number of its range")
    elif isinstance(spec, Boolean):
        if type(value) is not bool:
            raise refuse(where, "is not true or false")
    elif isinstance(spec, Nothing):
        if value is not None:
            raise refuse(where, "is not null")
    elif isinstance(spec, Choice):
        if type(value) is not str or value not in spec.values:
            raise refuse(where, "is not one of its values")
    elif isinstance(spec, ListOf):
        if type(value) is not list:
            raise refuse(where, "is not a list")
        if not spec.empty and not value:
            raise refuse(where, "is an empty list")
        for item in value:
            check(spec.row, item, f"a row of {where or 'the reply'}")
    elif isinstance(spec, Record):
        check_record(spec, value, where)
    elif isinstance(spec, Table):
        if type(value) is not dict or set(value) & ERROR_KEYS:
            raise refuse(where, "is not an object of its values")
        if not set(spec.required) <= set(value):
            raise refuse(where, "lacks a key that it needs")
        for item in value.values():
            check(spec.value, item, f"a value of {where or 'the reply'}")
    elif isinstance(spec, Either):
        for form in spec.forms:
            try:
                check(form, value, where)
                return
            except ReplyError:
                continue
        raise refuse(where, "has none of its forms")
    elif isinstance(spec, Foreign):
        if type(value) is not dict:
            raise refuse(where, "is not an object")
        check_open(value, where)
    else:
        raise TypeError("not a declaration")


def check_record(spec: Record, value: Any, where: str) -> None:
    if type(value) is not dict:
        raise refuse(where, "is not an object")
    declared = {**spec.required, **spec.optional}
    if not set(value) <= set(declared):
        raise refuse(where, "holds a field that it does not have")
    if not set(spec.required) <= set(value):
        raise refuse(where, f"lacks {', '.join(sorted(set(spec.required) - set(value)))}")
    for name, item in value.items():
        check(declared[name], item, f"{where}.{name}" if where else name)


def accepted(spec: Any, value: Any) -> Any:
    """The parsed reply, once the whole of it fits its declaration."""
    try:
        check(spec, value, "")
    except RecursionError:
        raise ReplyError("the reply is too deep") from None
    return value


def accepted_json(spec: Any, text: str) -> Any:
    return accepted(spec, load_json(text))


def accepted_xml(name: str, spec: Element, body: str) -> Any:
    """The XML document ``body`` as its root element's text, or its children by name, once the whole of it fits the declaration of the element ``name``.

    The document holds no document type, comment, processing instruction, CDATA section or attribute, no element that its parent does not declare, no
    element twice and no text beside child elements. A namespace is only the root's declared one, which the document may leave out."""
    # An element of each open level: its declaration, the children that came so far and the text.
    open_elements: list[tuple[Element, dict[str, Any], list[str]]] = []
    result: list[Any] = []

    def stop(*_: object) -> None:
        raise ReplyError("the XML reply holds a part that it does not have")

    def namespace(prefix: str | None, uri: str | None) -> None:
        if prefix is not None or spec.namespace is None or uri != spec.namespace or open_elements:
            stop()

    def start(tag: str, attributes: dict[str, str]) -> None:
        if attributes:
            stop()
        uri, _, local = tag.rpartition(" ")
        if uri and uri != spec.namespace:
            stop()
        if not open_elements:
            if local != name:
                raise ReplyError("the XML reply is not the declared document")
            open_elements.append((spec, {}, []))
            return
        parent, children, _ = open_elements[-1]
        declared = {**parent.required, **parent.optional}
        if local not in declared or local in children:
            stop()
        children[local] = None
        open_elements.append((declared[local], {}, []))

    def end(tag: str) -> None:
        element, children, text = open_elements.pop()
        local = tag.rpartition(" ")[2]
        joined = "".join(text)
        value: Any
        if element.required or element.optional:
            if joined.strip():
                stop()
            if not set(element.required) <= set(children):
                raise ReplyError("the XML reply lacks an element that it has")
            value = children
        else:
            check(element.text if element.text is not None else Text(), joined, local)
            value = joined
        if open_elements:
            open_elements[-1][1][local] = value
        else:
            result.append(value)

    def characters(data: str) -> None:
        open_elements[-1][2].append(data)

    reader = expat.ParserCreate(namespace_separator=" ")
    reader.StartNamespaceDeclHandler = namespace
    reader.StartElementHandler = start
    reader.EndElementHandler = end
    reader.CharacterDataHandler = characters
    reader.StartDoctypeDeclHandler = stop
    reader.CommentHandler = stop
    reader.ProcessingInstructionHandler = stop
    reader.StartCdataSectionHandler = stop
    try:
        reader.Parse(body, True)
    except expat.ExpatError:
        raise ReplyError("the reply is not one well-formed XML document") from None
    return result[0]

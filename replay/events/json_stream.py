"""Write and read one JSON object piece by piece, so that a file that grows with the number of messages never waits whole in memory.

``object_pieces`` writes what one ``json.dumps`` of the whole object writes with the keys in name order and no spaces, plus a final newline. ``JsonStream``
reads any JSON text of one object, in any spacing and key order. Its caller walks the objects and arrays that grow (``members`` and ``elements``) and takes
each small value whole (``value``). A text that is not JSON is a ``json.JSONDecodeError`` with fixed text, and so is one value whose text is longer than
``VALUE_CHARACTERS`` characters, which no file of the replay holds: the reader then stops before it holds the rest of the file.

**One policy for what is refused.** ``NaN``, ``Infinity``, ``-Infinity``, a number too large to be finite, and an object that names one member twice, at any
depth and also when both values agree, are refused as text that is not JSON, as soon as the reader reaches them: it reads on only while the end of the text
that it holds can still become a number that is accepted. ``value`` refuses them inside the value that it takes (``scripts.ingestion.closed``). ``members``
walks an object whose names may not fit in memory, so its caller gives ``claim``, which keeps the names, on disk where they grow, and returns False for a
name that it has seen.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import Any, TextIO

from scripts.ingestion.closed import STRICT_DECODER

READ_CHARACTERS = 64 * 1024
VALUE_CHARACTERS = 16 * 1024 * 1024
SPACES = " \t\n\r"
AFTER_A_VALUE = SPACES + ",:]}"
NUMBER_CHARACTERS = "0123456789+-.eE"
# A JSON number as far as the end of a read can have cut it.
CUT_NUMBER = re.compile(r"-?(?:(?:0|[1-9][0-9]*)(?:\.[0-9]*)?(?:(?<=[0-9])[eE](?P<sign>[+-]?)(?P<digits>[0-9]*))?)?")


def json_text(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def array_pieces(items: Iterable[str]) -> Iterator[str]:
    """The array of ``items``, each already JSON text."""
    yield "["
    for index, item in enumerate(items):
        yield "," + item if index else item
    yield "]"


def member_pieces(members: Iterable[tuple[str, str]]) -> Iterator[str]:
    """The object of ``members``, each a name with its value's JSON text, in the order of the names."""
    yield "{"
    for index, (name, value) in enumerate(members):
        yield ("," if index else "") + json_text(name) + ":" + value
    yield "}"


def object_pieces(fields: Mapping[str, Any], streamed: Mapping[str, Iterable[str]]) -> Iterator[str]:
    """The object of ``fields`` and of the keys of ``streamed``, whose value is the JSON text that its pieces give."""
    for index, key in enumerate(sorted((*fields, *streamed))):
        yield ("," if index else "{") + json_text(key) + ":"
        if key in streamed:
            yield from streamed[key]
        else:
            yield json_text(fields[key])
    yield "}\n"


def not_json() -> json.JSONDecodeError:
    return json.JSONDecodeError("the file is not JSON that can be read", "", 0)


def can_still_be_a_number(start: str) -> bool:
    """Whether more characters can still make ``start`` a number that is accepted. After an exponent that is not negative, more digits cannot make a number
    smaller, so the value as it stands, with a zero for a first digit that is not there yet, decides. Any other start of a number can still be made small by a
    negative exponent."""
    number = CUT_NUMBER.fullmatch(start)
    if number is None:
        return False
    sign, digits = number["sign"], number["digits"]
    if sign is None or sign == "-" or not (sign or digits):
        return True
    return math.isfinite(float(start if digits else start + "0"))


class JsonStream:
    """A reader of one JSON text from a text file, which holds the part that it has not used yet."""

    def __init__(self, source: TextIO) -> None:
        self.source = source
        self.text = ""
        self.at = 0

    def fill(self) -> bool:
        """Read more, at least as much as is held, so that a value that is read again after each fill costs no more than twice its size. False at the end."""
        held = len(self.text) - self.at
        more = self.source.read(max(READ_CHARACTERS, held))
        if not more:
            return False
        self.text = self.text[self.at :] + more
        self.at = 0
        return True

    def peek(self) -> str:
        """The next character that is not a space, which is not used yet, or ``""`` at the end."""
        while True:
            while self.at < len(self.text) and self.text[self.at] in SPACES:
                self.at += 1
            if self.at < len(self.text):
                return self.text[self.at]
            if not self.fill():
                return ""

    def take(self, character: str) -> bool:
        if self.peek() != character:
            return False
        self.at += 1
        return True

    def expect(self, character: str) -> None:
        if not self.take(character):
            raise not_json()

    def value(self) -> Any:
        """The next value, whole. A value is complete when a character that can follow one comes after it, or at the end. A number that a read cut in two can
        decode as a shorter number, or be refused although the whole number is accepted, so the reader reads on only while the end of what it holds can still
        become an accepted number."""
        self.peek()
        while True:
            try:
                found, end = STRICT_DECODER.raw_decode(self.text, self.at)
            except json.JSONDecodeError:
                found, end = None, -1
            except ValueError:
                found, end = None, -1
                # The decoder converts a number before it reads what follows, so a refusal can pass only if the held text's last number alone causes it.
                before = self.text.rstrip(NUMBER_CHARACTERS)
                try:
                    STRICT_DECODER.raw_decode(before, self.at)
                except json.JSONDecodeError:
                    if not can_still_be_a_number(self.text[len(before) :]):
                        raise not_json() from None
                except ValueError:
                    raise not_json() from None
            if end - self.at > VALUE_CHARACTERS:
                raise not_json()
            if 0 <= end < len(self.text):
                if self.text[end] in AFTER_A_VALUE:
                    break
                # What was decoded can be the first part of a longer number. Anything else with such a character after it is not JSON.
                if not can_still_be_a_number(self.text[self.at :]):
                    raise not_json()
            if len(self.text) - self.at > VALUE_CHARACTERS:
                raise not_json()
            if not self.fill():
                if end < 0:
                    raise not_json()
                break
        self.at = end
        return found

    def members(self, claim: Callable[[str], bool]) -> Iterator[str]:
        """The keys of the object that comes next, each claimed as it is read. The caller reads the value of each key, and keeps what its claim looks in,
        before it asks for the next one."""
        self.expect("{")
        if self.take("}"):
            return
        while True:
            if self.peek() != '"':
                raise not_json()
            key = self.value()
            if not claim(key):
                raise not_json()
            self.expect(":")
            yield key
            if self.take("}"):
                return
            self.expect(",")

    def elements(self) -> Iterator[None]:
        """One step before each element of the array that comes next. The caller reads the element before it asks for the next one."""
        self.expect("[")
        if self.take("]"):
            return
        while True:
            yield None
            if self.take("]"):
                return
            self.expect(",")

    def end(self) -> None:
        """Refuse anything but spaces after the object."""
        if self.peek() != "":
            raise not_json()

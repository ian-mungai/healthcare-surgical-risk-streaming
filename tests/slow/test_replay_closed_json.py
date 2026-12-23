"""The replay reads only JSON that it can hold to account, and it checks each field that a report or a command prints.

Every value here is synthetic. ``PRIVATE`` stands for a value that must reach no report and no error text.

Failure modes covered here:

- A reader accepts ``NaN``, ``Infinity``, ``-Infinity`` or a number too large to be finite, which are not JSON values.
- A reader accepts one member name twice in one object, at any depth, so the second value silently replaces the first one.
- A refusal of such a text waits until the reader has held the rest of a long file.
- A text that is not a digest, or a first due instant that is not a whole number, reaches the report of a comparison, whole or as its first characters.
- A first send that is not a text, or a schedule's first due instant that is not a whole number, is printed.
- A first send, a room's saved position or an occurrence that is not an array of exactly its types is unpacked, so that an object's member names or a
  text's characters take the places of the values and a state that was never saved passes.
- A finite number that a read cuts is refused, because the part read first is not finite or has too many digits for a whole number.
- Waiting for the rest of a cut number makes a refusal of a whole number wait until the reader holds the rest of a long file.
- A value longer than the limit is accepted when its end is already held.
- A number that no further character can make finite, such as ``1e999`` with more digits, makes the reader hold the rest of a long file before it refuses.
- A reader translates line ends, so a value of more source characters than the limit is accepted.
- A saved admission time, the finished flag, the anchor time or a room's name is converted, so that a text or a fraction stands for a value that was never
  saved.
- The registry client reports a rule change or a deletion as done when the answer's body is one that it refuses to read.
- A refusal repeats a value of the file.
"""

from __future__ import annotations

import contextlib
import importlib
import io
import json
import sys
import tempfile
import tracemalloc
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from replay.events.manifest import NOT_A_MANIFEST, Manifest, ManifestError
from replay.events.run import NOT_A_STATE, ReplayError, RunState
from replay.events.schedule import FrozenSchedule, ScheduleError
from replay.events.wire import frame
from replay.service.check import NOT_OBSERVED, observed_from
from replay.service.registry import RegistryClient, RegistryError
from replay.service.run_record import RunRecordError, parse_run_record
from replay.service.serve import healthy, read_result
from tests.fast.replay_support import boundary_schedule
from tests.fast.test_replay_input_topic import record_text
from tests.slow.test_replay_bounded_memory import MEBIBYTE, Command, compact, observed_text, run_compare, scenario
from tests.slow.test_replay_observe_command import stand_ins

PRIVATE = "private-value-9137"
NOT_FINITE = ("NaN", "Infinity", "-Infinity", "1e999", "-1e999")
STATE_NAME = "state/state.json"


def member(text: str, name: str, value: str) -> str:
    """``text``, an object, with one more member in front of its first one. ``value`` is JSON text."""
    return "{" + json.dumps(name) + ":" + value + "," + text.lstrip()[1:]


def replaced(text: str, old: str, new: str) -> str:
    if old not in text:
        raise AssertionError(f"the planted text has no {old!r}")
    return text.replace(old, new, 1)


class Files(Command):
    """The three files of a faultless comparison, each ready to be changed."""

    def setUp(self) -> None:
        super().setUp()
        pair = scenario("faultless")
        pair.write(self.root)
        self.texts = {name: (self.root / name).read_text() for name in ("manifest.json", "observed.json", STATE_NAME)}

    def compare(self, name: str, text: str) -> tuple[BaseException | None, str]:
        """Compare with one file changed. Return what the command raised, if anything, and what it printed."""
        for other, kept in self.texts.items():
            (self.root / other).write_text(kept)
        (self.root / name).write_text(text)
        printed = io.StringIO()
        try:
            with contextlib.redirect_stdout(printed):
                run_compare(self.service, self.root)
        except (ValueError, RuntimeError) as error:
            return error, printed.getvalue()
        return None, printed.getvalue()

    def refused(self, name: str, text: str, kind: type[BaseException]) -> BaseException:
        error, printed = self.compare(name, text)
        if error is None:
            self.fail("the file was accepted")
        self.assertIsInstance(error, kind)
        self.assertEqual("", printed)
        self.assertNotIn(PRIVATE, str(error))
        return error


KINDS: dict[str, type[BaseException]] = {"manifest.json": ManifestError, "observed.json": ValueError, STATE_NAME: ReplayError}


class CompareClosure(Files):
    def test_control_the_unchanged_files_pass(self) -> None:
        self.assertIsNone(self.compare("manifest.json", self.texts["manifest.json"])[0])

    def test_control_an_unknown_member_that_comes_once_is_still_accepted(self) -> None:
        for name, text in self.texts.items():
            with self.subTest(file=name):
                self.assertIsNone(self.compare(name, member(text, "extra", '{"a":[1,2.5,{"b":null}],"c":"NaN Infinity"}'))[0])

    def test_a_number_that_is_not_finite_is_refused_wherever_it_stands(self) -> None:
        manifest, observed, state = (self.texts[name] for name in ("manifest.json", "observed.json", STATE_NAME))
        for constant in NOT_FINITE:
            places = {
                "an unknown member of the manifest": ("manifest.json", member(manifest, "extra", constant)),
                "deep in an unknown member of the manifest": ("manifest.json", member(manifest, "extra", '[{"a":[' + constant + "]}]")),
                "a window bound of the manifest": ("manifest.json", replaced(manifest, '"window_end_us":', f'"window_end_us":{constant},"was":')),
                "a member of an occurrence": ("manifest.json", replaced(manifest, '"occurrences":{"9001.0":[0,', f'"occurrences":{{"9001.0":[{constant},')),
                "a kept payload of a row": ("manifest.json", replaced(manifest, '"case_time_us":', f'"extra":{constant},"case_time_us":')),
                "an unknown member of the observed file": ("observed.json", member(observed, "extra", constant)),
                "a count of the observed file": ("observed.json", replaced(observed, '"messages":0', f'"messages":{constant}')),
                "an unknown member of the saved state": (STATE_NAME, member(state, "extra", constant)),
                "an admission of the saved state": (STATE_NAME, replaced(state, '"9001.0": 1', f'"9001.0": {constant}')),
            }
            for place, (name, text) in places.items():
                with self.subTest(constant=constant, place=place):
                    self.refused(name, text, KINDS[name])

    def test_a_member_name_that_comes_twice_is_refused_at_every_depth(self) -> None:
        manifest, observed, state = (self.texts[name] for name in ("manifest.json", "observed.json", STATE_NAME))
        rows = compact(json.loads(manifest)["events"])
        events = compact(json.loads(observed)["events"])
        key = next(iter(json.loads(observed)["events"]))
        places = {
            "two lists of events in the manifest": ("manifest.json", member(manifest, "events", rows)),
            "events that are nothing before the manifest's list": ("manifest.json", member(manifest, "events", "null")),
            "two formats in the manifest": ("manifest.json", member(manifest, "format", '"replay_manifest_2"')),
            "two first due instants": ("manifest.json", member(manifest, "first_due_us", "0")),
            "two run IDs": ("manifest.json", member(manifest, "run_id", '"x"')),
            "an unknown member twice in the manifest": ("manifest.json", member(member(manifest, "extra", "1"), "extra", "1")),
            "an occurrence twice": ("manifest.json", replaced(manifest, '"occurrences":{', '"occurrences":{"9001.0":[0,0,0],')),
            "a name twice in a kept payload of a row": ("manifest.json", replaced(manifest, '"case_time_us":', '"case_time_us":0,"case_time_us":')),
            "a name twice deep in an unknown member": ("manifest.json", member(manifest, "extra", '[{"a":{"b":1,"b":1}}]')),
            "two sets of events in the observed file": ("observed.json", member(observed, "events", events)),
            "events that are nothing before the observed ones": ("observed.json", member(observed, "events", "null")),
            "two formats in the observed file": ("observed.json", member(observed, "format", '"replay_observed_1"')),
            "an event ID twice": ("observed.json", replaced(observed, '"events":{', f'"events":{{{compact(key)}:[],')),
            "an unknown member twice in the observed file": ("observed.json", member(member(observed, "extra", "1"), "extra", "1")),
            "a name twice in the observed counts": ("observed.json", replaced(observed, '"topics":{}', '"topics":{"a":1,"a":1}')),
            "two sets of admissions": (STATE_NAME, member(state, "admissions", "{}")),
            "admissions that are nothing before the real ones": (STATE_NAME, member(state, "admissions", "null")),
            "an admission twice": (STATE_NAME, replaced(state, '"admissions": {', '"admissions": {"9001.0": 1,')),
            "an unknown member twice in the saved state": (STATE_NAME, member(member(state, "extra", "1"), "extra", "1")),
            "a room twice in the saved positions": (STATE_NAME, replaced(state, '"positions": {', '"positions": {"0": [1, 0],')),
        }
        for place, (name, text) in places.items():
            with self.subTest(place=place):
                self.refused(name, text, KINDS[name])

    def test_a_refused_number_or_name_stops_the_read_before_the_rest_of_the_file_is_held(self) -> None:
        from replay.events import json_stream

        long_tail = ',"tail":"' + "x" * (8 * MEBIBYTE) + '"}'
        for name, head in (
            ("manifest.json", '{"extra":NaN'),
            ("manifest.json", '{"extra":{"a":1,"a":1}'),
            ("observed.json", '{"extra":Infinity'),
            (STATE_NAME, '{"extra":-Infinity'),
        ):
            with self.subTest(file=name, head=head):
                for other, kept in self.texts.items():
                    (self.root / other).write_text(kept)
                (self.root / name).write_text(head + long_tail)
                with mock.patch.object(json_stream, "VALUE_CHARACTERS", 16 * MEBIBYTE):
                    tracemalloc.start()
                    try:
                        with self.assertRaises(KINDS[name]):
                            run_compare(self.service, self.root)
                        peak = tracemalloc.get_traced_memory()[1]
                    finally:
                        tracemalloc.stop()
                self.assertLess(peak, 3 * MEBIBYTE)


BAD_DIGESTS: dict[str, Any] = {
    "a text that is not a digest": PRIVATE,
    "a short text of hex digits": "a" * 63,
    "a long text of hex digits": "a" * 65,
    "upper-case hex digits": "A" * 64,
    "a digest with a final newline": "a" * 64 + "\n",
    "a digest with a letter that is not a hex digit": "a" * 63 + "g",
    "an empty text": "",
    "a number": 7,
    "nothing": None,
}
BAD_INSTANTS: dict[str, Any] = {"a text": PRIVATE, "a fraction": 0.0, "a Boolean": False, "nothing": None, "a list": [0], "an object": {}}


class CompareFields(Files):
    def test_a_digest_of_the_manifest_that_is_not_one_is_refused_before_the_report(self) -> None:
        for name, value in BAD_DIGESTS.items():
            with self.subTest(digest=name):
                document = json.loads(self.texts["manifest.json"])
                document["events"][0][6] = value
                error = self.refused("manifest.json", compact(document), ManifestError)
                self.assertEqual(NOT_A_MANIFEST, str(error))
                with self.assertRaisesRegex(ManifestError, f"^{NOT_A_MANIFEST}$"):
                    Manifest.from_json(compact(document))

    def test_an_observed_digest_that_is_not_one_is_refused_before_the_report(self) -> None:
        events = json.loads(self.texts["observed.json"])["events"]
        key = sorted(events)[0]
        for name, value in BAD_DIGESTS.items():
            for place, changed in (
                ("in place of the digest", {**events, key: [value]}),
                ("after the digest", {**events, key: [*events[key], value]}),
                ("under an ID that is not expected", {**events, "unknown": [value]}),
            ):
                with self.subTest(digest=name, place=place):
                    text = observed_text(changed)
                    self.assertEqual(NOT_OBSERVED, str(self.refused("observed.json", text, ValueError)))
                    with self.assertRaisesRegex(ValueError, f"^{NOT_OBSERVED}$"):
                        observed_from(text, None)

    def test_observed_events_that_are_not_lists_are_refused_by_the_reader_of_the_whole_file_too(self) -> None:
        cases: tuple[tuple[str, Any], ...] = (
            ("events that are a list", []),
            ("digests that are a text", {"a": "a" * 64}),
            ("digests that are an object", {"a": {}}),
        )
        for name, value in cases:
            with self.subTest(name), self.assertRaisesRegex(ValueError, f"^{NOT_OBSERVED}$"):
                observed_from(observed_text(value), None)

    def test_a_first_due_instant_that_is_not_a_whole_number_is_refused_before_the_report(self) -> None:
        for name, value in BAD_INSTANTS.items():
            with self.subTest(instant=name):
                document = json.loads(self.texts["manifest.json"])
                document["first_due_us"] = value
                # The first send is late, so the report would name the first due instant.
                state = json.loads(self.texts[STATE_NAME])
                state["first_send"][0] = sorted(document["events"], key=lambda row: row[4])[-1][0]
                (self.root / STATE_NAME).write_text(json.dumps(state))
                self.texts[STATE_NAME] = json.dumps(state)
                error = self.refused("manifest.json", compact(document), ManifestError)
                self.assertEqual(NOT_A_MANIFEST, str(error))
                with self.assertRaisesRegex(ManifestError, f"^{NOT_A_MANIFEST}$"):
                    Manifest.from_json(compact(document))

    def test_a_first_send_that_is_not_a_text_is_refused_before_the_report(self) -> None:
        for name, value in (("a number", 9137), ("a Boolean", True), ("a fraction", 0.5), ("nothing", None), ("a list", [PRIVATE]), ("an object", {})):
            with self.subTest(first_send=name):
                state = json.loads(self.texts[STATE_NAME])
                state["first_send"] = [value, 1]
                self.refused(STATE_NAME, json.dumps(state), ReplayError)
                with self.assertRaises(ReplayError):
                    RunState.from_json(json.dumps(state))

    def test_control_an_admission_whose_time_is_not_a_number_is_refused(self) -> None:
        for name, value in (("a text", PRIVATE), ("a list", [1]), ("nothing", None)):
            with self.subTest(time=name):
                state = {**json.loads(self.texts[STATE_NAME]), "admissions": {"9001.0": value}}
                self.refused(STATE_NAME, json.dumps(state), ReplayError)
                with self.assertRaises(ReplayError):
                    RunState.from_json(json.dumps(state))

    def test_control_occurrences_that_are_not_an_object_are_refused(self) -> None:
        for name, value in (("a list", []), ("a text", PRIVATE), ("a number", 1), ("nothing", None)):
            with self.subTest(occurrences=name):
                document = {**json.loads(self.texts["manifest.json"]), "occurrences": value}
                self.assertEqual(NOT_A_MANIFEST, str(self.refused("manifest.json", compact(document), ManifestError)))

    def test_a_saved_state_whose_admissions_are_not_an_object_is_refused(self) -> None:
        for name, value in (("a list", []), ("a text", PRIVATE), ("a number", 1), ("nothing", None)):
            with self.subTest(admissions=name):
                state = {**json.loads(self.texts[STATE_NAME]), "admissions": value}
                self.refused(STATE_NAME, json.dumps(state), ReplayError)
                with self.assertRaises(ReplayError):
                    RunState.from_json(json.dumps(state))


LARGE_MANTISSA = "-1" + "0" * 400 + ".5"
MANY_DIGITS = "1" + "0" * 4400
# Each is finite as a whole, and the part before its exponent is refused on its own: too large to be finite, or a whole number of too many digits.
CUT_NUMBERS = {
    "a fraction and a small e": LARGE_MANTISSA + "e-300",
    "a fraction and a capital E": LARGE_MANTISSA + "E-0300",
    "a whole mantissa": MANY_DIGITS + "e-4400",
    "a fraction after too many digits": MANY_DIGITS + ".5e-4400",
}
SHORT_NUMBERS = {"a plus sign": "-12.5e+12", "no exponent sign": "-12.5e12", "a minus sign": "120.25E-12", "a whole number": "-1234567"}


def cuts(number: str) -> list[int]:
    """The places inside ``number`` to cut it: after the sign, in the mantissa, before and after ``e``, after the exponent's sign and in its digits."""
    mark = max(number.find("e"), number.find("E"))
    near = {1, 2, 3, len(number) // 2, *range(1, len(number), 97)}
    if mark >= 0:
        near.update(range(mark - 2, len(number)))
    if "." in number:
        near.update(range(number.index(".") - 1, number.index(".") + 3))
    return sorted(place for place in near if 0 < place < len(number))


def padded(head: str, number: str, cut: int, tail: str) -> str:
    """``head``, spaces and ``number``, with the end of the first read after the first ``cut`` characters of the number."""
    from replay.events import json_stream

    return head + " " * (json_stream.READ_CHARACTERS - len(head) - cut) + number + tail


def read_member(text: str) -> Any:
    """The value of the member ``n`` of ``text``, read as the replay reads a file."""
    from replay.events.json_stream import JsonStream

    stream = JsonStream(io.StringIO(text))
    found = {name: stream.value() for name in stream.members(lambda name: True)}
    stream.end()
    return found["n"]


class ReadBoundaries(Files):
    def test_a_finite_number_is_read_wherever_the_end_of_a_read_cuts_it(self) -> None:
        for name, number in {**CUT_NUMBERS, **SHORT_NUMBERS}.items():
            for cut in cuts(number):
                with self.subTest(number=name, cut=cut, before=number[max(cut - 3, 0) : cut], after=number[cut : cut + 3]):
                    self.assertEqual(json.loads(number), read_member(padded('{"n":', number, cut, ',"m":1}')))

    def test_a_finite_number_inside_a_value_is_read_wherever_the_end_of_a_read_cuts_it(self) -> None:
        for name, number in CUT_NUMBERS.items():
            for cut in cuts(number):
                for kind, open_, close in (("a row", '["a",1,', ",true]"), ("an object", '{"a":[', "]}")):
                    with self.subTest(number=name, cut=cut, inside=kind):
                        head = '{"n":'
                        text = padded(head + open_, number, cut, close + "}")
                        self.assertEqual(json.loads(open_ + number + close), read_member(text))

    def test_compare_passes_a_manifest_whose_finite_number_is_cut_by_a_read(self) -> None:
        text = self.texts["manifest.json"].lstrip()
        for name, number in CUT_NUMBERS.items():
            for cut in (1, number.find(".") + 1 if "." in number else 4000, number.lower().index("e"), len(number) - 1):
                with self.subTest(number=name, cut=cut):
                    changed = padded('{"extra":', number, cut, "," + text[1:])
                    self.assertIsNone(self.compare("manifest.json", changed)[0])

    def test_a_number_that_is_not_finite_as_a_whole_is_refused_wherever_it_is_cut(self) -> None:
        for name, number in (
            ("a large exponent", "-1.5e999"),
            ("a large mantissa", LARGE_MANTISSA),
            ("a large mantissa and a small exponent", LARGE_MANTISSA + "e-30"),
            ("a whole number of too many digits", MANY_DIGITS),
            ("a constant", "-Infinity"),
        ):
            for cut in cuts(number):
                with self.subTest(number=name, cut=cut):
                    for tail in (',"m":1}', "}", ""):
                        with self.assertRaises(json.JSONDecodeError):
                            read_member(padded('{"n":', number, cut, tail))

    def test_a_refused_number_does_not_wait_when_the_held_text_ends_in_digits(self) -> None:
        """The tail is one long text of digits and of ``e``, so every read ends inside what looks like a number."""
        from replay.events import json_stream

        tail = ',"tail":"' + "1e" * (4 * MEBIBYTE) + '"}'
        for head in ('{"extra":1e999', '{"extra":' + LARGE_MANTISSA, '{"extra":[1e999,1]', '{"extra":{"a":1,"a":12}'):
            with self.subTest(head=head[:20] + head[-12:]):
                (self.root / "manifest.json").write_text(head + tail)
                with mock.patch.object(json_stream, "VALUE_CHARACTERS", 16 * MEBIBYTE):
                    tracemalloc.start()
                    try:
                        with self.assertRaises(ManifestError):
                            run_compare(self.service, self.root)
                        peak = tracemalloc.get_traced_memory()[1]
                    finally:
                        tracemalloc.stop()
                self.assertLess(peak, 3 * MEBIBYTE)


# Each is the start of a number that no further character can make accepted: digits after an exponent that is not negative only make it larger.
HOPELESS_NUMBERS = {
    "a large exponent": "1e999",
    "a large exponent with a plus sign": "-1E+999",
    "a large exponent of a zero fraction": "1.0e0000999",
    "a large mantissa before a plus sign": LARGE_MANTISSA + "e+",
    "a large mantissa before a digit of its exponent": LARGE_MANTISSA + "E0",
    "too many digits before a plus sign": MANY_DIGITS + "e+",
    "too many digits after an exponent that is not negative": MANY_DIGITS + "e0",
    "a refused number before a second point": "1e999.",
    "a refused number before a minus sign": "1e999-",
    "a refused number before a second exponent": "1e999e-",
    "a large mantissa before a second point": LARGE_MANTISSA + ".",
}
# Each is finite as a whole, although a start of it is refused or is read as another number, and the start alone is longer than several reads.
LONG_FINITE_NUMBERS = {
    "an exponent with many leading zeros": "1e" + "0" * 300_000 + "308",
    "an exponent with a plus sign and many leading zeros": "-25.5E+" + "0" * 300_000 + "2",
    "a large mantissa and a negative exponent with many leading zeros": LARGE_MANTISSA + "e-" + "0" * 300_000 + "300",
    "a large mantissa and a long negative exponent": "1" + "0" * 200_000 + ".5e-200000",
    "a zero with a long exponent": "0e" + "9" * 300_000,
    "a small number with a long negative exponent": "1e-" + "9" * 300_000,
    "a long whole mantissa and its negative exponent": "1" + "0" * 300_000 + "e-300000",
}


class Counted(io.StringIO):
    """A text file that counts the characters that were read from it."""

    taken = 0

    def read(self, size: int | None = -1) -> str:
        found = super().read(size)
        self.taken += len(found)
        return found


class RefusedNumbers(Files):
    def test_a_number_that_can_no_longer_be_finite_stops_the_read_at_once(self) -> None:
        from replay.events.json_stream import READ_CHARACTERS, JsonStream

        tail = "9" * (8 * MEBIBYTE)
        for name, number in HOPELESS_NUMBERS.items():
            for place, head in (("a member", '{"n":'), ("deep in a value", '{"n":[{"a":[1,')):
                for read in (None, 1, 2, 3, 4, 5):
                    # With no cut asked for, the number stands at the start of the first read. Otherwise the first read ends after ``read`` of its characters.
                    text = head + number + tail if read is None else padded(head, number, min(read, len(number) - 1), tail)
                    with self.subTest(number=name, place=place, cut=read):
                        source = Counted(text)
                        stream = JsonStream(source)
                        with self.assertRaises(json.JSONDecodeError):
                            for _ in stream.members(lambda name: True):
                                stream.value()
                        self.assertLessEqual(source.taken, 2 * READ_CHARACTERS)

    def test_a_value_with_a_character_that_cannot_follow_it_stops_the_read_at_once(self) -> None:
        from replay.events.json_stream import READ_CHARACTERS, JsonStream

        tail = "9" * (8 * MEBIBYTE)
        values = ("1.5.", "1.e-", "1e5.", "1e5e", "-0.5-", "10x", "01", '"text"x', '"text"1', "[1]x", "{}.", "true1", "null-")
        for value in values:
            for read in (None, 1, 2, 3):
                text = '{"n":' + value + tail if read is None else padded('{"n":', value, min(read, len(value) - 1), tail)
                with self.subTest(value=value, cut=read):
                    source = Counted(text)
                    stream = JsonStream(source)
                    with self.assertRaises(json.JSONDecodeError):
                        for _ in stream.members(lambda name: True):
                            stream.value()
                    self.assertLessEqual(source.taken, 2 * READ_CHARACTERS)

    def test_compare_refuses_a_hopeless_exponent_without_holding_the_rest_of_the_file(self) -> None:
        from replay.events import json_stream

        for name in ("manifest.json", "observed.json", STATE_NAME):
            with self.subTest(file=name):
                for other, kept in self.texts.items():
                    (self.root / other).write_text(kept)
                (self.root / name).write_text('{"extra":1e999' + "9" * (8 * MEBIBYTE) + "}")
                with mock.patch.object(json_stream, "VALUE_CHARACTERS", 16 * MEBIBYTE):
                    tracemalloc.start()
                    try:
                        with self.assertRaises(KINDS[name]):
                            run_compare(self.service, self.root)
                        peak = tracemalloc.get_traced_memory()[1]
                    finally:
                        tracemalloc.stop()
                self.assertLess(peak, 3 * MEBIBYTE)

    def test_control_a_long_number_that_can_still_become_finite_is_read_to_its_end(self) -> None:
        for name, number in LONG_FINITE_NUMBERS.items():
            for head, tail in (('{"n":', "}"), ('{"n":[1,', "]}")):
                with self.subTest(number=name, head=head):
                    expected = json.loads(head + number + tail)["n"]
                    self.assertEqual(expected, read_member(head + number + tail))

    def test_control_a_finite_number_is_read_when_the_first_reads_are_a_few_characters(self) -> None:
        from replay.events import json_stream

        numbers = ("-12.5e+12", "1E0000000000000000000000000308", "0e999999999999", "-0.0e+999", "1e-999999999999", LARGE_MANTISSA + "e-300")
        for number in numbers:
            for read in range(1, 12):
                with self.subTest(number=number[:40], characters=read), mock.patch.object(json_stream, "READ_CHARACTERS", read):
                    self.assertEqual(json.loads("[" + number + "]"), read_member('{"n":[' + number + "]}"))


def crlf_value(characters: int) -> str:
    """A value of ``characters`` source characters that holds three line ends of two characters each, so its text is three shorter with the line ends
    translated."""
    return '["' + "x" * (characters - 10) + '"' + "\r\n" * 3 + "]"


class LineEnds(Files):
    def test_a_value_of_more_source_characters_than_the_limit_is_refused_in_each_file(self) -> None:
        from replay.events.json_stream import VALUE_CHARACTERS

        value = crlf_value(VALUE_CHARACTERS + 3)
        self.assertEqual((16_777_219, 16_777_216), (len(value), len(value.replace("\r\n", "\n"))))
        for name, text in self.texts.items():
            with self.subTest(file=name):
                self.refused(name, member(text, "extra", value), KINDS[name])

    def test_control_a_value_of_exactly_the_limit_in_source_characters_passes_in_each_file(self) -> None:
        from replay.events.json_stream import VALUE_CHARACTERS

        value = crlf_value(VALUE_CHARACTERS)
        self.assertEqual(VALUE_CHARACTERS, len(value))
        for name, text in self.texts.items():
            with self.subTest(file=name):
                self.assertIsNone(self.compare(name, member(text, "extra", value))[0])

    def test_every_other_json_file_reader_of_the_replay_hands_on_the_files_own_line_ends(self) -> None:
        from replay.events import formats, run, schedule
        from replay.service import inputs, serve, state_file
        from scripts.ingestion.manifest import ManifestRef

        service = self.service
        path = self.root / "own_line_ends.json"
        own = '{"a":\r\n1,\r"b":2}\r\n'
        path.write_bytes(own.encode())
        record: Any = SimpleNamespace(manifest_reference=str(path))

        def parsed(owner: Any, name: str, read: Callable[[], object]) -> list[str]:
            """The texts that ``read`` hands to ``owner.name``, which then refuses, so nothing after the parser runs."""
            seen: list[str] = []

            def stop(text: str, *arguments: object) -> object:
                seen.append(text)
                raise LookupError

            with mock.patch.object(owner, name, stop), contextlib.suppress(LookupError):
                read()
            return seen

        first = next(iter(formats.FORMATS))
        (self.root / formats.FORMATS[first].schema_file).write_bytes(own.encode())
        with self.subTest("a schema file"), mock.patch.object(formats, "SCHEMA_FOLDER", self.root):
            self.assertEqual(own, formats.schema_text(first))
        with self.subTest("the run record of a command"):
            self.assertEqual(own, service.read_run_record(path))
        readers: dict[str, tuple[Any, str, Callable[[], object]]] = {
            "the health file": (serve, "strict_json", lambda: serve.healthy(path, 1.0, 1.0)),
            "a queued run record": (serve, "parse_run_record", lambda: serve.queued_record(path)),
            "the saved state": (run.RunState, "from_json", lambda: state_file.StateFile(self.folder_with(path, "state.json", own)).load()),
            "the frozen schedule": (schedule.FrozenSchedule, "from_json", lambda: state_file.ScheduleFile(path).load()),
            "the manifest reference": (ManifestRef, "from_json", lambda: inputs.verify_inputs(record)),
        }
        for name, (owner, parser, read) in readers.items():
            with self.subTest(name):
                self.assertEqual([own], parsed(owner, parser, read))

    def folder_with(self, source: Path, name: str, text: str) -> Path:
        folder = source.parent / "held"
        folder.mkdir(exist_ok=True)
        (folder / name).write_bytes(text.encode())
        return folder


class ValueLimit(unittest.TestCase):
    def test_a_value_is_accepted_at_the_limit_and_refused_one_character_past_it(self) -> None:
        from replay.events import json_stream

        limit = 1000
        kinds: dict[str, Callable[[int], str]] = {
            "a text": lambda size: '"' + "x" * (size - 2) + '"',
            "an array": lambda size: '["' + "x" * (size - 4) + '"]',
            "an object": lambda size: '{"a":"' + "x" * (size - 8) + '"}',
            "a number": lambda size: "1" * size,
        }
        for read in (1, 7, limit - 1, limit, limit + 1, 64 * 1024):
            for name, make in kinds.items():
                for tail in (",", "}", ""):
                    with self.subTest(characters=read, value=name, tail=tail), mock.patch.multiple(json_stream, READ_CHARACTERS=read, VALUE_CHARACTERS=limit):
                        at, past = make(limit), make(limit + 1)
                        self.assertEqual((limit, limit + 1), (len(at), len(past)))
                        self.assertEqual(json.loads(at), json_stream.JsonStream(io.StringIO("  " + at + tail)).value())
                        with self.assertRaises(json.JSONDecodeError):
                            json_stream.JsonStream(io.StringIO("  " + past + tail)).value()

    def test_the_replays_own_limit_holds_for_a_whole_text_of_any_length(self) -> None:
        from replay.events.json_stream import VALUE_CHARACTERS, JsonStream

        self.assertEqual(16 * MEBIBYTE, VALUE_CHARACTERS)
        at = '"' + "x" * (VALUE_CHARACTERS - 2) + '"'
        self.assertEqual(VALUE_CHARACTERS - 2, len(JsonStream(io.StringIO(at + "}")).value()))
        for size in (VALUE_CHARACTERS + 1, 24 * MEBIBYTE):
            with self.subTest(size=size), self.assertRaises(json.JSONDecodeError):
                JsonStream(io.StringIO('"' + "x" * (size - 2) + '"}')).value()


class SavedShapes(Files):
    def first_event(self) -> str:
        return str(json.loads(self.texts[STATE_NAME])["first_send"][0])

    def refused_state(self, state: dict[str, Any]) -> None:
        text = json.dumps(state)
        self.assertEqual(NOT_A_STATE, str(self.refused(STATE_NAME, text, ReplayError)))
        with self.assertRaisesRegex(ReplayError, f"^{NOT_A_STATE}$"):
            RunState.from_json(text)

    def test_a_first_send_that_is_not_a_pair_of_a_text_and_a_whole_number_is_refused(self) -> None:
        first = self.first_event()
        for name, value in (
            ("an object whose first name is the first event's ID", {first: 1, PRIVATE: 2}),
            ("a text of two characters", "ab"),
            ("a text", PRIVATE),
            ("one item", [first]),
            ("three items", [first, 1, 2]),
            ("a time that is a text", [first, PRIVATE]),
            ("a time that is a fraction", [first, 1.0]),
            ("a time that is a Boolean", [first, True]),
            ("a time that is nothing", [first, None]),
            ("the pair the wrong way round", [1, first]),
            ("a number", 1),
        ):
            with self.subTest(first_send=name):
                self.refused_state({**json.loads(self.texts[STATE_NAME]), "first_send": value})

    def test_a_saved_position_that_is_not_a_pair_of_whole_numbers_is_refused(self) -> None:
        for name, value in (
            ("an object", {"0": 1, "1": 2}),
            ("a text of two characters", "10"),
            ("one item", [1]),
            ("three items", [1, 0, 0]),
            ("a fraction", [1.0, 0]),
            ("a Boolean", [1, False]),
            ("a text", [1, PRIVATE]),
            ("a number", 1),
        ):
            with self.subTest(position=name):
                state = json.loads(self.texts[STATE_NAME])
                state["positions"] = {**state["positions"], "1": value}
                self.refused_state(state)

    def test_an_occurrence_that_is_not_three_whole_numbers_is_refused(self) -> None:
        for name, value in (
            ("an object of three names", {"a": 0, "b": 0, PRIVATE: 0}),
            ("a text of three characters", "abc"),
            ("two items", [0, 0]),
            ("four items", [0, 0, 0, 0]),
            ("a text", [0, PRIVATE, 0]),
            ("a fraction", [0, 0.0, 0]),
            ("a Boolean", [True, 0, 0]),
            ("nothing", None),
        ):
            with self.subTest(occurrence=name):
                document = json.loads(self.texts["manifest.json"])
                document["occurrences"]["9001.0"] = value
                self.assertEqual(NOT_A_MANIFEST, str(self.refused("manifest.json", compact(document), ManifestError)))
                with self.assertRaisesRegex(ManifestError, f"^{NOT_A_MANIFEST}$"):
                    Manifest.from_json(compact(document))


class SavedTypes(Files):
    def refused_state(self, state: dict[str, Any]) -> None:
        text = json.dumps(state)
        self.assertEqual(NOT_A_STATE, str(self.refused(STATE_NAME, text, ReplayError)))
        with self.assertRaisesRegex(ReplayError, f"^{NOT_A_STATE}$"):
            RunState.from_json(text)

    def accepted_state(self, state: dict[str, Any]) -> RunState:
        text = json.dumps(state)
        self.assertIsNone(self.compare(STATE_NAME, text)[0])
        return RunState.from_json(text)

    def test_an_admission_time_that_is_not_a_whole_number_is_refused(self) -> None:
        for name, value in (("a text of a number", "5"), ("a fraction", 1.7), ("a whole fraction", 1.0), ("a Boolean", True), ("nothing", None)):
            with self.subTest(time=name):
                state = json.loads(self.texts[STATE_NAME])
                state["admissions"] = {**state["admissions"], "9001.0": value}
                self.refused_state(state)

    def test_a_finished_flag_that_is_not_a_boolean_is_refused(self) -> None:
        for name, value in (("a text", "false"), ("an empty text", ""), ("one", 1), ("zero", 0), ("nothing", None), ("a list", []), ("an object", {})):
            with self.subTest(finished=name):
                self.refused_state({**json.loads(self.texts[STATE_NAME]), "finished": value})

    def test_an_anchor_time_that_is_neither_a_whole_number_nor_nothing_is_refused(self) -> None:
        for name, value in (("a text of a number", "5"), ("a fraction", 1.7), ("a Boolean", False), ("a text", PRIVATE), ("a list", [5]), ("an object", {})):
            with self.subTest(anchor=name):
                self.refused_state({**json.loads(self.texts[STATE_NAME]), "anchor_wall_us": value})

    def test_a_room_name_that_is_not_written_as_its_number_is_refused(self) -> None:
        for name, room in (
            ("a leading zero", "01"),
            ("a plus sign", "+1"),
            ("spaces", " 1 "),
            ("an underscore", "0_1"),
            ("a digit of another script", "\u0661"),
        ):
            with self.subTest(room=name):
                state = json.loads(self.texts[STATE_NAME])
                state["positions"] = {"0": state["positions"]["0"], room: state["positions"]["1"]}
                self.refused_state(state)

    def test_control_the_values_that_the_replay_saves_are_kept_as_they_are(self) -> None:
        for anchor, finished in ((None, False), (0, True), (1_700_000_000_000_000, False)):
            with self.subTest(anchor=anchor, finished=finished):
                state = {**json.loads(self.texts[STATE_NAME]), "anchor_wall_us": anchor, "finished": finished}
                held = self.accepted_state(state)
                self.assertEqual((anchor, finished, state["admissions"]), (held.anchor_wall_us, held.finished, held.admissions))


class OtherReaders(unittest.TestCase):
    """The other readers of JSON in the replay."""

    def folder(self) -> Path:
        made = tempfile.TemporaryDirectory()
        self.addCleanup(made.cleanup)
        return Path(made.name)

    def test_a_frozen_schedule_is_closed_and_its_first_due_instant_is_a_whole_number(self) -> None:
        frozen = boundary_schedule()
        text = frozen.to_json()
        self.assertEqual(frozen, FrozenSchedule.from_json(text))
        changes: dict[str, str] = {
            "a name twice": member(text, "rooms", str(frozen.plan.rooms)),
            "a number that is not finite": member(text, "extra", "NaN"),
            "a number too large to be finite": member(text, "extra", "1e999"),
        }
        for name, value in BAD_INSTANTS.items():
            # The digest is made again, so only the type of the instant can refuse the schedule.
            changes[f"a first due instant that is {name}"] = FrozenSchedule(frozen.plan, value).to_json()
        for name, changed in changes.items():
            with self.subTest(schedule=name):
                with self.assertRaises(ScheduleError) as caught:
                    FrozenSchedule.from_json(changed)
                self.assertNotIn(PRIVATE, str(caught.exception))

    def test_a_saved_state_and_a_run_record_are_closed(self) -> None:
        state = RunState("0" * 64, {}).to_json()
        self.assertEqual(state, RunState.from_json(state).to_json())
        for name, changed in (("a name twice", member(state, "finished", "false")), ("a number that is not finite", member(state, "extra", "NaN"))):
            with self.subTest(state=name), self.assertRaises(ReplayError):
                RunState.from_json(changed)
        text = record_text()
        parse_run_record(text)
        for name, changed in (
            ("a name twice", member(text, "rooms", "1")),
            ("a name twice in the object store", replaced(text, '"kind"', '"kind": "folder", "kind"')),
            ("a number that is not finite", replaced(text, '"rooms":', '"rooms": NaN, "was":')),
        ):
            with self.subTest(record=name), self.assertRaises(RunRecordError):
                parse_run_record(changed)

    def test_a_health_file_and_a_result_file_are_closed(self) -> None:
        health = self.folder() / "health.json"
        text = '{"status": "waiting", "updated": 100.0}'
        health.write_text(text)
        self.assertTrue(healthy(health, 101.0, 60.0))
        for name, changed in (("a name twice", member(text, "status", '"waiting"')), ("a number that is not finite", member(text, "extra", "NaN"))):
            with self.subTest(health=name):
                health.write_text(changed)
                self.assertFalse(healthy(health, 101.0, 60.0))
        result = self.folder() / "a.json"
        text = '{"outcome": "finished"}'
        result.write_text(text)
        self.assertEqual(("finished", ""), read_result(result))
        for name, changed in (("a name twice", member(text, "outcome", '"failed"')), ("a number that is not finite", member(text, "extra", "Infinity"))):
            with self.subTest(result=name):
                result.write_text(changed)
                outcome, reason = read_result(result)
                self.assertIsNone(outcome)
                self.assertTrue(reason.startswith("it cannot be read as JSON text: "), reason)

    def test_a_registry_answer_that_cannot_be_read_is_a_failure(self) -> None:
        client = RegistryClient("http://127.0.0.1:1/apis/registry/v3")
        bodies: dict[str, str | bytes] = {
            "not JSON": PRIVATE,
            "a name twice": '{"a":"' + PRIVATE + '","a":1}',
            "a number that is not finite": '{"a":NaN,"b":"' + PRIVATE + '"}',
            "bytes that are not text": b"\xff\xfe\x00" + PRIVATE.encode(),
            "a body cut short": '{"a":"' + PRIVATE,
        }
        calls: dict[str, tuple[Callable[[], object], tuple[int, ...]]] = {
            "a rule is set": (lambda: client.set_global_rule("BACKWARD"), (200,)),
            "a rule is replaced": (lambda: client.set_global_rule("BACKWARD"), (409, 200)),
            "a rule that is there": (lambda: client.set_global_rule("BACKWARD"), (409,)),
            "the rule is read": (client.global_rule, (200,)),
            "no rule is there": (client.global_rule, (404,)),
            "no artifact is there": (lambda: client.latest("group", "artifact"), (404,)),
        }
        for body_name, body in bodies.items():
            for call_name, (call, statuses) in calls.items():
                with self.subTest(body=body_name, call=call_name):
                    raw = body if isinstance(body, bytes) else body.encode()
                    answers = [(status, raw if position == len(statuses) - 1 else b"") for position, status in enumerate(statuses)]
                    with mock.patch.object(client, "send", mock.Mock(side_effect=answers)), self.assertRaises(RegistryError) as caught:
                        call()
                    self.assertNotIn(PRIVATE, str(caught.exception))
                    self.assertEqual(statuses[-1], caught.exception.status)

    def test_control_the_registrys_empty_and_readable_answers_still_hold(self) -> None:
        client = RegistryClient("http://127.0.0.1:1/apis/registry/v3")
        for status, body, rule in ((200, b'{"ruleType":"COMPATIBILITY","config":"BACKWARD"}', "BACKWARD"), (404, b"", None)):
            with self.subTest(status=status), mock.patch.object(client, "send", return_value=(status, body)):
                self.assertEqual(rule, client.global_rule())
        with mock.patch.object(client, "send", return_value=(204, b"")):
            client.set_global_rule("BACKWARD")
        with mock.patch.object(client, "send", return_value=(500, PRIVATE.encode())), self.assertRaises(RegistryError) as caught:
            client.set_global_rule("BACKWARD")
        self.assertNotIn(PRIVATE, str(caught.exception))
        self.assertEqual(500, caught.exception.status)

    def test_an_answer_of_the_registry_is_closed(self) -> None:
        client = RegistryClient("http://127.0.0.1:1/apis/registry/v3")
        version = '{"groupId": "group", "artifactId": "artifact", "artifactType": "AVRO", "version": "1", "contentId": 3, "globalId": 4}'

        def answer(body: str) -> Callable[..., tuple[int, bytes]]:
            return lambda *arguments: (200, body.encode())

        with mock.patch.object(client, "send", answer(version)):
            self.assertEqual(3, client.latest("group", "artifact").content_id)  # type: ignore[union-attr]
        for name, changed in (("a name twice", member(version, "contentId", "5")), ("a number that is not finite", member(version, "extra", "NaN"))):
            with self.subTest(answer=name), mock.patch.object(client, "send", answer(changed)), self.assertRaises(RegistryError):
                client.latest("group", "artifact")


class Schemas(unittest.TestCase):
    """The two readers of a schema text that the registry gives. The codec imports a library that this check's environment may not hold, so a stand-in takes
    its place where it is missing."""

    def test_a_schema_of_the_registry_is_closed(self) -> None:
        patched = mock.patch.dict(sys.modules, stand_ins())
        patched.start()
        self.addCleanup(patched.stop)
        sys.modules.pop("replay.service.wire_codec", None)
        wire_codec = importlib.import_module("replay.service.wire_codec")
        schema = '{"type": "record", "name": "Synthetic", "fields": []}'
        self.assertEqual(wire_codec.canonical(schema), wire_codec.canonical(schema))
        for name, changed in (("a name twice", member(schema, "name", '"Other"')), ("a number that is not finite", member(schema, "extra", "NaN"))):
            with self.subTest(schema=name):
                with self.assertRaises(ValueError):
                    wire_codec.canonical(changed)
                registry: Any = mock.Mock(schema_by_content_id=lambda content_id, text=changed: text)
                with mock.patch.object(wire_codec.fastavro, "parse_schema") as parsed, self.assertRaisesRegex(RegistryError, "cannot be read"):
                    wire_codec.Reader(registry).decode(frame(1, b""))
                parsed.assert_not_called()


if __name__ == "__main__":
    unittest.main()

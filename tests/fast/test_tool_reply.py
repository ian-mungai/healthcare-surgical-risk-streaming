"""The shared tool-reply module (``tests/fast/tool_reply.py``, owner decision "B", Dec 10 2026): the five readers that no phase 2 runner writes itself,
each with its planted misreads and its control. Synthetic values only."""

from __future__ import annotations

import re
import subprocess
import time
import unittest
from collections.abc import Callable
from unittest import mock

from scripts import results
from tests.fast import admitted_launch, run_minimal, run_registry, tool_reply
from tests.fast.tool_reply import (
    NO_RECAP,
    TIMED_OUT,
    Evidence,
    EvidenceRefused,
    Recap,
    clock_reading,
    kept_text,
    keyed,
    launch_arguments,
    launch_words,
    listening_sockets,
    meminfo_kib,
    memory_rows,
    memory_usage,
    numbered_reply,
    one_container,
    own_failure,
    own_lines,
    own_reply,
    partition_line,
    passed_deadline,
    probe_number,
    published_port,
    recap,
    recap_line,
    recap_summary,
    status_line,
    timed,
    timed_out_reply,
    topic_summary,
    trailing_status,
    whole_line,
    whole_number,
    whole_numbers,
    whole_port,
    whole_rows,
)

SUCCESS = results.line("exited_0")
WHOLE = "localhost                  : ok=3    changed=1    unreachable=2    failed=4    skipped=5    rescued=6    ignored=7   "


class RecapReader(unittest.TestCase):
    def test_control_one_whole_line_gives_its_seven_counts_in_order(self) -> None:
        self.assertEqual(Recap(3, 1, 2, 4, 5, 6, 7), recap_line(WHOLE, "localhost"))
        self.assertEqual((1, 2, 4), Recap(3, 1, 2, 4, 5, 6, 7).summary())
        self.assertEqual(Recap(3, 1, 2, 4, 5, 6, 7), recap(f"PLAY RECAP *****\n{WHOLE}\n\n", "localhost"))

    def test_a_line_that_is_not_the_whole_recap_of_the_host_gives_none(self) -> None:
        for label, line in (
            ("a count twice", WHOLE.replace("changed=1 ", "changed=1 changed=9 ")),
            ("a count missing", WHOLE.replace("rescued=6    ", "")),
            ("the counts out of order", WHOLE.replace("changed=1    unreachable=2", "unreachable=2    changed=1")),
            ("a count renamed", WHOLE.replace("ignored=7", "ignore=7")),
            ("an eighth count", WHOLE + " extra=1"),
            ("a text after the counts", WHOLE + " done"),
            ("a count that is no whole number", WHOLE.replace("failed=4", "failed=4.5")),
            ("a count that is signed", WHOLE.replace("failed=4", "failed=-4")),
            ("another host", WHOLE.replace("localhost", "otherhost")),
            ("a longer name of the host", WHOLE.replace("localhost", "localhost2")),
            ("a text before the line", "TASK " + WHOLE),
            ("no colon", WHOLE.replace(": ok", "  ok")),
            ("a tab between the counts", WHOLE.replace("changed=1    ", "changed=1\t")),
        ):
            with self.subTest(label):
                self.assertIsNone(recap_line(line, "localhost"))

    def test_a_text_with_no_line_of_the_host_a_second_or_a_cut_one_gives_none(self) -> None:
        for label, text in (
            ("no line", "PLAY RECAP\n"),
            ("the line twice", f"{WHOLE}\n{WHOLE}\n"),
            ("a second line of the host that is not whole", f"{WHOLE}\n{WHOLE.replace('ok=3', 'ok=3 ok=3')}\n"),
            ("a line of the host that is not whole beside one that is", f"{WHOLE.replace('failed=4', 'failed=4 failed=4')}\n{WHOLE}\n"),
            ("a cut last line", WHOLE),
            ("an empty text", ""),
        ):
            with self.subTest(label):
                self.assertIsNone(recap(text, "localhost"))

    def test_a_second_recap_of_the_host_under_any_spelling_gives_none(self) -> None:
        """Round 2 (review of round 1): a second line of the host with no space before its colon, or a tab, with a failure in it, was not named by the
        search for a second line, so the first line's good counts were returned."""
        failed = "localhost{gap}: ok=3    changed=1    unreachable=2    failed=1    skipped=5    rescued=6    ignored=7   "
        for label, gap in (
            ("no space before the colon", ""),
            ("a tab before the colon", "\t"),
            ("a space and a tab before the colon", " \t"),
            ("two spaces before the colon", "  "),
            ("a no-break space before the colon", " "),
        ):
            for position, texts in (
                ("after", f"{WHOLE}\n{failed.format(gap=gap)}\n"),
                ("before", f"{failed.format(gap=gap)}\n{WHOLE}\n"),
                ("with a tab before the name", f"{WHOLE}\n\t{failed.format(gap=gap)}\n"),
            ):
                with self.subTest(label, position=position):
                    self.assertIsNone(recap(texts, "localhost"))
                    self.assertEqual(NO_RECAP, recap_summary(texts, "localhost"))
        with self.subTest("another letter case of the name"):
            self.assertIsNone(recap(f"{WHOLE}\n{failed.format(gap=' ').replace('localhost', 'LocalHost')}\n", "localhost"))

    def test_a_line_of_another_host_beside_the_host_s_own_is_no_second_recap(self) -> None:
        other = WHOLE.replace("localhost ", "localhost2")
        self.assertEqual(Recap(3, 1, 2, 4, 5, 6, 7), recap(f"{WHOLE}\n{other}\n", "localhost"))

    def test_a_count_that_is_not_a_bounded_whole_number_is_refused_and_never_raises(self) -> None:
        """A count of 4,500 digits made ``int`` raise ``ValueError`` (Python's limit on a number's digits) out of a reader that returns None for any other
        refusal."""
        for label, count in (
            ("4,500 digits", "9" * 4500),
            ("20 digits", "1" * 20),
            ("a number past 64 bits", str(2**63)),
            ("a leading zero", "04"),
            ("4,301 zeros", "0" * 4301),
        ):
            line = WHOLE.replace("failed=4", f"failed={count}")
            with self.subTest(label):
                self.assertIsNone(recap_line(line, "localhost"))
                self.assertIsNone(recap(f"{line}\n", "localhost"))
                self.assertEqual(NO_RECAP, recap_summary(f"{line}\n", "localhost"))
        largest = WHOLE.replace("failed=4", f"failed={2**63 - 1}")
        self.assertEqual(2**63 - 1, recap_line(largest, "localhost").failed)  # type: ignore[union-attr]

    def test_the_summary_is_the_three_counts_or_a_value_that_no_expectation_equals(self) -> None:
        self.assertEqual((1, 2, 4), recap_summary(f"{WHOLE}\n", "localhost"))
        self.assertEqual((-1, -1, -1), NO_RECAP)
        self.assertEqual(NO_RECAP, recap_summary("TASK [x]\n", "localhost"))
        self.assertEqual(NO_RECAP, recap_summary(f"{WHOLE} done\n", "localhost"))
        self.assertNotIn(NO_RECAP, ((0, 0, 0), (1, 0, 0)))

    def test_the_host_name_is_matched_as_a_name_and_not_as_a_pattern(self) -> None:
        self.assertIsNone(recap_line(WHOLE, "local.ost"))
        self.assertIsNone(recap_line(WHOLE, ""))
        self.assertIsNone(recap_line(WHOLE, "local host"))


class StatusLineReader(unittest.TestCase):
    def test_control_a_reply_that_opens_with_one_whole_status_line_gives_its_code(self) -> None:
        for reply, code in (
            (b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}", 200),
            (b"HTTP/1.0 404 Not Found\r\n\r\n", 404),
            (b"HTTP/1.1 503 \r\n\r\n", 503),
            (b"HTTP/1.1 200\r\n\r\n", 200),
            ("HTTP/1.1 200 caf\xe9\r\n\r\n", 200),
            (b"HTTP/1.1 100 Continue\r\nX-A: 1\r\n\r\nHTTP/1.1 200 OK\r\n\r\n", 200),
            (b"HTTP/1.1 100 Continue\r\n\r\n" * 8 + b"HTTP/1.1 404 No\r\n\r\n", 404),
            (b"HTTP/1.1 101 Switching\r\n\r\n", 101),
        ):
            with self.subTest(reply=reply):
                self.assertEqual(code, status_line(reply))

    def test_a_status_line_outside_its_form_gives_none(self) -> None:
        """``http.client`` reads each of these as a reply of status 200 (checked on the stand-in server of the Dagster runner's tests): a bare carriage
        return, a tab, a line feed alone and a control byte are all white space or a line end to it."""
        for label, reply in (
            ("a carriage return inside the line", b"HTTP/1.1 200\r{}\r\nContent-Length: 2\r\n\r\n{}"),
            ("a bare carriage return after the code", b"HTTP/1.1 200\r{}"),
            ("a tab for the space", b"HTTP/1.1\t200 OK\r\n\r\n"),
            ("a tab before the code", b"HTTP/1.1 \t200 OK\r\n\r\n"),
            ("a vertical tab", b"HTTP/1.1 200\x0b{}\r\n\r\n"),
            ("a null byte in the reason", b"HTTP/1.1 200 O\x00K\r\n\r\n"),
            ("a line feed alone", b"HTTP/1.1 200 OK\nContent-Length: 2\r\n\r\n{}"),
            ("no line end", b"HTTP/1.1 200 OK"),
            ("two spaces before the code", b"HTTP/1.1  200 OK\r\n\r\n"),
            ("a code of four digits", b"HTTP/1.1 0200 OK\r\n\r\n"),
            ("a code of two digits", b"HTTP/1.1 20 OK\r\n\r\n"),
            ("an interim reply with a line that is no status line", b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200\r{}\r\n\r\n"),
            ("an interim reply that is cut", b"HTTP/1.1 100 Continue\r\nX-A: 1"),
            ("nine interim replies", b"HTTP/1.1 100 Continue\r\n\r\n" * 9 + b"HTTP/1.1 200 OK\r\n\r\n"),
            ("a code of letters", b"HTTP/1.1 2x0 OK\r\n\r\n"),
            ("a code with no space before the reason", b"HTTP/1.1 200OK\r\n\r\n"),
            ("another letter case", b"http/1.1 200 OK\r\n\r\n"),
            ("another version", b"HTTP/2 200 OK\r\n\r\n"),
            ("a text before the line", b" HTTP/1.1 200 OK\r\n\r\n"),
            ("a line before the line", b"\r\nHTTP/1.1 200 OK\r\n\r\n"),
            ("nothing", b""),
            ("text that is no reply", "200\r{}"),
            ("a non-text type", 200),
        ):
            with self.subTest(label):
                self.assertIsNone(status_line(reply))

    def test_a_status_below_100_is_no_status(self) -> None:
        """Round 4: RFC 9110 gives a status three digits, the first from 1 to 5."""
        for code in ("000", "001", "099", "600", "999"):
            with self.subTest(code=code):
                self.assertIsNone(status_line(f"HTTP/1.1 {code} \r\n"))
        for code in ("101", "599"):
            with self.subTest(code=code):
                self.assertEqual(int(code), status_line(f"HTTP/1.1 {code} \r\n"))


class ProbeNumberReader(unittest.TestCase):
    def test_control_exit_0_one_whole_number_line_and_an_empty_standard_error_give_the_number(self) -> None:
        self.assertEqual(8589934592, probe_number(0, "8589934592\n", ""))
        self.assertEqual(0, probe_number(0, "0\n", ""))
        self.assertEqual(999, probe_number(0, "999\n", ""))

    def test_any_other_reply_gives_none(self) -> None:
        for label, code, out, err in (
            ("a cut number", 0, "8589934592", ""),
            ("a number beside standard error", 0, "8589934592\n", "a notice\n"),
            ("a failed exit", 1, "8589934592\n", ""),
            ("a signal", -9, "8589934592\n", ""),
            ("two lines", 0, "1\n2\n", ""),
            ("an empty reply", 0, "", ""),
            ("a blank line", 0, "\n", ""),
            ("a leading space", 0, " 1\n", ""),
            ("a trailing space", 0, "1 \n", ""),
            ("a carriage return", 0, "1\r\n", ""),
            ("a sign", 0, "-1\n", ""),
            ("a plus sign", 0, "+1\n", ""),
            ("a fraction", 0, "1.5\n", ""),
            ("a unit", 0, "1B\n", ""),
            ("a leading zero", 0, "01\n", ""),
            ("an exponent", 0, "1e3\n", ""),
            ("a number of another script", 0, "١٢\n", ""),
            ("a number too long for 64 bits", 0, "1" * 20 + "\n", ""),
            ("a line break first", 0, "\n1\n", ""),
        ):
            with self.subTest(label):
                self.assertIsNone(probe_number(code, out, err))

    def test_bytes_are_no_reply(self) -> None:
        self.assertIsNone(probe_number(0, b"1\n", ""))
        self.assertIsNone(probe_number(0, "1\n", b""))


class WholeNumberReader(unittest.TestCase):
    """The number that a command printed, from its standard output alone or both streams in one text (a text beside the number then gives none)."""

    def test_control_exit_0_and_one_whole_number_line_give_the_number(self) -> None:
        self.assertEqual(3, whole_number(0, "3\n"))
        self.assertEqual(0, whole_number(0, "0\n"))
        self.assertEqual(2**63 - 1, whole_number(0, f"{2**63 - 1}\n"))

    def test_any_other_reply_gives_none(self) -> None:
        for label, code, out in (
            ("a failed exit", 1, "3\n"),
            ("a signal", -9, "3\n"),
            ("a cut number", 0, "3"),
            ("padding", 0, "  3\n"),
            ("a trailing space", 0, "3 \n"),
            ("a carriage return", 0, "3\r\n"),
            ("two lines", 0, "3\n3\n"),
            ("a warning and the number", 0, "a warning\n3\n"),
            ("a number and a warning", 0, "3\na warning\n"),
            ("no text", 0, ""),
            ("a sign", 0, "-3\n"),
            ("a leading zero", 0, "03\n"),
            ("a number of another script", 0, "\u0663\n"),
            ("a number that is too long", 0, "1" * 20 + "\n"),
            ("4,500 digits", 0, "9" * 4500 + "\n"),
            ("bytes", 0, b"3\n"),
        ):
            with self.subTest(label):
                self.assertIsNone(whole_number(code, out))


class PublishedPortReader(unittest.TestCase):
    def test_control_one_whole_line_of_an_address_and_a_port_gives_the_port(self) -> None:
        self.assertEqual(3001, published_port(0, "127.0.0.1:3001\n", ""))
        self.assertEqual(65535, published_port(0, "0.0.0.0:65535\n", ""))
        self.assertEqual(1, published_port(0, "127.0.0.1:1\n", ""))
        self.assertEqual(3001, published_port(0, "255.255.255.255:3001\n", ""))

    def test_any_other_reply_gives_none(self) -> None:
        for label, code, out, err in (
            ("a failed exit", 1, "127.0.0.1:3001\n", ""),
            ("a cut line", 0, "127.0.0.1:3001", ""),
            ("two lines", 0, "127.0.0.1:3001\n[::]:3001\n", ""),
            ("a warning beside the line", 0, "a warning\n127.0.0.1:3001\n", ""),
            ("port 0", 0, "127.0.0.1:0\n", ""),
            ("a port past 65535", 0, "127.0.0.1:65536\n", ""),
            ("a leading zero", 0, "127.0.0.1:03001\n", ""),
            ("a port of 4,500 digits", 0, "127.0.0.1:" + "9" * 4500 + "\n", ""),
            ("no address", 0, ":3001\n", ""),
            ("a name for the address", 0, "localhost:3001\n", ""),
            ("a space", 0, "127.0.0.1: 3001\n", ""),
            ("a carriage return", 0, "127.0.0.1:3001\r\n", ""),
            ("a bare carriage return", 0, "127.0.0.1:3001\r", ""),
            ("a bare carriage return for the line break", 0, "127.0.0.1:3001\r\r", ""),
            ("no text", 0, "", ""),
            ("bytes", 0, b"127.0.0.1:3001\n", ""),
            # Round 3: the address on the error output alone, a notice beside the line there, and an address that no network has.
            ("the address on the error output alone", 0, "", "127.0.0.1:3001\n"),
            ("the address on both outputs", 0, "127.0.0.1:3001\n", "127.0.0.1:3001\n"),
            ("a notice on the error output", 0, "127.0.0.1:3001\n", "a notice\n"),
            ("a line break alone on the error output", 0, "127.0.0.1:3001\n", "\n"),
            ("an error output that is no text", 0, "127.0.0.1:3001\n", None),
            ("every octet past 255", 0, "999.999.999.999:3001\n", ""),
            ("the first octet 256", 0, "256.0.0.1:3001\n", ""),
            ("the last octet 256", 0, "127.0.0.256:3001\n", ""),
            ("an octet with a leading zero", 0, "127.0.0.01:3001\n", ""),
            ("an octet of four digits", 0, "1270.0.0.1:3001\n", ""),
            ("three octets", 0, "127.0.0:3001\n", ""),
            ("five octets", 0, "127.0.0.0.1:3001\n", ""),
            ("a negative octet", 0, "127.0.0.-1:3001\n", ""),
        ):
            with self.subTest(label):
                self.assertIsNone(published_port(code, out, err))


class WholeLineReader(unittest.TestCase):
    def test_control_exit_0_the_one_whole_line_and_no_standard_error_pass(self) -> None:
        self.assertTrue(whole_line(0, "(3, 14) 1.13.31\n", "", "(3, 14) 1.13.31"))

    def test_any_other_reply_does_not_pass(self) -> None:
        for label, code, out, err in (
            ("no line break, a warning and exit 1", 1, "(3, 14) 1.13.31", "a warning\n"),
            ("no line break", 0, "(3, 14) 1.13.31", ""),
            ("a failed exit", 1, "(3, 14) 1.13.31\n", ""),
            ("a warning on standard error", 0, "(3, 14) 1.13.31\n", "a warning\n"),
            ("a space after the line", 0, "(3, 14) 1.13.31 \n", ""),
            ("a space before the line", 0, " (3, 14) 1.13.31\n", ""),
            ("a carriage return", 0, "(3, 14) 1.13.31\r\n", ""),
            ("two lines", 0, "(3, 14) 1.13.31\n(3, 14) 1.13.31\n", ""),
            ("another line", 0, "(3, 14) 1.13.32\n", ""),
            ("no output", 0, "", ""),
            ("bytes", 0, b"(3, 14) 1.13.31\n", ""),
        ):
            with self.subTest(label):
                self.assertFalse(whole_line(code, out, err, "(3, 14) 1.13.31"))

    def test_the_line_is_matched_as_text_and_not_as_a_pattern(self) -> None:
        self.assertFalse(whole_line(0, "(3, 14) 1x13x31\n", "", "(3, 14) 1.13.31"))
        self.assertTrue(whole_line(0, "a.b\n", "", "a.b"))
        self.assertFalse(whole_line(0, "aXb\n", "", "a.b"))


class LaunchRule(unittest.TestCase):
    def test_control_the_pull_flag_is_put_once_before_the_image(self) -> None:
        arguments = launch_arguments(["-d", "--name", "synthetic"], "alpine:3.20", ["sleep", "300"])
        self.assertEqual(["run", "--pull", "never", "-d", "--name", "synthetic", "alpine:3.20", "sleep", "300"], arguments)
        self.assertEqual(arguments, launch_words(["run", "-d", "--name", "synthetic", "alpine:3.20", "sleep", "300"]))

    def test_the_flag_comes_before_the_image_wherever_the_image_is_in_the_words(self) -> None:
        words = ["run", "--rm", "--name", "synthetic", "-v", "volume:/data", "alpine:3.20", "sh", "-c", "echo done"]
        launched = launch_words(words)
        self.assertEqual(["run", "--pull", "never", *words[1:]], launched)
        self.assertEqual(1, launched.count("--pull"))
        self.assertLess(launched.index("--pull"), launched.index("alpine:3.20"))

    def test_a_pull_that_an_option_names_is_refused(self) -> None:
        for option in ("--pull", "--pull=always", "--pull=never"):
            with self.subTest(option), self.assertRaises(ValueError):
                launch_arguments([option, "always"], "alpine:3.20")
            with self.subTest("words", option=option), self.assertRaises(ValueError):
                launch_words(["run", option, "always", "alpine:3.20"])

    def test_words_that_are_no_docker_run_are_refused(self) -> None:
        for words in ([], ["ps"], ["--rm", "run"], ["create", "alpine:3.20"]):
            with self.subTest(words=words), self.assertRaises(ValueError):
                launch_words(words)


class Timer(unittest.TestCase):
    def test_the_timer_reads_the_clock_twice_around_the_named_call_alone(self) -> None:
        events: list[str] = []
        readings = iter([10.0, 12.5])

        def clock() -> float:
            events.append("clock")
            return next(readings)

        def call() -> str:
            events.append("call")
            return "value"

        found = timed(call, clock)
        events.append("after")
        self.assertEqual(["clock", "call", "clock", "after"], events)
        self.assertEqual(("value", 2.5), (found.value, found.seconds))

    def test_the_default_clock_is_the_one_of_the_time_module_when_the_timer_runs(self) -> None:
        """A test that replaces ``time.monotonic`` after the module was imported is read (the Caddy start tests did, and a clock bound at import ignored it)."""
        readings = iter([100.0, 107.5])
        with mock.patch.object(time, "monotonic", side_effect=lambda: next(readings)):
            found = timed(lambda: "value")
        self.assertEqual(("value", 7.5), (found.value, found.seconds))

    def test_a_call_that_raises_gives_no_time(self) -> None:
        def call() -> None:
            raise KeyError("synthetic")

        with self.assertRaises(KeyError):
            timed(call, lambda: 0.0)

    def test_a_clock_that_goes_back_is_refused(self) -> None:
        readings = iter([5.0, 4.0])
        with self.assertRaises(ValueError):
            timed(lambda: None, lambda: next(readings))


class EvidenceWriter(unittest.TestCase):
    def evidence(self) -> Evidence:
        return Evidence({"read the subnet file", "kubectl get pods", "make host-up"})

    def test_control_a_declared_label_with_a_status_a_count_or_a_flag_is_written(self) -> None:
        evidence = self.evidence()
        self.assertEqual("== kubectl get pods: exit 0", evidence.command("kubectl get pods", 0))
        self.assertEqual("== make host-up: exit 255", evidence.command("make host-up", 255))
        self.assertEqual("== make host-up: timed_out", evidence.command("make host-up", "timed_out"))
        self.assertEqual("read the subnet file: 3", evidence.count("read the subnet file", 3))
        self.assertEqual("read the subnet file: yes", evidence.flag("read the subnet file", True))
        self.assertEqual("read the subnet file: no", evidence.flag("read the subnet file", False))

    def test_a_label_that_was_not_declared_is_refused_and_its_text_is_not_in_the_error(self) -> None:
        marker = "airbyte-server-7d9f8b6c5-x2x4k"
        writes: list[Callable[[Evidence], object]] = [
            lambda evidence: evidence.command(f"kubectl delete pod {marker}", 1),
            lambda evidence: evidence.count(marker, 1),
            lambda evidence: evidence.flag(marker, True),
        ]
        for write in writes:
            with self.assertRaises(EvidenceRefused) as caught:
                write(self.evidence())
            self.assertNotIn(marker, str(caught.exception))
            self.assertNotIn(marker, repr(caught.exception.args))

    def test_a_status_a_count_or_a_flag_that_is_not_fixed_is_refused(self) -> None:
        evidence = self.evidence()
        label = "kubectl get pods"
        refusals: list[Callable[[], object]] = [
            lambda: evidence.command(label, "Error from server"),
            lambda: evidence.command(label, True),
            lambda: evidence.command(label, 1.0),
            lambda: evidence.command(label, 256),
            lambda: evidence.command(label, -129),
            lambda: evidence.command(label, "1"),
            lambda: evidence.count(label, True),
            lambda: evidence.count(label, -1),
            lambda: evidence.count(label, "3"),
            lambda: evidence.count(label, 2**63),
            lambda: evidence.flag(label, 1),
            lambda: evidence.flag(label, "yes"),
            lambda: evidence.flag(label, None),
        ]
        for refused in refusals:
            with self.assertRaises(EvidenceRefused):
                refused()

    def test_a_label_that_is_no_fixed_text_cannot_be_declared(self) -> None:
        for label in ("", " leading", "trailing ", "two  spaces", "a\nline", "a\tab", "x" * 81, "café", "a;b", "a$b", "a`b`"):
            with self.subTest(label), self.assertRaises(ValueError):
                Evidence({label})
        with self.assertRaises(ValueError):
            Evidence(set())

    def test_the_status_words_are_the_fixed_set(self) -> None:
        self.assertEqual(("timed_out", "host_error", "not_run"), tool_reply.STATUS_WORDS)


class OwnReply(unittest.TestCase):
    LINE = re.compile(r"run [a-z0-9_]+: the bucket has every required setting")
    OTHER = re.compile(r"run [a-z0-9_]+: [^;]+; [^;]+; S3 reports all four public access blocks and versioning enabled")

    def test_control_the_whole_reply_with_the_row_and_its_own_product_gives_the_matches(self) -> None:
        found = own_reply(0, "run synthetic_1: the bucket has every required setting\n", SUCCESS, row="exited_0", lines=[self.LINE])
        self.assertIsNotNone(found)
        self.assertEqual(["run synthetic_1: the bucket has every required setting"], [item.group(0) for item in found or []])
        self.assertEqual([], own_reply(0, "", SUCCESS, row="exited_0"))

    def test_another_command_s_product_a_cut_line_or_more_lines_give_none(self) -> None:
        own = "run synthetic_1: the bucket has every required setting\n"
        foreign = "run synthetic_1: bucket created; state of this run alone; S3 reports all four public access blocks and versioning enabled\n"
        for label, out, lines in (
            ("the other command's product", foreign, [self.LINE]),
            ("no product", "", [self.LINE]),
            ("a cut line", own[:-1], [self.LINE]),
            ("the line twice", own * 2, [self.LINE]),
            ("a line more", own + "more\n", [self.LINE]),
            ("a text before", "text\n" + own, [self.LINE]),
            ("a product where none is expected", own, []),
            ("a blank line where none is expected", "\n", []),
            ("two lines for the patterns of one", own + own, [self.LINE]),
        ):
            with self.subTest(label):
                self.assertIsNone(own_reply(0, out, SUCCESS, row="exited_0", lines=lines))

    def test_another_row_a_cut_row_a_second_row_or_a_failed_exit_give_none(self) -> None:
        own = "run synthetic_1: the bucket has every required setting\n"
        for label, code, err in (
            ("a refusal row", 0, results.line("exited_1")),
            ("the success row of another command", 0, results.line("groups_up_started")),
            ("no row", 0, ""),
            ("a cut row", 0, SUCCESS[:-1]),
            ("two rows", 0, SUCCESS * 2),
            ("a failed exit with the success row", 1, SUCCESS),
            ("a signal", -9, SUCCESS),
            ("a row and another line", 0, "a notice\n" + SUCCESS),
        ):
            with self.subTest(label):
                self.assertIsNone(own_reply(code, own, err, row="exited_0", lines=[self.LINE]))

    def test_a_row_that_the_caller_does_not_expect_is_no_pass(self) -> None:
        own = "run synthetic_1: the bucket has every required setting\n"
        self.assertIsNone(own_reply(0, own, SUCCESS, row="groups_up_started", lines=[self.LINE]))


class NumberedReply(unittest.TestCase):
    def test_control_a_whole_number_line_and_the_text_after_it_are_given_apart(self) -> None:
        self.assertEqual((200, '{"ok": true}\n'), numbered_reply(0, '200\n{"ok": true}\n'))
        self.assertEqual((0, ""), numbered_reply(0, "0\n"))

    def test_any_other_reply_gives_none(self) -> None:
        for code, out in (
            (1, "200\nbody"),
            (0, "200"),
            (0, ""),
            (0, "\n200\n"),
            (0, " 200\nbody"),
            (0, "200 \nbody"),
            (0, "20\r\nbody"),
            (0, "+200\nbody"),
            (0, "0200\nbody"),
            (0, "200ok\nbody"),
            (0, "99999999999999999999\nbody"),
            (0, b"200\nbody"),
        ):
            with self.subTest(code=code, out=out):
                self.assertIsNone(numbered_reply(code, out))


class OwnLines(unittest.TestCase):
    """Part B, item 7: a script of the host that prints fixed lines and no row of the result table (the key script prints its ready line and then one code).
    Its reply passes only whole: exit 0, nothing on standard error and exactly the lines, in order."""

    LINES = ("ready_for_aws_key", "placed")

    def test_control_the_exact_lines_exit_0_and_no_standard_error_pass(self) -> None:
        self.assertTrue(own_lines(0, "ready_for_aws_key\nplaced\n", "", self.LINES))

    def test_any_other_reply_does_not_pass(self) -> None:
        for label, code, out, err in (
            ("the code alone, without the ready line (the runner's old reading)", 0, "placed\n", ""),
            ("the ready line alone", 0, "ready_for_aws_key\n", ""),
            ("a cut code line", 0, "ready_for_aws_key\nplaced", ""),
            ("a line more", 0, "ready_for_aws_key\nplaced\nplaced\n", ""),
            ("another code", 0, "ready_for_aws_key\nunchanged\n", ""),
            ("lines in another order", 0, "placed\nready_for_aws_key\n", ""),
            ("padding", 0, "ready_for_aws_key\n placed\n", ""),
            ("a carriage return", 0, "ready_for_aws_key\r\nplaced\n", ""),
            ("a warning on standard error", 0, "ready_for_aws_key\nplaced\n", "warning\n"),
            ("a failed exit", 3, "ready_for_aws_key\nplaced\n", ""),
            ("bytes", 0, b"ready_for_aws_key\nplaced\n", ""),
        ):
            with self.subTest(label):
                self.assertFalse(own_lines(code, out, err, self.LINES))

    def test_the_lines_are_text_without_a_line_break_and_at_least_one(self) -> None:
        for lines in ((), ("a\nb",), "placed"):
            with self.subTest(lines=lines), self.assertRaises(ValueError):
                own_lines(0, "placed\n", "", lines)


class TimedOutReplyReader(unittest.TestCase):
    """Part B, item 3: a command that passed its deadline is judged on the output that arrived, read once as strict UTF-8, and is never credited."""

    def test_control_the_partial_streams_are_given_with_the_status_of_a_deadline(self) -> None:
        error = subprocess.TimeoutExpired(["x"], 1.0, output=b"part of a line", stderr=b"a warning\n")
        self.assertEqual((TIMED_OUT, "part of a line", "a warning\n"), timed_out_reply(error))
        self.assertEqual((255, "part", ""), timed_out_reply(subprocess.TimeoutExpired(["x"], 1.0, output="part"), 255))

    def test_a_stream_that_never_arrived_is_empty(self) -> None:
        self.assertEqual((TIMED_OUT, "", ""), timed_out_reply(subprocess.TimeoutExpired(["x"], 1.0)))

    def test_a_stream_that_is_not_strict_utf_8_keeps_every_byte_for_the_search(self) -> None:
        """Strict decoding first. When it fails, each byte is kept, so a search finds a marker that arrived whole before a cut character, and the exact bytes
        come back with ``surrogateescape``; the text is never a replacement character."""
        for raw in (b"synthetic-marker\xc3", b"\xff\xfesynthetic-marker", b"synthetic-marker\xed\xa0\x80", b"\xc3synthetic-marker\xc3"):
            for stream in ("output", "stderr"):
                with self.subTest(raw=raw, stream=stream):
                    code, out, err = timed_out_reply(subprocess.TimeoutExpired(["x"], 1.0, **{stream: raw}))
                    text = out if stream == "output" else err
                    self.assertIn("synthetic-marker", text)
                    self.assertEqual(raw, text.encode("utf-8", "surrogateescape"))
                    self.assertNotIn("\ufffd", text)
                    self.assertTrue(passed_deadline(code))

    def test_a_marker_outside_ascii_is_found_beside_a_cut_character(self) -> None:
        marker = "synth\u00e9tique"
        _, out, _ = timed_out_reply(subprocess.TimeoutExpired(["x"], 1.0, output=marker.encode() + b"\xc3"))
        self.assertIn(marker, out)

    def test_whole_utf_8_is_decoded_strictly(self) -> None:
        self.assertEqual("caf\u00e9\r\n", kept_text("caf\u00e9\r\n".encode()))
        self.assertEqual("text", kept_text("text"))
        self.assertEqual("", kept_text(None))

    def test_text_of_no_whole_utf_8_is_no_answer_of_any_reader(self) -> None:
        """The status of a deadline alone keeps the text from credit: no reader that takes a status gives anything for it."""
        code, out, err = timed_out_reply(subprocess.TimeoutExpired(["x"], 1.0, output=b"12\n", stderr=b""))
        self.assertIsNone(probe_number(code, out, err))
        self.assertIsNone(whole_number(code, out))
        self.assertFalse(whole_line(code, out, err, "12"))
        self.assertFalse(own_lines(code, out, err, ("12",)))
        self.assertFalse(own_failure(code))

    def test_a_status_of_success_is_refused_so_a_timed_out_reply_is_never_credited(self) -> None:
        with self.assertRaises(ValueError):
            timed_out_reply(subprocess.TimeoutExpired(["x"], 1.0, output=b"placed\n"), 0)

    def test_only_a_deadline_is_read(self) -> None:
        with self.assertRaises(TypeError):
            timed_out_reply(OSError("x"))  # type: ignore[arg-type]


class OwnFailure(unittest.TestCase):
    """Round 2, T1: the deadline is a fact of the reply's status, whatever its number, and no reader credits a refusal or another expected failure to it."""

    def test_the_deadline_is_a_fact_of_the_status_and_not_its_number(self) -> None:
        for number in (TIMED_OUT, 255, 1):
            with self.subTest(number=number):
                code, _, _ = timed_out_reply(subprocess.TimeoutExpired(["x"], 1.0, output=b"Forbidden"), number)
                self.assertEqual(number, code)
                self.assertTrue(passed_deadline(code))
                self.assertFalse(passed_deadline(number))
                self.assertFalse(own_failure(code))
                self.assertFalse(own_failure(code, number))
                self.assertTrue(own_failure(number))

    def test_a_failure_of_the_command_s_own(self) -> None:
        for code, wanted, expected in (
            (1, None, True),
            (255, None, True),
            (75, 75, True),
            (1, 75, False),
            (0, None, False),
            (-9, None, False),
        ):
            with self.subTest(code=code, wanted=wanted):
                self.assertEqual(expected, own_failure(code, wanted))

    def test_the_expected_status_is_a_status_of_a_failure(self) -> None:
        for wanted in (0, -1):
            with self.subTest(wanted=wanted), self.assertRaises(ValueError):
                own_failure(1, wanted)

    def test_a_kept_line_of_a_deadline_is_the_word_and_never_the_number(self) -> None:
        code, _, _ = timed_out_reply(subprocess.TimeoutExpired(["x"], 1.0), 255)
        self.assertEqual("== a label: timed_out", Evidence(("a label",)).command("a label", code))


class LostToADeadline(unittest.TestCase):
    """The layers between a reply and its reader keep the fact: a launch whose client passed its deadline has a lost answer, and the record takes its number."""

    def test_a_launch_that_passed_its_deadline_is_a_lost_reply_under_any_number(self) -> None:
        for number in (TIMED_OUT, 255):
            reply = timed_out_reply(subprocess.TimeoutExpired(["x"], 1.0), number)
            with self.subTest(number=number):
                self.assertTrue(admitted_launch.lost_reply(reply))
                self.assertTrue(admitted_launch.lost_reply(reply[0]))
                self.assertTrue(run_registry.lost_answer(reply[0]))
        self.assertFalse(admitted_launch.lost_reply((TIMED_OUT, "", "")))

    def test_the_record_takes_the_number_of_a_deadline_as_a_plain_exit_code(self) -> None:
        code, _, _ = timed_out_reply(subprocess.TimeoutExpired(["x"], 1.0), 255)
        found = run_minimal.evidence(exits={"exit code": code})
        self.assertEqual({"exit codes": {"exit code": 255}}, found)
        self.assertIs(int, type(found["exit codes"]["exit code"]))
        with self.assertRaises(ValueError):
            run_minimal.evidence(exits={"exit code": True})


class MemoryUsageReader(unittest.TestCase):
    """Part B, item 4: one reader of the memory column of ``docker stats`` (``{{.MemUsage}}``): a usage and a limit, each a figure and one binary unit of
    Docker's form, and nothing else. The used figure is given in MiB."""

    def test_control_a_usage_and_a_limit_give_the_used_mebibytes(self) -> None:
        for text, mib in (
            ("512MiB / 1GiB", 512.0),
            ("1.5GiB / 7.66GiB", 1536.0),
            ("2048KiB / 1GiB", 2.0),
            ("0B / 0B", 0.0),
            ("1TiB / 2TiB", 1048576.0),
        ):
            with self.subTest(text=text):
                self.assertEqual(mib, memory_usage(text))

    def test_any_other_text_gives_none(self) -> None:
        for text in (
            "512MiB",  # no limit
            "512MB / 1GB",  # a decimal unit: not Docker's binary form
            "512kB / 1GiB",
            "512 MiB / 1GiB",  # a space inside a figure
            " 512MiB / 1GiB",
            "512MiB / 1GiB ",
            "512MiB/1GiB",
            "512MiB / 1GiB\n",
            "--",
            "",
            ".5MiB / 1GiB",
            "5.MiB / 1GiB",
            "-1MiB / 1GiB",
            "1e3MiB / 1GiB",
            "NaNMiB / 1GiB",
            "\u0665MiB / 1GiB",  # a digit of another script, which ``float`` would take
            "1" * 40 + "MiB / 1GiB",
        ):
            with self.subTest(text=text):
                self.assertIsNone(memory_usage(text))

    def test_control_a_whole_listing_gives_each_row_s_used_mebibytes(self) -> None:
        self.assertEqual([512.0, 2.0], memory_rows(0, "512MiB / 1GiB\n2048KiB / 1GiB\n", ""))
        self.assertEqual([], memory_rows(0, "", ""))

    def test_a_listing_that_is_not_whole_gives_none(self) -> None:
        for label, code, out, err in (
            ("a row of another form", 0, "512MiB / 1GiB\n512MB / 1GB\n", ""),
            ("an empty row", 0, "512MiB / 1GiB\n\n", ""),
            ("a cut row", 0, "512MiB / 1GiB\n2048KiB / 1G", ""),
            ("padding", 0, "  512MiB / 1GiB\n", ""),
            ("a warning", 0, "512MiB / 1GiB\n", "WARNING\n"),
            ("a failed exit", 1, "512MiB / 1GiB\n", ""),
        ):
            with self.subTest(label):
                self.assertIsNone(memory_rows(code, out, err))


class TrailingStatus(unittest.TestCase):
    """Part B, item 1 (``secret_sinks.http``): curl writes the body and then, after a line break, the three digits of the status (``--write-out
    '\\n%{http_code}'``). The status is read only from a reply that exited 0 and ends with exactly that line."""

    def test_control_the_body_and_the_status_are_given_apart(self) -> None:
        self.assertEqual((200, '{"a": 1}'), trailing_status(0, '{"a": 1}\n200'))
        self.assertEqual((404, ""), trailing_status(0, "\n404"))
        self.assertEqual((200, "line one\nline two"), trailing_status(0, "line one\nline two\n200"))

    def test_any_other_reply_gives_none(self) -> None:
        for label, code, out in (
            ("a failed exit", 7, "\n000"),
            ("no line break before the status", 0, "200"),
            ("a status with a line break after it", 0, "body\n200\n"),
            ("two digits", 0, "body\n20"),
            ("four digits", 0, "body\n2000"),
            ("padding", 0, "body\n 200"),
            ("a sign", 0, "body\n+20"),
            ("a digit of another script", 0, "body\n\u0662\u0660\u0660"),
            ("bytes", 0, b"body\n200"),
        ):
            with self.subTest(label):
                self.assertIsNone(trailing_status(code, out))


class WholePort(unittest.TestCase):
    """``docker compose port`` through a layer that gives standard output alone (part B: the groups runner took the text after the last colon of a stripped
    reply, so any text with a colon and digits at its end was a port)."""

    def test_one_whole_address_line_gives_its_port(self) -> None:
        self.assertEqual(8080, whole_port(0, "0.0.0.0:8080\n"))

    def test_anything_else_is_no_port(self) -> None:
        for label, code, out in (
            ("a failed command", 1, "0.0.0.0:8080\n"),
            ("padding", 0, " 0.0.0.0:8080 \n"),
            ("no line break", 0, "0.0.0.0:8080"),
            ("a word before the colon", 0, "garbage:8080\n"),
            ("two lines", 0, "0.0.0.0:8080\n[::]:8080\n"),
            ("a port past 65535", 0, "0.0.0.0:70000\n"),
            ("not a text", 0, b"0.0.0.0:8080\n"),
        ):
            with self.subTest(label):
                self.assertIsNone(whole_port(code, out))


class WholeNumbers(unittest.TestCase):
    """A reply of one line in a fixed form of the runner's own script with whole numbers in it (part B: the Kafka storage read split a reply on any white
    space and took digits anywhere; the replay health answer was read after stripping the reply)."""

    def test_the_numbers_of_a_line_in_its_form(self) -> None:
        self.assertEqual((1, 2048, 8, 3), whole_numbers(0, "1 2048 8 3\n", "", "{} {} {} {}"))
        self.assertEqual((0,), whole_numbers(0, "health_answer=0\n", "", "health_answer={}"))

    def test_any_other_line_is_none(self) -> None:
        for label, code, out, form in (
            ("a failed command", 1, "1 2 3 4\n", "{} {} {} {}"),
            ("a trailing space", 0, "1 2 3 4 \n", "{} {} {} {}"),
            ("a tab between", 0, "1\t2 3 4\n", "{} {} {} {}"),
            ("a leading zero", 0, "01 2 3 4\n", "{} {} {} {}"),
            ("one number short", 0, "1 2 3\n", "{} {} {} {}"),
            ("a sign", 0, "-1 2 3 4\n", "{} {} {} {}"),
            ("a second line", 0, "health_answer=0\nhealth_answer=1\n", "health_answer={}"),
            ("padding", 0, " health_answer=0\n", "health_answer={}"),
            ("no line break", 0, "health_answer=0", "health_answer={}"),
            ("other digits", 0, "health_answer=\u0661\n", "health_answer={}"),
        ):
            with self.subTest(label):
                self.assertIsNone(whole_numbers(code, out, "", form))

    def test_a_form_with_no_number_or_a_line_break_is_refused(self) -> None:
        for form in ("health", "{}\n{}", ""):
            with self.subTest(form=form), self.assertRaises(ValueError):
                whole_numbers(0, "1\n", "", form)


MEMINFO = "MemTotal:       16384000 kB\nMemFree:         1024000 kB\nMemAvailable:    8192000 kB\nHugePages_Total:       0\n"


class MeminfoKib(unittest.TestCase):
    """One figure of ``/proc/meminfo`` (part B: the monitoring runner searched the reply for its line, so a second line of the same name or any text beside
    the listing passed)."""

    def test_a_figure_of_a_whole_listing(self) -> None:
        self.assertEqual(8192000, meminfo_kib(0, MEMINFO, "", "MemAvailable"))

    def test_anything_else_is_none(self) -> None:
        for label, code, out, field in (
            ("a failed read", 1, MEMINFO, "MemAvailable"),
            ("no such line", 0, MEMINFO, "SwapCached"),
            ("the line twice", 0, MEMINFO + "MemAvailable:    1 kB\n", "MemAvailable"),
            ("a figure with no unit", 0, MEMINFO, "HugePages_Total"),
            ("a line of another form", 0, MEMINFO + "warning: synthetic\n", "MemAvailable"),
            ("no line break at the end", 0, MEMINFO.removesuffix("\n"), "MemAvailable"),
            ("empty", 0, "", "MemAvailable"),
        ):
            with self.subTest(label):
                self.assertIsNone(meminfo_kib(code, out, "", field))


class ClockReading(unittest.TestCase):
    """``date +%s.%N`` (part B: the Dagster runner took the first line of a stripped reply)."""

    def test_one_whole_reading_to_microseconds(self) -> None:
        self.assertEqual(1765900800.123456, clock_reading(0, "1765900800.123456789\n", ""))
        self.assertEqual(1765900800.000001, clock_reading(0, "1765900800.000001999\n", ""))

    def test_anything_else_is_none(self) -> None:
        for label, code, out in (
            ("a failed read", 1, "1765900800.123456789\n"),
            ("a second line", 0, "1765900800.123456789\nwarning\n"),
            ("padding", 0, " 1765900800.123456789\n"),
            ("eight digits of nanoseconds", 0, "1765900800.12345678\n"),
            ("no line break", 0, "1765900800.123456789"),
            ("a leading zero", 0, "01765900800.123456789\n"),
        ):
            with self.subTest(label):
                self.assertIsNone(clock_reading(code, out, ""))


TOPIC = "replay_events"
# The number of the platform's one broker (``KAFKA_NODE_ID`` in ``compose/services/kafka.yml``).
BROKER = 1
SUMMARY = f"Topic: {TOPIC}\tTopicId: AbC-1_xAbC-1_xAbC-1_xA\tPartitionCount: 3\tReplicationFactor: 1\tConfigs: cleanup.policy=delete,retention.ms=604800000\n"


def partition(number: object, topic: str = TOPIC, *, leader: str = "1", replicas: str = "1", isr: str = "1", moved: str = "") -> str:
    """One partition row as ``kafka-topics`` of the pinned Kafka 4.4.0 writes it (``TopicCommand.PartitionDescription.printDescription``)."""
    return f"\tTopic: {topic}\tPartition: {number}\tLeader: {leader}\tReplicas: {replicas}\tIsr: {isr}{moved}\tElr: \tLastKnownElr: \n"


def moving(adding: str, removing: str) -> str:
    """The two fields of a partition that is being moved, which ``printDescription`` writes together."""
    return f"\tAdding Replicas: {adding}\tRemoving Replicas: {removing}"


def described(factor: int, *rows: str) -> str:
    """The description of a topic with the replication factor ``factor`` and ``rows``."""
    return SUMMARY.replace("PartitionCount: 3", f"PartitionCount: {len(rows)}").replace("ReplicationFactor: 1", f"ReplicationFactor: {factor}") + "".join(rows)


ROWS = partition(0) + partition(1) + partition(2)
# The whole reply of a Kafka 4.4.0 broker for a topic with a list as the value of one setting (``cleanup.policy=compact,delete``).
REAL_NAME = "probe_one"
REAL = (
    "Topic: probe_one\tTopicId: Eq7SlJClQZS8zhT6N5IINg\tPartitionCount: 2\tReplicationFactor: 1"
    "\tConfigs: min.insync.replicas=1,cleanup.policy=compact,delete,retention.ms=3600000\n"
    "\tTopic: probe_one\tPartition: 0\tLeader: 1\tReplicas: 1\tIsr: 1\tElr: \tLastKnownElr: \n"
    "\tTopic: probe_one\tPartition: 1\tLeader: 1\tReplicas: 1\tIsr: 1\tElr: \tLastKnownElr: \n"
)
# A diagnostic of the pinned Kafka 4.4.0 on standard error, with its stack trace (``TopicCommand.printException``).
MISSING_LOG = (
    f"[2026-12-22 10:00:00,123] ERROR java.lang.IllegalArgumentException: Topic '{TOPIC}' does not exist as expected\n"
    "\tat org.apache.kafka.tools.TopicCommand.ensureTopicExists(TopicCommand.java:218)\n"
    "\tat org.apache.kafka.tools.TopicCommand$TopicService.describeTopic(TopicCommand.java:545)\n"
    " (org.apache.kafka.tools.TopicCommand)\n"
)


class TopicSummary(unittest.TestCase):
    """``kafka-topics --describe`` of one topic. Part B: the Kafka runner searched the reply for a summary line anywhere. Round 2, T4: the reader took the
    summary of another topic and two identical cut partition rows. Round 3: it took a partition with no replica, a leader that is none of the replicas, an
    empty setting and a description beside a diagnostic."""

    def test_the_count_and_settings_of_the_asked_topic(self) -> None:
        self.assertEqual((3, {"cleanup.policy": "delete", "retention.ms": "604800000"}), topic_summary(0, SUMMARY + ROWS, "", TOPIC, BROKER))
        one = SUMMARY.replace("PartitionCount: 3", "PartitionCount: 1").replace("cleanup.policy=delete,retention.ms=604800000", "")
        self.assertEqual((1, {}), topic_summary(0, one + partition(0), "", TOPIC, BROKER))

    def test_a_topic_id_ends_in_one_of_the_characters_that_16_bytes_can_end_in(self) -> None:
        """Round 5, finding 4: 16 bytes in base64url are 21 characters and one that carries two bits."""
        whole = SUMMARY + ROWS
        for last in "AQgw":
            with self.subTest(last=last):
                self.assertIsNotNone(topic_summary(0, whole.replace("AbC-1_xAbC-1_xAbC-1_xA", f"AbC-1_xAbC-1_xAbC-1_x{last}"), "", TOPIC, BROKER))
        for last in "BPRfhvx9-_":
            with self.subTest(last=last):
                self.assertIsNone(topic_summary(0, whole.replace("AbC-1_xAbC-1_xAbC-1_xA", f"AbC-1_xAbC-1_xAbC-1_x{last}"), "", TOPIC, BROKER))

    def test_every_form_of_a_whole_partition_row_is_read(self) -> None:
        """The two texts of the eligible leaders, each on every row."""
        rows = ROWS.replace("\tElr: \tLastKnownElr: ", "\tElr: N/A\tLastKnownElr: N/A")
        self.assertIsNotNone(topic_summary(0, SUMMARY + ROWS, "", TOPIC, BROKER))
        self.assertIsNotNone(topic_summary(0, SUMMARY + rows, "", TOPIC, BROKER))

    def test_each_partition_has_the_replicas_of_the_factor(self) -> None:
        two = partition(0, replicas="1,2", isr="2,1")
        self.assertIsNotNone(topic_summary(0, described(1, partition(0), partition(1)), "", TOPIC, BROKER))
        for label, factor, row in (
            ("no replica", 1, partition(1, leader="none", replicas="", isr="")),
            ("no replica and a leader", 1, partition(1, replicas="")),
            ("no replica and no factor", 0, partition(1, leader="none", replicas="", isr="")),
            ("a replica too few", 2, partition(1)),
            ("a replica too many", 1, partition(1, replicas="1,2")),
            ("a replica twice", 2, partition(1, replicas="1,1")),
            ("a replica twice that counts once", 1, partition(1, replicas="1,1")),
            ("a replica with a leading zero", 2, partition(1, replicas="1,01")),
        ):
            first = partition(0, leader="none", replicas="", isr="") if factor == 0 else two if factor == 2 else partition(0)
            for position, rows in (
                ("second", (first, row)),
                ("first", (row.replace("Partition: 1", "Partition: 0"), first.replace("Partition: 0", "Partition: 1"))),
                ("only", (row.replace("Partition: 1", "Partition: 0"),)),
            ):
                with self.subTest(label, position=position):
                    self.assertIsNone(topic_summary(0, described(factor, *rows), "", TOPIC, BROKER))

    def test_the_leader_and_the_replicas_in_sync_are_replicas(self) -> None:
        for label, row in (
            ("a leader that is no replica", partition(0, leader="2")),
            ("a leader whose number a replica starts with", partition(0, leader="1", replicas="11", isr="11")),
            ("a replica in sync that is no replica", partition(0, isr="2")),
            ("a replica in sync beside one that is no replica", partition(0, isr="1,2")),
            ("a replica in sync twice", partition(0, isr="1,1")),
        ):
            with self.subTest(label):
                self.assertIsNone(topic_summary(0, described(1, row), "", TOPIC, BROKER))

    def test_a_move_that_names_no_replica_of_the_partition_is_none(self) -> None:
        whole = partition(0, replicas="2,1", moved=moving("2", "1"))
        for label, factor, rows in (
            ("only the added replicas", 1, (whole.replace("\tRemoving Replicas: 1", ""),)),
            ("only the removed replicas", 1, (whole.replace("\tAdding Replicas: 2", ""),)),
            ("a move of nothing", 1, (partition(0, moved=moving("", "")),)),
            ("an added replica that is no replica", 1, (partition(0, replicas="2,1", moved=moving("2,3", "1")),)),
            ("an added replica that is no replica and counts as one", 1, (partition(0, replicas="2,1", moved=moving("3", "")),)),
            ("a removed replica that is no replica", 1, (partition(0, replicas="2,1", moved=moving("2", "3")),)),
            ("a replica added and removed", 1, (partition(0, replicas="2,1", moved=moving("2", "1,2")),)),
            ("a replica added twice", 1, (partition(0, replicas="1,2,3", moved=moving("2,2", "")),)),
            ("a replica added twice that counts once", 1, (partition(0, replicas="1,2", moved=moving("2,2", "")),)),
            ("a replica removed twice", 2, (partition(0, replicas="1,2", moved=moving("", "2,2")),)),
            ("a factor that counts the added replica", 2, (whole,)),
            ("a later move to another number of replicas", 1, (partition(0), partition(1, replicas="1,2,3", moved=moving("3", "")))),
            ("a settled partition of neither number", 1, (whole, partition(1, replicas="1,2"))),
        ):
            with self.subTest(label):
                self.assertIsNone(topic_summary(0, described(factor, *rows), "", TOPIC, BROKER))

    def test_a_partition_with_no_replica_is_no_description(self) -> None:
        """Round 4, finding 3: a move that takes the only replica away let a second partition with no replica pass."""
        removed = partition(0, moved=moving("", "1"))
        empty = partition(1, leader="none", replicas="", isr="")
        for label, rows in (
            ("beside a move to no replica", (removed, empty)),
            ("beside a settled partition", (partition(0), empty)),
            ("a move alone", (removed,)),
        ):
            with self.subTest(label):
                self.assertIsNone(topic_summary(0, described(1, *rows), "", TOPIC, BROKER))

    def test_a_partition_that_moves_or_has_no_leader_is_no_description(self) -> None:
        """Round 4: the reader is for the platform's one broker, where no partition moves and each has that broker as its leader and its one replica."""
        for label, factor, rows in (
            ("a move to another broker", 1, (partition(0, replicas="2,1", moved=moving("2", "1")), partition(1))),
            ("a later partition moves", 1, (partition(0), partition(1, replicas="2,1", moved=moving("2", "1")))),
            ("a replica is added", 1, (partition(0, replicas="1,2", moved=moving("2", "")), partition(1))),
            ("a replica is removed", 2, (partition(0, replicas="1,2", moved=moving("", "2")), partition(1, replicas="1,2"))),
            ("no leader", 1, (partition(0, leader="none"), partition(1))),
            ("no replica in sync", 1, (partition(0, isr=""), partition(1))),
            ("another broker", 1, (partition(0, leader="2", replicas="2", isr="2"), partition(1))),
            ("another broker on every row", 1, tuple(partition(number, leader="2", replicas="2", isr="2") for number in (0, 1))),
            ("two replicas", 2, (partition(0, replicas="1,2", isr="2,1"), partition(1, leader="2", replicas="2,1", isr="2"))),
            ("eligible leaders", 1, (partition(0).replace("Elr: \tLastKnownElr: ", "Elr: 2,3\tLastKnownElr: 4"), partition(1))),
            ("eligible leaders of two forms", 1, (partition(0).replace("Elr: \tLastKnownElr: ", "Elr: N/A\tLastKnownElr: N/A"), partition(1))),
        ):
            with self.subTest(label):
                self.assertIsNone(topic_summary(0, described(factor, *rows), "", TOPIC, BROKER))

    def test_a_setting_whose_value_is_a_list_is_read(self) -> None:
        """A comma starts a new setting only before a name and ``=``: the live broker prints ``cleanup.policy=compact,delete`` beside other settings."""
        settings = {"min.insync.replicas": "1", "cleanup.policy": "compact,delete", "retention.ms": "3600000"}
        self.assertEqual((2, settings), topic_summary(0, REAL, "", REAL_NAME, BROKER))
        three = REAL.replace("compact,delete", "compact,delete,none")
        self.assertEqual((2, {**settings, "cleanup.policy": "compact,delete,none"}), topic_summary(0, three, "", REAL_NAME, BROKER))
        last = REAL.replace("compact,delete,retention.ms=3600000", "compact,delete")
        self.assertEqual((2, {"min.insync.replicas": "1", "cleanup.policy": "compact,delete"}), topic_summary(0, last, "", REAL_NAME, BROKER))

    def test_a_setting_with_no_value_and_a_setting_twice_are_no_description(self) -> None:
        settings = "min.insync.replicas=1,cleanup.policy=compact,delete,retention.ms=3600000"
        for label, text in (
            ("no value", "other="),
            ("no value before another setting", "other=,a=b"),
            ("no value after another setting", "a=b,other="),
            ("a name twice", "a=b,a=c"),
            ("a name twice with one value", "a=b,a=b"),
            ("a name twice around a list", "a=b,c,d=e,a=f"),
            ("an empty item in a list", "cleanup.policy=compact,,delete"),
            ("an empty first item in a list", "cleanup.policy=,compact"),
            ("an empty last item in a list", "cleanup.policy=compact,"),
            ("an empty last item before another setting", "cleanup.policy=compact,,retention.ms=1"),
            ("an item before the first setting", "delete,cleanup.policy=compact"),
            ("a setting that lost its value after another one", "cleanup.policy=delete,retention.ms"),
            ("a second = in a setting", "a=b=c"),
            ("a space in a value", "a=b c"),
            ("a space after a comma", "a=b, c=d"),
        ):
            with self.subTest(label):
                self.assertIsNone(topic_summary(0, REAL.replace(settings, text), "", REAL_NAME, BROKER))

    def test_partitions_out_of_order_and_a_topic_id_of_another_length_are_none(self) -> None:
        self.assertIsNone(topic_summary(0, described(1, partition(1), partition(0)), "", TOPIC, BROKER))
        for topic_id in ("AbC", "Eq7SlJClQZS8zhT6N5IIN", "Eq7SlJClQZS8zhT6N5IINgg", "Eq7SlJClQZS8zhT6N5II+g"):
            with self.subTest(topic_id=topic_id):
                self.assertIsNone(topic_summary(0, REAL.replace("Eq7SlJClQZS8zhT6N5IINg", topic_id), "", REAL_NAME, BROKER))

    def test_a_count_that_the_rows_do_not_have_builds_no_text(self) -> None:
        """The count is a number of the reply: a text of that many rows is built only when the reply has as many lines."""
        with mock.patch.object(tool_reply, "partition_line", side_effect=RuntimeError("a text was built")):
            self.assertIsNone(topic_summary(0, SUMMARY + partition(0) + partition(1), "", TOPIC, BROKER))
            self.assertIsNone(topic_summary(0, SUMMARY.replace("PartitionCount: 3", "PartitionCount: 9"), "", TOPIC, BROKER))

    def test_an_empty_setting_is_none(self) -> None:
        settings = "cleanup.policy=delete,retention.ms=604800000"
        for label, text in (
            ("between two settings", settings.replace(",", ",,")),
            ("before the first", f",{settings}"),
            ("after the last", f"{settings},"),
            ("alone", ","),
        ):
            with self.subTest(label):
                self.assertIsNone(topic_summary(0, (SUMMARY + ROWS).replace(settings, text), "", TOPIC, BROKER))

    def test_a_description_beside_a_diagnostic_is_none(self) -> None:
        for err in ("[2026-12-22 10:00:00,123] WARN synthetic (org.apache.kafka.clients.NetworkClient)\n", "synthetic", "\n", MISSING_LOG):
            with self.subTest(err=err[:30]):
                self.assertIsNone(topic_summary(0, SUMMARY + ROWS, err, TOPIC, BROKER))

    def test_anything_else_is_none(self) -> None:
        whole = SUMMARY + ROWS
        for label, code, out in (
            ("a failed command", 1, whole),
            ("two summaries", 0, SUMMARY + whole),
            ("no summary", 0, ROWS),
            ("a summary with no partition row", 0, SUMMARY),
            ("a line of another form", 0, whole + "WARN synthetic\n"),
            ("a setting with no value", 0, whole.replace("retention.ms=604800000", "retention.ms")),
            ("a setting with no name", 0, whole.replace("retention.ms=604800000", "=604800000")),
            ("a setting twice", 0, whole.replace("retention.ms=604800000", "cleanup.policy=compact")),
            ("no line break", 0, whole.removesuffix("\n")),
            ("a count of zero", 0, whole.replace("PartitionCount: 3", "PartitionCount: 0")),
            ("a count of zero and no partition row", 0, SUMMARY.replace("PartitionCount: 3", "PartitionCount: 0")),
            ("another topic's whole description", 0, whole.replace(TOPIC, "other")),
            ("a topic whose name the asked one starts", 0, whole.replace(TOPIC, f"{TOPIC}_2")),
            ("another topic's summary", 0, SUMMARY.replace(TOPIC, "other") + ROWS),
            ("another topic's partition row", 0, SUMMARY + partition(0) + partition(1) + partition(2, "other")),
            ("a partition twice", 0, SUMMARY + partition(0) + partition(1) + partition(1)),
            ("a partition more than once beside the whole list", 0, whole + partition(1)),
            ("a partition missing", 0, SUMMARY + partition(0) + partition(2)),
            ("a partition past the count", 0, SUMMARY + partition(0) + partition(1) + partition(3)),
            ("a leading zero", 0, SUMMARY + partition(0) + partition("01") + partition(2)),
            ("two identical cut rows", 0, SUMMARY + f"\tTopic: {TOPIC}\tPartition: 0\n" * 2),
            ("a row cut after its replicas", 0, SUMMARY + partition(0) + partition(1) + partition(2).split("\tIsr")[0] + "\n"),
            ("a row cut before its last field", 0, SUMMARY + partition(0) + partition(1) + partition(2).split("\tLastKnownElr")[0] + "\n"),
            ("a row before the summary", 0, partition(0) + SUMMARY + partition(1) + partition(2)),
        ):
            with self.subTest(label):
                self.assertIsNone(topic_summary(code, out, "", TOPIC, BROKER))

    def test_the_asked_name_is_text_and_never_a_pattern(self) -> None:
        self.assertIsNone(topic_summary(0, (SUMMARY + ROWS).replace(TOPIC, "axb"), "", "a.b", BROKER))
        self.assertIsNone(topic_summary(0, SUMMARY.replace(TOPIC, "axb") + ROWS.replace(TOPIC, "a.b"), "", "a.b", BROKER))
        self.assertIsNotNone(topic_summary(0, (SUMMARY + ROWS).replace(TOPIC, "a.b"), "", "a.b", BROKER))
        with self.assertRaises(ValueError):
            topic_summary(0, SUMMARY + ROWS, "", "", BROKER)


class BothStreams(unittest.TestCase):
    """Round 3: a reader that judges a whole reply takes both streams, so a diagnostic beside a whole line makes the line no answer."""

    def test_a_diagnostic_beside_a_whole_reading_is_no_reading(self) -> None:
        self.assertIsNone(whole_numbers(0, "1 2\n", "warning: synthetic\n", "{} {}"))
        self.assertIsNone(meminfo_kib(0, MEMINFO, "warning: synthetic\n", "MemAvailable"))
        self.assertIsNone(clock_reading(0, "1765900800.123456789\n", "warning: synthetic\n"))


class WholeRows(unittest.TestCase):
    """Round 3: a blank line of a listing was dropped before the rows were judged. Round 4: a last line with no line break, and a listing of a failed read,
    were handed to the caller as rows."""

    ROW = re.compile(r"[a-z]")

    def test_each_whole_line_of_the_form_is_a_row(self) -> None:
        for text, rows in (("", []), ("a\n", ["a"]), ("a\nb\n", ["a", "b"]), ("a\na\n", ["a", "a"])):
            with self.subTest(text=text):
                found = whole_rows(0, text, self.ROW)
                self.assertEqual(rows, None if found is None else [row.group(0) for row in found])

    def test_a_listing_with_one_line_that_is_not_whole_has_no_rows(self) -> None:
        for code, text in (
            (0, "a\nb"),
            (0, "a\n\nb\n"),
            (0, "a\n\n"),
            (0, "\n"),
            (0, "a\r\n"),
            (0, "a \n"),
            (0, "a\nbb\n"),
            (0, b"a\n"),
            (0, None),
            (1, "a\n"),
            (1, ""),
        ):
            with self.subTest(code=code, text=text):
                self.assertIsNone(whole_rows(code, text, self.ROW))

    def test_the_one_container_is_one_whole_full_id(self) -> None:
        full = "0a" * 32
        self.assertEqual(full, one_container(0, f"{full}\n"))
        for code, text in ((1, f"{full}\n"), (0, full), (0, f"{full}\n{full}\n"), (0, f"{full[1:]}\n"), (0, f"{full}0\n"), (0, f"{full.upper()}\n"), (0, "")):
            with self.subTest(code=code, text=text[-4:]):
                self.assertEqual("", one_container(code, text))


class ListeningSockets(unittest.TestCase):
    """The two socket tables of a container, as Linux writes them. Round 5: a table whose rows end after the state was read as a whole one."""

    QUEUES = "st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode"
    HEAD = f"{'  sl  local_address rem_address   ' + QUEUES:<149}\n"
    HEAD_V6 = f"  sl  local_address                         remote_address                        {QUEUES}\n"
    LISTENS = "   0: 00000000:2384 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 6697 1 0000000000000000 100 0 0 10 0"
    WAITS = "   1: 010012AC:D506 010012AC:C350 06 00000000:00000000 03:00000492 00000000     0        0 0 3 0000000000000000"
    OPEN = "   2: 0100007F:2384 0100007F:C350 01 00000000:00000000 02:000009F5 00000000   992        0 3035832 2 0000000000000000 28 4 32 10 -1"
    ZERO = "0" * 32
    LISTENS_V6 = f"   0: {ZERO}:2386 {ZERO}:0000 0A 00000000:00000000 00:00000000 00000000     0        0 9416 1 0000000000000000 100 0 0 10 5\n"

    def table(self, *rows: str) -> str:
        return self.HEAD + "".join(f"{row:<149}\n" for row in rows)

    def test_the_whole_tables_give_the_listening_sockets(self) -> None:
        text = self.table(self.LISTENS, self.WAITS, self.OPEN) + self.HEAD_V6 + self.LISTENS_V6
        self.assertEqual([("00000000", 0x2384), (self.ZERO, 0x2386)], listening_sockets(0, text, ""))
        self.assertEqual([], listening_sockets(0, self.HEAD + self.HEAD_V6, ""))
        handshake = "   0: 010012AC:2384 010012AC:C350 03 00000000:00000000 01:00000063 00000001     0        0 0 0 0000000000000000"
        closing = self.WAITS.replace(" 06 ", " 05 ")
        self.assertEqual([], listening_sockets(0, self.table(handshake, closing, self.OPEN) + self.HEAD_V6, ""))
        queued = self.table(self.LISTENS.replace(":00000000 00:", ":00000003 00:").replace("     0        0 6697", " 4294967295        0 6697"))
        self.assertEqual([("00000000", 0x2384)], listening_sockets(0, queued + self.HEAD_V6, ""))

    def test_tables_that_are_not_whole_give_none(self) -> None:
        first, second = self.table(self.LISTENS), self.HEAD_V6 + self.LISTENS_V6
        fields = self.LISTENS.split()
        cases = {f"a row cut after field {count}": self.HEAD + f"{'   ' + ' '.join(fields[:count]):<149}\n" + second for count in range(1, len(fields))} | {
            "a row that ends after the state and a space": self.HEAD + "   0: 00000000:2384 00000000:0000 0A \n" + second,
            "a row without its padding": self.HEAD + self.LISTENS + "\n" + second,
            "a row with more padding": self.HEAD + f"{self.LISTENS:<150}\n" + second,
            "a listening row without its last figures": self.HEAD + f"{self.LISTENS.removesuffix(' 100 0 0 10 0'):<149}\n" + second,
            "a row without its number": self.HEAD + f"{self.LISTENS.removeprefix('   0: '):<149}\n" + second,
            "a longer address": self.HEAD + f"{self.LISTENS.replace('00000000:2384', '000000000:2384'):<149}\n" + second,
            "a listening row with a peer": self.table(self.LISTENS.replace(" 00000000:0000 ", " 0100007F:C350 ")) + second,
            "a listening row with a peer's address": self.table(self.LISTENS.replace(" 00000000:0000 ", " 0100007F:0000 ")) + second,
            "a listening row with a peer's port": self.table(self.LISTENS.replace(" 00000000:0000 ", " 00000000:C350 ")) + second,
            "a listening row at port 0": self.table(self.LISTENS.replace(":2384", ":0000")) + second,
            "a listening row that sends": self.table(self.LISTENS.replace("0A 00000000:", "0A 00000001:")) + second,
            "a listening row with a timer": self.table(self.LISTENS.replace(" 00:00000000 ", " 02:00000492 ")) + second,
            "a listening row with a timer that no kernel has": self.table(self.LISTENS.replace(" 00:00000000 ", " FF:00000000 ")) + second,
            "an open row with a timer that no kernel has": self.table(self.OPEN.replace("   2:", "   0:").replace("02:", "05:")) + second,
            "a socket without a timer and with time left": self.table(self.OPEN.replace("   2:", "   0:").replace(" 02:", " 00:")) + second,
            "an ended connection with figures": self.table(self.OPEN.replace("   2:", "   0:").replace(" 01 ", " 06 ")) + second,
            "an ended connection of a user": self.table(self.WAITS.replace("   1:", "   0:").replace("     0        0 0 3", "   992        0 0 3")) + second,
            "an open connection without its figures": self.table(self.OPEN.replace("   2:", "   0:").removesuffix(" 28 4 32 10 -1")) + second,
            "an inode that no kernel has": self.table(self.LISTENS.replace(" 6697 ", f" {'7' * 21} ")) + second,
            "a user number that no kernel has": self.table(self.LISTENS.replace("     0        0 6697", " 4294967296        0 6697")) + second,
            "a figure too many": self.HEAD + f"{self.LISTENS + ' 7':<149}\n" + second,
            "no header": first.removeprefix(self.HEAD) + second,
            "no second table": first,
            "no second header": first + self.LISTENS_V6,
            "the second table alone": second,
            "the second table twice": first + second + second,
            "the tables the other way round": second + first,
            "a row that is missing before another": self.table(self.OPEN.replace("   2:", "   1:")) + second,
            "a row twice": self.table(self.LISTENS, self.LISTENS) + second,
            "an address of the second table in the first": self.table(self.LISTENS_V6.removesuffix("\n")) + second,
            "an address of the first table in the second": first + self.HEAD_V6 + self.LISTENS + "\n",
            "padding in the second table": first + self.HEAD_V6 + self.LISTENS_V6.replace("\n", " \n"),
            "a blank line": first + "\n" + second,
            "a cut last line": (first + second).removesuffix("\n"),
            "nothing": "",
        }
        self.assertIsNotNone(listening_sockets(0, first + second, ""))
        for label, text in cases.items():
            with self.subTest(label):
                self.assertIsNone(listening_sockets(0, text, ""))
        for code, out, err in ((1, first + second, ""), (0, first + second, "cat: a line\n"), (0, None, "")):
            with self.subTest(code=code, err=err):
                self.assertIsNone(listening_sockets(code, out, err))


class Keyed(unittest.TestCase):
    """Round 4: a dictionary of rows kept the last of two rows of one key, so a verdict was taken on a listing that had lost a row."""

    def test_the_pairs_are_a_dictionary_only_when_each_key_is_there_once(self) -> None:
        self.assertEqual({}, keyed([]))
        self.assertEqual({"a": 1, "b": 1}, keyed(iter([("a", 1), ("b", 1)])))
        for pairs in ([("a", 1), ("a", 2)], [("a", 1), ("a", 1)], [("a", 1), ("b", 1), ("a", 1)]):
            with self.subTest(pairs=pairs):
                self.assertIsNone(keyed(pairs))


class ModuleShape(unittest.TestCase):
    def test_the_module_names_the_five_readers(self) -> None:
        names: list[Callable[..., object]] = [
            recap,
            recap_line,
            probe_number,
            numbered_reply,
            launch_arguments,
            launch_words,
            whole_number,
            whole_line,
            published_port,
            timed,
            own_reply,
            own_lines,
            timed_out_reply,
            kept_text,
            passed_deadline,
            own_failure,
            memory_usage,
            memory_rows,
            trailing_status,
            whole_port,
            whole_numbers,
            meminfo_kib,
            clock_reading,
            topic_summary,
            whole_rows,
            one_container,
            keyed,
            listening_sockets,
            partition_line,
        ]
        self.assertTrue(all(callable(item) for item in names))
        self.assertTrue(callable(Evidence))


if __name__ == "__main__":
    unittest.main()

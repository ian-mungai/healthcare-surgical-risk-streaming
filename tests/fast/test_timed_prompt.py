"""The hidden prompt that the Tailscale join reads its key from (``scripts.infra.external_intake.timed_prompt_source``), on a pseudo-terminal.

The key is asked for only after the join said it is ready, and one deadline from that line covers the answer. Failure modes covered:

- A prompt that nobody answers holds the session past the deadline, or leaves its read running after it returned: a later line typed on the terminal is
  taken by a read that nobody waits for.
- The terminal is left with the echo off after a timeout, a cancel or an error, so what is typed next is not shown.
- The typing is shown while the prompt reads, or the answer is not the typed line.
- A line that is not UTF-8 is taken as text.
"""

from __future__ import annotations

import os
import pty
import select
import termios
import threading
import time
import unittest
from types import SimpleNamespace
from unittest import mock

from scripts.infra import external_intake
from scripts.process import Deadline

KEY = "tskey-auth-" + "MarkerKeyThatMustNotLeak01-abcdefghijklmnopqrstuvwxyz0123"
ITEM = SimpleNamespace(name="tailscale_auth_key")


class TimedPromptTest(unittest.TestCase):
    def setUp(self) -> None:
        # When each prompt that was asked from a thread ended.
        self.ended: list[float] = []
        self.master, self.slave = pty.openpty()
        self.addCleanup(os.close, self.master)
        self.addCleanup(os.close, self.slave)
        self.source = external_intake.timed_prompt_source(open_terminal=self.open_read_only, show=self.show)

    def open_read_only(self) -> int:
        return os.open(os.ttyname(self.slave), os.O_RDONLY | os.O_NOCTTY)

    def show(self, text: str) -> None:
        os.write(self.slave, text.encode())

    def echo_on(self) -> bool:
        return bool(termios.tcgetattr(self.slave)[3] & termios.ECHO)

    def shown(self, wanted: bytes, seconds: float = 5) -> bytes:
        """What the prompt wrote to the terminal, read until ``wanted`` is in it."""
        seen = b""
        end = time.monotonic() + seconds
        while wanted not in seen and time.monotonic() < end:
            if select.select([self.master], [], [], 0.05)[0]:
                seen += os.read(self.master, 1024)
        return seen

    def ask_in_thread(self, deadline: Deadline) -> tuple[threading.Thread, dict[str, object]]:
        outcome: dict[str, object] = {}

        def run() -> None:
            try:
                outcome["value"] = self.source(ITEM, deadline)
            except external_intake.IntakeError as error:
                outcome["error"] = str(error)
            finally:
                self.ended.append(time.monotonic())

        worker = threading.Thread(target=run, daemon=True)
        worker.start()
        # Also after a failed check, the prompt is ended before the terminal is closed.
        self.addCleanup(worker.join, 5)
        self.addCleanup(deadline.end)
        return worker, outcome

    def test_a_line_typed_in_time_is_the_answer_and_was_not_shown_and_the_echo_is_back_on_after(self) -> None:
        self.assertTrue(self.echo_on())
        worker, outcome = self.ask_in_thread(Deadline(time.monotonic() + 10))
        self.assertIn(b"tailscale_auth_key", self.shown(b"(hidden"))
        self.assertFalse(self.echo_on(), "the echo is off while the prompt reads")
        os.write(self.master, f"{KEY}\n".encode())
        worker.join(5)
        self.assertEqual({"value": KEY}, outcome)
        self.assertTrue(self.echo_on())
        self.assertNotIn(KEY.encode(), self.shown(b"\n", 0.3))

    def test_a_prompt_that_nobody_answers_ends_at_the_deadline_with_the_echo_restored_and_reads_nothing_after(self) -> None:
        # A prompt that missed its deadline would wait for ever, so it is asked from a thread whose wait is bounded. Its 2 seconds begin at its first wait
        # for typing, so the start of the thread and the preparing of the terminal are no part of them.
        deadline = Deadline(time.monotonic() + 300)
        waited: list[float] = []

        def noted(readers: list[int], writers: list[int], errors: list[int], limit: float) -> tuple[list[int], list[int], list[int]]:
            if not waited:
                waited.append(time.monotonic())
                deadline.at = waited[0] + 2
            return select.select(readers, writers, errors, limit)

        with mock.patch.object(external_intake, "select", SimpleNamespace(select=noted)):
            worker, outcome = self.ask_in_thread(deadline)
            worker.join(60)
        self.assertFalse(worker.is_alive(), "the prompt did not end at its deadline")
        self.assertTrue(waited, "the prompt never waited for typing")
        self.assertEqual({"error": external_intake.MESSAGES["no_answer_in_time"].format(name=ITEM.name)}, outcome)
        self.assertGreaterEqual(self.ended[0], deadline.at)
        # A prompt that waited twice its time would end 2 seconds after the deadline.
        self.assertLess(self.ended[0] - deadline.at, 1.5, "the prompt outlasted its deadline")
        self.assertTrue(self.echo_on(), "the terminal's saved settings are back")
        os.write(self.master, b"typed later\n")
        self.assertTrue(select.select([self.slave], [], [], 2)[0])
        self.assertEqual(b"typed later\n", os.read(self.slave, 100), "no read is left that takes a later line")

    def test_a_deadline_ended_from_another_thread_ends_the_prompt_at_once_with_the_echo_restored(self) -> None:
        deadline = Deadline(time.monotonic() + 300)
        reading = threading.Event()
        limits: list[float] = []

        def noted(readers: list[int], writers: list[int], errors: list[int], limit: float) -> tuple[list[int], list[int], list[int]]:
            limits.append(limit)
            reading.set()
            return select.select(readers, writers, errors, limit)

        with mock.patch.object(external_intake, "select", SimpleNamespace(select=noted)):
            worker, outcome = self.ask_in_thread(deadline)
            # The deadline is ended only once the prompt is in its wait for typing.
            self.assertTrue(reading.wait(60), "the prompt did not begin to wait for typing")
            ending = time.monotonic()
            deadline.end()
            worker.join(60)
        self.assertFalse(worker.is_alive(), "ending the deadline did not end the prompt")
        self.assertEqual({"error": external_intake.MESSAGES["no_answer_in_time"].format(name=ITEM.name)}, outcome)
        # The prompt looks at its deadline every 0.05 seconds, so an ended one ends it at once.
        self.assertLessEqual(max(limits), 0.05)
        self.assertLess(self.ended[0] - ending, 1, "the prompt did not end at once")
        self.assertTrue(self.echo_on())

    def test_a_line_that_is_not_utf8_or_is_empty_is_refused_with_the_echo_restored(self) -> None:
        for label, typed, code in (("not UTF-8", b"tskey-auth-\xff\n", "answer_not_text"), ("empty", b"\n", "no_answer")):
            with self.subTest(label=label):
                worker, outcome = self.ask_in_thread(Deadline(time.monotonic() + 10))
                self.shown(b"(hidden")
                os.write(self.master, typed)
                worker.join(5)
                self.assertEqual({"error": external_intake.MESSAGES[code].format(name=ITEM.name)}, outcome)
                self.assertTrue(self.echo_on())

    def test_a_terminal_that_cannot_be_opened_is_refused_before_anything_is_read(self) -> None:
        def no_terminal() -> int:
            raise OSError("no terminal")

        source = external_intake.timed_prompt_source(open_terminal=no_terminal, show=self.show)
        with self.assertRaises(external_intake.IntakeError) as caught:
            source(ITEM, Deadline(time.monotonic() + 10))
        self.assertEqual(external_intake.MESSAGES["no_terminal_to_ask"].format(name=ITEM.name), str(caught.exception))


if __name__ == "__main__":
    unittest.main()

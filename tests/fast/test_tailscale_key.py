"""The launcher's join of a machine that is reached by address: what it reads, what it refuses and what it sends, for each state the machine can be in.

The machine and the source are stand-ins that record their calls in one shared list, so the tests can check the order. The key is a synthetic marker in the form
of the check, and each case looks for it in every message and in every argument of the SSH command.
"""

from __future__ import annotations

import json
import re
import shlex
import tempfile
import threading
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.infra import external_intake, tailscale_key
from scripts.process import Deadline
from scripts.project_config import ROOT

KEY = "tskey-auth-" + "MarkerKeyThatMustNotLeak01-abcdefghijklmnopqrstuvwxyz0123"
NAME = "platform-dev"
TAG = "tag:surgical-host"
VERSION = tailscale_key.CLIENT_VERSION
UNKNOWN_MARKER = "ZzUnknownValueMarker"
LIST = (ROOT / "compose" / "external_secrets.txt").read_text()
SCRIPT_TEXT = (ROOT / "scripts" / "infra" / "tailscale_join.sh").read_text()
CLEAN_SHELL = ["sudo", "-n", "-u", "root", "/usr/bin/env", "-i", "PATH=/usr/sbin:/usr/bin:/sbin:/bin", "LC_ALL=C", "/bin/bash", "--noprofile", "--norc", "-c"]
ARGUMENTS = ["tailscale_join", NAME, TAG, VERSION, "/run"]


def status(state: str = "Running", *, tags: list[str] | None = None, host_name: str = NAME) -> str:
    own: dict[str, object] = {"HostName": host_name}
    if tags is not None:
        own["Tags"] = tags
    return json.dumps({"BackendState": state, "Self": own})


def wire(reply: tuple[int, str]) -> tuple[int, bytes]:
    """A reply as the bytes on the wire: a lone surrogate in the text stands for the byte that is not UTF-8."""
    return reply[0], reply[1].encode("utf-8", "surrogateescape")


class Machine:
    """The machine's side: it answers each mode of the privileged join command (probe, status from a list of states in order, version, folder) and the join.

    Every command must be the one privileged form: sudo as root, the clean shell, the join script's text, its arguments and a mode. The join is one session:
    the machine says it is ready (unless ``refused_join`` is its answer instead), and only then does the launcher read the key and send it."""

    def __init__(
        self,
        *states: tuple[int, str],
        send: tuple[int, str] = (0, "joined\n"),
        probe: tuple[int, str] = (0, "ready\n"),
        version: tuple[int, str] = (0, "none\n"),
        folder: tuple[int, str] = (0, "absent\n"),
        refused_join: tuple[int, str] | None = None,
        key_deadline: bool = False,
        events: list[str] | None = None,
    ) -> None:
        self.states = list(states)
        self.send_answer = send
        self.refused_join = refused_join
        self.key_deadline = key_deadline
        self.answers = {"probe": probe, "version": version, "folder": folder}
        self.events = events if events is not None else []
        self.status_calls = 0
        self.sent: list[str] = []
        self.privileged: list[list[str]] = []

    def mode(self, command: str) -> str:
        words = shlex.split(command)
        size = len(CLEAN_SHELL)
        if words[:size] != CLEAN_SHELL or words[size + 1 : size + 6] != ARGUMENTS or len(words) != size + 7:
            raise AssertionError("a command that is not the privileged form")
        self.privileged.append(words)
        return words[-1]

    def ask_status(self, command: str) -> tuple[int, bytes]:
        mode = self.mode(command)
        if mode not in ("probe", "status", "version", "folder"):
            raise AssertionError("a mode that is not asked without the key")
        self.events.append(mode)
        if mode != "status":
            return wire(self.answers[mode])
        self.status_calls += 1
        return wire(self.states.pop(0) if len(self.states) > 1 else self.states[0])

    def send_key(self, command: str, after_ready: Callable[[Deadline], str]) -> tuple[int, bytes]:
        if self.mode(command) != "join":
            raise AssertionError("the key is sent only to the join mode")
        if self.refused_join is not None:
            self.events.append("join refused")
            return wire(self.refused_join)
        self.events.append("ready")
        if self.key_deadline:
            threading.Thread(target=after_ready, args=(Deadline(time.monotonic() + 10),), daemon=True).start()
            for _ in range(500):
                if "source" in self.events:
                    break
                time.sleep(0.01)
            return external_intake.TIMED_OUT, b""
        value = after_ready(Deadline(time.monotonic() + 10))
        self.events.append("send")
        self.sent.append(value)
        return wire(self.send_answer)


class Source:
    def __init__(self, value: str = KEY, events: list[str] | None = None, stalled: threading.Event | None = None) -> None:
        self.value = value
        self.events = events if events is not None else []
        self.asked: list[str] = []
        self.stalled = stalled

    def __call__(self, item: Any, deadline: Deadline) -> str:
        self.events.append("source")
        self.asked.append(item.name)
        if self.stalled is not None:
            self.stalled.wait(5)
        return self.value


class JoinCase(unittest.TestCase):
    def join(self, machine: Machine, source: Source, kind: str = "existing", declared: list[object] | None = None) -> tuple[list[str], str | None]:
        lines: list[str] = []
        chosen = declared if declared is not None else tailscale_key.declared_files(kind)
        try:
            tailscale_key.join_machine(machine.ask_status, machine.send_key, source, lines.append, NAME, kind, chosen, SCRIPT_TEXT)
        except tailscale_key.TailscaleKeyRefusal as refusal:
            return lines, str(refusal)
        return lines, None

    def assertNoKey(self, *texts: object) -> None:
        for text in texts:
            self.assertNotIn("MarkerKeyThatMustNotLeak", str(text))


class JoinedMachineTest(JoinCase):
    def test_a_machine_with_the_tag_and_the_name_reads_nothing_from_the_source_and_sends_nothing(self) -> None:
        machine, source = Machine((0, status(tags=[TAG]))), Source()
        lines, refusal = self.join(machine, source)
        self.assertIsNone(refusal)
        self.assertEqual([], source.asked)
        self.assertEqual([], machine.sent)
        self.assertEqual(1, machine.status_calls)
        self.assertEqual(1, len(lines))
        self.assertIn("nothing was read or changed", lines[0])

    def test_a_second_run_after_a_join_changes_nothing_either(self) -> None:
        machine, source = Machine((0, status("NeedsLogin")), (0, status(tags=[TAG]))), Source()
        self.join(machine, source)
        again = Machine((0, status(tags=[TAG])))
        lines, refusal = self.join(again, source)
        self.assertIsNone(refusal)
        self.assertEqual(1, len(source.asked))
        self.assertEqual([], again.sent)
        self.assertIn("nothing was read or changed", lines[0])


class KeyLeftTest(JoinCase):
    """A success is reported only while the fixed key folder is absent, on the already joined path too."""

    ANSWERS = {
        "present": (0, "present\n"),
        "ssh failure": (255, ""),
        "timeout": (external_intake.TIMED_OUT, ""),
        "something else": (0, "other\n"),
        "exit 1": (1, "absent\n"),
        "absent with more text": (0, "absent\n\n"),
        "absent with a carriage return and a newline": (0, "absent\r\n"),
        "absent with a carriage return": (0, "absent\r"),
        "absent with a space before": (0, " absent\n"),
        "absent with no newline": (0, "absent"),
    }

    def test_a_joined_machine_that_still_has_the_key_folder_is_refused_and_not_reported_as_already_joined(self) -> None:
        for label, answer in self.ANSWERS.items():
            with self.subTest(label=label):
                machine, source = Machine((0, status(tags=[TAG])), folder=answer), Source()
                lines, refusal = self.join(machine, source)
                self.assertIn("/run/tailscale_join", refusal or "")
                self.assertEqual([], lines)
                self.assertEqual(([], []), (source.asked, machine.sent))

    def test_a_join_that_leaves_the_key_folder_is_refused_and_not_reported_as_joined(self) -> None:
        for label, answer in self.ANSWERS.items():
            with self.subTest(label=label):
                machine = Machine((0, status("NeedsLogin")), (0, status(tags=[TAG])), folder=answer)
                lines, refusal = self.join(machine, Source())
                self.assertIn("/run/tailscale_join", refusal or "")
                self.assertEqual([], lines)

    def test_the_check_is_the_last_call_of_each_success_path(self) -> None:
        events: list[str] = []
        self.join(Machine((0, status(tags=[TAG])), events=events), Source())
        self.assertEqual(["probe", "status", "folder"], events)
        events = []
        self.join(Machine((0, status("NeedsLogin")), (0, status(tags=[TAG])), events=events), Source(events=events))
        self.assertEqual(["probe", "status", "version", "ready", "source", "send", "status", "folder"], events)


class MachineJoinedWithoutTheTagTest(JoinCase):
    """The VM was joined by hand with no tag: it is refused with the owner's fix and never joined again."""

    def test_a_machine_without_the_tag_is_refused_with_the_tag_fix_and_nothing_is_read_or_sent(self) -> None:
        for label, own in {"no tags": None, "empty tags": [], "another tag": ["tag:other"]}.items():
            with self.subTest(label=label):
                machine, source = Machine((0, status(tags=own, host_name="example-host"))), Source()
                lines, refusal = self.join(machine, source)
                self.assertIsNotNone(refusal)
                self.assertIn(f"without the tag {TAG}", refusal or "")
                self.assertIn("Edit ACL tags", refusal or "")
                self.assertIn(f"sudo tailscale set --hostname={NAME}", refusal or "")
                self.assertNotIn("logout", refusal or "", "a logout would end the Tailscale route the owner may be using")
                self.assertEqual(([], []), (source.asked, machine.sent))
                self.assertEqual([], lines)

    def test_a_machine_with_the_tag_under_another_name_is_refused_with_the_rename_step(self) -> None:
        machine, source = Machine((0, status(tags=[TAG], host_name="example-host"))), Source()
        _, refusal = self.join(machine, source)
        self.assertIn(f"not under the name {NAME}", refusal or "")
        self.assertIn(f"sudo tailscale set --hostname={NAME}", refusal or "")
        self.assertEqual(([], []), (source.asked, machine.sent))

    def test_a_state_that_is_neither_joined_nor_logged_out_is_refused_and_left_alone(self) -> None:
        for state in ("Stopped", "Starting", "NeedsMachineAuth", "NoState"):
            with self.subTest(state=state):
                machine, source = Machine((0, status(state, tags=[TAG]))), Source()
                _, refusal = self.join(machine, source)
                self.assertIn(state, refusal or "")
                self.assertEqual(([], []), (source.asked, machine.sent))

    def test_a_state_that_is_not_in_the_closed_list_is_refused_with_a_fixed_message_that_does_not_repeat_it(self) -> None:
        machine, source = Machine((0, status(UNKNOWN_MARKER, tags=[TAG]))), Source()
        _, refusal = self.join(machine, source)
        self.assertIn("does not know", refusal or "")
        self.assertNotIn(UNKNOWN_MARKER, refusal or "")
        self.assertEqual(([], []), (source.asked, machine.sent))


class MachineNotJoinedTest(JoinCase):
    def test_a_machine_that_is_logged_out_or_has_no_client_gets_the_key_once_and_the_join_is_confirmed(self) -> None:
        for state in ("NeedsLogin", "NoClient"):
            with self.subTest(state=state):
                machine, source = Machine((0, json.dumps({"BackendState": state})), (0, status(tags=[TAG]))), Source()
                lines, refusal = self.join(machine, source)
                self.assertIsNone(refusal)
                self.assertEqual(["tailscale_auth_key"], source.asked)
                self.assertEqual([KEY], machine.sent)
                self.assertEqual(2, machine.status_calls)
                self.assertIn(f"joined the Tailscale network as {NAME}", lines[-1])
                self.assertNoKey(lines)

    def test_a_key_not_in_its_form_is_refused_before_it_is_sent(self) -> None:
        for value in ("", "tskey-api-" + "a" * 40, KEY + "\n" + KEY, KEY + " "):
            with self.subTest(value=value[:12]):
                machine = Machine((0, status("NeedsLogin")))
                _, refusal = self.join(machine, Source(value))
                self.assertIn("not in the form", refusal or "")
                self.assertEqual([], machine.sent)

    def test_each_word_of_the_script_is_a_fixed_message_that_holds_no_key(self) -> None:
        for word in (
            "bad_arguments",
            "not_root",
            "unsafe_shell",
            "run_folder",
            "client_lookup",
            "stopped",
            "bad_form",
            "cannot_write",
            "client_version",
            "install_failed",
            "join_failed",
            "cannot_remove",
            "foreign_folder",
        ):
            with self.subTest(word=word):
                machine = Machine((0, status("NeedsLogin")), send=(3, f"{word}\n"))
                _, refusal = self.join(machine, Source())
                self.assertEqual(tailscale_key.refuse(f"script_{word}", folder="/run", version=VERSION, host_name=NAME, tag=TAG).args[0], refusal)
                self.assertNoKey(refusal)
                self.assertEqual(1, machine.status_calls, "no further read after a refusal")

    def test_each_word_the_script_says_before_its_ready_line_is_its_fixed_message_and_the_key_is_not_read(self) -> None:
        for word in ("bad_arguments", "not_root", "unsafe_shell", "run_folder", "client_lookup"):
            with self.subTest(word=word):
                events: list[str] = []
                machine, source = Machine((0, status("NeedsLogin")), refused_join=(3, f"{word}\n"), events=events), Source(events=events)
                _, refusal = self.join(machine, source)
                self.assertEqual(tailscale_key.refuse(f"script_{word}", folder="/run", version=VERSION, host_name=NAME, tag=TAG).args[0], refusal)
                self.assertEqual(["probe", "status", "version", "join refused"], events)
                self.assertEqual(([], []), (source.asked, machine.sent))

    def test_a_reply_that_is_only_close_to_a_word_is_not_that_word(self) -> None:
        for answer in ((0, "joined\r\n"), (0, "joined"), (0, " joined\n"), (0, "joined\n\n"), (3, "bad_form\r\n"), (3, "bad_form")):
            with self.subTest(answer=answer):
                _, refusal = self.join(Machine((0, status("NeedsLogin")), (0, status(tags=[TAG])), send=answer), Source())
                self.assertIsNotNone(refusal)
                self.assertNotIn("joined the Tailscale network", refusal or "")
                self.assertNotIn("refused the Tailscale auth key", refusal or "")

    def test_a_join_that_the_status_does_not_show_is_refused_as_unconfirmed(self) -> None:
        machine = Machine((0, status("NeedsLogin")), (0, status("NeedsLogin")))
        _, refusal = self.join(machine, Source())
        self.assertIn("does not show it joined", refusal or "")

    def test_a_state_that_is_not_in_the_closed_list_after_the_send_does_not_say_that_nothing_was_sent(self) -> None:
        machine = Machine((0, status("NeedsLogin")), (0, status(UNKNOWN_MARKER, tags=[TAG])))
        _, refusal = self.join(machine, Source())
        self.assertEqual([KEY], machine.sent)
        self.assertIn("does not know", refusal or "")
        self.assertIn("was sent", refusal or "")
        self.assertNotIn("nothing was sent", refusal or "")
        self.assertNotIn(UNKNOWN_MARKER, refusal or "")

    def test_an_unknown_answer_a_timeout_and_a_failed_ssh_are_refused_by_fixed_messages(self) -> None:
        cases = {
            "unknown word": ((0, "other\n"), "does not know"),
            "timeout": ((external_intake.TIMED_OUT, ""), "did not finish"),
            "ssh failure": ((255, ""), "the Tailscale auth key could not be sent to the machine"),
            "a refusal word that is not named": ((3, "other\n"), "the Tailscale auth key could not be sent to the machine"),
        }
        for label, (answer, text) in cases.items():
            with self.subTest(label=label):
                _, refusal = self.join(Machine((0, status("NeedsLogin")), send=answer), Source())
                self.assertIn(text, refusal or "")
                self.assertNotIn("exit status", refusal or "")

    def test_a_status_that_cannot_be_read_is_refused_and_nothing_is_read_from_the_source(self) -> None:
        for label, answer in {
            "ssh failure": (255, ""),
            "timeout": (external_intake.TIMED_OUT, ""),
            "not json": (0, "not json"),
            "a list": (0, "[]"),
            "no state": (0, "{}"),
            "a state that is not text": (0, '{"BackendState": 3}'),
            "a good status with exit status 1": (1, json.dumps({"BackendState": "NeedsLogin"})),
            "a good status with exit status 2": (2, json.dumps({"BackendState": "NeedsLogin"})),
            "a state given twice": (
                0,
                '{"BackendState": "Stopped", "BackendState": "Running", "Self": {"Tags": ["tag:surgical-host"], "HostName": "platform-dev"}}',
            ),
            "a name given twice": (0, '{"BackendState": "Running", "Self": {"Tags": ["tag:surgical-host"], "HostName": "other", "HostName": "platform-dev"}}'),
            "NaN in the tags": (0, '{"BackendState": "Running", "Self": {"Tags": ["tag:surgical-host", NaN], "HostName": "platform-dev"}}'),
            "Infinity": (0, '{"BackendState": "Running", "Self": {"Tags": ["tag:surgical-host"], "HostName": "platform-dev", "Weight": Infinity}}'),
            "minus Infinity": (0, '{"BackendState": "Running", "Self": {"Tags": ["tag:surgical-host"], "HostName": "platform-dev", "Weight": -Infinity}}'),
            "a number too large for a float": (
                0,
                '{"BackendState": "Running", "Self": {"Tags": ["tag:surgical-host"], "HostName": "platform-dev", "W": 1e999}}',
            ),
        }.items():
            with self.subTest(label=label):
                source = Source()
                machine = Machine(answer)
                _, refusal = self.join(machine, source)
                self.assertIsNotNone(refusal)
                self.assertEqual(([], []), (source.asked, machine.sent))


class PasswordlessRootTest(JoinCase):
    """The probe mode runs first as an early check with the sudo advice. It proves nothing about the join mode (JoinPolicyTest): only the join's own ready
    line does."""

    def test_a_machine_that_does_not_run_the_probe_noninteractively_is_refused_before_the_source_is_read_or_anything_is_sent(self) -> None:
        answers = {
            "a password is needed": (1, ""),
            "ssh failure": (255, ""),
            "timeout": (external_intake.TIMED_OUT, ""),
            "exit 0 without the answer": (0, ""),
            "another answer": (0, "joined\n"),
            "the answer with more text": (0, "ready\nready\n"),
            "a carriage return and a newline": (0, "ready\r\n"),
            "a carriage return": (0, "ready\r"),
            "a space before": (0, " ready\n"),
            "a space after": (0, "ready \n"),
        }
        for state in ("NeedsLogin", "NoClient"):
            for label, answer in answers.items():
                with self.subTest(state=state, label=label):
                    events: list[str] = []
                    machine = Machine((0, json.dumps({"BackendState": state})), probe=answer, events=events)
                    source = Source(events=events)
                    _, refusal = self.join(machine, source)
                    self.assertIn("root", refusal or "")
                    self.assertEqual(["probe"], events)
                    self.assertEqual(([], []), (source.asked, machine.sent))

    def test_the_probe_is_the_first_call_and_the_source_is_read_just_before_the_send(self) -> None:
        events: list[str] = []
        machine = Machine((0, status("NeedsLogin")), (0, status(tags=[TAG])), events=events)
        self.join(machine, Source(events=events))
        self.assertEqual(["probe", "status", "version", "ready", "source", "send", "status", "folder"], events)

    def test_every_privileged_command_is_the_join_command_and_only_the_mode_differs(self) -> None:
        machine = Machine((0, status("NeedsLogin")), (0, status(tags=[TAG])))
        self.join(machine, Source())
        self.assertEqual(["probe", "status", "version", "join", "status", "folder"], [words[-1] for words in machine.privileged])
        for words in machine.privileged:
            self.assertEqual([*CLEAN_SHELL, SCRIPT_TEXT, *ARGUMENTS], words[:-1])

    def test_sudo_is_told_to_run_the_command_as_root_and_never_as_its_default_user(self) -> None:
        self.assertEqual(("sudo", "-n", "-u", "root"), tailscale_key.PRIVILEGED_PREFIX[:4])


class JoinPolicyTest(JoinCase):
    """sudo can allow the probe, status and version modes and still refuse the join mode. The join is proven by its own ready line, in the session that takes
    the key, before the source is read."""

    def test_a_join_mode_that_does_not_say_ready_reads_nothing_from_the_source_and_sends_nothing(self) -> None:
        for label, answer in {
            "a password is needed": (1, ""),
            "ssh failure": (255, ""),
            "no ready line in time": (external_intake.TIMED_OUT, ""),
            "exit 0 without the ready line": (0, ""),
        }.items():
            with self.subTest(label=label):
                events: list[str] = []
                machine = Machine((0, status("NeedsLogin")), refused_join=answer, events=events)
                source = Source(events=events)
                _, refusal = self.join(machine, source)
                self.assertIn("as root", refusal or "")
                self.assertIn("nothing was read or sent", refusal or "")
                self.assertEqual(["probe", "status", "version", "join refused"], events)
                self.assertEqual(([], []), (source.asked, machine.sent))


class ReplyBytesTest(JoinCase):
    """A reply is read only when its bytes are UTF-8: the launcher gets the raw bytes as text in which a byte that is not UTF-8 is a lone surrogate."""

    BAD = (
        '{"BackendState": "Running", "Note": "\udcff", "Self": {"Tags": ["tag:surgical-host"], "HostName": "platform-dev"}}',
        '{"BackendState": "Running", "Self": {"Tags": ["tag:surgical-host"], "HostName": "platform-dev", "N\udcfe": 1}}',
    )

    def test_a_joined_status_with_a_byte_that_is_not_utf8_is_refused_and_never_reported_as_already_joined(self) -> None:
        for text in self.BAD:
            with self.subTest(text=text[-30:]):
                machine, source = Machine((0, text)), Source()
                lines, refusal = self.join(machine, source)
                self.assertIsNotNone(refusal)
                self.assertEqual([], lines)
                self.assertEqual(["probe", "status"], machine.events)

    def test_a_logged_out_status_with_a_byte_that_is_not_utf8_reads_nothing_from_the_source(self) -> None:
        for text in ('{"BackendState": "NeedsLogin", "Note": "\udcff"}', '{"BackendState": "NoClient\udcff"}'):
            with self.subTest(text=text):
                events: list[str] = []
                machine, source = Machine((0, text), events=events), Source(events=events)
                _, refusal = self.join(machine, source)
                self.assertIsNotNone(refusal)
                self.assertEqual(([], []), (source.asked, machine.sent))

    def test_a_status_after_the_send_with_a_byte_that_is_not_utf8_is_not_a_confirmed_join(self) -> None:
        machine = Machine((0, status("NeedsLogin")), (0, self.BAD[0]))
        lines, refusal = self.join(machine, Source())
        self.assertIsNotNone(refusal)
        self.assertEqual([], [line for line in lines if "joined the Tailscale network" in line])

    def test_a_join_answer_with_a_byte_that_is_not_utf8_is_refused_as_not_text_and_never_as_a_word(self) -> None:
        for answer in ((0, "joined\udcff\n"), (3, "bad_form\udcff\n"), (0, "\udcffjoined\n")):
            with self.subTest(answer=answer):
                _, refusal = self.join(Machine((0, status("NeedsLogin")), (0, status(tags=[TAG])), send=answer), Source())
                self.assertEqual(tailscale_key.refuse("reply_not_utf8").args[0], refusal)


class KeyDeadlineTest(JoinCase):
    """One deadline from the join's ready line covers reading the key from the source and writing it: a source that does not answer in time ends the
    session with its own fixed message."""

    def test_a_source_that_stalls_after_the_ready_line_ends_the_join_with_the_key_deadline_message(self) -> None:
        stalled = threading.Event()
        self.addCleanup(stalled.set)
        events: list[str] = []
        machine = Machine((0, status("NeedsLogin")), key_deadline=True, events=events)
        _, refusal = self.join(machine, Source(stalled=stalled, events=events))
        self.assertEqual(tailscale_key.refuse("key_timeout", seconds=tailscale_key.JOIN_SECONDS).args[0], refusal)
        self.assertEqual([], machine.sent)


class InstalledClientVersionTest(JoinCase):
    def test_an_installed_client_of_another_version_is_refused_before_the_source_is_read(self) -> None:
        events: list[str] = []
        machine = Machine((0, status("NeedsLogin")), version=(0, "1.90.0\n"), events=events)
        source = Source(events=events)
        _, refusal = self.join(machine, source)
        self.assertIn("not the pinned version", refusal or "")
        self.assertEqual([], source.asked)
        self.assertEqual([], machine.sent)

    def test_the_pinned_version_and_no_client_go_on_to_the_key(self) -> None:
        for answer in ((0, f"{VERSION}\n"), (0, "none\n")):
            with self.subTest(answer=answer):
                machine = Machine((0, status("NeedsLogin")), (0, status(tags=[TAG])), version=answer)
                lines, refusal = self.join(machine, Source())
                self.assertIsNone(refusal)
                self.assertEqual([KEY], machine.sent)
                self.assertIn("joined", lines[-1])

    def test_a_version_answer_that_is_not_a_version_is_refused_without_repeating_it(self) -> None:
        for answer in (
            (0, ""),
            (0, f"{UNKNOWN_MARKER}\n"),
            (1, f"{VERSION}\n"),
            (255, ""),
            (external_intake.TIMED_OUT, ""),
            (0, f"{VERSION}\r\n"),
            (0, f" {VERSION}\n"),
            (0, f"{VERSION}\n\n"),
            (0, f"{VERSION}"),
            (0, "none\r\n"),
            (0, " none\n"),
        ):
            with self.subTest(answer=answer):
                machine = Machine((0, status("NeedsLogin")), version=answer)
                source = Source()
                _, refusal = self.join(machine, source)
                self.assertIsNotNone(refusal)
                self.assertNotIn(UNKNOWN_MARKER, refusal or "")
                self.assertEqual(([], []), (source.asked, machine.sent))

    def test_a_joined_machine_with_another_client_version_is_not_asked_for_it(self) -> None:
        machine = Machine((0, status(tags=[TAG])), version=(0, "1.90.0\n"))
        _, refusal = self.join(machine, Source())
        self.assertIsNone(refusal)


class DeclarationTest(JoinCase):
    """The declaration is chosen by its exact name and its check, never by its place in the list."""

    def declared(self, text: str) -> list[object]:
        return list(external_intake.helper().parse_file_secrets(text))

    def test_a_declaration_of_another_secret_placed_first_is_not_read_and_the_tailscale_one_is(self) -> None:
        declared = self.declared("other file existing dockerhub_token\ntailscale_auth_key file existing tailscale_auth_key\n")
        machine, source = Machine((0, status("NeedsLogin")), (0, status(tags=[TAG]))), Source()
        _, refusal = self.join(machine, source, declared=declared)
        self.assertIsNone(refusal)
        self.assertEqual(["tailscale_auth_key"], source.asked)

    def test_a_list_with_only_another_declaration_reads_nothing_and_sends_nothing(self) -> None:
        for text in (
            "other file existing dockerhub_token\n",
            "tailscale_auth_key file existing dockerhub_token\n",
            "other file existing tailscale_auth_key\n",
        ):
            with self.subTest(text=text):
                machine, source = Machine((0, status("NeedsLogin"))), Source()
                _, refusal = self.join(machine, source, declared=self.declared(text))
                self.assertIn("declares no Tailscale auth key", refusal or "")
                self.assertEqual(([], [], []), (source.asked, machine.sent, machine.events))

    def test_the_selection_names_the_secret_and_its_check_and_ignores_the_place(self) -> None:
        declared = self.declared("other file existing tailscale_auth_key\ntailscale_auth_key file existing tailscale_auth_key\n")
        chosen = tailscale_key.select_declaration(declared)
        if chosen is None:
            self.fail("the declaration was not selected")
        self.assertEqual(("tailscale_auth_key", "tailscale_auth_key"), (chosen.name, chosen.check))
        self.assertIsNone(tailscale_key.select_declaration(self.declared("other file existing tailscale_auth_key\n")))


class MachineKindTest(JoinCase):
    def test_an_ec2_host_is_refused_before_anything_is_asked(self) -> None:
        machine, source = Machine((0, status("NeedsLogin"))), Source()
        _, refusal = self.join(machine, source, "ec2")
        self.assertIn("first boot through its AWS role", refusal or "")
        self.assertEqual(([], [], []), (machine.events, source.asked, machine.sent))

    def test_only_the_existing_kind_declares_the_key_in_the_list(self) -> None:
        self.assertEqual(["tailscale_auth_key"], [item.name for item in tailscale_key.declared_files("existing")])
        self.assertEqual([], tailscale_key.declared_files("ec2"))


class SshCallsTest(unittest.TestCase):
    """The real wiring, with the SSH client replaced by a recorder: the key is on standard input only, and the script is the argument of bash -c."""

    def run_wiring(self, answers: list[tuple[int, str]], after_first: Callable[[], object] | None = None) -> list[tuple[str, list[str], str | None]]:
        calls: list[tuple[str, list[str], str | None]] = []
        replies = iter(answers)

        def recorder(program: str, args: list[str], *, timeout: float = 0, **rest: object) -> mock.Mock:
            self.assertEqual({}, rest, "nothing is sent")
            calls.append((program, list(args), None))
            if after_first is not None and len(calls) == 1:
                after_first()
            code, out = next(replies)
            return mock.Mock(returncode=code, stdout=out.encode(), stderr=b"")

        def handshake(program: str, args: list[str], *, ready: bytes, answer: Callable[[Deadline], bytes], **_: object) -> tuple[bool, mock.Mock]:
            self.assertEqual(b"ready_for_key\n", ready)
            calls.append((program, list(args), answer(Deadline(time.monotonic() + 10)).decode()))
            code, out = next(replies)
            return True, mock.Mock(returncode=code, stdout=out.encode(), stderr=b"")

        source = mock.Mock(return_value=KEY)
        with (
            mock.patch.object(tailscale_key, "run_bytes", recorder),
            mock.patch.object(tailscale_key, "run_after_ready", handshake),
            mock.patch.object(tailscale_key, "ssh_arguments", lambda run_id: ["-o", "BatchMode=yes"]),
            mock.patch.object(external_intake, "timed_prompt_source", lambda: source),
            mock.patch.object(external_intake, "openbao_source", lambda: source),
            mock.patch.object(external_intake, "write_line", lambda text: None),
        ):
            tailscale_key.place_tailscale_key("run_x", "192.0.2.10", {"ENVIRONMENT": "dev"}, "existing", user="example-user")
        return calls

    JOIN = [(0, "ready\n"), (0, status("NeedsLogin")), (0, "none\n"), (0, "joined\n"), (0, status(tags=[TAG])), (0, "absent\n")]

    def test_the_probe_the_status_and_the_version_come_first_and_the_key_goes_only_on_standard_input_of_the_join_mode(self) -> None:
        calls = self.run_wiring(self.JOIN)
        self.assertEqual(6, len(calls))
        for program, args, _ in calls:
            self.assertEqual("ssh", program)
            self.assertEqual("example-user@192.0.2.10", args[2])
            self.assertNotIn(KEY, " ".join(args))
        commands = [shlex.split(args[3]) for _, args, _ in calls]
        self.assertEqual(["probe", "status", "version", "join", "status", "folder"], [words[-1] for words in commands])
        for words in commands:
            self.assertEqual([*CLEAN_SHELL, SCRIPT_TEXT, *ARGUMENTS], words[:-1])
        self.assertEqual([None, None, None, f"{KEY}\n", None, None], [text for _, _, text in calls])

    def test_the_script_is_read_once_so_the_probed_command_is_byte_for_byte_the_sent_one(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            copy = Path(folder) / "tailscale_join.sh"
            copy.write_text(SCRIPT_TEXT)
            with mock.patch.object(tailscale_key, "SCRIPT", copy):
                calls = self.run_wiring(self.JOIN, after_first=lambda: copy.write_text(SCRIPT_TEXT + "# changed after the probe\n"))
        texts = {shlex.split(args[3])[len(CLEAN_SHELL)] for _, args, _ in calls}
        self.assertEqual({SCRIPT_TEXT}, texts)
        self.assertEqual(f"{KEY}\n", calls[3][2])

    def test_a_joined_machine_costs_the_probe_one_status_call_and_the_folder_check_and_no_key_send(self) -> None:
        calls = self.run_wiring([(0, "ready\n"), (0, status(tags=[TAG])), (0, "absent\n")])
        self.assertEqual(["probe", "status", "folder"], [shlex.split(args[3])[-1] for _, args, _ in calls])
        self.assertEqual([None, None, None], [text for _, _, text in calls])


class PinsTest(unittest.TestCase):
    """The client version and the tag are written in Terraform for the EC2 host and here for the machines that are reached by address: they must be the same."""

    def test_the_client_version_and_the_tag_equal_the_terraform_defaults_of_the_ec2_host(self) -> None:
        text = (ROOT / "infra" / "variables.tf").read_text()
        version = re.search(r'variable "tailscale_version" \{.*?default\s*=\s*"([^"]+)"', text, re.S)
        tag = re.search(r'variable "tailscale_host_tag" \{.*?default\s*=\s*"([^"]+)"', text, re.S)
        self.assertEqual(tailscale_key.CLIENT_VERSION, version.group(1) if version else None)
        self.assertEqual(TAG, tag.group(1) if tag else None)

    def test_the_list_declares_the_key_with_the_file_sink_and_the_tailscale_check(self) -> None:
        self.assertIn("tailscale_auth_key file existing tailscale_auth_key", LIST)


if __name__ == "__main__":
    unittest.main()

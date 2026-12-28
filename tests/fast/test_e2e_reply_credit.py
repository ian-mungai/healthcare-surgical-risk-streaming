"""Rule E9.9 (lead, Dec 9 2026): every observation that a runner credits comes from the reader's verdict on the bytes of the one call that it claims to check.
Each case is a reply that the review of round 5 reproduced against a runner (synthetic values only): a product, a manifest or a line beside a refusal, a
refusal that was read from another call, a cut configuration and a product that a merge used before it was whole. The runners are Git-ignored, so a class is
skipped where its runner is not present."""

from __future__ import annotations

import contextlib
import json
import unittest
from pathlib import Path
from subprocess import CompletedProcess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import results
from tests.fast import test_refusal_runner_checks as refusal_checks
from tests.fast import test_reply_runners as reply_runners
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import import_runner, present
from tests.fast.test_runner_minimal_runners import SKIPPED
from tests.fast.whole_reply import make_refusal

SUCCESS = results.line("exited_0")
REFUSAL = results.line("replay_reference_not_text")
FOREIGN = results.line("groups_up_started")


class Observed(Exception):
    """The case reached the record observation under test."""


@unittest.skipUnless(present("stack_joined"), SKIPPED)
class ReplayManifestIsCreditedOnlyWithItsOwnWholeReply(unittest.TestCase):
    def submitted(self, manifest_err: str, gate_submit: tuple[int, str, str] | None = None, case: str = "replay service: a submitted run") -> bool:
        joined: Any = import_runner("stack_joined")
        result = json.dumps({"events": 8, "occurrences": 2, "schedule_sha256": "d" * 64}) + "\n"
        with TemporaryDirectory() as folder:
            scratch = Path(folder)
            run = mock.Mock()
            run.replay_run = run.scratch = scratch
            run.health.return_value = "running/healthy"
            run.sent_since.return_value = 8
            run.compose_run.return_value = (0, "replay_control.json\n", "")
            run.replay_command.side_effect = [
                (0, "", SUCCESS),
                (0, "", SUCCESS),
                (0, "", results.line("replay_submit_queued")),
                (0, result, manifest_err),
                (0, "", results.line("replay_submit_unchanged")),
                gate_submit or (0, "", results.line("replay_submit_queued")),
            ]
            finished = json.dumps({"request": "replay_control", "outcome": "finished", "exit_code": 0, "error": ""}) + "\n"
            failed = json.dumps({"request": "replay_synthetic", "outcome": "failed", "exit_code": 3, "error": "replay_gate_version_substituted"}) + "\n"
            run.replay_file.side_effect = ["", finished, "", failed]
            target, substitute = scratch / "before.vital", scratch / "substitute.vital"
            target.write_bytes(b"synthetic stand-in")
            store = mock.Mock()
            store.list_versions.return_value = [SimpleNamespace(key="landing/vital_files/0908.vital")]
            store.path_of.side_effect = [target, substitute]
            with mock.patch.object(joined, "make_run_id", side_effect=["replay_control", "replay_synthetic"]), mock.patch.object(joined.time, "sleep"):
                joined.replay_cases(run, store)
            observations = {call.args[0]: call.args[3] for call in run.record.check.call_args_list}
        return observations[case] is True

    def test_a_manifest_beside_a_refusal_at_status_0_is_not_credited(self) -> None:
        self.assertFalse(self.submitted(REFUSAL))

    def test_the_same_manifest_beside_its_own_success_row_is_credited(self) -> None:
        self.assertTrue(self.submitted(SUCCESS))

    def test_the_submit_of_the_substituted_version_is_credited_only_with_its_own_queued_row(self) -> None:
        """The submit of the planted substituted version was credited on its exit 0 alone (search of the delta recheck of the error table, N5): its own
        whole reply must say queued."""
        case = "replay service: a substituted version (planted)"
        self.assertTrue(self.submitted(SUCCESS, (0, "", results.line("replay_submit_queued")), case))
        for label, reply in (
            ("a refusal row at exit 0", (0, "", results.line("exited_1"))),
            ("another command's success", (0, "", FOREIGN)),
            ("already submitted", (0, "", results.line("replay_submit_unchanged"))),
            ("no row", (0, "", "")),
        ):
            with self.subTest(label):
                self.assertFalse(self.submitted(SUCCESS, reply, case))


@unittest.skipUnless(present("stack_replay"), SKIPPED)
class ReplayFormatsAreCreditedOnlyWithTheirOwnWholeReply(unittest.TestCase):
    def registered(self, err: str) -> bool:
        replay: Any = import_runner("stack_replay")
        figures = {key: ("1", index) for index, key in enumerate(replay.FORMATS, start=1)}
        out = replay.formats_line(figures) + "\n"
        with TemporaryDirectory() as folder:
            stack, record = mock.Mock(), mock.Mock()
            stack.run_dir = Path(folder)
            stack.replay.return_value = CompletedProcess(["synthetic"], 0, out, err)
            record.check.side_effect = Observed
            with contextlib.suppress(Observed), mock.patch.object(replay, "run_record", return_value={}):
                replay.registered_formats(stack, record, mock.Mock(), SimpleNamespace(control_cases=[]))
            self.assertEqual(("formats", "registered"), record.check.call_args.args[:2])
            return bool(record.check.call_args.args[3])

    def test_a_formats_line_beside_a_refusal_at_status_0_is_not_credited(self) -> None:
        self.assertFalse(self.registered(REFUSAL))

    def test_the_same_line_beside_its_own_success_row_is_credited(self) -> None:
        self.assertTrue(self.registered(SUCCESS))

    def test_a_second_formats_line_is_credited_only_with_its_own_whole_reply(self) -> None:
        replay: Any = import_runner("stack_replay")
        figures = {key: ("1", index) for index, key in enumerate(replay.FORMATS, start=1)}
        out = replay.formats_line(figures) + "\n"
        for second_err, wanted in ((SUCCESS, True), (REFUSAL, False), ("", False)):
            with self.subTest(second=second_err), TemporaryDirectory() as folder:
                stack, record = mock.Mock(), mock.Mock()
                stack.run_dir = Path(folder)
                stack.replay.return_value = CompletedProcess(["synthetic"], 0, out, SUCCESS)
                second = CompletedProcess(["synthetic"], 0, out, second_err)
                stack.replay.side_effect = [stack.replay.return_value, second]
                record.check.side_effect = [None, Observed()]
                client = mock.Mock()
                with contextlib.suppress(Observed), mock.patch.object(replay, "run_record", return_value={}):
                    replay.registered_formats(stack, record, client, SimpleNamespace(control_cases=[]))
                self.assertEqual(("formats", "rerun adds nothing"), record.check.call_args.args[:2])
                self.assertIs(wanted, bool(record.check.call_args.args[3]))


@unittest.skipUnless(present("state_bootstrap"), SKIPPED)
class StateBootstrapCreditsEachStepOnlyWithItsOwnWholeSuccessReply(unittest.TestCase):
    """The first create, each repair and each verify was credited on exit 0 alone, beside a refusal row or the success row of another command (delta recheck
    of the error table, N5): each check takes its own call's whole reply with the row ``exited_0``."""

    # What each command prints on success (``scripts.infra.state_bootstrap``): create one line of its changes, its state and the readback, verify one line.
    READBACK = "S3 reports all four public access blocks and versioning enabled"
    STATE = "state in the environment's local state folder"
    # A fresh bucket has no versioning and none of the required tags, so its first create sets both (and the blocks too when S3's own default is not all on).
    CREATED = f"run synthetic_00000000: bucket created, versioning set, tags set; {STATE}; {READBACK}\n"
    REPAIRED = f"run synthetic_00000000: versioning set; {STATE}; {READBACK}\n"
    BLOCKS_REPAIRED = f"run synthetic_00000000: blocks set; {STATE}; {READBACK}\n"
    VERIFIED = "run synthetic_00000000: the bucket has every required setting\n"
    # The steps of a run in order: the command, its reply when it holds, and the check (name and occurrence) that credits it.
    STEPS = (
        ("create", (0, CREATED, SUCCESS), ("create", 0)),
        ("create", None, None),
        ("verify", None, None),
        ("create", (0, REPAIRED, SUCCESS), ("versioning suspended", 1)),
        ("verify", (0, VERIFIED, SUCCESS), ("versioning suspended", 1)),
        ("verify", None, None),
        ("create", (0, BLOCKS_REPAIRED, SUCCESS), ("one public access block off", 1)),
        ("verify", (0, VERIFIED, SUCCESS), ("one public access block off", 1)),
        ("create", None, None),
        ("verify", (0, VERIFIED, SUCCESS), ("second run names the same test bucket", 1)),
    )

    def checks(self, planted: int | None = None, reply: tuple[int, str, str] | None = None) -> dict[tuple[str, int], bool]:
        runner: Any = import_runner("state_bootstrap")
        no_change = f"run synthetic_00000000: no change; {self.STATE}; {self.READBACK}\n"
        fixed = {
            1: (0, no_change, SUCCESS),
            2: (1, "", results.line(runner.VERSIONING_ROW)),
            5: (1, "", results.line(runner.BLOCKS_ROW)),
            8: (1, "", results.line(runner.EXISTS_ROW)),
        }
        replies: list[tuple[int, str, str]] = []
        for index, (_, good, _) in enumerate(self.STEPS):
            answer = fixed.get(index) or good
            self.assertIsNotNone(answer)
            replies.append(answer or (0, "", ""))
        if planted is not None and reply is not None:
            replies[planted] = reply
        answers = iter(CompletedProcess(["synthetic"], *answer) for answer in replies)
        state = str(Path.home() / ".local" / "state" / "healthcare-surgical-risk-streaming" / "terraform" / "synthetic" / "terraform.tfstate")
        binding = {
            "bucket": "synthetic-test-000000",
            "run_id": "synthetic_00000000",
            "status": "verified",
            "backend": "environment",
            "workspace": "default",
            "state_keys": [state],
            "bucket_mode": "short_lived",
            "bucket_creation": "created",
        }
        found: dict[tuple[str, int], bool] = {}

        def check(case: str, _kind: str, _expected: str, passed: bool, **_: object) -> bool:
            index = sum(1 for name, _ in found if name == case)
            found[(case, index)] = passed
            return passed

        record = mock.Mock()
        record.check.side_effect = check
        configuration = {"S3_BUCKET": "synthetic", "ENVIRONMENT": "synthetic", "PROJECT_NAME": "synthetic"}
        settings = {"tags": {"Project": "synthetic", "Environment": "synthetic"}, "blocks": runner.BLOCKS, "versioning": "Enabled", "entries": 0}
        with (
            TemporaryDirectory() as folder,
            mock.patch.object(runner, "timed_command", side_effect=lambda *_a, **_k: next(answers)),
            mock.patch.object(runner, "read_binding", return_value=binding),
            mock.patch.object(runner, "readback", return_value=settings),
            contextlib.suppress(runner.StopRun),
        ):
            scratch = Path(folder)
            runner.run_cases(mock.Mock(record=record), runner.Cloud(), configuration, mock.Mock(), scratch / "binding", scratch / "copy", scratch)
        return found

    def test_control_every_step_with_its_own_whole_reply_is_credited(self) -> None:
        found = self.checks()
        self.assertEqual(9, len(found))
        self.assertTrue(all(found.values()), found)

    def test_a_step_at_exit_0_beside_another_row_is_not_credited(self) -> None:
        for index, (_, good, credited) in enumerate(self.STEPS):
            if good is None or credited is None:
                continue
            for label, err in (
                ("a refusal row", results.line("exited_1")),
                ("another command's success", FOREIGN),
                ("no row", ""),
                ("a cut row", SUCCESS[:-1]),
            ):
                with self.subTest(step=index, reply=label):
                    found = self.checks(index, (0, good[1], err))
                    self.assertIs(False, found.get(credited, False), found)

    def test_a_create_whose_product_is_cut_is_not_credited(self) -> None:
        self.assertIs(False, self.checks(0, (0, self.CREATED[:-1], SUCCESS)).get(("create", 0), False))

    def test_a_step_is_credited_only_with_its_own_commands_product(self) -> None:
        """A create was credited with the verify command's product and a verify with the create command's, because both end with the row ``exited_0`` and
        the product was not read (tool-reply module, part A): each step takes the whole product of its own command; an empty or foreign one credits none."""
        for index, (command, good, credited) in enumerate(self.STEPS):
            if good is None or credited is None:
                continue
            other = self.VERIFIED if command == "create" else self.CREATED
            for label, product in (
                (f"the {'verify' if command == 'create' else 'create'} command's product", other),
                ("no product", ""),
                ("a foreign line", "run synthetic_00000000: something else\n"),
                ("its product twice", good[1] * 2),
                ("its product and a line more", good[1] + "another line\n"),
            ):
                with self.subTest(step=index, command=command, product=label):
                    self.assertIs(False, self.checks(index, (0, product, good[2])).get(credited, False))

    def test_a_reply_that_names_another_binding_is_not_credited(self) -> None:
        """Round 2: a verify reply, and a create reply, of another run's binding passed (the line's run name was any name)."""
        for index, (command, good, credited) in enumerate(self.STEPS):
            if good is None or credited is None:
                continue
            for other in ("synthetic_11111111", "synthetic_0000000", "synthetic_000000000", "other", ""):
                with self.subTest(step=index, command=command, named=other):
                    product = good[1].replace("synthetic_00000000", other)
                    self.assertIs(False, self.checks(index, (0, product, good[2])).get(credited, False))

    def test_a_create_reply_with_a_summary_or_a_state_that_its_command_does_not_print_is_not_credited(self) -> None:
        for label, product in (
            ("any summary text", f"run synthetic_00000000: all fine; {self.STATE}; {self.READBACK}\n"),
            ("an empty summary", f"run synthetic_00000000: ; {self.STATE}; {self.READBACK}\n"),
            ("a summary with a made-up setting", f"run synthetic_00000000: acl set; {self.STATE}; {self.READBACK}\n"),
            ("settings out of the command's order", f"run synthetic_00000000: versioning set, blocks set; {self.STATE}; {self.READBACK}\n"),
            ("a setting twice", f"run synthetic_00000000: blocks set, blocks set; {self.STATE}; {self.READBACK}\n"),
            ("no change with a setting", f"run synthetic_00000000: no change, tags set; {self.STATE}; {self.READBACK}\n"),
            ("the bucket created after a setting", f"run synthetic_00000000: tags set, bucket created; {self.STATE}; {self.READBACK}\n"),
            ("the wrong backend sentence", f"run synthetic_00000000: bucket created; state of this run alone; {self.READBACK}\n"),
            ("a made-up state", f"run synthetic_00000000: bucket created; synthetic; {self.READBACK}\n"),
            ("a semicolon in the summary", f"run synthetic_00000000: bucket created; extra; {self.STATE}; {self.READBACK}\n"),
            ("another readback", f"run synthetic_00000000: bucket created; {self.STATE}; S3 reports nothing\n"),
        ):
            for index in (0, 3, 6):
                credited = self.STEPS[index][2] or ("", 0)
                with self.subTest(label, step=index):
                    self.assertIs(False, self.checks(index, (0, product, SUCCESS)).get(credited, False))
            with self.subTest(label, step="second create"):
                self.assertIs(False, self.checks(1, (0, product, SUCCESS)).get(("second create", 0), False))

    # Every summary that the create command can print (``scripts.infra.state_bootstrap``), and what each create step of the run may be credited with: the
    # product that its own starting state leads to, never the one of another step's state.
    SUMMARIES = (
        "no change",
        "bucket created",
        "bucket created, blocks set",
        "bucket created, versioning set",
        "bucket created, tags set",
        "bucket created, blocks set, versioning set",
        "bucket created, blocks set, tags set",
        "bucket created, versioning set, tags set",
        "bucket created, blocks set, versioning set, tags set",
        "blocks set",
        "versioning set",
        "tags set",
        "blocks set, versioning set",
        "blocks set, tags set",
        "versioning set, tags set",
        "blocks set, versioning set, tags set",
    )
    STARTING_STATES = (
        # (step, the check that credits it, the summaries that its starting state leads to)
        (0, ("create", 0), {"bucket created, versioning set, tags set", "bucket created, blocks set, versioning set, tags set"}),
        (1, ("second create", 0), {"no change"}),
        (3, ("versioning suspended", 1), {"versioning set"}),
        (6, ("one public access block off", 1), {"blocks set"}),
    )

    def test_each_create_step_is_credited_only_with_the_changes_its_starting_state_needs(self) -> None:
        """The first create of a fresh bucket was credited with ``no change``, and the repair of one public access block with ``versioning set`` as its only
        change: each create step takes the product that is consistent with that step and the state that it starts from."""
        for step, credited, allowed in self.STARTING_STATES:
            for summary in self.SUMMARIES:
                product = f"run synthetic_00000000: {summary}; {self.STATE}; {self.READBACK}\n"
                with self.subTest(step=step, summary=summary):
                    self.assertIs(summary in allowed, self.checks(step, (0, product, SUCCESS)).get(credited, False))


@unittest.skipUnless(present("stack_joined"), SKIPPED)
class JoinedReplayRegistersItsFormatsOnlyWithTheirOwnWholeReply(unittest.TestCase):
    """The format registration and the health check of the joined stack's replay service were credited on exit 0 beside any row (delta recheck of the error
    table, N5): each takes its own call's whole reply with the row ``exited_0``, the registration with its one line of formats."""

    def waiting(self, formats: tuple[int, str, str], health: tuple[int, str, str]) -> bool:
        joined: Any = import_runner("stack_joined")
        run = mock.Mock()
        found: dict[str, bool] = {}

        def check(case: str, _kind: str, _expected: str, passed: bool, **_: object) -> bool:
            found.setdefault(case, passed)
            raise Observed

        run.record.check.side_effect = check
        run.health.return_value = "running/healthy"
        run.replay_command.side_effect = [formats, health]
        with TemporaryDirectory() as folder, contextlib.suppress(Observed):
            run.replay_run = Path(folder)
            joined.replay_cases(run, mock.Mock())
        return found["replay service waiting"]

    def setUp(self) -> None:
        replay: Any = import_runner("stack_replay")
        self.registered = replay.formats_line({key: ("1", index) for index, key in enumerate(replay.FORMATS, start=1)}) + "\n"

    def test_control_both_whole_replies_are_credited(self) -> None:
        self.assertTrue(self.waiting((0, self.registered, SUCCESS), (0, "", SUCCESS)))

    def test_exit_0_beside_another_row_or_a_cut_product_is_not_credited(self) -> None:
        good = (0, self.registered, SUCCESS)
        for label, formats, health in (
            ("formats beside a refusal", (0, self.registered, results.line("exited_1")), (0, "", SUCCESS)),
            ("formats beside another command's success", (0, self.registered, FOREIGN), (0, "", SUCCESS)),
            ("formats with no row", (0, self.registered, ""), (0, "", SUCCESS)),
            ("formats with a cut line", (0, self.registered[:-1], SUCCESS), (0, "", SUCCESS)),
            ("formats with no line", (0, "", SUCCESS), (0, "", SUCCESS)),
            ("formats with two lines", (0, self.registered * 2, SUCCESS), (0, "", SUCCESS)),
            ("health beside a refusal", good, (0, "", results.line("exited_1"))),
            ("health beside another command's success", good, (0, "", FOREIGN)),
            ("health with no row", good, (0, "", "")),
        ):
            with self.subTest(label):
                self.assertFalse(self.waiting(formats, health))


@unittest.skipUnless(present("capacity_probe"), SKIPPED)
class CapacitySamplerIsCreditedOnlyWithItsOwnWholeReply(unittest.TestCase):
    """The sampler's run beside a real container was credited on its exit 0 alone, beside a refusal row or another command's success row on its standard
    error (search of the delta recheck of the error table, N5): its two streams, kept in the run's files, are read whole with the row ``exited_0``."""

    def credited(self, out: str, err: str) -> bool:
        runner: Any = import_runner("capacity_probe")
        container = "synthetic-target"
        rows = {"containers": {"rows": [{"name": container, "state": "running"}]}, "memory": {"rows": [{"name": container, "limit_bytes": 64 * 1048576}]}}
        host = {} if Path("/proc/meminfo").is_file() else {"missing": [{"reading": "host", "cause": "os_error"}]}
        lines = [
            {"kind": "header"},
            *({"kind": "sample", "seq": seq, **rows, **host} for seq in range(4)),
            {"kind": "end", "reason": "stop_flag", "samples": 4},
        ]
        found: dict[str, bool] = {}

        def check(case: str, _kind: str, _expected: str, passed: bool, **_: object) -> bool:
            found.setdefault(case, passed)
            return passed

        with TemporaryDirectory() as folder:
            scratch = Path(folder)

            def launch(program: str, words: list[str], **_options: object) -> CompletedProcess[str]:
                if program == "/bin/sh":
                    (scratch / "samples.jsonl").write_text("".join(json.dumps(line) + "\n" for line in lines))
                    (scratch / "out.txt").write_text(out)
                    (scratch / "err.txt").write_text(err)
                    return CompletedProcess(words, 0, "0\n", "")
                return CompletedProcess(words, 1, "", results.line(runner.REFUSAL_ROW))

            run = mock.Mock(registry=gate_record())
            run.record.check.side_effect = check
            with (
                mock.patch.object(runner, "start_target", return_value=(container, True)),
                mock.patch.object(runner, "run_command", side_effect=launch),
            ):
                runner.run_cases(run, scratch)
        return found["the sampler beside a real container"]

    def test_control_the_whole_reply_of_the_sampler_is_credited(self) -> None:
        self.assertTrue(self.credited("", SUCCESS))

    def test_exit_0_beside_another_row_or_no_row_is_not_credited(self) -> None:
        for label, out, err in (
            ("a refusal row", "", results.line("exited_1")),
            ("another command's success", "", FOREIGN),
            ("no row", "", ""),
            ("a cut row", "", SUCCESS[:-1]),
            ("a cut product", "synthetic", SUCCESS),
            ("a whole line that the sampler never prints", "synthetic\n", SUCCESS),
            ("a blank line", "\n", SUCCESS),
        ):
            with self.subTest(label):
                self.assertFalse(self.credited(out, err))


@unittest.skipUnless(present("stack_kafka"), SKIPPED)
class KafkaRecapIsReadOnlyAsOneWholeLineOfTheHost(unittest.TestCase):
    """The deploy role's recap was found by a search for the three counts anywhere in the merged output, so a line with a count twice passed
    (tool-reply module, part A): the strict reader takes one whole line of the host, its seven counts once each and in Ansible's order, from standard output."""

    WHOLE = "localhost                  : ok=3    changed=1    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0   \n"

    def counts(self, stdout: str, stderr: str = "") -> tuple[int, int, int]:
        runner: Any = import_runner("stack_kafka")
        done = CompletedProcess(["synthetic"], 0, stdout, stderr)
        with TemporaryDirectory() as folder, mock.patch.object(runner, "run_command", return_value=done):
            _, _, recap = runner.run_task(gate_record(), Path(folder), "case", "kafka.yml", {})
        counts: tuple[int, int, int] = recap
        return counts

    def test_control_one_whole_line_of_the_host_gives_its_counts(self) -> None:
        self.assertEqual((1, 0, 0), self.counts("PLAY RECAP *****\n" + self.WHOLE + "\n"))

    def test_a_recap_that_is_not_one_whole_line_of_the_host_gives_no_counts(self) -> None:
        line = self.WHOLE
        for label, stdout, stderr in (
            ("a count twice", line.replace("changed=1 ", "changed=1 changed=2 "), ""),
            ("a count twice with a different value of the one that is read", line.replace("failed=0 ", "failed=0 failed=1 "), ""),
            ("a count missing", line.replace("rescued=0    ", ""), ""),
            ("two counts out of order", line.replace("changed=1    unreachable=0", "unreachable=0    changed=1"), ""),
            ("a count renamed", line.replace("ignored=0", "ignore=0"), ""),
            ("a text after the counts", line.replace("   \n", " done\n"), ""),
            ("a cut line", line.rstrip(" \n"), ""),
            ("the line twice", line + line, ""),
            ("a second line of the host with other counts", line + line.replace("changed=1", "changed=2"), ""),
            ("a line that holds the counts inside a longer one", "TASK [x] " + line, ""),
            ("a number that is no whole number", line.replace("changed=1", "changed=1.5"), ""),
            ("the recap on standard error only", "", line),
            ("no recap", "TASK [x]\n", ""),
        ):
            with self.subTest(label):
                self.assertEqual((-1, -1, -1), self.counts(stdout, stderr))


@unittest.skipUnless(present("fixed_sample"), SKIPPED)
class CurlVersionIsCreditedOnlyWithItsOwnDetailValues(unittest.TestCase):
    """The detail lines of ``curl --version`` passed with any text after their name (``Features: `` and ``Release-Date: yesterday`` included): each detail line
    now holds the form of its own value (tool-reply module, part A)."""

    FIRST = "curl 8.7.1 (x86_64-apple-darwin25.0) libcurl/8.7.1 (SecureTransport) LibreSSL/3.3.6 zlib/1.2.12 nghttp2/1.64.0"
    DETAILS = (
        "Release-Date: 2024-03-27",
        "Protocols: dict file ftp ftps gopher http https imap imaps ldap mqtt pop3 rtsp smb smtp telnet tftp",
        "Features: alt-svc AsynchDNS GSS-API HSTS HTTP2 HTTPS-proxy IPv6 Kerberos Largefile libz MultiSSL NTLM SPNEGO SSL threadsafe UnixSockets",
    )

    def credited(self, details: tuple[str, ...], stderr: str = "", code: int = 0) -> bool:
        runner: Any = import_runner("fixed_sample")
        out = "".join(f"{line}\n" for line in (self.FIRST, *details))
        with mock.patch.object(runner, "run_command", return_value=CompletedProcess(["curl"], code, out, stderr)):
            return bool(runner.tool_version("curl"))

    def test_control_the_real_form_of_the_three_detail_lines_is_credited(self) -> None:
        self.assertTrue(self.credited(self.DETAILS))

    def test_the_release_line_of_ubuntus_own_build_is_credited(self) -> None:
        """Ubuntu names its package's version after the day of curl's release."""
        date, protocols, features = self.DETAILS
        self.assertTrue(self.credited((date + ", security patched: 8.5.0-2ubuntu10.17", protocols, features)))

    def test_every_protocol_word_of_curls_list_is_credited_each_alone(self) -> None:
        date, _, features = self.DETAILS
        runner: Any = import_runner("fixed_sample")
        for word in runner.PROTOCOL_WORDS:
            with self.subTest(word):
                self.assertTrue(self.credited((date, f"Protocols: {word}", features)))

    def test_a_detail_line_whose_value_is_not_of_its_form_is_not_credited(self) -> None:
        date, protocols, features = self.DETAILS
        for label, details in (
            ("an empty date", ("Release-Date: ", protocols, features)),
            ("a date that is a word", ("Release-Date: yesterday", protocols, features)),
            ("a date that is no day of the calendar", ("Release-Date: 2024-13-45", protocols, features)),
            ("a date with a time", ("Release-Date: 2024-03-27 10:00", protocols, features)),
            ("a package version after no day of the calendar", ("Release-Date: 2024-13-45, security patched: 8.5.0-2ubuntu10.17", protocols, features)),
            ("an empty package version", (date + ", security patched: ", protocols, features)),
            ("a package version of two words", (date + ", security patched: 8.5.0 8.5.1", protocols, features)),
            ("another note after the date", (date + ", patched: 8.5.0-2ubuntu10.17", protocols, features)),
            ("a package version that is a word", (date + ", security patched: yesterday", protocols, features)),
            ("a package version of a name", (date + ", security patched: a_b", protocols, features)),
            ("a package version with no dot", (date + ", security patched: 1", protocols, features)),
            ("a package version that ends at its dot", (date + ", security patched: 8.", protocols, features)),
            ("a package version with no revision after its hyphen", (date + ", security patched: 8.5.0-", protocols, features)),
            ("empty protocols", (date, "Protocols: ", features)),
            ("a protocol twice", (date, protocols + " http", features)),
            ("two spaces between protocols", (date, protocols.replace("dict file", "dict  file"), features)),
            ("a space after the protocols", (date, protocols + " ", features)),
            ("a protocol in capitals", (date, "Protocols: dict file HTTPS", features)),
            ("a protocol that is no word of curl's list", (date, protocols + " bogus", features)),
            ("a protocol with a symbol", (date, "Protocols: http bogus.+", features)),
            ("a protocol with a digit and a dot", (date, "Protocols: http2.0", features)),
            ("a protocol with a colon and slashes", (date, "Protocols: http://", features)),
            ("a prefix of a protocol", (date, "Protocols: htt", features)),
            ("a protocol with a line feed", (date, "Protocols: http\nhttps", features)),
            ("empty features", (date, protocols, "Features: ")),
            ("a feature twice", (date, protocols, features + " SSL")),
            ("a feature with a separator that no feature has", (date, protocols, features + " a;b")),
            ("a feature with a control character", (date, protocols, features + " a\x07b")),
            ("a space after the features", (date, protocols, features + " ")),
        ):
            with self.subTest(label):
                self.assertFalse(self.credited(details))

    def test_a_version_beside_standard_error_or_a_failed_exit_is_not_credited(self) -> None:
        self.assertFalse(self.credited(self.DETAILS, stderr="a synthetic warning\n"))
        self.assertFalse(self.credited(self.DETAILS, code=1))


@unittest.skipUnless(present("snapshot_retention"), SKIPPED)
class RetentionCreditsOnlyAWholeReplyOfEachTagStep(unittest.TestCase):
    def second_tag(self, second_err: str) -> bool:
        """The verdict of run B's tag, whose tag command prints its whole receipt beside ``second_err``."""
        probe = refusal_checks.TagRefusals()
        self.addCleanup(probe.doCleanups)
        return probe.drive(probe.real(), receipts=lambda whole: [*whole[:2], (0, whole[2][1], second_err)])["second tag"]

    def test_exit_0_with_a_refusal_row_does_not_credit_the_second_tag(self) -> None:
        self.assertFalse(self.second_tag(REFUSAL))

    def test_the_second_tag_with_its_own_whole_reply_is_credited(self) -> None:
        self.assertTrue(self.second_tag(SUCCESS))

    def test_a_product_that_is_not_whole_is_never_merged_or_removed(self) -> None:
        probe = reply_runners.RetentionReads()
        self.addCleanup(probe.doCleanups)
        created = results.line("catalog_proof_branch_created")
        merged, accepted, subject = probe.write(lambda product: reply_runners.result_line({"branch_hash": product["branch_hash"]}), created + SUCCESS)
        self.assertEqual((False, None, {}), (merged, accepted, subject.snapshots))
        self.assertIn(subject.branch_of(2), subject.nessie.references)


@unittest.skipUnless(present("stack_caddy"), SKIPPED)
class CaddyRendererIsCreditedOnlyWithACompleteConfiguration(unittest.TestCase):
    def control_credit(self, product: str, err: str = SUCCESS) -> bool:
        caddy: Any = import_runner("stack_caddy")
        replies = [CompletedProcess(["synthetic"], 0, product, err)]
        replies += [
            CompletedProcess(["synthetic"], 1, "", results.line(row))
            for row in ("route_port_taken", "route_name_twice", "route_port_range", "route_port_taken", "route_upstream")
        ]
        with TemporaryDirectory() as folder, mock.patch.object(caddy, "run_command", side_effect=replies), mock.patch.object(caddy, "check") as check:
            caddy.render_list_cases(mock.Mock(), Path(folder))
        return bool(check.call_args_list[0].args[4])

    def expected(self) -> str:
        caddy: Any = import_runner("stack_caddy")
        from scripts.stack import caddy as renderer

        return str(renderer.render(renderer.load_routes(Path(caddy.ROOT) / "compose" / "caddy" / "routes.txt")))

    def test_the_unterminated_word_reverse_proxy_is_not_a_configuration(self) -> None:
        self.assertFalse(self.control_credit("reverse_proxy"))

    def test_a_configuration_with_one_line_cut_is_not_credited(self) -> None:
        self.assertFalse(self.control_credit(self.expected().removesuffix("\n").rsplit("\n", 1)[0] + "\n"))

    def test_the_complete_configuration_is_credited(self) -> None:
        self.assertTrue(self.control_credit(self.expected()))

    def test_the_complete_configuration_beside_a_refusal_is_not_credited(self) -> None:
        self.assertFalse(self.control_credit(self.expected(), REFUSAL))


class MakeIsCreditedOnlyWithItsOwnWholeReply(unittest.TestCase):
    def test_the_refusal_of_the_command_inside_makes_own_report_is_read_from_that_call(self) -> None:
        for report in ("make: *** [group-up] Error 1\n", "make: *** [Makefile:137: group-up] Error 1\n"):
            with self.subTest(report=report):
                self.assertEqual("unknown_group", make_refusal("", results.line("unknown_group") + report, 2, "group-up"))

    def test_make_that_found_no_target_credits_no_refusal(self) -> None:
        self.assertIsNone(make_refusal("", "make: *** No rule to make target 'group-up'.  Stop.\n", 2, "group-up"))

    def test_any_other_reply_credits_no_refusal(self) -> None:
        refusal, report = results.line("unknown_group"), "make: *** [group-up] Error 1\n"
        for label, err, out, status, target in (
            ("a killed make", refusal + report, "", -9, "group-up"),
            ("the status of the recipe", refusal + report, "", 1, "group-up"),
            ("another target", refusal + report, "", 2, "group-down"),
            ("no row of the command", report, "", 2, "group-up"),
            ("a cut row", refusal.removesuffix("\n") + report, "", 2, "group-up"),
            ("a product beside the refusal", refusal + report, "synthetic\n", 2, "group-up"),
            ("a second row", refusal + refusal + report, "", 2, "group-up"),
            ("text after the report", refusal + report + "more\n", "", 2, "group-up"),
            ("a success row", SUCCESS + report, "", 2, "group-up"),
            ("a line of another kind before the row", "synthetic line\n" + refusal + report, "", 2, "group-up"),
        ):
            with self.subTest(label):
                self.assertIsNone(make_refusal(out, err, status, target))


def events_document(items: list[dict[str, Any]]) -> str:
    return json.dumps({"data": {"logsForRun": {"__typename": "EventConnection", "hasMore": False, "events": items}}})


ERROR = {"message": "synthetic reason", "stack": [], "causes": []}
STEP_FAILURE = {"__typename": "ExecutionStepFailureEvent", "message": "synthetic step failure", "error": ERROR}
RUN_FAILURE = {"__typename": "RunFailureEvent", "message": "synthetic failure", "error": ERROR}
PARTIAL_RUN_FAILURE = {"__typename": "RunFailureEvent", "message": "synthetic failure"}


@unittest.skipUnless(present("stack_dagster"), SKIPPED)
class DagsterStepQueryAsksAndChecksTheErrorOfEveryFailureEvent(unittest.TestCase):
    def errors(self, items: list[dict[str, Any]]) -> tuple[set[str], str]:
        dagster: Any = import_runner("stack_dagster")
        stack = object.__new__(dagster.Stack)
        with mock.patch.object(stack, "exchange", return_value=(200, events_document(items))) as exchange:
            found = stack.step_errors("synthetic_run")
        return found, repr(exchange.call_args)

    def test_a_run_failure_event_without_its_error_is_no_answer(self) -> None:
        self.assertEqual(set(), self.errors([STEP_FAILURE, PARTIAL_RUN_FAILURE])[0])

    def test_complete_failure_events_are_the_answer(self) -> None:
        self.assertEqual({"synthetic reason"}, self.errors([STEP_FAILURE, RUN_FAILURE])[0])

    def test_the_query_asks_the_error_of_every_error_event_and_not_of_the_step_failure_alone(self) -> None:
        asked = self.errors([STEP_FAILURE])[1]
        self.assertIn("ErrorEvent", asked)
        self.assertNotIn("on ExecutionStepFailureEvent", asked)


@unittest.skipUnless(present("stack_jobs_records"), SKIPPED)
class JobsRecordsQueryAsksAndChecksTheErrorOfEveryFailureEvent(unittest.TestCase):
    def verdict(self, items: list[dict[str, Any]]) -> object:
        from scripts.reply_reader import graphql_reply

        jobs: Any = import_runner("stack_jobs_records")
        return graphql_reply(events_document(items), jobs.EVENTS_SHAPE)

    def test_a_failure_event_with_only_its_type_is_no_answer_for_either_failure_type(self) -> None:
        from scripts.reply_reader import NoAnswer

        evaluation = {
            "__typename": "AssetCheckEvaluationEvent",
            "runId": "synthetic_run",
            "evaluation": {"checkName": "lineage_proof_output_has_rows", "success": True},
        }
        for name in ("ExecutionStepFailureEvent", "RunFailureEvent"):
            with self.subTest(name):
                self.assertIsInstance(self.verdict([evaluation, {"__typename": name}]), NoAnswer)

    def test_complete_failure_events_and_a_plain_event_are_an_answer(self) -> None:
        from scripts.reply_reader import Answer

        evaluation = {
            "__typename": "AssetCheckEvaluationEvent",
            "runId": "synthetic_run",
            "evaluation": {"checkName": "lineage_proof_output_has_rows", "success": True},
        }
        asked = [{key: value for key, value in event.items() if key != "message"} for event in (STEP_FAILURE, RUN_FAILURE)]
        self.assertIsInstance(self.verdict([evaluation, *asked, {"__typename": "LogMessageEvent"}]), Answer)

    def test_the_query_asks_the_error_member(self) -> None:
        jobs: Any = import_runner("stack_jobs_records")
        self.assertIn("ErrorEvent", jobs.EVENTS_QUERY)
        self.assertIn("error { message stack", jobs.EVENTS_QUERY)


if __name__ == "__main__":
    unittest.main()

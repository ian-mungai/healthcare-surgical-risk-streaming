"""The ingestion lane acts on a job or a run only inside the command that launched it, and only while every reply of that command was whole (clean slate).

Failure modes listed before the code (owner, Dec 4 2026: "A", clean slate only), each against the real raw copy and the real runner, with only the sockets
stood in, so every request is counted where it would leave the computer:

- A reply that is not whole after a launch is followed by a cancel, a delete, a terminate, a retry or a lookup, from the command or from its exit handlers.
- The command that ends after such a reply says nothing, says it in several texts, or names no token and no job; or it ends with exit 0.
- A whole, accepted run leaves its job or run running, or ends without the one clean line.
- A later command, or a hand-run command of the raw copy, acts on a job of an earlier token: without the launching command's secret, with another secret, or
  through a removed command (``cancel-owned``) or flag (``--held``).
- An exception in the middle of the run lets the teardown send a cancel or a terminate.
- The run token and the text that says what to check are printed only after the first launch request, so a killed command names nothing.
- The per-run secret reaches an argument, the environment, the console, the run's record, registry or journal, or the raw copy's start record (which keeps only
  its SHA-256 hash).
- The two named exceptions (owner, Dec 4 2026 08:1x PST: "A") are too narrow or too wide. (1) A whole Airbyte 401 to a read of a job whose only ID-shaped
  value is that job's own self-link (``/api/public/v1/jobs/<job>``) does not renew the token, or renews it more than once, or a 401 with another ID-shaped
  value, a second 401, a 401 that is not whole or a 401 to a cancel renews it and sends again. (2) The ``dagster/root_run_id`` tag of a whole run record still
  ends the command, or its UUID is let through from another tag, from outside the tags, or from a reply that is not whole.

The runner is untracked (``tests/e2e/ingestion_host.py``), so its tests run only where it is on disk.
"""

from __future__ import annotations

import ast
import contextlib
import functools
import hashlib
import inspect
import io
import json
import os
import sys
import tempfile
import textwrap
import types
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import results
from scripts.ingestion import raw_copy
from scripts.ingestion.raw_copy import JobLedger
from tests.fast import test_raw_copy
from tests.fast.record_support import FakeClock
from tests.fast.runner_import import import_runner, present, safe_execute
from tests.fast.test_wire_reader import run_helper

TOKEN = "abcd1234"  # noqa: S105 - the run token of a stand-in, no secret
SECRET = "5" * 64  # noqa: S105 - a stand-in secret of the launching command
OTHER_SECRET = "6" * 64  # noqa: S105 - a stand-in secret of a later command
DAGSTER_RUN = "11111111-1111-4111-8111-111111111111"
# The run that a re-executed Dagster run names as its root, in its tag ``dagster/root_run_id``.
ROOT_RUN = "22222222-2222-4222-8222-222222222222"
ROOT_TAG = "dagster/root_run_id"
# A whole 401 body whose only ID-shaped value is the asked job's own self-link.
SELF_LINK_401 = b'{"message":"the access token has expired","_links":{"self":{"href":"/api/public/v1/jobs/7"}}}'
NOTICE = "ingestion_host: NOT CLEAN:"
CLEAN = "ingestion_host: clean:"
TOKEN_LINE = f"ingestion_host: run token {TOKEN}: if this command does not end with the clean line, check the jobs of this token by hand\n"


class Airbyte:
    """Airbyte's API behind the raw copy's socket: one connection whose start makes job 7, which runs until a cancel. ``cut`` names the requests (method and
    path) whose reply is cut short; every request is counted in ``sent``, with what the console held when the first one was sent."""

    def __init__(self, *, cut: tuple[tuple[str, str], ...] = (), console: Callable[[], str] | None = None) -> None:
        self.cut, self.console = set(cut), console
        self.sent: list[tuple[str, str]] = []
        self.jobs: dict[int, str] = {}
        self.console_at_first_send: str | None = None
        # The number of requests sent up to and with the first one whose reply was cut.
        self.cut_at: int | None = None
        # The replies of status 401 that the next requests in ``refuse`` get, in order: a body is sent whole, None as a 401 that is cut short.
        self.unauthorized: list[bytes | None] = []
        self.refuse: set[tuple[str, str]] = {("GET", "/jobs/7")}
        # The number of requests sent up to and with the last one that got a 401.
        self.refused_at: int | None = None
        # When given, every request is also added here, beside the other services' requests, in the order sent.
        self.events: list[tuple[str, ...]] | None = None

    def __call__(self, method: str, target: str) -> bytes:
        path = target.removeprefix("/api/public/v1").partition("?")[0]
        if not self.sent and self.console is not None:
            self.console_at_first_send = self.console()
        self.sent.append((method, path))
        if self.events is not None:
            self.events.append(("airbyte", method, path))
        if (method, path) in self.cut:
            self.cut_at = len(self.sent) if self.cut_at is None else self.cut_at
            return test_raw_copy.cut_reply(b'{"jobId": 7, "status": "running"')
        if (method, path) in self.refuse and self.unauthorized:
            self.refused_at = len(self.sent)
            body = self.unauthorized.pop(0)
            if body is None:
                return f"HTTP/1.1 401 Synthetic\r\nContent-Length: {len(SELF_LINK_401) + 50}\r\n\r\n".encode() + SELF_LINK_401
            return test_raw_copy.framed(401, body)
        if path == "/applications/token":
            return test_raw_copy.framed(200, json.dumps(test_raw_copy.TOKEN_REPLY).encode())
        if method == "POST" and path == "/jobs":
            self.jobs[7] = "running"
            return test_raw_copy.framed(200, json.dumps(test_raw_copy.wire_job(7)).encode())
        if path == "/jobs":
            listing = test_raw_copy.wire_listing(*(test_raw_copy.wire_job(job, status) for job, status in sorted(self.jobs.items())))
            return test_raw_copy.framed(200, json.dumps(listing).encode())
        job = int(path.rsplit("/", 1)[-1])
        if method == "DELETE":
            self.jobs[job] = "cancelled"
        return test_raw_copy.framed(200, json.dumps({**test_raw_copy.wire_job(job, self.jobs.get(job, "running")), "rowsSynced": 1, "bytesSynced": 1}).encode())

    def after_cut(self) -> list[tuple[str, str]] | None:
        """The requests sent after the first one whose reply was cut, or None when none was cut."""
        return None if self.cut_at is None else self.sent[self.cut_at :]

    def deletes(self) -> int:
        return sum(1 for method, _ in self.sent if method == "DELETE")

    def after_refusal(self) -> list[tuple[str, str]] | None:
        """The requests sent after the last one that got a 401, or None when none got one."""
        return None if self.refused_at is None else self.sent[self.refused_at :]


def raw_copy_main(ledger: JobLedger, arguments: list[str], stdin: str = "") -> tuple[int, str, str]:
    """One command of the raw copy through its entry point, with ``stdin`` as its standard input and a clock that moves only when it sleeps."""
    out, err = io.StringIO(), io.StringIO()
    clock = FakeClock()
    with (
        mock.patch.object(raw_copy, "open_api", return_value=test_raw_copy.WireSendApi()),
        mock.patch.object(raw_copy, "open_ledger", return_value=ledger),
        # The host that the start asks for: the two endpoints that the deploy saved and an AIStor whose record says that it started.
        mock.patch.object(raw_copy, "open_endpoints", return_value=test_raw_copy.ENDPOINTS),
        mock.patch.object(raw_copy, "aistor_started", return_value=True),
        mock.patch("scripts.deadline.time.monotonic", clock.time),
        mock.patch("scripts.ingestion.raw_copy.time.sleep", clock.sleep),
        mock.patch("sys.stdin", io.StringIO(stdin)),
        contextlib.redirect_stdout(out),
        contextlib.redirect_stderr(err),
    ):
        try:
            code = raw_copy.main(arguments)
        except SystemExit as stop:
            # A usage error: the parser exits before any request.
            code = stop.code if type(stop.code) is int else 2
    return code, out.getvalue(), err.getvalue()


def started_job(test: unittest.TestCase) -> tuple[JobLedger, Airbyte, int]:
    """A start of job 7 by the raw copy with ``SECRET``: its ledger, its Airbyte and the number of requests that the start sent."""
    ledger = test_raw_copy.ledger_in(test)
    airbyte = Airbyte()
    test.enterContext(test_raw_copy.routed(airbyte))
    code, out, _ = raw_copy_main(ledger, ["start", "--bucket", test_raw_copy.BUCKET, "--run", TOKEN], f"{SECRET}\n")
    test.assertEqual((0, {"job": 7}), (code, json.loads(out or "{}")))
    return ledger, airbyte, len(airbyte.sent)


class RawCopySecretTest(unittest.TestCase):
    """The raw copy's start keeps the hash of the launching command's secret, and its wait, cancel and record act only for that secret."""

    def setUp(self) -> None:
        self.ledger, self.airbyte, self.started = started_job(self)

    def test_the_start_record_keeps_the_secret_s_hash_and_never_the_secret(self) -> None:
        kept = self.ledger.path.read_text()
        self.assertEqual((True, False), (hashlib.sha256(SECRET.encode()).hexdigest() in kept, SECRET in kept))

    def test_a_later_command_without_the_secret_or_with_another_one_sends_nothing_and_refuses_with_its_fixed_reason(self) -> None:
        # The job has ended, so a planted defect that lets a command act sends its first request and ends at once, instead of polling the job.
        self.airbyte.jobs[7] = "succeeded"
        for command in (["wait", "--job", "7"], ["cancel", "--job", "7"], ["record", "--job", "7"]):
            for stdin in ("", f"{OTHER_SECRET}\n", "not a secret\n", f"{SECRET}"):
                with self.subTest(command=command[0], stdin=stdin):
                    code, out, err = raw_copy_main(self.ledger, [*command, "--run", TOKEN], stdin)
                    self.assertEqual((1, "", "raw_copy refused: not_this_command\n", []), (code, out, err, self.airbyte.sent[self.started :]))

    def test_the_launching_command_s_secret_lets_its_cancel_send_one_delete(self) -> None:
        code, out, _ = raw_copy_main(self.ledger, ["cancel", "--job", "7", "--run", TOKEN], f"{SECRET}\n")
        self.assertEqual((0, {"job": 7, "status": "cancelled"}, 1), (code, json.loads(out or "{}"), self.airbyte.deletes()))

    def test_no_command_takes_the_secret_as_an_argument_and_the_recovery_commands_are_gone(self) -> None:
        for arguments in (
            ["cancel", "--job", "7", "--run", TOKEN, "--secret", SECRET],
            ["cancel-owned", "--run", TOKEN],
            ["cancel", "--job", "7", "--run", TOKEN, "--held"],
        ):
            with self.subTest(arguments=arguments[:2]):
                code, _, _ = raw_copy_main(self.ledger, arguments, f"{SECRET}\n")
                self.assertEqual((True, []), (code != 0, self.airbyte.sent[self.started :]))

    def test_a_reply_that_is_not_whole_in_a_wait_is_followed_by_no_request(self) -> None:
        self.airbyte.cut.add(("GET", "/jobs/7"))
        code, out, err = raw_copy_main(self.ledger, ["wait", "--job", "7", "--run", TOKEN, "--deadline-seconds", "60"], f"{SECRET}\n")
        self.assertEqual((1, "", "raw_copy refused: ownership_unconfirmed\n", [], 0), (code, out, err, self.airbyte.after_cut(), self.airbyte.deletes()))


class TokenRenewalTest(unittest.TestCase):
    """Named exception (1): a whole 401 to a read of job 7 whose only ID-shaped value is the job's own self-link renews the token once and repeats the read
    in the same command. Every near-miss ends the command with its refusal and sends nothing more."""

    def setUp(self) -> None:
        self.ledger, self.airbyte, self.started = started_job(self)
        self.airbyte.jobs[7] = "succeeded"

    def wait(self) -> tuple[int, str, str]:
        return raw_copy_main(self.ledger, ["wait", "--job", "7", "--run", TOKEN, "--deadline-seconds", "60"], f"{SECRET}\n")

    def test_a_whole_401_whose_only_id_is_the_asked_job_s_self_link_renews_the_token_once_and_repeats_the_read(self) -> None:
        self.airbyte.unauthorized.append(SELF_LINK_401)
        code, _, err = self.wait()
        token, read = ("POST", "/applications/token"), ("GET", "/jobs/7")
        # The raw copy's client holds a token from its start (``WireSendApi``), so the first send is the read itself; a wait on an ended job reads it
        # twice (its status, then the read that confirms it), and only the first read gets the 401.
        self.assertEqual((0, results.line("exited_0"), [read, token, read, read]), (code, err, self.airbyte.sent[self.started :]))

    def test_each_near_miss_of_the_self_link_401_ends_the_command_with_no_further_request(self) -> None:
        near_misses: dict[str, list[bytes | None]] = {
            "another job ID beside the self-link": [b'{"message":"expired","jobId":8,"_links":{"self":{"href":"/api/public/v1/jobs/7"}}}'],
            "another digit in the message": [b'{"message":"expired 2 minutes ago","_links":{"self":{"href":"/api/public/v1/jobs/7"}}}'],
            "a self-link to another job": [b'{"message":"expired","_links":{"self":{"href":"/api/public/v1/jobs/8"}}}'],
            "the self-link twice": [b'{"message":"expired","_links":{"self":{"href":"/api/public/v1/jobs/7"},"job":{"href":"/api/public/v1/jobs/7"}}}'],
            "the self-link spelled with escapes": [b'{"message":"expired","_links":{"self":{"href":"\\/api\\/public\\/v1\\/jobs\\/7"}}}'],
            "a second 401": [SELF_LINK_401, SELF_LINK_401],
            "a 401 that is not whole": [None],
        }
        for name, replies in near_misses.items():
            with self.subTest(name=name):
                # A new start for each case, so no case depends on what an earlier one left.
                self.setUp()
                self.airbyte.unauthorized = list(replies)
                code, out, err = self.wait()
                self.assertEqual((1, "", [], 0), (code, out, self.airbyte.after_refusal(), self.airbyte.deletes()))
                self.assertRegex(err, r"\Araw_copy refused: [a-z_]+\n\Z")

    def test_a_self_link_401_to_a_cancel_is_no_read_and_sends_no_second_delete(self) -> None:
        self.airbyte.jobs[7] = "running"
        self.airbyte.refuse = {("DELETE", "/jobs/7")}
        self.airbyte.unauthorized.append(SELF_LINK_401)
        code, _, _ = raw_copy_main(self.ledger, ["cancel", "--job", "7", "--run", TOKEN], f"{SECRET}\n")
        self.assertEqual((1, [], 1), (code, self.airbyte.after_refusal(), self.airbyte.deletes()))


def send_raw(context: Any, *arguments: str, **options: Any) -> tuple[int, dict[str, Any], str]:
    """A command of the raw copy through the command's gate, in the runner's form at hand: the gate's own ``raw_copy`` (the capability structure), or the
    host's ``raw_copy`` with the gate as its keyword (rounds 23 to 25)."""
    gate = context.evidence
    if callable(getattr(type(gate), "raw_copy", None)):
        found: tuple[int, dict[str, Any], str] = gate.raw_copy(*arguments, **options)
        return found
    found = context.host.raw_copy(*arguments, gate=gate, **options)
    return found


class RunnerHarness(unittest.TestCase):
    """Whole runs of the runner, through ``execute`` and its teardown, with the raw copy run for real and Dagster's helper run for real: only the two sockets
    are stood in. ``steps`` is replaced by each scenario."""

    def setUp(self) -> None:
        self.module = import_runner("ingestion_host")
        self.ledger = test_raw_copy.ledger_in(self)
        self.console = io.StringIO()
        self.airbyte = Airbyte(console=self.console.getvalue)
        self.dagster: list[str] = []
        self.dagster_cut = False
        # Tags that the run record gives besides the launch tag, and whether the record's reply is cut short.
        self.extra_tags: list[dict[str, str]] = []
        self.record_cut = False
        self.arguments: list[list[str]] = []
        self.inputs: list[str] = []
        self.context: Any = None
        # Every request to a service, in the order sent: Airbyte's, Dagster's (launch, record, terminate, with the run) and the host's group stop and job
        # pod deletion.
        self.events: list[tuple[str, ...]] = []
        self.airbyte.events = self.events
        self.clock = FakeClock()
        # The runs that the launches make, in order: the first is DAGSTER_RUN.
        self.run_ids = [DAGSTER_RUN, "33333333-3333-4333-8333-333333333333"]
        self.launched_runs: dict[str, tuple[str, str]] = {}
        # A hook run before each record reply (with the run and the number of record reads so far) and before each terminate reply (with the run).
        self.on_record: Callable[[str, int], None] | None = None
        self.on_terminate: Callable[[str], None] | None = None
        # The status that a record of a run that was not terminated gives, and whether a terminate ends the run (its record then says CANCELED).
        self.going_status = "STARTED"
        self.ends_on_terminate = True
        # With ``group``, the command manages the ingestion group: its cleanup stops the group and deletes Airbyte's ended job pods, whose replies are these.
        self.group = False
        self.group_reply: tuple[int, str] = (0, '{"status": "ok", "stopped": 1}\n')
        self.pods_reply: tuple[int, str] = (0, "job pods: result=done deleted=0 left=none kubectl=none\n")
        # The exit code of the group start (``scripts.stack.groups up``), which the stand-in admits before it answers.
        self.start_code = 0

    def network(self, args: list[str], *, stdin: str = "", mark: Callable[[], Any] | None = None, **_options: Any) -> tuple[int, str, str]:
        """Dagster's web server behind the runner's host helper: each launch makes the next run of ``run_ids``, whose record says ``going_status`` until a
        terminate. The host's job pod script answers ``pods_reply``."""
        self.arguments.append(list(args))
        if args[:3] == ["python3", "-I", "-"]:
            self.events.append(("host", "job pods"))
            return (*self.pods_reply, "")
        request = json.loads(stdin)
        query, variables = request["query"], request["variables"]
        if query == self.module.LAUNCH:
            if mark is not None:
                mark()
            self.dagster.append("launch")
            self.events.append(("dagster", "launch"))
            if self.dagster_cut:
                return 255, "", ""
            made = self.run_ids[len(self.launched_runs)]
            tag = variables["params"]["executionMetadata"]["tags"][0]["value"]
            self.launched_runs[made] = (tag, variables["params"]["selector"]["jobName"])
            reply: dict[str, Any] = {"data": {"launchRun": {"__typename": "LaunchRunSuccess", "run": {"runId": made}}}}
        elif query == self.module.RUN_QUERY:
            run = variables["id"]
            self.dagster.append("record")
            self.events.append(("dagster", "record", run))
            if self.on_record is not None:
                self.on_record(run, self.dagster.count("record"))
            status = "CANCELED" if self.ends_on_terminate and ("dagster", "terminate", run) in self.events else self.going_status
            tag, job = self.launched_runs[run]
            row = {"runId": run, "status": status, "jobName": job, "tags": [{"key": self.module.LAUNCH_TAG, "value": tag}, *self.extra_tags]}
            reply = {"data": {"runOrError": {"__typename": "Run", **row}}}
            if self.record_cut:
                body = json.dumps(reply).encode()
                cut = f"HTTP/1.1 200 Synthetic\r\nContent-Length: {len(body) + 50}\r\n\r\n".encode() + body
                return run_helper(args[2], args[3:], stdin, cut)
        elif "terminate" in query.lower():
            self.dagster.append("terminate")
            self.events.append(("dagster", "terminate", variables["id"]))
            if self.on_terminate is not None:
                self.on_terminate(variables["id"])
            reply = {"data": {"terminateRun": {"__typename": "TerminateRunSuccess", "run": {"runId": variables["id"]}}}}
        else:
            self.dagster.append("other")
            reply = {"data": {"runsOrError": {"__typename": "Runs", "results": []}}}
        return run_helper(args[2], args[3:], stdin, test_raw_copy.framed(200, json.dumps(reply).encode()))

    def in_code(self, args: list[str], *, stdin: str | None = None, mark: Callable[[], Any] | None = None, **_options: Any) -> tuple[int, str, str]:
        """The code location: each command of the raw copy runs for real, with the stdin that the runner gave it."""
        self.arguments.append(list(args))
        self.inputs.append(stdin or "")
        if mark is not None:
            mark()
        if args[:2] == ["python", "-c"] and args[2] == self.module.STOP_KEEPING_SCRIPT:
            self.events.append(("host", "group stop"))
            return (*self.group_reply, "")
        if args[:2] == ["python", "-c"] and args[2] == self.module.WANTED_WORKLOADS_SCRIPT:
            return 0, '{"status": "ok", "workloads": []}\n', ""
        if args[:4] == ["python", "-m", "scripts.stack.groups", "up"]:
            self.events.append(("host", "group start"))
            return self.start_code, "", ""
        if args[:3] != ["python", "-m", "scripts.ingestion.raw_copy"]:
            return 1, "", ""
        return raw_copy_main(self.ledger, list(args[3:]), stdin or "")

    def open_context(self, run: Any, scratch: Path) -> Any:
        module = self.module
        context = module.Context.__new__(module.Context)
        host = module.Host.__new__(module.Host)
        host.port = 1
        host.bucket = test_raw_copy.BUCKET
        host.run = self.network
        host.in_code = self.in_code
        self.host = host
        if "host" in inspect.signature(context.init_state).parameters:
            # The capability structure (owner, Dec 4 2026 11:33 PST): the gate alone holds the host; the context holds no reference to it.
            context.init_state(run, scratch, host)
        else:
            context.init_state(run, scratch)
            context.host = host
        if self.group:
            # Preflight verified the target and the group was started, so the cleanup stops it and deletes the ended job pods.
            context.stop_ingestion = context.target_verified = True
        self.context = context
        return context

    def execute(self, scenario: Callable[[Any], object], token: str = TOKEN, open_context: Callable[[Any, Path], Any] | None = None) -> tuple[int, str, Path]:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="clean_slate_")))
        record = self.module.new_record(self.module.RERUN)
        record.revision = "1" * 40
        run = self.module.new_run(record, folder, token=token)
        clock = self.clock
        with (
            test_raw_copy.routed(self.airbyte),
            mock.patch.object(self.module, "steps", scenario),
            mock.patch("scripts.deadline.time.monotonic", clock.time),
            mock.patch.object(self.module.time, "sleep", clock.sleep),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(self.console),
        ):
            code = self.module.execute(run, open_context or self.open_context, may_manage_group=self.group)
        return code, self.console.getvalue(), run.folder

    def observe(self, context: Any, held: bool = True) -> None:
        """One check of the run in texts of the runner's source: a run that observes nothing before its cleanup fails, so its exit code is not 0."""
        context.record.check("commands", "clean", self.module.CLEAN_EXPECTED, held, flags={"every reply of the command was whole and accepted": held})

    def notices(self, console: str) -> list[str]:
        return [line for line in console.splitlines() if line.startswith(NOTICE)]

    def start(self, context: Any) -> int:
        code, job, status = context.start_sync()
        self.assertEqual((0, 7, "ok"), (code, job, status))
        return int(job)


@unittest.skipUnless(present("ingestion_host"), "the ingestion runner is untracked and not on disk")
class RunnerCleanSlateTest(RunnerHarness):
    """The clean slate through the whole runner."""

    def test_a_reply_that_is_not_whole_after_the_start_ends_with_one_notice_and_no_further_request(self) -> None:
        def scenario(context: Any) -> None:
            self.start(context)
            # The start reads its job back, so the cut is of the first read after it: the wait's.
            self.airbyte.cut.add(("GET", "/jobs/7"))
            send_raw(context, "wait", "--job", "7", "--run", context.token)
            context.launch("record_load_job", {})

        code, console, _ = self.execute(scenario)
        notices = self.notices(console)
        self.assertEqual((True, 1, [], 0, []), (code != 0, len(notices), self.airbyte.after_cut(), self.airbyte.deletes(), self.dagster))
        self.assertIn(f"token={TOKEN}", notices[0])
        self.assertIn("airbyte_jobs=7", notices[0])
        self.assertNotIn(CLEAN, console)

    def test_a_dagster_launch_whose_reply_is_lost_ends_with_the_notice_and_no_lookup_terminate_or_cancel(self) -> None:
        self.dagster_cut = True

        def scenario(context: Any) -> None:
            self.start(context)
            context.launch("record_load_job", {})

        code, console, _ = self.execute(scenario)
        self.assertEqual((True, 1, ["launch"], 0), (code != 0, len(self.notices(console)), self.dagster, self.airbyte.deletes()))
        self.assertNotIn(CLEAN, console)

    def test_a_whole_accepted_run_cancels_its_job_terminates_its_run_and_ends_with_the_clean_line(self) -> None:
        def scenario(context: Any) -> None:
            self.start(context)
            self.assertNotEqual("", context.launch("record_load_job", {}))
            self.observe(context)

        code, console, _ = self.execute(scenario)
        self.assertEqual((0, 1, True, []), (code, self.airbyte.deletes(), "terminate" in self.dagster, self.notices(console)))
        self.assertTrue(console.splitlines()[-1].startswith(CLEAN), console)
        self.assertEqual("cancelled", self.airbyte.jobs[7])

    def test_an_exception_in_the_middle_of_the_run_sends_nothing_from_the_teardown(self) -> None:
        def scenario(context: Any) -> None:
            self.start(context)
            self.assertNotEqual("", context.launch("record_load_job", {}))
            raise OSError("synthetic failure in the middle of the run")

        sent = len(self.airbyte.sent)
        with contextlib.suppress(OSError):
            code, console, _ = self.execute(scenario)
        console = self.console.getvalue()
        self.assertEqual((0, False, 1), (self.airbyte.deletes(), "terminate" in self.dagster, len(self.notices(console))))
        self.assertGreater(len(self.airbyte.sent), sent)

    def test_a_later_command_given_an_earlier_token_sends_nothing(self) -> None:
        def first(context: Any) -> None:
            self.start(context)

        self.execute(first)
        self.airbyte.jobs[7] = "running"
        before = len(self.airbyte.sent)
        self.console = io.StringIO()
        self.airbyte.console = self.console.getvalue

        def later(context: Any) -> None:
            context.owned_jobs.append(7)
            send_raw(context, "cancel", "--job", "7", "--run", context.token)

        code, console, _ = self.execute(later)
        self.assertEqual((True, [], 1), (code != 0, self.airbyte.sent[before:], len(self.notices(console))))

    def test_the_notice_names_its_ids_on_the_console_only_and_never_in_the_record_or_the_log(self) -> None:
        # Owner, Dec 4 2026 09:14 PST: "A": the token line and the notice are console only. No file of the run (its record, log, journal or registry)
        # holds the notice or the Dagster run that it names.
        def scenario(context: Any) -> None:
            self.start(context)
            self.assertNotEqual("", context.launch("record_load_job", {}))
            self.airbyte.cut.add(("GET", "/jobs/7"))
            send_raw(context, "wait", "--job", "7", "--run", context.token)

        _, console, folder = self.execute(scenario)
        notices = self.notices(console)
        self.assertEqual(1, len(notices))
        self.assertIn(f"airbyte_jobs=7 dagster_runs={DAGSTER_RUN}", notices[0])
        files = {path.name: path.read_text(errors="replace") for path in folder.rglob("*") if path.is_file()}
        self.assertTrue({"record.json", "log.txt"} <= set(files), sorted(files))
        for marker in (DAGSTER_RUN, NOTICE, "airbyte_jobs=", "dagster_runs=", TOKEN_LINE.strip()):
            with self.subTest(marker=marker):
                self.assertEqual([], [name for name, text in files.items() if marker in text])

    def test_the_token_line_is_printed_before_the_first_launch_request(self) -> None:
        def scenario(context: Any) -> None:
            self.start(context)

        self.execute(scenario)
        self.assertEqual(1, self.console.getvalue().count(TOKEN_LINE))
        self.assertIn(TOKEN_LINE, self.airbyte.console_at_first_send or "")

    def test_the_secret_is_never_in_an_argument_the_console_the_record_the_registry_or_the_start_record(self) -> None:
        def scenario(context: Any) -> None:
            self.start(context)
            self.assertNotEqual("", context.launch("record_load_job", {}))

        _, console, folder = self.execute(scenario)
        secret = getattr(self.context, "secret", "")
        self.assertRegex(secret, r"\A[0-9a-f]{64}\Z")
        self.assertEqual([], [args for args in self.arguments if secret in " ".join(args)], "no argument of any command holds the secret")
        kept = "\n".join([console, *(" ".join(args) for args in self.arguments)])
        kept += "".join(path.read_text(errors="replace") for path in folder.rglob("*") if path.is_file())
        kept += self.ledger.path.read_text() + json.dumps(dict(os.environ))
        self.assertEqual((False, True), (secret in kept, hashlib.sha256(secret.encode()).hexdigest() in self.ledger.path.read_text()))
        self.assertIn(f"{secret}\n", self.inputs)


# The line that a command prints at its end when it never opened its context, so it launched nothing.
NOTHING_LAUNCHED = "ingestion_host: nothing launched:"


@unittest.skipUnless(present("ingestion_host"), "the ingestion runner is untracked and not on disk")
class CleanOnlyByProofTest(RunnerHarness):
    """Lead rule C1 (round 24): the command is clean only by proof. Every gated call whose result is not accepted (an expired deadline, a refused or
    unreadable reply, a False, an empty result, an exception) spoils the gate where it happens; after it no launch, cancel, stop, delete or credit is sent,
    and the command ends with the notice. The reviewer's probes of 1ee0e3c7 (1d-exact, 1e, 2d) count every request at the stand-ins."""

    def after(self, event: tuple[str, ...]) -> list[tuple[str, ...]]:
        """The requests sent after the first ``event``."""
        return self.events[self.events.index(event) + 1 :]

    def ends_not_clean(self, code: int, console: str) -> None:
        self.assertEqual((True, 1, False), (code != 0, len(self.notices(console)), CLEAN in console), console)

    def launched(self, context: Any, job: str = "record_load_job") -> str:
        run = context.launch(job, {})
        self.assertNotEqual("", run)
        return str(run)

    def test_a_cleanup_deadline_that_ends_exactly_in_a_wait_for_a_terminated_run_sends_nothing_more(self) -> None:
        # Probe 1d-exact (wait_final): the end of the run's record read is the cleanup deadline's last moment, the run is still going, so no final status.
        self.group, self.ends_on_terminate = True, False

        def at_the_end(_run: str, _reads: int) -> None:
            if any(event[:2] == ("dagster", "terminate") for event in self.events):
                self.clock.now += self.module.CLEANUP_RUN_SECONDS

        self.on_record = at_the_end

        def scenario(context: Any) -> None:
            self.start(context)
            self.launched(context)

        code, console, _ = self.execute(scenario)
        self.assertEqual([("dagster", "record", DAGSTER_RUN)], self.after(("dagster", "terminate", DAGSTER_RUN)))
        self.assertEqual(0, self.airbyte.deletes())
        self.ends_not_clean(code, console)

    def test_a_cleanup_deadline_that_ends_exactly_at_a_terminate_sends_no_second_terminate_and_nothing_more(self) -> None:
        # Probe 1d-exact (terminate): the first terminate's reply ends at the cleanup deadline, so the second run gets no terminate and nothing else is sent.
        self.group = True

        def at_the_end(run: str) -> None:
            if run == DAGSTER_RUN:
                self.clock.now += self.module.CLEANUP_RUN_SECONDS

        self.on_terminate = at_the_end

        def scenario(context: Any) -> None:
            self.start(context)
            self.launched(context)
            self.launched(context)

        code, console, _ = self.execute(scenario)
        self.assertEqual([], self.after(("dagster", "terminate", DAGSTER_RUN)))
        self.ends_not_clean(code, console)

    def test_a_job_deadline_that_ends_exactly_in_a_wait_launches_no_later_job(self) -> None:
        # Probe 1e: the wait for a run (Context.finish) ends at its deadline's last moment with the run still going; no later job is launched.
        def at_the_end(_run: str, reads: int) -> None:
            # The launch reads the run's record once; the wait's first read ends at the deadline.
            if reads == 2:
                self.clock.now += self.module.JOB_DEADLINE_SECONDS

        self.on_record = at_the_end

        def scenario(context: Any) -> None:
            self.start(context)
            context.finish(self.launched(context, "table_checks_job"))
            context.launch("table_checks_job", {})

        code, console, _ = self.execute(scenario)
        self.assertEqual(([], 0), (self.after(("dagster", "record", DAGSTER_RUN))[1:], self.airbyte.deletes()))
        self.assertEqual(1, self.dagster.count("launch"))
        self.ends_not_clean(code, console)

    def test_a_group_stop_that_is_refused_or_unreadable_deletes_no_job_pods(self) -> None:
        # Probe 2d: the group stop's reply is refused, or of no fixed form, so the job pods are not deleted after it.
        for name, reply in {"refused": (1, '{"status": "failed"}\n'), "unreadable": (0, "stopped\n")}.items():
            with self.subTest(reply=name):
                self.setUp()
                self.group, self.group_reply = True, reply
                code, console, _ = self.execute(self.start)
                self.assertEqual([], self.after(("host", "group stop")))
                self.ends_not_clean(code, console)

    def test_a_job_pod_deletion_that_is_refused_ends_with_the_notice(self) -> None:
        self.group, self.pods_reply = True, (1, "job pods: result=failed deleted=0 left=none kubectl=none\n")
        code, console, _ = self.execute(self.start)
        self.assertEqual([], self.after(("host", "job pods")))
        self.ends_not_clean(code, console)

    def test_a_whole_run_with_the_group_ends_with_the_clean_line_after_its_group_stop_and_job_pods(self) -> None:
        # Control: every reply accepted, so the cleanup sends the cancel, the terminate, the group stop and the job pod deletion, and ends clean.
        self.group = True

        def scenario(context: Any) -> None:
            self.start(context)
            self.launched(context)
            # A run must observe something before its cleanup, in texts of the runner's source, or it fails.
            self.observe(context)

        code, console, _ = self.execute(scenario)
        self.assertEqual((0, []), (code, self.notices(console)))
        self.assertEqual([("host", "group stop"), ("host", "job pods")], self.events[-2:])
        self.assertTrue(console.splitlines()[-1].startswith(CLEAN), console)

    def test_a_group_start_that_failed_part_way_sends_no_stop_and_the_notice_says_to_stop_the_group_by_hand(self) -> None:
        # Lead answer A (strict C1): the start was admitted and failed part way, so the gate is spoiled and no stop or job pod deletion is sent after it.
        self.group, self.start_code = True, 1

        def scenario(context: Any) -> None:
            context.evidence.run(functools.partial(self.module.start_ingestion_group, context))

        code, console, _ = self.execute(scenario)
        self.assertEqual([("host", "group start")], self.events)
        self.ends_not_clean(code, console)
        self.assertIn("and stop the ingestion group by hand if this command started it", self.notices(console)[0])

    def test_a_command_whose_check_failed_prints_no_clean_line(self) -> None:
        # Low 3: every reply was accepted, but a check failed, so the exit code is not 0 and the clean line is not printed.
        def scenario(context: Any) -> None:
            self.start(context)
            self.observe(context, held=False)
            raise self.module.Batch

        code, console, _ = self.execute(scenario)
        self.assertNotEqual(0, code)
        self.assertNotIn(CLEAN, console)
        self.assertEqual(1, len(self.notices(console)), console)

    def test_a_command_that_never_opened_its_context_prints_neither_the_clean_line_nor_the_notice(self) -> None:
        # Low 3: a refused configuration (blocked) or a failed open launches nothing: the command says that nothing was launched.
        for name, failure in {"blocked": self.module.ConfigurationError("synthetic"), "failed": OSError("synthetic")}.items():
            with self.subTest(open=name):
                self.setUp()

                def fail(_run: Any, _scratch: Path, failure: BaseException = failure) -> Any:
                    raise failure

                with contextlib.suppress(OSError):
                    self.execute(self.start, open_context=fail)
                console = self.console.getvalue()
                self.assertEqual((False, [], 1), (CLEAN in console, self.notices(console), console.count(NOTHING_LAUNCHED)), console)
                self.assertEqual([], self.events)

    def test_a_launched_run_whose_record_read_fails_is_named_in_the_notice_and_never_terminated(self) -> None:
        # Low 4: the launch reply was whole and named the run, so the notice names it, but the record read that proves it failed, so it is never acted on.
        self.record_cut = True

        def scenario(context: Any) -> None:
            self.start(context)
            context.launch("record_load_job", {})

        code, console, _ = self.execute(scenario)
        self.ends_not_clean(code, console)
        self.assertIn(f"dagster_runs={DAGSTER_RUN}", self.notices(console)[0])
        self.assertEqual(([], 0), (self.after(("dagster", "record", DAGSTER_RUN)), self.airbyte.deletes()))


# Probe 5 of the review of 2c471ec5: the reviewer's five ways around the gate, each in the source form of the runner it reviewed (2c471ec5) and, where lead
# rule C2 changed that line, in its form in the runner of C2. A mutation matches the runner exactly once in one of its forms.
NEW_TEARDOWN_STEP = (
    (
        "\n        if context.stop_ingestion and evidence.clean:\n",
        "\n        done.check(GROUP_STEP, functools.partial(new_unlisted_cleanup, context))\n        if context.stop_ingestion and evidence.clean:\n",
    ),
    (
        "\n            if context.stop_ingestion and evidence.clean:\n",
        "\n            done.check(GROUP_STEP, functools.partial(new_unlisted_cleanup, context))\n            if context.stop_ingestion and evidence.clean:\n",
    ),
)
FALL_OFF = (
    ("        return self.accept(False, {})\n", "        # fall off without return\n"),
    ("        return self._accept(False, {})\n", "        # fall off without return\n"),
)
CALLED_BEFORE_THE_GATE = (("evidence.gated(functools.partial(stop_ingestion_group, context))", "evidence.gated(stop_ingestion_group(context))"),)
STEP_NEVER_RUN = (
    (
        "context.evidence.gated(functools.partial(start_ingestion_group, context))()",
        "context.evidence.gated(functools.partial(start_ingestion_group, context))",
    ),
    (
        "context.evidence.run(functools.partial(start_ingestion_group, context))",
        "context.evidence.gated(functools.partial(start_ingestion_group, context))",
    ),
)
CANCEL_WITHOUT_GATE = (
    (
        'context.host.raw_copy("cancel", "--job", str(job), "--run", context.token, timeout=CLEANUP_JOB_SECONDS, gate=evidence)',
        'context.host.raw_copy("cancel", "--job", str(job), "--run", context.token, timeout=CLEANUP_JOB_SECONDS)',
    ),
    # The capability structure: the cancel goes through the gate's own raw_copy; the way around it is the host's raw copy, which the context no longer holds.
    (
        'evidence.raw_copy("cancel", "--job", str(job), "--run", context.token, timeout=CLEANUP_JOB_SECONDS)',
        'context.host.raw_copy("cancel", "--job", str(job), "--run", context.token, timeout=CLEANUP_JOB_SECONDS)',
    ),
)
# Python's own refusal of a call of ``Host.raw_copy`` that names no gate: the gate is a required keyword with no default (lead rule C2).
NO_GATE_KEYWORD = "required keyword-only argument: 'gate'"
NO_REFUSAL = "the runner has no such refusal"
INSTANCE = "i-0123456789abcdef0"


def reasons(raised: list[BaseException]) -> list[tuple[str, str]]:
    return [(type(error).__name__, str(error)) for error in raised]


class MutantHarness(RunnerHarness):
    """Whole runs of a copy of the runner with one mutation, and the readings that the gate's tests share."""

    def mutant(self, forms: tuple[tuple[str, str], ...]) -> Any:
        """A copy of the runner with one mutation, in the one source form that the runner holds exactly once, loaded as its own module: the harness then runs
        it whole (``self.module``)."""
        source = Path(str(self.module.__file__)).read_text()
        found = [(old, new) for old, new in forms if source.count(old) == 1]
        self.assertEqual(1, len(found), "the mutation matches the runner exactly once in one form")
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="mutant_")))
        path = folder / "ingestion_host.py"
        path.write_text(source.replace(*found[0]))
        name = f"tests.e2e.ingestion_host_mutant_{id(self)}"
        self.addCleanup(sys.modules.pop, name, None)
        self.module = safe_execute(path, name)
        return self.module

    def raised_by(self, name: str) -> list[BaseException]:
        """Every exception that the runner's function ``name`` raises, kept as it passes on."""
        raised: list[BaseException] = []
        real = getattr(self.module, name)

        def keeping(*args: Any, **kwargs: Any) -> Any:
            try:
                return real(*args, **kwargs)
            except BaseException as error:
                raised.append(error)
                raise

        self.enterContext(mock.patch.object(self.module, name, keeping))
        return raised

    def refusal(self, name: str) -> str:
        return str(getattr(self.module, name, NO_REFUSAL))

    def ends_not_clean(self, code: int, console: str) -> None:
        self.assertEqual((True, 1, False), (code != 0, len(self.notices(console)), CLEAN in console), console)

    def whole_run(self, context: Any) -> None:
        self.start(context)
        self.assertNotEqual("", context.launch("record_load_job", {}))
        self.observe(context)

    def host_events(self, *names: str) -> list[tuple[str, ...]]:
        return [event for event in self.events if event[0] == "host" and event[1] in names]

    def scratch_left(self) -> bool:
        """Whether the run's scratch folder is still there: a step that the gate refused in the teardown must not keep the registered folders."""
        return (Path(tempfile.gettempdir()) / f"ingestion_host_{TOKEN}").exists()


@unittest.skipUnless(present("ingestion_host"), "the ingestion runner is untracked and not on disk")
class GateRefusesEveryBypassTest(MutantHarness):
    """Lead rule C2 (round 25): the gate is enforced at run time, by type, not by a scan of the source. Each of the reviewer's five ways around the gate of
    2c471ec5 (probe 5) is applied to a copy of the runner, which then runs whole: each fails where it happens with its fixed reason, spoils the gate and sends
    nothing at the stand-ins, and the command ends with the notice. No test reads the runner's source for its structure: each failure mode below is met at
    run time.

    Failure modes, listed before the code:
    - A teardown step that is no step of the gate (a plain callable, a bool, a result) runs, or is refused without spoiling the gate.
    - A method of the gate falls off its end (an implicit None) or returns a value that ``accept`` did not judge, and its caller goes on.
    - A step that can start, stop or delete is called before the gate gets it (``gated(step(context))``), so it sends before any check.
    - A step that preflight made is never run, and the command goes on as if it ran.
    - A command of the raw copy that cancels is sent with no gate, through a default or an omitted keyword.
    - The gate makes a step of something that is not an uncalled callable, runs a step that it did not make, or runs one step twice.
    - A final reply at the deadline's last moment is refused, or one after it is accepted."""

    def test_a_new_teardown_step_that_is_no_step_of_the_gate_is_refused_and_sends_nothing(self) -> None:
        module = self.mutant(NEW_TEARDOWN_STEP)

        def new_unlisted_cleanup(_context: Any) -> bool:
            self.events.append(("host", "unlisted cleanup"))
            return True

        module.new_unlisted_cleanup = new_unlisted_cleanup
        raised = self.raised_by("tear_down")
        self.group = True
        code, console, _ = self.execute(self.whole_run)
        self.assertEqual([], self.host_events("unlisted cleanup", "group stop", "job pods"))
        self.assertEqual([("TypeError", self.refusal("STEP_REFUSED"))], reasons(raised))
        self.assertFalse(self.scratch_left())
        self.ends_not_clean(code, console)

    def test_a_gate_method_that_falls_off_its_end_spoils_with_the_fixed_reason_and_launches_nothing_more(self) -> None:
        module = self.mutant(FALL_OFF)

        def at_the_end(_run: str, reads: int) -> None:
            # The launch reads the run's record once; the wait's first read ends at the deadline with the run still going, so the wait's loop ends.
            if reads == 2:
                self.clock.now += module.JOB_DEADLINE_SECONDS

        self.on_record = at_the_end
        raised: list[BaseException] = []

        def scenario(context: Any) -> None:
            self.start(context)
            run = context.launch("table_checks_job", {})
            try:
                context.finish(run)
            except module.NotClean as error:
                raised.append(error)
                raise
            context.launch("table_checks_job", {})

        code, console, _ = self.execute(scenario)
        self.assertEqual((["launch", "record", "record"], 0), (self.dagster, self.airbyte.deletes()))
        self.assertEqual([("NotClean", self.refusal("NOT_JUDGED"))], reasons(raised))
        self.ends_not_clean(code, console)

    def test_a_step_called_before_the_gate_gets_it_is_refused_and_sends_nothing(self) -> None:
        self.mutant(CALLED_BEFORE_THE_GATE)
        raised = self.raised_by("tear_down")
        self.group = True
        code, console, _ = self.execute(self.whole_run)
        self.assertEqual([], self.host_events("group stop", "job pods"))
        self.assertEqual([("TypeError", self.refusal("OUTSIDE_STEP"))], reasons(raised))
        self.assertFalse(self.scratch_left())
        self.ends_not_clean(code, console)

    def test_a_preflight_step_that_is_made_and_never_run_stops_the_command_before_its_next_send(self) -> None:
        module = self.mutant(STEP_NEVER_RUN)
        self.group = True
        raised: list[BaseException] = []
        status = {"selection_is_fixed_sample": True, "destination_is_project_landing": True, "files": module.SAMPLE_FILES, "active_jobs": 0}
        self.enterContext(mock.patch.object(module, "healthy", lambda *_: True))
        self.enterContext(mock.patch.object(module, "web_port", lambda *_: 1))
        self.enterContext(mock.patch.object(module, "disk_of_host", lambda *_: "1 2"))

        nessie = mock.Mock(table_keys=lambda _branch: [], head=lambda _branch: "head")
        self.enterContext(mock.patch.object(module, "NessieCatalog", lambda *_: nessie))

        def scenario(context: Any) -> None:
            host = self.host
            network, in_code = host.run, host.in_code

            def run(args: list[str], **options: Any) -> tuple[int, str, str]:
                if args == ["cat", module.INSTANCE_ID_FILE]:
                    return 0, f"{INSTANCE}\n", ""
                return (0, "", "") if args[:2] == ["docker", "compose"] else network(args, **options)

            def code_location(args: list[str], **options: Any) -> tuple[int, str, str]:
                if args == ["printenv", "PLATFORM_COMMIT"]:
                    return 0, f"{'1' * 40}\n", ""
                if args[:4] == ["python", "-m", "scripts.ingestion.raw_copy", "status"]:
                    return 0, json.dumps(status) + "\n", ""
                return (0, "unset\n", "") if args[2:3] == [module.RECORD_DIRECTORY_SCRIPT] else in_code(args, **options)

            host.run, host.in_code, host.instance, host.compose = run, code_location, INSTANCE, ["docker", "compose"]
            host.pinned = False
            context.configuration = {"ENVIRONMENT": "dev"}
            context.store = mock.Mock(list_versions=lambda _prefix: [])
            context.nessie = nessie
            try:
                # The capability structure: the first send after the step left unrun is refused, also a read of preflight's own.
                module.preflight(context)
                self.start(context)
            except module.NotClean as error:
                raised.append(error)
                raise

        code, console, _ = self.execute(scenario)
        self.assertEqual(([("host", "job pods")], []), (self.events, self.airbyte.sent))
        self.assertEqual([("NotClean", self.refusal("UNRUN_STEP"))], reasons(raised))
        self.ends_not_clean(code, console)

    def test_a_cancel_without_the_gate_keyword_is_refused_and_sends_nothing(self) -> None:
        self.mutant(CANCEL_WITHOUT_GATE)
        raised = self.raised_by("end_airbyte_jobs")
        code, console, _ = self.execute(self.whole_run)
        self.assertEqual((0, []), (self.airbyte.deletes(), [args for args in self.arguments if "cancel" in args]))
        # Rounds 23 to 25: the gate is a required keyword of the host's raw copy. The capability structure: the context holds no host to send it through.
        self.assertEqual(1, len(raised))
        self.assertIn(
            (type(raised[0]).__name__, NO_GATE_KEYWORD in str(raised[0]) or "'host'" in str(raised[0])), {("TypeError", True), ("AttributeError", True)}
        )
        self.ends_not_clean(code, console)

    def test_a_command_of_the_raw_copy_that_can_cancel_is_refused_with_no_gate_and_sends_nothing(self) -> None:
        raised: list[BaseException] = []

        def scenario(context: Any) -> None:
            self.start(context)
            try:
                if callable(getattr(type(context.evidence), "raw_copy", None)):
                    context.evidence.raw_copy("cancel", "--job", "7")
                else:
                    context.host.raw_copy("cancel", "--job", "7", gate=None)
            except TypeError as error:
                raised.append(error)
                raise

        with contextlib.suppress(TypeError):
            self.execute(scenario)
        self.assertEqual((0, []), (self.airbyte.deletes(), [args for args in self.arguments if "cancel" in args]))
        self.assertEqual([("TypeError", self.refusal("UNGATED_COMMAND"))], reasons(raised))
        self.ends_not_clean(1, self.console.getvalue())

    def test_the_gate_makes_steps_only_of_an_uncalled_action_and_runs_only_its_own_steps_once(self) -> None:
        module = self.module

        def twice(gate: Any) -> None:
            step = gate.gated(lambda: True)
            gate.run_step(step)
            gate.run_step(step)

        bypasses: dict[str, Callable[[Any], object]] = {
            "a result": lambda gate: gate.gated(True),
            "nothing": lambda gate: gate.local(None),
            "a step of the gate": lambda gate: gate.gated(gate.local(lambda: True)),
            "a step made outside the gate": lambda gate: module.GatedStep(object(), gate, lambda: True, clean_first=True),
            "a plain callable to run": lambda gate: gate.run_step(lambda: True),
            "a step of another gate": lambda gate: gate.run_step(module.CommandGate().gated(lambda: True)),
            "a step run twice": twice,
        }
        for name, bypass in bypasses.items():
            with self.subTest(bypass=name):
                gate = module.CommandGate()
                with self.assertRaises(TypeError) as caught:
                    bypass(gate)
                self.assertEqual((self.refusal("STEP_REFUSED"), False), (str(caught.exception), gate.clean))

    def test_a_final_reply_at_the_deadline_s_last_moment_is_accepted_and_one_after_it_is_refused(self) -> None:
        # Not a finding (lead, round 25): ``Deadline.answered`` means "by the end", so a reply at the end's exact moment is in time, one after it is not.
        for name, late in {"at the end": 0.0, "after the end": 0.001}.items():
            with self.subTest(reply=name):
                self.setUp()
                self.going_status = "SUCCESS"

                def at_the_end(_run: str, reads: int, late: float = late) -> None:
                    if reads == 2:
                        self.clock.now += self.module.JOB_DEADLINE_SECONDS + late

                self.on_record = at_the_end

                def scenario(context: Any) -> None:
                    self.start(context)
                    self.assertEqual("SUCCESS", context.finish(context.launch("table_checks_job", {})).get("status"))
                    context.launch("table_checks_job", {})
                    self.observe(context)

                code, console, _ = self.execute(scenario)
                if late:
                    self.assertEqual((["launch", "record", "record"], 0), (self.dagster, self.airbyte.deletes()))
                    self.ends_not_clean(code, console)
                else:
                    self.assertEqual((0, 2, []), (code, self.dagster.count("launch"), self.notices(console)))
                    self.assertTrue(console.splitlines()[-1].startswith(CLEAN), console)


# Round 26: the review of eba5a3be (rejection 3), each finding in the form of the runner it reviewed and, where the capability structure changed that line, in
# its form there.
UNRUN_AT_THE_END = (
    (
        "                done.check(PODS_STEP, evidence.gated(functools.partial(remove_job_pods, context)))",
        "                evidence.gated(functools.partial(remove_job_pods, context))",
    ),
)
CONTAINER_WITHOUT_STEP = (
    (
        "            if context.spark_job_sent:\n                done.check(CONTAINER_STEP, evidence.local(context.host.remove_job_container))",
        "            if context.spark_job_sent:\n                context.host.remove_job_container()",
    ),
    (
        "            if context.spark_job_sent:\n                done.check(CONTAINER_STEP, evidence.local(functools.partial(remove_job_container, context)))",
        "            if context.spark_job_sent:\n                remove_job_container(context)",
    ),
)
NEW_DIRECT_STEP = (
    (
        "\n            if context.stop_ingestion and evidence.clean:\n",
        "\n            done.check(GROUP_STEP, evidence.gated(functools.partial(new_direct_cleanup, context)))\n"
        "            if context.stop_ingestion and evidence.clean:\n",
    ),
)
# A command of the host that a test sends straight, without a step handle.
DIRECT = ["python", "-c", "synthetic_direct_command"]


@unittest.skipUnless(present("ingestion_host"), "the ingestion runner is untracked and not on disk")
class CapabilityStructureTest(MutantHarness):
    """The capability structure of the gate (owner, Dec 4 2026 11:33 PST: "A"; issue #438, 3rd rejection of the clean-slate gate). The gate holds the only
    handles that can send; preflight, the cases and the teardown get a step handle from the gate that works only while the gate runs that step, and only
    while the gate is clean (a local handle, for the run's own cleanup, also after); credits change only inside the gate's one judge; every public method of
    the gate is judged; the command's exit refuses a step made and not run before it prints the clean line. Each finding of the review of eba5a3be is a run
    of the runner here.

    Failure modes, listed before the code:
    - A public method of the gate escapes the judge (an exemption list), so a credit such as a job's end changes on a spoiled gate.
    - A credit field is changed from outside the gate's judge.
    - A gated step made at the end of the teardown is never run, and the command still prints the clean line.
    - The job container is removed by a call that no step of the gate runs.
    - A gate step made with an object that is not a gate fails with another error than the gate's refusal.
    - A status read that names the run is sent with no gate.
    - The context, the gate or an object that they hold publicly reaches the host, so a new step function can send without a step handle.
    - A step handle still sends after its step returned, or on a gate that is not clean.
    - A read handle sends a start, a stop, a deletion or a command that it does not know as a read."""

    def record_text(self, folder: Path) -> str:
        return (folder / "record.json").read_text()

    def host_paths(self, roots: dict[str, Any]) -> list[str]:
        """Every path of public attributes, from the roots, that reaches the stand-in host, a method bound to it or one of its command functions (its ``run``
        and ``in_code``, which the harness sets): names that start with an underscore are the gate's and the host's own, by name."""
        host, found, seen = self.host, [], set()
        runners = [value for value in vars(host).values() if callable(value)]
        queue: list[tuple[str, Any]] = list(roots.items())
        plain = (str, bytes, int, float, bool, type(None), Path)
        while queue:
            path, value = queue.pop(0)
            if id(value) in seen or path.count(".") + path.count("[") > 5:
                continue
            seen.add(id(value))
            if value is host or getattr(value, "__self__", None) is host or (inspect.isroutine(value) and any(value == runner for runner in runners)):
                found.append(path)
                continue
            if isinstance(value, plain) or inspect.isroutine(value) or inspect.isclass(value) or inspect.ismodule(value):
                continue
            if isinstance(value, dict):
                queue += [(f"{path}[{key!r}]", item) for key, item in value.items()]
            elif isinstance(value, list | tuple | set | frozenset):
                queue += [(f"{path}[{index}]", item) for index, item in enumerate(value)]
            else:
                for name in dir(value):
                    if not name.startswith("_"):
                        with contextlib.suppress(Exception):
                            queue.append((f"{path}.{name}", getattr(value, name)))
        return found

    def test_every_public_method_of_the_gate_is_judged_with_no_exemption_list(self) -> None:
        gate_type = self.module.CommandGate
        public = sorted(name for name, value in vars(gate_type).items() if not name.startswith("_") and inspect.isfunction(value))
        self.assertFalse(hasattr(gate_type, "MECHANICS"), "no list of public methods is exempt from the judge")
        self.assertEqual([], [name for name in public if getattr(getattr(gate_type, name), "judged", False) is not True])
        self.assertLessEqual({"launch", "record", "wait_final", "terminate"}, set(public))

    def test_a_spoiled_gate_credits_no_job_end_and_no_credit_is_changed_from_outside_the_judge(self) -> None:
        gate = self.module.CommandGate(secret=SECRET)
        gate.spoil()
        took = getattr(gate, "took", None)
        if callable(took):
            with contextlib.suppress(Exception):
                took(("wait", "--job", "7", "--run", TOKEN), {"job": 7, "status": "succeeded"}, "ok")
        self.assertNotIn(7, gate.ended_jobs)
        for name in ("ended_jobs", "final", "named_runs", "runs", "proven", "launched"):
            with self.subTest(credit=name):
                self.assertIsInstance(getattr(gate, name), tuple | frozenset | types.MappingProxyType)

    def test_a_wait_reply_that_is_not_whole_credits_no_job_end(self) -> None:
        ended: list[set[int]] = []

        def scenario(context: Any) -> None:
            self.start(context)
            self.airbyte.cut.add(("GET", "/jobs/7"))
            try:
                send_raw(context, "wait", "--job", "7", "--run", context.token)
            finally:
                ended.append(set(context.evidence.ended_jobs))

        code, console, _ = self.execute(scenario)
        self.assertEqual([set()], ended)
        self.ends_not_clean(code, console)

    def test_a_step_made_and_left_unrun_at_the_end_of_the_teardown_ends_with_the_notice(self) -> None:
        self.mutant(UNRUN_AT_THE_END)
        self.group = True
        code, console, folder = self.execute(self.whole_run)
        self.assertEqual([], self.host_events("job pods"))
        self.ends_not_clean(code, console)
        self.assertIn(self.refusal("UNRUN_EXPECTED"), self.record_text(folder))

    def test_the_job_container_is_removed_only_by_a_step_of_the_gate(self) -> None:
        def sent_job(context: Any) -> None:
            self.start(context)
            context.spark_job_sent = True
            self.observe(context)

        for mutated in (False, True):
            with self.subTest(removal="a call outside the gate" if mutated else "control: the local step"):
                self.setUp()
                if mutated:
                    self.mutant(CONTAINER_WITHOUT_STEP)
                self.enterContext(mock.patch.object(self.module, "remove_owned", lambda *_: self.events.append(("host", "container removal"))))
                raised = self.raised_by("tear_down")
                self.execute(sent_job)
                if mutated:
                    self.assertEqual([], self.host_events("container removal"))
                    self.assertEqual([("TypeError", self.refusal("OUTSIDE_STEP"))], reasons(raised))
                else:
                    self.assertEqual(([("host", "container removal")], []), (self.host_events("container removal"), raised))

    def test_a_gate_step_made_with_anything_but_the_gate_s_maker_and_a_gate_is_the_gate_s_refusal(self) -> None:
        module = self.module
        for name, gate in {"a gate": module.CommandGate(), "no gate": object()}.items():
            with self.subTest(gate=name), self.assertRaises(TypeError) as caught:
                module.GatedStep(object(), gate, lambda: True, clean_first=True)
            self.assertEqual(self.refusal("STEP_REFUSED"), str(caught.exception))

    def test_a_status_read_that_names_the_run_is_refused_and_sends_nothing(self) -> None:
        raised: list[BaseException] = []

        def scenario(context: Any) -> None:
            try:
                if callable(getattr(type(context.evidence), "raw_copy", None)):
                    context.evidence.raw_copy("status", "--run", context.token)
                else:
                    context.host.raw_copy("status", "--run", context.token, gate=None)
            except TypeError as error:
                raised.append(error)
                raise

        with contextlib.suppress(TypeError):
            self.execute(scenario)
        self.assertEqual([], [args for args in self.arguments if "status" in args])
        self.assertEqual([("TypeError", self.refusal("UNGATED_COMMAND"))], reasons(raised))

    def test_no_public_attribute_of_the_context_or_the_gate_reaches_the_host(self) -> None:
        found: list[str] = []

        def scenario(context: Any) -> None:
            self.start(context)
            found.extend(self.host_paths({"context": context}))
            self.observe(context)

        self.execute(scenario)
        self.assertEqual([], found + self.host_paths({"context": self.context}))

    def test_a_new_step_function_that_calls_the_host_directly_cannot_send(self) -> None:
        module = self.mutant(NEW_DIRECT_STEP)

        def new_direct_cleanup(context: Any) -> bool:
            code: int = context.host.in_code(list(DIRECT))[0]
            return code == 0

        module.new_direct_cleanup = new_direct_cleanup
        self.group = True
        code, console, _ = self.execute(self.whole_run)
        self.assertEqual(([], []), ([args for args in self.arguments if args == DIRECT], self.host_events("group stop", "job pods")))
        self.ends_not_clean(code, console)

    def test_a_step_handle_works_only_while_its_step_runs_and_the_gate_is_clean(self) -> None:
        module = self.module
        probe = ["python", "-c", module.WANTED_WORKLOADS_SCRIPT]
        outcomes: dict[str, str] = {}

        def scenario(context: Any) -> None:
            gate = context.evidence
            kept: list[Any] = []

            def step() -> bool:
                kept.append(gate.handle())
                code: int = kept[0].in_code(list(probe))[0]
                return code == 0

            outcomes["in its step"] = str(gate.run(step))
            sent = len(self.arguments)
            try:
                kept[0].in_code(list(probe))
            except TypeError as error:
                outcomes["after its step"] = str(error)

            def spoiling() -> bool:
                handle = gate.handle()
                gate.spoil()
                handle.in_code(list(probe))
                return True

            try:
                gate.run(spoiling)
            except module.NotClean as error:
                outcomes["on a spoiled gate"] = str(error)
            outcomes["sent after its step"] = str(self.arguments[sent:])

        self.execute(scenario)
        self.assertEqual(
            {
                "in its step": "True",
                "after its step": self.refusal("OUTSIDE_STEP"),
                "on a spoiled gate": "this command is not clean, so it sends nothing more",
                "sent after its step": "[]",
            },
            outcomes,
        )

    def test_a_read_handle_sends_only_a_listed_read_and_refuses_any_other_command(self) -> None:
        module = self.module
        outcomes: dict[str, str] = {}

        def scenario(context: Any) -> None:
            reads = context.evidence.reader()
            outcomes["a listed read"] = str(reads.in_code(["python", "-c", module.WANTED_WORKLOADS_SCRIPT])[0])
            changes: dict[str, Callable[[], object]] = {
                "a group start": lambda: reads.in_code(["python", "-m", "scripts.stack.groups", "up", "ingestion"]),
                "a command that is not listed": lambda: reads.in_code(["echo", "synthetic"]),
                "the job pod deletion": lambda: reads.run(["python3", "-I", "-", "--namespace", "airbyte"]),
                "the container removal": lambda: reads.remove_job_container(),
                "a folder made": lambda: reads.make_folder("/synthetic"),
            }
            for name, change in changes.items():
                try:
                    change()
                    outcomes[name] = "sent"
                except TypeError as error:
                    outcomes[name] = str(error)

        self.execute(scenario)
        refused = self.refusal("READ_ONLY")
        self.assertEqual(
            {"a listed read": "0"}
            | dict.fromkeys(("a group start", "a command that is not listed", "the job pod deletion", "the container removal", "a folder made"), refused),
            outcomes,
        )
        self.assertEqual(([], []), (self.host_events("group start", "job pods"), [args for args in self.arguments if "echo" in args]))


@unittest.skipUnless(present("ingestion_host"), "the ingestion runner is untracked and not on disk")
class PortAndMarkTest(MutantHarness):
    """Round 27, the review of aec183d6: the web port changes only through the gate while the command is clean (Low 1), and a read handle marks nothing
    (Info)."""

    def test_the_web_port_is_set_only_through_the_gate_while_the_command_is_clean(self) -> None:
        module = self.module
        outcomes: dict[str, str] = {}

        def scenario(context: Any) -> None:
            gate = context.evidence
            setter = getattr(gate, "use_web_port", None)
            outcomes["the gate, clean"] = str(setter(7)) if callable(setter) else "the gate has no setter of the port"
            outcomes["port after the gate"] = str(self.host.port)
            try:
                gate.reader().use_web_port(9)
                outcomes["a read handle"] = "set"
            except TypeError as error:
                outcomes["a read handle"] = str(error)
            except AttributeError:
                # Round 28 (review of b258f701, Medium 1): the host's setter is private, so no handle finds it.
                outcomes["a read handle"] = "the host has no public setter of the port"
            outcomes["port after the read handle"] = str(self.host.port)
            gate.spoil()
            try:
                outcomes["the gate, spoiled"] = str(setter(9)) if callable(setter) else "the gate has no setter of the port"
            except module.NotClean as error:
                outcomes["the gate, spoiled"] = str(error)
            outcomes["port after the spoiled call"] = str(self.host.port)

        self.execute(scenario)
        self.assertEqual(
            {
                "the gate, clean": "True",
                "port after the gate": "7",
                "a read handle": "the host has no public setter of the port",
                "port after the read handle": "7",
                "the gate, spoiled": "this command is not clean, so it sends nothing more",
                "port after the spoiled call": "7",
            },
            outcomes,
        )

    def test_a_read_handle_refuses_a_mark_and_sends_nothing(self) -> None:
        module = self.module
        outcomes: dict[str, str] = {}
        marked: list[bool] = []

        def mark() -> Callable[[], None]:
            marked.append(True)
            return lambda: None

        def scenario(context: Any) -> None:
            sent = len(self.arguments)
            try:
                code: int = context.evidence.reader().in_code(["python", "-c", module.WANTED_WORKLOADS_SCRIPT], mark=mark)[0]
                outcomes["a read with a mark"] = f"sent with exit {code}"
            except TypeError as error:
                outcomes["a read with a mark"] = str(error)
            outcomes["sent"] = str(self.arguments[sent:])

        self.execute(scenario)
        self.assertEqual(({"a read with a mark": self.refusal("READ_ONLY"), "sent": "[]"}, []), (outcomes, marked))

    def test_a_read_handle_refuses_the_mark_keyword_also_when_it_is_none(self) -> None:
        # Round 28 (review of b258f701, Info 3): a read takes no mark keyword at all.
        module = self.module
        outcomes: dict[str, str] = {}

        def scenario(context: Any) -> None:
            sent = len(self.arguments)
            try:
                code: int = context.evidence.reader().in_code(["python", "-c", module.WANTED_WORKLOADS_SCRIPT], mark=None)[0]
                outcomes["a read with mark=None"] = f"sent with exit {code}"
            except TypeError as error:
                outcomes["a read with mark=None"] = str(error)
            outcomes["sent"] = str(self.arguments[sent:])

        self.execute(scenario)
        self.assertEqual({"a read with mark=None": self.refusal("READ_ONLY"), "sent": "[]"}, outcomes)


def host_changes(host: type) -> list[str]:
    """Each public method of the host's class that changes the host object: it assigns to, deletes or sets an attribute of ``self``, itself or through a
    method of the class that it calls on ``self`` (``__init__`` aside)."""
    tree = ast.parse(textwrap.dedent(inspect.getsource(host)))
    owner = next(node for node in tree.body if isinstance(node, ast.ClassDef))
    methods = {item.name: item for item in owner.body if isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef)}

    def of_self(node: ast.AST) -> bool:
        return any(isinstance(inner, ast.Attribute) and isinstance(inner.value, ast.Name) and inner.value.id == "self" for inner in ast.walk(node))

    def of_self_name(node: ast.AST) -> bool:
        return isinstance(node, ast.Name) and node.id == "self"

    def direct(method: ast.AST) -> bool:
        for inner in ast.walk(method):
            if isinstance(inner, ast.Assign | ast.Delete):
                targets: list[ast.expr] = list(inner.targets)
            elif isinstance(inner, ast.AugAssign | ast.AnnAssign):
                targets = [inner.target]
            else:
                targets = []
            setter = isinstance(inner, ast.Call) and isinstance(inner.func, ast.Name) and inner.func.id in {"setattr", "delattr"}
            if any(of_self(target) for target in targets) or (setter and isinstance(inner, ast.Call) and bool(inner.args) and of_self_name(inner.args[0])):
                return True
        return False

    def called(method: ast.AST) -> set[str]:
        calls = [inner.func for inner in ast.walk(method) if isinstance(inner, ast.Call) and isinstance(inner.func, ast.Attribute)]
        return {func.attr for func in calls if isinstance(func.value, ast.Name) and func.value.id == "self" and func.attr in methods} - {"__init__"}

    def changes(name: str, seen: set[str]) -> bool:
        if name in seen:
            return False
        seen.add(name)
        return direct(methods[name]) or any(changes(other, seen) for other in called(methods[name]))

    return sorted(name for name in methods if not name.startswith("_") and changes(name, set()))


@unittest.skipUnless(present("ingestion_host"), "the ingestion runner is untracked and not on disk")
class HostReachTest(MutantHarness):
    """Round 28, the review of b258f701 (Medium 1): no step handle, gated, local or read, reaches a method of the host that changes the host; the gate's own
    setter of the web port is the only path to it."""

    def test_every_public_method_of_the_host_is_listed_and_none_that_a_handle_reaches_changes_the_host(self) -> None:
        module = self.module
        public = sorted(name for name, value in vars(module.Host).items() if not name.startswith("_") and callable(value))
        lists = {name: frozenset(getattr(module, name, frozenset())) for name in ("READ_METHODS", "LOCAL_METHODS", "CHANGE_METHODS")}
        listed = frozenset().union(*lists.values())
        reachable = frozenset(getattr(module, "HANDLE_METHODS", frozenset()))
        self.assertEqual(
            {
                "a public method in no list or in two": [],
                "a listed name that the host does not have": [],
                "a difference between what a handle forwards and the lists": [],
                "a method that a handle reaches and that changes the host": [],
                "a public method that changes the host": [],
            },
            {
                "a public method in no list or in two": [name for name in public if sum(name in group for group in lists.values()) != 1],
                "a listed name that the host does not have": sorted(listed - set(public)),
                "a difference between what a handle forwards and the lists": sorted(reachable ^ listed),
                "a method that a handle reaches and that changes the host": [name for name in host_changes(module.Host) if name in reachable],
                "a public method that changes the host": host_changes(module.Host),
            },
        )

    def attempts(self, call: Callable[[Any], object], errors: tuple[type[BaseException], ...], name: Callable[[BaseException], str]) -> dict[str, str]:
        """``call`` on a gated, a read and a local step handle, in that order (a refusal makes the command not clean, and a gated handle needs a clean
        command), each with its outcome and the host's port after it."""
        outcomes: dict[str, str] = {}

        def attempt(kind: str, handle: Callable[[], Any]) -> None:
            try:
                call(handle())
                outcomes[kind] = "sent"
            except errors as error:
                outcomes[kind] = name(error)
            outcomes[f"port after the {kind} handle"] = str(self.host.port)

        def scenario(context: Any) -> None:
            gate = context.evidence
            attempt("gated", gate.handle)
            attempt("read", gate.reader)

            def local() -> bool:
                attempt("local", gate.handle)
                return True

            gate.run_local(local)

        self.execute(scenario)
        return outcomes

    def test_no_handle_reaches_the_hosts_setter_of_the_web_port(self) -> None:
        outcomes = self.attempts(lambda handle: handle.use_web_port(0), (AttributeError, TypeError), lambda error: type(error).__name__)
        self.assertEqual({f"{key}{kind}{tail}": value for kind in ("gated", "read", "local") for key, tail, value in (
            ("", "", "AttributeError"), ("port after the ", " handle", "1"))}, outcomes)  # fmt: skip

    def test_no_handle_forwards_a_public_method_of_the_host_that_no_list_names(self) -> None:
        module = self.module

        def retarget(host: Any, port: int) -> bool:
            # A public method that no list names, and that changes the host.
            host.port = port
            return True

        self.enterContext(mock.patch.object(module.Host, "retarget", retarget, create=True))
        outcomes = self.attempts(lambda handle: handle.retarget(5), (TypeError,), str)
        reason = self.refusal("UNLISTED_METHOD")
        self.assertEqual({f"{key}{kind}{tail}": value for kind in ("gated", "read", "local") for key, tail, value in (
            ("", "", reason), ("port after the ", " handle", "1"))}, outcomes)  # fmt: skip


@unittest.skipUnless(present("ingestion_host"), "the ingestion runner is untracked and not on disk")
class RunnerNamedExceptionsTest(RunnerHarness):
    """The two named exceptions through the whole runner: each passes on its exact form and each near-miss ends the command with the one notice and no
    further request."""

    def run_through(self, unauthorized: tuple[bytes | None, ...] | None = None) -> tuple[int, str]:
        """A start, a wait when ``unauthorized`` is given, and a launch with its record. ``unauthorized`` are the 401 replies of the wait's reads (the start
        reads its job back first, so they are armed after it), and the job has ended by then, so the wait reads it once."""

        def scenario(context: Any) -> None:
            self.start(context)
            if unauthorized is not None:
                self.airbyte.jobs[7], self.airbyte.unauthorized = "succeeded", list(unauthorized)
                send_raw(context, "wait", "--job", "7", "--run", context.token)
            context.launch("record_load_job", {})
            self.observe(context)

        code, console, _ = self.execute(scenario)
        return code, console

    def test_a_self_link_401_in_the_wait_renews_once_and_the_run_ends_clean(self) -> None:
        _, console = self.run_through((SELF_LINK_401,))
        renewed = [("POST", "/applications/token"), ("GET", "/jobs/7")]
        self.assertEqual(([], renewed), (self.notices(console), (self.airbyte.after_refusal() or [])[:2]))
        self.assertTrue(console.splitlines()[-1].startswith(CLEAN), console)

    def test_a_second_401_in_the_wait_ends_with_the_notice_and_no_further_request(self) -> None:
        code, console = self.run_through((SELF_LINK_401, SELF_LINK_401))
        self.assertEqual((True, 1, [], 0, []), (code != 0, len(self.notices(console)), self.airbyte.after_refusal(), self.airbyte.deletes(), self.dagster))

    def test_a_run_record_whose_root_run_id_tag_names_another_run_is_accepted_and_the_run_ends_clean(self) -> None:
        self.extra_tags = [{"key": ROOT_TAG, "value": ROOT_RUN}]
        _, console = self.run_through()
        self.assertEqual(([], True, 1), (self.notices(console), "terminate" in self.dagster, self.airbyte.deletes()))
        self.assertTrue(console.splitlines()[-1].startswith(CLEAN), console)

    def test_each_near_miss_of_the_root_run_id_tag_ends_with_the_notice_and_no_further_request(self) -> None:
        near_misses: dict[str, tuple[list[dict[str, str]], bool]] = {
            "the root's UUID in another tag": ([{"key": "dagster/parent_run_id", "value": ROOT_RUN}], False),
            "the root's UUID in another tag beside the root tag": ([{"key": ROOT_TAG, "value": ROOT_RUN}, {"key": "note", "value": ROOT_RUN}], False),
            "the root's UUID inside a longer tag value": ([{"key": ROOT_TAG, "value": ROOT_RUN}, {"key": "note", "value": f"after {ROOT_RUN}"}], False),
            "the root tag with a value that is no UUID beside a UUID": ([{"key": ROOT_TAG, "value": "x"}, {"key": "note", "value": ROOT_RUN}], False),
            "a record that is not whole and holds the root tag": ([{"key": ROOT_TAG, "value": ROOT_RUN}], True),
        }
        for name, (tags, cut) in near_misses.items():
            with self.subTest(name=name):
                self.setUp()
                self.extra_tags, self.record_cut = tags, cut
                code, console = self.run_through()
                refused = self.dagster.index("record")
                self.assertEqual((True, 1, [], 0), (code != 0, len(self.notices(console)), self.dagster[refused + 1 :], self.airbyte.deletes()))
                self.assertNotIn(CLEAN, console)


if __name__ == "__main__":
    unittest.main()

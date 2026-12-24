"""Part B of the shared tool-reply module (card "Shared tool-reply module: no runner parses a tool's reply itself"): each runner that read a tool's reply itself
reads it through ``tests/fast/tool_reply.py``. Each case below failed on the runner as it was before part B (the fail-first of its item) and passes on the
module's reader; the stand-ins are synthetic.

- Item 1: the preflight numbers of ``stack_groups``, ``stack_postgres`` and ``secret_sinks``, the socket group's number, the HTTP status of ``secret_sinks``.
- Item 2: the joined gate's submit replies, a recap with a count twice (``stack_joined``, ``stack_postgres``, ``secret_sinks``) and the old order's deadline,
  which counted a slow ownership read after a fast Ansible failure.
- Item 3: the partial output of a command that passed its deadline (``stack_postgres``, ``stack_nessie``, ``stack_kafka``, ``stack_openbao``,
  ``stack_airbyte``, ``record_load``).
- Item 4: the memory column of ``docker stats`` (``stack_jobs_records``, ``stack_replay``, ``stack_joined``).
- Item 6: an image probe, or a one-off, that never ran has no exit code in the record (``stack_groups``).
- Fix round 2 (T1 to T4): a refusal in the partial output of a deadline is no refusal (``stack_postgres``, ``stack_airbyte``, ``secret_sinks``,
  ``catalog_proof``), every reader of a deadline keeps what arrived for the search, ``stack_nessie`` and ``catalog_proof`` read their numbers through the
  module and a topic of ``stack_kafka`` is read only from its own whole description.
- Fix round 3: a case that expects success takes exit 0 alone (``secret_sinks``), a diagnostic beside a whole reply is no reply of ``stack_kafka``,
  ``stack_monitoring`` and ``stack_dagster``, and a blank line of a listing is a row of another form.
- Fix round 4: a reply of ``stack_kafka`` with a partition, a port or a topic name twice is no reply, a cut or padded line is none in any listing, a topic is
  missing only by the empty reply of exit 0 under ``--if-exists``, and a setting whose value is a list is read.
"""

from __future__ import annotations

import subprocess
import tempfile
import unittest
from collections.abc import Callable, Sequence
from pathlib import Path
from subprocess import CompletedProcess
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import results
from tests.fast import host_target, run_registry
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import import_runner, present
from tests.fast.test_runner_minimal_runners import SKIPPED
from tests.fast.tool_reply import passed_deadline, timed_out_reply

WHOLE_RECAP = "localhost                  : ok=3    changed=0    unreachable=0    failed=0    skipped=1    rescued=0    ignored=0   \n"
# The recap of a run with a failed task, which a second count of the line hid from the old reader: the first ``failed=0`` was read and the second never.
REPEATED_RECAP = "localhost                  : ok=3    changed=0    unreachable=0    failed=0    failed=2    skipped=1    rescued=0    ignored=0   \n"
# The recap of a playbook that one task ended.
FAILED_RECAP = "localhost                  : ok=3    changed=0    unreachable=0    failed=1    skipped=1    rescued=0    ignored=0   \n"
DEADLINE = subprocess.TimeoutExpired(["ssh"], 1.0, output=b"part of the reply", stderr=b"synthetic-leaked-value\n")


def socket_tables(rows: Sequence[str], rows_v6: Sequence[str] = ()) -> str:
    """``cat /proc/net/tcp /proc/net/tcp6`` as Linux writes it (read on the project's Ubuntu machine on Dec 22 2026): each table with its header and its rows
    numbered from 0. The lines of the first table are filled with spaces to 149 characters, those of the second end at their last field. A row is given up
    to its state."""
    rest = "00000000:00000000 00:00000000 00000000     0        0 6697 1 0000000000000000 100 0 0 10 0"
    queues = "st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode"
    first = [f"  sl  local_address rem_address   {queues}", *(f"{number:4d}: {row} {rest}" for number, row in enumerate(rows))]
    second = [f"  sl  {'local_address':<38}{'remote_address':<38}{queues}", *(f"{number:4d}: {row} {rest}" for number, row in enumerate(rows_v6))]
    return "".join(f"{line:<149}\n" for line in first) + "".join(f"{line}\n" for line in second)


class Clock:
    """A clock of the ``time`` module that the test moves by hand."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def checks(record: Any) -> dict[str, dict[str, Any]]:
    """The keywords of each check that a stand-in record took, by its case, with ``passed``."""
    found: dict[str, dict[str, Any]] = {}
    for call in record.check.call_args_list:
        found[call.args[0]] = {"passed": call.args[3], **call.kwargs}
    return found


def stand_in_record() -> mock.Mock:
    record = mock.Mock()
    record.check.side_effect = lambda _case, _kind, _expected, passed, **_: passed
    return record


def replying(*rules: tuple[tuple[str, ...], int, str, str]) -> Callable[..., CompletedProcess[str]]:
    """The project's launcher as a stand-in: the first rule whose words are all arguments gives the exit code and the two streams, apart; every other command
    exits 0 with no text. A runner is tested through its own command layer, so a stream that the layer drops is dropped here too."""

    def command(program: str, arguments: Sequence[str], **_: Any) -> CompletedProcess[str]:
        words = [program, *arguments]
        for marks, code, out, err in rules:
            if all(mark in words for mark in marks):
                return CompletedProcess(words, code, out, err)
        return CompletedProcess(words, 0, "", "")

    return command


def real_stack(runner: Any, registry: Any = None) -> Any:
    """The runner's own ``Stack`` on its own local command layer, with a stand-in record."""
    folder = Path("/synthetic")
    if runner.__name__.endswith("stack_monitoring"):
        return runner.Stack(runner.Local(folder, folder, [], {}, "synthetic", registry or gate_record()), stand_in_record(), "synthetic", registry)
    return runner.Stack(runner.Local(folder, folder, "synthetic", registry or gate_record()), stand_in_record(), "synthetic", registry)


@unittest.skipUnless(present("stack_groups"), SKIPPED)
class GroupsReadThroughTheModule(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_groups")

    def preflight(self, out: str, err: str = "") -> bool:
        record = stand_in_record()
        with (
            mock.patch.object(self.runner, "run_command", return_value=CompletedProcess(["docker"], 0, out, err)),
            mock.patch.object(self.runner, "needed_mib", return_value=(1, 1)),
        ):
            return bool(self.runner.preflight(record, gate_record()))

    def test_item_1_the_preflight_takes_only_one_whole_number_line(self) -> None:
        self.assertTrue(self.preflight("8589934592\n"))
        for label, out, err in (
            ("a cut number", "8589934592", ""),
            ("padding", " 8589934592\n", ""),
            ("a warning beside it", "8589934592\n", "WARNING: synthetic\n"),
            ("a leading zero", "08589934592\n", ""),
        ):
            with self.subTest(label):
                self.assertFalse(self.preflight(out, err))

    def built(self, build_code: int, probe: tuple[int, str, str] | None) -> dict[str, Any]:
        groups = mock.Mock()
        groups.record, groups.registry = stand_in_record(), gate_record()
        sent: list[list[str]] = []

        def launch(_registry: Any, _read: Any, _entries: Any, send: Any) -> Any:
            return send()

        def run(program: str, words: list[str], **_: Any) -> CompletedProcess[str]:
            sent.append(words)
            return CompletedProcess([program, *words], build_code, "", "")

        with (
            mock.patch.object(self.runner.admitted_launch, "launch", launch),
            mock.patch.object(self.runner, "run_command", side_effect=run),
            mock.patch.object(self.runner, "one_off", return_value=probe),
        ):
            self.runner.build_image(groups, f"synthetic:{groups.registry.run}")
        return checks(groups.record)["image build"]

    def test_item_6_a_probe_that_never_ran_has_no_exit_code_in_the_record(self) -> None:
        """The build failed, so the probe was never launched: the record holds the build's exit code alone (low of the built-images lane, 7df6fce0)."""
        found = self.built(1, (0, "", ""))
        self.assertFalse(found["passed"])
        self.assertEqual({"build exit code": 1}, found["exits"])

    def test_item_6_a_probe_whose_launch_was_refused_has_no_exit_code_in_the_record(self) -> None:
        found = self.built(0, None)
        self.assertFalse(found["passed"])
        self.assertEqual({"build exit code": 0}, found["exits"])

    def test_item_6_control_a_probe_that_ran_has_its_exit_code(self) -> None:
        lines = "".join(f"{line}\n" for line in self.runner.IMAGE_PROBE_LINES)
        found = self.built(0, (0, lines, ""))
        self.assertTrue(found["passed"])
        self.assertEqual({"build exit code": 0, "image probe exit code": 0}, found["exits"])

    def test_item_6_a_one_off_whose_name_was_taken_gives_no_reply(self) -> None:
        groups = mock.Mock()
        groups.registry.add.return_value = SimpleNamespace(label="synthetic.owner=1")
        with mock.patch.object(self.runner.admitted_launch, "launch", side_effect=self.runner.admitted_launch.NameTaken("x")):
            self.assertIsNone(self.runner.one_off(groups, "synthetic-probe", ["alpine:3.20", "true"]))
        groups.refused.assert_called_once_with()

    def test_item_6_a_socket_probe_that_never_ran_has_no_exit_code_in_the_record(self) -> None:
        groups = mock.Mock()
        groups.record = stand_in_record()
        groups.project = "synthetic"
        with mock.patch.object(self.runner, "one_off", return_value=None):
            self.assertIsNone(self.runner.socket_group(groups))
        found = checks(groups.record)["the socket's group"]
        self.assertFalse(found["passed"])
        self.assertEqual({}, found.get("exits") or {})


@unittest.skipUnless(present("stack_postgres"), SKIPPED)
class PostgresReadsThroughTheModule(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_postgres")

    def preflight(self, out: str, err: str = "") -> bool:
        record = stand_in_record()
        with mock.patch.object(self.runner, "run_command", return_value=CompletedProcess(["docker"], 0, out, err)):
            return bool(self.runner.preflight(record, gate_record()))

    def test_item_1_the_preflight_takes_only_one_whole_number_line(self) -> None:
        self.assertTrue(self.preflight(f"{2**50}\n"))
        for label, out, err in (("a cut number", f"{2**50}", ""), ("padding", f" {2**50}\n", ""), ("a warning", f"{2**50}\n", "WARNING\n")):
            with self.subTest(label):
                self.assertFalse(self.preflight(out, err))

    def test_item_2_a_recap_with_a_count_twice_is_no_recap(self) -> None:
        for text, expected in ((WHOLE_RECAP, (0, 0, 0)), (REPEATED_RECAP, (-1, -1, -1)), ("no recap\n", (-1, -1, -1))):
            with self.subTest(text=text), tempfile.TemporaryDirectory() as folder:
                reply = CompletedProcess(["ansible-playbook"], 0, f"PLAY RECAP\n{text}", "")
                with mock.patch.object(self.runner, "run_command", return_value=reply):
                    self.assertEqual(expected, self.runner.run_role(gate_record(), Path(folder), "synthetic", {})[2])

    def test_item_3_a_timed_out_command_gives_what_arrived_and_its_error_output_is_searched(self) -> None:
        remote = object.__new__(self.runner.Remote)
        remote.machine = host_target.Machine("10.0.0.1", "synthetic")
        remote.errors = []
        with mock.patch.object(self.runner, "run_command", side_effect=DEADLINE):
            self.assertEqual((255, "part of the reply", "synthetic-leaked-value\n"), remote.split(["true"], stdin=None, timeout=1))
            remote.run(["true"])
        self.assertIn("synthetic-leaked-value\n", remote.errors)


@unittest.skipUnless(present("stack_nessie"), SKIPPED)
class NessieTimedOutReply(unittest.TestCase):
    def test_item_3_a_timed_out_command_gives_what_arrived(self) -> None:
        runner: Any = import_runner("stack_nessie")
        remote = object.__new__(runner.Remote)
        remote.machine = host_target.Machine("10.0.0.1", "synthetic")
        remote.errors = []
        with mock.patch.object(runner, "run_command", side_effect=DEADLINE):
            reply = remote.split(["true"], stdin=None, timeout=1)
        self.assertEqual((255, "part of the reply", "synthetic-leaked-value\n"), reply)
        self.assertTrue(passed_deadline(reply[0]))


@unittest.skipUnless(present("stack_kafka"), SKIPPED)
class KafkaTimedOutReply(unittest.TestCase):
    def test_item_3_a_timed_out_command_gives_what_arrived(self) -> None:
        runner: Any = import_runner("stack_kafka")
        remote = object.__new__(runner.Remote)
        remote.machine = host_target.Machine("10.0.0.1", "synthetic")
        remote.errors = []
        with mock.patch.object(runner, "run_command", side_effect=DEADLINE):
            reply = remote.split(["true"], stdin=None, timeout=1)
        self.assertEqual((runner.AMBIGUOUS_EXIT, "part of the reply", "synthetic-leaked-value\n"), reply)


@unittest.skipUnless(present("stack_openbao"), SKIPPED)
class OpenBaoTimedOutReply(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_openbao")
        self.remote = object.__new__(self.runner.Remote)
        self.remote.machine = host_target.Machine("10.0.0.1", "synthetic")
        self.remote.errors, self.remote.port = [], 8200

    def test_item_3_a_timed_out_command_gives_what_arrived(self) -> None:
        with mock.patch.object(self.runner, "run_command", side_effect=DEADLINE):
            self.assertEqual((255, "part of the reply", "synthetic-leaked-value\n"), self.remote.split(["true"], stdin=None, timeout=1))

    def test_item_3_a_timed_out_http_call_is_no_answer_and_its_error_output_is_searched(self) -> None:
        with mock.patch.object(self.runner, "run_command", side_effect=DEADLINE):
            status, _ = self.remote.http("GET", "sys/health", None, None)
        self.assertEqual(0, status)
        self.assertIn("synthetic-leaked-value\n", self.remote.errors)


@unittest.skipUnless(present("stack_airbyte"), SKIPPED)
class AirbyteTimedOutReply(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_airbyte")
        host = object.__new__(self.runner.Host)
        host.machine = host_target.Machine("10.0.0.1", "synthetic")
        host.record, host.log, host.outputs, host.quiet = SimpleNamespace(commands=[]), [], [], 0
        host.evidence = self.runner.Evidence(self.runner.LABELS)
        self.host = host
        self.label = sorted(self.runner.LABELS)[0]

    def test_item_3_a_timed_out_command_gives_what_arrived_and_it_is_searched(self) -> None:
        parse = mock.Mock()
        with mock.patch.object(self.runner, "run_command", side_effect=DEADLINE):
            code, value = self.host.run(["true"], label=self.label, parse=parse)
        self.assertEqual(255, code)
        self.assertTrue(passed_deadline(code))
        self.assertIsNone(value)
        parse.assert_not_called()
        self.assertEqual(["part of the replysynthetic-leaked-value\n"], self.host.outputs)
        self.assertEqual([f"== {self.label}: timed_out"], self.host.log)

    def test_item_3_a_timed_out_command_whose_output_is_not_saved_keeps_nothing_of_what_arrived(self) -> None:
        with mock.patch.object(self.runner, "run_command", side_effect=DEADLINE), self.runner.unsaved_output(self.host):
            code, value = self.host.run(["true"], label=self.label, parse=mock.Mock())
        self.assertTrue(passed_deadline(code))
        self.assertIsNone(value)
        self.assertEqual(([], []), (self.host.outputs, self.host.log))


@unittest.skipUnless(present("record_load"), SKIPPED)
class RecordLoadTimedOutReply(unittest.TestCase):
    def test_item_3_a_timed_out_job_is_kept_for_the_leak_search_and_never_credited(self) -> None:
        """The partial output of a job that passed its deadline is searched for the sealed values (``host.outputs``) like any other, and the job's reply
        has no product, so nothing of it is credited."""
        runner: Any = import_runner("record_load")
        host = object.__new__(runner.SparkHost)
        host.outputs = []
        deadline = subprocess.TimeoutExpired(["docker"], 1.0, output=b'{"partial": ', stderr=b"synthetic-sealed-value\n")
        with mock.patch.object(runner.spark_slot, "run_in_slot", side_effect=deadline), self.assertRaises(subprocess.TimeoutExpired):
            host.in_slot("synthetic", [], ["record_load"])
        self.assertEqual([("synthetic", 124, '{"partial": ', "synthetic-sealed-value\n")], host.outputs)
        job = object.__new__(runner.DockerRecordJob)
        job.host = mock.Mock()
        job.host.in_slot.side_effect = deadline
        job.bucket = job.tracks = Path("/nonexistent")
        reply = job.start("{}", "synthetic")
        self.assertEqual((124, ""), (reply.exit_code, reply.product))


@unittest.skipUnless(present("stack_joined"), SKIPPED)
class JoinedReadsThroughTheModule(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_joined")
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="joined_part_b_")))

    def run_stand_in(self) -> Any:
        run = object.__new__(self.runner.Run)
        run.scratch = self.folder
        run.variables, run.environment, run.address = {}, {}, "10.0.0.1"
        run.own, run.own_files, run.settings = self.folder / "own_compose", {}, {}
        run.record = stand_in_record()
        return run

    def start_that_fails(self, run: Any, clock: Clock, seconds: float) -> Callable[..., CompletedProcess[str]]:
        """``ansible-playbook`` of the old order: each part passes but the last one, the start of every service, which fails after ``seconds``."""
        steps = [self.runner.UNLOCK_KEY, *self.runner.old_order_steps(run.address)]
        left = [True] * (len(self.runner.given_parts(steps)) - 1)
        run.give = lambda _names: True
        run.health = lambda service: "running/healthy" if service == "postgres" else "running/starting"

        def ansible(*_: Any, **__: Any) -> CompletedProcess[str]:
            clock.now += seconds
            passes = bool(left) and left.pop()
            return CompletedProcess(["ansible-playbook"], 0 if passes else 2, f"PLAY RECAP\n{WHOLE_RECAP}" if passes else FAILED_RECAP, "")

        return ansible

    def test_item_2_a_recap_with_a_count_twice_is_no_recap(self) -> None:
        run = self.run_stand_in()
        run.run_marked = lambda command: command()
        for text, expected in ((WHOLE_RECAP, (0, 0, 0)), (REPEATED_RECAP, (-1, -1, -1))):
            with self.subTest(text=text):
                reply = CompletedProcess(["ansible-playbook"], 0, f"PLAY RECAP\n{text}", "")
                with mock.patch.object(self.runner, "run_command", return_value=reply):
                    self.assertEqual(expected, run.deploy("synthetic", [])[2])

    def test_item_2_the_old_order_deadline_counts_the_ansible_call_alone(self) -> None:
        """A fast Ansible failure after a slow ownership read was credited as a start that ran past its health deadline: the time included the launch's
        reads. Only the call of ``ansible-playbook`` is timed."""
        clock = Clock()
        run = self.run_stand_in()

        def marked(command: Any) -> Any:
            clock.now += self.runner.OLD_ORDER_DEADLINE_SECONDS * 10  # the launch's ownership reads
            return command()

        ansible = self.start_that_fails(run, clock, 1.0)
        run.run_marked = marked
        with mock.patch("time.monotonic", clock), mock.patch.object(self.runner, "run_command", side_effect=ansible):
            self.runner.old_order(run)
        found = checks(run.record)
        planted = next(value for case, value in found.items() if case.startswith("the base role's order"))
        self.assertFalse(planted["passed"])
        self.assertEqual({"seconds": 1.0}, planted["seconds"])

    def test_item_2_control_a_slow_ansible_failure_is_credited(self) -> None:
        clock = Clock()
        run = self.run_stand_in()
        run.run_marked = lambda command: command()

        ansible = self.start_that_fails(run, clock, self.runner.OLD_ORDER_DEADLINE_SECONDS + 1.0)
        with mock.patch("time.monotonic", clock), mock.patch.object(self.runner, "run_command", side_effect=ansible):
            self.runner.old_order(run)
        planted = next(value for case, value in checks(run.record).items() if case.startswith("the base role's order"))
        self.assertTrue(planted["passed"])

    def test_item_1_the_spark_proof_times_the_job_s_call_alone(self) -> None:
        """The Spark catalog proof's seconds ran from before the launch to after it: the slot's reads and the launch's ownership reads were counted as the
        job's time. Only the job's own Compose call is timed (``tool_reply.timed``); the slot's ``docker container`` reads around it are not."""
        clock = Clock()
        run = mock.Mock()
        run.run.token, run.environment, run.ports, run.compose_entries = "synthetic", {}, {"nessie": 1}, []
        run.docker_command = ["docker", "compose", "--project-directory", "/synthetic"]
        main, branch = "1" * 64, "2" * 64

        def sent(program: str, words: list[str], **_: Any) -> CompletedProcess[str]:
            job = words[0] == "compose"
            clock.now += 2.0 if job else 100.0
            output = f'RESULT {{"branch_hash": "{branch}"}}\n' if job else ""
            return CompletedProcess([program, *words], 0, output, results.line("exited_0") if job else "")

        def in_slot(one_off: Any, command: list[str], timeout: float) -> tuple[int, str, str]:
            one_off(["docker", "container", "ls", "--all"], 60.0)
            reply: tuple[int, str, str] = one_off(command, timeout)
            one_off(["docker", "container", "ls", "--all"], 60.0)
            return reply

        nessie = SimpleNamespace(reference=lambda name: SimpleNamespace(hash=main if name == "main" else branch))
        with (
            mock.patch("time.monotonic", clock),
            mock.patch.object(self.runner, "NessieClient", return_value=nessie),
            mock.patch.object(self.runner, "named_volumes", return_value=[]),
            mock.patch.object(self.runner, "launch", lambda registry, reader, made, send: send()),
            mock.patch.object(self.runner, "launch_in_slot", in_slot),
            mock.patch.object(self.runner, "run_command", side_effect=sent),
        ):
            self.runner.spark_proof(run)
        found = run.record.check.call_args
        self.assertEqual("Spark catalog proof job", found.args[0])
        self.assertTrue(found.args[3])
        self.assertEqual({"seconds": 2.0}, found.kwargs["seconds"])

    def submitted(self, case: str, reply: tuple[int, str, str]) -> bool:
        """The verdict of ``case`` when the submit that it judges gave ``reply`` and every other submit its own whole row."""
        result = '{"events": 8, "occurrences": 2, "schedule_sha256": "' + "d" * 64 + '"}\n'
        run = mock.Mock()
        run.replay_run = run.scratch = self.folder
        run.health.return_value = "running/healthy"
        run.sent_since.return_value = 8
        run.compose_run.return_value = (0, "replay_control.json\n", "")
        success = results.line("exited_0")
        submits = {
            "replay service: a submitted run": (0, "", results.line("replay_submit_queued")),
            "replay service: the same record submitted again": (0, "", results.line("replay_submit_unchanged")),
            "replay service: a substituted version (planted)": (0, "", results.line("replay_submit_queued")),
        } | {case: reply}
        first, again, gate = submits.values()
        run.replay_command.side_effect = [(0, "", success), (0, "", success), first, (0, result, success), again, gate]
        finished = '{"request": "replay_control", "outcome": "finished", "exit_code": 0, "error": ""}\n'
        failed = '{"request": "replay_synthetic", "outcome": "failed", "exit_code": 3, "error": "replay_gate_version_substituted"}\n'
        run.replay_file.side_effect = ["", finished, "", failed]
        target, substitute = self.folder / "before.vital", self.folder / "substitute.vital"
        target.write_bytes(b"synthetic stand-in")
        store = mock.Mock()
        store.list_versions.return_value = [SimpleNamespace(key="landing/vital_files/0908.vital")]
        store.path_of.side_effect = [target, substitute]
        with (
            mock.patch.object(self.runner, "make_run_id", side_effect=["replay_control", "replay_synthetic"]),
            mock.patch.object(self.runner.time, "sleep"),
        ):
            self.runner.replay_cases(run, store)
        verdicts: dict[str, bool] = {call.args[0]: call.args[3] for call in run.record.check.call_args_list}
        return verdicts[case]

    def test_item_2_a_submit_is_credited_only_with_its_row_and_no_product(self) -> None:
        """The joined gate credited ``replay_submit_queued`` beside a cut or extra standard output (the reply's row alone was read)."""
        for case, row in (
            ("replay service: a submitted run", "replay_submit_queued"),
            ("replay service: the same record submitted again", "replay_submit_unchanged"),
            ("replay service: a substituted version (planted)", "replay_submit_queued"),
        ):
            with self.subTest(case=case):
                self.assertTrue(self.submitted(case, (0, "", results.line(row))))
                for label, reply in (
                    ("an extra line on standard output", (0, "synthetic extra\n", results.line(row))),
                    ("a cut standard output", (0, "synthetic", results.line(row))),
                ):
                    with self.subTest(label):
                        self.assertFalse(self.submitted(case, reply))

    def test_item_4_a_memory_column_outside_docker_s_form_is_no_figure(self) -> None:
        run = self.run_stand_in()
        identifier = "a" * 64
        run.running_containers = lambda: {identifier: "kafka"}
        run.peaks = {}
        for usage, expected in (("512MiB / 1GiB", 512.0), ("512MB / 1GB", None), ("1.2.3MiB / 1GiB", None), ("512MiB", None)):
            with self.subTest(usage=usage):
                run.peaks.clear()
                reply = CompletedProcess(["docker"], 0, f"{identifier}\tsynthetic-kafka-1\t{usage}\n", "")
                with mock.patch.object(self.runner, "run_command", return_value=reply):
                    if expected is None:
                        with self.assertRaises(RuntimeError):
                            run.read_memory()
                    else:
                        run.read_memory()
                        self.assertEqual({"kafka": expected}, run.peaks)


@unittest.skipUnless(present("stack_jobs_records"), SKIPPED)
class JobsRecordsMemory(unittest.TestCase):
    def preflight(self, stats: str, stats_err: str = "") -> bool:
        runner: Any = import_runner("stack_jobs_records")
        record = stand_in_record()

        def run(program: str, words: list[str], **_: Any) -> CompletedProcess[str]:
            if words[0] == "info":
                return CompletedProcess([program, *words], 0, f"{2**50}\n", "")
            return CompletedProcess([program, *words], 0, stats, stats_err)

        with mock.patch.object(runner, "run_command", side_effect=run):
            return bool(runner.preflight(record))

    def test_item_4_the_memory_in_use_is_read_only_from_a_whole_listing_of_docker_s_form(self) -> None:
        self.assertTrue(self.preflight("512MiB / 1GiB\n0B / 0B\n"))
        self.assertTrue(self.preflight(""))
        for label, stats, err in (
            ("a decimal unit", "512MB / 1GB\n", ""),
            ("a cut row", "512MiB / 1GiB\n0B / 0", ""),
            ("an empty row", "512MiB / 1GiB\n\n", ""),
            ("padding", " 512MiB / 1GiB\n", ""),
            ("a warning", "512MiB / 1GiB\n", "WARNING\n"),
        ):
            with self.subTest(label):
                self.assertFalse(self.preflight(stats, err))


@unittest.skipUnless(present("stack_replay"), SKIPPED)
class ReplayMemory(unittest.TestCase):
    def free(self, stats: str, err: str = "", code: int = 0) -> int:
        runner: Any = import_runner("stack_replay")
        with (
            mock.patch.object(runner, "daemon_memory", return_value=2**40),
            mock.patch.object(runner, "run_command", return_value=CompletedProcess(["docker"], code, stats, err)),
        ):
            return int(runner.free_memory_bytes(gate_record()))

    def test_item_4_the_memory_in_use_is_read_only_from_a_whole_listing_of_docker_s_form(self) -> None:
        runner: Any = import_runner("stack_replay")
        self.assertEqual(2**40 - 512 * 2**20 - 2 * 2**30, self.free("512MiB / 1GiB\n2GiB / 4GiB\n"))
        for label, stats, err, code in (
            ("a decimal unit", "512MB / 1GB\n", "", 0),
            ("a row of no form", "N/A / 1GiB\n", "", 0),
            ("a cut row", "512MiB / 1G", "", 0),
            ("a warning", "512MiB / 1GiB\n", "WARNING\n", 0),
            ("a failed listing", "512MiB / 1GiB\n", "", 1),
        ):
            with self.subTest(label), self.assertRaises(runner.Blocked):
                self.free(stats, err, code)


@unittest.skipUnless(present("stack_replay"), SKIPPED)
class ReplaySubmit(unittest.TestCase):
    def test_item_2_class_a_submit_is_its_row_and_no_product(self) -> None:
        """The class of item 2 in the replay runner: ``submitted_as`` said "nothing but the one result line" and read the row alone."""
        runner: Any = import_runner("stack_replay")
        for row in ("replay_submit_queued", "replay_submit_unchanged"):
            with self.subTest(row=row):
                self.assertTrue(runner.submitted_as(CompletedProcess(["docker"], 0, "", results.line(row)), row))
                for out in ("synthetic extra\n", "synthetic"):
                    self.assertFalse(runner.submitted_as(CompletedProcess(["docker"], 0, out, results.line(row)), row))


@unittest.skipUnless(present("secret_sinks"), SKIPPED)
class SecretSinksReadThroughTheModule(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("secret_sinks")

    def test_item_1_the_memory_check_takes_only_one_whole_number_line(self) -> None:
        for label, reply, expected in (
            ("a whole number", (0, f"{2**50}\n", ""), True),
            ("a cut number", (0, f"{2**50}", ""), False),
            ("a warning beside it", (0, f"{2**50}\n", "WARNING\n"), False),
            ("padding", (0, f" {2**50}\n", ""), False),
        ):
            with self.subTest(label):
                stack = mock.Mock()
                stack.execute_streams.return_value = reply
                stack.execute.return_value = reply[:2]
                self.assertEqual(expected, bool(self.runner.memory_check(stack, stand_in_record())))

    def test_item_1_the_http_status_is_read_only_from_curl_s_last_line(self) -> None:
        target = object.__new__(self.runner.Remote)
        target.run_id, target.known_address, target.ports = "synthetic", "10.0.0.1", {"grafana": 3000}
        target.stack = mock.Mock()
        for label, answer, expected in (
            ("a status after the body", (0, '{"a": 1}\n200'), (200, '{"a": 1}')),
            ("a status with padding", (0, '{"a": 1}\n 200'), (0, "")),
            ("a status of another script", (0, '{"a": 1}\n\u0662\u0660\u0660'), (0, "")),
            ("a failed curl", (7, "\n000"), (0, "")),
        ):
            with self.subTest(label):
                target.stack.execute.return_value = answer
                self.assertEqual(expected, target.http("grafana", "GET", "/api/health", {}, None))

    def test_item_2_a_recap_with_a_count_twice_is_no_recap(self) -> None:
        for text, expected in ((WHOLE_RECAP, (0, 0, 0)), (REPEATED_RECAP, (-1, -1, -1))):
            with self.subTest(text=text), tempfile.TemporaryDirectory() as folder:
                stack = mock.Mock()
                stack.execute.return_value = (0, f"PLAY RECAP\n{text}")
                self.assertEqual(expected, self.runner.run_steps(stack, Path(folder), "synthetic", {}, [], {})[2])


# The class search after part B's moves (widened scan): the reads that a status named ``info_code`` or ``script_code``, or a pattern with digits inside its
# text, kept past the scan. Each is read through the module now.
MEMINFO_LISTING = "MemTotal:       67108864 kB\nMemAvailable:   1099511627776 kB\n"


@unittest.skipUnless(present("stack_monitoring"), SKIPPED)
class MonitoringRoomThroughTheModule(unittest.TestCase):
    def room(self, total: str, meminfo: str, *, total_error: str = "", meminfo_error: str = "") -> dict[str, Any]:
        runner: Any = import_runner("stack_monitoring")
        stack = mock.Mock()
        stack.record = stand_in_record()
        stack.docker_out.return_value = (0, total)
        stack.engine_apart.return_value = (0, total, total_error)
        stack.target.read.return_value = (0, meminfo)
        stack.target.read_apart.return_value = (0, meminfo, meminfo_error)
        runner.throwaway_room(stack)
        return checks(stack.record)["room for the throwaway Loki"]

    def test_the_daemon_s_memory_and_the_free_memory_are_read_whole(self) -> None:
        self.assertTrue(self.room(f"{2**50}\n", MEMINFO_LISTING)["passed"])
        for label, total, meminfo in (
            ("a padded total", f" {2**50} \n", MEMINFO_LISTING),
            ("a total with a second line", f"{2**50}\n{2**50}\n", MEMINFO_LISTING),
            ("the free memory twice", f"{2**50}\n", MEMINFO_LISTING + "MemAvailable:   1 kB\n"),
            ("a line of another form beside the listing", f"{2**50}\n", MEMINFO_LISTING + "warning: synthetic\n"),
        ):
            with self.subTest(label):
                self.assertFalse(self.room(total, meminfo)["passed"])

    def test_a_diagnostic_beside_either_figure_makes_no_room(self) -> None:
        for label, errors in (("the daemon's total", {"total_error": "WARNING: synthetic\n"}), ("the free memory", {"meminfo_error": "synthetic\n"})):
            with self.subTest(label):
                self.assertFalse(self.room(f"{2**50}\n", MEMINFO_LISTING, **errors)["passed"])

    def test_a_memory_limit_beside_a_diagnostic_is_no_reading(self) -> None:
        runner: Any = import_runner("stack_monitoring")
        stand_in = SimpleNamespace(services={name: SimpleNamespace(memory_limit_mib=2**20) for name in runner.SERVICES})
        for err, held in (("", True), ("WARNING: synthetic\n", False)):
            with self.subTest(err=err):
                stack = real_stack(runner)
                stack.container = lambda _: "c" * 64
                stack.prometheus = lambda _: []
                command = replying((("{{.HostConfig.Memory}}",), 0, f"{2**20 * runner.CONTAINER_LIMIT_MIB}\n", err))
                with mock.patch.object(runner, "run_command", command), mock.patch.object(runner, "load_limits", return_value=stand_in):
                    runner.memory_case(stack)
                (flags, *_) = [call.kwargs["flags"] for call in stack.record.check.call_args_list if call.args[0] == "memory limit of a service"]
                self.assertIs(held, next(iter(flags.values())))

    def test_a_count_of_a_one_off_beside_a_diagnostic_is_no_count(self) -> None:
        """``find | wc -l`` exits 0 with a count of what it could read when ``find`` failed, and says so on standard error alone."""
        runner: Any = import_runner("stack_monitoring")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory())), "0123456789ab")
        for err, expected in (("", 1), ("find: /loki/chunks/fake/a: No such file or directory\n", -1)):
            with self.subTest(err=err):
                stack = real_stack(runner, registry)
                with mock.patch.object(runner, "run_command", replying((("run",), 0, "1\n", err), (("inspect",), 1, "", "synthetic: no such container\n"))):
                    self.assertEqual(expected, runner.file_count(*stack.one_off("chunks", ["alpine:3.20", "true"])))


@unittest.skipUnless(present("stack_kafka"), SKIPPED)
class KafkaReadsThroughTheModule(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_kafka")

    def bound(self, reading: str, error: str = "", earliest: int = 5) -> dict[str, Any]:
        clock = Clock()
        stack = mock.Mock()
        stack.record = stand_in_record()
        stack.bound_topic, stack.compose = "synthetic_bound", ["docker", "compose"]
        stack.create_topic.return_value = 0
        stack.kafka.return_value = (0, "")
        stack.offsets.side_effect = lambda topic, time_code: {0: earliest} if time_code == -2 else {0: 30000}
        stack.offset_range.side_effect = lambda topic: self.runner.Stack.offset_range(stack, topic)

        def reply(*_: Any, **__: Any) -> tuple[int, str]:
            clock.now += 1.0
            return 0, reading

        def sleep(seconds: float) -> None:
            clock.now += seconds

        stack.reply.side_effect = reply
        stack.reply_apart.side_effect = lambda *words, **options: (*reply(*words, **options), error)
        with mock.patch.object(self.runner.time, "monotonic", clock), mock.patch.object(self.runner.time, "sleep", sleep):
            self.runner.storage_bound(stack, [])
        return checks(stack.record)["storage limit"]

    def test_item_class_the_storage_reading_is_one_line_of_four_whole_numbers(self) -> None:
        self.assertTrue(self.bound("1 2048 8 3\n")["flags"]["the log is within the limit"])
        for label, reading in (
            ("a trailing space", "1 2048 8 3 \n"),
            ("a tab", "1\t2048 8 3\n"),
            ("a leading zero", "1 02048 8 3\n"),
            ("a cut line", "1 2048 8 3"),
        ):
            with self.subTest(label):
                self.assertFalse(self.bound(reading)["flags"]["the log is within the limit"])

    def test_the_ordering_case_wants_the_rooms_that_it_sent(self) -> None:
        """Round 6: ten rooms of which one had another name passed, because the case counted them."""
        for last, held in ((self.runner.ROOMS[-1], True), ("room_99", False)):
            rooms = [*self.runner.ROOMS[:-1], last]
            places = {room: self.runner.expected_partition(room, 10) for room in rooms}
            following = dict.fromkeys(range(10), 0)
            messages = []
            for sequence in range(30):
                for room in rooms:
                    messages.append(self.runner.Message(places[room], following[places[room]], room, f"{room}-{sequence:03d}"))
                    following[places[room]] += 1
            stack = mock.Mock()
            stack.record, stack.order_topic = stand_in_record(), "synthetic_order"
            stack.create_topic.return_value, stack.produce.return_value, stack.dump.return_value = 0, 0, messages
            with self.subTest(last=last):
                self.runner.ordering(stack)
                self.assertEqual(held, checks(stack.record)["keyed by room"]["flags"]["every record and room was read"])

    def test_the_storage_case_reads_no_offset_from_a_range_that_no_broker_holds(self) -> None:
        for earliest, held in ((5, True), (30001, False)):
            with self.subTest(earliest=earliest):
                flags = self.bound("1 2048 8 3\n", earliest=earliest)["flags"]
                self.assertEqual((held, held), (flags["the oldest segments are deleted"], flags["every record was written"]))

    def test_a_storage_reading_beside_a_diagnostic_is_no_reading(self) -> None:
        self.assertFalse(self.bound("1 2048 8 3\n", "stat: cannot statx synthetic\n")["flags"]["the log is within the limit"])

    def test_item_class_the_description_of_a_topic_is_its_one_summary(self) -> None:
        summary = "Topic: t\tTopicId: AAAAAAAAAAAAAAAAAAAAAA\tPartitionCount: 1\tReplicationFactor: 1\tConfigs: cleanup.policy=delete\n"
        row = "\tTopic: t\tPartition: 0\tLeader: 1\tReplicas: 1\tIsr: 1\tElr: \tLastKnownElr: \n"
        for label, text, expected in (
            ("one summary and its partition", summary + row, (1, {"cleanup.policy": "delete"})),
            ("a summary alone", summary, (0, {})),
            ("two summaries", summary + summary + row, (0, {})),
            ("a line of another form", "WARN synthetic\n" + summary + row, (0, {})),
            ("a setting with no value", summary.replace("=delete", "") + row, (0, {})),
        ):
            with self.subTest(label), mock.patch.object(self.runner, "run_command", replying((("--describe",), 0, text, ""))):
                self.assertEqual(expected, real_stack(self.runner).describe("t"))


@unittest.skipUnless(present("stack_dagster"), SKIPPED)
class DagsterClockThroughTheModule(unittest.TestCase):
    def test_item_class_the_clock_is_one_whole_reading(self) -> None:
        runner: Any = import_runner("stack_dagster")
        stack = mock.Mock()
        stack.compose_apart.return_value = (0, "1765900800.123456789\n", "")
        self.assertEqual(1765900800.123456, runner.Stack.clock(stack))
        for label, text, error in (
            ("a second line", "1765900800.123456789\nwarning\n", ""),
            ("padding", " 1765900800.123456789 \n", ""),
            ("no line break", "1765900800.123456789", ""),
            ("a diagnostic", "1765900800.123456789\n", "a synthetic warning\n"),
        ):
            with self.subTest(label), self.assertRaises(RuntimeError):
                stack.compose_apart.return_value = (0, text, error)
                runner.Stack.clock(stack)


@unittest.skipUnless(present("stack_replay"), SKIPPED)
class ReplayHealthThroughTheModule(unittest.TestCase):
    def test_item_class_the_health_answer_is_one_whole_line(self) -> None:
        runner: Any = import_runner("stack_replay")
        stack = mock.Mock()
        stack.ok.side_effect = lambda result, failed: result
        stack.one_off.return_value = CompletedProcess(["docker"], 0, "health_answer=3\n", "")
        self.assertEqual(3, runner.health_exit_of(stack, "/synthetic"))
        for label, text in (
            ("padding", " health_answer=3 \n"),
            ("a second line", "health_answer=3\nhealth_answer=0\n"),
            ("a leading zero", "health_answer=03\n"),
        ):
            with self.subTest(label), self.assertRaises(runner.Blocked):
                stack.one_off.return_value = CompletedProcess(["docker"], 0, text, "")
                runner.health_exit_of(stack, "/synthetic")


@unittest.skipUnless(present("stack_groups"), SKIPPED)
class GroupsPortThroughTheModule(unittest.TestCase):
    def test_item_class_the_webserver_port_is_one_whole_address_line(self) -> None:
        runner: Any = import_runner("stack_groups")
        stack = mock.Mock()
        stack.compose_run.return_value = (0, "0.0.0.0:8080\n")
        self.assertEqual(8080, runner.webserver_port(stack))
        for label, text in (("a word before the colon", "garbage:8080\n"), ("padding", " 0.0.0.0:8080 \n"), ("two lines", "0.0.0.0:8080\n0.0.0.0:8081\n")):
            with self.subTest(label):
                stack.compose_run.return_value = (0, text)
                self.assertEqual(0, runner.webserver_port(stack))


# Fix round 2 of part B (findings T1 to T4): the refusal, or any other expected failure, that a command wrote before its deadline is no answer of the
# command, and what it wrote stays in the search, whole or cut.
def late(out: str | bytes = b"", err: str | bytes = b"") -> subprocess.TimeoutExpired:
    """A deadline's error whose streams hold what arrived before it."""
    return subprocess.TimeoutExpired(["ssh"], 1.0, output=out, stderr=err)


def replies(*steps: subprocess.TimeoutExpired | tuple[int, str, str]) -> Any:
    """A stand-in of ``run_command`` that gives ``steps`` one after another, the last one for every later call."""
    left = list(steps)

    def run(program: str, words: Any = (), **_: Any) -> CompletedProcess[str]:
        step = left.pop(0) if len(left) > 1 else left[0]
        if isinstance(step, subprocess.TimeoutExpired):
            raise step
        return CompletedProcess([program, *words], *step)

    return run


@unittest.skipUnless(present("stack_postgres"), SKIPPED)
class PostgresRefusalAtADeadline(unittest.TestCase):
    """T1, the five checks of ``stack_postgres`` that judge a refusal by its text: each passes on the server's refusal and on no deadline that holds it."""

    REFUSAL = 'FATAL: permission denied for database "nessie"\nDETAIL: User does not have CONNECT privilege.\n'
    OTHER_REFUSAL = 'FATAL: password authentication failed for user "dagster"\n'

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_postgres")
        remote = object.__new__(self.runner.Remote)
        remote.machine = host_target.Machine("10.0.0.1", "synthetic")
        remote.errors, remote.project = [], "synthetic"
        remote.compose_directory, remote.secrets_directory = "/opt/synthetic/compose", "/opt/synthetic/secrets"
        self.stack = self.runner.Stack(remote, stand_in_record(), ["dagster", "nessie"])
        self.stack.password = lambda account: "synthetic"

    def judged(self, call: Any, *steps: Any) -> dict[str, dict[str, Any]]:
        self.stack.record = stand_in_record()
        with (
            mock.patch.object(self.runner, "run_command", side_effect=replies(*steps)),
            mock.patch.object(self.runner, "tool_databases", return_value={"dagster": ["dagster"], "nessie": ["nessie"]}),
            mock.patch.object(self.runner, "deploy", return_value=(0, "", (0, 0, 0))),
        ):
            call()
        return checks(self.stack.record)

    def test_the_refusals_of_the_accounts(self) -> None:
        other = self.REFUSAL.replace("nessie", "dagster")
        for name, wrap, expected in (
            ("the server's own refusal", lambda text: (2, "", text), True),
            ("a deadline after the refusal", lambda text: late(err=text.encode()), False),
        ):
            with self.subTest(name):
                steps = [(0, "dagster/dagster\n", ""), (0, "nessie/nessie\n", ""), wrap(self.REFUSAL), wrap(other), (0, "postgres\n", "")]
                found = self.judged(lambda: self.runner.accounts(self.stack), *steps, wrap(self.OTHER_REFUSAL))
                self.assertEqual(expected, found["a tool's account on another tool's database"]["passed"])
                self.assertEqual(expected, found["wrong password"]["passed"])
                self.assertTrue(found["the administrator on a tool's database"]["passed"])

    def test_the_refusal_after_the_guard_is_restored(self) -> None:
        for name, last, expected in (("the server's own refusal", (2, "", self.REFUSAL), True), ("a deadline", late(err=self.REFUSAL), False)):
            with self.subTest(name):
                found = self.judged(
                    lambda: self.runner.guard_removed(mock.Mock(), self.stack, Path("/nonexistent"), {}), (0, "", ""), (0, "dagster\n", ""), last
                )
                self.assertEqual(expected, found["guard restored"]["passed"])

    def test_the_refusal_of_an_added_tool(self) -> None:
        for name, last, expected in (("the server's own refusal", (2, "", self.REFUSAL), True), ("a deadline", late(err=self.REFUSAL), False)):
            with self.subTest(name), tempfile.TemporaryDirectory() as folder:
                services = Path(folder) / "services.txt"
                services.write_text("postgres\n")
                variables = {"compose_stack_services_file": str(services)}
                with mock.patch.object(self.runner, "local_owner_variables", return_value=variables):
                    found = self.judged(
                        lambda folder=folder, variables=variables: self.runner.idempotence(mock.Mock(), self.stack, Path(folder), variables),
                        (0, "probe_tool\n", ""),
                        last,
                    )
                self.assertEqual(expected, found["tool added after the data volume exists"]["passed"])


@unittest.skipUnless(present("stack_airbyte"), SKIPPED)
class AirbyteRefusalAtADeadline(unittest.TestCase):
    def test_the_isolation_check_credits_no_answer_that_arrived_before_a_deadline(self) -> None:
        """The refusal of another namespace needs a probe object, so the read-only runner does not run it (``ProbesMovedTest`` of the slow tests holds
        that). What is left of the case is the answer of ``auth can-i``, which a deadline must not give either."""
        runner: Any = import_runner("stack_airbyte")
        for name, answer, expected in (("the cluster's own answer", (0, "yes\n", ""), True), ("a deadline", late(b"yes\n"), False)):
            with self.subTest(name):
                host = object.__new__(runner.Host)
                host.machine = host_target.Machine("10.0.0.1", "synthetic")
                host.record, host.log, host.outputs, host.quiet = mock.Mock(commands=[]), [], [], 0
                host.evidence = runner.Evidence(runner.LABELS)
                with mock.patch.object(runner, "run_command", side_effect=replies(answer, (0, '{"items": []}', ""))):
                    runner.case_isolation(host)
                verdicts = {call.args[0]: call.args[4] for call in host.record.expect.call_args_list}
                self.assertEqual(expected, verdicts["isolation: Airbyte's own account"])


@unittest.skipUnless(present("secret_sinks"), SKIPPED)
class SecretSinksRefusalAtADeadline(unittest.TestCase):
    """T1 and T2 in ``secret_sinks``: no question of an expected refusal is answered by a deadline, and its text stays in the search."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("secret_sinks")

    def test_a_password_refusal_is_the_server_s_own(self) -> None:
        text = "FATAL: password authentication failed\n"
        for name, options, expected in (("the server's own refusal", {}, True), ("a deadline", {"raises": late(err=text.encode())}, False)):
            with self.subTest(name):
                stack = self.runner.scripted_stack((2, "", text), **options)
                self.assertIs(expected, stack.psql_refused("postgres", "postgres", "x"))

    def test_the_refusals_of_the_workloads(self) -> None:
        refusal = "\naws: [ERROR]: An error occurred (AccessDenied) when calling the ListObjectsV2 operation: Access Denied.\n"
        no_source = "\naws: [ERROR]: Unable to locate credentials.\n"
        for name, reply, expected in (("the tool's own refusal", (254, ""), True), ("a deadline", None, False)):
            with self.subTest(name):
                stack = self.runner.scripted_stack((0, "", ""))
                target = object.__new__(self.runner.Remote)
                target.stack, target.project = stack, "synthetic_project"
                grants = {"synthetic": {"landing": ["read"]}, "other": {"warehouse": ["read"]}}

                def capture(args: Any, reply: Any = reply, **_: Any) -> tuple[int, str, str]:
                    error = no_source if "sts" in args else refusal
                    if reply is None:
                        raise late(err=error.encode())
                    return *reply, error

                stack.target.capture = capture
                record = stand_in_record()
                run = SimpleNamespace(record=record)
                with (
                    mock.patch.object(self.runner, "one_off", lambda _run, _target, words, send: send(words(SimpleNamespace(name="one", label="run=1")))),
                    mock.patch.object(self.runner, "committed_reference", return_value="synthetic"),
                    mock.patch.object(self.runner, "metadata_network_case"),
                ):
                    run.registry = SimpleNamespace(run="0a1b2c3d")
                    workload = {"name": "synthetic", "gid": 1}
                    self.runner.workload_access_case(run, target, workload, [workload], "image", "synthetic-bucket", grants)
                    self.runner.metadata_cases(run, target)
                found = checks(record)
                self.assertEqual(expected, found["workload refused read"]["passed"])
                self.assertEqual(expected, found["credential source disabled"]["passed"])

    def test_a_marker_beside_a_cut_character_or_a_byte_of_no_utf_8_is_found(self) -> None:
        marker = self.runner.make_marker("hex64")
        for name, tail in (("a cut character", b"\xe2\x82"), ("a byte of no UTF-8", b"\xff")):
            for stream in ("out", "err"):
                with self.subTest(name, stream=stream):
                    error = late(**{stream: marker.value.encode() + tail})
                    stack = self.runner.scripted_stack((0, "", ""), markers=[marker], raises=error)
                    code, _, _ = stack.execute_streams("synthetic", ["x"], local=True)
                    self.assertTrue(passed_deadline(code))
                    self.assertTrue(stack.marker_found(label=marker.label))


@unittest.skipUnless(present("catalog_proof"), SKIPPED)
class CatalogRefusalAtADeadline(unittest.TestCase):
    def setUp(self) -> None:
        self.runner: Any = import_runner("catalog_proof")

    def test_a_timed_out_command_gives_what_arrived(self) -> None:
        remote = object.__new__(self.runner.Remote)
        remote.run_id, remote.address = "synthetic", "10.0.0.1"
        with mock.patch.object(self.runner.gate, "run_command", side_effect=DEADLINE):
            reply = remote.run(["true"])
        self.assertEqual((255, "part of the reply", "synthetic-leaked-value\n"), reply)
        self.assertTrue(passed_deadline(reply[0]))

    def test_a_probe_write_that_passed_its_deadline_stays_pending(self) -> None:
        """The gate settles the entry from the bucket's listings and the runner's verdict of a refusal (``gate.settle_object``). Here both listings show no
        version, so that verdict alone decides: a deadline is no refusal, also when it has the number of the CLI's own refusal."""
        text = "An error occurred (AccessDenied) when calling the PutObject operation: Access Denied\n"
        for name, reply, ended in (
            ("the bucket's own refusal", (254, "", text), True),
            ("a deadline", timed_out_reply(late(err=text), 124), False),
            ("a deadline with the number of a refusal", timed_out_reply(late(err=text), 254), False),
        ):
            with self.subTest(name):
                registry, write = mock.Mock(), SimpleNamespace(code=reply[0], out=reply[1], err=reply[2])
                with (
                    mock.patch.object(self.runner, "workload_one_off", return_value=write),
                    mock.patch.object(self.runner.gate, "_versions", return_value=frozenset()),
                ):
                    self.runner.write_probe(mock.Mock(), registry, mock.Mock(bucket="synthetic-bucket"), "synthetic_key")
                self.assertEqual(ended, registry.end_creation.called)
                registry.created.assert_not_called()

    def test_the_refusals_of_the_workloads(self) -> None:
        for name, deadline, expected in (("the bucket's own refusal", None, True), ("a deadline", 255, False), ("a deadline with that number", 254, False)):
            with self.subTest(name):

                def refusal(operation: str, deadline: int | None = deadline) -> tuple[int, str, str]:
                    text = f"\naws: [ERROR]: An error occurred (AccessDenied) when calling the {operation} operation: Access Denied.\n"
                    return (254, "", text) if deadline is None else timed_out_reply(late(err=text), deadline)

                def aws(
                    _stack: Any, _registry: Any, _workload: str, *words: str, refusal: Callable[[str], tuple[int, str, str]] = refusal, **_: Any
                ) -> tuple[int, str, str]:
                    if "delete-object" in words:
                        return refusal("DeleteObject")
                    return refusal("ListObjectsV2") if "landing/" in words else (0, "", "")

                proof = mock.Mock()
                proof.record, proof.suffix, proof.stack.probes = stand_in_record(), "synthetic", mock.MagicMock()
                with (
                    mock.patch.object(self.runner, "workload_aws", aws),
                    mock.patch.object(self.runner, "write_probe", return_value=refusal("PutObject")),
                    mock.patch.object(self.runner, "listing_page", return_value=([], None)),
                    mock.patch.object(self.runner, "probe_keys", return_value=[]),
                ):
                    self.runner.workload_cases(proof, "synthetic-bucket")
                found = checks(proof.record)
                self.assertTrue(found.pop("the calls of the workload cases")["passed"])
                self.assertEqual(3, len(found))
                self.assertEqual({expected}, {value["passed"] for value in found.values()})

    def test_the_preflight_takes_only_one_whole_number_line(self) -> None:
        for name, out, err, expected in (
            ("a whole number", f"{2**50}\n", "", True),
            ("a cut number", f"{2**50}", "", False),
            ("padding", f" {2**50}\n", "", False),
            ("a warning", f"{2**50}\n", "WARNING\n", False),
        ):
            with self.subTest(name), mock.patch.object(self.runner, "run_command", return_value=CompletedProcess(["docker"], 0, out, err)):
                self.assertEqual(expected, bool(self.runner.preflight(stand_in_record(), ("nessie",))))


class SeparateDeadlineReaders(unittest.TestCase):
    """T1 and T2: each reader of a deadline that kept a form of its own gives what arrived, with the deadline as a fact of the status."""

    def remote(self, name: str, kind: str = "Remote") -> tuple[Any, Any]:
        runner: Any = import_runner(name)
        remote = object.__new__(getattr(runner, kind))
        remote.machine = host_target.Machine("10.0.0.1", "synthetic")
        remote.errors = []
        return runner, remote

    def test_what_arrived_before_the_deadline_is_kept(self) -> None:
        readers: tuple[tuple[str, str, Callable[[Any], Any]], ...] = (
            ("stack_caddy", "Remote", lambda remote: remote.split(["true"], timeout=1)),
            ("stack_monitoring", "Remote", lambda remote: remote.ssh_split("true")),
            ("stack_groups", "GroupRemote", lambda remote: remote.streams(["true"])),
        )
        for name, kind, call in readers:
            if not present(name):
                continue
            with self.subTest(runner=name):
                runner, remote = self.remote(name, kind)
                with mock.patch.object(runner, "run_command", side_effect=DEADLINE):
                    reply = call(remote)
                self.assertEqual((255, "part of the reply", "synthetic-leaked-value\n"), reply)
                self.assertTrue(passed_deadline(reply[0]))

    @unittest.skipUnless(present("stack_groups"), SKIPPED)
    def test_the_local_reader_of_the_groups_keeps_what_arrived(self) -> None:
        runner: Any = import_runner("stack_groups")
        groups = object.__new__(runner.GroupStack)
        groups.target = runner.Local(Path(), Path(), "synthetic", gate_record())
        with mock.patch.object(runner, "run_command", side_effect=DEADLINE):
            reply = groups.streams(["docker", "ps"])
        self.assertEqual((255, "part of the reply", "synthetic-leaked-value\n"), reply)
        self.assertTrue(passed_deadline(reply[0]))

    @unittest.skipUnless(present("stack_groups"), SKIPPED)
    def test_a_container_log_cut_inside_a_character_at_the_deadline_is_no_read(self) -> None:
        """The bytes that ``kept_text`` keeps cannot be written as strict UTF-8: a reader that encodes the text of a reply does it for a whole one alone."""
        runner: Any = import_runner("stack_groups")
        identifier = "a" * 64
        described = f'json-file /var/lib/docker/containers/{identifier}/{identifier}-json.log {{"max-file": "{runner.LOG_MAX_FILE}"}}\n'
        groups = mock.Mock()
        groups.stack.target.streams.side_effect = [(0, described, ""), timed_out_reply(late(b"synthetic \xe2\x82"), 255)]
        self.assertEqual((255, None), runner.read_container_log(groups, runner.Container(identifier, "kafka", False)))

    @unittest.skipUnless(present("stack_kafka"), SKIPPED)
    def test_the_size_of_a_log_cut_inside_a_character_at_the_deadline_is_its_bytes(self) -> None:
        runner: Any = import_runner("stack_kafka")
        stack = mock.Mock()
        stack.record = stand_in_record()
        stack.logs_of.return_value = timed_out_reply(late(b"synthetic \xe2\x82"), 255)
        measurements: list[str] = []
        runner.log_use(stack, measurements)
        self.assertEqual([], measurements)
        self.assertEqual({False}, {call.args[3] for call in stack.record.check.call_args_list})

    @unittest.skipUnless(present("stack_dagster"), SKIPPED)
    def test_the_readers_of_dagster_keep_every_byte_and_the_deadline(self) -> None:
        runner, remote = self.remote("stack_dagster")
        value = "synthetic-pässword"
        kept: list[str] = []
        remote.keep = kept.append
        with mock.patch.object(runner, "run_bytes", side_effect=late(err=value.encode() + b"\xe2\x82")):
            code, _, err = remote.completed(["true"], None, 1.0)
        self.assertTrue(passed_deadline(code))
        self.assertIn(value, err)
        self.assertIn(value, "".join(kept))


@unittest.skipUnless(present("stack_nessie"), SKIPPED)
class NessieReadsThroughTheModule(unittest.TestCase):
    """T3: ``stack_nessie`` was in no list, so its preflight took a padded number and its user check never saw the error output."""

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_nessie")

    def test_the_preflight_takes_only_one_whole_number_line(self) -> None:
        for name, out, err, expected in (
            ("a whole number", f"{2**50}\n", "", True),
            ("a cut number", f"{2**50}", "", False),
            ("padding", f" {2**50}\n", "", False),
            ("a warning", f"{2**50}\n", "WARNING\n", False),
        ):
            with self.subTest(name), mock.patch.object(self.runner, "run_command", return_value=CompletedProcess(["docker"], 0, out, err)) as sent:
                self.assertEqual(expected, bool(self.runner.preflight(stand_in_record(), gate_record())))
                self.assertTrue(sent.call_args.kwargs.get("keep_newlines"))

    def user(self, out: str, err: str = "", code: int = 0) -> bool:
        remote = object.__new__(self.runner.Remote)
        remote.machine = host_target.Machine("10.0.0.1", "synthetic")
        remote.errors, remote.project = [], "synthetic"
        remote.compose_directory, remote.secrets_directory = "/opt/synthetic/compose", "/opt/synthetic/secrets"
        stack = self.runner.Stack(remote, stand_in_record())
        with mock.patch.object(self.runner, "run_command", side_effect=replies((code, out, err))):
            self.runner.container_user(stack, False)
        return bool(checks(stack.record)["user of the Nessie process"]["passed"])

    def test_the_user_of_the_process_is_three_whole_lines_and_no_diagnostic(self) -> None:
        user, group = self.runner.NESSIE_UID, self.runner.NESSIE_GID
        whole = f"{user}\n{group}\n{user}\n"
        self.assertTrue(self.user(whole))
        for name, out, err in (
            ("a diagnostic beside the numbers", whole, "synthetic warning\n"),
            ("a cut last line", whole[:-1], ""),
            ("padding", f" {whole}", ""),
            ("a line more", f"{whole}{user}\n", ""),
            ("a leading zero", f"0{whole}", ""),
        ):
            with self.subTest(name):
                self.assertFalse(self.user(out, err))


KAFKA_WARNING = "[2026-12-22 10:00:00,123] WARN synthetic (org.apache.kafka.clients.NetworkClient)\n"
MISSING_LINE = "Error while executing topic command : Topic 'synthetic_a' does not exist as expected\n"
MISSING_ENTRY = (
    "[2026-12-22 10:00:00,123] ERROR java.lang.IllegalArgumentException: Topic 'synthetic_a' does not exist as expected\n"
    "\tat org.apache.kafka.tools.TopicCommand.ensureTopicExists(TopicCommand.java:218)\n (org.apache.kafka.tools.TopicCommand)\n"
)


@unittest.skipUnless(present("stack_kafka"), SKIPPED)
class KafkaDescriptionIsTheAskedTopic(unittest.TestCase):
    """T4: a description of another topic, or one that lacks a partition, answers no question about the asked topic. Round 3:
    ``describe`` and ``holds`` dropped standard error before the whole-reply check. A healthy ``kafka-topics`` of Kafka 4.4.0 writes nothing there (its tools
    log from WARN up)."""

    ROW = "\tTopic: {name}\tPartition: {number}\tLeader: 1\tReplicas: 1\tIsr: 1\tElr: \tLastKnownElr: \n"

    def setUp(self) -> None:
        self.runner: Any = import_runner("stack_kafka")

    def description(self, name: str, count: int = 2, rows: tuple[int, ...] = (0, 1)) -> str:
        summary = f"Topic: {name}\tTopicId: AAAAAAAAAAAAAAAAAAAAAA\tPartitionCount: {count}\tReplicationFactor: 1\tConfigs: cleanup.policy=delete\n"
        return summary + "".join(self.ROW.format(name=name, number=number) for number in rows)

    def cases(self) -> tuple[tuple[str, str, bool], ...]:
        return (
            ("the asked topic", self.description("synthetic_a"), True),
            ("another topic", self.description("synthetic_b"), False),
            ("the rows of another topic", self.description("synthetic_a", rows=()) + self.description("synthetic_b").split("\n", 1)[1], False),
            ("a partition missing", self.description("synthetic_a", rows=(0,)), False),
            ("a partition twice", self.description("synthetic_a", rows=(0, 0)), False),
        )

    def test_the_description_is_the_asked_topic_s(self) -> None:
        for label, text, whole in self.cases():
            with self.subTest(label), mock.patch.object(self.runner, "run_command", replying((("--describe",), 0, text, ""))):
                expected = (2, {"cleanup.policy": "delete"}) if whole else (0, {})
                self.assertEqual(expected, real_stack(self.runner).describe("synthetic_a"))

    def holds(self, code: int, out: str, err: str) -> bool | None:
        with mock.patch.object(self.runner, "run_command", replying((("--describe",), code, out, err))):
            held: bool | None = self.runner.BrokerTopics(real_stack(self.runner), "synthetic", mock.Mock()).holds("synthetic_a")
        return held

    def test_the_broker_holds_a_topic_only_by_its_own_whole_description(self) -> None:
        for label, text, whole in self.cases():
            with self.subTest(label):
                self.assertIs(True if whole else None, self.holds(0, text, ""))

    def test_a_whole_description_beside_a_diagnostic_is_no_answer(self) -> None:
        text = self.description("synthetic_a")
        with mock.patch.object(self.runner, "run_command", replying((("--describe",), 0, text, KAFKA_WARNING))):
            self.assertEqual((0, {}), real_stack(self.runner).describe("synthetic_a"))
        self.assertIsNone(self.holds(0, text, KAFKA_WARNING))

    def test_a_missing_topic_is_gone_only_by_an_empty_reply_of_exit_0(self) -> None:
        """Round 4, finding 4: ``--describe --if-exists`` of a missing topic exits 0 and writes nothing on either stream (the live broker, Dec 22 2026), so no
        text on standard error is ever read as an absence."""
        self.assertIs(False, self.holds(0, "", ""))
        incomplete = MISSING_ENTRY.replace(MISSING_ENTRY.split("\n")[1], "\tat incomplete")
        for label, code, out, err in (
            ("Kafka's line and its log entry", 1, MISSING_LINE, MISSING_ENTRY),
            ("an incomplete stack frame", 1, MISSING_LINE, incomplete),
            ("Kafka's line with exit 0", 0, MISSING_LINE, ""),
            (
                "a broker that is not there",
                1,
                "Error while executing topic command : Timed out waiting for a node assignment. Call: listTopics\n",
                KAFKA_WARNING,
            ),
            ("nothing and a failure", 1, "", ""),
            ("nothing beside a diagnostic", 0, "", KAFKA_WARNING),
            ("a blank line", 0, "\n", ""),
            ("a blank line on standard error", 0, "", "\n"),
        ):
            with self.subTest(label):
                self.assertIsNone(self.holds(code, out, err))

    def test_the_broker_is_asked_with_if_exists(self) -> None:
        sent: list[list[str]] = []

        def command(program: str, arguments: Sequence[str], **_: Any) -> CompletedProcess[str]:
            sent.append([program, *arguments])
            return CompletedProcess(sent[-1], 0, "", "")

        with mock.patch.object(self.runner, "run_command", command):
            self.runner.BrokerTopics(real_stack(self.runner), "synthetic", mock.Mock()).holds("synthetic_a")
        self.assertEqual([["--describe", "--if-exists", "--topic", "synthetic_a"]], [words[-4:] for words in sent])

    def test_the_diagnostic_of_a_description_stays_in_the_password_search(self) -> None:
        stack = real_stack(self.runner)
        text = self.description("synthetic_a")
        with mock.patch.object(self.runner, "run_command", replying((("--describe",), 0, text, KAFKA_WARNING))):
            stack.describe("synthetic_a")
        self.assertIn(KAFKA_WARNING, stack.target.errors)
        self.assertIn(text, stack.outputs)

    def test_a_listing_an_offset_and_a_socket_table_beside_a_diagnostic_are_no_answer(self) -> None:
        listing = "".join(f"{name}\n" for name in sorted(self.runner.deployed_topics()))
        sockets = socket_tables(["00000000:2384 00000000:0000 0A"])
        reads: tuple[tuple[str, str, str, Callable[[Any], Any], Any], ...] = (
            ("the listing", "--list", listing, lambda stack: self.runner.BrokerTopics(stack, "synthetic", mock.Mock()).listed(), None),
            ("the offsets", "--time", "synthetic_a:0:5\n", lambda stack: stack.offsets("synthetic_a", -1), {}),
            ("the sockets", "cat /proc/net/tcp /proc/net/tcp6", sockets, lambda stack: self.runner.listening(stack, "kafka"), {}),
        )
        for label, word, text, read, nothing in reads:
            with self.subTest(label):
                with mock.patch.object(self.runner, "run_command", replying(((word,), 0, text, ""))):
                    self.assertNotEqual(nothing, read(real_stack(self.runner)))
                for code, out, err in ((0, text, KAFKA_WARNING), (1, text, ""), (0, text + "a synthetic line\n", "")):
                    with mock.patch.object(self.runner, "run_command", replying(((word,), code, out, err))):
                        self.assertEqual(nothing, read(real_stack(self.runner)))

    def offsets(self, text: str) -> dict[int, int]:
        with mock.patch.object(self.runner, "run_command", replying((("--time",), 0, text, ""))):
            found: dict[int, int] = real_stack(self.runner).offsets("t", -2)
        return found

    def test_an_offset_reply_with_a_partition_twice_is_no_offset(self) -> None:
        """Round 4, finding 1: a dictionary kept the last offset of partition 0, and the storage case passed on it."""
        self.assertEqual({0: 5}, self.offsets("t:0:5\n"))
        for text in ("t:0:0\nt:0:5\n", "t:0:5\nt:0:0\n", "t:0:5\nt:0:5\n", "t:0:5\nt:1:0\n", "t:1:5\n"):
            with self.subTest(text=text):
                self.assertEqual({}, self.offsets(text))

    def test_an_offset_line_that_is_cut_or_padded_is_no_offset(self) -> None:
        for text in ("t:0:1", "t:0:12", "t:0:007\n", "t:00:7\n", "t:0:\n", " t:0:7\n", "t:0:7 \n", "t:0:-1\n", "t:0:7\r\n", "t:0:\u0667\n", "x:0:7\n", ""):
            with self.subTest(text=text):
                self.assertEqual({}, self.offsets(text))

    def test_a_dump_whose_offsets_no_broker_can_print_is_no_whole_dump(self) -> None:
        """Round 5, finding 1: every record at offset 0 passed the check of the order. The run made the topic and wrote its records, so each partition holds
        the offsets from 0 on, each once, in the order that the consumer prints them."""
        row = "Partition:{}\tOffset:{}\tsynthetic\ta\n"
        for label, places, count in (
            ("two partitions, each from 0 on", ((0, 0), (1, 0), (0, 1), (1, 1)), 4),
            ("every offset 0", ((0, 0), (0, 0), (0, 0)), 0),
            ("an offset twice", ((0, 0), (0, 1), (0, 1)), 0),
            ("a gap", ((0, 0), (0, 2)), 0),
            ("no start at 0", ((0, 1), (0, 2)), 0),
            ("not in order", ((0, 1), (0, 0)), 0),
            ("more records than asked", tuple((0, number) for number in range(5)), 0),
        ):
            text = "".join(row.format(*place) for place in places)
            with self.subTest(label), mock.patch.object(self.runner, "run_command", replying((("--from-beginning",), 0, text, ""))):
                self.assertEqual(count, len(real_stack(self.runner).dump("synthetic_a", 4)))

    def test_the_two_offsets_of_a_topic_are_judged_together(self) -> None:
        """Round 5, finding 2: an earliest offset of 30001 beside a latest one of 30000 passed the storage case."""
        for earliest, latest, expected in (
            (0, 0, (0, 0)),
            (100, 30000, (100, 30000)),
            (30000, 30000, (30000, 30000)),
            (30001, 30000, None),
            (0, 2**63 - 1, (0, 2**63 - 1)),
            (0, 2**63, None),
        ):
            replies = ((("--time", "-2"), 0, f"t:0:{earliest}\n", ""), (("--time", "-1"), 0, f"t:0:{latest}\n", ""))
            with self.subTest(earliest=earliest, latest=latest), mock.patch.object(self.runner, "run_command", replying(*replies)):
                self.assertEqual(expected, real_stack(self.runner).offset_range("t"))
        for missing in ("-2", "-1"):
            given = [(("--time", code), 0, "" if code == missing else "t:0:5\n", "") for code in ("-2", "-1")]
            with self.subTest(missing=missing), mock.patch.object(self.runner, "run_command", replying(*given)):
                self.assertIsNone(real_stack(self.runner).offset_range("t"))

    def sockets(self, *rows: str, rows_v6: tuple[str, ...] = ()) -> dict[int, str]:
        text = socket_tables(rows, rows_v6)
        with mock.patch.object(self.runner, "run_command", replying((("cat /proc/net/tcp /proc/net/tcp6",), 0, text, ""))):
            found: dict[int, str] = self.runner.listening(real_stack(self.runner), "kafka")
        return found

    def test_a_port_that_listens_on_two_addresses_is_no_table(self) -> None:
        """Round 4, finding 2: a dictionary kept the last address of port 9093, so an open controller port passed when its loopback socket came last."""
        client, open_port, loopback = "00000000:2384 00000000:0000 0A", "00000000:2385 00000000:0000 0A", "0100007F:2385 00000000:0000 0A"
        mapped = "0000000000000000FFFF00000100007F:2385 00000000000000000000000000000000:0000 0A"
        resolver, connected = "0B00007F:2385 00000000:0000 0A", "0100007F:2384 0100007F:C350 01"
        self.assertEqual({9092: "any", 9093: "loopback"}, self.sockets(client, loopback, resolver, connected))
        self.assertEqual({9092: "any", 9093: "loopback"}, self.sockets(client, rows_v6=(mapped,)))
        for label, rows in (
            ("loopback last", (client, open_port, loopback)),
            ("loopback first", (client, loopback, open_port)),
        ):
            with self.subTest(label):
                self.assertEqual({}, self.sockets(*rows))
        with self.subTest("loopback of both tables"):
            self.assertEqual({}, self.sockets(client, loopback, rows_v6=(mapped,)))

    def test_a_socket_table_that_is_cut_is_no_table(self) -> None:
        """Round 5, finding 3: rows that end after the state passed. The forms of a cut table are in ``test_tool_reply.ListeningSockets``."""
        whole = socket_tables(["00000000:2384 00000000:0000 0A"])
        self.assertNotEqual({}, self.sockets("00000000:2384 00000000:0000 0A"))
        for text in ("   0: 00000000:2384 00000000:0000 0A \n", whole.replace(" 0A 00000000:00000000", " 0A "), whole.removesuffix("\n")):
            with (
                self.subTest(text=text[-20:]),
                mock.patch.object(self.runner, "run_command", replying((("cat /proc/net/tcp /proc/net/tcp6",), 0, text, ""))),
            ):
                self.assertEqual({}, self.runner.listening(real_stack(self.runner), "kafka"))

    def test_a_topic_name_listed_twice_is_no_listing(self) -> None:
        names = sorted(self.runner.deployed_topics())
        whole = "".join(f"{name}\n" for name in names)
        for text, expected in ((whole + "a\n", {*names, "a"}), (whole + "a\na\n", None), (whole + f"{names[0]}\n", None), (whole + "a", None)):
            with self.subTest(text=text[-20:]), mock.patch.object(self.runner, "run_command", replying((("--list",), 0, text, ""))):
                self.assertEqual(expected, self.runner.BrokerTopics(real_stack(self.runner), "synthetic", mock.Mock()).listed())

    def test_a_record_of_a_dump_that_is_cut_or_padded_is_no_whole_dump(self) -> None:
        row = "Partition:0\tOffset:0\tsynthetic\t{}\n"
        for text, count in ((row, 1), (row.removesuffix("\n"), 0), (row.replace("Offset:0", "Offset:00"), 0), (row.replace("Partition:0", "Partition:"), 0)):
            with self.subTest(text=text), mock.patch.object(self.runner, "run_command", replying((("--from-beginning",), 0, text, ""))):
                self.assertEqual(count, len(real_stack(self.runner).dump("synthetic_a", 1)))

    def test_the_description_of_the_live_broker_is_read(self) -> None:
        """The reply of a Kafka 4.4.0 broker (Dec 22 2026) for a topic whose ``cleanup.policy`` is a list."""
        text = self.description("synthetic_a").replace("cleanup.policy=delete", "min.insync.replicas=1,cleanup.policy=compact,delete,retention.ms=3600000")
        settings = {"min.insync.replicas": "1", "cleanup.policy": "compact,delete", "retention.ms": "3600000"}
        with mock.patch.object(self.runner, "run_command", replying((("--describe",), 0, text, ""))):
            self.assertEqual((2, settings), real_stack(self.runner).describe("synthetic_a"))
        self.assertIs(True, self.holds(0, text, ""))

    def test_a_blank_line_among_the_messages_of_a_topic_is_no_whole_dump(self) -> None:
        row = "Partition:0\tOffset:{}\tsynthetic\t{{}}\n"
        for text, count in ((row.format(0) + row.format(1), 2), (row.format(0) + "\n" + row.format(1), 0)):
            with self.subTest(count=count), mock.patch.object(self.runner, "run_command", replying((("--from-beginning",), 0, text, ""))):
                self.assertEqual(count, len(real_stack(self.runner).dump("synthetic_a", 2)))

    def test_a_blank_line_of_a_listing_is_no_topic(self) -> None:
        names = sorted(self.runner.deployed_topics())
        for text in ("".join(f"{name}\n" for name in names) + "\n", "\n".join([names[0], "", *names[1:], ""])):
            with self.subTest(text=text[-20:]), mock.patch.object(self.runner, "run_command", replying((("--list",), 0, text, ""))):
                self.assertIsNone(self.runner.BrokerTopics(real_stack(self.runner), "synthetic", mock.Mock()).listed())


class ContainerListings(unittest.TestCase):
    """Round 3, the class of the empty setting: a blank line beside the one ID of ``docker compose ps --quiet`` was dropped before the listing was judged."""

    def test_a_blank_line_beside_the_one_container_is_no_whole_listing(self) -> None:
        for name in ("stack_kafka", "stack_monitoring", "stack_nessie", "stack_openbao", "stack_postgres"):
            if not present(name):
                continue
            runner: Any = import_runner(name)
            for text, expected in (("c" * 64 + "\n", "c" * 64), ("c" * 64 + "\n\n", ""), ("\n" + "c" * 64 + "\n", "")):
                with self.subTest(runner=name, text=text[-3:]):
                    self.assertEqual(expected, runner.one_container(0, text))

    def test_a_cut_line_a_second_one_or_a_failed_read_is_no_container(self) -> None:
        """Round 4: a last line with no line break was taken for a whole one."""
        for name in ("stack_kafka", "stack_monitoring", "stack_nessie", "stack_openbao", "stack_postgres"):
            if not present(name):
                continue
            runner: Any = import_runner(name)
            for code, text in (
                (0, "c" * 64),
                (0, "c" * 63 + "\n"),
                (0, "c" * 64 + "\n" + "d" * 64 + "\n"),
                (0, "c" * 64 + "\r\n"),
                (1, "c" * 64 + "\n"),
                (0, ""),
            ):
                with self.subTest(runner=name, code=code, text=text[-3:]):
                    self.assertEqual("", runner.one_container(code, text))

    @unittest.skipUnless(present("stack_postgres"), SKIPPED)
    def test_a_blank_line_in_the_listing_of_postgres_is_no_list(self) -> None:
        runner: Any = import_runner("stack_postgres")
        stack = mock.Mock(compose=["docker", "compose"])
        for text, expected in (("", []), ("c" * 64 + "\n", ["c" * 64]), ("\n", None), ("c" * 64 + "\n\n", None), ("c" * 64, None)):
            with self.subTest(text=text[-3:]):
                stack.target.read.return_value = (0, text)
                self.assertEqual(expected, runner.Stack.containers(stack))

    @unittest.skipUnless(present("stack_groups"), SKIPPED)
    def test_a_blank_line_on_standard_error_is_a_diagnostic(self) -> None:
        runner: Any = import_runner("stack_groups")
        self.assertTrue(runner.quiet(""))
        for error in ("\n", "\r\n"):
            with self.subTest(error=error):
                self.assertFalse(runner.quiet(error))


@unittest.skipUnless(present("secret_sinks"), SKIPPED)
class ExpectedSuccess(unittest.TestCase):
    """Round 3: a case that expects a whole read compared "the command's own failure" with False, which a deadline and a signal also give."""

    def held(self, change: Callable[[int], int], case: str = "read_and_skipped") -> bool:
        """The verdict of the process read regressions when the status of the read of ``case`` is changed by ``change``: ``read_and_skipped`` must succeed and
        ``failed_alone`` must fail."""
        runner: Any = import_runner("secret_sinks")
        real = runner.read_container_processes

        def read(stack: Any, *arguments: Any, **options: Any) -> tuple[int, str]:
            code, out = real(stack, *arguments, **options)
            return (change(code) if stack.target.tree.name == case else code), out

        stack = mock.Mock()
        stack.record = stand_in_record()
        with (
            tempfile.TemporaryDirectory() as folder,
            mock.patch.object(runner, "read_container_processes", read),
            mock.patch.object(runner, "time", SimpleNamespace(sleep=lambda _: None, monotonic=lambda: 0.0)),
        ):
            runner.process_read_regressions(stack, Path(folder).resolve())
        return bool(checks(stack.record)["process read regressions"]["passed"])

    def test_a_case_that_expects_success_takes_exit_0_alone(self) -> None:
        late = timed_out_reply(subprocess.TimeoutExpired("sh", 5))[0]
        self.assertTrue(self.held(lambda code: code))
        for label, code in (("a deadline", late), ("a signal", -9), ("a failure of its own", 1)):
            with self.subTest(label):
                self.assertFalse(self.held(dict.fromkeys(range(256), code).__getitem__))

    def test_a_case_that_expects_a_failure_takes_the_command_s_own_alone(self) -> None:
        late = timed_out_reply(subprocess.TimeoutExpired("sh", 5))[0]
        self.assertTrue(self.held(lambda code: code, "failed_alone"))
        for label, code in (("a deadline", late), ("a signal", -9), ("a success", 0)):
            with self.subTest(label):
                self.assertFalse(self.held(dict.fromkeys(range(256), code).__getitem__, "failed_alone"))


if __name__ == "__main__":
    unittest.main()

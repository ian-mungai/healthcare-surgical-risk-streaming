"""The shared read of the workloads that ran before a run (it may only refuse), the ledger of what the run started (it alone names what a stop reaches) and
the rules that an owed stop follows from the end of the start command (never from a read).

Failure modes, written before the code (a runner is a script of the end-to-end checks that stops a service group at the end of a case or of its run):

1. A runner sends a group or a project down with no name list, and so stops a workload that ran before the run and that the run did not start.
2. The read of the running workloads fails, is cut short, prints a diagnostic or answers a row that is not whole, and the runner takes it for a read that
   found nothing.
3. The read asks another project than the run's own.
4. The start fails before it makes anything, and the cleanup stops the group all the same.
5. A stop of a named service goes through for a service that ran before the run.
6. The words of the group command are built from nothing, so that they name no service and the command stops the whole group.
7. The listing is cut after one whole row (its last line has its line break), the reader takes it for the whole listing, and a service that ran before the run
   and is not in it is stopped (round 2). Round 3: the stop is no longer built from that listing at all: it names what the run's ledger recorded that the run
   started, so a listing that misses or invents a container changes no stop; the listing only refuses.
8. A reply whose standard error is only blank (a space, a line break) is taken for a clean one.
9. A start whose end is not its own (a lost reply, a deadline) is taken for one that made nothing because two reads show nothing, and the duty to stop is
   cleared before the late scale lands (round 3, rule c).
10. The ledger claims every member of a group before its start, so a workload that the run did not start (it wanted a replica before the run, and the
    run's own reads were stale) is stopped with the run's (round 4): the ledger now takes only the workloads that the start's own report says it scaled up
    from zero, and every member of a start whose outcome is not known.
11. An unknown outcome (a lost or cut reply, exit 255, 124 or 137, an interrupt, a refused stop, a reply that names another workload) owes a stop of every
    workload, so a run stops what it may not have started (round 5, the rule of the card): on any uncertainty nothing is stopped. A run stops only the
    workloads that a confirmed report names, leaves every workload whose ownership is unknown running, and records its cleanup inconclusive with those
    workloads named.
12. A line of another stream completes a report that was cut (round 5): the report is the warning rows of standard error, and only a whole reply that ends
    with its own last row (``scripts.reply_reader.process_reply``) gives one.
"""

from __future__ import annotations

import unittest
from collections.abc import Collection
from pathlib import Path
from typing import Any, cast

from scripts import results
from scripts.stack.admission import EXIT_WAIT
from scripts.stack.groups import EXIT_START_REFUSED
from tests.fast import inherited_workloads as inherited
from tests.fast import run_minimal
from tests.fast.inherited_support import Daemon, rows_reply
from tests.fast.run_registry import Reader

PROJECT = "surgical_risk"


def deployed() -> Daemon:
    daemon = Daemon(groups={"ingestion": ("airbyte_server", "airbyte_worker", "ingest_gateway")})
    daemon.add(PROJECT, "postgres")
    daemon.add(PROJECT, "kafka")
    daemon.add(PROJECT, "ingest_gateway")
    daemon.add(PROJECT, "stopped_one", "exited")
    daemon.add("another_project", "postgres")
    daemon.wanted = {"airbyte_server"}
    return daemon


class ReadTest(unittest.TestCase):
    def test_the_read_names_the_services_of_the_project_that_are_alive_and_no_other(self) -> None:
        daemon = deployed()
        found = inherited.read_inherited(daemon, PROJECT)
        self.assertEqual(frozenset({"postgres", "kafka", "ingest_gateway"}), found.services)
        self.assertEqual(PROJECT, found.project)

    def test_a_paused_and_a_restarting_container_count_as_running(self) -> None:
        daemon = Daemon()
        daemon.add(PROJECT, "kafka", "paused")
        daemon.add(PROJECT, "postgres", "restarting")
        self.assertEqual(frozenset({"kafka", "postgres"}), inherited.read_inherited(daemon, PROJECT).services)

    def test_a_project_with_nothing_running_gives_an_empty_set_only_from_a_read_that_worked(self) -> None:
        self.assertEqual(frozenset(), inherited.read_inherited(Daemon(), PROJECT).services)

    def test_the_read_lists_every_container_of_the_engine_so_that_its_end_can_be_proved_by_the_count(self) -> None:
        daemon = deployed()
        inherited.read_inherited(daemon, PROJECT)
        listing = [words for words in daemon.sent if words[:1] == ["ps"]]
        counts = [words for words in daemon.sent if words[:1] == ["info"]]
        self.assertEqual(1, len(listing))
        self.assertIn("--all", listing[0])
        self.assertFalse([word for word in listing[0] if word.startswith("label=")], "a listing filtered to the project cannot be proved whole")
        self.assertGreaterEqual(len(counts), 2, "the count is read before and after the listing")
        self.assertEqual([counts[0], counts[-1]], [words for words in daemon.sent if words[:1] == ["info"]][:2])

    def test_the_rows_of_other_projects_and_of_containers_that_are_not_alive_are_read_and_ignored(self) -> None:
        daemon = deployed()
        daemon.add("another_project", "kafka", "paused")
        daemon.add(PROJECT, "created_one", "created")
        daemon.add(PROJECT, "dead_one", "dead")
        daemon.add("", "", "running")
        self.assertEqual(frozenset({"postgres", "kafka", "ingest_gateway"}), inherited.read_inherited(daemon, PROJECT).services)


class FailClosedTest(unittest.TestCase):
    """A read that fails or is cut short is an error and never an empty keep list."""

    def refused(self, daemon: Daemon) -> str:
        with self.assertRaises(inherited.InheritedUnread) as caught:
            inherited.read_inherited(daemon, PROJECT)
        return str(caught.exception)

    def test_a_failed_listing_is_unread(self) -> None:
        daemon = deployed()
        daemon.fail = True
        self.refused(daemon)

    def test_a_diagnostic_on_standard_error_is_unread(self) -> None:
        daemon = deployed()
        daemon.diagnostic = "a listing can be cut here\n"
        self.assertNotIn("cut here", self.refused(daemon))

    def test_a_standard_error_of_blanks_alone_is_unread_because_any_text_there_may_say_that_the_reply_was_cut(self) -> None:
        for diagnostic in (" ", "\n", " \n", "\t\n", "\r\n"):
            with self.subTest(diagnostic=diagnostic):
                daemon = deployed()
                daemon.diagnostic = diagnostic
                self.refused(daemon)

    def test_a_listing_that_ends_after_one_whole_row_is_unread_because_its_end_is_not_proved(self) -> None:
        daemon = deployed()
        daemon.cut_rows = True
        self.assertNotIn("postgres", self.refused(daemon))

    def test_a_listing_that_ends_after_one_whole_row_of_a_project_with_one_service_is_read_whole(self) -> None:
        daemon = Daemon()
        daemon.add(PROJECT, "kafka")
        daemon.cut_rows = True
        self.assertEqual(frozenset({"kafka"}), inherited.read_inherited(daemon, PROJECT).services)

    def test_a_listing_whose_rows_are_not_the_count_of_the_engines_containers_is_unread(self) -> None:
        for shown, counted in ((1, 3), (3, 2), (0, 1), (1, 0)):
            rows = "".join(f"{number:064x}|running|{PROJECT}|kafka{number}\n" for number in range(shown))
            with self.subTest(shown=shown, counted=counted), self.assertRaises(inherited.InheritedUnread):
                inherited.read_inherited(self.engine(rows, [f"{counted}\n"] * 4), PROJECT)

    def test_a_count_that_is_not_one_whole_number_or_that_failed_or_wrote_an_error_is_unread(self) -> None:
        rows = f"{1:064x}|running|{PROJECT}|kafka\n"
        for reply in (
            (0, "", ""),
            (0, "1", ""),
            (0, "one\n", ""),
            (0, "1\n1\n", ""),
            (0, "01\n", ""),
            (0, "-1\n", ""),
            (1, "1\n", ""),
            (0, "1\n", " \n"),
            (0, "1\n", "x\n"),
        ):
            with self.subTest(reply=reply), self.assertRaises(inherited.InheritedUnread):
                inherited.read_inherited(self.engine(rows, [reply] * 4), PROJECT)

    def test_a_container_count_that_changes_between_the_reads_is_read_again_and_a_count_that_never_settles_is_unread(self) -> None:
        rows = f"{1:064x}|running|{PROJECT}|kafka\n"
        self.assertEqual(frozenset({"kafka"}), inherited.read_inherited(self.engine(rows, ["2\n", "1\n", "1\n"]), PROJECT).services)
        with self.assertRaises(inherited.InheritedUnread):
            inherited.read_inherited(self.engine(rows, [f"{number}\n" for number in range(1, 30)]), PROJECT)

    @staticmethod
    def engine(rows: str, counts: list[Any]) -> Reader:
        """A reader whose listing is ``rows`` and whose counts are ``counts`` in turn (a text, or a whole reply), the last one again and again."""
        remaining = list(counts)

        def read(words: list[str]) -> tuple[int, str, str]:
            if words[:1] == ["info"]:
                reply = remaining.pop(0) if len(remaining) > 1 else remaining[0]
                return reply if isinstance(reply, tuple) else (0, reply, "")
            return 0, rows, ""

        return read

    def test_a_listing_cut_in_a_row_or_before_its_line_break_is_unread(self) -> None:
        daemon = deployed()
        daemon.cut = True
        self.refused(daemon)

    def test_a_read_that_runs_past_its_time_is_unread(self) -> None:
        daemon = deployed()
        daemon.hangs = True
        self.refused(daemon)

    def test_a_read_that_cannot_start_is_unread(self) -> None:
        def cannot_start(words: list[str]) -> tuple[int, str, str]:
            raise FileNotFoundError("docker")

        with self.assertRaises(inherited.InheritedUnread):
            inherited.read_inherited(cannot_start, PROJECT)

    def test_a_malformed_row_is_unread(self) -> None:
        identifier = "a" * 64
        for out in (
            f"{identifier}|running\n",
            f"short|running|{PROJECT}|kafka\n",
            f"{identifier}|running|{PROJECT}|Kafka;rm\n",
            f"{identifier}|running|{PROJECT}|\n",
            f"{identifier}|running|{PROJECT}|a|b\n",
            f"{identifier}|unheard_of|{PROJECT}|kafka\n",
            f"{identifier}|running|{PROJECT}|kafka",
            "\n",
        ):
            with self.subTest(out=out), self.assertRaises(inherited.InheritedUnread):
                inherited.read_inherited(self.engine(out, ["1\n"]), PROJECT)

    def test_a_container_listed_twice_is_unread(self) -> None:
        identifier = "b" * 64
        out = f"{identifier}|running|{PROJECT}|kafka\n{identifier}|running|{PROJECT}|postgres\n"
        with self.assertRaises(inherited.InheritedUnread):
            inherited.read_inherited(self.engine(out, ["2\n"]), PROJECT)

    def test_a_project_name_that_is_no_name_is_refused_before_a_read(self) -> None:
        daemon = deployed()
        for name in ("", "Project", "a b", "a;b"):
            with self.subTest(name=name), self.assertRaises(inherited.InheritedUnread):
                inherited.read_inherited(daemon, name)
        self.assertEqual([], daemon.sent)


class RecordedReadTest(unittest.TestCase):
    """``read_before_run`` is the read that every runner makes before its start, recorded as one case of the run."""

    @staticmethod
    def record() -> run_minimal.MinimalRecord:
        return run_minimal.MinimalRecord(feature="test", slug="inherited", rerun="none", sources=(Path(__file__),))

    def test_a_read_that_worked_is_recorded_as_passed_and_gives_what_ran(self) -> None:
        record = self.record()
        found = inherited.read_before_run(record, deployed(), PROJECT)
        self.assertIsNotNone(found)
        self.assertEqual({"inherited workloads": True}, {item.case: item.passed for item in record.observations})

    def test_the_texts_of_the_observation_are_fixed_text_of_the_helper_that_a_runner_names_among_its_sources(self) -> None:
        record = self.record()
        inherited.read_before_run(record, deployed(), PROJECT)
        (item,) = record.observations
        texts = [item.case, item.step, item.expected, *cast(Any, item).values["flags"]]
        self.assertTrue(set(texts) <= run_minimal.literals_of([Path(inherited.__file__)]))

    def test_a_read_that_failed_is_recorded_as_failed_and_gives_nothing_never_an_empty_set(self) -> None:
        record = self.record()
        daemon = deployed()
        daemon.fail = True
        self.assertIsNone(inherited.read_before_run(record, daemon, PROJECT))
        self.assertEqual({"inherited workloads": False}, {item.case: item.passed for item in record.observations})


class StopRulesTest(unittest.TestCase):
    def test_the_words_of_the_group_command_name_each_recorded_service_once_in_name_order(self) -> None:
        self.assertEqual(
            ["-m", "scripts.stack.groups", "down", "ingestion", "--only", "airbyte_server", "--only", "airbyte_worker"],
            inherited.group_down_words("ingestion", ["airbyte_worker", "airbyte_server"]),
        )

    def test_the_words_of_the_group_command_are_not_built_from_nothing_because_a_stop_that_names_none_would_stop_the_whole_group(self) -> None:
        named: Collection[str]
        for named in ([], (), frozenset[str]()):
            with self.subTest(named=named), self.assertRaises(inherited.NothingStarted):
                inherited.group_down_words("ingestion", named)

    def test_a_stop_of_a_service_that_ran_before_is_refused_and_another_is_not(self) -> None:
        found = inherited.Inherited(PROJECT, frozenset({"kafka"}))
        with self.assertRaises(inherited.InheritedStop):
            inherited.refuse_inherited(found, ["probe", "kafka"])
        inherited.refuse_inherited(found, ["probe"])

    def test_a_stop_with_no_read_is_refused(self) -> None:
        with self.assertRaises(inherited.InheritedUnread):
            inherited.refuse_inherited(None, ["probe"])

    def test_a_project_wide_down_is_sent_only_when_nothing_ran_before_the_run(self) -> None:
        inherited.require_nothing_inherited(inherited.Inherited(PROJECT, frozenset()), "down")
        with self.assertRaises(inherited.InheritedStop):
            inherited.require_nothing_inherited(inherited.Inherited(PROJECT, frozenset({"kafka"})), "down")
        with self.assertRaises(inherited.InheritedUnread):
            inherited.require_nothing_inherited(None, "down")


class LedgerTest(unittest.TestCase):
    def test_a_ledger_holds_only_what_a_settled_start_confirmed_and_gives_the_members_of_a_group_among_them(self) -> None:
        ledger = inherited.StartLedger()
        self.assertEqual([], ledger.of(("airbyte_server", "airbyte_worker")))
        ledger.settle(ledger.begin(MEMBERS), inherited.Owed(frozenset({"airbyte_worker", "postgres"}), frozenset()))
        self.assertEqual(["airbyte_worker"], ledger.of(("airbyte_server", "airbyte_worker")))
        ledger.settle(ledger.begin(MEMBERS), inherited.Owed(frozenset({"airbyte_server"}), frozenset()))
        self.assertEqual(["airbyte_server", "airbyte_worker"], ledger.of(("airbyte_worker", "airbyte_server", "ingest_gateway")))

    def test_no_read_gives_a_ledger_a_name(self) -> None:
        """Round 3, finding 1: whatever the listing shows (a container that is only in its second read, a listing cut after two rows), the ledger names what the
        run recorded and nothing else."""
        daemon = deployed()
        ledger = inherited.StartLedger()
        inherited.read_inherited(daemon, PROJECT)
        self.assertEqual([], ledger.of(("postgres", "kafka", "ingest_gateway", "airbyte_server")))
        self.assertEqual([], ledger.unconfirmed(("postgres", "kafka", "ingest_gateway", "airbyte_server")))

    def test_a_start_is_unconfirmed_for_every_member_from_before_it_is_sent_until_its_result_settles_it(self) -> None:
        """Round 5, finding 1: the provisional entry is written before the start is sent, so an interrupt anywhere before the result is read leaves the
        group's workloads named and none of them to stop."""
        ledger = inherited.StartLedger()
        key = ledger.begin(MEMBERS)
        self.assertEqual([], ledger.of(MEMBERS))
        self.assertEqual(sorted(MEMBERS), ledger.unconfirmed(MEMBERS))
        ledger.settle(key, inherited.Owed(frozenset({"airbyte_server"}), frozenset()))
        self.assertEqual(["airbyte_server"], ledger.of(MEMBERS))
        self.assertEqual([], ledger.unconfirmed(MEMBERS), "the settled start no longer holds its provisional entry")

    def test_a_workload_that_a_confirmed_report_names_is_never_also_unconfirmed_by_the_same_start(self) -> None:
        ledger = inherited.StartLedger()
        ledger.settle(ledger.begin(MEMBERS), inherited.Owed(frozenset({"airbyte_server"}), frozenset(MEMBERS)))
        self.assertEqual(["airbyte_server"], ledger.of(MEMBERS))
        self.assertEqual(["airbyte_worker", "airbyte_workload_launcher"], ledger.unconfirmed(MEMBERS))

    def test_the_latest_start_that_names_a_workload_decides_it(self) -> None:
        """Round 5, whole-run check: a start whose result is unknown, sent after a start that confirmed a workload (and a stop of it), may have started
        it again, so the workload is unconfirmed and no stop names it; a confirmed report after an unknown one gives it back."""
        ledger = inherited.StartLedger()
        ledger.settle(ledger.begin(MEMBERS), inherited.Owed(frozenset({"airbyte_server"}), frozenset()))
        ledger.settle(ledger.begin(MEMBERS), inherited.Owed(frozenset(), frozenset(MEMBERS)))
        self.assertEqual([], ledger.of(MEMBERS))
        self.assertEqual(sorted(MEMBERS), ledger.unconfirmed(MEMBERS))
        ledger.settle(ledger.begin(MEMBERS), inherited.Owed(frozenset({"airbyte_worker"}), frozenset()))
        self.assertEqual(["airbyte_worker"], ledger.of(MEMBERS))
        self.assertEqual(["airbyte_server", "airbyte_workload_launcher"], ledger.unconfirmed(MEMBERS))
        ledger.begin(MEMBERS)
        self.assertEqual([], ledger.of(MEMBERS), "a start that is sent and not settled names every member as unconfirmed")

    def test_the_unconfirmed_workloads_of_each_start_are_kept_by_name(self) -> None:
        ledger = inherited.StartLedger()
        ledger.settle(ledger.begin(MEMBERS), inherited.Owed(frozenset(), frozenset({"airbyte_worker"})))
        ledger.settle(ledger.begin(MEMBERS), inherited.Owed(frozenset(), frozenset({"airbyte_server"})))
        self.assertEqual(["airbyte_server", "airbyte_worker"], ledger.unconfirmed(MEMBERS))

    def test_the_duty_to_stop_is_derived_from_the_ledger_alone_and_ended_by_a_stop_that_exited_zero(self) -> None:
        """Round 6, finding 2: one write of the ledger says what the run started and owes, and a later stop ends the duty for what it had taken."""
        ledger = inherited.StartLedger()
        self.assertEqual([], ledger.owed(MEMBERS))
        key = ledger.begin(MEMBERS)
        self.assertEqual([], ledger.owed(MEMBERS), "a start that is sent and not settled owes no stop")
        ledger.settle(key, inherited.Owed(frozenset({"airbyte_server", "airbyte_worker"}), frozenset({"airbyte_workload_launcher"})))
        self.assertEqual(["airbyte_server", "airbyte_worker"], ledger.owed(MEMBERS))
        self.assertEqual(["airbyte_server"], ledger.owed(("airbyte_server", "kafka")))
        ledger.release()
        self.assertEqual([], ledger.owed(MEMBERS))
        self.assertEqual(["airbyte_server", "airbyte_worker"], ledger.of(MEMBERS), "the stop that was sent still names what the run started")
        ledger.settle(ledger.begin(MEMBERS), inherited.Owed(frozenset({"airbyte_worker"}), frozenset()))
        self.assertEqual(["airbyte_worker"], ledger.owed(MEMBERS), "a start after the stop owes its own")
        ledger.settle(ledger.begin(MEMBERS), inherited.Owed(frozenset(), frozenset({"airbyte_worker"})))
        self.assertEqual([], ledger.owed(MEMBERS), "a later start that could not confirm the workload takes the duty away")


MEMBERS = ("airbyte_server", "airbyte_worker", "airbyte_workload_launcher")
SAID = "groups: group ingestion is up: started airbyte_server\n"
FAILED = "k3s_scale_failed"
# Rows of the status 0 and 1 with which no start ends: those of a stop, of the admission command and of commands that have nothing to do with a group.
OTHER_ROWS = (
    "groups_down_stopped",
    "groups_down_nothing_running",
    "groups_down_others_left",
    "the_scale_to_zero_was_not",
    "k3s_still_running",
    "group_service_not_stopped",
    "k3s_stop_then_sweep_failed",
    "admission_admitted",
    "exited_0",
    "exited_1",
)
REFUSED_ROWS = ("groups_start_refused_unread", "groups_start_refused_scales_down", "groups_start_refused_live")


def said(names: Collection[str], unconfirmed: Collection[str] = (), row: str = "groups_up_started") -> tuple[int, str, str]:
    """The whole reply of an ``up`` that scaled ``names`` up from zero, could not confirm ``unconfirmed`` and ended with ``row``."""
    return rows_reply(row, scaled=names, unconfirmed=unconfirmed, product=SAID)


def broken_replies() -> dict[str, tuple[int, str, str]]:
    """Replies of the status 0 or 1 that are no whole report of a start."""
    code, out, err = said(MEMBERS)
    warnings = err.removesuffix(results.line("groups_up_started"))
    _, _, failure = said(["airbyte_server"], row=FAILED)
    return {
        "no row at all": (0, SAID, ""),
        "an empty failure": (1, "", ""),
        "a report cut before its last line break": (code, out, err.removesuffix("\n")),
        "a report cut after a warning row": (code, out, warnings),
        "a report cut inside a name": (code, out, err[: err.index("airbyte_worker") + 9]),
        "a name that is no member": said(["airbyte_server", "airbyte_cron"]),
        "an unconfirmed name that is no member": said([], ["airbyte_cron"]),
        "a name in both families": said(["airbyte_server"], ["airbyte_server"]),
        "two last rows": (code, out, err + results.line("groups_up_started")),
        "a warning of another command": (code, out, results.line("groups_stop_not_confirmed_airbyte_server") + err),
        "a line that is no row": (code, out, "a diagnostic\n" + err),
        "a product beside a failure": (1, SAID, failure),
        "the row of a failure beside the status of a success": (0, "", failure),
        "a report on standard output": (0, SAID + warnings, results.line("groups_up_started") + "\n"),
        "a workload that is named twice": (code, out, results.line("groups_scaled_from_zero_airbyte_server") + err),
        "a workload that is named twice as unconfirmed": twice_unconfirmed(),
        "a scaled workload beside nothing to start": said(["airbyte_server"], row="groups_up_nothing_to_start"),
        "an unconfirmed workload beside nothing to start": said([], ["airbyte_server"], "groups_up_nothing_to_start"),
        **{f"a report beside the row {row}": said(["airbyte_server"], row=row) for row in OTHER_ROWS},
        **{f"no report beside the row {row}": said([], row=row) for row in OTHER_ROWS},
    }


def twice_unconfirmed() -> tuple[int, str, str]:
    code, out, err = said([], ["airbyte_server"], FAILED)
    return code, out, results.line("groups_scale_not_confirmed_airbyte_server") + err


class StartReportTest(unittest.TestCase):
    """The names that a start owns are the ones that the warning rows of its own whole reply name, each a member of the group, and no other. The names that it
    could not confirm are named too, and never owned."""

    def test_a_whole_report_gives_the_workloads_that_it_names_and_nothing_else(self) -> None:
        for row in ("groups_up_started", FAILED):
            with self.subTest(row=row):
                self.assertEqual(
                    inherited.Reported(row, frozenset({"airbyte_server", "airbyte_worker"}), frozenset()),
                    inherited.start_report(*said(["airbyte_worker", "airbyte_server"], row=row), MEMBERS),
                )
        self.assertEqual(
            inherited.Reported("groups_up_nothing_to_start", frozenset(), frozenset()),
            inherited.start_report(*said([], row="groups_up_nothing_to_start"), MEMBERS),
        )

    def test_a_whole_report_gives_the_workloads_that_it_could_not_confirm_apart_from_those_that_it_scaled(self) -> None:
        self.assertEqual(
            inherited.Reported(FAILED, frozenset({"airbyte_server"}), frozenset({"airbyte_workload_launcher", "airbyte_worker"})),
            inherited.start_report(*said(["airbyte_server"], ["airbyte_workload_launcher", "airbyte_worker"], FAILED), MEMBERS),
        )

    def test_a_reply_that_is_not_whole_doubled_or_not_of_the_group_is_no_report(self) -> None:
        for name, reply in broken_replies().items():
            with self.subTest(reply=name):
                self.assertIsNone(inherited.start_report(*reply, MEMBERS))

    def test_each_end_that_can_follow_a_scale_is_a_row_of_the_status_of_a_failure_and_is_a_report(self) -> None:
        self.assertEqual({1}, {results.TABLE[row].status for row in inherited.START_FAILED_ROWS})
        for row in inherited.START_FAILED_ROWS:
            with self.subTest(row=row):
                self.assertEqual(
                    inherited.Reported(row, frozenset({"airbyte_server"}), frozenset()), inherited.start_report(*said(["airbyte_server"], row=row), MEMBERS)
                )


class StartOwesTest(unittest.TestCase):
    """What a start owes (``owed_by``), by its own whole reply: it owes a stop only for the workloads that its report confirms, and names as unknown every
    workload whose ownership it cannot confirm. Round 5: an unknown outcome stops nothing."""

    everything = inherited.Owed(frozenset(), frozenset(MEMBERS))

    def test_a_start_that_ended_owes_the_stop_of_the_workloads_that_it_reported_and_nothing_is_unknown(self) -> None:
        for row in ("groups_up_started", FAILED):
            with self.subTest(row=row):
                self.assertEqual(inherited.Owed(frozenset({"airbyte_worker"}), frozenset()), inherited.owed_by(*said(["airbyte_worker"], row=row), MEMBERS))

    def test_a_start_that_reported_nothing_owes_nothing(self) -> None:
        for row in ("groups_up_nothing_to_start", FAILED):
            with self.subTest(row=row):
                self.assertEqual(inherited.Owed(), inherited.owed_by(*said([], row=row), MEMBERS))

    def test_a_start_that_could_not_confirm_a_scale_leaves_that_workload_unknown_and_stops_only_the_confirmed(self) -> None:
        self.assertEqual(
            inherited.Owed(frozenset({"airbyte_server"}), frozenset({"airbyte_worker"})),
            inherited.owed_by(*said(["airbyte_server"], ["airbyte_worker"], FAILED), MEMBERS),
        )

    def test_a_start_whose_own_end_says_that_it_scaled_nothing_owes_nothing(self) -> None:
        for row in ("notice_usage", "groups_waits_memory", "groups_waits_slot", *REFUSED_ROWS):
            with self.subTest(row=row):
                self.assertEqual(inherited.Owed(), inherited.owed_by(*said([], row=row), MEMBERS))

    def test_a_start_that_says_that_it_scaled_nothing_beside_a_report_of_a_scale_contradicts_itself_and_leaves_every_member_unknown(self) -> None:
        for row in ("notice_usage", "groups_waits_memory", *REFUSED_ROWS):
            for scaled, unconfirmed in ((["airbyte_server"], []), ([], ["airbyte_server"])):
                with self.subTest(row=row, scaled=scaled):
                    self.assertEqual(self.everything, inherited.owed_by(*said(scaled, unconfirmed, row), MEMBERS))

    def test_a_start_whose_end_is_not_its_own_stops_nothing_and_leaves_every_member_unknown_whatever_its_text_says(self) -> None:
        _, out, err = said(MEMBERS)
        for code in (255, 124, 137, 127, -9):
            for product, rows in ((out, err), ("", err), ("", "")):
                with self.subTest(code=code, rows=rows):
                    self.assertEqual(self.everything, inherited.owed_by(code, product, rows, MEMBERS))

    def test_a_start_that_ended_with_no_whole_report_stops_nothing_and_leaves_every_member_unknown(self) -> None:
        for name, reply in broken_replies().items():
            with self.subTest(reply=name):
                self.assertEqual(self.everything, inherited.owed_by(*reply, MEMBERS))


class JobOwesTest(unittest.TestCase):
    """What a job that can start the group owes (``job_owes``): it stops only what its complete tags name. A job that gave no end, a tag that is missing,
    ``unknown``, cut or not of the group, leaves every member unknown and stops nothing."""

    def test_a_job_that_gave_no_end_stops_nothing_and_leaves_every_member_unknown(self) -> None:
        self.assertEqual(inherited.Owed(frozenset(), frozenset(MEMBERS)), inherited.job_owes(False, "none", "none", MEMBERS))

    def test_a_job_that_ended_owes_what_its_own_tag_says_is_left_and_no_other_workload(self) -> None:
        self.assertEqual(inherited.Owed(frozenset(), frozenset()), inherited.job_owes(True, "none", "none", MEMBERS))
        self.assertEqual(
            inherited.Owed(frozenset({"airbyte_server", "airbyte_worker"}), frozenset()),
            inherited.job_owes(True, "airbyte_server,airbyte_worker", "none", MEMBERS),
        )

    def test_a_job_that_names_the_workloads_that_it_could_not_confirm_leaves_exactly_those_unknown(self) -> None:
        """Round 5, finding 3: a refused stop inside the job leaves the job's own record unknown for that workload, which the run names and never stops."""
        self.assertEqual(
            inherited.Owed(frozenset(), frozenset({"airbyte_worker"})),
            inherited.job_owes(True, "unknown", "airbyte_worker", MEMBERS),
        )
        self.assertEqual(
            inherited.Owed(frozenset({"airbyte_server"}), frozenset({"airbyte_worker"})),
            inherited.job_owes(True, "airbyte_server", "airbyte_worker", MEMBERS),
        )

    def test_a_job_whose_stop_failed_and_whose_tags_name_nothing_leaves_every_member_unknown_and_no_read_or_cleanup_settles_it(self) -> None:
        """Round 7, finding 2: ``unknown`` with nothing named (a stop that waited for a pod of a sync) left every member unknown until a read of zeros
        cleared it, so a run saved a clean pass while a worker could still want a replica. Nothing settles it now: the members stay unconfirmed and named, and
        the run's cleanup stays inconclusive."""
        owed = inherited.job_owes(True, "unknown", "none", MEMBERS)
        self.assertEqual(inherited.Owed(frozenset(), frozenset(MEMBERS)), owed)
        self.assertEqual(
            ("stop", "unknown"), tuple(inherited.Owed._fields), "an entry holds what the run stops and what is unknown, and no flag that a read can clear"
        )
        ledger = inherited.StartLedger()
        key = ledger.begin(MEMBERS)
        ledger.settle(key, owed)
        self.assertEqual(sorted(MEMBERS), ledger.unconfirmed(MEMBERS))
        self.assertFalse(hasattr(ledger, "cleared"), "the ledger has no way to clear an unknown entry")
        self.assertEqual([], ledger.owed(MEMBERS))

    def test_a_job_that_ended_with_a_tag_that_is_missing_cut_or_not_of_the_group_stops_nothing_and_leaves_every_member_unknown(self) -> None:
        for left, unknown in (
            (None, "none"),
            ("none", None),
            ("", "none"),
            ("airbyte_server,kafka", "none"),
            ("airbyte_server,airbyte_serv", "none"),
            ("airbyte_server,airbyte_server", "none"),
            ("none", "airbyte_wor"),
            ("none", "kafka"),
            ("none", ""),
            ("unknown", "unknown"),
            ("unknown", None),
        ):
            with self.subTest(left=left, unknown=unknown):
                self.assertEqual(inherited.Owed(frozenset(), frozenset(MEMBERS)), inherited.job_owes(True, left, unknown, MEMBERS))


class StartOutcomeTest(unittest.TestCase):
    """Rule (c): the duty to stop what a start may have made is cleared only by the command's own end, never by a read that shows nothing."""

    def test_a_start_that_ended_with_a_row_of_the_scalers_refusal_made_nothing(self) -> None:
        self.assertEqual(3, EXIT_START_REFUSED)
        for row in REFUSED_ROWS:
            with self.subTest(row=row):
                self.assertEqual(inherited.MADE_NOTHING, inherited.start_outcome(*rows_reply(row)))

    def test_the_status_of_a_refusal_with_any_other_row_is_not_the_scalers_word(self) -> None:
        self.assertEqual(inherited.UNKNOWN, inherited.start_outcome(EXIT_START_REFUSED, "", results.line("exited_3")))
        self.assertEqual(inherited.UNKNOWN, inherited.start_outcome(EXIT_START_REFUSED, "", ""))
        self.assertEqual(inherited.UNKNOWN, inherited.start_outcome(1, "", results.line(REFUSED_ROWS[0])), "the row of a refusal at another status")
        self.assertEqual(inherited.UNKNOWN, inherited.start_outcome(EXIT_WAIT, "", results.line("exited_75")), "no word of the group's admission")
        self.assertEqual(inherited.UNKNOWN, inherited.start_outcome(EXIT_WAIT, "", results.line("admission_waits_memory")), "the row of another command")

    def test_a_start_that_waits_or_was_used_wrongly_made_nothing(self) -> None:
        for row in ("groups_waits_memory", "groups_waits_slot", "notice_usage"):
            with self.subTest(row=row):
                self.assertEqual(inherited.MADE_NOTHING, inherited.start_outcome(*rows_reply(row)))

    def test_a_start_that_is_done_or_failed_in_its_own_words_part_way_ended_and_owes_its_stop(self) -> None:
        self.assertEqual(inherited.ENDED, inherited.start_outcome(*rows_reply("groups_up_started", product=SAID)))
        self.assertEqual(inherited.ENDED, inherited.start_outcome(*rows_reply(FAILED)), "a plain failure may have scaled part of the group")

    def test_the_row_of_another_command_and_a_report_that_contradicts_itself_are_no_end_of_a_start(self) -> None:
        for name, reply in broken_replies().items():
            if "no member" not in name:  # the outcome names no group, so it cannot know its members
                with self.subTest(reply=name):
                    self.assertEqual(inherited.UNKNOWN, inherited.start_outcome(*reply))

    def test_an_end_that_is_not_the_commands_own_is_unknown(self) -> None:
        for code in (255, 124, 137, 127, 4, -9, -15):
            for err in ("", results.line("groups_up_started"), results.line(FAILED)):
                with self.subTest(code=code, err=err):
                    self.assertEqual(inherited.UNKNOWN, inherited.start_outcome(code, "", err))


if __name__ == "__main__":
    unittest.main()

"""A run deletes only what it proved it created, and an identity lookup error refuses (card "Other runners: first or last pin row wins, and deletions
without a creation proof", items 2 and 3).

Failure modes covered here:
- A check of whether a place lies inside another reads an error of an identity lookup (``samefile``, ``stat``) as "not the same file", so a source inside the
  repository passes as one outside it (item 3).
- The check misses a place inside the folder that is named through a link, through ``..`` or in another letter case on a volume that does not tell cases
  apart.
- The refusal names a path.
- A phase 2 runner or a shared helper removes a file or folder by its path alone (``unlink``, ``rmdir``, ``os.remove``, ``shutil.rmtree``,
  ``data_cache.remove_tree``), so a name that another actor put there goes too. Closed by one rule, ``data_cache.remove_own`` and ``remove_created``: a run
  removes only what its creation journal holds with the identity that it was made with, or what lies in a folder that it made. The scan below fails on any
  other removal call, except the reasoned ones of ``ALLOWED``. A binding file and the files of its run folder go only by the bound-file rule
  (``data_cache.remove_bound``, lead answer Q2 (a), Dec 16 2026): the run's token in the binding's name and the run record in it.
- The Airbyte runner deleted a cluster object by its name alone. Closed by the owner's decision of Dec 5 2026: the runner makes and deletes no cluster object
  (``tests/slow/test_runner_airbyte_exits.py``, ``ProbesMovedTest``), and its texts stay in the scan below.
- Round 3 (Sol P6): the scan saw only file removals, so a direct tool call (``delete-bucket``, ``kubectl delete``, ``docker stop``) went unseen, and the
  short list of product actions only confirmed that its listed stops exist. Closed: every removal form is scanned (``tool_removals``) and each hit is
  proven or listed (``TOOL_REMOVALS``).
- Review of Dec 22 2026: the lists failed on a checkout that holds only the tracked runners, as the hosted run is, and a second removal inside a listed
  function changed nothing. Closed: a checkout judges the entries of the files that it holds (``judged``), and each entry holds its number of sites
  (``SEVERAL_SITES``). Round 4 found the same gap in the list of file removals (``ALLOWED``): each of its entries is one call. Rounds 5 and 6 found it
  inside a script: a second ``rm``, or a removal in a form that the scan did not know, beside a listed one changed nothing. Closed by the owner's rule of
  Dec 22 2026, which judges no form: a text is read by a person when it holds a listed removal word (``REMOVAL_WORDS``), or when it has several words and
  any ``>`` sign, and each listed text is held by the digest of its source as the file holds it (``SCRIPT_SITES``). Known limits: a removal with neither a
  listed word nor a ``>`` sign (a copy over a file, ``.kill()``, ``.terminate()``) is not seen; and a digest covers one text, so not what the code around it
  adds to it (``"rm " + name``, ``.format``, a list of arguments).
- The admission runner's check that its local decision file is unchanged reads a failed lookup as "nothing there", so two failed lookups compare equal and
  the check passes (``stack_admission.note_state``).
"""

from __future__ import annotations

import ast
import errno
import hashlib
import itertools
import json
import os
import re
import tempfile
import unittest
from collections import Counter
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple
from unittest import mock

from tests.fast import data_cache
from tests.fast.runner_import import E2E, import_runner

ROOT = Path(__file__).resolve().parents[2]
# The phase 2 runners (owner, Dec 8 2026: "Phase 2 is the platform only") and the shared helpers that remove files. The removal primitives themselves live in
# ``tests/fast/data_cache.py``. ``tests/fast/run_registry.py`` and ``tests/fast/admitted_launch.py`` are not read here: the words of each stop, kill or
# removal are ``run_registry.act_words``' alone, which ``test_docker_gate_closed`` holds.
PHASE_2_RUNNERS = (
    "capacity_probe",
    "catalog_proof",
    "commit_guards",
    "deadline",
    "deployed_faults",
    "environment_plan",
    "host_checkout",
    "pinned_images",
    "retention_stack",
    "run_record",
    "runner_checks",
    "secret_sinks",
    "snapshot_retention",
    "spark_launch",
    "stack_admission",
    "stack_airbyte",
    "stack_caddy",
    "stack_dagster",
    "stack_groups",
    "stack_jobs_records",
    "stack_joined",
    "stack_kafka",
    "stack_monitoring",
    "stack_nessie",
    "stack_openbao",
    "stack_postgres",
    "state_bootstrap",
    "teardown_fixtures",
)
SHARED_HELPERS = (
    "tests/fast/docker_gate.py",
    "tests/fast/image_tag.py",
    "tests/fast/inherited_workloads.py",
    "tests/fast/local_secrets.py",
    "tests/fast/own_process.py",
    "tests/fast/owned_removal.py",
    "tests/fast/run_data.py",
    "tests/fast/run_minimal.py",
    "tests/fast/run_save.py",
    "tests/fast/sealed_record.py",
    "tests/fast/slot_teardown.py",
    "tests/fast/workload_storage.py",
)
REMOVALS = frozenset({"unlink", "rmdir", "rmtree", "remove_tree", "removedirs"})
# (file, function, removed expression) of a removal call that the scan accepts, with the proof that the run made what it removes. Each is in the site
# table of the card.
ALLOWED: dict[tuple[str, str, str], str] = {
    ("tests/e2e/deployed_faults.py", "spend", "os"): (
        "the pending preview of this command's own earlier preview call, spent once its one-time code matched: the code's digest in the file is the proof "
        "(lead, Dec 16 2026, answer Q3 (a))"
    ),
    (
        "tests/e2e/stack_joined.py",
        "replay_cases",
        "store.path_of(substitute)",
    ): "the version file that the stand-in store's land_file returned for the run's own landing (the tool's ID)",
}


class LiesIn(unittest.TestCase):
    """``data_cache.lies_in``: the one check whether a place is a folder or lies in it, by path and by device and inode, in which a lookup error refuses."""

    def setUp(self) -> None:
        scratch = tempfile.TemporaryDirectory(prefix="lies_in_")
        self.addCleanup(scratch.cleanup)
        self.top = Path(os.path.realpath(scratch.name))
        self.folder = self.top / "kept_place"
        self.inner = self.folder / "below" / "file.txt"
        self.inner.parent.mkdir(parents=True)
        self.inner.write_text("synthetic\n")
        self.outside = self.top / "outside.txt"
        self.outside.write_text("synthetic\n")

    def test_a_place_inside_and_the_folder_itself_lie_in_it_and_a_place_outside_does_not(self) -> None:
        self.assertTrue(data_cache.lies_in(self.inner, self.folder))
        self.assertTrue(data_cache.lies_in(self.folder, self.folder))
        self.assertFalse(data_cache.lies_in(self.outside, self.folder))

    def test_a_place_named_through_a_link_or_dotdot_is_found_inside(self) -> None:
        link = self.top / "alias"
        link.symlink_to(self.folder)
        self.assertTrue(data_cache.lies_in(link / "below" / "file.txt", self.folder))
        self.assertTrue(data_cache.lies_in(self.top / "elsewhere" / ".." / "kept_place" / "below", self.folder))
        self.assertTrue(data_cache.lies_in(self.inner, link))

    def test_an_identity_lookup_error_refuses_and_is_never_read_as_not_the_same_file(self) -> None:
        real_stat = os.stat

        def failing(path: object, *args: object, **kwargs: object) -> os.stat_result:
            if Path(os.fsdecode(path)) == self.folder:  # type: ignore[arg-type]
                raise PermissionError(errno.EACCES, "synthetic")
            return real_stat(path, *args, **kwargs)  # type: ignore[arg-type]

        # The place is outside by path, so only the identity lookups can tell, and one of them fails: that is no answer, never "outside".
        with mock.patch.object(os, "stat", failing), self.assertRaises(data_cache.DataCacheError) as caught:
            data_cache.lies_in(self.outside, self.folder)
        self.assertEqual(data_cache.UNCOMPARED, caught.exception.reason)

    def test_control_a_place_inside_by_path_is_inside_whatever_a_later_lookup_would_give(self) -> None:
        with mock.patch.object(os, "stat", side_effect=PermissionError(errno.EACCES, "synthetic")):
            self.assertTrue(data_cache.lies_in(self.inner, self.folder))

    def test_a_resolution_error_refuses(self) -> None:
        def failing(path: object, *args: object, **kwargs: object) -> str:
            raise OSError(errno.ELOOP, "synthetic")

        with mock.patch.object(os.path, "realpath", failing), self.assertRaises(data_cache.DataCacheError) as caught:
            data_cache.lies_in(self.inner, self.folder)
        self.assertEqual(data_cache.UNCOMPARED, caught.exception.reason)

    def test_the_refusal_names_no_path(self) -> None:
        self.assertIn(data_cache.UNCOMPARED, data_cache.REASONS)
        for part in self.folder.parts[1:]:
            self.assertNotIn(part, data_cache.UNCOMPARED)


class AdmissionNoteState(unittest.TestCase):
    def setUp(self) -> None:
        self.runner = import_runner("stack_admission")
        scratch = tempfile.TemporaryDirectory(prefix="note_state_")
        self.addCleanup(scratch.cleanup)
        self.note = Path(scratch.name) / "decision.txt"

    def test_control_a_missing_note_is_none_and_a_note_that_is_there_has_its_state(self) -> None:
        self.assertIsNone(self.runner.note_state(self.note))
        self.note.write_text("synthetic\n")
        self.assertEqual(self.runner.note_state(self.note), self.runner.note_state(self.note))
        self.assertIsNotNone(self.runner.note_state(self.note))

    def test_two_failed_lookups_never_compare_as_the_same_state(self) -> None:
        self.note.write_text("synthetic\n")
        with (
            mock.patch.object(Path, "lstat", side_effect=PermissionError(errno.EACCES, "synthetic")),
            mock.patch.object(os, "lstat", side_effect=PermissionError(errno.EACCES, "synthetic")),
        ):
            first, second = self.runner.note_state(self.note), self.runner.note_state(self.note)
        self.assertIsNotNone(first)
        self.assertNotEqual(first, second)


def removal_calls(path: Path) -> list[tuple[str, str, int]]:
    """Every call of a removal in ``path``, as (enclosing function, the expression it is called on, line): ``x.unlink()``, ``os.remove``,
    ``shutil.rmtree``, ``data_cache.remove_tree`` and the like."""
    found: list[tuple[str, str, int]] = []

    def visit(node: ast.AST, names: tuple[str, ...]) -> None:
        for child in ast.iter_child_nodes(node):
            inner = (*names, child.name) if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef) else names
            if isinstance(child, ast.Call) and isinstance(child.func, ast.Attribute):
                attribute, base = child.func.attr, ast.unparse(child.func.value)
                if attribute in REMOVALS or (attribute == "remove" and base == "os"):
                    found.append((".".join(inner), base, child.lineno))
            visit(child, inner)

    visit(ast.parse(path.read_text()), ())
    return found


# The short list of product actions that delete what a run did not create (lead, Dec 16 2026, answer Q4 (a)): the product's own group command, ``python -m
# scripts.stack.groups down ingestion``, stops the workloads that it is given by ``--only`` and its sweep deletes the ended job pods that Airbyte made for
# them. A runner sends it only under ``--start-and-stop-group ingestion`` (``stack_groups``), for the workloads that its own ledger names
# (``inherited_workloads.group_down_words``); no runner deletes a job pod itself.
PRODUCT_ACTIONS: dict[tuple[str, str], str] = {
    ("tests/e2e/stack_groups.py", "down_ingestion"): "the group command's stop and job-pod sweep of what the run's own ledger names, a product action",
}


# The scan above sees only file removals, so a direct tool call (an S3 ``delete-bucket``, a ``kubectl delete``, a ``docker stop``) goes unseen there. This one
# reads every text of a file. A text is a removal text when one of its words is in ``REMOVAL_WORDS``, in any letter case, or when it has several words and any
# ``>`` sign. A word is a run of letters, whole and also split inside ``camelCase``. Nothing else about the text is judged, so no form of a command has to be
# known, and a text that removes nothing is listed too, with that as its reason. A text is held whole, by the digest of its source (``SCRIPT_SITES``), so any
# change of it asks for a new reading; only one plain word in double quotes (an argument) is counted under that word instead. Each site, by (file, function,
# word), is in ``TOOL_REMOVALS``: proven, where the function must call the proof (``Proven``) or be reached only through it (``Gated``), or listed with its
# reason (a text). A site that is in neither fails, and so does an entry that no site holds any more.
REMOVAL_WORDS = frozenset(
    {"rm", "rmi", "rmp", "rmdir", "rmtree", "removedirs", "unlink", "rb", "mv", "shred", "truncate"}
    | {"delete", "del", "remove", "drop", "dropdb", "dropuser", "destroy", "purge", "prune", "uninstall", "terminate"}
    | {"stop", "stopp", "kill", "killall", "pkill", "down", "flushall", "flushdb"}
)
WORD = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+")
LETTERS = re.compile(r"[A-Za-z]+")
SEVERAL_WORDS = re.compile(r"\S\s+\S")
SCRIPT = "script"


def text_digest(source: str) -> str:
    """The short digest that stands for a whole text in ``SCRIPT_SITES``, made of its source as the file holds it."""
    return hashlib.sha256(source.encode()).hexdigest()[:12]


def holds_removal(text: str) -> bool:
    """Whether one of the words of ``text`` is a removal word, or ``text`` has several words and a ``>`` sign."""
    words = {word.lower() for word in (*WORD.findall(text), *LETTERS.findall(text))}
    return not words.isdisjoint(REMOVAL_WORDS) or (">" in text and SEVERAL_WORDS.search(text) is not None)


@dataclass(frozen=True)
class Proven:
    """A removal whose function calls the proof that the run made what it removes: a call whose callee ends with ``call``."""

    call: str


@dataclass(frozen=True)
class Gated:
    """A removal whose function is reached only from inside a call of ``gate`` (the function itself, or a function that calls it and is reached so)."""

    gate: str


OWN_LOCAL = "a change of the run's own local Compose project only (``require_own`` or the run's own registered names), which the run made"
REFUSED_DELETE = (
    "a delete that the object store must refuse, on a key of the run that holds no object: one that is let through removes no object, and a delete "
    "marker that it leaves is registered and removed by its exact version"
)
NOT_A_REMOVAL = "not a removal: the word is a label, a step name, a key or a list of verbs that the runner allows or refuses"
OWN_SCHEDULE = "the stop that undoes the run's own start of the schedule, by the state ID that the run bound before that start"
OWN_RETENTION = (
    "the product's daily deletion of expired runs and their logs, launched in the run's own local Dagster, where the test launched every run: the job's name, "
    "its configuration and a check of its folder"
)
PSQL_SETTING = "no removal: ``ON_ERROR_STOP`` is a setting of psql"
PRINTS_ONLY = "a stand-in script that only prints: the ``>`` sends its text to standard error"
PRINTS_AND_WAITS = "stand-in scripts that only print and, to pass their time limit, wait: the ``>`` sends their text to standard error"
OWN_TEMP = "the script's own ``mktemp`` file, removed by the same script that made it"
TOOL_REMOVALS: dict[tuple[str, str, str], Proven | Gated | str] = {
    # Proven by the run's own creation record.
    ("tests/fast/owned_removal.py", "remove_proven", "remove"): Proven("identity_read"),
    ("tests/fast/owned_removal.py", "remove_proven", "stop"): Proven("identity_read"),
    ("tests/e2e/catalog_proof.py", "ProbeObjects.delete", "delete-object"): Proven("version_of"),
    ("tests/e2e/teardown_fixtures.py", "WrittenObjects.delete", "delete-object"): Proven("version"),
    ("tests/e2e/teardown_fixtures.py", "Fixture.take_back", "delete-object"): Proven("version_of"),
    ("tests/e2e/teardown_fixtures.py", "Fixture.remove_unused_bucket", "delete-bucket"): Proven("removal_proven"),
    ("tests/e2e/environment_plan.py", "remove_test_bucket", "delete-bucket"): Gated("settle_binding"),
    ("tests/e2e/state_bootstrap.py", "remove_test_bucket", "delete-bucket"): Gated("settle_binding"),
    ("tests/e2e/stack_dagster.py", "remove_own_marker.gone", "rm"): Proven("marker_owner"),
    ("tests/e2e/stack_dagster.py", "Markers.delete", "rm"): Proven("marker_owner"),
    # Operator actions on a deployed service, each behind the operator's exact flag.
    ("tests/e2e/deployed_faults.py", "KafkaFaultStack.stop_broker", "stop"): "a deployed broker, only under the owner's --confirm code, by the ID confirmed",
    # The product's own group command (``PRODUCT_ACTIONS``).
    ("tests/fast/inherited_workloads.py", "group_down_words", "down"): PRODUCT_ACTIONS[("tests/e2e/stack_groups.py", "down_ingestion")],
    # The Docker step gate: each act and group command proves on the engine what it reaches (``act``, ``touched``), and the cleaner's removal its record.
    ("tests/fast/docker_gate.py", "Gate.stop", "stop"): Proven("act"),
    ("tests/fast/docker_gate.py", "Gate.kill", "kill"): Proven("act"),
    ("tests/fast/docker_gate.py", "Gate.destroy", "stop"): Proven("act_words"),
    ("tests/fast/docker_gate.py", "Gate.destroy", "remove"): Proven("act_words"),
    ("tests/fast/docker_gate.py", "Gate.group", "down"): Proven("touched"),
    ("tests/fast/docker_gate.py", "Gate.check_compose", "remove"): Proven("touched"),
    ("tests/fast/docker_gate.py", "Gate.act_words", "remove"): Proven("owns"),
    ("tests/fast/docker_gate.py", "Gate.sampler", SCRIPT): "the interrupt of the sampler that the same shell line started, by the process ID that it kept",
    ("tests/fast/docker_gate.py", "<module>", SCRIPT): "the fixed texts of the gate's refusals, which name what was refused",
    # The run's own local project. A stop of a service there needs the read that shows it did not run before the run, or names only what the run's ledger holds.
    ("tests/e2e/stack_groups.py", "Groups.through_gate", "down"): Proven("started"),
    ("tests/e2e/stack_groups.py", "Groups.ask_starter", "down"): Proven("recorded"),
    ("tests/e2e/stack_monitoring.py", "Stack.stop", "stop"): Proven("refuse_inherited"),
    ("tests/e2e/secret_sinks.py", "Stack.stop", "stop"): Proven("refuse_inherited"),
    ("tests/e2e/stack_groups.py", "make_commands", "down"): OWN_LOCAL,
    ("tests/e2e/stack_groups.py", "admission_from_make", "down"): OWN_LOCAL,
    ("tests/e2e/stack_groups.py", "job_cases", "down"): OWN_LOCAL,
    ("tests/e2e/stack_groups.py", "starter_command", "down"): OWN_LOCAL,
    (
        "tests/e2e/stack_groups.py",
        "Groups.terminate",
        "terminateRun",
    ): "the cancel of a job that the run launched, by the run ID that its launch answered, and in the teardown only with that launch's own tag",
    ("tests/e2e/stack_kafka.py", "restart", "kill"): OWN_LOCAL,
    ("tests/e2e/stack_kafka.py", "run_local", "kill"): OWN_LOCAL,
    ("tests/e2e/stack_monitoring.py", "retention_case.stop", "stop"): Proven("held"),
    ("tests/e2e/stack_dagster.py", "create_marker", SCRIPT): (
        "the unfinished name that the same script made without overwriting a file (``set -C``): the removal runs only after that write and the link held"
    ),
    (
        "tests/e2e/stack_monitoring.py",
        "retention_case",
        SCRIPT,
    ): "the settings and the write-ahead log on the run's own throwaway Loki volume (``require_registered``); and a message",
    ("tests/e2e/stack_dagster.py", "restarts", "stop"): OWN_LOCAL,
    # The operator's own command, which no runner, teardown or test calls: it removes the listed image tags that no container uses.
    ("tests/fast/image_tag.py", "main", "prune"): "the name of the operator's prune command (``tests.fast.image_prune``)",
    ("tests/fast/image_tag.py", "main", SCRIPT): "the help texts of the operator's prune command",
    # The fixture's own short-lived environment: the product's teardown on the fixture's own bucket and binding, and a delete marker that it plants.
    ("tests/e2e/teardown_fixtures.py", "Fixture.tool", "destroy"): "the product's teardown of the fixture's own short-lived environment",
    ("tests/e2e/teardown_fixtures.py", "Fixture.refusal", "destroy"): "the product's teardown of the fixture's own short-lived environment",
    ("tests/e2e/teardown_fixtures.py", "Fixture.passing_control", "destroy"): "the product's teardown of the fixture's own short-lived environment",
    (
        "tests/e2e/teardown_fixtures.py",
        "Fixture.plant",
        "delete-object",
    ): "a delete marker that the fixture writes on its own key in its own short-lived bucket",
    # Planted statements that a read-only path must refuse.
    (
        "tests/e2e/catalog_proof.py",
        "<module>",
        SCRIPT,
    ): "a planted DROP TABLE that the pinned, read-only catalog must refuse; the script's own mktemp file; and the end of the script's own Spark session",
    ("tests/fast/workload_storage.py", "call_of", "delete-object"): REFUSED_DELETE,
    ("tests/fast/workload_storage.py", "call_of", "DeleteObject"): NOT_A_REMOVAL,
    ("tests/fast/workload_storage.py", "<module>", "delete"): NOT_A_REMOVAL,
    ("tests/fast/workload_storage.py", "leaves_a_marker", "delete"): NOT_A_REMOVAL,
    ("tests/e2e/catalog_proof.py", "expected_answers", "delete"): NOT_A_REMOVAL,
    ("tests/e2e/secret_sinks.py", "marked_delete", "DeleteObject"): NOT_A_REMOVAL,
    ("tests/e2e/catalog_proof.py", "workload_cases", "delete"): REFUSED_DELETE,
    ("tests/e2e/secret_sinks.py", "<module>", "delete"): REFUSED_DELETE,
    ("tests/e2e/catalog_proof.py", "Proof.read_only", SCRIPT): "the case's labels and message of the planted DROP TABLE that must be refused",
    ("tests/e2e/catalog_proof.py", "Proof.exec_transport", SCRIPT): "the case's label of the planted DROP TABLE that must be refused",
    # A script's own temporary file.
    (
        "tests/e2e/secret_sinks.py",
        "<module>",
        SCRIPT,
    ): "the staged file, made without overwriting a file (``set -C``) and removed only as the regular file of the "
    "identity that its create printed; the files of the ``ls`` stand-in's own folder; scripts that read the processes of a container or the host and name each "
    "one read on standard error; a probe that only opens a connection; the planted snippets of the structural rules, which nothing runs; and "
    "messages, advice and command lines that the runner prints",
    ("tests/e2e/secret_sinks.py", "Stack.psql", SCRIPT): OWN_TEMP,
    ("tests/e2e/secret_sinks.py", "Stack.change_password", SCRIPT): OWN_TEMP,
    ("tests/e2e/secret_sinks.py", "Stack.psql_refused", SCRIPT): OWN_TEMP,
    ("tests/e2e/stack_airbyte.py", "<module>", SCRIPT): f"{OWN_TEMP}; and the line of the record that names a part that the run does not do",
    ("tests/e2e/stack_kafka.py", "<module>", SCRIPT): OWN_TEMP,
    ("tests/e2e/stack_monitoring.py", "<module>", SCRIPT): OWN_TEMP,
    ("tests/e2e/stack_nessie.py", "<module>", SCRIPT): OWN_TEMP,
    ("tests/e2e/stack_postgres.py", "<module>", SCRIPT): OWN_TEMP,
    # Found on Dec 22 2026, when the scan began to read words and not forms of a command; each text was read, and each deletion and stop with its caller too.
    (
        "tests/e2e/stack_kafka.py",
        "BrokerTopics.delete",
        "--delete",
    ): "a topic of the run, for the shared cleaner: only an entry that the registry proves, and only a name that holds the run's token",
    (
        "tests/e2e/stack_monitoring.py",
        "restart_case",
        "DELETE",
    ): "the Grafana folder of the UID that this case's own create answered, in the run's own project (``require_own``)",
    (
        "tests/e2e/stack_nessie.py",
        "empty_trunk_cases",
        "DELETE",
    ): "the namespace on the run's own trunk: its local Nessie's, or in host mode a branch of the run, never the live default branch",
    ("tests/e2e/stack_dagster.py", "Stack.ask_to_stop", "stopRunningSchedule"): OWN_SCHEDULE,
    ("tests/e2e/stack_dagster.py", "Stack.ask_to_stop", SCRIPT): OWN_SCHEDULE,
    ("tests/e2e/capacity_probe.py", "run_cases", SCRIPT): "messages; the interrupt of the sampler is the Docker step gate's (``Gate.sampler``)",
    ("tests/e2e/secret_sinks.py", "run_host_place", SCRIPT): "a marker in a new file: written only when nothing is at its path",
    ("tests/e2e/catalog_proof.py", "probe_write", SCRIPT): "the script's own ``mktemp`` file, written by the same script in its own container",
    (
        "tests/e2e/snapshot_retention.py",
        "<module>",
        SCRIPT,
    ): "the end of the script's own Spark session; the planted loss of a file of the run's own warehouse volume (``OWN_METADATA``); and a message",
    (
        "tests/e2e/stack_groups.py",
        "<module>",
        SCRIPT,
    ): "the deletion of a pod of the run by its UID as the precondition; requests of a server-side dry run, which change nothing; a probe that only reads the "
    "run's own image; the request of a stop to the deployed starter for a group with no Compose service, which stops nothing; and messages",
    ("tests/e2e/stack_dagster.py", "<module>", SCRIPT): "scripts that open a file for reading (``rb``); and labels, messages and a pattern",
    ("tests/e2e/stack_dagster.py", "first_start", SCRIPT): PSQL_SETTING,
    ("tests/e2e/stack_groups.py", "start_base", SCRIPT): PSQL_SETTING,
    ("tests/e2e/stack_jobs_records.py", "first_start", SCRIPT): PSQL_SETTING,
    ("tests/e2e/stack_jobs_records.py", "<module>", SCRIPT): (
        "the source of the run's own probe jobs, which only wait, fail or report: its ``>`` is the arrow of a return type; and the message of what "
        "the host form never does"
    ),
    # Found on Dec 22 2026, when any ``>`` sign in a text of several words began to count; each text was read in its runner.
    (
        "tests/e2e/commit_guards.py",
        "<module>",
        SCRIPT,
    ): "the source of a file that the run plants in its own scratch repository: the ``>`` is the arrow of a type",
    ("tests/e2e/commit_guards.py", "planted_cases", SCRIPT): (
        "the source of files that the run plants in its own scratch repository, commit messages there and the messages expected of the hooks: each ``>`` ends "
        "an arrow, a placeholder or an address"
    ),
    ("tests/e2e/secret_sinks.py", "planted_faults", SCRIPT): "the name of an exit code in the record: no command",
    ("tests/e2e/secret_sinks.py", "read_judgement_case", SCRIPT): PRINTS_ONLY,
    ("tests/e2e/secret_sinks.py", "capture_failure_regressions", SCRIPT): PRINTS_AND_WAITS,
    ("tests/e2e/spark_launch.py", "<module>", SCRIPT): "the same Python call that the caller gives, with only its error text sent away",
    ("tests/e2e/stack_airbyte.py", "connect_script", SCRIPT): "a probe that only opens a connection: the ``>`` opens it and sends its error text away",
    # Words that name no removal.
    ("tests/e2e/capacity_probe.py", "run_cases", "stop_flag"): NOT_A_REMOVAL,
    ("tests/fast/docker_gate.py", "<module>", "kill"): NOT_A_REMOVAL,
    ("tests/fast/docker_gate.py", "<module>", "stop"): NOT_A_REMOVAL,
    ("tests/fast/docker_gate.py", "<module>", "down"): NOT_A_REMOVAL,
    ("tests/fast/docker_gate.py", "<module>", "rm"): NOT_A_REMOVAL,
    ("tests/fast/docker_gate.py", "<module>", "remove"): NOT_A_REMOVAL,
    ("tests/fast/docker_gate.py", "<module>", "--stop"): NOT_A_REMOVAL,
    ("tests/fast/docker_gate.py", "<module>", "--rm"): NOT_A_REMOVAL,
    ("tests/e2e/environment_plan.py", "entries", "DeleteMarkers"): NOT_A_REMOVAL,
    (
        "tests/e2e/runner_checks.py",
        "Comparator.test_a_restart_case_is_compared_with_the_batch_values_and_not_with_the_first_stream_run",
        "stop_after_first_commit",
    ): NOT_A_REMOVAL,
    ("tests/e2e/snapshot_retention.py", "<module>", "write.metadata.delete-after-commit.enabled"): NOT_A_REMOVAL,
    ("tests/e2e/snapshot_retention.py", "Retention.maintenance_cases", "write.metadata.delete-after-commit.enabled"): NOT_A_REMOVAL,
    ("tests/e2e/snapshot_retention.py", "Retention.maintenance_cases", "table_maintenance_unsafe_delete_after_commit"): NOT_A_REMOVAL,
    ("tests/e2e/stack_dagster.py", "shape_of", "stopRunningSchedule"): NOT_A_REMOVAL,
    ("tests/e2e/stack_dagster.py", "location_loaded", "prune_old_runs_job"): NOT_A_REMOVAL,
    ("tests/e2e/stack_dagster.py", "location_loaded", "prune_old_runs_daily"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "<module>", "terminateRun"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "<module>", "TerminateRunSuccess"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "<module>", "groups_down_stopped"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "<module>", "groups_down_nothing_running"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "<module>", "groups_down_others_left"): NOT_A_REMOVAL,
    ("tests/fast/inherited_workloads.py", "<module>", "groups_start_refused_scales_down"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "make_commands", "groups_down_stopped"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "make_commands", "groups_down_nothing_running"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "make_commands", "group-down"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "k3s_group", "stop_deadline_seconds"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "k3s_group", "groups_down_stopped"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "k3s_group", "groups_down_nothing_running"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "k3s_waiting_job", "stop_deadline_seconds"): NOT_A_REMOVAL,
    ("tests/e2e/stack_groups.py", "k3s_job_pod", "stop_deadline_seconds"): NOT_A_REMOVAL,
    ("tests/e2e/stack_jobs_records.py", "<module>", "prune_old_runs_daily"): NOT_A_REMOVAL,
    ("tests/e2e/stack_jobs_records.py", "retention", "prune_old_runs"): OWN_RETENTION,
    ("tests/e2e/stack_jobs_records.py", "retention", "prune_old_runs_job"): OWN_RETENTION,
    ("tests/e2e/stack_kafka.py", "storage_bound", "cleanup.policy=delete"): NOT_A_REMOVAL,
    ("tests/e2e/stack_monitoring.py", "retention_problems", "delete_request_store"): NOT_A_REMOVAL,
    ("tests/e2e/stack_monitoring.py", "deployed_configuration", "delete_request_store"): NOT_A_REMOVAL,
    ("tests/e2e/state_bootstrap.py", "readback", "DeleteMarkers"): NOT_A_REMOVAL,
    ("tests/e2e/teardown_fixtures.py", "<module>", "--run-teardown-destroy-on-the-live-run"): NOT_A_REMOVAL,
    ("tests/e2e/teardown_fixtures.py", "WrittenObjects.held", "DeleteMarkers"): NOT_A_REMOVAL,
    ("tests/e2e/teardown_fixtures.py", "Fixture.entries", "DeleteMarkers"): NOT_A_REMOVAL,
    ("tests/e2e/teardown_fixtures.py", "inventory_cases", "destroy_binding.json"): NOT_A_REMOVAL,
    ("tests/e2e/catalog_proof.py", "<module>", "down"): NOT_A_REMOVAL,
    ("tests/e2e/catalog_proof.py", "<module>", "kill"): NOT_A_REMOVAL,
    ("tests/e2e/catalog_proof.py", "<module>", "rm"): NOT_A_REMOVAL,
    ("tests/e2e/catalog_proof.py", "<module>", "stop"): NOT_A_REMOVAL,
    ("tests/e2e/stack_monitoring.py", "<module>", "down"): NOT_A_REMOVAL,
    ("tests/e2e/stack_monitoring.py", "<module>", "kill"): NOT_A_REMOVAL,
    ("tests/e2e/stack_monitoring.py", "<module>", "rm"): NOT_A_REMOVAL,
    ("tests/e2e/stack_monitoring.py", "<module>", "stop"): NOT_A_REMOVAL,
    ("tests/e2e/secret_sinks.py", "<module>", "down"): NOT_A_REMOVAL,
    ("tests/e2e/secret_sinks.py", "<module>", "kill"): NOT_A_REMOVAL,
    ("tests/e2e/secret_sinks.py", "<module>", "put_down"): NOT_A_REMOVAL,
    ("tests/e2e/secret_sinks.py", "<module>", "remove"): NOT_A_REMOVAL,
    ("tests/e2e/secret_sinks.py", "<module>", "rm"): NOT_A_REMOVAL,
    ("tests/e2e/secret_sinks.py", "<module>", "stop"): NOT_A_REMOVAL,
    ("tests/e2e/stack_dagster.py", "<module>", "stop"): NOT_A_REMOVAL,
    ("tests/e2e/stack_dagster.py", "record_unverified", "stop"): NOT_A_REMOVAL,
    ("tests/e2e/stack_kafka.py", "topics", "delete"): NOT_A_REMOVAL,
    ("tests/e2e/run_record.py", "<module>", "destroy"): NOT_A_REMOVAL,
    ("tests/e2e/run_record.py", "command_deadline", "destroy"): NOT_A_REMOVAL,
    ("tests/e2e/run_record.py", "Record.close_after", "stop"): NOT_A_REMOVAL,
    ("tests/e2e/teardown_fixtures.py", "<module>", "destroy"): NOT_A_REMOVAL,
    ("tests/e2e/deadline.py", "stop_marked", "stop"): NOT_A_REMOVAL,
    ("tests/e2e/commit_guards.py", "remove_fixtures", "remove"): NOT_A_REMOVAL,
    ("tests/fast/run_minimal.py", "call_problems", "remove"): NOT_A_REMOVAL,
    ("tests/fast/run_save.py", "StopController.finish", "stop"): NOT_A_REMOVAL,
}


# The functions whose removal texts are all messages, labels, names and patterns of the runner: no tool runs them. Each text was read.
MESSAGES: dict[str, tuple[str, ...]] = {
    "tests/e2e/capacity_probe.py": ("<module>",),
    "tests/e2e/catalog_proof.py": ("Stack.compose_run", "ports_case", "workload_cases"),
    "tests/e2e/commit_guards.py": ("keep_running_workers",),
    "tests/e2e/deployed_faults.py": (
        "<module>",
        "KafkaFaultStack.stop_broker",
    ),
    "tests/e2e/deadline.py": ("deadline_run",),
    "tests/e2e/environment_plan.py": (
        "<module>",
        "remove_test_bucket",
    ),
    "tests/e2e/host_checkout.py": ("read_placed_record",),
    "tests/e2e/run_record.py": ("<module>", "Record.invalidate"),
    "tests/e2e/secret_sinks.py": ("Stack.compose_run", "start_ingestion_group"),
    "tests/e2e/snapshot_retention.py": ("main",),
    "tests/e2e/stack_admission.py": ("<module>",),
    "tests/e2e/stack_caddy.py": (
        "<module>",
        "forwarding_cases",
        "run_local",
    ),
    "tests/e2e/stack_dagster.py": (
        "location_loaded",
        "stopped_at_start",
        "schedule",
        "sensor",
        "restarts.restore",
        "restarts",
        "record_unverified",
        "main",
    ),
    "tests/e2e/stack_groups.py": (
        "make_commands",
        "k3s_access",
        "Groups.read_before",
        "stopped_before",
        "stop_is_built",
        "k3s_group",
        "k3s_job_pod_cleanup",
        "starter_command",
        "starter_unit",
    ),
    "tests/e2e/stack_jobs_records.py": ("retention",),
    "tests/e2e/stack_joined.py": (
        "<module>",
        "main",
    ),
    "tests/e2e/stack_kafka.py": (
        "restart",
        "main",
    ),
    "tests/e2e/stack_monitoring.py": (
        "Stack.compose_run",
        "retention_problems",
        "down_case",
        "deployed_configuration",
        "datasource_stopped",
    ),
    "tests/e2e/stack_nessie.py": ("empty_trunk_cases",),
    "tests/e2e/state_bootstrap.py": (
        "<module>",
        "remove_test_bucket",
    ),
    "tests/e2e/teardown_fixtures.py": (
        "<module>",
        "Fixture.refusal",
        "Fixture.passing_control",
        "inventory_cases",
        "main.steps",
    ),
    "tests/fast/inherited_workloads.py": (
        "read_before_run",
        "present",
        "recorded",
        "refuse_inherited",
        "require_nothing_inherited",
    ),
    "tests/fast/run_minimal.py": ("<module>",),
    "tests/fast/run_save.py": (
        "commit",
        "Saving.write_all",
    ),
}
# The functions that start a one-off with ``docker run --rm``: Docker removes the command's own container when it exits.
SELF_REMOVING: dict[str, tuple[str, ...]] = {
    "tests/e2e/catalog_proof.py": (
        "start_local",
        "workload_one_off",
    ),
    "tests/e2e/secret_sinks.py": (
        "one_off_words",
        "search_volumes",
    ),
    "tests/e2e/snapshot_retention.py": ("Retention.volume_command",),
    "tests/e2e/stack_caddy.py": (
        "refusal_cases.refuse",
        "validation_cases.one_off",
    ),
    "tests/e2e/stack_dagster.py": ("Stack.one_off",),
    "tests/e2e/stack_groups.py": ("one_off",),
    "tests/e2e/stack_joined.py": ("Run.socket_gid",),
    "tests/e2e/stack_monitoring.py": ("Stack.one_off",),
    "tests/fast/local_secrets.py": ("LocalSecrets.give",),
}
TOOL_REMOVALS |= {
    (label, where, SCRIPT): "messages, labels, names and patterns of the runner: no tool runs them" for label, places in MESSAGES.items() for where in places
}
TOOL_REMOVALS |= {
    (label, where, "--rm"): "Docker removes the command's own container when it exits" for label, places in SELF_REMOVING.items() for where in places
}


# The entries of ``TOOL_REMOVALS`` that hold more than one site, each site read against the entry's proof or reason (Dec 22 2026).
SEVERAL_SITES: dict[tuple[str, str, str], int] = {
    ("tests/fast/owned_removal.py", "remove_proven", "remove"): 2,
    ("tests/fast/docker_gate.py", "<module>", "stop"): 5,
    ("tests/fast/docker_gate.py", "<module>", "down"): 2,
    ("tests/fast/docker_gate.py", "<module>", "remove"): 2,
    ("tests/fast/docker_gate.py", "Gate.group", "down"): 2,
    ("tests/e2e/deadline.py", "stop_marked", "stop"): 2,
    ("tests/e2e/run_record.py", "Record.close_after", "stop"): 2,
    ("tests/e2e/stack_groups.py", "make_commands", "down"): 4,
    ("tests/e2e/catalog_proof.py", "workload_cases", "delete"): 2,
    ("tests/e2e/stack_groups.py", "starter_command", "down"): 2,
    ("tests/e2e/secret_sinks.py", "<module>", "stop"): 2,
    ("tests/e2e/secret_sinks.py", "<module>", "rm"): 2,
    ("tests/e2e/secret_sinks.py", "<module>", "down"): 2,
    ("tests/e2e/secret_sinks.py", "Stack.stop", "stop"): 2,
    ("tests/e2e/stack_kafka.py", "restart", "kill"): 3,
    ("tests/e2e/stack_jobs_records.py", "retention", "prune_old_runs_job"): 2,
}


# The digest of the source of each text of a script entry of ``TOOL_REMOVALS``, as it was read against its reason (Dec 22 2026), in the order of the file.
SCRIPT_SITES: dict[tuple[str, str], tuple[str, ...]] = {
    ("tests/fast/docker_gate.py", "<module>"): (
        "8fefce02970d",
        "e5fea89d40bb",
        "4633e6941512",
        "7ab0884f24a7",
        "300bf0813534",
    ),
    ("tests/fast/docker_gate.py", "Gate.sampler"): ("dbf060fee6fa",),
    ("tests/e2e/capacity_probe.py", "<module>"): ("23cfb0a5e503",),
    ("tests/e2e/capacity_probe.py", "run_cases"): (
        "23c218f49c37",
        "06185c773ea5",
        "d72d81a2cb80",
    ),
    ("tests/e2e/catalog_proof.py", "<module>"): (
        "6836d7fa6ad4",
        "b7bddb6af5e4",
        "d66913910f2e",
        "11bbdc36565c",
    ),
    ("tests/e2e/catalog_proof.py", "Proof.read_only"): (
        "e33106fd8413",
        "93546fca80d2",
        "b7bddb6af5e4",
    ),
    ("tests/e2e/catalog_proof.py", "Proof.exec_transport"): ("b7bddb6af5e4",),
    ("tests/e2e/catalog_proof.py", "ports_case"): ("c1d26fadc427",),
    ("tests/e2e/catalog_proof.py", "probe_write"): ("0bee804341d8",),
    ("tests/e2e/catalog_proof.py", "workload_cases"): (
        "a1ffb6340eff",
        "592d42a4fa8a",
        "04ffca2c8b64",
        "f29aef1b86c0",
        "592d42a4fa8a",
        "04ffca2c8b64",
    ),
    ("tests/e2e/catalog_proof.py", "Stack.compose_run"): ("d09edbba3629",),
    ("tests/e2e/commit_guards.py", "<module>"): ("05cd0405e22c",),
    ("tests/e2e/commit_guards.py", "planted_cases"): (
        "b610cdbcb435",
        "6ff9ce4699ca",
        "eb5eddc20aef",
        "805706c1ad63",
        "d56c6d023a8c",
        "017fb801e99b",
    ),
    ("tests/e2e/commit_guards.py", "keep_running_workers"): (
        "5ab2094dc954",
        "81acb847a868",
    ),
    ("tests/e2e/deadline.py", "deadline_run"): ("16c10e0df891",),
    ("tests/e2e/deployed_faults.py", "<module>"): (
        "f89233f40025",
        "3c817487332c",
        "9f189c9a12d2",
        "055c50d0c744",
    ),
    ("tests/e2e/deployed_faults.py", "KafkaFaultStack.stop_broker"): ("82e2975bb1e2",),
    ("tests/e2e/environment_plan.py", "<module>"): (
        "d2cba08b6397",
        "00d1567bbf70",
    ),
    ("tests/e2e/environment_plan.py", "remove_test_bucket"): ("8e32daefe31b",),
    ("tests/e2e/host_checkout.py", "read_placed_record"): ("07d011234236",),
    ("tests/e2e/run_record.py", "Record.invalidate"): ("b06d44b56c97",),
    ("tests/e2e/run_record.py", "<module>"): ("e962fb021769",),
    ("tests/e2e/secret_sinks.py", "<module>"): (
        "f02250453530",
        "7eafb2e8b78d",
        "df35cbdfc2af",
        "694b8b7d1360",
        "bd067c5facb5",
        "908cc04ba3dc",
        "5c6f29e47ee2",
        "ec947c50574d",
        "01ae8aae36c2",
        "5ff423fd8904",
        "99fef5ba877f",
        "2ed9d54742a9",
        "e8c0dd7f4e98",
        "b78621585fa1",
        "5c8ab1ef3a71",
        "e732fab8a0cc",
        "1d13f4bb2558",
        "f6e5a997668f",
    ),
    ("tests/e2e/secret_sinks.py", "Stack.psql"): ("d4bc2673d847",),
    ("tests/e2e/secret_sinks.py", "Stack.change_password"): ("c5159850e24b",),
    ("tests/e2e/secret_sinks.py", "Stack.psql_refused"): ("d4bc2673d847",),
    ("tests/e2e/secret_sinks.py", "planted_faults"): ("c5d483641761",),
    ("tests/e2e/secret_sinks.py", "read_judgement_case"): ("9c3c63cfbf68",),
    ("tests/e2e/secret_sinks.py", "capture_failure_regressions"): (
        "17386a0871d7",
        "f62f9d49a5be",
    ),
    ("tests/e2e/secret_sinks.py", "start_ingestion_group"): ("656aac1fad9d",),
    ("tests/e2e/secret_sinks.py", "run_host_place"): ("5f836b1001ce",),
    ("tests/e2e/secret_sinks.py", "Stack.compose_run"): ("01dd8f016527",),
    ("tests/e2e/snapshot_retention.py", "<module>"): (
        "0cb0ad8bbeae",
        "364440f1d198",
        "a5b553ca3c03",
        "1b60e76811d0",
        "fd694123dbfb",
    ),
    ("tests/e2e/snapshot_retention.py", "main"): ("629bbe1dd7e6",),
    ("tests/e2e/spark_launch.py", "<module>"): ("1dbd90d8d3c7",),
    ("tests/e2e/stack_admission.py", "<module>"): ("28e35beb2b42",),
    ("tests/e2e/stack_airbyte.py", "<module>"): (
        "e2e374e965c3",
        "4293057312d9",
    ),
    ("tests/e2e/stack_airbyte.py", "connect_script"): ("0852518f0aef",),
    ("tests/e2e/stack_caddy.py", "<module>"): (
        "4b3b5916c6df",
        "e6e9a7abae72",
        "b20fe3ed44db",
    ),
    ("tests/e2e/stack_caddy.py", "forwarding_cases"): ("fd9636dc2b51",),
    ("tests/e2e/stack_caddy.py", "run_local"): (
        "24bedacf6292",
        "abcf8258ed49",
    ),
    ("tests/e2e/stack_dagster.py", "<module>"): (
        "85131f05e37e",
        "f7ca370dcb46",
        "f64fda1845fa",
        "9810879764ae",
        "77a95bd06915",
        "5742f773633e",
        "17d618d1daf4",
        "e12a77c9385b",
    ),
    ("tests/e2e/stack_dagster.py", "Stack.ask_to_stop"): ("f2e41ee5bd96",),
    ("tests/e2e/stack_dagster.py", "first_start"): ("7d10ddfcc9df",),
    ("tests/e2e/stack_dagster.py", "location_loaded"): ("106018f6cc58",),
    ("tests/e2e/stack_dagster.py", "stopped_at_start"): ("3059581f6b17",),
    ("tests/e2e/stack_dagster.py", "schedule"): (
        "109a2c970ba1",
        "fa06b201a168",
        "7d38bc498038",
        "f3d9a5e7c7fc",
        "cbba3b27047a",
        "eb051c9c12bf",
    ),
    ("tests/e2e/stack_dagster.py", "create_marker"): ("8a85f9f84c5f",),
    ("tests/e2e/stack_dagster.py", "sensor"): ("81c4e0bad131",),
    ("tests/e2e/stack_dagster.py", "restarts.restore"): ("8a5e94f45aa9",),
    ("tests/e2e/stack_dagster.py", "restarts"): (
        "4453eced7f38",
        "661d45f211d9",
        "c5d483641761",
    ),
    ("tests/e2e/stack_dagster.py", "record_unverified"): ("669650dd3064",),
    ("tests/e2e/stack_dagster.py", "main"): ("a0d16730d35a",),
    ("tests/e2e/stack_groups.py", "<module>"): (
        "08da5751646b",
        "cac89b3cd228",
        "4f6c983795f3",
        "ae86e1a785e6",
        "dfe878a66135",
        "cb8aaef2bbb2",
        "376bd041ed03",
        "589873a2e7f0",
        "c5ccc7fb385b",
    ),
    ("tests/e2e/stack_groups.py", "starter_command"): (
        "a1e50010c752",
        "02b1281724a0",
        "0b8158608852",
        "3da13c556bb9",
        "af5c0bcb43cc",
    ),
    ("tests/e2e/stack_groups.py", "starter_unit"): (
        "5ba141dd84c0",
        "bae9d250c232",
    ),
    ("tests/e2e/stack_groups.py", "start_base"): ("7d10ddfcc9df",),
    ("tests/e2e/stack_groups.py", "make_commands"): (
        "3a398cd62ba2",
        "b68b5b46f04b",
        "30a78c5c64a8",
        "7b20637da9e4",
        "373a0062b842",
        "5cd3bdb7b5c6",
        "7b20637da9e4",
        "b67c13149b76",
        "0efde0efed08",
        "7b20637da9e4",
    ),
    ("tests/e2e/stack_groups.py", "k3s_access"): (
        "fb3ec9f5b95f",
        "204dfc55ea65",
        "327597d13cd2",
        "658d500d6642",
    ),
    ("tests/e2e/stack_groups.py", "stopped_before"): (
        "97f4b3be96eb",
        "feb8d7bc74eb",
        "7b20637da9e4",
    ),
    ("tests/e2e/stack_groups.py", "k3s_group"): (
        "4dd4fe4f1439",
        "55385806e234",
        "5bc5f34a28da",
        "4120ea618eb6",
    ),
    ("tests/e2e/stack_groups.py", "k3s_job_pod_cleanup"): (
        "cae2d0f9488d",
        "187e4be5ccad",
        "65acaa34ea6d",
        "b8e33cd5b767",
        "81cbcb5dfdb3",
        "67abedce40c7",
        "5bc5f34a28da",
        "4120ea618eb6",
    ),
    ("tests/e2e/stack_groups.py", "Groups.read_before"): ("6b04f8dadfca",),
    ("tests/e2e/stack_groups.py", "stop_is_built"): ("633cb6a2b2a6",),
    ("tests/e2e/stack_jobs_records.py", "<module>"): (
        "d200addcd22a",
        "a17fcaae3b42",
    ),
    ("tests/e2e/stack_jobs_records.py", "first_start"): ("7d10ddfcc9df",),
    ("tests/e2e/stack_jobs_records.py", "retention"): ("f118cb2355c6",),
    ("tests/e2e/stack_joined.py", "<module>"): (
        "6a9c94544556",
        "365b329981ff",
        "9fcf3214b711",
    ),
    ("tests/e2e/stack_joined.py", "main"): ("13264c0425aa",),
    ("tests/e2e/stack_kafka.py", "<module>"): ("e2e374e965c3",),
    ("tests/e2e/stack_kafka.py", "restart"): ("7e70c2544440",),
    ("tests/e2e/stack_kafka.py", "main"): (
        "e3ac337898ee",
        "6297c34adcc8",
    ),
    ("tests/e2e/stack_monitoring.py", "<module>"): ("d03a1ef6f22a",),
    ("tests/e2e/stack_monitoring.py", "retention_problems"): ("5402574120d1",),
    ("tests/e2e/stack_monitoring.py", "down_case"): ("c5d483641761",),
    ("tests/e2e/stack_monitoring.py", "deployed_configuration"): ("8783a18abce2",),
    ("tests/e2e/stack_monitoring.py", "retention_case"): (
        "8d31862cb043",
        "4dfc72767c77",
        "6100e6200b6d",
    ),
    ("tests/e2e/stack_monitoring.py", "datasource_stopped"): ("c5d483641761",),
    ("tests/e2e/stack_monitoring.py", "Stack.compose_run"): ("01dd8f016527",),
    ("tests/e2e/stack_nessie.py", "<module>"): ("6836d7fa6ad4",),
    ("tests/e2e/stack_nessie.py", "empty_trunk_cases"): ("2e17c27bc4dd",),
    ("tests/e2e/stack_postgres.py", "<module>"): ("e2e374e965c3",),
    ("tests/e2e/state_bootstrap.py", "<module>"): ("ef9b38d7a9cf",),
    ("tests/e2e/state_bootstrap.py", "remove_test_bucket"): (
        "bcfdbb24f769",
        "87941639cf8b",
        "8e32daefe31b",
    ),
    ("tests/e2e/teardown_fixtures.py", "<module>"): (
        "51b37b22756f",
        "17fa17d82f22",
        "13f1682bdad0",
    ),
    ("tests/e2e/teardown_fixtures.py", "Fixture.refusal"): ("52d9853501fa",),
    ("tests/e2e/teardown_fixtures.py", "Fixture.passing_control"): (
        "7c7995de2041",
        "0130a66bf615",
        "52d9853501fa",
    ),
    ("tests/e2e/teardown_fixtures.py", "inventory_cases"): ("8bb548badc31",),
    ("tests/e2e/teardown_fixtures.py", "main.steps"): ("112aa5ebb7b8",),
    ("tests/fast/image_tag.py", "main"): (
        "b2a4f6bfbb3c",
        "611e3a1d4300",
    ),
    ("tests/fast/inherited_workloads.py", "present"): ("773313381d2a",),
    ("tests/fast/inherited_workloads.py", "read_before_run"): ("6b04f8dadfca",),
    ("tests/fast/inherited_workloads.py", "recorded"): ("8a58475bee5c",),
    ("tests/fast/inherited_workloads.py", "refuse_inherited"): ("39f6306b7ad0",),
    ("tests/fast/inherited_workloads.py", "require_nothing_inherited"): ("f751401dc060",),
    ("tests/fast/run_minimal.py", "<module>"): (
        "5ccc0928af28",
        "5d65beabf20e",
        "a27e3f029d71",
        "c11c6023e2dd",
        "129a8c2312a6",
        "f8e330412bb4",
        "05d944493a36",
        "d9bc19917427",
        "ae529aab44a1",
        "a205e19b7ed1",
        "c442288d1088",
        "6d059fb2f2a9",
        "538d77696900",
        "6df48e246f5d",
        "17994d3a765f",
    ),
    ("tests/fast/run_save.py", "commit"): ("b06d44b56c97",),
    ("tests/fast/run_save.py", "Saving.write_all"): ("b06d44b56c97",),
}


class RemovalText(NamedTuple):
    """One text of a file that holds a removal: its enclosing function, its line, the text and its source as the file holds it."""

    where: str
    line: int
    text: str
    source: str

    @property
    def whole(self) -> bool:
        """Whether the text is held by its digest: every text but one plain word in double quotes, which its entry holds as the word itself."""
        return SEVERAL_WORDS.search(self.text) is not None or self.source != f'"{self.text}"' or self.text != self.text.strip()


def filled(node: ast.JoinedStr | ast.TemplateStr) -> str:
    """An f-string or a template string as one text, with each filled-in part as ``{expression!conversion:format}``."""
    parts = []
    for part in node.values:
        if isinstance(part, ast.FormattedValue | ast.Interpolation):
            conversion = f"!{chr(part.conversion)}" if part.conversion != -1 else ""
            style = f":{filled(part.format_spec)}" if isinstance(part.format_spec, ast.JoinedStr) else ""
            parts.append(f"{{{ast.unparse(part.value)}{conversion}{style}}}")
        else:
            parts.append(plain(part))
    return "".join(parts)


def plain(node: ast.AST) -> str:
    """The text of a constant, text or bytes, and nothing for any other node."""
    value = getattr(node, "value", None) if isinstance(node, ast.Constant) else None
    return value.decode("latin-1") if isinstance(value, bytes) else value if isinstance(value, str) else ""


def removal_texts(path: Path) -> list[RemovalText]:
    """Every text of ``path`` that holds a removal (``holds_removal``): a constant, or an f-string or a template string read as one text (``filled``), which
    holds a removal also when a constant inside a filled-in part does. A docstring is no text."""
    source = path.read_text()
    tree = ast.parse(source)
    documented = [node.body[0] for node in ast.walk(tree) if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef) and node.body]
    docstrings = {id(node.value) for node in documented if isinstance(node, ast.Expr)}
    found: list[RemovalText] = []

    def visit(node: ast.AST, names: tuple[str, ...]) -> None:
        for child in ast.iter_child_nodes(node):
            inner = (*names, child.name) if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef) else names
            if isinstance(child, ast.JoinedStr | ast.TemplateStr):
                text = filled(child)
                removes = holds_removal(text) or any(holds_removal(plain(part)) for part in ast.walk(child))
            else:
                text = plain(child) if id(child) not in docstrings else ""
                removes = holds_removal(text)
                visit(child, inner)
            if removes:
                found.append(RemovalText(".".join(inner) or "<module>", getattr(child, "lineno", 0), text, ast.get_source_segment(source, child) or ""))

    visit(tree, ())
    return found


def script_removals(path: Path) -> dict[str, tuple[str, ...]]:
    """The digest of each text that holds a removal and is held whole, by enclosing function."""
    found: dict[str, tuple[str, ...]] = {}
    for item in removal_texts(path):
        if item.whole:
            found[item.where] = (*found.get(item.where, ()), text_digest(item.source))
    return found


def tool_removals(path: Path) -> Counter[tuple[str, str]]:
    """Every removal in the texts of ``path``, as (enclosing function, word) with the number of its sites: one plain word as it stands, and each text that is
    held whole as ``SCRIPT``."""
    return Counter((item.where, SCRIPT if item.whole else item.text) for item in removal_texts(path))


def unread_texts(path: Path, label: str, sites: Mapping[tuple[str, str], tuple[str, ...]]) -> dict[str, str]:
    """The functions of ``path`` whose texts that are held whole are not the ones of ``sites``, each with its texts, their lines and their digests to read."""
    changed = [where for where, digests in script_removals(path).items() if sites.get((label, where)) != digests]
    texts = [item for item in removal_texts(path) if item.whole] if changed else []
    return {
        where: "\n".join(f"  line {item.line}: {text_digest(item.source)} {' '.join(item.text.split())[:70]}" for item in texts if item.where == where)
        for where in changed
    }


def unlisted_and_stale(found: Collection[tuple[str, str, str]], listed: Collection[tuple[str, str, str]]) -> tuple[list[str], list[str]]:
    """The removals that no entry lists, and the entries that no removal holds any more."""
    return [" ".join(site) for site in sorted(set(found) - set(listed))], [" ".join(site) for site in sorted(set(listed) - set(found))]


def function_node(tree: ast.AST, qualified: str) -> ast.AST | None:
    """The function of ``qualified`` (``Class.method`` or ``outer.inner``) in ``tree``."""
    node: ast.AST | None = tree
    for part in qualified.split("."):
        node = (
            next((child for child in ast.iter_child_nodes(node) if isinstance(child, ast.FunctionDef | ast.ClassDef) and child.name == part), None)
            if node is not None
            else None
        )
    return node


def reached_only_through(tree: ast.AST, name: str, gate: str, depth: int = 2) -> bool:
    """Whether every use of ``name`` in ``tree``, but its own definition, lies inside a call of ``gate``, or inside a function that is itself reached so."""
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    uses = [node for node in ast.walk(tree) if isinstance(node, ast.Name) and node.id == name]
    if not uses:
        return False
    for use in uses:
        node: ast.AST | None = use
        while node is not None and not (isinstance(node, ast.Call) and ast.unparse(node.func).endswith(gate)):
            if isinstance(node, ast.FunctionDef):
                break
            node = parents.get(node)
        if isinstance(node, ast.Call):
            continue
        if not isinstance(node, ast.FunctionDef) or depth == 0 or not reached_only_through(tree, node.name, gate, depth - 1):
            return False
    return True


# Ordinary removals, each in one text (the review of round 6 and the design that closed it).
REMOVAL_FORMS = (
    *(
        "/bin/rm -f y",
        "/usr/bin/unlink y",
        "/bin/rmdir y",
        "sudo rm -f y",
        "ls | xargs rm",
        "find . -name x -delete",
        "find . -exec rm {} +",
        "echo $(rm -f y)",
    ),
    *("docker compose \\\n  stop web", "docker rm -f c", "docker system prune -f", "docker compose down -v", "docker compose kill web"),
    *("kubectl delete pod p", "crictl rmp p", "crictl stopp p", "helm uninstall r", "systemctl stop x.service", "pkill -f x", "kill -9 1"),
    *("DROP INDEX x", "drop materialized view v", "DELETE FROM t", "delete\nfrom t", "TRUNCATE t", "psql -c 'drop role r'"),
    *("aws ec2 terminate-instances --instance-ids i", "aws iam delete-role --role-name r", "aws ecr batch-delete-image --repository-name r"),
    *("aws ec2 remove-tags --resources r", "aws s3 rm s3://b/k", "aws s3 rb s3://b", "aws s3 mv s3://b/k y", "aws s3 sync . s3://b --delete"),
    *("python3 -c 'import os; os.remove(p)'", "python3 -c 'Path(p).unlink()'", "python3 -c 'import shutil; shutil.rmtree(p)'"),
    *("s3.delete_object(Bucket=b, Key=k)", "mutation { stopRunningSchedule(id: 1) }", "curl -X DELETE http://h/x"),
    *(": > y", "true; > y", "echo x > y", "echo x >| y", "echo x &> y"),
)
REMOVAL_ARGUMENTS = (
    *("rb", "terminate-instances", "delete-objects", "batch-delete-image", "remove-tags", "--delete", "-delete", "--remove-orphans", "DELETE"),
    *("stopRunningSchedule", "uninstall", "rmp", "stopp", "pkill", "mv", "unlink", "truncate", "dropdb"),
)
# Texts of several words with a ``>`` sign: each is a site, whatever the sign does.
SIGN_TEXTS = (
    *("echo x>file", "cat a>b", 'printf "%s" "$x">"$out"', "echo x > y", "echo x >| y", "echo x &> y", "echo x >> y", ": >y"),
    *("cmd 2>/dev/null", "cmd >/dev/null 2>&1", "echo x >&2", "a -> b", "x >= 1", "<TOKEN> and <name>.py"),
)
# Texts of one word with a ``>`` sign: no site.
SIGN_WORDS = (">", ">i", "a>b", "2>/dev/null", "<TOKEN>", "->", "x>=1")
# Texts that hold no removal: other forms of a word and a word inside another word.
NO_REMOVALS = (
    *("the run was stopped and its files were removed", "dropped deleted killed stops removes", "removal", "STOPPED"),
    *("breakdown shutdown download", "rms armor format", "--download", "cat < x", "cp x y"),
)


RUN_HEX = "0a1b2c3d"
RUN_RECORD = "20261216t1200-abcdef"


class BoundFiles(unittest.TestCase):
    """The bound-file rule (lead, Dec 16 2026, answer Q2 (a)): a binding file and a file of its run folder (``receipt.json.sig``) are the run's own when the
    binding's name ends with the run's token and the binding holds a run record; ``data_cache.remove_bound`` removes only those."""

    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="bound_files_")
        self.addCleanup(folder.cleanup)
        self.runs = Path(folder.name)
        self.binding = self.runs / f"binding_synthetic_{RUN_HEX}.json"

    def bind(self, content: object = None, path: Path | None = None) -> Path:
        target = path or self.binding
        target.write_text(json.dumps({"run_id": RUN_RECORD, "bucket": "synthetic"} if content is None else content))
        return target

    def signature(self, run: str = RUN_RECORD) -> Path:
        path = self.runs / run / "export" / "receipt.json.sig"
        path.parent.mkdir(parents=True)
        path.write_text("synthetic signature")
        return path

    def test_control_the_binding_and_a_file_of_its_run_folder_are_removed(self) -> None:
        signature = self.signature()
        self.bind()
        self.assertTrue(data_cache.remove_bound(signature, self.binding, RUN_HEX))
        self.assertFalse(signature.exists())
        self.assertTrue(data_cache.remove_bound(self.binding, self.binding, RUN_HEX))
        self.assertFalse(self.binding.exists())

    def test_a_name_that_is_gone_is_true(self) -> None:
        self.bind()
        self.assertTrue(data_cache.remove_bound(self.runs / RUN_RECORD / "export" / "receipt.json.sig", self.binding, RUN_HEX))

    def test_a_binding_whose_name_does_not_end_with_the_runs_token_proves_nothing(self) -> None:
        for name in (f"binding_synthetic_{RUN_HEX}x.json", "binding_synthetic_ffffffff.json", f"{RUN_HEX}_binding.json"):
            with self.subTest(name=name):
                binding = self.bind(path=self.runs / name)
                self.assertFalse(data_cache.remove_bound(binding, binding, RUN_HEX))
                self.assertTrue(binding.exists())
        binding = self.bind()
        for token in ("", "0A1B2C3D", f"{RUN_HEX}0"):
            with self.subTest(token=token):
                self.assertFalse(data_cache.remove_bound(binding, binding, token))
                self.assertTrue(binding.exists())

    def test_a_binding_without_one_run_record_proves_nothing(self) -> None:
        for content in ({"bucket": "synthetic"}, {"run_id": "../elsewhere"}, {"run_id": 7}, [RUN_RECORD], "not json"):
            with self.subTest(content=content):
                if content == "not json":
                    self.binding.write_text("{not json")
                else:
                    self.bind(content)
                signature = self.runs / RUN_RECORD / "export" / "receipt.json.sig"
                if not signature.exists():
                    self.signature()
                self.assertFalse(data_cache.remove_bound(self.binding, self.binding, RUN_HEX))
                self.assertFalse(data_cache.remove_bound(signature, self.binding, RUN_HEX))
                self.assertTrue(self.binding.exists() and signature.exists())

    def test_a_file_outside_the_bindings_run_folder_is_kept(self) -> None:
        self.bind()
        other = self.signature("20261216t1200-fedcba")
        beside = self.runs / "receipt.json.sig"
        beside.write_text("synthetic")
        escaped = self.runs / RUN_RECORD / ".." / "receipt.json.sig"
        (self.runs / RUN_RECORD).mkdir()
        for path in (other, beside, escaped):
            with self.subTest(path=path.name):
                self.assertFalse(data_cache.remove_bound(path, self.binding, RUN_HEX))
                self.assertTrue(path.exists())

    def test_a_link_a_folder_and_a_binding_that_is_a_link_are_kept(self) -> None:
        self.bind()
        signature = self.signature()
        target = self.runs / "target"
        target.write_text("synthetic")
        link = signature.parent / "link.sig"
        link.symlink_to(target)
        folder = signature.parent / "folder.sig"
        folder.mkdir()
        for path in (link, folder):
            with self.subTest(path=path.name):
                self.assertFalse(data_cache.remove_bound(path, self.binding, RUN_HEX))
                self.assertTrue(os.path.lexists(path))
        real = self.runs / "real.json"
        self.bind(path=real)
        linked = self.runs / f"binding_linked_{RUN_HEX}.json"
        linked.symlink_to(real)
        self.assertFalse(data_cache.remove_bound(signature, linked, RUN_HEX))
        self.assertFalse(data_cache.remove_bound(linked, linked, RUN_HEX))
        self.assertTrue(signature.exists() and os.path.lexists(linked) and target.exists())


def judged(entries: Iterable[tuple[str, str, str]], runners: Collection[str]) -> set[tuple[str, str, str]]:
    """The entries of a list of accepted removals that a checkout with the runners ``runners`` (names without their suffix) can judge. With every phase 2
    runner present each entry counts, so an entry of a file that is gone is found. A checkout without the Git-ignored runners, as the hosted run is, judges
    only the entries of the runners that it holds and of the shared helpers."""
    if set(runners) >= set(PHASE_2_RUNNERS):
        return set(entries)
    there = {*(f"tests/e2e/{name}.py" for name in runners), *SHARED_HELPERS}
    return {entry for entry in entries if entry[0] in there}


def more_than_judged(found: Mapping[tuple[str, str, str], int], judged_sites: Mapping[tuple[str, str, str], int]) -> dict[tuple[str, str, str], int]:
    """The listed entries whose number of removals in the files is not the number that was judged, with the number found."""
    return {site: count for site, count in found.items() if site in judged_sites and count != judged_sites[site]}


class NoRemovalWithoutProof(unittest.TestCase):
    def runners(self) -> list[str]:
        return [name for name in PHASE_2_RUNNERS if (E2E / f"{name}.py").is_file()]

    def files(self) -> list[Path]:
        return [*(E2E / f"{name}.py" for name in self.runners()), *(ROOT / name for name in SHARED_HELPERS)]

    def test_no_phase_2_runner_or_shared_helper_removes_by_path_alone(self) -> None:
        found = []
        for path in self.files():
            label = str(path.relative_to(ROOT))
            for function, base, line in removal_calls(path):
                if (label, function, base) not in ALLOWED:
                    found.append(f"{label}:{line} {function} {base}")
        self.assertEqual([], found)

    def test_each_allowed_removal_is_the_one_call_that_was_judged(self) -> None:
        """Review of Dec 22 2026 (round 4), 3: a second ``os.unlink`` inside the listed function gave the same scan result."""
        calls = Counter((str(path.relative_to(ROOT)), function, base) for path in self.files() for function, base, _ in removal_calls(path))
        self.assertEqual({}, more_than_judged(calls, dict.fromkeys(ALLOWED, 1)))

    def test_a_second_call_inside_an_allowed_function_is_found(self) -> None:
        site = ("tests/e2e/planted.py", "spend", "os")
        with tempfile.TemporaryDirectory(prefix="removal_count_") as folder:
            planted = Path(folder) / "planted.py"
            for body, found in (
                ("    os.unlink(p)\n", {}),
                ("    os.unlink(p)\n    os.unlink(q)\n", {site: 2}),
                ("    os.unlink(p)\n    os.remove(q)\n", {site: 2}),
            ):
                with self.subTest(body=body):
                    planted.write_text(f"import os\ndef spend(p, q):\n{body}")
                    calls = Counter((site[0], function, base) for function, base, _ in removal_calls(planted))
                    self.assertEqual(found, more_than_judged(calls, {site: 1}))

    def test_every_allowed_removal_is_still_there(self) -> None:
        present = {(str(path.relative_to(ROOT)), function, base) for path in self.files() for function, base, _ in removal_calls(path)}
        self.assertEqual([], sorted(judged(ALLOWED, self.runners()) - present))

    def test_a_checkout_without_the_ignored_runners_judges_only_the_files_that_it_holds(self) -> None:
        """Review of Dec 22 2026, 5: with the tracked runners alone, as the hosted run holds them, each entry of an absent runner failed the scan."""
        entries = [
            ("tests/e2e/run_record.py", "f", "a"),
            ("tests/e2e/stack_airbyte.py", "g", "b"),
            (SHARED_HELPERS[0], "h", "c"),
            ("tests/e2e/gone.py", "i", "d"),
        ]
        self.assertEqual({entries[0], entries[2]}, judged(entries, ["commit_guards", "run_record"]))
        self.assertEqual(set(entries), judged(entries, PHASE_2_RUNNERS))

    def test_the_scan_finds_each_form_of_a_removal(self) -> None:
        with tempfile.TemporaryDirectory(prefix="removal_scan_") as folder:
            planted = Path(folder) / "planted.py"
            planted.write_text(
                "import os, shutil\n"
                "def a(p):\n    p.unlink(missing_ok=True)\n"
                "def b(p):\n    os.remove(p)\n"
                "def c(p):\n    shutil.rmtree(p)\n"
                "class K:\n    def d(self, p):\n        data_cache.remove_tree(p)\n"
                "def e(p):\n    data_cache.removal_path(p).rmdir()\n"
                "def f(p):\n    data_cache.remove_own(p)\n"
            )
            self.assertEqual(
                [("a", "p", 3), ("b", "os", 5), ("c", "shutil", 7), ("K.d", "data_cache", 10), ("e", "data_cache.removal_path(p)", 12)],
                removal_calls(planted),
            )


class NoToolRemovalWithoutProof(NoRemovalWithoutProof):
    """Round 3 (Sol, Dec 16, P6): every removal form, tool calls included, is proven or listed with its reason."""

    def hits(self) -> dict[tuple[str, str, str], int]:
        return {(str(path.relative_to(ROOT)), *site): count for path in self.files() for site, count in tool_removals(path).items()}

    def test_every_tool_removal_is_proven_or_listed_and_every_entry_is_still_there(self) -> None:
        problems = unlisted_and_stale(self.hits(), judged(TOOL_REMOVALS, self.runners()))
        self.assertEqual(([], []), problems, "removals that are neither proven nor listed, and entries that no removal holds any more")

    def test_each_listed_function_holds_only_the_removals_that_were_judged(self) -> None:
        """Review of Dec 22 2026, 5: a second stop inside a listed function gave the same scan result. An entry was judged for one site, or for the number of
        ``SEVERAL_SITES``."""
        self.assertEqual({}, more_than_judged(self.hits(), {site: 1 for site in TOOL_REMOVALS if site[2] != SCRIPT} | SEVERAL_SITES))
        self.assertEqual([], sorted(set(SEVERAL_SITES) - set(TOOL_REMOVALS)))

    def test_each_listed_text_is_the_very_text_that_was_judged(self) -> None:
        """Reviews of Dec 22 2026 (rounds 5 and 6): a second removal inside a listed script gave the same scan result."""
        self.assertEqual({(label, where) for label, where, word in TOOL_REMOVALS if word == SCRIPT}, set(SCRIPT_SITES))
        for path in self.files():
            label = str(path.relative_to(ROOT))
            for where, texts in unread_texts(path, label, SCRIPT_SITES).items():
                with self.subTest(file=label, function=where):
                    self.fail(f"read each text against its entry in TOOL_REMOVALS, then put its digest in SCRIPT_SITES:\n{texts}")

    def test_an_unlisted_removal_and_an_entry_that_no_removal_holds_are_both_found(self) -> None:
        kept, new, gone = ("a.py", "f", "stop"), ("a.py", "g", SCRIPT), ("b.py", "h", "rm")
        self.assertEqual((["a.py g script"], []), unlisted_and_stale({kept: 1, new: 1}, {kept}))
        self.assertEqual(([], ["b.py h rm"]), unlisted_and_stale({kept: 1}, {kept, gone}))
        self.assertEqual(([], []), unlisted_and_stale({kept: 1, new: 2}, {kept, new}))

    def test_a_text_that_was_not_read_is_named_with_its_line(self) -> None:
        with tempfile.TemporaryDirectory(prefix="unread_texts_") as folder:
            planted = Path(folder) / "planted.py"
            planted.write_text("def a(run):\n    run('rm -f x')\n    run('rm -f x')\ndef b(run):\n    run('cat x>y')\n")
            first, second = text_digest("'rm -f x'"), text_digest("'cat x>y'")
            listed = {("p", "a"): (first, first), ("p", "b"): (second,)}
            self.assertEqual({}, unread_texts(planted, "p", listed))
            self.assertEqual({"b": f"  line 5: {second} cat x>y"}, unread_texts(planted, "p", {("p", "a"): (first, first)}))
            both = f"  line 2: {first} rm -f x\n  line 3: {first} rm -f x"
            self.assertEqual({"a": both}, unread_texts(planted, "p", listed | {("p", "a"): (first,)}))

    def scanned(self, *texts: str) -> tuple[dict[str, tuple[str, ...]], Counter[tuple[str, str]]]:
        """Both scans of a planted function ``a`` that gives each of ``texts``, a Python expression, to ``run``."""
        with tempfile.TemporaryDirectory(prefix="script_scan_") as folder:
            planted = Path(folder) / "planted.py"
            planted.write_text('def a(run, p, x, tool):\n    """rm -f this is a docstring"""\n' + "".join(f"    run({text})\n" for text in texts))
            return script_removals(planted), tool_removals(planted)

    def test_a_removal_in_any_form_inside_a_text_is_a_site(self) -> None:
        """Review of Dec 22 2026 (round 6): a path before ``rm``, a continued line, an AWS verb and ``DROP INDEX`` were no removal for the scan."""
        for script in REMOVAL_FORMS:
            with self.subTest(script):
                scripts, tools = self.scanned(repr(script))
                self.assertEqual({"a": (text_digest(repr(script)),)}, scripts)
                self.assertEqual(1, tools["a", SCRIPT])

    def test_any_change_of_a_listed_text_changes_its_entry(self) -> None:
        listed = 'f=$(mktemp); cat > "$f"; rm -f "$f"'
        before, _ = self.scanned(repr(listed))
        for added in (*REMOVAL_FORMS, "true", "git clean -fdx", "shred y"):
            with self.subTest(added):
                after, _ = self.scanned(repr(f"{listed}; {added}"))
                self.assertNotEqual(before, after)
        twice, _ = self.scanned(repr(listed), repr(listed))
        self.assertEqual({"a": before["a"] * 2}, twice, "a second text that equals the listed one is no second site")

    def test_a_text_of_several_words_with_a_sign_is_a_site(self) -> None:
        """The owner's rule of Dec 22 2026: any ``>`` counts, so an overwrite without spaces and an error text that goes to ``/dev/null`` are both read."""
        for text in SIGN_TEXTS:
            with self.subTest(text):
                self.assertEqual(({"a": (text_digest(repr(text)),)}, Counter({("a", SCRIPT): 1})), self.scanned(repr(text)))

    def test_a_sign_in_one_word_is_no_site_and_the_same_word_beside_another_is(self) -> None:
        for word in SIGN_WORDS:
            with self.subTest(word):
                self.assertEqual(({}, Counter()), self.scanned(repr(word)))
                self.assertEqual(({}, Counter()), self.scanned(repr(f" {word}\n")))
                self.assertEqual(Counter({("a", SCRIPT): 1}), self.scanned(repr(f"{word} x"))[1])

    def test_a_listed_word_is_found_in_any_letter_case(self) -> None:
        for word in sorted(REMOVAL_WORDS):
            forms = ["".join(letters) for letters in itertools.product(*((letter, letter.upper()) for letter in word))]
            with self.subTest(word):
                found = self.scanned(*(f'"{form}"' for form in forms), *(repr(f"x {form} y") for form in forms))[1]
                self.assertEqual(Counter({("a", SCRIPT): len(forms)} | {("a", form): 1 for form in forms}), found)

    def test_the_digest_covers_the_expression_as_it_is_written(self) -> None:
        """Any edit between the first and the last quote of a text is a change, also one that leaves its value as it was."""
        listed = "f'rm -f {p} {x}'"
        before = self.scanned(listed)[0]
        with self.subTest("the source"):
            self.assertEqual({"a": (text_digest(listed),)}, before)
        for name, edited in {
            "a conversion": "f'rm -f {p!r} {x}'",
            "a format": "f'rm -f {p:.8} {x}'",
            "a filled-in format": "f'rm -f {p:.{x}} {x}'",
            "a name": "f'rm -f {tool} {x}'",
            "an attribute": "f'rm -f {p.parent} {x}'",
            "a quote": "f'rm -f \"{p}\" {x}'",
            "a line break": "f'rm -f {p}\\n{x}'",
            "a line break in a filled-in part": "f'rm -f {p + chr(10)} {x}'",
            "no filled-in part": "'rm -f {p} {x}'",
            "spaces in a filled-in part": "f'rm -f { p } {x}'",
            "other quotes": 'f"rm -f {p} {x}"',
            "a character written as its code": "f'rm\\x20-f {p} {x}'",
            "two pieces": "f'rm -f ' f'{p} {x}'",
            "a template string": "t'rm -f {p} {x}'",
        }.items():
            with self.subTest(name):
                after = self.scanned(edited)[0]
                self.assertEqual([1], [len(digests) for digests in after.values()])
                self.assertNotEqual(before, after)
        self.assertNotEqual(self.scanned("'rm -f y'"), self.scanned("b'rm -f y'"))

    def test_a_text_of_one_word_is_counted_only_as_a_plain_word_and_is_held_whole_in_every_other_form(self) -> None:
        """Review of the new design, 2: bytes, spaces beside the word and doubled braces gave the entry of the plain word."""
        self.assertEqual(({}, Counter({("a", "rm"): 1})), self.scanned('"rm"'))
        plain_forms = ("'rm'", 'b"rm"', 'r"rm"', '" rm "', '"rm" ""', '"r\\x6d"')
        for form in (*plain_forms, 'f"rm:{p}"', 'f"rm:{ p }"', 'f"rm:{p!r}"', 'f"rm:{p:.8}"', 'f"rm:{{p}}"', 't"rm:{p}"'):
            with self.subTest(form):
                self.assertEqual(({"a": (text_digest(form),)}, Counter({("a", SCRIPT): 1})), self.scanned(form))

    def test_a_template_string_is_one_text(self) -> None:
        """Review of the new design, 3: a template string (Python 3.14) was read in pieces, and no piece held several words and a sign."""
        for text in ("t'cat {p}>x'", "t'{p} {x:>8}'", "t'{run(\"\\nrm -f y\")}'", "f'{t\"cat {p}>x\"}'", "t'{p} rm {x}'"):
            with self.subTest(text):
                self.assertEqual(({"a": (text_digest(text),)}, Counter({("a", SCRIPT): 1})), self.scanned(text))

    def test_the_digest_does_not_change_when_the_call_moves_to_another_line(self) -> None:
        listed = "f'rm -f {p!r:>8} {x}'"
        before = self.scanned(listed)
        self.assertEqual({"a": (text_digest(listed),)}, before[0])
        self.assertEqual(before, self.scanned("'nothing'", "'here'", listed))
        self.assertEqual(before, self.scanned(f"\n\n        {listed}\n    "))

    def test_a_removal_inside_a_filled_in_part_is_a_site(self) -> None:
        """The source of a filled-in part writes a line break as two characters, which must not hide the word after it."""
        for listed in ("f'{run(\"\\nrm -f y\")}'", "f'{x:{\"rm\"}} y'", "f'{x:rm} y'", "f'{x:>8} y'"):
            with self.subTest(listed):
                self.assertEqual(Counter({("a", SCRIPT): 1}), self.scanned(listed)[1])

    def test_a_removal_word_given_as_an_argument_is_a_site(self) -> None:
        for word in REMOVAL_ARGUMENTS:
            with self.subTest(word):
                self.assertEqual(({}, Counter({("a", word): 1})), self.scanned(f'[tool, "{word}", x]'))

    def test_a_removal_in_bytes_in_a_filled_text_and_before_an_added_name_is_a_site(self) -> None:
        self.assertEqual({"a": (text_digest(repr(b"DROP TABLE t;\n")),)}, self.scanned(repr(b"DROP TABLE t;\n"))[0])
        self.assertEqual({"a": (text_digest("f'{tool} rm {x}'"),)}, self.scanned("f'{tool} rm {x}'")[0])
        self.assertEqual({"a": (text_digest("'rm '"),)}, self.scanned("'rm ' + p")[0])

    def test_control_a_text_with_no_removal_word_is_no_site(self) -> None:
        for text in NO_REMOVALS:
            with self.subTest(text):
                self.assertEqual(({}, Counter()), self.scanned(repr(text)))

    def test_each_proven_removal_calls_its_proof_or_is_reached_only_through_its_gate(self) -> None:
        there = judged(TOOL_REMOVALS, self.runners())
        for (label, function, verb), proof in TOOL_REMOVALS.items():
            if (label, function, verb) not in there:
                continue
            if isinstance(proof, str):
                self.assertTrue(proof.strip(), (label, function, verb))
                continue
            with self.subTest(label=label, function=function, verb=verb):
                tree = ast.parse((ROOT / label).read_text())
                node = function_node(tree, function)
                self.assertIsNotNone(node)
                if isinstance(proof, Proven):
                    calls = {ast.unparse(call.func).rsplit(".", 1)[-1] for call in ast.walk(node) if isinstance(call, ast.Call)}  # type: ignore[arg-type]
                    self.assertIn(proof.call, calls)
                else:
                    self.assertTrue(reached_only_through(tree, function.rsplit(".", 1)[-1], proof.gate))

    def test_the_scan_finds_each_tool_form(self) -> None:
        with tempfile.TemporaryDirectory(prefix="tool_scan_") as folder:
            planted = Path(folder) / "planted.py"
            planted.write_text(
                'def a(aws):\n    aws.call("s3api", "delete-bucket", "--bucket", "b")\n'
                'def b(host):\n    host.kubectl("delete", "pod", "p")\n'
                'def c(run):\n    run(["docker", "stop", "x"])\n'
                "def d(run):\n    run(['sh', '-c', 'rm -rf /w/x'])\n"
                "def e(sql):\n    sql('DROP TABLE t')\n"
                "def f(log):\n    log('removed nothing')\n"
            )
            sites = [("a", "delete-bucket"), ("b", "delete"), ("c", "stop"), ("d", SCRIPT), ("e", SCRIPT)]
            self.assertEqual(Counter(sites), tool_removals(planted))
            planted.write_text(planted.read_text() + 'def g(run):\n    run(["docker", "stop", "x"])\n    run(["docker", "stop", "y"])\n')
            self.assertEqual(2, tool_removals(planted)["g", "stop"])


class ProductActions(unittest.TestCase):
    def test_each_listed_product_action_is_still_the_group_commands_stop(self) -> None:
        for (label, function), _reason in PRODUCT_ACTIONS.items():
            path = ROOT / label
            if not path.is_file():
                self.skipTest("the untracked runners are not on this machine")
            with self.subTest(label=label, function=function):
                (found,) = [node for node in ast.walk(ast.parse(path.read_text())) if isinstance(node, ast.FunctionDef) and node.name == function]
                downs = [node for node in ast.walk(found) if isinstance(node, ast.Call) and ast.unparse(node.func).endswith("group_down_words")]
                self.assertTrue(downs, "the function no longer sends the group command's stop: take it off the short list")


if __name__ == "__main__":
    unittest.main()

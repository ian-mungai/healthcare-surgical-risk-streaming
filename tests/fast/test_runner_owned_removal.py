"""A runner removes only what its own run made and recorded: by the exact name, and a Nessie reference only at a hash that the run itself left.

The runners stay untracked, so each test skips when its runner is not on this machine. Nessie, Docker and Spark are stand-ins.

Failure modes covered here:

- The catalog proof's job refused a branch that existed already, and the cleanup deleted that branch at the hash it had then, so another run's branch went.
- A branch that moved after the run's own last step on it was deleted at its new hash.
- A branch that a job made was not on the run's list before the job started, so a stop left it unnamed.
- A creation whose answer a stop hid gave the right to delete a branch of that name at the same head, which an earlier run could have left.
- A cleanup removed every scratch folder that matched a pattern, so the folder of a run beside it went too.
- A local run's Compose project had a fixed name, so its cleanup by the project's label removed the resources of a run beside it.
- A local runner deleted each reference at the hash that it read at that moment, in a Nessie that goes with the run's own project anyway.
- A streaming case on the host took a branch that existed already as the run's, so the teardown would delete it.
- After any end of its job but a conflict, a Docker failure to start the container too, the catalog proof took the head that the name had as its own job's,
  and deleted a branch whose creation nothing had confirmed.
"""

from __future__ import annotations

import ast
import contextlib
import io
import json
import os
import re
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import results
from scripts.held_output import run_held
from spark.jobs import catalog_proof as catalog_job
from spark.settings import SettingsError
from tests.e2e import run_record
from tests.e2e.run_record import ROOT, Record
from tests.fast import run_data, run_minimal, run_registry, run_save
from tests.fast.host_nessie_stand_in import HostNessie
from tests.fast.runner_import import import_runner, safe_execute

E2E = ROOT / "tests" / "e2e"
LOCAL_RUNNERS_WITH_A_LAKE_OF_THEIR_OWN = (
    "bronze_clinical_lab",
    "gold_dimensions",
    "silver_cases",
    "silver_hypotension",
    "silver_reconcile",
    "silver_signals",
)
# The one deletion at the hash that is read at that moment: the reset of a stalled attempt's own branch before the same step runs again.
STALL_RESETS = {"forget"}


class CatalogProofReferences(unittest.TestCase):
    """The catalog proof's host mode works on the live Nessie, where other runs make references too."""

    RUN_HEX = "0a1b2c3d"
    BRANCH = f"proof_{RUN_HEX}"

    def setUp(self) -> None:
        self.module = import_runner("catalog_proof")
        self.nessie = HostNessie()
        self.record = run_minimal.MinimalRecord(feature="t", slug="catalog_proof", rerun="none", sources=(Path(str(self.module.__file__)),))

    def proof(self, job: Any) -> Any:
        stack = SimpleNamespace(job=job, spark_containers=lambda: [])
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="owned_proof_")))
        registry = run_registry.Registry(folder, self.RUN_HEX)
        return self.module.Proof(stack, self.nessie, SimpleNamespace(), self.record, registry, "main")

    def refusal(self, *_: Any, **__: Any) -> tuple[int, str, str, float]:
        return 1, "", results.line(self.module.CONFLICT_ROW), 1.0

    def write(self, name: str) -> None:
        head = self.nessie.reference(name)
        self.nessie.commit(name, head.hash, "write", [self.module.put_namespace("catalog_proof", f"n{self.nessie.counter}")])

    def head(self, name: str) -> str:
        return self.nessie.references.get(name, ("", "deleted"))[1]

    def another_runs_branch(self) -> str:
        self.nessie.create_branch(self.BRANCH, "main")
        self.write(self.BRANCH)
        return self.nessie.reference(self.BRANCH).hash

    def finished(self, proof: Any) -> bool:
        """The cleanup of the run: every registered reference through the shared cleaner, and the read-back that is its answer."""
        cleaner = run_registry.Cleaner(proof.registry, lambda _: (0, ""), nessie=self.nessie)
        for entry in reversed(proof.registry.entries("tag", "branch")):
            with contextlib.suppress(self.module.NessieError):
                cleaner.remove(entry)
        return cleaner.read_back()

    def test_no_job_is_started_for_a_branch_that_exists_already_and_the_branch_is_kept(self) -> None:
        held = self.another_runs_branch()
        started: list[object] = []

        def job(*arguments: Any, **_: Any) -> tuple[int, str, str, float]:
            started.append(arguments)
            return self.made_by_nothing()

        proof = self.proof(job)
        proof.run_job(self.BRANCH, 10)
        self.finished(proof)
        self.assertEqual(([], held), (started, self.head(self.BRANCH)))
        self.assertEqual(["the name of a job's branch is free"], [item.case for item in self.record.observations if not item.passed][:1])

    def made_by_nothing(self) -> tuple[int, str, str, float]:
        """A job that ends without a refusal, such as one that appends to a branch of another."""
        return 3, "", "planned failure", 1.0

    def test_a_branch_that_another_run_made_while_the_job_ran_and_that_the_job_refused_is_kept(self) -> None:
        held: list[str] = []

        def job(*_: Any, **__: Any) -> tuple[int, str, str, float]:
            held.append(self.another_runs_branch())
            return self.refusal()

        proof = self.proof(job)
        proof.run_job(self.BRANCH, 10)
        self.finished(proof)
        self.assertEqual(held, [self.head(self.BRANCH)])

    def created_line(self) -> str:
        """The fixed line that the job prints right after Nessie answered its creation of the branch (``spark.jobs.catalog_proof``)."""
        return "catalog_proof: created the branch that was asked for\n"

    # The end of the job's error output after its created row in each planted way it fails (``spark.session.start_deadline``, ``spark.settings``,
    # ``PlannedFailure`` and ``spark.jobs.catalog_proof.main``): one row of the result table, with nothing between.
    ENDS = {
        124: results.line("catalog_proof_timeout"),
        2: results.line("catalog_proof_memory_limit"),
        3: results.line("exited_3"),
        1: results.line("catalog_proof_catalog_error"),
    }

    PLANNED = results.line("planned_failure_after_the_write")

    def made_by_the_job(self, code: int, said: str | None = None, tail: str | None = None) -> Any:
        """A job that makes and writes its branch and then exits ``code``: its error output is ``said`` (its created row) and ``tail`` (the row of its
        exit code)."""

        def job(*_: Any, **__: Any) -> tuple[int, str, str, float]:
            self.nessie.create_branch(self.BRANCH, "main")
            self.write(self.BRANCH)
            ended = results.line(results.BY_STATUS.get(code, results.UNLISTED)) if tail is None else tail
            return code, "", (self.created_line() if said is None else said) + ended, 1.0

        return job

    def proof_reply(self) -> str:
        reply = {
            "branch": self.BRANCH, "branch_hash": self.nessie.reference(self.BRANCH).hash, "table": self.module.TABLE, "rows": 3,
            "memory_limit_mib": 1, "python_version": "3.14.0", "uid": 1, "snapshot_id": 1, "spark_version": "4.1.4", "jvm_max_heap_mib": 1,
        }  # fmt: skip
        return "RESULT " + json.dumps(reply) + "\n"

    def test_a_creation_read_with_text_after_its_answer_gives_no_ownership_and_the_branch_is_kept(self) -> None:
        # Fix round 10 item 1, rule S8: a reply confirms only beside a whole error output that is the created row and then the row of the job's end, which
        # closes it. Another line after the created row, one of Spark too (the job prints only rows of the result table), or a conflict line cut at the end,
        # leaves the branch pending: kept, and the cleanup fails.
        conflict = results.line(self.module.CONFLICT_ROW).removesuffix("\n")
        for label, success, after in (
            ("an undeclared line after the created line", False, "unexpected follow-on\n"),
            ("a cut conflict line after the created line", False, conflict),
            ("a blank line after the created line", False, "\n"),
            ("a reply beside a cut conflict line", True, conflict),
            ("a reply beside a whole conflict line", True, conflict + "\n"),
            ("a reply beside the created line said twice", True, self.created_line()),
            ("a declared end line and then another line", False, "catalog_proof: timeout\nunexpected follow-on\n"),
            ("a line of the job that is not declared", False, "catalog_proof: done\n"),
            ("the planned failure beside another line of the job", False, self.ENDS[124] + self.PLANNED),
            ("a line of Spark before the declared end line", False, "WARN a warning of Spark\n" + self.ENDS[124]),
            ("a traceback before the planned failure", False, "Traceback (most recent call last):\n" + self.PLANNED),
            ("no end line after the created line", False, ""),
            ("a reply beside a line of Spark before the end line", True, "WARN a warning of Spark\n" + results.line("exited_0")),
            ("a reply beside a line of Spark after the end line", True, results.line("exited_0") + "WARN a warning of Spark\n"),
            ("a reply beside no end line", True, ""),
            ("two declared end lines", False, "catalog_proof: timeout\ncatalog_proof: timeout\n"),
        ):
            with self.subTest(label):
                self.setUp()

                def job(*_: Any, success: bool = success, after: str = after, **__: Any) -> tuple[int, str, str, float]:
                    self.nessie.create_branch(self.BRANCH, "main")
                    self.write(self.BRANCH)
                    return (0 if success else 1), self.proof_reply() if success else "", self.created_line() + after, 1.0

                proof = self.proof(job)
                proof.run_job(self.BRANCH, 3)
                held = self.nessie.reference(self.BRANCH).hash
                self.assertFalse(self.finished(proof))
                self.assertEqual(held, self.head(self.BRANCH))

    def test_a_reply_beside_a_whole_error_output_closed_by_the_end_row_deletes_the_branch(self) -> None:
        # Positive control of the case above.
        def job(*_: Any, **__: Any) -> tuple[int, str, str, float]:
            self.nessie.create_branch(self.BRANCH, "main")
            self.write(self.BRANCH)
            return 0, self.proof_reply(), self.created_line() + results.line("exited_0"), 1.0

        proof = self.proof(job)
        proof.run_job(self.BRANCH, 3)
        self.assertTrue(self.finished(proof))
        self.assertNotIn(self.BRANCH, self.nessie.references)

    def test_a_branch_whose_creation_nothing_confirmed_is_kept_and_fails_the_cleanup(self) -> None:
        for label, code, said in (
            ("Docker could not start the container", 125, ""),
            ("the job passed its deadline and said nothing of a creation", 124, "catalog_proof: timeout\n"),
            ("a line that only starts like the job's own", 3, "catalog_proof: created the branch that was asked for, or not\n"),
            ("exit 0 with a reply outside its closed form", 0, ""),
        ):
            with self.subTest(label):
                self.setUp()
                proof = self.proof(self.made_by_the_job(code, said))
                proof.run_job(self.BRANCH, 10)
                held = self.nessie.reference(self.BRANCH).hash
                self.assertFalse(self.finished(proof))
                self.assertEqual(held, self.head(self.BRANCH))

    def test_a_branch_that_the_job_said_it_created_is_deleted_whatever_the_job_did_next(self) -> None:
        for code, tail in (*((code, None) for code in (124, 2, 3)), *self.ENDS.items(), (1, self.PLANNED)):
            with self.subTest(code=code, tail=tail):
                self.setUp()
                proof = self.proof(self.made_by_the_job(code, tail=tail))
                proof.run_job(self.BRANCH, 3)
                self.assertTrue(self.finished(proof))
                self.assertNotIn(self.BRANCH, self.nessie.references)

    def test_a_closed_reply_confirms_its_branch_at_the_hash_that_it_names_and_at_no_other(self) -> None:
        for label, moved in (("at the named hash", False), ("moved before the reply was read", True)):
            with self.subTest(label):
                self.setUp()

                def job(*_: Any, moved: bool = moved, **__: Any) -> tuple[int, str, str, float]:
                    self.nessie.create_branch(self.BRANCH, "main")
                    self.write(self.BRANCH)
                    reply = {
                        "branch": self.BRANCH, "branch_hash": self.nessie.reference(self.BRANCH).hash, "table": self.module.TABLE, "rows": 10,
                        "memory_limit_mib": 1, "python_version": "3.14.0", "uid": 1, "snapshot_id": 1, "spark_version": "4.1.4", "jvm_max_heap_mib": 1,
                    }  # fmt: skip
                    if moved:
                        self.write(self.BRANCH)
                    return 0, "RESULT " + json.dumps(reply) + "\n", self.created_line() + results.line("exited_0"), 1.0

                proof = self.proof(job)
                proof.run_job(self.BRANCH, 10)
                self.finished(proof)
                self.assertEqual(moved, self.BRANCH in self.nessie.references)

    def test_the_job_says_that_it_created_its_branch_right_after_nessie_answered_and_before_anything_that_can_fail(self) -> None:
        events: list[str] = []
        errors = io.StringIO()

        class Client:
            def __init__(self, *_: Any) -> None:
                self.config: Any = dict

            def create_branch(self, branch: str, base: str) -> None:
                events.append(f"created {branch}")

        def write_table(*_: Any) -> Any:
            events.append(f"said: {errors.getvalue()}")
            raise SettingsError("the limit")

        stand_ins = {"NessieClient": Client, "write_table": write_table, "start_deadline": lambda *_: None}
        with contextlib.ExitStack() as patches, contextlib.redirect_stderr(errors):
            patches.enter_context(mock.patch.dict(os.environ, {"NESSIE_URI": "http://stand-in"}))
            for name, value in stand_ins.items():
                patches.enter_context(mock.patch.object(catalog_job, name, value))
            # Inside the output boundary, as the launcher runs it: the line must be out at once, not held to the job's end.
            self.assertEqual(2, run_held(lambda: catalog_job.main(["--branch", self.BRANCH])))
        self.assertEqual([f"created {self.BRANCH}", f"said: {self.created_line()}"], events)
        self.assertEqual(results.line("catalog_proof_branch_created"), self.created_line())

    def test_a_branch_that_the_runs_own_job_made_is_deleted_also_after_a_job_that_failed_after_its_write(self) -> None:
        proof = self.proof(self.made_by_the_job(1, tail=self.PLANNED))
        proof.run_job(self.BRANCH, 7)
        self.finished(proof)
        self.assertNotIn(self.BRANCH, self.nessie.references)

    def test_a_branch_that_moved_after_the_runs_last_step_on_it_is_kept_and_fails_the_cleanup(self) -> None:
        proof = self.proof(self.made_by_the_job(3))
        proof.run_job(self.BRANCH, 7)
        self.write(self.BRANCH)
        moved = self.nessie.reference(self.BRANCH).hash
        self.assertFalse(self.finished(proof))
        self.assertEqual(moved, self.head(self.BRANCH))

    def test_a_branch_is_on_the_runs_list_before_the_job_that_makes_it_starts(self) -> None:
        proof = self.proof(None)
        seen: list[bool] = []

        def job(*_: Any, **__: Any) -> tuple[int, str, str, float]:
            seen.append(self.BRANCH in [entry.name for entry in proof.registry.entries("branch")])
            raise KeyboardInterrupt

        proof.stack.job = job
        with self.assertRaises(KeyboardInterrupt):
            proof.run_job(self.BRANCH, 10)
        self.assertEqual([True], seen)


class ScratchFolders(unittest.TestCase):
    def test_the_bronze_run_removes_its_own_scope_folder_and_no_other(self) -> None:
        module = import_runner("bronze_clinical_lab")
        root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="owned_scope_")))
        temporary = root / "temporary"
        sibling = temporary / "bronze_scope_of_a_run_beside_this_one"
        sibling.mkdir(parents=True)
        (sibling / "clinical_data.csv").write_text("another run's rows\n")
        made: list[Path] = []

        def source(_folder: Path, _scope: str, scratch: Path) -> Any:
            made.append(scratch)
            return SimpleNamespace(verified=False)

        self.enterContext(mock.patch.object(tempfile, "tempdir", str(temporary)))
        self.enterContext(mock.patch.dict(os.environ, {"BRONZE_DATA_DIR": str(root), "BRONZE_SCOPE": "development"}))
        for target in (run_record, run_save, module):
            self.enterContext(mock.patch.object(target, "ROOT", root))
        self.enterContext(mock.patch.object(module, "recorded_state", lambda *_: ("revision", "tree")))
        self.enterContext(mock.patch.object(module, "Source", source))

        def admitted(record: Record, *_: Any) -> bool:
            run_data.state_of(record).admitted = True
            return True

        self.enterContext(mock.patch.object(run_data, "admit", admitted))
        # The clean-start listing of Docker is stood in: this case reaches no engine.
        self.enterContext(mock.patch.object(run_registry, "names_unused", lambda *_: True))
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            module.main()
        self.assertTrue((sibling / "clinical_data.csv").is_file())
        self.assertEqual((1, False), (len(made), made[0].exists()))


class ImageTags(unittest.TestCase):
    def test_each_run_of_a_runner_that_removes_the_tag_it_built_builds_a_tag_of_its_own(self) -> None:
        runners: tuple[tuple[str, str], ...] = ()
        for runner, start in runners:
            with self.subTest(runner), mock.patch.dict(os.environ, {}, clear=False):
                os.environ.pop("SPARK_IMAGE", None)
                os.environ.pop("GOLD_DIMENSIONS_HOST", None)
                first = import_runner(runner)
                second = safe_execute(E2E / f"{runner}.py", f"{runner}_with_its_own_tag")
                self.assertNotEqual(first.IMAGE, second.IMAGE)
                for tag in (first.IMAGE, second.IMAGE):
                    self.assertRegex(tag, rf"^{re.escape(start)}[0-9a-f]{{8}}$")


class StoppedCreates(unittest.TestCase):
    """The Bronze host run records each thing on the host before the call that makes it, so a stop that hides the call's answer leaves it for the cleanup."""

    class Stop(Exception):
        pass

    def host_run(self, module: Any, nessie: HostNessie) -> Any:
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="owned_host_")))
        run = object.__new__(module.HostRun)
        run.nessie, run.registry, run.entries = nessie, run_registry.Registry(folder, "abc123"), {}
        run.stack = SimpleNamespace(registry=run.registry)
        return run

    def test_a_branch_whose_creation_a_stop_hid_is_in_the_registry_with_no_head_so_the_cleanup_keeps_it(self) -> None:
        module = import_runner("bronze_host")
        nessie = HostNessie()
        made = nessie.create_reference

        def create_then_stop(*arguments: Any) -> Any:
            made(*arguments)
            raise self.Stop

        nessie.create_reference = create_then_stop  # type: ignore[method-assign,assignment]
        run = self.host_run(module, nessie)
        with self.assertRaises(self.Stop):
            run.make("p5h_abc123_trunk", "main")
        self.assertIsNone(run.head_of("p5h_abc123_trunk"))
        run.containers_confirmed = lambda: True
        self.assertEqual((False, True), (module.delete_branches(run), "p5h_abc123_trunk" in nessie.references))

    def test_a_branch_name_that_nessie_says_is_taken_gets_no_head_and_is_not_deleted(self) -> None:
        module = import_runner("bronze_host")
        nessie = HostNessie()
        nessie.create_branch("p5h_abc123_trunk", "main")
        run = self.host_run(module, nessie)
        with self.assertRaises(module.NessieError):
            run.make("p5h_abc123_trunk", "main")
        self.assertIsNone(run.head_of("p5h_abc123_trunk"))
        run.containers_confirmed = lambda: True
        self.assertEqual((False, True), (module.delete_branches(run), "p5h_abc123_trunk" in nessie.references))

    def test_the_run_folder_is_the_runs_only_after_its_command_answers_that_it_was_made(self) -> None:
        module = import_runner("bronze_host")
        for label, answer, wanted in (("a stop", None, False), ("no clear answer", 255, False), ("refused", 1, False), ("made", 0, True)):
            with self.subTest(label):

                def run(words: list[str], answer: int | None = answer, **_: Any) -> tuple[int, str, str]:
                    if words[0] == "mkdir" and words[-1] == "/opt/platform/p5h_abc123":
                        if answer is None:
                            raise self.Stop
                        return answer, "", ""
                    return 0, "", ""

                stack = object.__new__(module.HostStack)
                stack.folder, stack.out, stack.folder_made = "/opt/platform/p5h_abc123", "/opt/platform/p5h_abc123/out", False
                stack.registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="owned_reserve_"))), "abc123")
                stack.target = SimpleNamespace(run=run)
                stack.inventory, stack.present = lambda *_: [], lambda: False
                with contextlib.suppress(self.Stop):
                    stack.reserve()
                self.assertEqual((wanted, wanted), (stack.folder_made, stack.owns_folder()))
                self.assertEqual(1, len(stack.registry.entries("folder")))


def current_hash_deletions(source: str) -> list[tuple[str, int]]:
    """Each call that deletes a reference at the hash that a read of the same reference gives at that moment, with the function that holds it."""
    found: list[tuple[str, int]] = []

    def reads_the_head(node: ast.AST) -> bool:
        return (
            isinstance(node, ast.Attribute)
            and node.attr == "hash"
            and isinstance(node.value, ast.Call)
            and isinstance(node.value.func, ast.Attribute)
            and node.value.func.attr == "reference"
        )

    def visit(node: ast.AST, function: str) -> None:
        if isinstance(node, ast.FunctionDef):
            function = node.name
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "delete_reference" and len(node.args) > 1:
            found.extend([(function, node.lineno)] if any(reads_the_head(item) for item in ast.walk(node.args[1])) else [])
        for child in ast.iter_child_nodes(node):
            visit(child, function)

    visit(ast.parse(source), "")
    return found


class ReferencesAtTheEnd(unittest.TestCase):
    def test_a_deletion_at_the_head_that_is_read_at_that_moment_is_found(self) -> None:
        planted = "def finish(run):\n    run.nessie.delete_reference(name, run.nessie.reference(name).hash)\n"
        self.assertEqual([("finish", 2)], current_hash_deletions(planted))
        self.assertEqual([], current_hash_deletions("def finish(run):\n    run.nessie.delete_reference(name, run.heads[name])\n"))

    def test_no_runner_deletes_a_reference_at_the_head_it_reads_then_save_the_reset_of_a_stalled_attempt(self) -> None:
        present = [name for name in (*LOCAL_RUNNERS_WITH_A_LAKE_OF_THEIR_OWN, "catalog_proof", "bronze_host", "stream_host") if (E2E / f"{name}.py").is_file()]
        if not present:
            self.skipTest("the temporary runners are not in this checkout")
        found = {
            name: hits for name in present if (hits := [hit for hit in current_hash_deletions((E2E / f"{name}.py").read_text()) if hit[0] not in STALL_RESETS])
        }
        self.assertEqual({}, found)


class StreamBranches(unittest.TestCase):
    def test_a_case_of_the_host_run_takes_no_branch_that_exists_already(self) -> None:
        module = import_runner("stream_host")
        nessie = HostNessie()
        nessie.create_branch("stream_control_0123abcd", "main")
        stack = object.__new__(module.HostStack)
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="branches_"))), "0123abcd")
        stack.references, stack.nessie, stack.registry = {}, nessie, registry
        with self.assertRaises(module.Blocked):
            stack.declare_reference("stream_control_0123abcd")
        self.assertEqual([], registry.entries("branch"))
        stack.declare_reference("stream_stop_0123abcd")
        stack.declare_reference("stream_stop_0123abcd")
        self.assertEqual(["stream_stop_0123abcd"], [entry.name for entry in registry.entries("branch")])


if __name__ == "__main__":
    unittest.main()

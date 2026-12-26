"""A refusal whose text can hold a value of the data or of a run hides its text and shows its type name and fixed codes; a refusal whose text is built only
from constants and the job's own settings shows that text (owner, Nov 29 2026, the error-text class).

Each case runs the real command entry or job ``main`` and compares the whole error output. A planted value stands for the value of each refusal's data: the
output must not hold it.
"""

from __future__ import annotations

import contextlib
import gzip
import importlib
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from replay.service.serve import submit_command
from scripts import results
from scripts.held_output import run_held
from scripts.ingestion.notice import Refusal, RefusalCoded, describe_error
from scripts.stack import tags
from scripts.stack.nessie import Reference
from spark import session
from spark.bronze.structure import CaseProblem, Walk, walk_file
from spark.jobs import catalog_proof
from spark.settings import SettingsError, read_memory_limit_mib
from tests.fast.fake_vitaldb import installed
from tests.fast.test_replay_serve import RECORD, REFERENCE, program
from tests.fast.vital_support import packet, record_packet, track_packet, vital

HASH_ONE = "1" * 64
HASH_TWO = "2" * 64
RUN_ID = "planted_run_7731"
PLANTED = "planted_value_7731"


class CodedExample(RefusalCoded, ValueError):
    pass


class DescribeCodedTest(unittest.TestCase):
    def test_a_refusal_with_codes_shows_its_type_name_and_each_code_once_in_order_and_no_word_of_its_text(self) -> None:
        error = CodedExample(f"case {PLANTED}").coded(Refusal.RECORD_OTHER_RUN, Refusal.HASH_NOT_ON_TRUNK, Refusal.RECORD_OTHER_RUN)
        self.assertEqual("CodedExample: hash_not_on_trunk, record_other_run", describe_error(error))

    def test_a_refusal_that_was_given_no_code_shows_its_type_name_only(self) -> None:
        self.assertEqual("CodedExample", describe_error(CodedExample(PLANTED)))

    def test_only_a_member_of_the_closed_list_is_a_code(self) -> None:
        for codes in ((), (PLANTED,), ("record_other_run",), (Refusal.RECORD_OTHER_RUN, PLANTED)):
            with self.subTest(codes=codes), self.assertRaises(TypeError):
                CodedExample("x").coded(*codes)

    def test_codes_set_by_hand_to_a_text_of_an_input_are_not_shown(self) -> None:
        error = CodedExample("x")
        error.refusal_codes = (PLANTED,)  # type: ignore[assignment]
        self.assertEqual("CodedExample", describe_error(error))


class FakeNessie:
    """A client whose default branch is ``main``, whose branches exist at ``HASH_TWO`` and whose log from that head holds only that first commit, so no
    other hash is in it."""

    def config(self) -> dict[str, str]:
        return {"defaultBranch": "main", "noAncestorHash": "0" * 64}

    def reference(self, name: str) -> Reference:
        return Reference("BRANCH", name, HASH_TWO)

    def request(self, *_: Any) -> dict[str, Any]:
        return {"logEntries": [{"commitMeta": {"hash": HASH_TWO, "message": "first"}, "parentCommitHash": "0" * 64}], "hasMore": False}


class TagStepTest(unittest.TestCase):
    """``python -m scripts.stack.tags tag`` through ``main``."""

    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="refusal_tags_")
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name) / "run"

    def tag(self, value: str = HASH_ONE, *extra: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        argv = ["tag", "--run-id", RUN_ID, "--hash", value, "--run-folder", str(self.folder), *extra]
        with (
            mock.patch.object(tags, "TagClient", lambda *_: FakeNessie()),
            mock.patch.dict(os.environ, {"NESSIE_URI": "http://nessie.invalid:19120/api/v2"}),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            code = tags.main(argv)
        return code, out.getvalue(), err.getvalue()

    def test_a_record_of_another_hash_in_the_run_folder_is_the_code_for_a_record_of_another_run(self) -> None:
        self.folder.mkdir()
        (self.folder / tags.RECORD_NAME).write_text(json.dumps({"run_id": RUN_ID, "tag": f"run-{RUN_ID}", "hash": HASH_TWO}))
        self.assertEqual((1, "", "refused: record other run\n"), self.tag())

    def test_a_hash_that_is_not_in_the_history_of_the_default_branch_is_its_code_and_no_hash(self) -> None:
        self.assertEqual((1, "", "refused: hash not on trunk\n"), self.tag())
        self.assertFalse(self.folder.exists())

    def test_a_trunk_argument_that_is_not_the_default_branch_shows_fixed_advice_that_names_no_branch(self) -> None:
        code, out, err = self.tag(HASH_ONE, "--trunk", PLANTED)
        self.assertEqual((1, "", "the trunk argument is not Nessie's default branch: a run's tag is made on a hash of the default branch\n"), (code, out, err))


with installed():
    bronze_decode = importlib.import_module("spark.jobs.bronze_decode")  # it imports the publisher's library when it loads
    library = importlib.import_module("spark.bronze.library")

PAST_THE_LIMIT = 1_000_001


class DecoderRefusalTest(unittest.TestCase):
    """The Bronze decoder refuses a case file with a message that names the case, so it hides it and shows a fixed code for each cause."""

    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="refusal_decoder_")
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def walked(self, data: bytes) -> Walk:
        path = self.root / "case.vital"
        path.write_bytes(data)
        return walk_file(path)

    def test_control_a_whole_file_has_no_problem_and_no_refusal(self) -> None:
        walked = self.walked(gzip.compress(vital(track_packet(1), record_packet(1))))
        self.assertEqual((None, None), (walked.problem, walked.refusal))

    def test_each_planted_cause_of_the_decoder_run_has_its_own_code_and_any_other_cause_the_general_one(self) -> None:
        whole = vital(track_packet(1), *(record_packet(1) for _ in range(400)))
        stream = gzip.compress(whole)
        causes = {
            "a gzip stream cut short": (stream[: len(stream) // 2], Refusal.CASE_FILE_GZIP_INCOMPLETE),
            "a whole gzip stream of a cut recording": (gzip.compress(whole[:-3]), Refusal.CASE_FILE_CUT_SHORT),
            "a packet over the limit": (gzip.compress(vital(track_packet(1), packet(1, bytes(PAST_THE_LIMIT)))), Refusal.PACKET_TOO_LARGE),
            "a numeric record one byte short": (gzip.compress(vital(track_packet(1), record_packet(1, infolen=11))), Refusal.NUMERIC_RECORD_LENGTH),
            "a record before its track": (gzip.compress(vital(record_packet(1), track_packet(1))), Refusal.CASE_FILE_REFUSED),
        }
        for label, (data, code) in causes.items():
            with self.subTest(cause=label):
                self.assertEqual(code, self.walked(data).refusal)

    def test_the_check_of_a_case_gives_the_text_with_the_case_and_the_code_of_the_cause(self) -> None:
        path = self.root / "case.vital"
        path.write_bytes(gzip.compress(vital(track_packet(1), record_packet(1, infolen=11))))
        with installed():
            found = library.case_problem(path, 4417, 1_000_000)
        if found is None:
            self.fail("the check of the case accepted the file")
        self.assertEqual(Refusal.NUMERIC_RECORD_LENGTH, found.refusal)
        self.assertTrue(found.text.startswith("case 4417: a numeric record's value"), found.text)

    def test_the_job_ends_with_the_row_of_one_refused_cause_and_names_no_case(self) -> None:
        verdicts = [
            (5754, CaseProblem(f"case 5754: {PLANTED}", Refusal.CASE_FILE_CUT_SHORT)),
            (908, CaseProblem(f"case 908: {PLANTED}", Refusal.CASE_FILE_GZIP_INCOMPLETE)),
            (4016, None),
            (1147, CaseProblem(f"case 1147: {PLANTED}", Refusal.CASE_FILE_CUT_SHORT)),
        ]
        self.assertEqual((1, "", results.line("bronze_decode_refused_case_file_cut_short")), self.decode_job((5754, 908, 4016, 1147), verdicts))

    def test_a_check_that_does_not_answer_once_for_each_requested_case_has_its_own_code_and_none_of_its_causes(self) -> None:
        gzip_cut = CaseProblem(PLANTED, Refusal.CASE_FILE_GZIP_INCOMPLETE)
        wrong: tuple[tuple[str, list[tuple[int, CaseProblem | None]]], ...] = (
            ("two verdicts for an unrelated case, the requested ones omitted", [(4417, gzip_cut), (4417, gzip_cut)]),
            ("one requested case without a verdict", [(908, gzip_cut)]),
            ("one requested case twice", [(908, gzip_cut), (908, gzip_cut), (5754, None)]),
            ("an unrequested case beside the requested ones", [(908, None), (5754, None), (4417, gzip_cut)]),
            ("no verdict", []),
        )
        for label, verdicts in wrong:
            with self.subTest(label):
                self.assertEqual((1, "", results.line("bronze_decode_refused_case_check_incomplete")), self.decode_job((908, 5754), verdicts))

    def decode_job(self, requested: tuple[int, ...], verdicts: list[tuple[int, CaseProblem | None]]) -> tuple[int, str, str]:
        """The job's ``main`` over the cases ``requested`` whose structural check answers ``verdicts``; no branch is made."""
        session = mock.MagicMock()
        session.sparkContext.parallelize.return_value.mapPartitions.return_value.collect.return_value = verdicts
        client = mock.MagicMock()
        reference = SimpleNamespace(bucket="example-bucket", key="k", version_id="v", sha256="0" * 64)
        cases = tuple(SimpleNamespace(case_id=case) for case in requested)
        out, err = io.StringIO(), io.StringIO()
        patches = (
            mock.patch.object(bronze_decode, "start_deadline"),
            mock.patch.object(bronze_decode, "read_own_file", return_value=b"{}"),
            mock.patch.object(bronze_decode.ManifestRef, "from_json", return_value=reference),
            mock.patch.object(bronze_decode, "open_store"),
            mock.patch.object(bronze_decode, "verify_inputs", return_value=SimpleNamespace(cases=cases)),
            mock.patch.object(bronze_decode, "caseend_times", return_value={}),
            mock.patch.object(bronze_decode, "nessie_client", return_value=client),
            mock.patch.object(bronze_decode, "build_session", return_value=session),
        )
        with contextlib.ExitStack() as stack, contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            for patch in patches:
                stack.enter_context(patch)
            code = bronze_decode.main(["write", "--branch", PLANTED, "--manifest-reference", "r.json", "--landed-folder", str(self.root)])
        client.create_branch.assert_not_called()
        return code, out.getvalue(), err.getvalue()


class ReplayRefusalTest(unittest.TestCase):
    """The replay program and its ``submit`` command: a room count over the partitions that the broker reports is hidden behind a code, and a submission's
    constant refusals show their advice. A run ID is a run's own value, so the refusal of a taken run ID stays hidden."""

    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory(prefix="refusal_replay_")
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.inbox = self.root / "inbox"

    def submitted(self, record: bytes, reference: bytes = REFERENCE.encode()) -> tuple[int, str]:
        path = self.root / "submitted.reference"
        path.write_bytes(reference)
        with contextlib.redirect_stderr(io.StringIO()) as err:
            code = submit_command(self.inbox, path, io.BytesIO(record))
        return code, err.getvalue()

    def test_more_rooms_than_the_topic_has_partitions_is_a_code_that_names_no_count(self) -> None:
        cli = program()
        record = self.root / "run.json"
        record.write_text(json.dumps({**RECORD, "rooms": 11}))
        err = io.StringIO()
        with mock.patch.object(cli, "partition_count", return_value=10), mock.patch.object(cli, "verify_inputs") as verified, contextlib.redirect_stderr(err):
            code = cli.main(["run", "--run-record", str(record)])
        self.assertEqual((2, results.line("rooms_over_partitions")), (code, err.getvalue()))
        verified.assert_not_called()

    def test_a_reference_that_is_not_utf_8_shows_fixed_advice_and_queues_nothing(self) -> None:
        self.assertEqual((2, results.line("replay_reference_not_text")), self.submitted(json.dumps(RECORD).encode(), b"\xff\xfe"))
        self.assertFalse(self.inbox.exists())

    def test_a_record_that_is_not_json_shows_fixed_advice_that_holds_nothing_of_the_record(self) -> None:
        code, shown = self.submitted(f"not json {PLANTED}".encode())
        self.assertEqual((2, results.line("the_run_record_is_not_valid")), (code, shown))

    def test_a_run_id_that_holds_another_submission_stays_hidden(self) -> None:
        self.assertEqual((0, results.line("replay_submit_queued")), self.submitted(json.dumps(RECORD).encode()))
        self.assertEqual((2, results.line("submit_error")), self.submitted(json.dumps({**RECORD, "speed": 30.0}).encode()))


class JobAdviceTest(unittest.TestCase):
    """A job's refusal built from constants and its own settings shows its advice."""

    def test_a_memory_limit_too_small_for_the_proof_shows_the_file_to_change_after_the_branch_it_made(self) -> None:
        out, err = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(catalog_proof, "start_deadline"),
            mock.patch.object(catalog_proof, "NessieClient"),
            mock.patch.object(session, "read_memory_limit_mib", return_value=600),
            mock.patch.dict(sys.modules, {"pyspark": mock.MagicMock(), "pyspark.sql": mock.MagicMock()}),
            mock.patch.dict(os.environ, {"NESSIE_URI": "http://nessie.invalid:19120/api/v2"}),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            code = run_held(lambda: catalog_proof.main(["--branch", PLANTED, "--rows", "3"]))
        shown = results.line("catalog_proof_branch_created") + results.line("catalog_proof_memory_limit")
        self.assertEqual((2, "", shown), (code, out.getvalue(), err.getvalue()))

    def test_a_cgroup_file_that_holds_no_limit_is_refused_with_advice_that_holds_nothing_of_the_file(self) -> None:
        with tempfile.TemporaryDirectory(prefix="refusal_cgroup_") as folder:
            path = Path(folder) / "memory.max"
            path.write_text(PLANTED)
            with self.assertRaises(SettingsError) as caught:
                read_memory_limit_mib(path)
        self.assertEqual(
            "the container has no memory limit (memory.max holds no whole number of bytes under the unlimited value): a job refuses to run without one",
            describe_error(caught.exception),
        )


if __name__ == "__main__":
    unittest.main()

"""The streaming job refuses a checkpoint of another state format or of other feature code before its query starts.

Spark's state store holds the keyed state of each case occurrence as JSON of one format (``STATE_FORMAT``), and the job reads a key's state only when an event
of that key arrives. A checkpoint that an older job wrote (``stream_state_2``) would pass the start and fail much later, when the first old key is read, after
the query had committed batches. The job writes a marker file with the format into a new checkpoint folder before the query starts and refuses any folder that
holds a checkpoint without that marker or with another one.

Failure modes covered here:

- A checkpoint of an older format starts the query, and the refusal comes only when an old key is read.
- A checkpoint with no marker (every checkpoint that the earlier jobs wrote) is taken for a new one.
- A new folder is not marked, so the next start cannot tell its format, or a start that stopped while it wrote the marker locks its own folder.
- The refusal has no fixed code, so a caller cannot tell it from another failure, or it comes after the job has already called Nessie or the registry.
- A marker that is not a file, or is unreadable, passes.
- A folder that cannot be listed or made ends the job with a traceback and exit 1, not the fixed refusal and exit 3.
- A checkpoint saved under other feature code passes. Its state keeps the verdict of each arterial second that it judged, so the restarted job reuses the old
  rule's verdicts beside the new rule's and its rows differ from the rows of a fresh start.
- A fresh start does not record the feature code, so the next start cannot tell which rules judged the saved state.
"""

from __future__ import annotations

import io
import os
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

from scripts import results
from spark.jobs import stream_features
from spark.streaming.checkpoint import EXIT_CODE, REFUSAL_CODE, STATE_FORMAT_FILE, CheckpointFormatError, check_checkpoint
from spark.streaming.state import STATE_FORMAT
from spark.streaming.version import feature_version

# What a new checkpoint folder is marked with: the state format and the version of the feature code that judges what the state keeps.
KEY = f"{STATE_FORMAT} {feature_version()}"


class CheckpointFolder(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.checkpoint = self.root / "case"

    def refused(self) -> CheckpointFormatError:
        with self.assertRaises(CheckpointFormatError) as caught:
            check_checkpoint(self.checkpoint)
        return caught.exception

    def test_a_folder_that_does_not_exist_is_made_and_marked_with_the_current_format(self) -> None:
        check_checkpoint(self.checkpoint)
        self.assertEqual(KEY, (self.checkpoint / STATE_FORMAT_FILE).read_text().strip())

    def test_an_empty_folder_is_marked(self) -> None:
        self.checkpoint.mkdir()
        check_checkpoint(self.checkpoint)
        self.assertEqual(KEY, (self.checkpoint / STATE_FORMAT_FILE).read_text().strip())

    def test_a_folder_that_holds_only_the_temporary_file_of_an_interrupted_marker_write_is_marked(self) -> None:
        self.checkpoint.mkdir()
        (self.checkpoint / ".0a1b2c3d.part").write_text("partial")
        check_checkpoint(self.checkpoint)
        self.assertEqual(KEY, (self.checkpoint / STATE_FORMAT_FILE).read_text().strip())

    def test_a_part_name_that_is_not_a_regular_file_is_checkpoint_content_and_is_refused_and_nothing_is_marked(self) -> None:
        outside = self.root / "outside"
        outside.write_text("x")
        for kind in ("folder with content", "empty folder", "link to a file", "link to a folder", "link to nothing"):
            with self.subTest(kind=kind):
                self.checkpoint = self.root / kind.replace(" ", "_")
                self.checkpoint.mkdir()
                part = self.checkpoint / ".0a1b2c3d.part"
                if kind == "folder with content":
                    part.mkdir()
                    (part / "offsets").write_text("state")
                elif kind == "empty folder":
                    part.mkdir()
                elif kind == "link to a file":
                    part.symlink_to(outside)
                elif kind == "link to a folder":
                    part.symlink_to(self.root)
                else:
                    part.symlink_to(self.root / "nothing")
                self.assertEqual(REFUSAL_CODE, self.refused().code)
                self.assertFalse((self.checkpoint / STATE_FORMAT_FILE).exists())
                self.assertEqual("x", outside.read_text())

    def test_a_temporary_name_that_is_not_a_regular_file_is_checkpoint_content_and_is_refused(self) -> None:
        self.checkpoint.mkdir()
        (self.checkpoint / f".{STATE_FORMAT_FILE}.tmp").mkdir()
        self.assertEqual(REFUSAL_CODE, self.refused().code)
        self.assertFalse((self.checkpoint / STATE_FORMAT_FILE).exists())

    def test_a_folder_that_holds_only_the_temporary_file_of_the_earlier_marker_write_is_marked(self) -> None:
        self.checkpoint.mkdir()
        (self.checkpoint / f".{STATE_FORMAT_FILE}.tmp").write_text("partial")
        check_checkpoint(self.checkpoint)
        self.assertEqual(KEY, (self.checkpoint / STATE_FORMAT_FILE).read_text().strip())

    def test_a_marked_folder_of_the_current_format_passes_again_and_is_left_as_it_is(self) -> None:
        check_checkpoint(self.checkpoint)
        (self.checkpoint / "offsets").mkdir()
        before = sorted(path.name for path in self.checkpoint.iterdir())
        check_checkpoint(self.checkpoint)
        check_checkpoint(self.checkpoint)
        self.assertEqual(before, sorted(path.name for path in self.checkpoint.iterdir()))

    def test_a_checkpoint_marked_with_an_older_format_is_refused_and_names_only_the_format_that_the_job_reads(self) -> None:
        for older in ("stream_state_1", "stream_state_2"):
            with self.subTest(older=older):
                self.checkpoint.mkdir(exist_ok=True)
                (self.checkpoint / STATE_FORMAT_FILE).write_text(older + "\n")
                message = str(self.refused())
                self.assertNotIn(older, message)
                self.assertIn(STATE_FORMAT, message)

    def test_a_checkpoint_with_content_and_no_marker_is_refused_as_one_of_an_older_job(self) -> None:
        (self.checkpoint / "offsets").mkdir(parents=True)
        (self.checkpoint / "offsets" / "0").write_text("v1\n")
        self.assertIn("no state format marker", str(self.refused()))
        self.assertFalse((self.checkpoint / STATE_FORMAT_FILE).exists())

    def test_a_marker_that_is_a_folder_or_unreadable_or_empty_is_refused(self) -> None:
        marker = self.checkpoint / STATE_FORMAT_FILE
        marker.mkdir(parents=True)
        self.refused()
        marker.rmdir()
        marker.write_bytes(b"\xff\xfe")
        self.refused()
        marker.write_text("")
        self.refused()

    def test_a_path_with_any_scheme_is_refused_before_a_marker_is_checked_or_made_and_leaves_nothing_behind(self) -> None:
        """``file:/x`` has no ``//``: it passed as a relative folder named ``file:``, got a marker there, and Spark then used ``/x`` with none."""
        here = Path.cwd()
        os.chdir(self.root)
        self.addCleanup(os.chdir, here)
        elsewhere = self.root / "elsewhere" / "ck"
        for text in (f"file:{elsewhere}", f"file://{elsewhere}", f"file:///{elsewhere}", "file:relative/ck", "s3a://bucket/checkpoint", "hdfs:/a/b", "S3A:/x"):
            with self.subTest(path=text), self.assertRaises(CheckpointFormatError) as caught:
                check_checkpoint(text)
            self.assertEqual(REFUSAL_CODE, caught.exception.code)
            self.assertEqual([], list(self.root.iterdir()), "a refused path leaves nothing behind")

    def test_control_a_local_path_whose_name_has_a_colon_after_a_slash_is_a_folder_and_passes(self) -> None:
        folder = self.root / "a:b" / "ck"
        check_checkpoint(folder)
        self.assertEqual(KEY, (folder / STATE_FORMAT_FILE).read_text().strip())

    def test_the_refusal_carries_the_fixed_code(self) -> None:
        (self.checkpoint / "state").mkdir(parents=True)
        error = self.refused()
        self.assertEqual(REFUSAL_CODE, error.code)
        self.assertTrue(str(error).startswith(REFUSAL_CODE))


@unittest.skipIf(os.name == "nt" or os.geteuid() == 0, "a folder mode is not enforced for this user")
class UnreadableFolder(unittest.TestCase):
    """The operating system refuses to list or make the folder: the job gives the fixed refusal and no traceback."""

    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def lock(self, path: Path, mode: int) -> None:
        original = path.stat().st_mode
        path.chmod(mode)
        self.addCleanup(path.chmod, original)

    def test_a_folder_that_cannot_be_listed_is_refused_with_the_fixed_code_and_no_error_text(self) -> None:
        checkpoint = self.root / "case"
        (checkpoint / "offsets").mkdir(parents=True)
        self.lock(checkpoint, 0o000)
        with self.assertRaises(CheckpointFormatError) as caught:
            check_checkpoint(checkpoint)
        self.assertEqual(REFUSAL_CODE, caught.exception.code)
        self.assertNotIn("PermissionError", str(caught.exception))
        self.assertNotIn("Permission denied", str(caught.exception))
        self.assertIsNone(caught.exception.__cause__)
        self.assertTrue(caught.exception.__suppress_context__)

    def test_a_folder_that_cannot_be_made_is_refused_with_the_fixed_code_and_nothing_is_made(self) -> None:
        self.lock(self.root, 0o500)
        with self.assertRaises(CheckpointFormatError) as caught:
            check_checkpoint(self.root / "deep" / "case")
        self.assertEqual(REFUSAL_CODE, caught.exception.code)
        self.assertEqual([], list(self.root.iterdir()))

    def test_a_folder_that_cannot_be_marked_is_refused_with_the_fixed_code(self) -> None:
        checkpoint = self.root / "case"
        checkpoint.mkdir()
        self.lock(checkpoint, 0o500)
        with self.assertRaises(CheckpointFormatError) as caught:
            check_checkpoint(checkpoint)
        self.assertEqual(REFUSAL_CODE, caught.exception.code)

    def test_the_job_ends_with_the_fixed_exit_code_and_one_line_for_a_folder_that_cannot_be_listed(self) -> None:
        checkpoint = self.root / "case"
        (checkpoint / "offsets").mkdir(parents=True)
        self.lock(checkpoint, 0o000)
        environment = {"KAFKA_BOOTSTRAP": "kafka:9092", "REGISTRY_URL": "http://registry/apis/registry/v3", "STREAM_CHECKPOINT_DIR": str(checkpoint)}
        errors = io.StringIO()
        with (
            mock.patch.dict(os.environ, environment),
            mock.patch.object(stream_features, "NessieClient") as nessie,
            mock.patch.object(stream_features, "build_session") as session,
            redirect_stderr(errors),
        ):
            code = stream_features.main()
        self.assertEqual(EXIT_CODE, code)
        self.assertEqual(results.line("stream_features_checkpoint_format"), errors.getvalue())
        self.assertNotIn("Traceback", errors.getvalue())
        nessie.assert_not_called()
        session.assert_not_called()


class JobStart(unittest.TestCase):
    def setUp(self) -> None:
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.checkpoint = Path(folder.name) / "case"
        environment = {"KAFKA_BOOTSTRAP": "kafka:9092", "REGISTRY_URL": "http://registry/apis/registry/v3", "STREAM_CHECKPOINT_DIR": str(self.checkpoint)}
        patcher = mock.patch.dict(os.environ, environment)
        patcher.start()
        self.addCleanup(patcher.stop)

    def run_main(self) -> tuple[int, str, mock.Mock, mock.Mock]:
        errors = io.StringIO()
        with (
            mock.patch.object(stream_features, "NessieClient") as nessie,
            mock.patch.object(stream_features, "build_session") as session,
            mock.patch.object(stream_features, "load_clinical"),
            redirect_stderr(errors),
        ):
            nessie.side_effect = RuntimeError("stop here: the job went past the checkpoint check")
            with mock.patch.object(stream_features, "required_environment", return_value="http://nessie"):
                try:
                    code = stream_features.main()
                except RuntimeError:
                    code = -1
        return code, errors.getvalue(), nessie, session

    def test_a_checkpoint_of_an_older_format_ends_the_job_with_the_fixed_exit_code_before_nessie_or_spark_are_touched(self) -> None:
        (self.checkpoint / "offsets").mkdir(parents=True)
        (self.checkpoint / STATE_FORMAT_FILE).write_text("stream_state_2\n")
        code, errors, nessie, session = self.run_main()
        self.assertEqual(EXIT_CODE, code)
        self.assertEqual(results.line("stream_features_checkpoint_format"), errors)
        nessie.assert_not_called()
        session.assert_not_called()

    def test_a_checkpoint_given_as_a_file_uri_ends_the_job_with_the_fixed_exit_code_and_makes_no_marker_in_either_folder(self) -> None:
        here = Path.cwd()
        os.chdir(self.checkpoint.parent)
        self.addCleanup(os.chdir, here)
        target = self.checkpoint.parent / "target"
        for text in (f"file:{target}", f"file://{target}", f"file:///{target}"):
            with self.subTest(path=text), mock.patch.dict(os.environ, {"STREAM_CHECKPOINT_DIR": text}):
                code, errors, nessie, session = self.run_main()
                self.assertEqual(EXIT_CODE, code)
                self.assertEqual(results.line("stream_features_checkpoint_format"), errors)
                nessie.assert_not_called()
                session.assert_not_called()
                self.assertEqual([], list(self.checkpoint.parent.iterdir()))

    def test_control_a_new_folder_passes_the_check_and_the_job_goes_on_to_nessie(self) -> None:
        code, _, nessie, _ = self.run_main()
        self.assertEqual(-1, code)
        nessie.assert_called_once()
        self.assertEqual(KEY, (self.checkpoint / STATE_FORMAT_FILE).read_text().strip())

    def saved_checkpoint(self, marker: str) -> None:
        """A checkpoint that a job left after it committed a batch: its offsets, its state and the marker that it wrote."""
        for name in ("offsets", "state"):
            (self.checkpoint / name).mkdir(parents=True)
        (self.checkpoint / "offsets" / "0").write_text("v1\n")
        (self.checkpoint / STATE_FORMAT_FILE).write_text(marker + "\n")

    def assert_refused_before_the_query(self) -> None:
        code, errors, nessie, session = self.run_main()
        self.assertEqual(EXIT_CODE, code)
        self.assertEqual(results.line("stream_features_checkpoint_format"), errors)
        nessie.assert_not_called()
        session.assert_not_called()

    def test_a_checkpoint_saved_before_the_arterial_rule_changed_is_refused_before_the_query(self) -> None:
        """The jobs before the offset rule changed marked a checkpoint with the state format alone, which they share with this job."""
        self.saved_checkpoint("stream_state_3")
        self.assert_refused_before_the_query()

    def test_a_checkpoint_saved_under_other_feature_code_is_refused_before_the_query(self) -> None:
        with mock.patch("spark.streaming.version.feature_version", return_value="features_000000000000"):
            check_checkpoint(self.checkpoint)
        (self.checkpoint / "offsets").mkdir()
        self.assert_refused_before_the_query()

    def test_a_fresh_start_marks_the_folder_and_the_same_code_starts_again_on_it(self) -> None:
        first, _, first_nessie, _ = self.run_main()
        self.assertEqual(KEY, (self.checkpoint / STATE_FORMAT_FILE).read_text().strip())
        (self.checkpoint / "offsets").mkdir()
        again, _, again_nessie, _ = self.run_main()
        self.assertEqual((-1, -1), (first, again), "both starts go past the checkpoint check")
        first_nessie.assert_called_once()
        again_nessie.assert_called_once()

    def test_the_exit_code_is_not_one_that_the_job_already_uses(self) -> None:
        from spark.streaming.query import TEST_EXIT_CODE

        self.assertNotIn(EXIT_CODE, (0, 1, 2, TEST_EXIT_CODE))


if __name__ == "__main__":
    unittest.main()

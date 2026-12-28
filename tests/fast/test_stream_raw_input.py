"""The raw inputs of the streaming job (the checkpoint folder and marker, the clinical file, the numeric settings) end as fixed text and show no content.

Failure modes covered here:

- A checkpoint refusal shows the configured path, or the contents of an invalid marker, on standard error or in the exception text.
- A clinical refusal holds a case key, a field key, a repeated JSON key or the path of a missing file and its operating system message in the exception text,
  so any caller that shows it (a log line, a test report) shows the input.
- A cutoff step or late limit of ``1e308`` ends the job with an ``OverflowError``, and a maximum number of offsets of ``0.5`` (or any figure with a fraction)
  reaches the query as ``0`` or as a rounded figure that the owner did not set.

Each case that names an input holds a sentinel text and asserts that it is in neither the exception text nor the two streams of the real ``main``.
"""

from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from scripts import results
from scripts.stack.nessie import NessieClient
from spark.jobs import stream_features
from spark.streaming.checkpoint import EXIT_CODE, STATE_FORMAT_FILE, CheckpointFormatError, check_checkpoint
from spark.streaming.clinical import ClinicalFileError, load_clinical
from spark.streaming.settings import StreamSettingsError, from_environment

SENTINEL = "sentinel_q7z4"
BASE = {"KAFKA_BOOTSTRAP": "kafka:9092", "REGISTRY_URL": "http://apicurio:8080/apis/registry/v3", "STREAM_CHECKPOINT_DIR": "/checkpoints/stream"}


class Folder(unittest.TestCase):
    def setUp(self) -> None:
        made = tempfile.TemporaryDirectory()
        self.addCleanup(made.cleanup)
        self.root = Path(made.name).resolve()

    def run_main(self, **changes: str) -> tuple[int, str, str]:
        environment = {
            "KAFKA_BOOTSTRAP": "kafka:9092",
            "REGISTRY_URL": "http://registry:8080/apis/registry/v3",
            "NESSIE_URI": "http://nessie.invalid:19120/api/v2",
            **changes,
        }
        out, err = io.StringIO(), io.StringIO()
        with ExitStack() as stack:
            stack.enter_context(mock.patch.dict(os.environ, environment))
            stack.enter_context(redirect_stdout(out))
            stack.enter_context(redirect_stderr(err))
            stack.enter_context(mock.patch.object(stream_features, "NessieClient", wraps=NessieClient))
            stack.enter_context(mock.patch.object(stream_features, "ensure_branch"))
            stack.enter_context(mock.patch.dict("sys.modules", {"replay.service.wire_codec": mock.Mock()}))
            stack.enter_context(mock.patch("scripts.stack.nessie.NessieClient.config"))
            code = stream_features.main()
        return code, out.getvalue(), err.getvalue()


class CheckpointRefusals(Folder):
    def assert_refused(self, checkpoint: Path | str, text: str | None = None) -> None:
        code, out, err = self.run_main(STREAM_CHECKPOINT_DIR=str(checkpoint))
        self.assertEqual((EXIT_CODE, ""), (code, out))
        self.assertEqual(results.line("stream_features_checkpoint_format"), err)
        for shown in (out, err):
            self.assertNotIn(SENTINEL, shown)
            self.assertNotIn(str(self.root), shown)
        with self.assertRaises(CheckpointFormatError) as caught:
            check_checkpoint(checkpoint)
        self.assertNotIn(SENTINEL, str(caught.exception))
        self.assertNotIn(str(self.root), str(caught.exception))

    def test_an_invalid_marker_shows_neither_its_contents_nor_the_configured_path(self) -> None:
        for label, content in (
            ("older format", f"{SENTINEL}\n".encode()),
            ("empty", b""),
            ("not text", b"\xff\xfe" + SENTINEL.encode()),
            ("long", SENTINEL.encode() * 400),
        ):
            checkpoint = self.root / f"ck_{SENTINEL}_{label.replace(' ', '_')}"
            checkpoint.mkdir()
            (checkpoint / STATE_FORMAT_FILE).write_bytes(content)
            with self.subTest(label=label):
                self.assert_refused(checkpoint)

    def test_a_marker_that_is_not_a_file_shows_neither_its_type_nor_the_configured_path(self) -> None:
        checkpoint = self.root / f"ck_{SENTINEL}"
        (checkpoint / STATE_FORMAT_FILE).mkdir(parents=True)
        self.assert_refused(checkpoint)

    def test_a_folder_with_no_marker_shows_neither_the_path_nor_the_name_of_what_it_holds(self) -> None:
        checkpoint = self.root / f"ck_{SENTINEL}"
        (checkpoint / f"offsets_{SENTINEL}").mkdir(parents=True)
        self.assert_refused(checkpoint)

    def test_a_path_with_a_scheme_shows_neither_the_scheme_nor_the_rest_of_the_path(self) -> None:
        for text in (f"s3a://{SENTINEL}/checkpoint", f"file:{self.root}/ck_{SENTINEL}", f"hdfs:/{SENTINEL}/ck"):
            with self.subTest(path=text):
                self.assert_refused(text)

    def test_a_checkpoint_that_is_a_file_shows_neither_the_path_nor_the_error(self) -> None:
        checkpoint = self.root / f"ck_{SENTINEL}"
        checkpoint.write_text("x")
        self.assert_refused(checkpoint)


# Every refusal of the clinical file: fixed text that names no case key, field key, value or path.
CLINICAL_ADVICE = (
    "the clinical file cannot be read",
    "the clinical file must be an object with the one key cases",
    "each key of cases must be a different case number (ASCII digits) with an object of facts",
    "each fact must be an object with exactly value and available_us",
    "available_us of each fact must be a whole number or null",
)


class ClinicalRefusals(Folder):
    def write(self, text: str, name: str = "clinical.json") -> str:
        path = self.root / name
        path.write_text(text)
        return str(path)

    def refused(self, path: str) -> str:
        with self.assertRaises(ClinicalFileError) as caught:
            load_clinical(path)
        text = str(caught.exception)
        for shown in (text, repr(caught.exception)):
            self.assertNotIn(SENTINEL, shown)
            self.assertNotIn(str(self.root), shown)
        self.assertIsNone(caught.exception.__cause__)
        return text

    def assert_job_refuses(self, path: str) -> None:
        advice = self.refused(path)
        self.assertIn(advice, CLINICAL_ADVICE)
        code, out, err = self.run_main(STREAM_CHECKPOINT_DIR=str(self.root / "ck"), STREAM_CLINICAL_FILE=path)
        self.assertEqual((2, "", "stream_features: settings\n"), (code, out, err))

    def test_a_missing_file_shows_neither_its_path_nor_the_system_message(self) -> None:
        path = str(self.root / f"{SENTINEL}.json")
        self.assertEqual("the clinical file cannot be read", self.refused(path))
        self.assert_job_refuses(path)

    def test_a_file_that_is_not_json_or_repeats_a_key_shows_none_of_its_text(self) -> None:
        for label, text in (
            ("not json", f"{SENTINEL} not json"),
            ("repeated case", f'{{"cases": {{"1": {{}}, "1": {{}}, "{SENTINEL}": 0}}}}'),
            ("repeated field", f'{{"cases": {{"1": {{"{SENTINEL}": {{"value": 1, "available_us": 0}}, "{SENTINEL}": {{"value": 2, "available_us": 0}}}}}}}}'),
            ("repeated top key", f'{{"cases": {{}}, "cases": {{}}, "{SENTINEL}": 1}}'),
        ):
            with self.subTest(label=label):
                path = self.write(text, f"{label.replace(' ', '_')}.json")
                self.assertEqual("the clinical file cannot be read", self.refused(path))
                self.assert_job_refuses(path)

    def test_a_fact_that_does_not_follow_the_form_shows_neither_its_case_key_nor_its_field_key(self) -> None:
        fields = f"{SENTINEL}"
        for label, document in (
            ("fact not an object", {"cases": {"1": {fields: 5}}}),
            ("fact with an extra key", {"cases": {"1": {fields: {"value": 1, "available_us": 0, SENTINEL: 1}}}}),
            ("fact with a missing key", {"cases": {"1": {fields: {"value": 1}}}}),
            ("time that is not whole", {"cases": {"1": {fields: {"value": 1, "available_us": 0.5}}}}),
            ("time that is a flag", {"cases": {"1": {fields: {"value": 1, "available_us": True}}}}),
            ("time that is text", {"cases": {"1": {fields: {"value": 1, "available_us": SENTINEL}}}}),
        ):
            with self.subTest(label=label):
                path = self.write(json.dumps(document), f"{label.replace(' ', '_')}.json")
                text = self.refused(path)
                self.assertTrue(text and "\n" not in text)
                self.assert_job_refuses(path)

    def test_a_case_key_or_a_file_shape_that_is_not_the_form_shows_none_of_its_text(self) -> None:
        for label, document in (
            ("case key text", {"cases": {SENTINEL: {}}}),
            ("case key non ascii digits", {"cases": {"\u00b2": {SENTINEL: {}}}}),
            ("case key too long", {"cases": {"9" * 5_000: {SENTINEL: {}}}}),
            ("two keys for one case", {"cases": {"1": {SENTINEL: {}}, "01": {}}}),
            ("facts not an object", {"cases": {"1": SENTINEL}}),
            ("cases not an object", {"cases": [SENTINEL]}),
            ("extra top key", {"cases": {}, SENTINEL: 1}),
            ("not an object", [SENTINEL]),
        ):
            with self.subTest(label=label):
                path = self.write(json.dumps(document), f"{label.replace(' ', '_')}.json")
                self.refused(path)
                self.assert_job_refuses(path)

    def test_control_a_file_that_follows_the_form_is_read_and_a_fact_with_a_sentinel_field_is_kept(self) -> None:
        path = self.write(json.dumps({"cases": {"7": {SENTINEL: {"value": 1.0, "available_us": None}}}}))
        self.assertEqual(1.0, load_clinical(path)(7)[SENTINEL].value)


class OffsetAndRangeSettings(unittest.TestCase):
    def refused(self, name: str, text: str) -> str:
        with self.assertRaises(StreamSettingsError) as caught:
            from_environment({**BASE, name: text})
        self.assertIn(name, str(caught.exception))
        self.assertNotIn(text, str(caught.exception))
        return str(caught.exception)

    def test_a_cutoff_step_or_late_limit_of_1e308_is_the_settings_refusal_and_not_an_overflow(self) -> None:
        for name in ("STREAM_CUTOFF_STEP_SECONDS", "STREAM_LATE_LIMIT_SECONDS"):
            for text in ("1e308", "1.7976931348623157e308", "1e300", "31536001"):
                with self.subTest(name=name, value=text):
                    self.refused(name, text)

    def test_the_largest_cutoff_step_and_late_limit_are_a_year_and_pass(self) -> None:
        settings = from_environment({**BASE, "STREAM_CUTOFF_STEP_SECONDS": "31536000", "STREAM_LATE_LIMIT_SECONDS": "31536000"})
        self.assertEqual((31_536_000_000_000, 31_536_000_000_000), (settings.cutoff_step_us, settings.late_limit_us))

    def test_a_maximum_offset_count_that_is_not_a_whole_number_from_one_is_refused(self) -> None:
        for text in ("0.5", "0.999", "1.5", "50000.5", "1e-3", "0", "-1", "2147483648", "1e10"):
            with self.subTest(value=text):
                self.refused("STREAM_MAX_OFFSETS_PER_TRIGGER", text)

    def test_a_maximum_offset_count_that_a_float_would_round_to_a_whole_number_is_refused(self) -> None:
        for text in ("1.0000000000000001", "0.99999999999999999", "2147483647.0000000001", "50000.00000000000001", "2.0000000000000004", "1e-0000001"):
            with self.subTest(value=text):
                self.refused("STREAM_MAX_OFFSETS_PER_TRIGGER", text)

    def test_a_maximum_offset_count_that_is_not_plain_ascii_decimal_text_is_refused(self) -> None:
        for text in (
            "1_0",
            " 10",
            "10 ",
            "１０",
            "١٠",
            "+10",
            "0x10",
            "1e",
            "1e3",
            "0.1e2",
            ".",
            "1e1_0",
            "1e999999999999",
            "9" * 5_000,
            "1e" + "9" * 5_000,
            "1e" + "9" * 40,
            "1e-" + "9" * 40,
            "1+5",
            "1-5",
            "1e+",
            "1.e1",
            "1." + "0" * 100,
        ):
            with self.subTest(value=text[:12]):
                self.refused("STREAM_MAX_OFFSETS_PER_TRIGGER", text)

    def test_a_maximum_offset_count_that_is_a_whole_number_from_one_to_the_limit_is_kept_as_it_is(self) -> None:
        for text, expected in (("1", 1), ("50000", 50_000), ("2000.0", 2_000), ("2147483647", 2_147_483_647), ("00012", 12)):
            with self.subTest(value=text):
                settings = from_environment({**BASE, "STREAM_MAX_OFFSETS_PER_TRIGGER": text})
                self.assertEqual(expected, settings.max_offsets_per_trigger)

    def test_the_default_offset_count_is_kept_when_the_setting_is_not_set(self) -> None:
        self.assertEqual(50_000, from_environment(BASE).max_offsets_per_trigger)


if __name__ == "__main__":
    unittest.main()

"""The streaming job's startup ends with a fixed line and a fixed exit code for every setting or checkpoint that cannot be used, and shows no path or value.

Failure modes covered here:

- A checkpoint folder that cannot be listed (no read right) or made (a parent that is a file) escapes as a traceback that holds the path. It is the fixed
  checkpoint row (``stream_features_checkpoint_format``, exit 3).
- A Nessie or registry address with a port that is not a number, or is out of range, escapes as a ``ValueError`` that holds the port. It is the fixed
  settings row of the job (``stream_features_settings``), which names no address and no text, and exit 2.
- A number setting that is infinite, not a number, negative or beyond its range (``STREAM_LATE_LIMIT_SECONDS`` and the others) escapes as an ``OverflowError``
  or builds an impossible figure. It is the settings row of the job, which names no setting and no value, and exit 2.

Each case runs the real ``main`` with the real settings and the real checkpoint check, and asserts that the two streams hold no marker from the input.
"""

from __future__ import annotations

import io
import os
import tempfile
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from scripts import results
from scripts.stack.nessie import NessieClient
from spark.jobs import stream_features
from spark.streaming.checkpoint import EXIT_CODE

MARKER = "marker_value_x9"
# Every setting that cannot be used ends the job with its one row of the result table (``scripts/results.py``): the family row ``stream_features_settings``,
# exit 2. The row names no setting and no value.
SETTINGS = results.line("stream_features_settings")
NESSIE_ADDRESS = REGISTRY_ADDRESS = OFFSETS = SETTINGS
# A checkpoint that cannot be used: the job's checkpoint row, whose status is the checkpoint's exit code.
CHECKPOINT = results.line("stream_features_checkpoint_format")


def number_line(name: str, value: str) -> str:
    """The job's line for the bad ``value`` of the number setting ``name``: the settings row, whatever the setting."""
    return SETTINGS


class StartupRefusals(unittest.TestCase):
    def setUp(self) -> None:
        made = tempfile.TemporaryDirectory()
        self.addCleanup(made.cleanup)
        self.root = Path(made.name).resolve()
        self.checkpoint = self.root / f"ck_{MARKER}"

    def run_main(self, **changes: str) -> tuple[int, str, str]:
        environment = {
            "KAFKA_BOOTSTRAP": "kafka:9092",
            "REGISTRY_URL": "http://registry:8080/apis/registry/v3",
            "STREAM_CHECKPOINT_DIR": str(self.checkpoint),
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

    def assert_fixed(self, code: int, out: str, err: str, expected_code: int, expected_line: str) -> None:
        self.assertEqual((expected_code, "", expected_line), (code, out, err))
        for text in (out, err):
            self.assertNotIn(MARKER, text)
            self.assertNotIn(str(self.root), text)
            self.assertNotIn("Traceback", text)

    def test_a_checkpoint_folder_that_cannot_be_listed_is_the_fixed_refusal_and_names_no_path(self) -> None:
        self.checkpoint.mkdir()
        self.checkpoint.chmod(0)
        self.addCleanup(self.checkpoint.chmod, 0o700)
        code, out, err = self.run_main()
        self.assertEqual((EXIT_CODE, "", CHECKPOINT), (code, out, err))
        self.assertNotIn(MARKER, err)
        self.assertNotIn(str(self.root), err)

    def test_a_checkpoint_folder_that_cannot_be_made_is_the_fixed_refusal_and_names_no_path(self) -> None:
        (self.root / "file").write_text("x")
        self.checkpoint = self.root / "file" / f"ck_{MARKER}"
        code, out, err = self.run_main()
        self.assertEqual((EXIT_CODE, "", CHECKPOINT), (code, out, err))
        self.assertNotIn(MARKER, err)
        self.assertNotIn(str(self.root), err)

    def test_a_nessie_port_that_is_not_usable_is_the_settings_exit_and_shows_no_value(self) -> None:
        for port in (f"{MARKER}", "99999", "-1", "1_0", "80x"):
            with self.subTest(port=port):
                self.checkpoint = self.root / f"ck_{port}"
                self.assert_fixed(*self.run_main(NESSIE_URI=f"http://nessie.invalid:{port}/api/v2"), 2, NESSIE_ADDRESS)

    def test_a_registry_port_that_is_not_usable_is_the_settings_exit_and_shows_no_value(self) -> None:
        for port in (f"{MARKER}", "99999", "-1", "80x"):
            with self.subTest(port=port):
                self.checkpoint = self.root / f"ck_{port}"
                self.assert_fixed(*self.run_main(REGISTRY_URL=f"http://registry:{port}/apis/registry/v3"), 2, REGISTRY_ADDRESS)

    def test_an_address_that_urlsplit_refuses_is_the_settings_exit_and_shows_no_value(self) -> None:
        for host in ("[::1", f"[{MARKER}", f"nes\u2100{MARKER}"):
            for name, path in (("NESSIE_URI", "/api/v2"), ("REGISTRY_URL", "/apis/registry/v3")):
                with self.subTest(name=name, host=host):
                    self.checkpoint = self.root / f"ck_{name}"
                    line = NESSIE_ADDRESS if name == "NESSIE_URI" else REGISTRY_ADDRESS
                    self.assert_fixed(*self.run_main(**{name: f"http://{host}:80{path}"}), 2, line)

    def test_an_offsets_setting_with_a_fraction_or_below_one_is_the_settings_exit_and_shows_no_value(self) -> None:
        for value in ("0.5", "1.5", "0.9999999"):
            with self.subTest(value=value):
                self.checkpoint = self.root / f"ck_{value}"
                self.assert_fixed(*self.run_main(STREAM_MAX_OFFSETS_PER_TRIGGER=value), 2, OFFSETS)

    def test_a_cutoff_step_that_rounds_to_zero_is_the_settings_exit(self) -> None:
        self.assert_fixed(*self.run_main(STREAM_CUTOFF_STEP_SECONDS="1e-7"), 2, SETTINGS)

    def test_a_number_setting_that_is_not_finite_or_not_in_range_is_the_settings_exit_and_shows_no_value(self) -> None:
        names = (
            "STREAM_LATE_LIMIT_SECONDS",
            "STREAM_CUTOFF_STEP_SECONDS",
            "STREAM_TRIGGER_SECONDS",
            "STREAM_MAX_OFFSETS_PER_TRIGGER",
            "STREAM_MAX_SECONDS",
        )
        for name in names:
            for value in ("inf", "-inf", "nan", "1e400", "1e30", f"{MARKER}", "-1"):
                with self.subTest(name=name, value=value):
                    self.checkpoint = self.root / f"ck_{name}_{value}"
                    self.assert_fixed(*self.run_main(**{name: value}), 2, number_line(name, value))

    def test_an_offset_count_that_a_float_would_round_to_a_whole_number_is_the_settings_exit_and_leaves_no_checkpoint_marker(self) -> None:
        for value in ("1.0000000000000001", "0.99999999999999999", "2147483647.0000000001"):
            with self.subTest(value=value):
                self.checkpoint = self.root / f"ck_{len(value)}"
                self.assert_fixed(*self.run_main(STREAM_MAX_OFFSETS_PER_TRIGGER=value), 2, OFFSETS)
                self.assertFalse(self.checkpoint.exists())

    def test_a_late_limit_of_zero_and_an_ordinary_one_still_start(self) -> None:
        for value in ("0", "30", "86400"):
            with self.subTest(value=value):
                self.checkpoint = self.root / f"ck_{value}"
                with (
                    mock.patch.object(stream_features, "load_clinical"),
                    mock.patch.object(stream_features, "build_session", side_effect=KeyError("stop")),
                    mock.patch.dict("sys.modules", {"replay.service.wire_codec": mock.Mock()}),
                    self.assertRaises(KeyError),
                ):
                    self.run_main(STREAM_LATE_LIMIT_SECONDS=value)


if __name__ == "__main__":
    unittest.main()

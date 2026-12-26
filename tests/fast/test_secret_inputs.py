"""The inventory of the stack's secret inputs and the scanner that looks for a marker in every sink.

Every secret file the code can name must have a line in the inventory, so no input is added without a harmless-marker case. The scanner finds a marker in
the forms that a log, a rendered file or an API answer may hold: plain, percent-encoded, hexadecimal and Base64 at any byte offset.

The search also reads what each JSON string of a text means. Failures listed after the third review, before the code: the decoding grows with the square of the
text, so a short text with many escaped quotes takes seconds and far more memory than its size; and a text whose strings hold strings in strings makes the
decoding pass any bound, or it stops part way and passes as searched.
"""

from __future__ import annotations

import base64
import json
import os
import re
import tempfile
import time
import tracemalloc
import unittest
from dataclasses import replace
from pathlib import Path
from urllib.parse import quote

from tests.fast.secret_inputs import FORMS, INPUTS, NOT_SECRET, Marker, derived_files, make_marker, paths_under, scan_text, scan_tree

KEY_ID_FORM = re.compile(r"[A-Z0-9]{16,128}")
KEY_VALUE_FORM = re.compile(r"[A-Za-z0-9/+=]{20,128}")
UNLOCK_KEY_FORM = re.compile(r"[0-9a-f]{64}")


def nested(levels: int) -> str:
    """A JSON string that holds a JSON string that holds one, ``levels`` times, with each backslash written as ``\\u005c`` and each quote as ``\\u0022``, so
    each level holds two quotes of its own and has to be decoded before the next one can be read."""
    held = '"x\\u0026y"'
    for _ in range(levels):
        held = '"' + held.replace("\\", "\\u005c").replace('"', "\\u0022") + '"'
    return held


class DecodingIsBoundedTest(unittest.TestCase):
    def test_a_short_text_full_of_escaped_quotes_is_searched_in_linear_time_and_memory_and_still_finds_each_value(self) -> None:
        marker = Marker("canary", "synthetic-marker-with-&-in-value")
        text = '{"v": "' + '\\"a' * 9600 + '"}'
        self.assertTrue(28_000 < len(text) < 30_000, len(text))
        tracemalloc.start()
        try:
            started = time.perf_counter()
            hits = scan_text(text, [marker])
            elapsed = time.perf_counter() - started
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual([], hits)
        self.assertLess(elapsed, 0.5, f"{elapsed:.2f} s")
        self.assertLess(peak, 4 * 1024 * 1024, f"{peak / 1048576:.1f} MiB")
        # Controls: a value after a stray quote, and one held three strings deep, are still found.
        written = marker.value.replace("&", "\\u0026")
        deep = json.dumps(json.dumps(json.dumps({"password": marker.value}).replace("&", "\\u0026")))
        for label, hidden in (
            ("after a stray quote", f'said "no {{"password": "{written}"}}'),
            ("in two strings", f'" {written}" and "{written}"'),
            ("three strings deep", deep),
        ):
            with self.subTest(label):
                self.assertEqual(["canary"], [hit.label for hit in scan_text(hidden, [marker])])

    def test_a_text_whose_decoding_would_pass_its_bound_fails_visibly_and_never_passes_unread(self) -> None:
        text = nested(30)
        self.assertEqual(nested(29), json.loads(text))
        with self.assertRaisesRegex(Exception, "the search could not finish"):
            scan_text(text, [Marker("canary", make_marker("urlsafe").value)])


class MarkerTest(unittest.TestCase):
    def test_each_form_matches_the_check_of_the_entry_point_that_takes_it(self) -> None:
        for form, check in (("hex64", UNLOCK_KEY_FORM), ("aws_key_id", KEY_ID_FORM), ("aws_secret", KEY_VALUE_FORM)):
            with self.subTest(form=form):
                self.assertTrue(re.search(check, make_marker(form).value) is not None, "the marker is not in the form of its entry point")
        self.assertGreaterEqual(len(make_marker("urlsafe").value), 32)
        self.assertGreaterEqual(len(make_marker("plain").value), 16)

    def test_two_markers_of_one_form_differ_and_a_marker_is_never_a_key_the_provider_would_issue(self) -> None:
        for form in FORMS:
            with self.subTest(form=form):
                self.assertFalse(make_marker(form).value == make_marker(form).value, "two markers of one form are equal")
        self.assertFalse(make_marker("aws_key_id").value.startswith(("AKIA", "ASIA", "AIDA")))

    def test_an_unknown_form_is_refused(self) -> None:
        with self.assertRaises(ValueError):
            make_marker("base58")


class ScannerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.marker = Marker("marker secret", "sinkmark/value+with/specials=01234567")

    def forms(self) -> dict[str, str]:
        raw = self.marker.value.encode()
        return {
            "plain": f"password={self.marker.value} end",
            "percent": f"password={quote(self.marker.value, safe='')}&x=1",
            "percent lower": f"password={quote(self.marker.value, safe='').lower()}&x=1",
            "hex": f"digest {raw.hex()} end",
            "hex upper": f"digest {raw.hex().upper()} end",
            "base64": f"data: {base64.b64encode(raw).decode()}",
            "base64 url": f"data: {base64.urlsafe_b64encode(raw).decode()}",
            "json slash": f'{{"v": "{self.marker.value.replace("/", chr(92) + "/")}"}}',
        }

    def test_each_form_is_found_and_named(self) -> None:
        for name, text in self.forms().items():
            with self.subTest(form=name):
                hits = scan_text(text, [self.marker])
                self.assertEqual([self.marker.label], [hit.label for hit in hits], text)
                self.assertEqual(name.split()[0], hits[0].form)

    def test_base64_is_found_at_every_offset_inside_a_longer_value(self) -> None:
        raw = self.marker.value.encode()
        for offset in range(3):
            with self.subTest(offset=offset):
                encoded = base64.b64encode(b"x" * offset + raw + b"yz").decode()
                self.assertEqual(["base64"], [hit.form for hit in scan_text(encoded, [self.marker])])
                self.assertEqual(["base64"], [hit.form for hit in scan_text(encoded.replace("+", "-").replace("/", "_"), [self.marker])])

    def test_text_without_the_marker_is_clean_and_a_near_miss_is_clean(self) -> None:
        near = self.marker.value[:12] + "9" + self.marker.value[13:]
        for label, text in (
            ("empty", ""),
            ("plain words", "nothing here"),
            ("a near miss", f"x={near}"),
            ("a near miss in base64", base64.b64encode(near.encode()).decode()),
            ("a marker's first word", "sinkmark"),
        ):
            with self.subTest(label):
                self.assertEqual([], scan_text(text, [self.marker]))

    def test_bytes_are_scanned_like_text(self) -> None:
        self.assertEqual(["plain"], [hit.form for hit in scan_text(b"\x00\xffpassword=" + self.marker.value.encode(), [self.marker])])

    def test_several_markers_are_each_named(self) -> None:
        other = Marker("other", "second-marker-value-abcdef0123")
        hits = scan_text(f"{self.marker.value} {other.value}", [self.marker, other])
        self.assertEqual(["marker secret", "other"], sorted(hit.label for hit in hits))

    def test_an_empty_marker_is_refused_because_it_would_match_everything(self) -> None:
        with self.assertRaises(ValueError):
            scan_text("anything", [Marker("empty", "")])

    def test_a_short_marker_is_refused_because_it_would_match_by_chance(self) -> None:
        with self.assertRaises(ValueError):
            scan_text("anything", [Marker("short", "abc123")])

    def test_a_tree_is_scanned_in_every_file_and_the_allowed_files_are_skipped(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            (root / "own").mkdir()
            (root / "own" / "secret.file").write_text(self.marker.value)
            (root / "deep" / "er").mkdir(parents=True)
            (root / "deep" / "er" / "leak.log").write_text(f"line\n{self.marker.value}\n")
            (root / "binary.bin").write_bytes(b"\x00\x01" + self.marker.value.encode())
            (root / "clean.txt").write_text("nothing")
            hits = scan_tree(root, [self.marker], allowed={root / "own" / "secret.file"})
            self.assertEqual(["binary.bin", "deep/er/leak.log"], sorted(hit.path for hit in hits))

    @unittest.skipIf(os.geteuid() == 0, "root reads every folder")
    def test_a_folder_that_cannot_be_listed_ends_the_search_and_is_never_left_out(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            closed = Path(scratch) / "open" / "closed"
            closed.mkdir(parents=True)
            (closed / "leak.log").write_text(self.marker.value)
            closed.chmod(0o000)
            try:
                with self.assertRaises(PermissionError):
                    scan_tree(Path(scratch), [self.marker])
                with self.assertRaises(PermissionError):
                    paths_under(Path(scratch))
            finally:
                closed.chmod(0o700)
            self.assertEqual(["open", "open/closed", "open/closed/leak.log"], [path.relative_to(scratch).as_posix() for path in paths_under(Path(scratch))])
            with self.assertRaises(FileNotFoundError):
                paths_under(Path(scratch) / "absent")

    @unittest.skipIf(os.geteuid() == 0, "root reads every folder")
    def test_a_folder_whose_names_can_be_listed_and_whose_files_cannot_be_reached_ends_the_search(self) -> None:
        """A folder with mode 0400 gives its names and refuses every read below it, also the read of a file's type."""
        with tempfile.TemporaryDirectory() as scratch:
            closed = Path(scratch) / "open" / "closed"
            closed.mkdir(parents=True)
            (closed / "leak.log").write_text(self.marker.value)
            closed.chmod(0o400)
            try:
                for label, search in (("the files", lambda: scan_tree(Path(scratch), [self.marker])), ("the paths", lambda: paths_under(Path(scratch)))):
                    with self.subTest(label), self.assertRaises(PermissionError):
                        search()
            finally:
                closed.chmod(0o700)
            self.assertEqual(["open/closed/leak.log"], [hit.path for hit in scan_tree(Path(scratch), [self.marker])])

    def test_a_link_in_a_tree_is_not_followed(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, tempfile.TemporaryDirectory() as elsewhere:
            (Path(elsewhere) / "outside.txt").write_text(self.marker.value)
            (Path(scratch) / "link").symlink_to(Path(elsewhere) / "outside.txt")
            self.assertEqual([], scan_tree(Path(scratch), [self.marker]))


class InventoryTest(unittest.TestCase):
    def test_every_secret_file_the_code_names_has_one_line_in_the_inventory_or_a_reason_that_it_is_no_secret(self) -> None:
        unclaimed = []
        for path in derived_files():
            claims = [entry.name for entry in INPUTS if entry.claims(path)]
            reason = NOT_SECRET.get(path)
            if len(claims) + (1 if reason else 0) != 1:
                unclaimed.append(f"{path}: claimed by {claims}, no-secret reason {reason!r}")
        self.assertEqual([], unclaimed)

    def test_every_path_of_every_line_of_the_inventory_is_a_file_the_code_names(self) -> None:
        files = derived_files()
        stale = [f"{entry.name}: {path}" for entry in INPUTS for path in sorted(entry.paths()) if path not in files]
        self.assertEqual([], stale)
        self.assertEqual([], [path for path in NOT_SECRET if path not in files])

    def test_the_record_of_the_AIStor_step_is_named_by_its_file_and_not_by_its_mounted_folder(self) -> None:
        """A sweep of the host lists files, so an entry that names a folder leaves the file inside it to be taken for a secret."""
        self.assertIn("aistor_state/state", derived_files())
        self.assertNotIn("aistor_state", derived_files())
        self.assertIn("aistor_state/state", NOT_SECRET)

    def test_a_fictitious_path_added_to_a_valid_line_is_found_by_that_check(self) -> None:
        files = derived_files()
        valid = next(entry for entry in INPUTS if entry.name == "grafana_admin_password")
        widened = replace(valid, patterns=(*valid.patterns, "grafana/not_a_file"))
        self.assertEqual(["grafana/not_a_file"], sorted(path for path in widened.paths() if path not in files))

    def test_each_line_names_its_consumer_its_control_and_where_the_case_runs(self) -> None:
        names = [entry.name for entry in INPUTS]
        self.assertEqual(len(names), len(set(names)))
        for entry in INPUTS:
            with self.subTest(entry=entry.name):
                self.assertIn(entry.where, ("local", "host"))
                self.assertIn(entry.form, FORMS)
                self.assertTrue(entry.entry_point and entry.consumer and entry.control)

    def test_the_files_the_code_names_include_the_ones_this_slice_was_asked_to_list(self) -> None:
        files = derived_files()
        for expected in (
            ".env",
            "openbao/bootstrap.secret_id",
            "openbao/nessie.secret_id",
            "postgres/postgres.password",
            "postgres/airbyte.password",
            "grafana/admin.password",
            "airbyte/admin.password",
            "airbyte/storage_secret_access_key",
            "airbyte/secret_access_key",
            "airbyte_api/client_secret",
            "k3s/dagster.token",
            "workload_access/credentials.json",
        ):
            with self.subTest(file=expected):
                self.assertIn(expected, files)


if __name__ == "__main__":
    unittest.main()

"""A kept problems file lists one code of the result table for each problem kind found, each once, in one order, and no rule ID, path, count, finding
text or other value (owner, Dec 8 2026). Each case plants a marker in the value that the problem names; the kept file must equal its codes exactly.
"""

from __future__ import annotations

import dataclasses
import hashlib
import io
import json
import sys
import tarfile
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import operator_output, results
from scripts.evidence import export, verify
from scripts.evidence.manifest import archive_problems, build_manifest, kept_reasons, manifest_problems, readback_problems
from scripts.ingestion import track_list
from scripts.ingestion.notice import Problem, Refusal
from scripts.stack import k3s_limits, lifecycle
from scripts.stack.limits import Limits, load_limits
from tests.fast.test_bucket_lifecycle import answer, rule
from tests.fast.test_evidence_and_teardown import RUN

MARKER = "planted_marker_4719"


def codes(problems: list[Any]) -> list[str]:
    return [problem.code.value for problem in problems]


def kept_text(*names: str) -> str:
    return "".join(f"{name}\n" for name in names)


class Folder(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="kept_problems_"))).resolve()
        self.local = self.folder / "local"
        self.enterContext(mock.patch.object(operator_output, "LOCAL_FOLDER", self.local))


class Lifecycle(Folder):
    def infra(self, declared: bool) -> Path:
        infra = self.folder / "infra"
        infra.mkdir(exist_ok=True)
        text = f'resource "aws_s3_bucket_lifecycle_configuration" "{MARKER}" {{}}\n' if declared else "# nothing\n"
        (infra / f"{MARKER}.tf").write_text(text)
        return infra

    def kept(self, rules: list[dict[str, Any]], *, declared: bool = False) -> str:
        with mock.patch.object(lifecycle, "INFRA_FOLDER", self.infra(declared)):
            code, _, err = answer({"Rules": rules}, self.local)
        self.assertEqual((1, results.line("lifecycle_rule_expires")), (code, err))
        return (self.local / lifecycle.PROBLEMS_FILE).read_text()

    def test_each_kind_writes_its_code_once_and_in_one_order_and_no_value(self) -> None:
        expiring = rule(MARKER, {"Prefix": ""}, expiration={"Days": 30})
        unclear = rule(MARKER, {"Prefix": "landing/"}, expiration={"Days": 30}, status=MARKER)
        clear = rule("clear", {"Prefix": "landing/"}, expiration={"Days": 30})
        self.assertEqual(kept_text("lifecycle_bucket_rule_expires"), self.kept([expiring, expiring]))
        self.assertEqual(kept_text("lifecycle_status_not_exact"), self.kept([unclear]))
        self.assertEqual(kept_text("lifecycle_declared_rule_expires"), self.kept([clear], declared=True))
        every = kept_text("lifecycle_bucket_rule_expires", "lifecycle_declared_rule_expires", "lifecycle_status_not_exact")
        self.assertEqual(every, self.kept([unclear, expiring], declared=True))


class TrackList(Folder):
    PIN = track_list.PinnedTrackList("https://synthetic.invalid", 1, "b" * 64, 1, "e" * 64)

    def checked(self, text: str, pin: track_list.PinnedTrackList = PIN) -> tuple[int, str, str]:
        path = self.folder / "list.csv"
        path.write_text(text, newline="")
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(track_list, "pinned_track_list", return_value=pin), redirect_stdout(out), redirect_stderr(err):
            code = track_list.main(["check", "--file", str(path)])
        return code, out.getvalue(), err.getvalue()

    def test_each_kind_writes_its_code_and_no_value(self) -> None:
        row = f"caseid,tname,tid\n17,{MARKER},024\n"
        count, digest = track_list.rows_digest([["17", MARKER, "024"]])
        right = dataclasses.replace(self.PIN, rows=count, rows_sha256=digest)
        for text, pin, expected in (
            (f"{MARKER},tname,tid\n", self.PIN, ["track_list_header_differs"]),
            (f"caseid,tname,tid\n17,{MARKER}\n", self.PIN, ["track_list_row_fields_differ"]),
            (f'caseid,tname,tid\n17,"{MARKER}\n",024\n', self.PIN, ["track_list_row_has_break"]),
            (row, dataclasses.replace(right, rows=4719), ["track_list_row_count_differs"]),
            (row, dataclasses.replace(right, rows_sha256="c" * 64), ["track_list_digest_differs"]),
            (row, self.PIN, ["track_list_digest_differs"] if count == 1 else ["track_list_digest_differs", "track_list_row_count_differs"]),
        ):
            with self.subTest(expected=expected):
                code, out, err = self.checked(text, pin)
                self.assertEqual((1, "", results.line("track_list_rows_differ")), (code, out, err))
                self.assertEqual(kept_text(*expected), (self.local / track_list.PROBLEMS_FILE).read_text())

    def test_two_kinds_are_both_kept_in_one_order(self) -> None:
        pin = dataclasses.replace(self.PIN, rows=4719, rows_sha256="c" * 64)
        self.checked(f"caseid,tname,tid\n17,{MARKER},024\n", pin)
        self.assertEqual(kept_text("track_list_digest_differs", "track_list_row_count_differs"), (self.local / track_list.PROBLEMS_FILE).read_text())

    def test_a_file_that_equals_the_pin_says_so_and_ends_with_the_finished_row(self) -> None:
        count, digest = track_list.rows_digest([["17", "channel", "024"]])
        pin = dataclasses.replace(self.PIN, rows=count, rows_sha256=digest)
        code, out, err = self.checked("caseid,tname,tid\n17,channel,024\n", pin)
        self.assertEqual((0, "the file's rows equal the pinned row count and digest\n", results.line("exited_0")), (code, out, err))
        self.assertFalse((self.local / track_list.PROBLEMS_FILE).exists())


class K3sChart(Folder):
    def setUp(self) -> None:
        super().setUp()
        self.limits = load_limits()
        self.workload = next(name for name in k3s_limits.WORKLOADS if name in self.limits.services)

    def with_services(self, services: dict[str, Any]) -> Limits:
        return dataclasses.replace(self.limits, services=services)

    def test_the_limits_entries_name_each_kind(self) -> None:
        held = dict(self.limits.services)
        entry = held.pop(self.workload)
        self.assertEqual(["k3s_workload_without_limits"], codes(k3s_limits.entry_problems(self.with_services(held))))
        moved = {**held, self.workload: dataclasses.replace(entry, group="supporting")}
        self.assertEqual(["k3s_entry_wrong_place"], codes(k3s_limits.entry_problems(self.with_services(moved))))
        extra = {**held, self.workload: entry, MARKER: entry}
        self.assertEqual(["k3s_entry_without_workload"], codes(k3s_limits.entry_problems(self.with_services(extra))))

    def test_the_chart_and_the_values_name_each_kind(self) -> None:
        chart = {MARKER: {"enabled": True}}
        found = set(codes(k3s_limits.chart_problems(chart, {MARKER: {"enabled": True}}, self.limits)))
        self.assertEqual({"k3s_started_without_limits", "k3s_sized_not_started", "k3s_chart_setting_missing"}, found)
        self.assertIn("k3s_chart_workload_not_set", codes(k3s_limits.chart_problems(chart, {}, self.limits)))

    def test_the_tracked_values_name_each_kind(self) -> None:
        setting = next(item for item in k3s_limits.WORKLOADS.values() if item.shape != "limit_range")
        tracked: dict[str, Any] = {}
        node = tracked
        for part in setting.path:
            node = node.setdefault(part, {})
        node["memory"] = MARKER
        self.assertEqual({"k3s_typed_memory"}, set(codes(k3s_limits.typed_memory_problems(tracked))))
        self.assertEqual(["k3s_ingress_on"], codes(k3s_limits.exposure_problems({MARKER: {"ingress": {"enabled": True}}})))
        self.assertEqual(["k3s_service_exposed"], codes(k3s_limits.exposure_problems({MARKER: {"service": {"type": "NodePort"}}})))
        key = sorted(k3s_limits.EXPOSING_KEYS)[0]
        self.assertEqual(["k3s_port_published"], codes(k3s_limits.exposure_problems({MARKER: {key: True}})))
        self.assertEqual(["k3s_tracked_credential"], codes(k3s_limits.secret_value_problems({MARKER: {"password": MARKER}})))

    def test_the_command_keeps_the_codes_of_its_problems_once_in_one_order_and_no_text(self) -> None:
        problems = [
            Problem(Refusal.K3S_TYPED_MEMORY, f"{MARKER}: one"),
            Problem(Refusal.K3S_INGRESS_ON, MARKER),
            Problem(Refusal.K3S_TYPED_MEMORY, f"{MARKER}: two"),
        ]
        err = io.StringIO()
        with (
            mock.patch.object(sys, "argv", ["k3s_limits", "check-chart"]),
            mock.patch.object(sys, "stdin", io.StringIO("a: 1\n")),
            mock.patch.object(k3s_limits, "load_mapping", return_value={}),
            mock.patch.object(k3s_limits, "check_chart", return_value=problems),
            redirect_stderr(err),
        ):
            self.assertEqual(1, k3s_limits.main())
        self.assertEqual(results.line("k3s_limits_chart_differs"), err.getvalue())
        self.assertEqual(kept_text("k3s_ingress_on", "k3s_typed_memory"), (self.local / k3s_limits.CHART_PROBLEMS_FILE).read_text())


class Evidence(Folder):
    def setUp(self) -> None:
        super().setUp()
        self.run_folder = self.folder / "run"
        (self.run_folder / "export").mkdir(parents=True)
        (self.run_folder / "inventory.json").write_text("{}")
        self.pack(build_manifest(self.run_folder, RUN.run_id, RUN.commit))

    def pack(self, manifest: dict[str, Any], members: dict[str, bytes] | None = None) -> None:
        (self.run_folder / "export" / "manifest.json").write_text(json.dumps(manifest))
        held = members if members is not None else {item["path"]: (self.run_folder / item["path"]).read_bytes() for item in manifest["files"]}
        with tarfile.open(self.run_folder / "export" / "evidence.tar.gz", "w:gz") as archive:
            for name, data in held.items():
                info = tarfile.TarInfo(name)
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))

    def verified(self, sign: bool = True) -> list[str]:
        return codes(verify.verify_export(self.run_folder, RUN, lambda receipt: sign))

    def test_the_manifest_the_archive_and_the_readback_name_each_kind(self) -> None:
        listed = {"files": [{"path": f"../{MARKER}"}, {"path": "a.json"}, {"path": "a.json"}]}
        self.assertEqual(["manifest_path_form", "manifest_path_twice", "manifest_evidence_missing"], codes(manifest_problems(listed)))
        one = {"files": [{"path": "a.json"}]}
        self.assertEqual(["archive_member_repeated"], codes(archive_problems(one, ["a.json", "a.json"])))
        self.assertEqual(["archive_member_unlisted"], codes(archive_problems(one, ["a.json", MARKER])))
        self.assertEqual(["archive_file_missing"], codes(archive_problems(one, [])))
        manifest = {"files": [{"path": "inventory.json", "sha256": "0" * 64}, {"path": f"{MARKER}.json", "sha256": "0" * 64}]}
        self.assertEqual(["readback_hash_differs", "readback_file_missing"], codes(readback_problems(manifest, self.run_folder)))
        (self.run_folder / "acceptance").mkdir()
        (self.run_folder / "acceptance" / f"{MARKER}.json").write_text("{}")
        right = {"path": "inventory.json", "sha256": hashlib.sha256((self.run_folder / "inventory.json").read_bytes()).hexdigest()}
        self.assertEqual(["readback_file_unlisted"], codes(readback_problems({"files": [right]}, self.run_folder)))

    def test_the_verification_names_each_of_its_own_kinds(self) -> None:
        self.assertEqual(["export_receipt_unsigned"], self.verified(sign=False))
        (self.run_folder / "export" / "evidence.tar.gz").write_bytes(MARKER.encode())
        self.assertEqual(["export_archive_unreadable"], self.verified())
        manifest = build_manifest(self.run_folder, RUN.run_id, RUN.commit)
        self.pack({**manifest, "commit": MARKER})
        self.assertEqual(["export_manifest_other_run"], self.verified())
        self.pack(manifest)
        with tarfile.open(self.run_folder / "export" / "evidence.tar.gz", "w:gz") as archive:
            link = tarfile.TarInfo(MARKER)
            link.type, link.linkname = tarfile.SYMTYPE, "inventory.json"
            archive.addfile(link)
        self.assertIn("archive_member_not_file", self.verified())
        (self.run_folder / "export" / "manifest.json").write_text(MARKER)
        self.assertEqual(["export_manifest_unreadable"], self.verified())

    def test_a_kept_file_holds_the_codes_once_in_one_order_and_no_text(self) -> None:
        problems = [
            Problem(Refusal.READBACK_HASH_DIFFERS, f"differs: {MARKER}"),
            Problem(Refusal.ARCHIVE_FILE_MISSING, MARKER),
            Problem(Refusal.READBACK_HASH_DIFFERS, f"again: {MARKER}"),
        ]
        self.assertTrue(kept_reasons(self.run_folder, verify.PROBLEMS_FILE, problems))
        self.assertEqual(kept_text("archive_file_missing", "readback_hash_differs"), (self.run_folder / verify.PROBLEMS_FILE).read_text())

    def test_the_two_commands_keep_only_codes(self) -> None:
        listed = {"run_id": RUN.run_id, "commit": RUN.commit, "files": []}
        err = io.StringIO()
        with (
            mock.patch.object(export, "load_run", return_value=RUN),
            mock.patch.object(export, "ROOT", self.folder),
            mock.patch.object(export, "build_manifest", return_value=listed),
            mock.patch.object(sys, "argv", ["export"]),
            redirect_stderr(err),
        ):
            self.assertEqual(1, export.main())
        self.assertEqual(results.line("export_refused"), err.getvalue())
        self.assertEqual(kept_text("manifest_evidence_missing"), (self.folder / "runs" / RUN.run_id / export.PROBLEMS_FILE).read_text())


if __name__ == "__main__":
    unittest.main()

"""A reply is bound to what the run asked for, before the run saves it, takes it as a pass or takes it as its right to delete.

The runners stay untracked, so each test of a runner skips when the runner is not on this machine. Nessie, Kafka, Docker and Spark are stand-ins, and every
case number outside a run is a synthetic marker.

Failure modes covered here:

- A manifest with a planned occurrence held another case, another text or another ID in an event's payload, passed the check and was saved.
- A reference that Nessie listed was named in the record although the lookup of that name answered with ``main``, and a saved inventory held the name that
  the answer gave and not the one that was asked for.
- A lake reply with ``"warning_eligible": "false"`` was reconciled against a batch value of ``True`` and the run saved a pass.
- A plant reply and a stream with one of the four planted keys passed all the late-event and isolation assertions.
- The catalog proof job said that it created its branch after Nessie answered with another name and type.
- A creation of the private trunk or of a tag that never reached Nessie left an earlier reference of the same name and head to be deleted.
- A start of a detached container whose output named another container, a deployed one too, made that container the run's to wait on and remove.
- A free text that the registry, Trino, Nessie or Docker replied (a rule, a version, an error name, a schema, a table, a branch entry, a bound address) was
  quoted in an observation of a development run, which no shared scan reads.
"""

from __future__ import annotations

import contextlib
import copy
import dataclasses
import io
import json
import os
import tempfile
import unittest
from collections.abc import Callable
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from replay.events.manifest import Manifest, build_manifest
from replay.events.payload import payload_digest
from scripts import results
from scripts.process import CompletedProcess
from scripts.stack.nessie import NessieClient, NessieError, Reference
from spark.jobs import catalog_proof as catalog_job
from tests.e2e.run_record import Record
from tests.fast import proven_gate, run_minimal, run_registry
from tests.fast.replay_support import RUN_ID, boundary_recordings, boundary_schedule
from tests.fast.runner_import import import_runner

OUTSIDE = 7777
LEAK = "held-out-7777"
HASH_A, HASH_B = "a" * 64, "b" * 64
RUN_HEX = "0123abcd"


def stream_record(module: Any, slug: str = "stream_features") -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="test", slug=slug, rerun="none", sources=(Path(module.__file__),), gated=getattr(module, "GATED_CHECKS", None))


def reply_of(document: object) -> tuple[int, bytes]:
    return 200, json.dumps(document).encode()


class Wire(NessieClient):
    """The real client over a stand-in wire: ``answers`` gives, for each method, the reply or the error of the next call."""

    def __init__(self, **answers: Any) -> None:
        super().__init__("http://127.0.0.1:19120/api/v2", 5.0)
        self.answers = answers
        self.sent: list[tuple[str, str]] = []

    def send(self, method: str, target: str, payload: bytes | None) -> tuple[int, bytes]:
        self.sent.append((method, target))
        answer = self.answers[method]
        found = answer(target) if callable(answer) else answer
        if isinstance(found, BaseException):
            raise found
        status, body = found
        return status, body


def reference_reply(kind: str, name: str, hash_value: str = HASH_A) -> tuple[int, bytes]:
    return reply_of({"reference": {"type": kind, "name": name, "hash": hash_value}})


class BoundReferenceReplies(unittest.TestCase):
    def test_a_reference_answer_for_another_name_is_refused_and_quotes_nothing_of_it(self) -> None:
        client = Wire(GET=reference_reply("BRANCH", LEAK))
        with self.assertRaises(NessieError) as raised:
            client.reference("asked")
        self.assertNotIn(LEAK, str(raised.exception))
        self.assertIsNone(raised.exception.status)
        self.assertEqual("asked", Wire(GET=reference_reply("BRANCH", "asked")).reference("asked").name)

    def test_a_creation_answer_for_another_name_or_type_is_refused(self) -> None:
        source = Reference("BRANCH", "main", HASH_A)
        for kind, name in (("TAG", "asked"), ("BRANCH", LEAK), ("TAG", LEAK)):
            with self.subTest(kind=kind, name=name):
                with self.assertRaises(NessieError) as raised:
                    Wire(POST=reference_reply(kind, name)).create_reference("BRANCH", "asked", source)
                self.assertNotIn(LEAK, str(raised.exception))
                self.assertIsNone(raised.exception.status)
        self.assertEqual("asked", Wire(POST=reference_reply("BRANCH", "asked")).create_reference("BRANCH", "asked", source).name)

    def test_a_commit_answer_for_another_branch_is_refused(self) -> None:
        answered = reply_of({"targetBranch": {"type": "BRANCH", "name": "main", "hash": HASH_B}})
        with self.assertRaises(NessieError):
            Wire(POST=answered).commit("asked", HASH_A, "seed", [])
        self.assertEqual(
            HASH_B, Wire(POST=reply_of({"targetBranch": {"type": "BRANCH", "name": "asked", "hash": HASH_B}})).commit("asked", HASH_A, "s", []).hash
        )


def written_table(calls: list[str]) -> dict[str, Any]:
    """The write of the proof job, which a planted job reaches only after its creation answer was taken."""
    calls.append("write")
    return {}


class CatalogJobMarker(unittest.TestCase):
    def run_job(self, created: tuple[int, bytes]) -> tuple[int, str, list[str]]:
        written: list[str] = []
        wire = Wire(
            GET=lambda target: reply_of({"defaultBranch": "main"}) if target.endswith("/config") else reference_reply("BRANCH", "main"),
            POST=created,
        )
        errors = io.StringIO()
        with (
            mock.patch.object(catalog_job, "NessieClient", lambda *_a, **_k: wire),
            mock.patch.object(catalog_job, "start_deadline", lambda *_: None),
            mock.patch.object(catalog_job, "write_table", lambda *_: written_table(written)),
            mock.patch.dict(os.environ, {"NESSIE_URI": "http://127.0.0.1:19120/api/v2"}),
            contextlib.redirect_stderr(errors),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            try:
                # The planned failure ends a job that went on past its creation, after its write, so no reply of the write is needed.
                code = catalog_job.main(["--branch", "proof_x1", "--fail-after-write"])
            except catalog_job.PlannedFailure:
                code = 3
        return code, errors.getvalue(), written

    def test_the_job_says_that_it_created_its_branch_only_for_an_answer_with_that_name_and_type(self) -> None:
        marker = results.line("catalog_proof_branch_created")
        for kind, name in (("TAG", "proof_x1"), ("BRANCH", "other"), ("TAG", LEAK)):
            with self.subTest(kind=kind, name=name):
                code, errors, written = self.run_job(reference_reply(kind, name))
                self.assertEqual((1, False, []), (code, marker in errors, written), errors)
                self.assertNotIn(LEAK, errors)
        code, errors, written = self.run_job(reference_reply("BRANCH", "proof_x1"))
        self.assertEqual((3, True, ["write"]), (code, marker in errors, written), errors)


def catalog_proof_of(case: unittest.TestCase, module: Any, nessie: Any, trunk: str = "main", stack: Any = None, trino: Any = None) -> Any:
    """A catalog proof with a registry of its own, whose names hold the registry's token ``0a1b2c3d``."""
    folder = Path(case.enterContext(tempfile.TemporaryDirectory(prefix="bound_proof_")))
    registry = run_registry.Registry(folder, "0a1b2c3d")
    record = run_minimal.MinimalRecord(
        feature="t", slug="catalog_proof", rerun="none", sources=(Path(module.__file__),), gated=getattr(module, "GATED_CHECKS", None)
    )
    record.bind(registry)
    return module.Proof(stack or SimpleNamespace(), nessie, trino or SimpleNamespace(), record, registry, trunk, "pin.env")


class CatalogRunnerAuthority(unittest.TestCase):
    """The head that lets the cleanup delete a reference is kept only after a creation answer that names that reference. Round 18 (rule G2): the version of
    a probe write is no longer read from what the write printed, so rule S8 for it holds the gate's own reads of the bucket, in
    ``tests/fast/test_proven_gate_effects.py`` (``test_g2_the_reads_of_a_probe_write_count_only_as_whole_replies``)."""

    TRUNK = "proof_trunk_0a1b2c3d"
    TAG = "proof_tag_0a1b2c3d"
    BRANCH = "proof_0a1b2c3d"

    def setUp(self) -> None:
        self.module = import_runner("catalog_proof")

    def previous_run(self, created: Any) -> Wire:
        """A Nessie where an earlier run's trunk of the same name stands at the head of ``main``."""
        return Wire(
            GET=lambda target: reply_of({"noAncestorHash": "0" * 64}) if target.endswith("/config") else reference_reply("BRANCH", target.rsplit("/", 1)[1]),
            POST=created,
        )

    def held(self, proof: Any, name: str) -> str | None:
        found: str | None = proof.registry.hash_of(proof.entries_by_name[name])
        return found

    def test_a_connection_failure_before_the_trunk_is_made_gives_no_right_to_delete_it(self) -> None:
        for answer in (ConnectionRefusedError(), reference_reply("BRANCH", "main"), reference_reply("TAG", self.TRUNK)):
            with self.subTest(answer=answer):
                proof = catalog_proof_of(self, self.module, self.previous_run(answer), self.TRUNK)
                with self.assertRaises(NessieError):
                    self.module.start_private_trunk(proof)
                self.assertIsNone(self.held(proof, self.TRUNK))

    def test_a_trunk_that_the_answer_confirms_is_the_runs_at_that_head(self) -> None:
        proof = catalog_proof_of(self, self.module, self.previous_run(reference_reply("BRANCH", self.TRUNK)), self.TRUNK)
        self.module.start_private_trunk(proof)
        self.assertEqual(HASH_A, self.held(proof, self.TRUNK))

    def test_a_tag_whose_creation_gives_no_confirming_answer_is_never_the_runs_to_delete(self) -> None:
        for answer in (ConnectionRefusedError(), reference_reply("BRANCH", "main")):
            with self.subTest(answer=answer):
                # The merge moves the trunk to its answered hash, so that the one read after it confirms it (``proven_gate.merge``).
                heads: dict[str, str] = {}
                nessie = SimpleNamespace(
                    reference=lambda name, heads=heads: Reference("BRANCH", name, heads.get(name, HASH_A)),
                    merge=lambda _source, target, *_a, heads=heads, **_k: heads.setdefault(target, HASH_B),
                    create_tag=Wire(GET=reference_reply("BRANCH", "main"), POST=answer).create_tag,
                    entries=lambda _name: [],
                )
                proof = catalog_proof_of(self, self.module, nessie)
                claim = proven_gate.Proven(proven_gate.State.CLAIMED, self.BRANCH, HASH_A, {"branch_hash": HASH_A, "snapshot_id": 1})
                with self.assertRaises(NessieError):
                    proof.merge_and_tag(proven_gate.held(nessie, proof.registry, claim))
                self.assertIsNone(self.held(proof, self.TAG))

    def test_a_job_that_a_signal_ended_after_its_created_line_leaves_its_branch_unresolved(self) -> None:
        # A signal exit, or an SSH exit 255, is no answer of the job: its created line and a branch that Nessie now shows do not make the branch the run's.
        created = results.line("catalog_proof_branch_created")
        for code in (-15, -9, -2, 255):
            with self.subTest(code=code):
                stack = SimpleNamespace(job=lambda *_a, code=code: (code, "", created, 1.0))
                proof = catalog_proof_of(self, self.module, SimpleNamespace(reference=lambda name: Reference("BRANCH", name, HASH_A)), stack=stack)
                proof.free = lambda _name: True
                proof.launch(self.BRANCH, 3)
                self.assertIsNone(self.held(proof, self.BRANCH))
                self.assertEqual([self.BRANCH], [entry.name for entry in proof.registry.unresolved()])

    def test_a_created_line_in_an_error_output_that_was_cut_or_says_it_twice_leaves_the_branch_unresolved(self) -> None:
        # Fix round 9, rule S8: an error output with a cut last line (a conflict line too) or a second created line is no proved read, so no head is kept.
        created = results.line("catalog_proof_branch_created")
        conflict = results.line(self.module.CONFLICT_ROW).removesuffix("\n")
        for code, err in ((1, created + conflict), (1, created + "Trace"), (0, created + conflict), (1, created + created)):
            with self.subTest(code=code, err=err):
                stack = SimpleNamespace(job=lambda *_a, code=code, err=err: (code, "", err, 1.0))
                proof = catalog_proof_of(self, self.module, SimpleNamespace(reference=lambda name: Reference("BRANCH", name, HASH_A)), stack=stack)
                proof.free = lambda _name: True
                proof.launch(self.BRANCH, 3)
                self.assertIsNone(self.held(proof, self.BRANCH))
                self.assertEqual([self.BRANCH], [entry.name for entry in proof.registry.unresolved()])

    def test_a_job_that_exited_after_its_created_line_keeps_the_head_it_read(self) -> None:
        created = results.line("catalog_proof_branch_created") + results.line("exited_1")
        stack = SimpleNamespace(job=lambda *_a: (1, "", created, 1.0))
        proof = catalog_proof_of(self, self.module, SimpleNamespace(reference=lambda name: Reference("BRANCH", name, HASH_A)), stack=stack)
        proof.free = lambda _name: True
        proof.launch(self.BRANCH, 3)
        self.assertEqual(HASH_A, self.held(proof, self.BRANCH))

    def test_a_head_is_not_kept_from_a_read_that_shows_a_tag(self) -> None:
        proof = catalog_proof_of(self, self.module, SimpleNamespace(reference=lambda name: Reference("TAG", name, HASH_A)))
        entry = proof.claim("branch", self.BRANCH)
        settled = proven_gate.held(proof.nessie, proof.registry, proven_gate.Proven(proven_gate.State.CLAIMED, self.BRANCH))
        self.assertFalse(proven_gate.own(proof.registry, entry, settled))
        self.assertIsNone(self.held(proof, self.BRANCH))


class BronzeAndStreamingAuthority(unittest.TestCase):
    def test_a_bronze_branch_whose_creation_never_reached_nessie_is_not_deleted_at_the_head_of_an_earlier_one(self) -> None:
        module = import_runner("bronze_host")
        deleted: list[str] = []

        def refused(*_: object) -> Reference:
            raise NessieError("the call failed")

        run = object.__new__(module.HostRun)
        run.nessie = SimpleNamespace(
            reference=lambda name: Reference("BRANCH", name, HASH_A), create_reference=refused, delete_reference=lambda name, *_: deleted.append(name)
        )
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="bound_host_")))
        run.registry, run.entries, run.free = run_registry.Registry(folder, "ab12cd"), {}, set()
        run.stack = SimpleNamespace(registry=run.registry)
        with self.assertRaises(NessieError):
            run.make("p5h_ab12cd_a", "main")
        run.containers_confirmed = lambda: True
        self.assertEqual((False, []), (module.delete_branches(run), deleted))

    def test_a_stream_tag_is_the_runs_only_after_an_answer_that_names_it(self) -> None:
        module = import_runner("stream_features")
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="tag_"))), "0123abcd")
        stack = SimpleNamespace(token=RUN_HEX, registry=registry, references={}, record=stream_record(module), lake=None)
        lake = {name: {"rows": [1], "snapshots": [1]} for name in module.LAKE_TABLES}
        nessie = Wire(GET=lambda target: reference_reply("BRANCH", target.rsplit("/", 1)[1]), POST=reference_reply("TAG", "another"))
        with self.assertRaises(module.Blocked):
            module.tag_run(stack, nessie, "stream_control_0123abcd", lake)
        (entry,) = registry.entries("tag")
        self.assertEqual(("stream_features_0123abcd", None), (entry.name, registry.hash_of(entry)))


class ListedNames(unittest.TestCase):
    """A name that a listing or an answer gives is saved only when it is the one that was asked for."""


class SavedState(unittest.TestCase):
    """The replay's saved state is read only with each field of its exact JSON type, because its reader takes the text "false" as true."""

    def test_a_saved_state_with_a_field_of_another_type_is_refused(self) -> None:
        module = import_runner("stack_replay")
        state = module.RunState("a" * 64, {0: module.RoomPosition(1, 2)}, finished=False)
        document = json.loads(state.to_json())
        self.assertFalse(module.run_state_of(json.dumps(document)).finished)
        for name, value in (("finished", "false"), ("finished", 1), ("schedule_sha256", LEAK), ("admissions", {"908.0": "1"})):
            with self.subTest(name=name, value=value), self.assertRaises(module.Blocked) as raised:
                module.run_state_of(json.dumps({**document, name: value}))
            self.assertNotIn(LEAK, str(raised.exception))


class ManifestPayloads(unittest.TestCase):
    """The nested payloads of a manifest are bound to the case of their occurrence and to the closed form of their kind."""

    DOCUMENT = {"run_id": RUN_ID, "rooms": 2, "cases": [9001, 9002]}

    def setUp(self) -> None:
        self.module = import_runner("stack_replay")
        self.manifest = build_manifest(boundary_schedule(), boundary_recordings())

    def first(self, kind: str) -> Any:
        return next(event for _, event in sorted(self.manifest.events.items()) if event.kind == kind)

    def planted(self, event: Any, **changes: Any) -> Manifest:
        changed = dataclasses.replace(event, **changes)
        events = {key: value for key, value in self.manifest.events.items() if key != event.event_id}
        return dataclasses.replace(self.manifest, events={**events, changed.event_id: changed})

    def with_payload(self, event: Any, change: dict[str, Any]) -> Manifest:
        """The event with its payload changed, and the digest of the changed payload, as a job that made the payload itself would give it."""
        payload = {**copy.deepcopy(event.payload), **change}
        return self.planted(event, payload=payload, payload_sha256=payload_digest(payload))

    def test_the_manifest_that_the_project_builds_passes(self) -> None:
        self.assertTrue({"string", "numeric", "waveform", "case_end"} <= {event.kind for event in self.manifest.events.values()})
        self.assertTrue(self.module.manifest_of_the_run(self.manifest, self.DOCUMENT))

    def test_a_payload_under_a_planned_occurrence_that_is_not_the_admitted_cases_own_is_refused(self) -> None:
        string, marker, numeric = self.first("string"), self.first("case_end"), self.first("numeric")
        cases = {
            "a string of another case": self.with_payload(string, {"case_id": OUTSIDE}),
            "a case number as text": self.with_payload(string, {"case_id": str(string.payload["case_id"])}),
            "a source of another case": self.with_payload(string, {"source_id": f"{OUTSIDE}/{string.payload['track']}/0"}),
            "a source with a free part": self.with_payload(string, {"source_id": f"{string.payload['source_id']} {LEAK}"}),
            "a key more": self.with_payload(string, {"held": OUTSIDE}),
            "a key more in a marker": self.with_payload(marker, {"held": OUTSIDE}),
            "a marker of another case": self.with_payload(marker, {"case_id": OUTSIDE}),
            "another marker word": self.with_payload(marker, {"marker": LEAK}),
            "another run": self.with_payload(string, {"run_id": LEAK}),
            "another room": self.with_payload(string, {"room": OUTSIDE}),
            "another occurrence": self.with_payload(string, {"occurrence_id": f"{OUTSIDE}.0"}),
            "another event": self.with_payload(string, {"event_id": LEAK}),
            "another replay time": self.with_payload(string, {"replay_time_us": OUTSIDE}),
            "a text that is no text": self.with_payload(string, {"text": OUTSIDE}),
            "a digest of another payload": self.planted(string, payload={**string.payload, "text": LEAK}),
            "a payload of a reading": self.planted(numeric, payload={"case_id": OUTSIDE}),
            "a free digest": self.planted(numeric, payload_sha256=LEAK),
            "a free room": self.planted(numeric, room=OUTSIDE),
            "a free ID": self.planted(numeric, event_id=f"{numeric.event_id}|{LEAK}"),
            "a free track": self.planted(numeric, event_id="|".join([*numeric.event_id.split("|")[:3], f"held {LEAK}", "0", "0"])),
            "a free schedule digest": dataclasses.replace(self.manifest, schedule_sha256=LEAK),
        }
        for name, manifest in cases.items():
            with self.subTest(name):
                self.assertFalse(self.module.manifest_of_the_run(manifest, self.DOCUMENT))


def result(document: object) -> CompletedProcess[str]:
    return CompletedProcess([], 0, "RESULT " + (document if isinstance(document, str) else json.dumps(document)) + "\n", "")


OCCURRENCE = "908.0"


def lake_document() -> dict[str, Any]:
    feature = {
        "feature_id": "f1",
        "run_id": "stream_0a1b2c3d",
        "room": 0,
        "occurrence_id": OCCURRENCE,
        "case_id": 908,
        "feature_version": "v1",
        "cutoff_case_time_us": 60_000_000,
        "cutoff_replay_time_us": 60_000_000,
        "is_final": False,
        "warning_eligible": True,
        "eligibility_reasons": [],
        "features_sha256": HASH_A,
        "hr_valid_count": 30,
        "hr_min": 60.0,
    }
    decision = {
        "decision_id": "d1",
        "event_id": "e1",
        "run_id": "stream_0a1b2c3d",
        "room": 0,
        "occurrence_id": OCCURRENCE,
        "kind": "numeric",
        "track": "Solar8000/HR",
        "case_time_us": 1,
        "replay_time_us": 2,
        "watermark_us": 3,
        "lateness_us": 4,
        "decision": "too_late",
        "kafka_partition": 0,
        "kafka_offset": 5,
    }
    ledger = {
        "ledger_id": "l1",
        "run_id": "stream_0a1b2c3d",
        "room": 0,
        "occurrence_id": OCCURRENCE,
        "case_id": 908,
        "counts_json": '{"final_seen": true, "on_time": 3}',
    }
    tables = {"features": [feature], "decisions": [decision], "ledgers": [ledger], "errors": []}
    return {"branch": "b", **{name: {"rows": rows, "snapshots": [1] if rows else []} for name, rows in tables.items()}}


class LakeTypes(unittest.TestCase):
    def setUp(self) -> None:
        self.module = import_runner("stream_features")

    def read(self, document: object) -> Any:
        stack = object.__new__(self.module.StreamStack)
        stack.admitted = frozenset({908})
        stack.compose = stack.one_off = lambda *_a, **_k: result(document)
        return stack.lake("b")

    def changed(self, table: str, name: str, value: object) -> dict[str, Any]:
        document = lake_document()
        document[table]["rows"][0][name] = value
        return document

    def test_the_lake_reply_of_the_probe_is_read(self) -> None:
        self.assertEqual(True, self.read(lake_document())["features"]["rows"][0]["warning_eligible"])
        absent = {**lake_document(), "errors": {"rows": None, "snapshots": [], "error": "AnalysisException"}}
        self.assertIsNone(self.read(absent)["errors"]["rows"])

    def test_a_lake_field_of_another_json_type_is_refused(self) -> None:
        cases = [
            ("features", "warning_eligible", "false"),
            ("features", "warning_eligible", 1),
            ("features", "is_final", 0),
            ("features", "room", False),
            ("features", "case_id", 908.0),
            ("features", "cutoff_case_time_us", "60000000"),
            ("features", "eligibility_reasons", None),
            ("features", "hr_valid_count", 30.0),
            ("features", "hr_min", "60"),
            ("decisions", "lateness_us", "4"),
            ("ledgers", "counts_json", '{"on_time": "3"}'),
        ]
        for table, name, value in cases:
            with self.subTest(table=table, name=name, value=value), self.assertRaises(self.module.Blocked):
                self.read(self.changed(table, name, value))

    def test_a_lake_reply_with_a_key_more_a_key_less_a_key_twice_or_another_branch_is_refused(self) -> None:
        more = self.changed("features", "held", OUTSIDE)
        less = lake_document()
        del less["features"]["rows"][0]["warning_eligible"]
        twice = json.dumps(lake_document()).replace('"warning_eligible": true', '"warning_eligible": "false", "warning_eligible": true')
        for name, document in (("more", more), ("less", less), ("twice", twice), ("branch", {**lake_document(), "branch": "other"})):
            with self.subTest(name), self.assertRaises(self.module.Blocked):
                self.read(document)

    def test_the_comparator_takes_no_other_value_for_the_eligibility_of_the_batch(self) -> None:
        lake = self.changed("features", "warning_eligible", "false")
        batch = {(OCCURRENCE, 60_000_000): self.module.BatchRow(HASH_A, True, ())}
        self.assertTrue(self.module.batch_problems(lake, batch))
        self.assertEqual([], self.module.batch_problems(lake_document(), batch))

    def test_a_ready_message_field_of_another_json_type_is_refused(self) -> None:
        payload = {
            "feature_id": "f1",
            "run_id": "stream_0a1b2c3d",
            "room": 0,
            "occurrence_id": OCCURRENCE,
            "case_id": 908,
            "feature_version": "v1",
            "cutoff_case_time_us": 60_000_000,
            "cutoff_replay_time_us": 60_000_000,
            "is_final": False,
        }
        message = {"partition": 0, "offset": 0, "content_id": 5, "record": "FeatureReady", "payload": payload}

        def read(found: dict[str, Any]) -> Any:
            stack = object.__new__(self.module.StreamStack)
            stack.admitted = frozenset({908})
            stack.compose = stack.one_off = lambda *_a, **_k: result([found])
            return stack.ready_messages("topic")

        self.assertEqual(1, len(read(message)))
        for changed in ({**message, "content_id": "5"}, {**message, "payload": {**payload, "is_final": 0}}, {**message, "payload": {**payload, "room": False}}):
            with self.subTest(changed=changed), self.assertRaises(self.module.Blocked):
                read(changed)


RUN_ONE, RUN_TWO, TOPIC = "stream_0a1b2c3d", "stream_1a1b2c3d", "replay_events"
SECOND = 1_000_000


def plant_reply(first: str = RUN_ONE, second: str = RUN_TWO, topic: str = TOPIC) -> dict[str, Any]:
    """The four keys that the late-event probe plants, written here from the case's description: three rooms of two runs, 9101.0 used three times."""
    keys = [
        (first, 0, "9101.0", 9101, 1_000, 60.0, True),
        (first, 0, "9102.1", 9102, 1_310, 150.0, False),
        (first, 2, "9101.0", 9101, 1_005, 210.0, False),
        (second, 0, "9101.0", 9101, 1_009, 270.0, False),
    ]
    return {
        "run_id": first,
        "sent": 12,
        "topic": topic,
        "late_event_id": f"{first}|0|9101.0|Solar8000/HR|100500000|0",
        "very_late_event_id": f"{first}|0|9101.0|Solar8000/HR|50500000|0",
        "keys": [
            {
                "run_id": run,
                "room": room,
                "occurrence_id": occurrence,
                "case_id": case,
                "start_us": start * SECOND,
                "opend_us": 260 * SECOND,
                "base": base,
                "late": late,
            }
            for run, room, occurrence, case, start, base, late in keys
        ],
    }


class DetachedContainers(unittest.TestCase):
    """A detached start gives its container a name of the run, recorded before the start, and nothing that ``compose run --detach`` prints becomes a name."""

    FOREIGN = "surgical_risk-kafka-1"

    def stack(self, kind: Any) -> tuple[Any, list[tuple[str, ...]]]:
        stack = object.__new__(kind)
        stack.project, stack.containers, stack.one_offs, stack.shared = "p8-host-0123abcd-5d7bc46b", {}, 0, []
        stack.registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="detached_"))), "0123abcd")
        sent: list[tuple[str, ...]] = []

        def docker(*words: str, **_: Any) -> CompletedProcess[str]:
            # The claim's reads by the shared rule (``run_registry.name_free``): no container of the name is there.
            if words[:2] == ("container", "inspect"):
                return CompletedProcess([], 1, "", "Error: No such container: synthetic\n")
            if words[0] == "ps":
                return CompletedProcess([], 0, "", "")
            sent.append(words)
            return CompletedProcess([], 0, f"{self.FOREIGN}\n", "")

        def apart(words: list[str]) -> tuple[int, str, str]:
            answer = docker(*words)
            return answer.returncode, answer.stdout, answer.stderr

        stack.docker = docker
        stack.engine_apart = apart
        stack.compose_words = lambda *_files, **_flags: ["compose"]
        return stack, sent

    def test_a_detached_start_names_a_container_of_the_run_and_takes_nothing_from_the_output(self) -> None:
        module, host = import_runner("stream_features"), import_runner("stream_host")
        starts: dict[str, Callable[[Any], str]] = {
            "the stream job": lambda stack: stack.start_detached("stream"),
            "the detached replay": lambda stack: stack.start_replay_detached(SimpleNamespace(record_name="r.json")),
        }
        for name, start in starts.items():
            with self.subTest(start=name):
                stack, sent = self.stack(host.HostStack if "replay" in name else module.StreamStack)
                found = start(stack)
                (entry,) = stack.registry.entries("container")
                self.assertEqual((entry.name, entry.name), (found, sent[0][sent[0].index("--name") + 1]))
                self.assertNotEqual(self.FOREIGN, found)
                self.assertIn(stack.registry.run, found)


class RepliedTexts(unittest.TestCase):
    """An observation holds a flag about a free text that a service replied, never the text."""

    def clean(self, record: Record) -> None:
        self.assertTrue(record.observations)
        self.assertNotIn(LEAK, json.dumps(dataclasses.asdict(record), default=str))

    def test_the_registry_s_rule_versions_and_error_names_are_flags(self) -> None:
        module = import_runner("stack_replay")
        refusal = module.RegistryRefused("refused", status=400, name=LEAK)

        def new_version(_group: str, _artifact: str, version: str, _schema: str) -> Any:
            if version == "3":
                raise refusal
            return SimpleNamespace(version=LEAK)

        client = SimpleNamespace(
            register=lambda *_: None,
            new_version=new_version,
            request=lambda *_: (200, {"count": LEAK}),
            artifact_path=lambda *_: "/p",
            global_rule=lambda: LEAK,
            schema_by_content_id=lambda _: "{}",
        )
        stack = SimpleNamespace(
            replay=lambda *_: CompletedProcess([], 1, "", ""),
            run_dir=Path(self.enterContext(tempfile.TemporaryDirectory())),
            token=RUN_HEX,
        )
        record = stream_record(module, "stack_replay")
        plans = SimpleNamespace(control_cases=(908,))
        with mock.patch.object(module, "FORMATS", {}), contextlib.suppress(KeyError):
            module.registered_formats(stack, record, client, plans)
        self.clean(record)

    def test_a_lifecycle_version_is_a_flag(self) -> None:
        module = import_runner("stream_features")
        record = stream_record(module)
        latest = SimpleNamespace(version=LEAK, content_id=LEAK)
        module.upgraded_lifecycle(record, SimpleNamespace(latest=lambda *_: latest), 1, {"case_lifecycle": 2})
        self.clean(record)

    def test_trino_s_schemas_tables_and_error_names_and_docker_s_addresses_are_flags(self) -> None:
        module = import_runner("catalog_proof")
        nessie = SimpleNamespace(reference=lambda name: Reference("BRANCH", name, HASH_A), entries=lambda _: [LEAK])

        def query(sql: str) -> list[list[Any]]:
            if sql.startswith("SHOW"):
                return [[LEAK]]
            raise module.TrinoError("refused", error_name=LEAK)

        stack = SimpleNamespace(
            spark_containers=lambda: [],
            pin_trino=lambda *_: 1.0,
            docker_out=lambda *_: (0, json.dumps({"8080/tcp": [{"HostIp": LEAK}]})),
            docker_split=lambda *_: (0, json.dumps({"8080/tcp": [{"HostIp": LEAK}]}) + "\n", ""),
            container=lambda _: "abc",
        )
        proof = catalog_proof_of(self, module, nessie, "main", stack, SimpleNamespace(query=query))
        record = proof.record
        proof.run_job = lambda branch, *_: (
            0,
            proven_gate.held(
                nessie, proof.registry, proven_gate.Proven(proven_gate.State.CLAIMED, branch, HASH_A, {"branch_hash": HASH_A, "snapshot_id": 1, "rows": 10})
            ),
            1.0,
        )
        proof.second_job = proof.confirm_private = lambda *_: None
        proof.first_write()
        proof.trino_rows = lambda _: []
        proof.trino_snapshot = lambda _: 1
        proof.table_snapshot = lambda _: 1
        with contextlib.suppress(module.TrinoError):
            proof.read_at_tag("tag", {"rows": 1, "snapshot_id": 1})

        def through_container(sql: str) -> list[list[Any]]:
            return [] if sql.startswith("SELECT n, ") else query(sql)

        with mock.patch.object(module, "ExecTrino", lambda _: SimpleNamespace(query=through_container)):
            proof.exec_transport()
        with mock.patch.object(module, "local_addresses", return_value=None):
            module.ports_case(stack, record, 8080)
        self.clean(record)


class Accepted(Exception):
    """The case went on past the plant reply."""


class PlantReply(unittest.TestCase):
    def setUp(self) -> None:
        self.module = import_runner("stream_features")

    def play(self, reply: dict[str, Any]) -> None:
        def go_on(_label: str) -> str:
            raise Accepted

        stack = SimpleNamespace(
            new_input_topic=lambda _label: TOPIC,
            compose=lambda *_a, **_k: result(reply),
            one_off=lambda *_a, **_k: result(reply),
            new_output_topic=go_on,
            ok=lambda completed, _failed: completed,
            token=RUN_HEX,
        )
        stack.result_line = partial(self.module.StreamStack.result_line, stack)
        runs = {"late:0123abcd": RUN_ONE, "late_two:0123abcd": RUN_TWO}
        with mock.patch.object(self.module, "make_run_id", lambda _name, seed: runs[seed]):
            self.module.late_and_isolation(stack, stream_record(self.module), {})

    def test_the_reply_with_the_four_planted_keys_is_taken(self) -> None:
        with self.assertRaises(Accepted):
            self.play(plant_reply())

    def test_a_reply_with_another_set_of_keys_or_another_planted_event_is_refused(self) -> None:
        full = plant_reply()
        cases = {
            "one key": {**full, "keys": full["keys"][:1]},
            "three keys": {**full, "keys": full["keys"][:3]},
            "a key twice": {**full, "keys": [*full["keys"][:3], full["keys"][0]]},
            "another base": {**full, "keys": [{**full["keys"][0], "base": 61.0}, *full["keys"][1:]]},
            "another late event": {**full, "late_event_id": full["very_late_event_id"]},
            "another very late event": {**full, "very_late_event_id": LEAK},
        }
        for name, reply in cases.items():
            with self.subTest(name), self.assertRaises(self.module.Blocked):
                self.play(reply)


if __name__ == "__main__":
    unittest.main()

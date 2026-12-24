"""The gate credits an effect only from its own read of that effect, through its one launcher (round 18, rules G1 to G3).

Docker, S3 and the runners' targets are stand-ins of the gate's one launcher (``proven_gate.run_command``); where the bytes matter, a real Python process
writes them with the options that the gate gave.

Failure modes covered here:

- G1: a runner's own launcher (the Nessie and catalog targets, the tag command, the shared cleaner's Docker) read a reply in text mode, so a carriage
  return before the newline or alone became a whole line and a health reply of "healthy\\r\\n" or "healthy\\r" counted as healthy.
- G2: a one-off counted from the exit that its launch reported (or a remote exit with no launch at all), not from the engine's own state of that
  container; a probe write counted the version ID that the write printed, so a stale reply recorded a version that was there before, which the cleaner
  then deleted; a recreate pinned to a tag counted from its exit, though the container was the same one, configured for main; a restart counted from its
  exit, with no read of a new start of the same container; the deployed restart had no gate proof and the deployed record declared no gated checks.
- G3: ``engine(..., one_off=entry)`` launched and settled a one-off with no check of its command, and a one-off that carried the ownership label twice
  (another run's value too) was taken.
- The shared cleaner took a label reply cut before its final newline.
- A closure that a sibling nested function gave back after its enclosing function bound a name again was read only with the earlier bindings.
"""

from __future__ import annotations

import ast
import hashlib
import inspect
import json
import shlex
import sys
import tempfile
import unittest
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import process
from tests.fast import host_target, inherited_workloads, run_minimal, run_registry
from tests.fast import proven_gate as gate
from tests.fast import test_runner_exact_reads as exact_reads
from tests.fast.engine_one_off import OneOffEngine, docker_words, reply
from tests.fast.gate_stand_in import by_the_gate_alone, launched_container
from tests.fast.gate_stand_in import record as gate_record
from tests.fast.runner_import import import_runner
from tests.fast.test_run_registry import Engine, inspect_reply
from tests.fast.workload_storage import SERVICE_ERROR_EXIT

RUN_HEX = "abcd0123"
FIRST = "1" * 64
SECOND = "2" * 64
# The Compose project of the deployed stack, as the live host names it.
DEPLOYED_PROJECT = "surgical_risk"
WRITE = "import sys; sys.stdout.buffer.write(sys.argv[1].encode()); sys.stderr.buffer.write(sys.argv[2].encode())"
ENDINGS = (("LF", "\n", True), ("CRLF", "\r\n", False), ("CR", "\r", False), ("cut", "", False))
PROBE_DIGEST = hashlib.sha256(b"probe").hexdigest()


def written(out: str, err: str = "", **options: Any) -> Any:
    """What a real process that writes ``out`` and ``err`` gives the launcher, with the gate's own options."""
    return process.run_command(sys.executable, ["-I", "-c", WRITE, out, err], **options)


def replying(out: str) -> run_registry.Docker:
    """A stand-in of the shared cleaner's Docker that answers ``out`` with exit 0."""

    def docker(_words: list[str]) -> tuple[int, str]:
        return 0, out

    return docker


def no_runner_launcher(_program: str, _args: list[str], **_options: Any) -> Any:
    raise AssertionError("a runner started a process beside the gate")


class Effects(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_effects_")))
        self.nessie_runner = import_runner("stack_nessie")
        self.catalog = import_runner("catalog_proof")
        self.deployed = import_runner("deployed_faults")
        for module in (self.nessie_runner, self.catalog, run_registry):
            self.enterContext(mock.patch.object(module, "run_command", no_runner_launcher, create=True))

    def pair(self, gated: dict[str, tuple[str, ...]]) -> tuple[run_registry.Registry, run_minimal.MinimalRecord]:
        folder = Path(tempfile.mkdtemp(dir=self.root))
        registry = run_registry.Registry(folder, RUN_HEX, gated=True)
        record = run_minimal.MinimalRecord("effects", "effects", "effects", sources=(), gated=gated)
        record.bind(registry)
        return registry, record

    def catalog_stack(self, registry: run_registry.Registry, record: run_minimal.MinimalRecord) -> Any:
        stack = self.catalog.Stack(self.catalog.Local(self.root, self.root, f"synthetic-{RUN_HEX}"), record)
        stack.inherited = inherited_workloads.Inherited(f"synthetic-{RUN_HEX}", frozenset())
        stack.own_registry = registry
        return stack

    def remote(self, module: Any) -> Any:
        target = object.__new__(module.Remote)
        target.run_id, target.address, target.errors, target.project = RUN_HEX, "192.0.2.1", [], DEPLOYED_PROJECT
        self.enterContext(mock.patch.object(module, "ssh_arguments", return_value=["-o", "BatchMode=yes"]))
        return target

    def nessie_remote(self) -> Any:
        """The Nessie runner's live host, whose address and SSH words come from the shared helper."""
        self.enterContext(mock.patch.object(host_target, "ssh_arguments", return_value=["-o", "BatchMode=yes"]))
        return self.nessie_runner.Remote(host_target.Machine("192.0.2.1", RUN_HEX))

    @contextmanager
    def launching(self, docker: Callable[..., Any]) -> Iterator[None]:
        """``docker`` as the launcher of the proof gate and as the Nessie runner's own, which the Docker step gate alone may start (``by_the_gate_alone``)."""
        with mock.patch.object(gate, "run_command", docker), mock.patch.object(self.nessie_runner, "run_command", by_the_gate_alone(docker)):
            yield

    # G1: one launcher, raw bytes.

    @staticmethod
    def recording(seen: list[tuple[str, list[str], dict[str, Any]]]) -> Callable[..., Any]:
        def launcher(program: str, args: list[str], **options: Any) -> Any:
            seen.append((program, args, options))
            return written("healthy\r\n", **options)

        return launcher

    def test_g1_runner_targets_start_their_commands_through_the_gate_with_raw_bytes(self) -> None:
        nessie_local = self.nessie_runner.Local(self.root, self.root, "synthetic", gate_record())
        catalog_local = self.catalog.Local(self.root, self.root, "synthetic")
        calls: tuple[tuple[str, Callable[[], str], bool], ...] = (
            ("Nessie local read", lambda: nessie_local.read(["docker", "ps"])[1], False),
            ("Nessie local run", lambda: nessie_local.run(["docker", "ps"])[1], False),
            ("Nessie remote read", lambda: self.nessie_remote().read(["docker", "ps"])[1], True),
            ("catalog local run", lambda: catalog_local.run(["docker", "ps"])[1], False),
            ("catalog remote run", lambda: self.remote(self.catalog).run(["docker", "ps"])[1], True),
        )
        for label, call, over_ssh in calls:
            with self.subTest(target=label):
                seen: list[tuple[str, list[str], dict[str, Any]]] = []
                with self.launching(self.recording(seen)):
                    out = call()
                self.assertTrue(out.startswith("healthy\r\n"))
                self.assertEqual(1, len(seen))
                self.assertIs(True, seen[0][2].get("keep_newlines"))
                if over_ssh:
                    self.assertEqual("ssh", seen[0][0])
                    self.assertEqual("sudo docker ps", seen[0][1][-1])

    def test_g1_a_health_reply_with_a_carriage_return_is_unreadable_for_nessie_and_the_catalog(self) -> None:
        for label, ending, healthy in ENDINGS:
            with self.subTest(ending=label):
                nessie_registry, nessie_record = self.pair({})
                nessie_stack = self.nessie_runner.Stack(self.nessie_runner.Local(self.root, self.root, f"synthetic-{RUN_HEX}", nessie_registry), nessie_record)
                nessie_stack.registry = nessie_registry
                catalog_registry, catalog_record = self.pair({})
                catalog_stack = self.catalog_stack(catalog_registry, catalog_record)

                def docker(program: str, args: list[str], *, ending: str = ending, **options: Any) -> Any:
                    if "{{.State.Health.Status}}" in args:
                        return written("healthy" + ending, **options)
                    return written(FIRST + "\n", **options)

                launched = mock.Mock(side_effect=docker)
                with self.launching(launched):
                    found = (nessie_stack.health("nessie"), catalog_stack.health("trino"))
                self.assertEqual(("healthy", "healthy") if healthy else ("unreadable", "unreadable"), found)
                self.assertGreater(launched.call_count, 0)

    def test_g1_the_tag_command_and_the_shared_cleaner_read_raw_bytes_through_the_gate(self) -> None:
        options_seen: list[dict[str, Any]] = []

        def launcher(_program: str, _args: list[str], **options: Any) -> Any:
            options_seen.append(options)
            return written("[]\r\n", **options)

        with mock.patch.object(gate, "run_command", launcher):
            gate.refused_tag_run(RUN_HEX, FIRST, self.root, nessie_uri="http://127.0.0.1:1/api/v2")
            code, out = run_registry.local_docker(5)(["ps", "--all"])
        self.assertEqual([True, True], [item.get("keep_newlines") for item in options_seen])
        self.assertEqual((0, "[]\r\n"), (code, out))

    # G3: one validator of every one-off route.

    def test_g3_the_engine_shortcut_takes_no_one_off(self) -> None:
        registry, _ = self.pair({})
        registry.volumes_before = frozenset()
        entry = registry.add("container", f"expected_{RUN_HEX}")
        words = ["run", "--rm", "--name", f"other_{RUN_HEX}", "--label", entry.label, "synthetic-image"]
        with mock.patch.object(gate, "run_command", return_value=reply()) as launched, self.assertRaises((TypeError, gate.GateRefused)):
            gate.engine(registry, words, timeout=1, one_off=entry)  # type: ignore[call-arg]
        self.assertEqual((0, False), (launched.call_count, registry.owns(entry)))

    def test_g3_a_one_off_that_names_the_ownership_label_again_is_refused_before_it_runs(self) -> None:
        for label, extra in (
            ("--label", ["--label", f"{run_registry.RUN_LABEL}=other-owner"]),
            ("--label=", [f"--label={run_registry.RUN_LABEL}=other-owner"]),
            ("-l", ["-l", f"{run_registry.RUN_LABEL}=other-owner"]),
            ("-l joined", [f"-l{run_registry.RUN_LABEL}=other-owner"]),
            ("same value", ["--label", f"{run_registry.RUN_LABEL}={RUN_HEX}"]),
            ("label file", ["--label-file", "/dev/null"]),
            ("second name", ["--name=other"]),
        ):
            with self.subTest(form=label):
                registry, _ = self.pair({})
                registry.volumes_before = frozenset()
                entry = registry.add("container", f"expected_{RUN_HEX}")
                words = ["run", "--rm", "--name", entry.name, "--label", entry.label, *extra, "synthetic-image"]
                with mock.patch.object(gate, "run_command", return_value=reply()) as launched, self.assertRaises(gate.GateRefused):
                    gate.one_off(registry, entry, words, timeout=1)
                self.assertEqual((0, False), (launched.call_count, registry.owns(entry)))

    # G2: a one-off counts only from the engine's own state of that container.

    def one_off_case(
        self, shown: Callable[[int], int], document: Callable[[dict[str, Any]], dict[str, Any]] | None = None, noisy: str = ""
    ) -> tuple[Any, Any, Any, Any]:
        """A one-off over an engine whose command ``noisy`` writes a diagnostic beside its whole reply."""
        registry, _ = self.pair({})
        registry.volumes_before = frozenset()
        entry = registry.add("container", f"expected_{RUN_HEX}")
        engine = OneOffEngine(lambda _words, _stdin: (0, "done\r\n", "note\n"), other=lambda _words: (0, "", ""), shown=shown, document=document)

        def docker(program: str, args: list[str], **options: Any) -> Any:
            answer = engine(program, args, **options)
            if docker_words(program, args)[0][0] == noisy:
                answer.stderr = "WARNING: synthetic diagnostic\n"
            return answer

        with mock.patch.object(gate, "run_command", docker):
            result = gate.one_off(registry, entry, ["run", "--rm", "--name", entry.name, "--label", entry.label, "synthetic-image"], timeout=1)
        return registry, entry, engine, result

    def test_g2_a_one_off_counts_only_when_the_engine_shows_that_container_exited_0(self) -> None:
        registry, entry, engine, result = self.one_off_case(lambda _code: 0)
        self.assertEqual((True, True, "done\r\n", "note\n"), (result.passed, registry.owns(entry), result.out, result.err))
        self.assertEqual(["container", "ps", "create", "start", "inspect", "rm"], [words[0] for words in engine.sent])
        self.assertEqual(engine.sent[3][-1], engine.sent[4][-1])
        registry, entry, engine, result = self.one_off_case(lambda _code: 1)
        self.assertEqual((False, False), (result.passed, registry.owns(entry)))

    def test_g2_a_create_that_gave_no_id_and_left_the_container_is_proved_the_runs_at_once(self) -> None:
        for code in (125, -15):
            for made in (True, False):
                with self.subTest(exit=code, made=made):
                    registry, _ = self.pair({})
                    registry.volumes_before = frozenset()
                    entry = registry.add("container", f"expected_{RUN_HEX}")
                    engine = Engine()

                    def docker(program: str, args: list[str], *, engine: Engine = engine, code: int = code, made: bool = made, **_: Any) -> SimpleNamespace:
                        words, _over_ssh = docker_words(program, args)
                        if words[:1] != ["create"]:
                            return reply(*engine.apart(words))
                        process.run_command("/usr/bin/true", [], timeout=60)
                        if made:
                            engine.add("container", f"expected_{RUN_HEX}", f"{run_registry.RUN_LABEL}={RUN_HEX}")
                        return reply(code)

                    with mock.patch.object(gate, "run_command", docker):
                        ran = gate.one_off(registry, entry, ["run", "--rm", "--name", entry.name, "--label", entry.label, "synthetic-image"], timeout=1)
                    self.assertEqual((False, made), (ran.passed, registry.owns(entry)))

    def test_g2_a_state_of_another_container_or_name_or_label_proves_no_one_off(self) -> None:
        for label, change in (
            ("another ID", {"Id": SECOND}),
            ("another name", {"Name": f"/other_{RUN_HEX}"}),
            ("another label", {"Labels": {run_registry.RUN_LABEL: "another-run"}}),
            ("still running", {"Running": True, "Status": "running"}),
        ):
            with self.subTest(state=label):
                registry, entry, _, result = self.one_off_case(lambda _code: 0, lambda found, change=change: found | change)  # type: ignore[misc]
                self.assertEqual((False, False), (result.passed, registry.owns(entry)))

    def test_a_state_or_a_removal_with_a_diagnostic_beside_its_whole_reply_proves_no_end(self) -> None:
        """A create may write there (the progress of a pull); its ID counts, and the state read by that ID proves the rest."""
        _, _, _, result = self.one_off_case(lambda _code: 0, noisy="create")
        self.assertTrue(result.passed)
        registry, entry, _, result = self.one_off_case(lambda _code: 0, noisy="inspect")
        self.assertEqual((False, False), (result.passed, registry.owns(entry)))
        for noisy, ended in (("", True), ("rm", False)):
            with self.subTest(noisy=noisy):
                registry, entry, _, _ = self.one_off_case(lambda _code: 1, noisy=noisy)
                self.assertEqual(ended, registry.ended(entry))

    def test_g2_a_remote_one_off_runs_through_the_gate_and_no_exit_alone_settles_one(self) -> None:
        self.assertFalse(hasattr(gate, "settle_one_off"))
        registry, record = self.pair(self.catalog.GATED_CHECKS)
        stack = self.catalog_stack(registry, record)
        stack.target = self.remote(self.catalog)
        for shown, owned in ((0, True), (1, False)):
            with self.subTest(shown=shown):
                engine = OneOffEngine(lambda _words, _stdin: (0, "ok\n", ""), shown=lambda _code, shown=shown: shown)  # type: ignore[misc]
                with mock.patch.object(gate, "run_command", engine):
                    code, out, _ = self.catalog.workload_aws(stack, registry, "synthetic-workload", "s3api", "list-buckets")
                entry = registry.entries("container")[-1]
                self.assertEqual((shown, "ok\n", owned), (code, out, registry.owns(entry)))
                self.assertTrue(all(engine.over_ssh))
                self.assertEqual(["container", "ps", "create", "start", "inspect", "rm"], [words[0] for words in engine.sent])

    # G2: a probe write is the run's only by a version that a read after it lists as new, with the written content.

    def s3(
        self, versions: dict[str, bytes], write: Callable[[dict[str, bytes]], tuple[int, str, str]], shape: Callable[[str], str] | None = None
    ) -> OneOffEngine:
        """S3 as the workload's one-offs read it. ``shape`` gives the reply that S3's client prints in place of each listing after the first and of each
        digest, from the reply in its own form."""
        listings = [0]
        printed = shape or (lambda out: out)

        def job(words: list[str], _stdin: str | None) -> tuple[int, str, str]:
            if "list-object-versions" in words:
                key = words[words.index("--prefix") + 1]
                listed = [{"Key": key, "VersionId": version, "IsLatest": False} for version in versions]
                listings[0] += 1
                bucket = words[words.index("--bucket") + 1]
                out = json.dumps({"Versions": listed, "IsTruncated": False, "Name": bucket, "Prefix": key}, indent=4) + "\n"
                return 0, out if listings[0] == 1 else printed(out), ""
            script = words[-1]
            if "put-object" in script:
                return write(versions)
            if "get-object" in script:
                tokens = shlex.split(script)
                version = tokens[tokens.index("--version-id") + 1]
                return 0, printed(f"{hashlib.sha256(versions[version]).hexdigest()}  -\n"), ""
            raise AssertionError("an unexpected S3 command")

        return OneOffEngine(job)

    def probe(
        self, versions: dict[str, bytes], write: Callable[[dict[str, bytes]], tuple[int, str, str]], shape: Callable[[str], str] | None = None
    ) -> tuple[Any, Any, tuple[int, str, str]]:
        registry, record = self.pair(self.catalog.GATED_CHECKS)
        stack = self.catalog_stack(registry, record)
        key = f"warehouse/synthetic_{RUN_HEX}"
        entry = registry.add("object", key)
        probe = self.catalog.Probe(entry, "synthetic-workload", "synthetic-bucket")
        stack.probes[key] = probe
        with mock.patch.object(gate, "run_command", self.s3(versions, write, shape)):
            answered = self.catalog.write_probe(stack, registry, probe, key)
        return registry, entry, answered

    def test_g2_the_reads_of_a_probe_write_count_only_as_whole_replies(self) -> None:
        # Rule S8 (fix round 9) on the gate's reads: a listing or a digest cut before its final newline, with a carriage return, with text before it or
        # said twice proves no version, and the probe key stays pending.
        def written(versions: dict[str, bytes]) -> tuple[int, str, str]:
            versions["new-version"] = b"probe"
            return 0, "", ""

        registry, entry, _ = self.probe({}, written, lambda out: out)
        self.assertEqual("new-version", registry.version_of(entry))
        for label, shape in (
            ("cut", lambda out: out[:-1]),
            ("carriage return", lambda out: out.replace("\n", "\r\n")),
            ("text before", lambda out: f"note {out}"),
            ("said twice", lambda out: out + out),
        ):
            with self.subTest(reply=label):
                registry, entry, _ = self.probe({}, written, shape)
                self.assertEqual((None, [entry]), (registry.version_of(entry), registry.unresolved()))

    def test_g2_a_probe_write_is_owned_only_at_the_one_new_version_that_holds_the_written_content(self) -> None:
        def stale(content: bytes, count: int = 1) -> Callable[[dict[str, bytes]], tuple[int, str, str]]:
            def write(versions: dict[str, bytes]) -> tuple[int, str, str]:
                for number in range(count):
                    versions[f"new-version-{number}"] = content
                return 0, "prior-version\n", ""

            return write

        registry, entry, _ = self.probe({"prior-version": b"before"}, stale(b"probe"))
        self.assertEqual((True, "new-version-0"), (registry.owns(entry), registry.version_of(entry)))
        for label, write in (
            ("other content", stale(b"other")),
            ("two new versions", stale(b"probe", 2)),
            ("no new version", lambda _versions: (0, "x\n", "")),
        ):
            with self.subTest(case=label):
                registry, entry, _ = self.probe({"prior-version": b"before"}, write)
                self.assertEqual((False, None, False), (registry.owns(entry), registry.version_of(entry), registry.ended(entry)))

    def test_g2_a_refused_probe_write_ends_only_when_the_read_after_it_lists_no_new_version(self) -> None:
        denied = "\naws: [ERROR]: An error occurred (AccessDenied) when calling the PutObject operation: Access Denied.\n"
        registry, entry, answered = self.probe({}, lambda _versions: (SERVICE_ERROR_EXIT, "", denied))
        self.assertEqual((False, True, SERVICE_ERROR_EXIT), (registry.owns(entry), registry.ended(entry), answered[0]))

        def refused_but_written(versions: dict[str, bytes]) -> tuple[int, str, str]:
            versions["new-version"] = b"probe"
            return SERVICE_ERROR_EXIT, "", denied

        registry, entry, _ = self.probe({}, refused_but_written)
        self.assertEqual((True, False), (registry.owns(entry), registry.ended(entry)))

    # G2: a recreate pinned to a tag counts only with a new container whose configuration holds the pin.

    @contextmanager
    def quick_health(self) -> Iterator[None]:
        with mock.patch.object(self.catalog, "HEALTH_DEADLINE_SECONDS", 0.5), mock.patch.object(self.catalog, "HEALTH_POLL_SECONDS", 0.01):
            yield

    @staticmethod
    def recreate_engine(after: str, setting: str) -> Callable[..., Any]:
        """The engine of a recreate: the service's container is ``FIRST`` before the ``up`` and ``after`` after it, configured with ``setting``."""
        state = {"recreated": False}

        def docker(program: str, args: list[str], **_options: Any) -> Any:
            words, _ = docker_words(program, args)
            if "up" in words:
                state["recreated"] = True
                return reply()
            if "ps" in words:
                return reply(0, (after if state["recreated"] else FIRST) + "\n")
            if "{{.State.Health.Status}}" in words:
                return reply(0, "healthy\n")
            if words[:1] == ["inspect"]:
                labels = {gate.PROJECT_LABEL: f"synthetic-{RUN_HEX}", gate.SERVICE_LABEL: "trino"}
                return reply(0, json.dumps({"Id": words[-1], "Env": ["PATH=/usr/bin", setting], "Labels": labels}) + "\n")
            raise AssertionError("an unexpected engine command")

        return docker

    def test_g2_a_pinned_recreate_counts_only_with_a_new_container_configured_for_the_tag(self) -> None:
        for label, after, setting, counted in (
            ("same container", FIRST, "TRINO_PINNED_REF=synthetic-tag", False),
            ("new container on main", SECOND, "TRINO_PINNED_REF=main", False),
            ("new container at the tag", SECOND, "TRINO_PINNED_REF=synthetic-tag", True),
        ):
            with self.subTest(case=label):
                registry, record = self.pair(self.catalog.GATED_CHECKS)
                stack = self.catalog_stack(registry, record)
                docker = self.recreate_engine(after, setting)
                with self.quick_health(), mock.patch.object(gate, "run_command", docker), mock.patch.object(self.catalog, "run_command", docker, create=True):
                    seconds = stack.pin_trino("synthetic-tag", str(self.root / "pin.env"))
                self.assertEqual(counted, seconds is not None)

    # G2: a restart counts only with a new start of the same container, read after it; the deployed restart too.

    def restart_engine(self, started_after: str, then: str | None = None, project: str = f"synthetic-{RUN_HEX}") -> Callable[..., Any]:
        """The engine of restarts: each container starts at a fixed time, at ``started_after`` after the first restart and at ``then`` (or
        ``started_after``) after any later one. It is a container of ``project`` and of the service that the last listing named (Trino first)."""
        state: dict[str, Any] = {"restarted": 0, "service": "trino"}

        def docker(program: str, args: list[str], **_options: Any) -> Any:
            words, _ = docker_words(program, args)
            if words[:1] == ["restart"]:
                state["restarted"] += 1
                return reply(0, words[-1] + "\n")
            if words[:3] == ["inspect", "--format", "{{.Id}}"]:
                # The Docker step gate's reads right before it restarts the run's own container: the ID and then the owner of its name.
                return reply(0, FIRST + "\n")
            if words[:2] == ["container", "inspect"]:
                return reply(0, inspect_reply(words, {gate.PROJECT_LABEL: project}))
            if "ps" in words:
                state["service"] = words[-1]
                return reply(0, FIRST + "\n")
            if "{{.State.Health.Status}}" in words:
                return reply(0, "healthy\n")
            if words[:1] == ["inspect"]:
                started = ("2026-12-04T07:00:00.5Z", started_after)[state["restarted"]] if state["restarted"] < 2 else (then or started_after)
                labels = {gate.PROJECT_LABEL: project, gate.SERVICE_LABEL: state["service"]}
                return reply(0, json.dumps({"Id": words[-1], "StartedAt": started, "Running": True, "Labels": labels}) + "\n")
            raise AssertionError("an unexpected engine command")

        return docker

    def test_g2_the_local_restart_counts_only_with_a_later_start_of_the_same_container(self) -> None:
        for started_after, counted in (("2026-12-04T07:00:00.5Z", False), ("2026-12-04T07:00:00Z", False), ("2026-12-04T07:00:09.25Z", True)):
            with self.subTest(started=started_after):
                registry, record = self.pair(self.catalog.GATED_CHECKS)
                stack = self.catalog_stack(registry, record)
                trino = SimpleNamespace(query=lambda sql: [["numbers"]] if sql.startswith("SHOW") else ([[7]] if "snapshot_id" in sql else [[1, 1]]))
                proof = self.catalog.Proof(stack, SimpleNamespace(), trino, record, registry, "main", str(self.root / "pin.env"))
                docker = self.restart_engine(started_after)
                with self.quick_health(), mock.patch.object(gate, "run_command", docker), mock.patch.object(self.catalog, "run_command", docker, create=True):
                    proof.restart("synthetic-tag")
                self.assertEqual([counted], [item.passed for item in record.observations if item.case == "restart of Trino"])

    def test_g2_the_nessie_and_postgres_restarts_count_only_with_a_later_start_of_the_same_container(self) -> None:
        for started_after, counted in (("2026-12-04T07:00:00.5Z", False), ("2026-12-04T07:00:09.25Z", True)):
            with self.subTest(started=started_after):
                registry, record = self.pair(self.nessie_runner.GATED_CHECKS)
                stack = self.nessie_runner.Stack(self.nessie_runner.Local(self.root, self.root, f"synthetic-{RUN_HEX}", registry), record)
                stack.registry = registry
                for service in ("nessie", "postgres"):
                    launched_container(registry, stack.target.project, service, Engine().apart)
                docker = self.restart_engine(started_after, "2026-12-04T07:00:19.25Z" if counted else None)
                with (
                    self.launching(docker),
                    mock.patch.object(self.nessie_runner, "state_after", return_value={"synthetic": True}),
                ):
                    self.nessie_runner.restarts(stack, SimpleNamespace(), {"synthetic": True})
                cases = ("restart of Nessie", "restart of PostgreSQL")
                self.assertEqual([counted, counted], [item.passed for item in record.observations if item.case in cases])

    def test_a_start_or_a_recreate_of_the_catalog_whose_client_a_signal_ended_is_a_lost_launch(self) -> None:
        """The answer of both is the gate's proof: the launch ledger must read the exit code in it, or the cleanup takes the launch as settled while Docker may
        still make its container."""
        for code, ended in ((-15, run_registry.LOST), (0, run_registry.RETURNED), (1, run_registry.RETURNED)):
            for start in ("up", "recreate"):
                with self.subTest(start=start, code=code):
                    registry, record = self.pair({})
                    stack = self.nessie_runner.Stack(self.nessie_runner.Local(self.root, self.root, f"synthetic-{RUN_HEX}", registry), record)
                    stack.registry = registry
                    run_registry.register_compose(registry, stack.target.project, ["nessie"], [])
                    engine = Engine()

                    def docker(program: str, arguments: list[str], *, code: int = code, engine: Engine = engine, **options: Any) -> Any:
                        written("", **options)
                        words, _ = docker_words(program, arguments)
                        return reply(code) if "up" in words else reply(*engine.apart(words))

                    with self.launching(docker):
                        proof = stack.up(("nessie",)) if start == "up" else stack.recreate("nessie")
                    self.assertEqual(code, proof.code)
                    lines = run_registry.read_lines(registry.path)
                    self.assertEqual([ended], [line["state"] for line in lines if line["event"] == "outcome"])

    def test_g2_the_deployed_record_declares_its_gated_checks_and_its_restart_gets_a_gate_proof(self) -> None:
        held: list[run_minimal.MinimalRun] = []

        def capture(run: run_minimal.MinimalRun, *_args: Any) -> int:
            held.append(run)
            return 1

        with mock.patch.object(self.deployed, "RUNS", self.root), mock.patch.object(run_minimal, "minimal_run", side_effect=capture):
            self.deployed.run_trino({}, None)
        self.assertEqual(self.catalog.GATED_CHECKS, held[0].record._gated)
        for started_after, counted in (("2026-12-04T07:00:00.5Z", False), ("2026-12-04T07:00:09.25Z", True)):
            with self.subTest(started=started_after):
                registry, record = self.pair(self.catalog.GATED_CHECKS)
                stack = self.deployed.TrinoFaultStack(self.remote(self.catalog), record)
                stack.armed = True
                stack.bind({"id": FIRST, "image": "synthetic", "config_hash": "3" * 64})
                docker = self.restart_engine(started_after, project=DEPLOYED_PROJECT)
                with (
                    mock.patch.object(stack, "require_expected", return_value={"started": "2026-12-04T07:00:00.5Z"}),
                    mock.patch.object(gate, "run_command", docker),
                ):
                    restarted = stack.restart_trino(registry, FIRST)
                self.assertTrue(gate.genuine(restarted, registry))
                self.assertEqual((counted, gate.restart_step(FIRST)), (restarted.passed, gate.step_of(restarted)))

    # The shared cleaner takes only a whole label reply.

    def test_the_cleaner_takes_a_label_reply_only_whole_with_its_final_newline(self) -> None:
        for kind in ("container", "volume", "network"):
            for label, ending in (("cut", ""), ("CRLF", "\r\n"), ("second line", "\n{}\n")):
                with self.subTest(kind=kind, reply=label):
                    registry, _ = self.pair({})
                    name = f"expected_{RUN_HEX}"
                    entry = registry.add(kind, name)
                    registry.sending(entry)
                    key, value = run_registry.labels_of(entry)
                    named = {"Name": f"/{name}" if kind == "container" else name}
                    document = json.dumps(named | {"Labels": {key: value}})
                    self.assertFalse(run_registry.Cleaner(registry, replying(document + ending)).prove(entry))
                    self.assertTrue(run_registry.Cleaner(registry, replying(document + "\n")).prove(entry))

    def test_the_cleaner_proves_no_image_tag_which_no_run_removes(self) -> None:
        registry, _ = self.pair({})
        entry = registry.add("image", f"expected_{RUN_HEX}:test")
        registry.sending(entry)
        with self.assertRaises(ValueError):
            run_registry.Cleaner(registry, replying("{}\n")).prove(entry)
        self.assertFalse(registry.owns(entry))

    # The closure scan follows a closure that a sibling gives back.

    def test_a_closure_given_back_by_a_sibling_after_a_rebinding_is_read_with_the_bindings_of_that_call(self) -> None:
        source = """def outer():
    head = 'import json\\n# '
    def render():
        return head + 'ads(payload)\\n'
    def give():
        return render
    first = render()
    head = 'import json\\nx = json.lo'
    return give()
"""
        self.assertEqual([5], exact_reads.loose_reads(ast.parse(source)))
        called = source.replace("        return render\n", "        return render()\n")
        self.assertEqual([5], exact_reads.loose_reads(ast.parse(called)))

    def test_no_runner_target_or_gate_helper_starts_a_process_beside_the_one_launcher(self) -> None:
        for owner in (
            self.nessie_runner.Local,
            self.nessie_runner.Remote,
            self.catalog.Local,
            self.catalog.Remote,
            run_registry.local_docker,
            gate._tag_command,
        ):
            with self.subTest(owner=owner.__qualname__):
                self.assertNotIn("run_command(", inspect.getsource(owner))


if __name__ == "__main__":
    unittest.main()

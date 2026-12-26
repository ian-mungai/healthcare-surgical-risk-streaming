"""Every read-back that credits a gated step compares the identity in the engine's or the store's own reply with what the gate asked for (round 19, rule G4).

Docker and S3 are stand-ins of the gate's one launcher (``proven_gate.run_command``); the stand-in engine answers each read in the engine's own form, and
a test plants a reply that names another container, project, service, bucket, key or version.

Failure modes covered here:

- A restart counted for whatever container the Compose listing gave: the state read before and after it named no project or service, so a container of
  another project, or of another service, restarted and was credited (round 19 finding 1).
- A recreate pinned to a tag counted with a new container that the read did not tie to the run's project and the service (finding 1).
- A version listing of another bucket or another prefix, before or after the write, counted as the listing of the probe key, and the hash read was not
  tied to the key and the version that it read (finding 2).
- The static gate check let a runner build ``Restarted`` itself (finding 3).
- A sibling given back uncalled after a rebinding was read again, but the siblings that it reaches were not (finding 4).
"""

from __future__ import annotations

import ast
import hashlib
import json
import shlex
import tempfile
import unittest
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

from tests.fast import inherited_workloads, run_minimal, run_registry
from tests.fast import proven_gate as gate
from tests.fast import test_runner_exact_reads as exact_reads
from tests.fast import test_runner_proven_gate as static_gate
from tests.fast.engine_one_off import OneOffEngine, docker_words, reply
from tests.fast.gate_stand_in import by_the_gate_alone, launched_container
from tests.fast.runner_import import import_runner
from tests.fast.test_run_registry import Engine, inspect_reply

RUN_HEX = "abcd0123"
PROJECT = f"synthetic-{RUN_HEX}"
PROJECT_KEY = "com.docker.compose.project"
SERVICE_KEY = "com.docker.compose.service"
BUCKET = "synthetic-bucket"
PROBE_DIGEST = hashlib.sha256(b"probe").hexdigest()
# How a planted reply changes the engine's state or environment of a container as it shows it.
Plant = Callable[[dict[str, Any]], dict[str, Any]]


def no_runner_launcher(_program: str, _args: list[str], **_options: Any) -> Any:
    raise AssertionError("a runner started a process beside the gate")


def unchanged(shown: dict[str, Any]) -> dict[str, Any]:
    return shown


def relabelled(change: Callable[[dict[str, str]], dict[str, str] | None]) -> Plant:
    """A plant of the labels that the engine shows: ``None`` leaves the labels out of the reply."""

    def plant(shown: dict[str, Any]) -> dict[str, Any]:
        labels = change(shown["Labels"])
        return {key: value for key, value in shown.items() if key != "Labels"} | ({} if labels is None else {"Labels": labels})

    return plant


PLANTS: tuple[tuple[str, Plant], ...] = (
    ("another project", relabelled(lambda labels: labels | {PROJECT_KEY: "another-project"})),
    ("another service", relabelled(lambda labels: labels | {SERVICE_KEY: "another-service"})),
    ("project and service swapped", relabelled(lambda labels: labels | {PROJECT_KEY: labels[SERVICE_KEY], SERVICE_KEY: labels[PROJECT_KEY]})),
    ("no project label", relabelled(lambda labels: {key: value for key, value in labels.items() if key != PROJECT_KEY})),
    ("no service label", relabelled(lambda labels: {key: value for key, value in labels.items() if key != SERVICE_KEY})),
    ("no labels", relabelled(lambda _labels: None)),
    # The reply of another container of the same project and service (round 19 self-review: the ID is part of the identity).
    ("another container ID", lambda shown: shown | {"Id": "f" * 64}),
)


class Containers:
    """The engine of one Compose project: each service has one container, which a restart starts again later and a recreate replaces. ``before`` and
    ``after`` change what each state or environment read shows, before and after the change that the test makes. The read ``noisy`` (``before`` or ``after``
    and the first word of the read) writes a diagnostic beside its whole reply."""

    def __init__(self, project: str, services: tuple[str, ...], *, before: Plant = unchanged, after: Plant = unchanged, noisy: str = "") -> None:
        self.project = project
        self.current = {service: f"{number:064x}" for number, service in enumerate(services, start=1)}
        self.service_of = {container: service for service, container in self.current.items()}
        self.started = dict.fromkeys(self.current.values(), "2026-12-04T07:00:00Z")
        self.environment: dict[str, list[str]] = {container: ["TRINO_PINNED_REF=main"] for container in self.current.values()}
        self.before, self.after, self.noisy = before, after, noisy
        self.changed = False
        self.sent: list[list[str]] = []

    def __call__(self, program: str, args: list[str], **_options: Any) -> Any:
        words, _ = docker_words(program, args)
        self.sent.append(words)
        read = "ps" if "ps" in words else words[0]
        beside = "WARNING: synthetic diagnostic\n" if self.noisy == f"{'after' if self.changed else 'before'} {read}" else ""
        if words[:1] == ["restart"]:
            self.changed = True
            self.started[words[-1]] = "2026-12-04T07:00:09Z"
            return reply(0, words[-1] + "\n")
        if "up" in words:
            service = words[-1]
            self.changed = True
            made = f"{len(self.service_of) + 1:064x}"
            self.current[service], self.service_of[made] = made, service
            self.started[made] = "2026-12-04T07:00:09Z"
            self.environment[made] = ["PATH=/usr/bin", "TRINO_PINNED_REF=synthetic-tag"]
            return reply()
        if "ps" in words:
            return reply(0, self.current[words[-1]] + "\n", beside)
        if "{{.State.Health.Status}}" in words:
            return reply(0, "healthy\n")
        if words[:3] == ["inspect", "--format", "{{.Id}}"] or words[:2] == ["container", "inspect"]:
            # The Docker step gate's reads right before it restarts the run's own container: the ID and then the owner of its name.
            [held] = [container for service, container in self.current.items() if words[-1] == run_registry.generated_container(self.project, service)]
            return reply(0, f"{held}\n" if words[0] == "inspect" else inspect_reply(words, {PROJECT_KEY: self.project}))
        if words[:1] == ["inspect"]:
            container = words[-1]
            labels = {PROJECT_KEY: self.project, SERVICE_KEY: self.service_of[container]}
            shown = {"Id": container, "StartedAt": self.started[container], "Running": True, "Env": self.environment[container], "Labels": labels}
            return reply(0, json.dumps((self.after if self.changed else self.before)(shown)) + "\n", beside)
        raise AssertionError("an unexpected engine command")

    def restarts(self) -> int:
        return sum(1 for words in self.sent if words[:1] == ["restart"])


class Identity(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="gate_identity_")))
        self.nessie_runner = import_runner("stack_nessie")
        self.catalog = import_runner("catalog_proof")
        self.deployed = import_runner("deployed_faults")
        for module in (self.nessie_runner, self.catalog, run_registry):
            self.enterContext(mock.patch.object(module, "run_command", no_runner_launcher, create=True))

    def pair(self, gated: dict[str, tuple[str, ...]]) -> tuple[run_registry.Registry, run_minimal.MinimalRecord]:
        folder = Path(tempfile.mkdtemp(dir=self.root))
        registry = run_registry.Registry(folder, RUN_HEX, gated=True)
        record = run_minimal.MinimalRecord("identity", "identity", "identity", sources=(), gated=gated)
        record.bind(registry)
        return registry, record

    def catalog_stack(self) -> tuple[Any, run_registry.Registry]:
        registry, record = self.pair(self.catalog.GATED_CHECKS)
        stack = self.catalog.Stack(self.catalog.Local(self.root, self.root, PROJECT), record)
        stack.inherited = inherited_workloads.Inherited(PROJECT, frozenset())
        stack.own_registry = registry
        return stack, registry

    @contextmanager
    def quick_health(self) -> Iterator[None]:
        with mock.patch.object(self.catalog, "HEALTH_DEADLINE_SECONDS", 0.5), mock.patch.object(self.catalog, "HEALTH_POLL_SECONDS", 0.01):
            yield

    # Finding 1: a restart counts only for the run's own project and the named service, read before it is sent and after it.

    def test_g4_the_local_trino_restart_counts_only_for_the_run_s_project_and_the_trino_service(self) -> None:
        for label, before, after, counted, sent in (
            ("the run's Trino", unchanged, unchanged, True, 1),
            *((f"{name}, before", plant, unchanged, False, 0) for name, plant in PLANTS),
            *((f"{name}, after", unchanged, plant, False, 1) for name, plant in PLANTS),
        ):
            with self.subTest(case=label):
                stack, registry = self.catalog_stack()
                engine = Containers(PROJECT, ("trino",), before=before, after=after)
                with mock.patch.object(gate, "run_command", engine):
                    restarted = stack.restart_trino(registry, engine.current["trino"])
                self.assertEqual((counted, sent), (restarted is not None and restarted.passed, engine.restarts()))

    def test_g4_the_nessie_and_postgres_restarts_count_only_for_the_run_s_project_and_their_own_service(self) -> None:
        for service in ("nessie", "postgres"):
            for label, before, counted, sent in (("the run's container", unchanged, True, 1), *((name, plant, False, 0) for name, plant in PLANTS)):
                with self.subTest(service=service, case=label):
                    registry, record = self.pair(self.nessie_runner.GATED_CHECKS)
                    stack = self.nessie_runner.Stack(self.nessie_runner.Local(self.root, self.root, PROJECT, registry), record)
                    stack.registry = registry
                    launched_container(registry, PROJECT, service, Engine().apart)
                    engine = Containers(PROJECT, ("nessie", "postgres"), before=before)
                    # The Docker step gate alone starts a command of the Nessie runner, with the runner's own launcher.
                    launched = mock.patch.object(self.nessie_runner, "run_command", by_the_gate_alone(engine))
                    with mock.patch.object(gate, "run_command", engine), launched:
                        _, restarted = stack.restart(service)
                    self.assertEqual((counted, sent), (restarted is not None and restarted.passed, engine.restarts()))

    def test_g4_the_deployed_trino_restart_counts_only_for_the_deployed_project_and_the_trino_service(self) -> None:
        for label, before, counted, sent in (("the deployed Trino", unchanged, True, 1), *((name, plant, False, 0) for name, plant in PLANTS)):
            with self.subTest(case=label):
                registry, record = self.pair(self.catalog.GATED_CHECKS)
                target = object.__new__(self.catalog.Remote)
                target.run_id, target.address, target.errors, target.project = RUN_HEX, "192.0.2.1", [], "surgical_risk"
                engine = Containers("surgical_risk", ("trino",), before=before)
                stack = self.deployed.TrinoFaultStack(target, record)
                stack.armed = True
                stack.bind({"id": engine.current["trino"], "image": "synthetic", "config_hash": "3" * 64})
                with (
                    mock.patch.object(self.catalog, "ssh_arguments", return_value=[]),
                    mock.patch.object(stack, "require_expected", return_value={"started": "2026-12-04T07:00:00Z"}),
                    mock.patch.object(gate, "run_command", engine),
                ):
                    restarted = stack.restart_trino(registry, engine.current["trino"])
                self.assertEqual((counted, sent), (restarted is not None and restarted.passed, engine.restarts()))

    # Finding 1: a pinned recreate counts only with a new container of the run's project and the Trino service.

    def test_g4_a_pinned_recreate_counts_only_with_a_new_container_of_the_run_s_project_and_the_trino_service(self) -> None:
        for label, after, counted in (("the run's new Trino", unchanged, True), *((name, plant, False) for name, plant in PLANTS)):
            with self.subTest(case=label):
                stack, _ = self.catalog_stack()
                engine = Containers(PROJECT, ("trino",), after=after)
                with self.quick_health(), mock.patch.object(gate, "run_command", engine):
                    seconds = stack.pin_trino("synthetic-tag", str(self.root / "pin.env"))
                self.assertEqual(counted, seconds is not None)

    def test_a_read_of_the_engine_with_a_diagnostic_beside_its_whole_reply_proves_no_change(self) -> None:
        """The deployed runner takes no such reply as an identity, so the gate takes none as the proof of a restart or a recreate either."""
        registry = run_registry.Registry(Path(tempfile.mkdtemp(dir=self.root)), RUN_HEX, gated=True)
        for noisy, passes, sent in (("", True, 1), ("before inspect", False, 0), ("after inspect", False, 1)):
            with self.subTest(change="restart", noisy=noisy):
                engine = Containers(PROJECT, ("trino",), noisy=noisy)
                with mock.patch.object(gate, "run_command", engine):
                    restarted = gate.restart(registry, engine.current["trino"], project=PROJECT, service="trino", timeout=1)
                self.assertEqual((passes, sent), (restarted.passed, engine.restarts()))
        for noisy, passes in (("", True), ("before ps", False), ("after ps", False), ("after inspect", False)):
            with self.subTest(change="recreate", noisy=noisy):
                stack, _ = self.catalog_stack()
                with self.quick_health(), mock.patch.object(gate, "run_command", Containers(PROJECT, ("trino",), noisy=noisy)):
                    self.assertEqual(passes, stack.pin_trino("synthetic-tag", str(self.root / "pin.env")) is not None)

    # Finding 2: a version listing counts only for the probe's bucket and exact key, and the hash read only for that key and version.

    def s3(self, versions: dict[str, bytes], shown: Callable[[int, dict[str, Any]], dict[str, Any]]) -> OneOffEngine:
        """S3 for the probe key: each listing (numbered from 1) shows the bucket and the prefix that it was asked for, changed by ``shown``."""
        listings = [0]

        def job(words: list[str], _stdin: str | None) -> tuple[int, str, str]:
            if "list-object-versions" in words:
                key = words[words.index("--prefix") + 1]
                listings[0] += 1
                listed = [{"Key": key, "VersionId": version, "IsLatest": False} for version in versions]
                document = {"Versions": listed, "IsTruncated": False, "Name": words[words.index("--bucket") + 1], "Prefix": key}
                return 0, json.dumps(shown(listings[0], document), indent=4) + "\n", ""
            script = words[-1]
            if "put-object" in script:
                versions["new-version"] = b"probe"
                return 0, "", ""
            if "get-object" in script:
                tokens = shlex.split(script)
                return 0, f"{hashlib.sha256(versions[tokens[tokens.index('--version-id') + 1]]).hexdigest()}  -\n", ""
            raise AssertionError("an unexpected S3 command")

        return OneOffEngine(job)

    def probe(self, shown: Callable[[int, dict[str, Any]], dict[str, Any]]) -> tuple[run_registry.Registry, run_registry.Entry]:
        stack, registry = self.catalog_stack()
        key = f"warehouse/synthetic_{RUN_HEX}"
        entry = registry.add("object", key)
        probe = self.catalog.Probe(entry, "synthetic-workload", BUCKET)
        stack.probes[key] = probe
        with mock.patch.object(gate, "run_command", self.s3({}, shown)):
            self.catalog.write_probe(stack, registry, probe, key)
        return registry, entry

    def test_g4_a_version_listing_counts_only_for_the_probe_s_bucket_and_exact_key(self) -> None:
        registry, entry = self.probe(lambda _number, document: document)
        self.assertEqual("new-version", registry.version_of(entry))

        def held(document: dict[str, Any]) -> dict[str, Any]:
            return {"Key": document["Prefix"], "VersionId": "new-version", "IsLatest": False}

        registry, entry = self.probe(lambda _number, document: document | {"DeleteMarkers": [{**held(document), "VersionId": "a-marker"}]})
        self.assertEqual("new-version", registry.version_of(entry))
        changes: tuple[tuple[str, Callable[[dict[str, Any]], dict[str, Any]]], ...] = (
            ("another bucket", lambda document: document | {"Name": "another-bucket"}),
            ("another prefix", lambda document: document | {"Prefix": "warehouse/"}),
            ("no bucket", lambda document: {key: value for key, value in document.items() if key != "Name"}),
            ("no prefix", lambda document: {key: value for key, value in document.items() if key != "Prefix"}),
            # A page that names one version twice is not whole: whether that version holds an object is not known.
            ("a version as an object and as a marker", lambda document: document | {"Versions": [held(document)], "DeleteMarkers": [held(document)]}),
            ("an object twice", lambda document: document | {"Versions": [held(document)] * 2}),
            ("a marker twice", lambda document: document | {"DeleteMarkers": [{**held(document), "VersionId": "a-marker"}] * 2}),
            ("markers of another form", lambda document: document | {"DeleteMarkers": {}}),
        )
        for which, number in (("before", 1), ("after", 2)):
            for label, change in changes:
                with self.subTest(listing=which, case=label):

                    def shown(seen: int, document: dict[str, Any], number: int = number, change: Any = change) -> dict[str, Any]:
                        return dict(change(document)) if seen == number else document

                    registry, entry = self.probe(shown)
                    self.assertEqual((None, False, [entry]), (registry.version_of(entry), registry.ended(entry), registry.unresolved()))

    def gate_one_off(self, registry: run_registry.Registry, program: list[str], out: str) -> gate.Engine:
        """A genuine one-off of the gate whose command ends with ``program`` and whose engine prints ``out``."""
        entry = registry.add("container", f"identity-{RUN_HEX}-{len(registry.entries('container')) + 1}")
        shell = ["--entrypoint", "sh"] if program[:1] == ["-c"] else []
        words = ["run", "--rm", "--name", entry.name, "--label", entry.label, *shell, "synthetic-image", *program]
        with mock.patch.object(gate, "run_command", OneOffEngine(lambda _words, _stdin: (0, out, ""))):
            return gate.one_off(registry, entry, words, timeout=5)

    def content_read(self, registry: run_registry.Registry, reading: Callable[[str], list[str]], digest: str, version: str) -> gate.Engine:
        """The gate's one-off that reads the content of ``version`` with the command words that ``reading`` gives and whose engine prints ``digest``."""
        return self.gate_one_off(registry, reading(version), digest)

    def test_g4_the_gate_takes_a_listing_and_a_hash_read_only_from_its_own_command_for_that_key_and_version(self) -> None:
        key = f"warehouse/synthetic_{RUN_HEX}"
        page = {"IsTruncated": False, "Name": BUCKET, "Prefix": key}
        before = json.dumps(page | {"Versions": []}) + "\n"
        after = json.dumps(page | {"Versions": [{"Key": key, "VersionId": "new-version"}]}) + "\n"
        digest = f"{PROBE_DIGEST}  -\n"
        listing = list(gate.version_listing(BUCKET, key))

        def own(version: str) -> list[str]:
            return ["-c", gate.version_digest(BUCKET, key, version)]

        cases: tuple[tuple[str, list[str], list[str], Callable[[str], list[str]], bool], ...] = (
            ("the gate's own commands", listing, listing, own, True),
            ("a listing of another key", listing, list(gate.version_listing(BUCKET, "warehouse/")), own, False),
            ("a listing of another bucket", list(gate.version_listing("another-bucket", key)), listing, own, False),
            ("a hash read of another version", listing, listing, lambda _version: ["-c", gate.version_digest(BUCKET, key, "prior-version")], False),
            ("a hash read of another key", listing, listing, lambda version: ["-c", gate.version_digest(BUCKET, "warehouse/", version)], False),
        )
        for label, before_words, after_words, reading, counted in cases:
            with self.subTest(case=label):
                registry, _ = self.pair({})
                entry = registry.add("object", key)
                settled = gate.settle_object(
                    registry,
                    entry,
                    bucket=BUCKET,
                    before=self.gate_one_off(registry, before_words, before),
                    after=self.gate_one_off(registry, after_words, after),
                    read=partial(self.content_read, registry, reading, digest),
                    digest=PROBE_DIGEST,
                    code=0,
                    refused=False,
                )
                self.assertEqual((counted, "new-version" if counted else None), (settled, registry.version_of(entry)))

    # Finding 3: only the gate builds a restart's proof.

    def test_the_static_gate_check_finds_a_runner_that_builds_restarted(self) -> None:
        module = ModuleType("planted")
        module.GATED_CHECKS = {"restart of Trino": ("restart",)}  # type: ignore[attr-defined]
        source = "from tests.fast import proven_gate as gate\ndef steps(registry):\n    return gate.Restarted('a' * 64, 0, True, None)\n"
        self.assertIn((3, "builds Restarted"), static_gate.beside_gate(ast.parse(source), module))

    # Finding 4: a sibling given back uncalled after a rebinding is read again with the siblings that it reaches.

    def test_a_sibling_given_back_uncalled_after_a_rebinding_is_read_again_with_each_sibling_that_it_reaches(self) -> None:
        source = """def outer():
    head = 'import json\\n# '
    def render():
        return head + 'ads(payload)\\n'
    def give():
        return render
    first = render()
    head = 'import json\\nx = json.lo'
    return give
"""
        self.assertEqual([5], exact_reads.loose_reads(ast.parse(source)))


if __name__ == "__main__":
    unittest.main()

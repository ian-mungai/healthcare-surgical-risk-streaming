"""The procedure for the two fault cases on a deployed service (``tests/e2e/deployed_faults.py``): its one-run confirmation code, the identity of the service
that it acts on, and the restore of each case.

The runner is Git-ignored, so each case skips when it is not here. The engine, Trino, Nessie and the live host are stand-ins: nothing runs and nothing is sent.

Failure modes covered here (the runner's docstring numbers them):

- A case acted with no code, with a wrong or used code, with the other case's code, or with a code that an environment variable or a make target gave.
- A case acted on a container other than the confirmed one: a listing or an inspection of another form was taken as an identity, or the service was replaced
  between the preview and the confirmed run, or while the case prepared.
- A command of the Trino case reached another deployed service, or changed Trino outside the pinned phase.
- A check that failed, an error or a stop skipped the restore, or a restore passed although the service did not come back as it was.
- The cleanup removed the tag that the deployed Trino still read.
- The broker was stopped after a control that did not pass, or a container other than the confirmed one was stopped or started.
- A value of a reply reached the console or the record.
"""

from __future__ import annotations

import contextlib
import functools
import hashlib
import io
import json
import os
import shlex
import signal
import tempfile
import time
import unittest
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import yaml

from scripts.process import CompletedProcess, TimeoutExpired, run_command
from tests.e2e.run_record import ROOT
from tests.fast import docker_gate, gate_issued, proven_gate, run_data, run_minimal, run_registry, run_save
from tests.fast.framing_wire import curl_printed
from tests.fast.runner_import import import_runner, present

SKIPPED = "the runners are Git-ignored and not in this checkout"
RUN = "0a1b2c3d"
OLD, NEW = "1" * 64, "2" * 64
SETTINGS = "3" * 64


def pinned_image(service: str) -> str:
    document = yaml.safe_load((ROOT / "compose" / "services" / f"{service}.yml").read_text())
    return str(document["services"][service]["image"])


def inspection(service: str, container: str = OLD, **changes: Any) -> dict[str, Any]:
    found = {
        "id": container,
        "image": pinned_image(service),
        "config_hash": SETTINGS,
        "directory": "/opt/platform/compose",
        "project": "surgical_risk",
        "service": service,
        "running": True,
        "health": "healthy",
        "started": "2026-11-29T00:00:00Z",
        "pinned": "",
    }
    return found | changes


def shaped(template: str, text: str) -> str:
    """The document that the engine gives for ``template``: only the keys that the template names. A reply that is not an object stays as it is."""
    try:
        document = json.loads(text)
    except ValueError:
        return text
    if not isinstance(document, dict):
        return text
    return json.dumps({key: value for key, value in document.items() if f'"{key}":' in template or key == "extra"}) + "\n"


def identity_of(service: str, container: str = OLD) -> dict[str, str]:
    return {"id": container, "image": pinned_image(service), "config_hash": SETTINGS}


class Listing:
    """The engine as the identity reads it: one listing and one inspection."""

    def __init__(self, service: str) -> None:
        self.listed = (0, f"{OLD}\n")
        self.document = (0, json.dumps(inspection(service)) + "\n")
        self.commands: list[list[str]] = []

    def __call__(self, words: list[str]) -> tuple[int, str]:
        self.commands.append(words)
        if words[0] == "ps":
            return self.listed
        code, text = self.document
        return code, shaped(words[2], text)


@unittest.skipUnless(present("deployed_faults"), SKIPPED)
class Identity(unittest.TestCase):
    def test_the_one_healthy_container_of_the_deployed_service_is_its_identity(self) -> None:
        module = import_runner("deployed_faults")
        for service in ("trino", "kafka"):
            with self.subTest(service=service):
                engine = Listing(service)
                self.assertEqual(identity_of(service), module.deployed_identity(engine, service))
                self.assertEqual({"ps", "inspect"}, {words[0] for words in engine.commands})
                self.assertIn("label=com.docker.compose.project=surgical_risk", engine.commands[0])
                self.assertIn(f"label=com.docker.compose.service={service}", engine.commands[0])

    def test_any_other_answer_is_no_identity(self) -> None:
        module = import_runner("deployed_faults")
        base = inspection("trino")
        listings = {
            "a failed listing": (1, f"{OLD}\n"),
            "no container": (0, ""),
            "two containers": (0, f"{OLD}\n{NEW}\n"),
            "a short ID": (0, "111111111111\n"),
            "another form": (0, f"{OLD} trino\n"),
        }
        documents = {
            "a failed inspection": (1, json.dumps(base)),
            "a blank reply": (0, ""),
            "another ID": (0, json.dumps(base | {"id": NEW})),
            "another image": (0, json.dumps(base | {"image": "trinodb/trino:484"})),
            "another Compose folder": (0, json.dumps(base | {"directory": "/srv/compose"})),
            "another project": (0, json.dumps(base | {"project": "p2_spark_trino_0a1b2c3d"})),
            "another service": (0, json.dumps(base | {"service": "kafka"})),
            "stopped": (0, json.dumps(base | {"running": False})),
            "a number for running": (0, json.dumps(base | {"running": 1})),
            "not healthy": (0, json.dumps(base | {"health": "starting"})),
            "no settings hash": (0, json.dumps(base | {"config_hash": ""})),
        }
        for name, answer in listings.items():
            with self.subTest(listing=name):
                engine = Listing("trino")
                engine.listed = answer
                self.assertIsNone(module.deployed_identity(engine, "trino"))
        for name, answer in documents.items():
            with self.subTest(inspection=name):
                engine = Listing("trino")
                engine.document = answer
                self.assertIsNone(module.deployed_identity(engine, "trino"))


class Gate(unittest.TestCase):
    """``main`` with the engine and both cases stood in: what a preview does, and what a confirmed run needs before its case starts."""

    def setUp(self) -> None:
        if not present("deployed_faults"):
            self.skipTest(SKIPPED)
        self.module = import_runner("deployed_faults")
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="faults_gate_")))
        self.engines = {"trino-recreate": Listing("trino"), "kafka-restart": Listing("kafka")}
        self.connected: list[str] = []
        self.ran: list[tuple[str, dict[str, str], bool, str]] = []
        self.out = io.StringIO()
        self.err = io.StringIO()

        def connect(case: str, _folder: Path) -> Listing:
            self.connected.append(case)
            return self.engines[case]

        def case_run(case: str) -> Callable[[dict[str, str], Any], int]:
            def run(confirmed: dict[str, str], _arguments: Any) -> int:
                self.ran.append((case, confirmed, self.module.pending_file(case).exists(), self.out.getvalue()))
                return 0

            return run

        patches = (
            mock.patch.object(self.module, "PENDING", self.folder),
            mock.patch.object(self.module, "connect", connect),
            mock.patch.object(self.module, "host_files_verified", lambda: True),
            mock.patch.dict(self.module.CASE_RUNS, {case: case_run(case) for case in self.engines}),
        )
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)

    def run_main(self, *words: str) -> int:
        with contextlib.redirect_stdout(self.out), contextlib.redirect_stderr(self.err):
            return int(self.module.main(list(words)))

    def preview(self, case: str = "trino-recreate") -> str:
        self.assertEqual(0, self.run_main(case), self.err.getvalue())
        lines = [line for line in self.out.getvalue().splitlines() if line.startswith(self.module.CODE_PREFIX)]
        return lines[-1].removeprefix(self.module.CODE_PREFIX)

    def confirmed(self, case: str, code: str, *extra: str) -> int:
        words = [case, "--confirm", code, *extra]
        if case == "kafka-restart":
            words += ["--landed-cache", "/data/landed"]
        return self.run_main(*words)

    def test_a_preview_names_the_case_changes_nothing_and_keeps_only_the_hash_of_its_code(self) -> None:
        for case, service in (("trino-recreate", "trino"), ("kafka-restart", "kafka")):
            with self.subTest(case=case):
                code = self.preview(case)
                text = self.out.getvalue()
                for words in (f"case: {case}", f"service: the deployed {service}", "expected interruption:", "restore check:", "by hand"):
                    self.assertIn(words, text)
                self.assertIn("no deployed service was changed", text)
                self.assertIn("runs/deployed_faults/ of this checkout", text, "the preview writes its file there, on the host for the broker case")
                self.assertNotIn(OLD, text, "no reply value reaches the console")
                self.assertEqual({"ps", "inspect"}, {words[0] for words in self.engines[case].commands})
                saved = self.module.pending_file(case).read_text()
                self.assertNotIn(code, saved)
                self.assertIn(hashlib.sha256(code.encode()).hexdigest(), saved)
                self.assertGreaterEqual(len(code), 12)
        self.assertEqual([], self.ran)

    def test_each_preview_makes_a_new_code_and_only_the_last_one_counts(self) -> None:
        first, second = self.preview(), self.preview()
        self.assertNotEqual(first, second)
        self.assertEqual(1, self.confirmed("trino-recreate", first))
        self.assertEqual([], self.ran)
        self.assertEqual(0, self.confirmed("trino-recreate", second), self.err.getvalue())

    def test_a_preview_of_a_service_that_has_no_identity_gives_no_code(self) -> None:
        self.engines["trino-recreate"].listed = (0, "")
        self.assertEqual(1, self.run_main("trino-recreate"))
        self.assertNotIn(self.module.CODE_PREFIX, self.out.getvalue())
        self.assertFalse(self.module.pending_file("trino-recreate").exists())

    def test_no_variable_of_the_environment_confirms_and_no_make_target_runs_the_module(self) -> None:
        code = self.preview()
        names = ("CONFIRM", "DEPLOYED_FAULTS_CONFIRM", "MAKEFLAGS", "MAKEOVERRIDES")
        with mock.patch.dict(os.environ, {name: f"CONFIRM={code}" if name.startswith("MAKE") else code for name in names}):
            self.assertEqual(0, self.run_main("trino-recreate"))
        self.assertEqual([], self.ran, "a run with no --confirm is a preview, whatever the environment holds")
        self.assertNotIn("deployed_faults", (ROOT / "Makefile").read_text())

    def test_a_flag_taken_only_as_written_and_a_response_file_are_not_a_code(self) -> None:
        code = self.preview()
        response = self.folder / "words"
        response.write_text(f"--confirm\n{code}\n")
        for words in (["trino-recreate", f"--conf={code}"], ["trino-recreate", f"@{response}"], ["both"], []):
            with self.subTest(words=words), self.assertRaises(SystemExit) as caught:
                self.run_main(*words)
            self.assertEqual(2, caught.exception.code)
        self.assertEqual([], self.ran)

    def test_a_wrong_or_empty_code_reaches_no_engine_and_starts_nothing(self) -> None:
        code = self.preview()
        self.connected.clear()
        for wrong in ("0" * len(code), code[:-1], code.upper() if code.upper() != code else code + "0", " ", "é"):
            with self.subTest(wrong=wrong):
                self.assertEqual(1, self.confirmed("trino-recreate", wrong))
        self.assertEqual(1, self.run_main("trino-recreate", "--confirm", ""))
        self.assertEqual(([], []), (self.ran, self.connected))
        self.assertTrue(self.module.pending_file("trino-recreate").exists(), "a mistyped code does not spend the preview")

    def test_a_confirmed_run_starts_its_case_once_after_the_code_is_spent_and_the_case_is_printed(self) -> None:
        for case, service in (("trino-recreate", "trino"), ("kafka-restart", "kafka")):
            with self.subTest(case=case):
                self.ran.clear()
                code = self.preview(case)
                self.out.seek(0)
                self.out.truncate()
                self.assertEqual(0, self.confirmed(case, code), self.err.getvalue())
                ((ran, confirmed, kept, printed),) = self.ran
                self.assertEqual((case, identity_of(service), False), (ran, confirmed, kept))
                for words in (f"case: {case}", "expected interruption:", "restore check:", "by hand"):
                    self.assertIn(words, printed, "the case is printed before it starts")
                self.assertEqual(1, self.confirmed(case, code), "a code starts one run")
                self.assertEqual(1, len(self.ran))

    def test_the_code_of_one_case_does_not_start_the_other(self) -> None:
        code = self.preview("trino-recreate")
        self.preview("kafka-restart")
        self.assertEqual(1, self.confirmed("kafka-restart", code))
        self.assertEqual([], self.ran)

    def test_a_service_that_changed_since_its_preview_is_not_acted_on_and_the_code_is_spent(self) -> None:
        changes: dict[str, tuple[int, str]] = {
            "replaced": (0, json.dumps(inspection("trino", NEW))),
            "other settings": (0, json.dumps(inspection("trino", config_hash="4" * 64))),
            "not healthy": (0, json.dumps(inspection("trino", health="unhealthy"))),
        }
        for name, document in changes.items():
            with self.subTest(change=name):
                self.engines["trino-recreate"] = engine = Listing("trino")
                code = self.preview()
                engine.listed, engine.document = (0, f"{NEW}\n" if name == "replaced" else f"{OLD}\n"), document
                self.assertEqual(1, self.confirmed("trino-recreate", code))
                self.assertEqual([], self.ran)
                self.assertFalse(self.module.pending_file("trino-recreate").exists())

    def test_a_preview_file_that_cannot_be_removed_starts_nothing(self) -> None:
        code = self.preview()
        with mock.patch.object(self.module.os, "unlink", side_effect=PermissionError):
            self.assertEqual(1, self.confirmed("trino-recreate", code))
        self.assertEqual([], self.ran)

    def test_the_removal_of_the_preview_is_synced_to_disk_before_the_case_starts(self) -> None:
        code = self.preview()
        path = self.module.pending_file("trino-recreate")
        synced: list[tuple[bool, bool, int]] = []
        plain = os.fsync

        def fsync(descriptor: int) -> None:
            folder = os.path.samestat(os.fstat(descriptor), os.stat(path.parent))
            synced.append((folder, path.exists(), len(self.ran)))
            plain(descriptor)

        with mock.patch.object(self.module.os, "fsync", fsync):
            self.assertEqual(0, self.confirmed("trino-recreate", code), self.err.getvalue())
        self.assertIn((True, False, 0), synced, "the folder is synced after the removal and before the case, so a crash cannot bring the code back")

    def test_a_removal_that_cannot_be_synced_to_disk_starts_nothing(self) -> None:
        code = self.preview()
        self.connected.clear()
        with mock.patch.object(self.module.os, "fsync", side_effect=OSError):
            self.assertEqual(1, self.confirmed("trino-recreate", code))
        self.assertEqual(([], []), (self.ran, self.connected), "nothing is read from the host or started")

    def test_a_refused_command_line_never_repeats_a_word_of_it(self) -> None:
        code = self.preview()
        refused = (
            ["trino-recreate", f"--confrim={code}"],
            ["trino-recreate", "--confrim", code],
            ["trino-recreate", code],
            [code],
            ["trino-recreate", "--confirm", code, code],
            ["trino-recreate", "--landed-cache", code],
        )
        for words in refused:
            with self.subTest(words=words):
                self.err.seek(0)
                self.err.truncate()
                with self.assertRaises(SystemExit) as caught:
                    self.run_main(*words)
                self.assertEqual(2, caught.exception.code)
                self.assertNotIn(code, self.err.getvalue() + self.out.getvalue().rsplit(self.module.CODE_PREFIX, 1)[0])
                self.assertTrue(self.err.getvalue().strip(), "a refusal says so in fixed words")
        self.assertEqual([], self.ran)

    def test_a_preview_file_of_another_form_starts_nothing(self) -> None:
        code = self.preview()
        path = self.module.pending_file("trino-recreate")
        good = json.loads(path.read_text())
        for text in ("", "[]", "{", json.dumps(good | {"case": "kafka-restart"}), json.dumps(good | {"extra": 1}), json.dumps({**good, "identity": {}})):
            with self.subTest(text=text[:20]):
                path.write_text(text)
                self.assertEqual(1, self.confirmed("trino-recreate", code))
        self.assertEqual([], self.ran)

    def test_the_landed_cache_belongs_to_the_confirmed_broker_case_alone(self) -> None:
        for words in (["trino-recreate", "--landed-cache", "/data/landed"], ["kafka-restart", "--confirm", "0" * 12]):
            with self.subTest(words=words), self.assertRaises(SystemExit) as caught:
                self.run_main(*words)
            self.assertEqual(2, caught.exception.code)
        self.assertEqual([], self.ran)

    def test_the_broker_case_needs_the_hosts_checkout_to_equal_its_records_before_a_code_is_made_or_spent(self) -> None:
        code = self.preview("kafka-restart")
        self.connected.clear()
        with mock.patch.object(self.module, "host_files_verified", lambda: False):
            self.assertEqual(1, self.confirmed("kafka-restart", code))
            self.assertEqual(1, self.run_main("kafka-restart"))
        self.assertEqual(([], []), (self.ran, self.connected))
        self.assertTrue(self.module.pending_file("kafka-restart").exists())


@unittest.skipUnless(present("deployed_faults"), SKIPPED)
class HostFiles(unittest.TestCase):
    def test_a_checkout_without_the_hosts_records_is_not_verified(self) -> None:
        module = import_runner("deployed_faults")
        self.assertFalse((ROOT / "runner_manifest.json").exists())
        self.assertFalse(module.host_files_verified())


SCHEMA_LISTING = "SHOW SCHEMAS FROM lake_pinned"
QUERY = "q1"
# The real seconds that each read of a container takes on a slow host: more than the health deadline of the restore-fault cases.
SLOW_COMMAND_SECONDS = 0.25


class RunnerClock:
    """The monotonic clock of the Trino case's runners (the faults runner and the catalog proof). It moves only when they sleep or when a case says that a
    command took time, so each deadline is counted in the steps of the run, never in the speed of the machine."""

    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += max(seconds, 0.0)


def docker_time(moment: datetime) -> str:
    """A start time as the engine writes it."""
    return moment.strftime("%Y-%m-%dT%H:%M:%S.%f000Z")


class Host:
    """The live host as the Trino case reaches it (not the catalog proof's local target, so its guard on deployed services holds). It models the deployed Trino
    container: a recreate replaces it, pinned when the command sets the pinned reference, a restart keeps it, and Trino answers its own protocol inside it,
    reached by the service's name (the current container) or by a container's ID (that container alone, and only while it is there)."""

    name = "stand-in host"
    compose_directory = "/opt/platform/compose"
    secrets_directory = "/opt/platform/secrets"
    project = "surgical_risk"

    def __init__(self) -> None:
        self.commands: list[list[str]] = []
        self.timeouts: list[tuple[list[str], float]] = []
        # Round 18 (rule G1): the gate starts the restart and its reads of the engine as ``sudo docker ...`` over this host's SSH (``via``), which
        # ``gate_over_ssh`` hands to ``run``.
        HOSTS[str(id(self))] = self
        self.via = [STAND_IN_SSH, str(id(self))]
        self.container = OLD
        self.pinned = ""
        self.recreates = 0
        self.replacements = 0
        self.started = "2026-01-01T00:00:00.000000000Z"
        # A restore whose reply is this exit code although it took effect, and a restart whose reply is this exit code, after which the start time reads as
        # ``restart_started`` (``None``: the time of the restart).
        self.restore_reply: int | None = None
        self.restart_reply: int | None = None
        self.restart_started: str | None = None
        # The engine cannot show the container's state right before the restart, so the gate sends none.
        self.restart_unread = False
        self.restore_exit = 0
        self.restored_settings = SETTINGS
        self.restored_health = "healthy"
        self.stays_pinned = False
        self.health = "healthy"
        self.settings = SETTINGS
        # The command, "pin", "restart" or "restore", right before whose admission a stop signal arrives.
        self.stop_at = ""
        # The status and body of every schema listing that is asked after the restore's recreate.
        self.restore_listing: tuple[int, str] | None = None
        # The status and body of a next page, by its path.
        self.pages: dict[str, tuple[int, str]] = {}
        # A reply body that replaces every schema listing, and what happens on the host right after a schema listing was answered.
        self.listing_body: str | None = None
        self.after_listing: Callable[[Host], None] | None = None
        # When set, the pinned recreate answers ``pin_reply`` while it is still pending, and it takes effect only after that many listings of the service.
        self.pin_after: int | None = None
        self.pin_reply = 255
        self.pending_pin = ""
        # The real seconds that each read of a container takes, as on a slow or loaded machine.
        self.lag = 0.0
        # A diagnostic that each read of the deployed container writes on standard error beside its whole reply.
        self.warning = ""

    def changing(self) -> list[list[str]]:
        words = {"up", "restart", "stop", "start", "kill", "rm", "down"}
        return [command for command in self.commands if words & set(command)]

    def replace(self) -> None:
        """Another client recreates the deployed Trino on its deployed settings: a new container with the same image, settings and labels."""
        self.replacements += 1
        self.container = f"{0xFEED0000 + self.replacements:064x}"
        self.pinned, self.settings, self.health = "", SETTINGS, "healthy"

    def recreate(self, pin: str) -> None:
        self.recreates += 1
        self.container = f"{self.recreates:064x}"
        self.pinned = pin or (self.pinned if self.stays_pinned else "")
        self.health = "healthy" if pin else self.restored_health
        self.settings = "5" * 64 if pin else self.restored_settings

    def inspection_of(self, template: str) -> str:
        pinned = "yes" if self.pinned and f'"TRINO_PINNED_REF={self.pinned}"' in template else ""
        document = inspection("trino", self.container, config_hash=self.settings, health=self.health, started=self.started, pinned=pinned)
        return shaped(template, json.dumps(document))

    def protocol(self, args: list[str], statement: str | None) -> tuple[int, str, str]:
        if args[:2] == ["docker", "exec"] and args[args.index("curl") - 1] != self.container:
            return 1, "", "Error response from daemon: No such container"
        rows = [["information_schema"], *([["catalog_proof"]] if self.pinned else [])]
        body = json.dumps({"id": QUERY, "data": rows, "stats": {"state": "FINISHED"}})
        if statement is None:
            path = args[-1].partition("8080")[2]
            status, page = self.pages.get(path, (200, ""))
            return 0, curl_printed(status, page), ""
        if statement == SCHEMA_LISTING and self.listing_body is not None:
            body = self.listing_body
        status = 200
        if statement == SCHEMA_LISTING and self.restore_listing is not None and self.recreates == 2:
            status, body = self.restore_listing
        if statement == SCHEMA_LISTING and self.after_listing is not None:
            self.after_listing(self)
        return 0, curl_printed(status, body), ""

    def run(self, args: list[str], *, stdin: str | None = None, timeout: float = 0) -> tuple[int, str, str]:
        if self.lag and args[:2] == ["docker", "inspect"]:
            time.sleep(self.lag)
        pinned = any(word.startswith("TRINO_PINNED_REF=") for word in args)
        kind = ("pin" if pinned else "restore") if "up" in args else "restart" if "restart" in args else ""
        if kind and kind == self.stop_at:
            self.stop_at = ""
            admitted_after_a_stop()
        self.commands.append(list(args))
        self.timeouts.append((list(args), timeout))
        if "curl" in args:
            return self.protocol(args, stdin)
        if "up" in args:
            pin = next((word.partition("=")[2] for word in args if word.startswith("TRINO_PINNED_REF=")), "")
            if not pin and self.restore_exit:
                self.recreates += 1
                return self.restore_exit, "", ""
            if pin and self.pin_after is not None:
                self.pending_pin = pin
                return self.pin_reply, "", "error during connect: unexpected EOF"
            self.recreate(pin)
            if not pin and self.restore_reply is not None:
                return self.restore_reply, "", "error during connect: unexpected EOF"
            return 0, "", ""
        if "restart" in args:
            if args[:2] == ["docker", "restart"] and args[-1] != self.container:
                return 1, "", "Error response from daemon: No such container"
            self.started = docker_time(datetime.now(UTC)) if self.restart_started is None else self.restart_started
            return (0 if self.restart_reply is None else self.restart_reply), "", ""
        if args[:2] == ["docker", "ps"]:
            # The listing by the run's label finds nothing: the run leaves no container.
            labelled = any("surgical-risk.run=" in word for word in args)
            if self.pending_pin and not labelled and self.pin_after is not None:
                self.pin_after -= 1
                if self.pin_after <= 0:
                    pin, self.pending_pin = self.pending_pin, ""
                    self.recreate(pin)
            return 0, "" if labelled else f"{self.container}\n", self.warning
        if args[:2] == ["docker", "inspect"]:
            if args[-1] != self.container:
                return 1, "", "Error response from daemon: No such object"
            if args[3] == "{{.State.Health.Status}}":
                return 0, f"{self.health}\n", self.warning
            if args[3] == proven_gate.STATE_FORMAT and self.restart_unread:
                return 1, "", "error during connect: unexpected EOF"
            if args[3] == proven_gate.STATE_FORMAT:
                labels = {proven_gate.PROJECT_LABEL: self.project, proven_gate.SERVICE_LABEL: "trino"}
                return 0, json.dumps({"Id": self.container, "StartedAt": self.started, "Running": True, "Labels": labels}) + "\n", self.warning
            return 0, self.inspection_of(args[3]), self.warning
        if "ps" in args:
            return 0, f"{self.container}\n", ""
        return 0, "", ""


STAND_IN_SSH = "stand-in-ssh"
HOSTS: dict[str, Host] = {}


def gate_over_ssh(program: str, args: list[str], **options: Any) -> Any:
    """The gate's launcher (``proven_gate.run_command``) for these tests: a command over a stand-in host's SSH goes to that host, as ``sudo <words>``."""
    if program != STAND_IN_SSH:
        return run_command(program, args, **options)
    words = shlex.split(args[-1])
    if words[:1] != ["sudo"]:
        raise AssertionError("a command over SSH without sudo")
    code, out, err = HOSTS[args[0]].run(words[1:], stdin=options.get("input_text"), timeout=options.get("timeout", 0))
    return SimpleNamespace(returncode=code, stdout=out, stderr=err)


def setUpModule() -> None:
    patch = mock.patch.object(proven_gate, "run_command", gate_over_ssh)
    patch.start()
    unittest.addModuleCleanup(patch.stop)


def stop_now() -> None:
    """Send this process the stop signal and let its handler run."""
    os.kill(os.getpid(), signal.SIGTERM)
    for _ in range(100):
        time.sleep(0.001)


def admitted_after_a_stop() -> None:
    """A stop signal that arrives right before a command, then the stop controller's admission of that command, as the project's launcher asks it."""
    stop_now()
    if run_save.STOPS:
        run_save.STOPS[0].admit()


@contextlib.contextmanager
def a_stop_once_the_next_guard_opens(armed: list[bool]) -> Iterator[None]:
    """Send the stop signal right after the next signal guard opens, while ``armed`` holds a mark."""
    plain = run_save.finalization

    @contextlib.contextmanager
    def opened(*arguments: Any, **settings: Any) -> Iterator[Any]:
        with plain(*arguments, **settings) as guard:
            if armed:
                armed.clear()
                stop_now()
            yield guard

    with mock.patch.object(run_save, "finalization", opened):
        yield


@unittest.skipUnless(present("deployed_faults"), SKIPPED)
class LauncherAdmission(unittest.TestCase):
    """A fault's command through the project's real launcher under the stop rule: here a harmless program that leaves a file behind."""

    def launch(self, refuse_after: bool) -> Path:
        module = import_runner("deployed_faults")
        marker = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="faults_admission_"))) / "launched"
        plain = run_save.StopController.admit

        def stop_during_admission(controller: Any) -> int:
            # The signal arrives once the launcher is inside the controller's admission, whatever was checked before.
            stop_now()
            admitted: int = plain(controller)
            return admitted

        def send() -> None:
            with run_save.finalization() as guard:
                if refuse_after:
                    with module.refused_after_a_stop(guard):
                        run_command("touch", [str(marker)], timeout=30)
                else:
                    run_command("touch", [str(marker)], timeout=30)

        previous = signal.signal(signal.SIGTERM, lambda *_: None)
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        with mock.patch.object(run_save.StopController, "admit", stop_during_admission), run_save.stop_rule(), self.assertRaises(run_save.Stopped):
            run_save.run_steps(send)
        return marker

    def test_a_stop_that_arrives_during_the_admission_launches_no_fault_command(self) -> None:
        self.assertFalse(self.launch(refuse_after=True).exists(), "the program was never started")

    def test_a_command_of_the_restores_kind_is_still_launched(self) -> None:
        self.assertTrue(self.launch(refuse_after=False).exists(), "a guard alone admits the command, as the restore's must be")


@unittest.skipUnless(present("deployed_faults"), SKIPPED)
class TrinoCommands(unittest.TestCase):
    def stack(self) -> tuple[Any, Any, Host]:
        module = import_runner("deployed_faults")
        host = Host()
        record = run_minimal.MinimalRecord(
            feature="stand-in", slug="catalog_proof", rerun="none", sources=(Path(str(module.__file__)),), gated=getattr(module, "GATED_CHECKS", None)
        )
        return module, module.TrinoFaultStack(host, record), host

    def test_outside_the_pinned_phase_no_command_changes_a_deployed_service(self) -> None:
        module, stack, host = self.stack()
        for words in (("restart", "trino"), module.TRINO_RECREATE, ("stop", "trino"), ("up", "--detach", "kafka")):
            with self.subTest(words=words), self.assertRaises(RuntimeError):
                stack.compose_run(*words)
        for reference in ("proof_tag_0a1b2c3d", None):
            with self.subTest(reference=reference), self.assertRaises(RuntimeError):
                stack.pin_trino(reference, "")
        self.assertEqual([], host.commands)

    def test_the_pinned_phase_sends_the_recreate_and_the_restart_of_trino_alone(self) -> None:
        module, stack, host = self.stack()
        stack.bind(identity_of("trino"))
        stack.armed = True
        for words in (("stop", "trino"), ("down",), ("restart", "kafka"), ("restart", "trino", "kafka"), ("up", "--detach", "--force-recreate", "trino")):
            with self.subTest(words=words), self.assertRaises(RuntimeError):
                stack.compose_run(*words)
        self.assertEqual([], host.changing())
        self.assertIsNotNone(stack.pin_trino("proof_tag_0a1b2c3d", ""))
        produced = host.container
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="faults_restart_")))
        restarted = stack.restart_trino(run_registry.Registry(folder, RUN), produced)
        self.assertTrue(restarted is not None and restarted.passed and restarted.effect)
        self.assertIsNotNone(stack.recreate(None))
        pinned, restart, restore = host.changing()
        self.assertEqual(["env", "TRINO_PINNED_REF=proof_tag_0a1b2c3d", *stack.compose, *module.TRINO_RECREATE], pinned)
        self.assertEqual(["docker", "restart", produced], restart, "the restart names only the container that the pinned recreate produced")
        self.assertEqual([*stack.compose, *module.TRINO_RECREATE], restore)
        self.assertIn("--no-deps", module.TRINO_RECREATE)
        self.assertEqual("trino", module.TRINO_RECREATE[-1])

    def test_an_identity_reply_with_a_diagnostic_beside_it_refuses_the_change(self) -> None:
        """Reviewer case: a listing and an inspection whose replies are whole but carry a diagnostic on standard error are no identity, so the deployed
        Trino is not taken as the expected container and no change is sent."""
        module, stack, host = self.stack()
        stack.bind(identity_of("trino"))
        stack.armed = True
        host.warning = "WARNING: synthetic diagnostic\n"
        with self.assertRaises(module.Blocked):
            stack.pin_trino("proof_tag_0a1b2c3d", "")
        self.assertEqual([], host.changing())


CASES = ("read_at_tag", "read_only", "exec_transport", "later_write", "restart")


class FakeProof:
    """The catalog proof's cases as the procedure calls them: each notes its call, and the two that change Trino send their command through the stack."""

    calls: list[str] = []
    failing: str = ""
    stopping: str = ""
    write_passes = True
    tag_passes = True
    before_action: Callable[[Any], None] = staticmethod(lambda _host: None)
    hooks: dict[str, Callable[[Any], None]] = {}
    # When a list, what a read through the case's client answered during the later write, or None when it was refused.
    reads: list[Any] | None = None

    def __init__(self, stack: Any, nessie: Any, trino: Any, record: Any, registry: Any, trunk: str, pin_file: str = "") -> None:
        self.stack, self.nessie, self.record, self.registry, self.trunk = stack, nessie, record, registry, trunk
        self.trino = trino
        self.main_start: str | None = None
        self.rows_at_tag = 0

    def note(self, name: str) -> None:
        type(self).calls.append(name)
        if name in self.hooks:
            self.hooks[name](self.stack.target)
        if name == self.stopping:
            os.kill(os.getpid(), signal.SIGTERM)
        if name == self.failing:
            raise OSError("the stand-in failed")

    def first_write(self) -> proven_gate.Proven | None:
        self.note("first_write")
        document = {"branch": "proof", "rows": 10}
        # A claim stands in for the first write's answer: the procedure reads only its document, and the merge and tag are stood in too.
        return proven_gate.Proven(proven_gate.State.CLAIMED, "proof", "b" * 64, document) if self.write_passes else None

    def merge_and_tag(self, first: proven_gate.Proven) -> tuple[str, str] | None:
        self.note("merge_and_tag")
        self.before_action(self.stack.target)
        return ("a" * 64, f"proof_tag_{self.registry.run}") if self.tag_passes else None

    def read_at_tag(self, tag: str, result: dict[str, Any]) -> None:
        self.note("before_pin")
        pinned = self.stack.pin_trino(tag, "")
        self.record.check(
            "Trino at the tag",
            "control",
            "Trino is healthy with its pinned catalog on the tag, lists the table and reads exactly the rows that the job wrote",
            pinned is not None,
        )
        self.note("read_at_tag")

    def read_only(self) -> None:
        self.note("read_only")

    def exec_transport(self) -> None:
        self.note("exec_transport")

    def later_write(self, first: dict[str, Any]) -> None:
        self.note("later_write")
        if self.reads is not None:
            try:
                self.reads.append(self.trino.query(SCHEMA_LISTING))
            except RuntimeError:
                self.reads.append(None)

    def restart(self, tag: str) -> None:
        held = self.stack.container("trino")
        restarted = self.stack.restart_trino(self.registry, held)
        step = "the same Trino container is healthy again within its deadline and reads the same rows and snapshot at the tag"
        self.record.proved("restart of Trino", "control", step, restarted, steps=(proven_gate.restart_step(held),))
        self.note("restart")


class TrinoRun(unittest.TestCase):
    """The whole Trino case under the shared end of a minimal run, with the host, the catalog proof's cases and its cleaner stood in."""

    def setUp(self) -> None:
        if not present("deployed_faults"):
            self.skipTest(SKIPPED)
        self.module = import_runner("deployed_faults")
        self.runs = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="faults_runs_")))
        self.host = Host()
        self.removed: list[tuple[str, ...]] = []
        FakeProof.calls = []
        proof = self.module.catalog_proof
        self.clock = RunnerClock()
        runner_time = SimpleNamespace(monotonic=self.clock.monotonic, sleep=self.clock.sleep)

        def trunk(found: Any) -> None:
            # Round 18 item (a): the record declares the catalog proof's gated checks, so the registry is settled only through the gate.
            gate_issued.owned_branch(found.registry, found.trunk)

        def ready(_stack: Any, record: Any) -> bool:
            # As the real check does, it records a passing observation, so a run that stops after it would pass unless the case says that it acted.
            return bool(record.check("deployed stack", "setup", self.module.UNCHANGED_EXPECTED, True))

        patches = (
            mock.patch.object(self.module, "RUNS", self.runs),
            mock.patch.object(self.module, "time", runner_time),
            mock.patch.object(proof, "time", runner_time),
            mock.patch.object(proof, "Remote", lambda: self.host),
            mock.patch.object(proof, "Proof", FakeProof),
            mock.patch.object(proof, "ExecNessie", lambda _stack: SimpleNamespace(reference=lambda _name: SimpleNamespace(hash="0" * 64))),
            mock.patch.object(proof, "deployed_ready", ready),
            mock.patch.object(proof, "start_private_trunk", trunk),
            mock.patch.object(proof, "host_cleaner", lambda *_: SimpleNamespace(read_back=lambda: not self.removed or self.removed[-1] is not None)),
            mock.patch.object(self.module, "recorded_state", lambda _root: ("a" * 40, "b" * 64)),
            mock.patch.object(run_minimal, "remove_registered", lambda _done, _cleaner, kinds, keep=(): self.removed.append(tuple(kinds))),
        )
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)

    @contextlib.contextmanager
    def fake(self, **settings: Any) -> Iterator[None]:
        with mock.patch.multiple(FakeProof, **settings):
            yield

    def drive(self) -> tuple[int, dict[str, Any]]:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            code = self.module.run_trino(identity_of("trino"), SimpleNamespace(landed_cache=None))
        (record,) = self.runs.glob("*/record.json")
        document = json.loads(record.read_text())
        self.assertNotIn(run_minimal.FORM_CASE, [item["case"] for item in document["observations"]], "the record is withheld")
        return code, document

    def restore_of(self, document: dict[str, Any]) -> dict[str, Any]:
        (found,) = [item for item in document["observations"] if item["case"] == self.module.TRINO_RESTORE_CASE]
        return dict(found)

    def test_the_pinned_cases_run_and_trino_is_restored_before_the_verdict(self) -> None:
        code, document = self.drive()
        self.assertEqual((0, "pass"), (code, document["outcome"]), [item for item in document["observations"] if not item["passed"]])
        self.assertEqual(["first_write", "merge_and_tag", "before_pin", *CASES], FakeProof.calls)
        self.assertEqual(3, len(self.host.changing()), "the pinned recreate, the restart and the restore")
        self.assertEqual("", self.host.pinned)
        self.assertTrue(self.restore_of(document)["passed"])
        self.assertEqual([self.module.catalog_proof.HOST_REMOVAL_ORDER], self.removed)
        journal = (next(self.runs.iterdir()) / "journal.jsonl").read_text()
        self.assertIn(self.module.TRINO_RESTORE_STEP, journal)
        self.assertNotIn(OLD, json.dumps(document))

    def test_a_failed_preparation_recreates_nothing(self) -> None:
        for settings in ({"write_passes": False}, {"tag_passes": False}):
            with self.subTest(settings=settings), self.fake(**settings):
                self.host.commands.clear()
                for folder in self.runs.iterdir():
                    for path in folder.iterdir():
                        path.unlink()
                    folder.rmdir()
                code, document = self.drive()
                self.assertEqual([], self.host.changing())
                self.assertEqual((1, "fail"), (code, document["outcome"]), "a run that never acted on the service proves nothing")

    def test_a_trino_that_was_replaced_while_the_case_prepared_is_not_touched(self) -> None:
        def replace(host: Host) -> None:
            host.container = NEW

        with self.fake(before_action=staticmethod(replace)):
            code, document = self.drive()
        self.assertEqual((1, "fail"), (code, document["outcome"]))
        self.assertEqual([], self.host.changing())
        (found,) = [item for item in document["observations"] if item["case"] == self.module.UNCHANGED_CASE]
        self.assertFalse(found["passed"])
        self.assertNotIn(self.module.TRINO_RESTORE_CASE, [item["case"] for item in document["observations"]])

    def test_an_error_in_any_pinned_case_still_restores_trino(self) -> None:
        for name in CASES:
            with self.subTest(case=name), self.fake(failing=name):
                self.host = Host()
                for record in self.runs.glob("*/record.json"):
                    record.unlink()
                code, document = self.drive()
                self.assertEqual((1, "fail"), (code, document["outcome"]))
                last = self.host.changing()[-1]
                self.assertEqual((["docker"], list(self.module.TRINO_RECREATE)), (last[:1], last[-len(self.module.TRINO_RECREATE) :]))
                self.assertEqual("", self.host.pinned)
                self.assertTrue(self.restore_of(document)["passed"])

    def test_a_stop_in_the_pinned_phase_restores_trino_and_the_run_is_interrupted(self) -> None:
        with self.fake(stopping="read_only"):
            code, document = self.drive()
        self.assertEqual((1, "blocked: interrupted"), (code, document["outcome"]))
        self.assertEqual(["first_write", "merge_and_tag", "before_pin", "read_at_tag", "read_only"], FakeProof.calls)
        self.assertEqual("", self.host.pinned)
        self.assertTrue(self.restore_of(document)["passed"])

    def assert_refused_after_a_replacement(self, hooks: dict[str, Callable[[Any], None]], sent: int) -> None:
        with self.fake(hooks=hooks):
            code, document = self.drive()
        self.assertEqual((1, "fail"), (code, document["outcome"]))
        self.assertEqual(sent, len(self.host.changing()), self.host.changing())
        self.assertFalse(self.restore_of(document)["passed"])
        (kinds,) = self.removed
        self.assertEqual(set(), {"branch", "tag"} & set(kinds))

    def test_a_replacement_before_the_restart_is_neither_restarted_nor_recreated(self) -> None:
        self.assert_refused_after_a_replacement({"later_write": Host.replace}, sent=1)

    def test_a_read_after_a_replacement_is_never_answered_by_the_replacement(self) -> None:
        reads: list[Any] = []
        with self.fake(hooks={"later_write": Host.replace}, reads=reads):
            self.drive()
        self.assertEqual([None], reads, "the case's queries go into the container that it expects, never to the service's name")

    def test_a_replacement_after_the_restart_is_not_recreated_by_the_restore(self) -> None:
        self.assert_refused_after_a_replacement({"restart": Host.replace}, sent=2)

    def test_a_replacement_during_the_restores_reads_leaves_the_restore_failed(self) -> None:
        def replace_while_restoring(host: Host) -> None:
            if host.recreates == 2 and not host.replacements:
                host.replace()

        self.host.after_listing = replace_while_restoring
        code, document = self.drive()
        self.assertEqual((1, "fail"), (code, document["outcome"]))
        self.assertFalse(self.restore_of(document)["passed"], "the recreated container is no longer the deployed service")

    def test_a_schema_listing_that_is_empty_or_cut_off_is_no_baseline_and_nothing_is_changed(self) -> None:
        cut_off = json.dumps({"id": QUERY, "data": [["information_schema"]], "nextUri": f"http://127.0.0.1:8080/v1/statement/executing/{QUERY}/y/1"})
        no_schema = json.dumps({"id": QUERY, "data": [], "stats": {"state": "FINISHED"}})
        for name, body in {"an empty reply": "", "cut off before its end": cut_off, "no information_schema": no_schema}.items():
            with self.subTest(listing=name):
                self.host = Host()
                self.host.listing_body = body
                for record in self.runs.glob("*/record.json"):
                    record.unlink()
                code, document = self.drive()
                self.assertEqual((1, "fail"), (code, document["outcome"]))
                self.assertEqual([], self.host.changing(), "an unusable baseline refuses the case before it acts")

    def test_a_restore_listing_that_is_incomplete_refused_or_of_another_shape_does_not_pass(self) -> None:
        listed: dict[str, Any] = {"id": QUERY, "data": [["information_schema"]], "stats": {"state": "FINISHED"}}
        replies = {
            "a continuation of another form": (200, listed | {"nextUri": 5}),
            "an extra column": (200, listed | {"data": [["information_schema", "numbers"]]}),
            "a success shaped HTTP 503": (503, listed),
        }
        for name, (status, document) in replies.items():
            with self.subTest(reply=name):
                self.host = Host()
                self.host.restore_listing = (status, json.dumps(document))
                for record in self.runs.glob("*/record.json"):
                    record.unlink()
                self.removed.clear()
                code, saved = self.drive()
                self.assertEqual((1, "fail"), (code, saved["outcome"]))
                self.assertFalse(self.restore_of(saved)["passed"])
                (kinds,) = self.removed
                self.assertEqual(set(), {"branch", "tag"} & set(kinds))

    def test_a_restore_listing_that_continues_in_another_query_does_not_pass(self) -> None:
        first = {"id": QUERY, "data": [["information_schema"]], "stats": {"state": "RUNNING"}}
        cases = {"another query's address": ("q2", "q2"), "another query's page at this query's address": (QUERY, "q2")}
        for name, (address, answered) in cases.items():
            with self.subTest(continuation=name):
                self.host = Host()
                path = f"/v1/statement/executing/{address}/y/1"
                self.host.restore_listing = (200, json.dumps(first | {"nextUri": f"http://127.0.0.1:8080{path}"}))
                self.host.pages = {path: (200, json.dumps({"id": answered, "stats": {"state": "FINISHED"}}))}
                for record in self.runs.glob("*/record.json"):
                    record.unlink()
                self.removed.clear()
                code, saved = self.drive()
                self.assertEqual((1, "fail"), (code, saved["outcome"]))
                self.assertFalse(self.restore_of(saved)["passed"])
                (kinds,) = self.removed
                self.assertEqual(set(), {"branch", "tag"} & set(kinds))

    def test_a_restore_that_did_not_bring_trino_back_as_it_was_fails_and_keeps_the_references(self) -> None:
        self.assert_each_restore_fault_fails(lag=0.0)

    def test_a_restore_fault_is_judged_the_same_when_each_read_of_a_container_is_slow(self) -> None:
        self.assert_each_restore_fault_fails(lag=SLOW_COMMAND_SECONDS)

    def assert_each_restore_fault_fails(self, lag: float) -> None:
        """Each restore that does not bring Trino back as it was fails and keeps the references, also when each read of a container takes ``lag`` seconds
        of real time, as on a loaded machine."""
        faults: dict[str, dict[str, Any]] = {
            "the recreate failed": {"restore_exit": 1},
            "not healthy": {"restored_health": "unhealthy"},
            "other settings": {"restored_settings": "6" * 64},
            "still pinned": {"stays_pinned": True},
        }
        for name, changes in faults.items():
            with self.subTest(fault=name), mock.patch.object(self.module.catalog_proof, "HEALTH_DEADLINE_SECONDS", 0.2):
                with mock.patch.object(self.module.catalog_proof, "HEALTH_POLL_SECONDS", 0.05):
                    self.host = Host()
                    self.host.lag = lag
                    for key, value in changes.items():
                        setattr(self.host, key, value)
                    for record in self.runs.glob("*/record.json"):
                        record.unlink()
                    self.removed.clear()
                    code, document = self.drive()
                self.assertEqual((1, "fail"), (code, document["outcome"]))
                found = self.restore_of(document)
                self.assertFalse(found["passed"])
                self.assertIn("by hand", found["expected"])
                (kinds,) = self.removed
                self.assertEqual(set(), {"branch", "tag"} & set(kinds), "the deployed Trino may still read the run's tag")

    @contextlib.contextmanager
    def short_deadlines(self) -> Iterator[None]:
        with (
            mock.patch.object(self.module.catalog_proof, "HEALTH_DEADLINE_SECONDS", 3.0),
            mock.patch.object(self.module.catalog_proof, "HEALTH_POLL_SECONDS", 0.05),
            mock.patch.object(self.module, "SETTLE_SECONDS", 1.0, create=True),
        ):
            yield

    def test_a_pin_whose_reply_is_lost_and_has_no_effect_is_not_certified_and_keeps_the_references(self) -> None:
        self.host.pin_after = 10**9
        with self.short_deadlines():
            code, document = self.drive()
        self.assertEqual((1, "fail"), (code, document["outcome"]))
        self.assertEqual(1, len(self.host.changing()), "no recreate follows a command whose end is not known")
        found = self.restore_of(document)
        self.assertFalse(found["passed"])
        self.assertIn("by hand", found["expected"])
        (kinds,) = self.removed
        self.assertEqual(set(), {"branch", "tag"} & set(kinds), "the pending recreate can still pin Trino to the run's tag")

    def test_a_pin_whose_reply_is_lost_is_settled_by_its_effect_before_the_restore(self) -> None:
        self.host.pin_after = 3
        with self.short_deadlines():
            _, document = self.drive()
        self.assertTrue(self.restore_of(document)["passed"], document["observations"])
        self.assertEqual("", self.host.pinned)
        self.assertEqual("", self.host.pending_pin)

    def test_a_pin_that_fails_with_no_engine_answer_while_it_is_pending_is_not_settled(self) -> None:
        self.host.pin_after, self.host.pin_reply = 10**9, 1
        with self.short_deadlines():
            code, document = self.drive()
        self.assertEqual((1, "fail"), (code, document["outcome"]))
        self.assertEqual(1, len(self.host.changing()), "no recreate follows a command whose end is not known")
        self.assertFalse(self.restore_of(document)["passed"])
        (kinds,) = self.removed
        self.assertEqual(set(), {"branch", "tag"} & set(kinds), "the pending recreate can still pin Trino to the run's tag")

    def test_a_restore_passes_only_when_its_own_recreate_exits_0(self) -> None:
        for reply in (255, 1):
            with self.subTest(reply=reply), self.short_deadlines():
                self.host = Host()
                self.host.restore_reply = reply
                for record in self.runs.glob("*/record.json"):
                    record.unlink()
                self.removed.clear()
                code, document = self.drive()
                self.assertEqual((1, "fail"), (code, document["outcome"]))
                self.assertEqual("", self.host.pinned, "the recreate took effect")
                self.assertFalse(self.restore_of(document)["passed"])
                (kinds,) = self.removed
                self.assertEqual(set(), {"branch", "tag"} & set(kinds))

    def test_a_lost_restart_is_not_settled_by_a_start_time_that_is_blank_unreadable_or_before_the_restart(self) -> None:
        stale = "2026-01-02T00:00:00.000000000Z"
        for started in ("", "restarted", "2026-13-99T00:00:00Z", stale):
            with self.subTest(started=started), self.short_deadlines():
                self.host = Host()
                self.host.restart_reply, self.host.restart_started = 255, started
                for record in self.runs.glob("*/record.json"):
                    record.unlink()
                _, document = self.drive()
                self.assertEqual(2, len(self.host.changing()), "no recreate follows a restart whose end is not known")
                self.assertFalse(self.restore_of(document)["passed"])

    def test_a_lost_restart_is_not_settled_by_a_time_that_is_not_after_the_start_before_it(self) -> None:
        self.host.started, self.host.restart_reply = "2099-01-01T00:00:00.000000000Z", 255
        with self.short_deadlines():
            _, document = self.drive()
        self.assertEqual(2, len(self.host.changing()))
        self.assertFalse(self.restore_of(document)["passed"])

    def test_a_lost_restart_is_settled_by_a_start_time_after_the_restart(self) -> None:
        self.host.restart_reply = 255
        with self.short_deadlines():
            _, document = self.drive()
        self.assertEqual(3, len(self.host.changing()))
        self.assertTrue(self.restore_of(document)["passed"], document["observations"])

    def test_a_restart_that_the_gate_did_not_send_leaves_nothing_to_wait_for_and_the_restore_runs(self) -> None:
        self.host.restart_unread = True
        with self.short_deadlines():
            code, document = self.drive()
        self.assertEqual((1, "fail"), (code, document["outcome"]))
        self.assertEqual(["up", "up"], [next(word for word in words if word in ("up", "restart")) for words in self.host.changing()], "the pin and the restore")
        self.assertTrue(self.restore_of(document)["passed"], document["observations"])

    def drive_with_a_stop(self) -> tuple[int, dict[str, Any]]:
        previous = signal.signal(signal.SIGTERM, lambda *_: None)
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        code, document = self.drive()
        self.assertEqual((1, "blocked: interrupted"), (code, document["outcome"]))
        return code, document

    def test_a_stop_at_the_admission_of_the_pin_sends_no_change(self) -> None:
        self.host.stop_at = "pin"
        _, document = self.drive_with_a_stop()
        self.assertEqual([], self.host.changing(), "a stop before the admission sends neither the pin nor a restore")
        self.assertNotIn(self.module.TRINO_RESTORE_CASE, [item["case"] for item in document["observations"]])

    def test_a_stop_right_after_the_pins_guard_opens_sends_no_change(self) -> None:
        armed: list[bool] = []
        with a_stop_once_the_next_guard_opens(armed), self.fake(hooks={"before_pin": lambda _host: armed.append(True)}):
            self.drive_with_a_stop()
        self.assertEqual([], self.host.changing())

    def test_a_stop_at_the_admission_of_the_restart_sends_only_the_restore_after_the_pin(self) -> None:
        self.host.stop_at = "restart"
        _, document = self.drive_with_a_stop()
        self.assertEqual(["up", "up"], [next(word for word in words if word in ("up", "restart")) for words in self.host.changing()])
        self.assertTrue(self.restore_of(document)["passed"], document["observations"])

    def test_a_stop_at_the_admission_of_the_restore_still_restores(self) -> None:
        self.host.stop_at = "restore"
        _, document = self.drive_with_a_stop()
        self.assertEqual(3, len(self.host.changing()))
        self.assertTrue(self.restore_of(document)["passed"], document["observations"])

    def test_a_stop_before_the_first_change_of_trino_sends_no_change(self) -> None:
        with self.fake(stopping="before_pin"):
            code, document = self.drive()
        self.assertEqual((1, "blocked: interrupted"), (code, document["outcome"]))
        self.assertEqual([], self.host.changing(), "nothing was sent, so nothing is recreated")

    def test_a_restore_whose_last_read_answers_after_the_deadline_does_not_pass(self) -> None:
        def slow_while_restoring(host: Host) -> None:
            if host.recreates == 2:
                self.clock.sleep(3.2)

        self.host.after_listing = slow_while_restoring
        with self.short_deadlines():
            code, document = self.drive()
        self.assertEqual((1, "fail"), (code, document["outcome"]))
        self.assertFalse(self.restore_of(document)["passed"])

    def test_every_command_of_the_restore_gets_only_the_time_that_the_restore_has_left(self) -> None:
        marks: list[int] = []
        with self.short_deadlines(), self.fake(hooks={"restart": lambda host: marks.append(len(host.timeouts))}):
            _, document = self.drive()
        self.assertTrue(self.restore_of(document)["passed"], document["observations"])
        restore = [pair for pair in self.host.timeouts[marks[0] :] if "surgical-risk.run=" not in " ".join(pair[0])]
        self.assertTrue(any("curl" in words for words, _ in restore))
        self.assertEqual([], [(words[:3], timeout) for words, timeout in restore if not 0 < timeout <= 3.0])


@unittest.skipUnless(present("catalog_proof"), SKIPPED)
class ReusedCatalogReads(unittest.TestCase):
    """The catalog proof's cases that the Trino case reuses compare two reads: two empty replies are no match."""

    def proof(self, rows: list[list[Any]], snapshot: int | None) -> tuple[Any, Any]:
        module = import_runner("catalog_proof")
        record = run_minimal.MinimalRecord(
            feature="t", slug="catalog_proof", rerun="none", sources=(Path(str(module.__file__)),), gated=getattr(module, "GATED_CHECKS", None)
        )
        proof = module.Proof.__new__(module.Proof)
        proof.record = record
        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="faults_reads_")))
        self.registry = run_registry.Registry(folder, RUN)
        proof.registry = self.registry
        record.bind(self.registry)
        host = Host()
        proof.stack = SimpleNamespace(
            target=module.Local(folder, folder, f"p-{RUN}"),
            words=lambda *arguments: ["compose", *arguments],
            gated=self.gated,
            restart_trino=lambda registry, held: proven_gate.restart(registry, held, project=host.project, service="trino", timeout=1, via=host.via),
            wait_healthy=lambda *_: 1.0,
            container=lambda _service: host.container,
        )
        proof.trino_rows, proof.trino_snapshot = lambda _: rows, lambda _: snapshot
        proof.trino = SimpleNamespace(query=lambda _sql: rows)
        return module, proof

    def gated(self, words: list[str], **_: Any) -> proven_gate.Engine:
        """The local stack's restart of its own Trino, which the gate runs: a stand-in of the gate's command that exits 0."""
        with mock.patch.object(proven_gate, "run_command", return_value=SimpleNamespace(returncode=0, stdout="", stderr="")):
            return proven_gate.engine(self.registry, words, timeout=1)

    def issued(self, proof: Any) -> tuple[proven_gate.Proven, proven_gate.Confirmed]:
        """The later write's owned answer and its confirmed merge, which the gate issued for the registry of this case, to which the record is bound."""
        registry = self.registry
        answer = gate_issued.owned_branch(registry, f"proof_later_{RUN}", {"rows": 25, "snapshot_id": 9})
        return answer, gate_issued.confirmed_merge(registry, f"proof_later_{RUN}", proof.trunk)

    def client(self, replies: Callable[[str], tuple[int, dict[str, Any]]]) -> tuple[Any, Any]:
        """The catalog proof's own client inside the Trino container, over a stand-in that answers each statement with ``replies``."""
        module, proof = self.proof([], None)

        def trino_curl(_arguments: list[str], stdin: str | None) -> tuple[int, str, str]:
            status, document = replies(str(stdin))
            return 0, curl_printed(status, json.dumps(document)), ""

        proof.stack.trino_curl = trino_curl
        proof.trino = module.ExecTrino(proof.stack)
        del proof.trino_rows, proof.trino_snapshot
        return module, proof

    @staticmethod
    def page(rows: list[Any], state: str = "FINISHED") -> tuple[int, dict[str, Any]]:
        return 200, {"id": QUERY, "data": rows, "stats": {"state": state}}

    def held(self, proof: Any, case: Callable[[], None]) -> list[bool]:
        with contextlib.suppress(RuntimeError):
            case()
        return [item.passed for item in proof.record.observations]

    def test_a_page_that_did_not_finish_or_rows_of_another_shape_pass_no_restart_check(self) -> None:
        cases: dict[str, tuple[str, list[Any]]] = {
            "finished": ("FINISHED", [[1, 1]]),
            "no end": ("RUNNING", [[1, 1]]),
            "one column": ("FINISHED", [[1]]),
            "texts": ("FINISHED", [["1", "1"]]),
        }
        for name, (state, rows) in cases.items():
            with self.subTest(reply=name):

                def replies(sql: str, state: str = state, rows: list[Any] = rows) -> tuple[int, dict[str, Any]]:
                    return self.page([[7]]) if "snapshot_id" in sql else self.page(rows, state)

                _, proof = self.client(replies)
                found = self.held(proof, functools.partial(proof.restart, "tag"))
                self.assertEqual([True] if name == "finished" else [], [passed for passed in found if passed])

    def test_a_page_that_did_not_finish_or_rows_of_another_shape_pass_no_client_comparison(self) -> None:
        cases = {"finished": ("FINISHED", [[1, 1]]), "no end": ("RUNNING", [[1, 1]]), "one column": ("FINISHED", [[1]])}
        for name, (state, rows) in cases.items():
            with self.subTest(reply=name):
                module = import_runner("catalog_proof")
                denied = (200, {"id": QUERY, "error": {"errorName": "PERMISSION_DENIED", "message": "x"}, "stats": {"state": "FAILED"}})

                def replies(sql: str, state: str = state, rows: list[Any] = rows, module: Any = module, denied: Any = denied) -> tuple[int, dict[str, Any]]:
                    return denied if sql in module.WRITES.values() else self.page(rows, state)

                _, proof = self.client(replies)
                self.assertEqual([True] if name == "finished" else [], [found for found in self.held(proof, proof.exec_transport) if found])

    def in_turn(self, first: list[Any], later: list[Any], snapshot: list[Any] | None = None) -> Callable[[str], tuple[int, dict[str, Any]]]:
        """Trino's replies when the first read of the table gives ``first`` and each later one ``later``, and each snapshot read ``snapshot``."""
        asked: list[str] = []

        def replies(sql: str) -> tuple[int, dict[str, Any]]:
            if "snapshot_id" in sql:
                return self.page([[7]] if snapshot is None else snapshot)
            asked.append(sql)
            return self.page(first if len(asked) == 1 else later)

        return replies

    def test_a_restart_read_of_other_types_is_not_the_same_rows(self) -> None:
        for name, later, passed in (("the same", [[1, 1]], True), ("a bool and a float", [[True, 1.0]], False)):
            with self.subTest(after=name):
                _, proof = self.client(self.in_turn([[1, 1]], later))
                found = self.held(proof, functools.partial(proof.restart, "tag"))
                self.assertEqual([True] if passed else [False], found)

    def test_a_snapshot_is_exactly_one_whole_number(self) -> None:
        snapshots: dict[str, list[Any]] = {
            "one whole number": [[7]],
            "two rows and columns": [[7, 1], [8, 2]],
            "two columns": [[7, 1]],
            "two rows": [[7], [8]],
            "a float": [[7.0]],
            "a bool": [[True]],
            "a text": [["7"]],
        }
        for name, snapshot in snapshots.items():
            with self.subTest(snapshot=name):
                _, proof = self.client(self.in_turn([[1, 1]], [[1, 1]], snapshot))
                found = self.held(proof, functools.partial(proof.restart, "tag"))
                self.assertEqual([True] if name == "one whole number" else [False], found)

    def test_a_client_comparison_of_other_types_does_not_match(self) -> None:
        for name, through, passed in (("the same", [[1, 1]], True), ("a bool and a float", [[True, 1.0]], False)):
            with self.subTest(through=name):
                module = import_runner("catalog_proof")
                replies = self.in_turn([[1, 1]], through)
                denied = (200, {"id": QUERY, "error": {"errorName": "PERMISSION_DENIED", "message": "x"}, "stats": {"state": "FAILED"}})

                def answer(sql: str, module: Any = module, replies: Any = replies, denied: Any = denied) -> tuple[int, dict[str, Any]]:
                    found: tuple[int, dict[str, Any]] = denied if sql in module.WRITES.values() else replies(sql)
                    return found

                _, proof = self.client(answer)
                self.assertEqual([passed], self.held(proof, proof.exec_transport))

    def test_rows_at_the_tag_of_other_types_are_not_the_rows_written(self) -> None:
        for name, rows, passed in (("the same", [[1, 1]], True), ("a bool and a float", [[True, 1.0]], False)):
            with self.subTest(rows=name):

                def replies(sql: str, rows: list[Any] = rows) -> tuple[int, dict[str, Any]]:
                    return self.page([["numbers"]]) if sql.startswith("SHOW TABLES") else self.page(rows)

                _, proof = self.client(replies)
                proof.stack.pin_trino = lambda *_: 1.0
                proof.pin_file = ""
                proof.trino_snapshot, proof.table_snapshot = lambda _: 7, lambda _: 7
                proof.main_after_merge = lambda _: None
                proof.read_at_tag("tag", {"rows": 1, "snapshot_id": 7})
                self.assertEqual(passed, proof.record.observations[0].passed, proof.record.observations[0].observed)

    def test_rows_on_main_of_other_types_are_not_the_rows_written(self) -> None:
        for name, rows, passed in (("the same", [[1, 1]], True), ("a bool and a float", [[True, 1.0]], False)):
            with self.subTest(rows=name):

                def replies(_sql: str, rows: list[Any] = rows) -> tuple[int, dict[str, Any]]:
                    return self.page(rows)

                _, proof = self.client(replies)
                proof.trunk = "main"
                proof.main_after_merge([[1, 1]])
                self.assertEqual([passed], [item.passed for item in proof.record.observations])

    def test_the_later_writes_rows_on_main_of_other_types_are_not_its_rows(self) -> None:
        # The rows that the job writes for 25 rows (``written_rows``); the plant gives its first row as a bool and a float of the same values.
        written = import_runner("catalog_proof").written_rows(25)
        for name, rows, passed in (("whole numbers", written, True), ("a bool and a float", [[True, 1.0], *written[1:]], False)):
            with self.subTest(rows=name):

                def replies(sql: str, rows: list[Any] = rows) -> tuple[int, dict[str, Any]]:
                    if "snapshot_id" in sql:
                        return self.page([[7]])
                    return self.page([[1, 1]] if "lake_pinned" in sql else rows)

                _, proof = self.client(replies)
                proof.trunk, proof.merged_hash, proof.suffix = "main", "old", RUN
                answer, merge = self.issued(proof)
                proof.run_job = lambda *_, answer=answer: (0, answer, 0.0)
                proof.named_head = lambda *_: "a" * 64
                proof.confirm_private = lambda *_: True
                proof.merge_into_trunk = lambda *_, merge=merge, **__: merge
                proof.table_snapshot = lambda _: 9
                proof.later_write({"rows": 1, "snapshot_id": 7})
                (found,) = proof.record.observations
                self.assertEqual(passed, found.passed, found.observed)

    def test_a_row_count_of_another_type_is_not_the_count_at_the_tag(self) -> None:
        for name, counted, passed in (("a whole number", [[10]], True), ("a float", [[10.0]], False), ("two columns", [[10, 1]], False)):
            with self.subTest(count=name):
                module = import_runner("catalog_proof")
                denied = (200, {"id": QUERY, "error": {"errorName": "PERMISSION_DENIED", "message": "x"}, "stats": {"state": "FAILED"}})

                def replies(sql: str, module: Any = module, denied: Any = denied, counted: list[Any] = counted) -> tuple[int, dict[str, Any]]:
                    return denied if sql in module.WRITES.values() else self.page(counted)

                _, proof = self.client(replies)
                proof.rows_at_tag = 10
                self.assertEqual([passed], self.held(proof, proof.read_only))

    def test_a_refusal_that_comes_with_another_status_than_200_is_no_refusal_of_trinos(self) -> None:
        for case in ("read_only", "exec_transport"):
            for status, passed in ((200, True), (503, False)):
                with self.subTest(case=case, status=status):
                    module = import_runner("catalog_proof")
                    body = {"id": QUERY, "error": {"errorName": "PERMISSION_DENIED", "message": "x"}, "stats": {"state": "FAILED"}}

                    def replies(sql: str, module: Any = module, refusal: Any = (status, body), case: str = case) -> tuple[int, dict[str, Any]]:
                        found: tuple[int, dict[str, Any]] = refusal if sql in module.WRITES.values() else self.page([[10]] if case == "read_only" else [[1, 1]])
                        return found

                    _, proof = self.client(replies)
                    proof.rows_at_tag = 10
                    self.assertEqual([passed], self.held(proof, getattr(proof, case)))

    def test_rows_at_the_tag_of_another_shape_pass_no_later_write(self) -> None:
        cases: dict[str, tuple[list[Any], bool]] = {"two numbers": ([[1, 1]], True), "one column": ([[1]], False), "no row": ([[]], False)}
        for name, (rows, passed) in cases.items():
            with self.subTest(rows=name):

                def replies(sql: str, rows: list[Any] = rows) -> tuple[int, dict[str, Any]]:
                    return self.page([[7]]) if "snapshot_id" in sql else self.page(rows)

                _, proof = self.client(replies)
                proof.trunk, proof.merged_hash, proof.suffix = "proof_trunk", "old", RUN
                answer, merge = self.issued(proof)
                proof.run_job = lambda *_, answer=answer: (0, answer, 0.0)
                proof.named_head = lambda *_: "a" * 64
                proof.confirm_private = lambda *_: True
                proof.merge_into_trunk = lambda *_, merge=merge, **__: merge
                proof.table_snapshot = lambda _: 9
                proof.later_write({"rows": 1, "snapshot_id": 7})
                (found,) = proof.record.observations
                self.assertEqual(passed, found.passed, found.observed)

    def test_the_tables_at_the_tag_are_taken_only_in_their_one_column(self) -> None:
        for tables, passed in (([["numbers"]], True), ([["numbers", "other"]], False)):
            with self.subTest(tables=tables):

                def replies(sql: str, tables: list[Any] = tables) -> tuple[int, dict[str, Any]]:
                    return self.page(tables) if sql.startswith("SHOW TABLES") else self.page([[1, 1]])

                _, proof = self.client(replies)
                proof.stack.pin_trino = lambda *_: 1.0
                proof.pin_file = ""
                proof.trino_snapshot, proof.table_snapshot = lambda _: 7, lambda _: 7
                proof.main_after_merge = lambda _: None
                proof.read_at_tag("tag", {"rows": 1, "snapshot_id": 7})
                self.assertEqual(passed, proof.record.observations[0].passed, proof.record.observations[0].observed)

    def test_two_empty_reads_of_the_restarted_trino_do_not_match(self) -> None:
        for rows, snapshot, passed in (([[1, 1]], 7, True), ([], None, False), ([], 7, False), ([[1, 1]], None, False)):
            with self.subTest(rows=rows, snapshot=snapshot):
                _, proof = self.proof(rows, snapshot)
                proof.restart("tag")
                (found,) = proof.record.observations
                self.assertEqual(passed, found.passed, found.observed)

    def test_two_empty_replies_of_the_two_clients_do_not_match(self) -> None:
        for rows, passed in (([[1, 1]], True), ([], False)):
            with self.subTest(rows=rows):
                module, proof = self.proof(rows, 7)

                def query(sql: str, rows: list[list[Any]] = rows, module: Any = module) -> list[list[Any]]:
                    if sql in module.WRITES.values():
                        raise module.TrinoError("refused", error_name="PERMISSION_DENIED")
                    return rows

                with mock.patch.object(module, "ExecTrino", lambda _stack, query=query: SimpleNamespace(query=query)):
                    proof.exec_transport()
                (found,) = proof.record.observations
                self.assertEqual(passed, found.passed, found.observed)


@unittest.skipUnless(present("deployed_faults"), SKIPPED)
class Broker(unittest.TestCase):
    # The stand-in of the launcher that the stack's gate starts through (``stack``).
    launch: Callable[..., CompletedProcess[str]]

    def stack(self) -> tuple[Any, Any, list[list[str]], dict[str, Any]]:
        module = import_runner("deployed_faults")
        work = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="faults_broker_")))
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="faults_registry_"))), RUN)
        record = run_minimal.MinimalRecord(
            feature="stand-in", slug="stream_host", rerun="none", sources=(Path(str(module.__file__)),), gated=getattr(module, "GATED_CHECKS", None)
        )
        stack = module.KafkaFaultStack(record, registry, "replay:test", "spark:test", work, work, work, confirmed=identity_of("kafka"))
        topics = "".join(f"{name}\n" for name in module.stream_host.topic_rows())
        state: dict[str, Any] = {"container": OLD, "running": True, "health": "healthy", "stops": True, "topics": topics}
        sent: list[list[str]] = []

        def launch(program: str, arguments: Any, **settings: Any) -> CompletedProcess[str]:
            self.assertEqual(("sudo", ["-n", "docker", "--host"]), (program, arguments[:3]))
            words = list(arguments[4:])
            sent.append(words)
            if words[0] == "exec":
                state.setdefault("exec_timeouts", []).append(settings.get("timeout"))
            if words[0] == state.get("stop_signal_at"):
                state["stop_signal_at"] = ""
                state["running"] = state["running"] and not state.get("stopped_by_another")
                try:
                    admitted_after_a_stop()
                except BaseException:
                    sent.pop()
                    raise
            if words[0] == "stop" and state.get("stop_reply_lost"):
                # The client lost the reply. The engine goes on with the stop, which takes effect after some more reads of the broker, or later.
                state["stop_pending"] = state["stop_reply_lost"]
                if state.get("stop_exit") is not None:
                    return CompletedProcess(words, state["stop_exit"], "", "error during connect: unexpected EOF")
                raise TimeoutExpired(["docker"], settings.get("timeout", 0))
            if words[0] == "inspect" and state.get("stop_pending"):
                state["stop_pending"] -= 1
                if state["stop_pending"] == 0:
                    state["running"] = False
            if words[0] == "exec":
                # The broker's tool inside one container: only the one that is there answers, with its own topics.
                if words[1] != state["container"]:
                    return CompletedProcess(words, 1, "", "Error response from daemon: No such container")
                return CompletedProcess(words, 0, str(state["topics"]), "")
            if words[0] == "compose":
                return CompletedProcess(words, 0, "", "")
            if words[0] == "ps":
                return CompletedProcess(words, 0, f"{state['container']}\n", "")
            if words[0] in ("stop", "start"):
                state["running"] = words[0] == "start" if state["stops"] else True
                return CompletedProcess(words, 0, "", "")
            running = "true" if state["running"] else "false"
            if words[2] == "{{.Id}}":
                # The gate's own read right before a stop or a start of the confirmed container.
                return CompletedProcess(words, 0, f"{state['container']}\n", "")
            if words[2] == stack_module.BROKER_STATE_FORMAT:
                return CompletedProcess(words, 0, f"{words[-1]} {running}\n", "")
            if words[2] == stack_module.BROKER_HEALTH_FORMAT:
                return CompletedProcess(words, 0, f"{words[-1]} {running} {state['health']}\n", "")
            document = inspection("kafka", state["container"], running=state["running"], health=state["health"])
            return CompletedProcess(words, 0, shaped(words[2], json.dumps(document)), "")

        stack_module = import_runner("stream_features")
        # The host's Docker stands at the launcher, so that what the case's stack and the gate add to each command is exercised.
        self.launch = launch
        self.enterContext(mock.patch.object(module.stream_host, "run_command", lambda *given, **settings: self.launch(*given, **settings)))
        return module, stack, sent, state

    @staticmethod
    def changing(sent: list[list[str]]) -> list[list[str]]:
        return [words for words in sent if words[0] not in ("ps", "inspect", "exec")]

    def test_only_the_confirmed_container_is_stopped_and_started_again_by_its_id(self) -> None:
        module, stack, sent, _ = self.stack()
        with mock.patch.object(module.stream_host, "broker_topics", lambda: {"replay_events", "feature_ready"}):
            stack.stop_broker(60)
            stack.start_broker(60)
        self.assertEqual([["stop", OLD], ["start", OLD]], self.changing(sent))

    def test_a_broker_replaced_right_before_the_stop_is_refused_by_the_gate_and_nothing_is_restored(self) -> None:
        module, stack, sent, state = self.stack()
        plain = self.launch

        def launch(program: str, arguments: Any, **settings: Any) -> CompletedProcess[str]:
            if "{{.Id}}" in arguments:
                state["container"] = NEW
            return plain(program, arguments, **settings)

        self.launch = launch
        with self.assertRaises(docker_gate.GateRefused):
            stack.stop_broker(60)
        self.assertEqual((None, False), (stack.broker_identity, stack.stop_unsettled))
        with self.assertRaises(module.Blocked):
            stack.start_broker(60)
        self.assertEqual([], self.changing(sent))

    def test_a_broker_that_is_not_the_confirmed_one_is_neither_stopped_nor_started(self) -> None:
        for change in ({"container": NEW}, {"health": "unhealthy"}, {"running": False}):
            with self.subTest(change=change):
                module, stack, sent, state = self.stack()
                state.update(change)
                with self.assertRaises(module.Blocked):
                    stack.stop_broker(60)
                with self.assertRaises(module.Blocked):
                    stack.start_broker(60)
                self.assertEqual([], self.changing(sent))

    def test_a_stop_that_leaves_the_broker_running_blocks(self) -> None:
        module, stack, _, state = self.stack()
        state["stops"] = False
        with self.assertRaises(module.Blocked):
            stack.stop_broker(60)

    def test_a_stop_signal_during_the_brokers_stop_is_raised_only_after_the_engine_answered(self) -> None:
        # The host batch makes its commands cancellable. A stop of the broker that is cut off goes on in the engine, so a restore that came right after it
        # could read the broker as still running and pass before the broker went down.
        _, stack, _, state = self.stack()
        plain = self.launch
        answered: list[bool] = []

        def launch(program: str, arguments: Any, **settings: Any) -> CompletedProcess[str]:
            if arguments[4] == "stop":
                os.kill(os.getpid(), signal.SIGTERM)
                for _ in range(100):
                    time.sleep(0.001)
                answered.append(True)
            return plain(program, arguments, **settings)

        self.launch = launch
        previous = signal.signal(signal.SIGTERM, lambda *_: None)
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        with run_save.stop_rule(), run_save.cancellable(), self.assertRaises(run_save.Stopped):
            run_save.run_steps(lambda: stack.stop_broker(60))
        self.assertEqual([True], answered, "the stop's command was not cut off")
        self.assertFalse(state["running"])
        self.assertEqual(OLD, stack.broker_identity, "the restore starts the broker that was stopped")

    def broker_case_with_a_stop(self, module: Any, stack: Any) -> None:
        """The stop of the broker as the batch runs it: its restore registered first, under the stop controller."""

        def case() -> None:
            with run_save.cleanup(lambda: module.stream_features.restore_broker(stack, "broker_restart")):
                stack.stop_broker(60)

        previous = signal.signal(signal.SIGTERM, lambda *_: None)
        self.addCleanup(signal.signal, signal.SIGTERM, previous)
        with run_save.stop_rule(), run_save.cancellable(), self.assertRaises((run_save.Stopped, module.Blocked)):
            run_save.run_steps(case)

    def test_a_stop_at_the_admission_of_the_brokers_stop_sends_neither_stop_nor_start(self) -> None:
        module, stack, sent, state = self.stack()
        state["stop_signal_at"] = "stop"
        self.broker_case_with_a_stop(module, stack)
        self.assertEqual([], self.changing(sent))

    def test_a_broker_that_another_stopped_as_the_runs_stop_was_refused_is_not_started(self) -> None:
        # The run sent no stop, so it has nothing to restore, and it never starts a broker that it did not stop.
        module, stack, sent, state = self.stack()
        state["stop_signal_at"], state["stopped_by_another"] = "stop", True
        with mock.patch.object(module, "SETTLE_SECONDS", 1.0), mock.patch.object(module, "SETTLE_POLL_SECONDS", 0.02):
            self.broker_case_with_a_stop(module, stack)
        self.assertEqual([], self.changing(sent))

    def test_a_stop_right_after_the_brokers_stop_guard_opens_sends_neither_stop_nor_start(self) -> None:
        module, stack, sent, _ = self.stack()
        armed = [True]
        with a_stop_once_the_next_guard_opens(armed):
            self.broker_case_with_a_stop(module, stack)
        self.assertEqual([], self.changing(sent))

    def test_a_final_identity_proof_that_completes_after_the_deadline_is_no_restore(self) -> None:
        module, stack, _, _ = self.stack()
        stack.stop_broker(60)
        plain = module.pinned_image

        def slow(service: str) -> str:
            # The pin is read after the engine's last reply of the proof.
            time.sleep(2.2)
            return str(plain(service))

        every_topic = set(module.stream_host.topic_rows())
        with (
            mock.patch.object(module.stream_host, "broker_topics", lambda: every_topic),
            mock.patch.object(module, "pinned_image", slow),
            self.assertRaises((module.Blocked, TimeoutError)),
        ):
            stack.start_broker(2.0)

    def test_a_restore_without_the_whole_topic_list_is_no_restore(self) -> None:
        module, stack, _, state = self.stack()
        state["topics"] = "replay_events\n"
        with mock.patch.object(module.stream_host, "broker_topics", lambda: None):
            stack.stop_broker(60)
            with self.assertRaises(module.Blocked):
                module.stream_features.restore_broker(stack, "broker_restart")
        (found,) = stack.record.observations
        self.assertFalse(found.passed)
        self.assertIn("by hand", found.expected)
        self.assertNotIn("run's Compose project", found.expected, "the broker of this case is the deployed one")

    def restore_after_a_lost_stop(self, takes_effect_after: int, exit_code: int | None = None) -> tuple[Any, Any, list[list[str]]]:
        module, stack, sent, state = self.stack()
        state["stop_reply_lost"], state["stop_exit"] = takes_effect_after, exit_code
        every_topic = set(module.stream_host.topic_rows())
        with (
            mock.patch.object(module.stream_host, "broker_topics", lambda: every_topic),
            mock.patch.object(module, "SETTLE_SECONDS", 1.0, create=True),
            mock.patch.object(module, "SETTLE_POLL_SECONDS", 0.02, create=True),
        ):
            with self.assertRaises(TimeoutExpired if exit_code is None else module.Blocked):
                stack.stop_broker(60)
            with contextlib.suppress(module.Blocked):
                module.stream_features.restore_broker(stack, "broker_restart")
        return module, stack, sent

    def test_a_lost_stop_that_has_no_known_end_is_no_restore(self) -> None:
        _, stack, sent = self.restore_after_a_lost_stop(10**9)
        (found,) = stack.record.observations
        self.assertFalse(found.passed, "the engine can still stop the broker after a restore that read it as running")
        self.assertEqual([["stop", OLD]], self.changing(sent))

    def test_a_stop_that_fails_with_no_engine_answer_while_it_is_pending_is_not_settled(self) -> None:
        for exit_code in (1, 255):
            with self.subTest(exit_code=exit_code):
                _, stack, sent = self.restore_after_a_lost_stop(10**9, exit_code)
                (found,) = stack.record.observations
                self.assertFalse(found.passed)
                self.assertEqual([["stop", OLD]], self.changing(sent), "no start follows a stop whose end is not known")

    def test_a_lost_stop_is_settled_by_its_effect_and_then_the_broker_is_started(self) -> None:
        _, stack, sent = self.restore_after_a_lost_stop(2)
        (found,) = stack.record.observations
        self.assertTrue(found.passed, found.observed)
        self.assertEqual([["stop", OLD], ["start", OLD]], self.changing(sent))

    def test_a_topic_list_that_answers_after_the_restores_deadline_is_no_restore(self) -> None:
        module, stack, _, state = self.stack()
        stack.stop_broker(60)
        every_topic = set(module.stream_host.topic_rows())
        plain = stack.docker

        def docker(*args: str, **settings: Any) -> CompletedProcess[str]:
            if args[0] == "exec":
                time.sleep(1.2)
            answer: CompletedProcess[str] = plain(*args, **settings)
            return answer

        def slow_by_name() -> set[str]:
            time.sleep(1.2)
            return every_topic

        stack.docker = docker
        with mock.patch.object(module.stream_host, "broker_topics", slow_by_name), self.assertRaises((module.Blocked, TimeoutError)):
            stack.start_broker(1.0)
        self.assertEqual([], [timeout for timeout in state.get("exec_timeouts", []) if not 0 < timeout <= 1.0], "the topic read gets only the time left")

    def test_the_topics_of_a_broker_that_the_services_name_reaches_are_not_the_confirmed_brokers(self) -> None:
        module, stack, _, state = self.stack()
        every_topic = set(module.stream_host.topic_rows())
        state["topics"] = ""
        # What the Compose service's name reaches lists every topic: it is another broker than the confirmed container.
        with mock.patch.object(module.stream_host, "broker_topics", lambda: every_topic):
            stack.stop_broker(60)
            with self.assertRaises(module.Blocked):
                stack.start_broker(60)

    def test_a_broker_replaced_during_the_topic_check_is_no_restore(self) -> None:
        module, stack, _, state = self.stack()
        stack.stop_broker(60)
        every_topic = set(module.stream_host.topic_rows())
        plain = stack.docker

        def docker(*args: str, **settings: Any) -> CompletedProcess[str]:
            answer: CompletedProcess[str] = plain(*args, **settings)
            if args[0] == "exec":
                state["container"] = NEW
            return answer

        def replaced_by_name() -> set[str]:
            state["container"] = NEW
            return every_topic

        stack.docker = docker
        with mock.patch.object(module.stream_host, "broker_topics", replaced_by_name), self.assertRaises(module.Blocked):
            stack.start_broker(60)

    def test_the_brokers_tools_run_in_the_confirmed_container_never_by_the_services_name(self) -> None:
        module, stack, sent, _ = self.stack()
        tool = f"{module.stream_host.KAFKA_BIN}kafka-get-offsets.sh"
        words = ("--bootstrap-server", "kafka:9092", "--topic", "replay_events")
        stack.compose("exec", "-T", "kafka", tool, *words, timeout=30)
        self.assertEqual(["exec", OLD, tool, *words], sent[-1])

    def test_the_broker_is_restarted_only_after_a_control_whose_every_observation_passed(self) -> None:
        module = import_runner("deployed_faults")
        for passed in (False, True):
            with self.subTest(passed=passed):
                record = run_minimal.MinimalRecord(
                    feature="stand-in", slug="stream_host", rerun="none", sources=(Path(str(module.__file__)),), gated=getattr(module, "GATED_CHECKS", None)
                )
                record.check("the control", "control", "stand-in", passed)
                with mock.patch.object(module.stream_features, "broker_restart") as restart:
                    module.restart_the_broker("stack", record, {}, "manifest", {}, "batch")
                if passed:
                    restart.assert_called_once_with("stack", record, {}, "manifest", {}, "batch")
                else:
                    restart.assert_not_called()
                    self.assertFalse(record.observations[-1].passed)

    def test_the_broker_case_is_the_host_batchs_control_and_then_the_restart(self) -> None:
        module = import_runner("deployed_faults")
        confirmed = identity_of("kafka")
        with mock.patch.object(module.stream_host, "run_batch", return_value=0) as batch:
            self.assertEqual(0, module.run_kafka(confirmed, SimpleNamespace(landed_cache=Path("/data/landed"))))
        arguments, plans, fault = batch.call_args.args
        self.assertEqual((Path("/data/landed"), "control", False), (arguments.landed_cache, arguments.only, arguments.iteration))
        self.assertIs(module.stream_features.STREAM_FULL, plans)
        self.assertIs(module.restart_the_broker, fault.after_control)
        self.assertIs(module.KafkaFaultStack, fault.stack_type.func)
        self.assertEqual({"confirmed": confirmed}, fault.stack_type.keywords)
        self.assertEqual(Path(str(module.__file__)), fault.source)


class HostBatchFault(unittest.TestCase):
    """The host batch with a fault case: it plays the control, then the case on the fault's stack, and no other part of the batch."""

    def setUp(self) -> None:
        if not present("deployed_faults"):
            self.skipTest(SKIPPED)
        self.module = import_runner("deployed_faults")

    def test_a_fault_run_plays_the_control_then_its_case_and_nothing_else(self) -> None:
        host = self.module.stream_host
        order: list[str] = []
        built: list[Any] = []

        class Stack:
            input_topic = "topic"

            def __init__(self, *_: Any) -> None:
                built.append(self)

            def docker(self, *_: str, **__: Any) -> CompletedProcess[str]:
                return CompletedProcess([], 0, f"sha256:{'a' * 64}\n", "")

            def start(self) -> None:
                return None

            def occurrence_bounds(self, _topic: str) -> list[dict[str, Any]]:
                return []

        def other(*_: Any) -> None:
            raise AssertionError("no other part of the batch runs in a fault run")

        manifest = SimpleNamespace(occurrences={})

        def control(*_: Any) -> tuple[Any, dict[str, Any], str]:
            order.append("control")
            return manifest, {}, "batch"

        def after(stack: Any, _record: Any, _ids: Any, found: Any, _expected: Any, batch: Any) -> None:
            order.append("fault")
            self.assertIs(built[0], stack)
            self.assertEqual((manifest, "batch"), (found, batch))

        folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="faults_batch_")))
        stand_ins: dict[str, Any] = {
            "fill_landed_cache": lambda *_: {"clinical_data.csv": folder},
            "clinical_for_check": lambda *_: folder,
            "read_source_manifest": lambda: SimpleNamespace(commit="a" * 40, files={}),
            "source_state": lambda _: ("a" * 40, "b" * 64),
            "read_placed_record": lambda _: {},
            "source_problems": lambda *_: [],
            "deployed_images": lambda _: ("replay", "spark"),
            "prepare_folders": lambda *_: (folder, folder, folder, folder),
            "read_deployed": lambda *_: "",
            "memory_gate": lambda *_: (True, ""),
            "read_available_mib": lambda: 1,
            "deployed_files_problems": lambda *_: [],
            "host_ports": lambda _: (1, 2),
            "RegistryClient": lambda _: SimpleNamespace(global_rule=lambda: host.COMPATIBILITY_RULE),
            "NessieClient": lambda *_: SimpleNamespace(),
            "probed_formats": lambda *_: {},
            "control": control,
            "observed_overlap": lambda _: (True, ""),
            "bounds_problems": lambda *_: [],
            "stop_after_first_commit": other,
            "old_checkpoint": other,
            "replay_resent_host": other,
            "late_and_isolation": other,
            "ten_rooms": other,
            "HostStack": other,
        }
        record = run_minimal.MinimalRecord(
            feature="stand-in", slug="stream_host", rerun="none", sources=(Path(str(host.__file__)),), gated=getattr(host, "GATED_CHECKS", None)
        )
        run = SimpleNamespace(record=record, token=RUN, registry=None)
        fault = host.FaultCase(feature="f", rerun="r", source=Path(str(self.module.__file__)), limits=(), stack_type=Stack, after_control=after)
        arguments = SimpleNamespace(landed_cache=folder, only="control", iteration=False)
        with (
            mock.patch.multiple(host, **stand_ins),
            mock.patch.object(host.stack_replay, "REGISTRY_URL", host.stack_replay.REGISTRY_URL),
            mock.patch.object(host.stream_features, "REGISTRY_URL", host.stream_features.REGISTRY_URL),
            mock.patch.object(host.run_minimal, "new_names", lambda *_: True),
            mock.patch.object(host.run_registry, "scratch_folder", lambda *_: folder),
            mock.patch.object(host.run_data, "admit", lambda *_: True),
        ):
            host.play(run, host.stream_features.STREAM_FULL, arguments, [], fault)
        self.assertEqual(["control", "fault"], order)

    def test_a_fault_runs_record_is_a_full_run_of_its_own_case(self) -> None:
        host = self.module.stream_host
        seen: list[Any] = []

        def minimal_run(run: Any, *_: Any, **__: Any) -> int:
            seen.append(run.record)
            return 0

        fault = host.FaultCase(
            feature=self.module.KAFKA_FEATURE,
            rerun=self.module.KAFKA_RERUN,
            source=Path(str(self.module.__file__)),
            limits=self.module.KAFKA_LIMITS,
            stack_type=host.HostStack,
            after_control=lambda *_: None,
        )
        with mock.patch.object(host.run_minimal, "minimal_run", minimal_run):
            host.run_batch(SimpleNamespace(landed_cache=Path("/data"), only="control", iteration=False), host.stream_features.STREAM_FULL, fault)
        (record,) = seen
        self.assertEqual((fault.feature, fault.rerun, "full", "stream_host"), (record.feature, record.rerun, record.mode, record.slug))
        self.assertIn(fault.source, record.sources)
        self.assertEqual(list(fault.limits), record.limits[-len(fault.limits) :])
        self.assertNotIn("one part only (--only): not commit evidence", record.limits)
        self.assertIn(record.slug, run_data.CLASSES)
        self.assertFalse(run_minimal.form_problem(record), "every text of the fault run's record is written in a source of the record")


@unittest.skipUnless(present("deployed_faults"), SKIPPED)
class Source(unittest.TestCase):
    def test_the_one_console_line_that_is_not_fixed_text_is_the_code_that_the_run_made(self) -> None:
        path = ROOT / "tests" / "e2e" / "deployed_faults.py"
        source = path.read_text()
        found = run_minimal.source_problems(source)
        self.assertEqual(["console_not_fixed"], [rule for rule, _ in found], found)
        self.assertEqual('sys.stdout.write(CODE_PREFIX + code + "\\n")', source.splitlines()[found[0][1] - 1].strip())


if __name__ == "__main__":
    unittest.main()

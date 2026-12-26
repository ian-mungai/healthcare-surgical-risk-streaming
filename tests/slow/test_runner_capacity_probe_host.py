"""The host mode of the capacity sampler runner runs on the build and test host, from the runner folder that the deploy made, and its host reading is whole.

The runner stays untracked, so each test skips when it is not on this machine. The commands of the host (Docker, the sampler's shell, the reads as root) are
stand-ins. The runner folder is a copy of every file that the host mode checks, with no Git history and with the two records that the deploy and the
placement write; the runner's own record checks read it. No SSH, Docker or host runs here.

Failure modes listed before the code:

1. On the host the revision is asked of Git, which exits 128 in the runner folder (it holds no Git history), so the run ends before its first case.
2. The target container needs an image that no step of the deploy puts on the host, so its start fails late with a text of Docker's own and not with the
   run's first refusal.
3. A Docker command, the sampler or a read of the sampler's file runs as the SSH user, who reaches no Docker daemon and no file of root.
4. A sample whose host reading failed, or lacks a part, a counter or the value of one, passes because the computer is a Linux one or the part is named.
5. A runner folder that differs from its records runs anyway: a placed runner, the sampler that runs as root or the limits file that it copies.
6. The mode runs on another computer, or an argument of another form starts the local run.
7. The record holds a figure of the host.
8. A reading that is infinite or no number, or a line that names a field twice, passes as a counter of its type.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import shlex
import shutil
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.infra import runner_place
from scripts.infra.host import FixedHostError
from scripts.process import run_command
from tests.fast import docker_gate, run_minimal
from tests.fast.runner_import import import_runner
from tests.fast.test_host_mode import tree_under_test
from tests.fast.test_runner_tool_checks import PRINTED, Run, RunnerCase, SamplerWorld
from tests.slow.test_runner_stack_admission_host import BLOCKED, COMMIT, digests, executed_modules

ROOT = Path(__file__).resolve().parents[2]
PLACED = ("tests/e2e/capacity_probe.py", "tests/e2e/host_checkout.py")
PIN_FILES = ("compose/image_pins.yml", "ansible/group_vars/all.yml")
IMAGE_ID = "sha256:" + "c3" * 32
CASE = "the sampler beside a real container"
READING: dict[str, Any] = {
    "memory_kib": {"total": int(PRINTED), "available": 2, "swap_total": 0, "swap_free": 0},
    "cpu": {"cpu": [1, 2, 3, 4, 5, 6, 7, 8]},
    "disk": {"read_bytes": 0, "written_bytes": 0},
    "free_disk_mib": 0.0,
}


class HostWorld(SamplerWorld):
    """The host's commands, each under ``sudo -n``. What root writes is kept here and its file has no permission, so only a read as root gives it."""

    def __init__(self, case: RunnerCase, **options: Any) -> None:
        super().__init__(case, **options)
        self.reading: dict[str, Any] | None = options.get("reading", READING)
        self.missing: list[dict[str, str]] = options.get("missing", [])
        self.image_there: bool = options.get("image_there", True)
        self.unreadable: str = options.get("unreadable", "")
        # A text of the sampler's file and what the file holds in its place.
        self.written: tuple[str, str] = options.get("written", ("", ""))
        self.programs: list[str] = []
        self.started: list[list[str]] = []
        self.kept: dict[str, str] = {}

    def samples(self, container: str) -> list[dict[str, Any]]:
        host = {} if self.reading is None else {"host": self.reading}
        plain = [{key: value for key, value in line.items() if key != "host"} for line in super().samples(container)]
        return [{**line, "missing": self.missing, **host} for line in plain]

    def hold(self, folder: Path) -> None:
        for name in ("samples.jsonl", "out.txt", "err.txt"):
            path = folder / name
            path.chmod(0o600)
            self.kept[str(path)] = path.read_text().replace(*self.written)
            path.chmod(0o000)

    def run_command(self, program: str, arguments: list[str], **options: Any) -> SimpleNamespace:
        self.programs.append(program)
        words = arguments[1:]
        if words[:1] == [docker_gate.HOST_READERS["cat"]]:
            text = self.kept.get(words[1])
            if text is None or words[1].endswith(self.unreadable or "\0"):
                return SimpleNamespace(returncode=1, stdout="", stderr="cat: refused\n")
            return SimpleNamespace(returncode=0, stdout=text, stderr="")
        if words[:1] == ["docker"]:
            words = words[3:]
            if words[:2] == ["image", "inspect"]:
                return SimpleNamespace(returncode=0 if self.image_there else 1, stdout=f"{IMAGE_ID}\n" if self.image_there else "", stderr="")
            if words[:1] == ["run"]:
                self.started.append(words)
            return super().run_command("docker", words, **options)
        while "=" in words[0]:
            words = words[1:]
        done = super().run_command(words[0], words[1:], **options)
        if words[0] == "/bin/sh":
            command = shlex.split(words[2])
            self.hold(Path(command[command.index("--output") + 1]).parent)
        return done


class HostMode(RunnerCase):
    name = "capacity_probe"

    def setUp(self) -> None:
        super().setUp()
        self.root = self.root.resolve()
        tracked = set(run_command("git", ["ls-files", "-z"], cwd=ROOT, timeout=60, check=True).stdout.split("\0"))
        names, problems = import_runner("host_checkout").with_imports(ROOT, self.module.RUNNER_FILES)
        self.assertEqual([], problems)
        for name in (*names, *PIN_FILES):
            (self.root / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / name, self.root / name)
        self.listed = digests(self.root, sorted({*names, *PIN_FILES} & tracked))
        (self.root / "runner_manifest.json").write_text(json.dumps({"commit": COMMIT, "files": self.listed}))
        (self.root / "placed_runners.json").write_text(json.dumps({"commit": COMMIT, "files": digests(self.root, list(PLACED))}))

    def on_host(self, world: HostWorld, *, linux: bool = True) -> Run:
        git = mock.Mock(side_effect=AssertionError("the runner folder has no Git history"))
        return self.drive(
            [
                mock.patch.object(self.module, "run_command", world.run_command),
                mock.patch.object(self.module, "on_a_host", return_value=linux),
                mock.patch.object(import_runner("host_checkout"), "recorded_state", git),
            ],
            "--host",
        )

    def assert_blocked(self, done: Run, world: HostWorld, line: str) -> None:
        self.assertEqual((1, BLOCKED, run_minimal.CLEAN), (done.code, done.record["outcome"], done.record["cleanup"]))
        self.assertIn(line, done.printed)
        self.assertEqual(([], []), (world.started, world.made))

    def test_a_host_run_passes_with_its_revision_from_the_records_and_every_command_and_read_as_root(self) -> None:
        world = HostWorld(self)
        done = self.on_host(world)
        self.assertEqual((0, "pass", run_minimal.CLEAN), (done.code, done.record["outcome"], done.record["cleanup"]), done.failed())
        digest = hashlib.sha256(json.dumps(self.listed, sort_keys=True).encode()).hexdigest()
        self.assertEqual((COMMIT, digest, "host"), (done.record["revision"], done.record["tree_sha256"], done.record["mode"]))
        self.assertEqual({"sudo"}, set(world.programs))
        self.assertEqual({}, self.engine.held)
        self.assertNotIn(PRINTED, done.text + done.log + done.printed)
        self.assertIn("--host", done.record["rerun"])

    def test_the_target_container_starts_from_the_pinned_image_that_the_deploy_puts_on_the_host(self) -> None:
        world = HostWorld(self)
        self.on_host(world)
        (words,) = world.started
        reference = import_runner("host_checkout").pinned_reference("dagster", self.root)
        self.assertRegex(reference, r"@sha256:[0-9a-f]{64}$")
        at = words.index(reference)
        self.assertEqual(["300"], words[at + 1 :])
        self.assertEqual(["--entrypoint", "sleep"], words[words.index("--entrypoint") : words.index("--entrypoint") + 2])
        self.assertLess(words.index("never"), at)

    def test_an_image_that_is_not_on_the_host_is_named_in_the_first_refusal_and_nothing_starts(self) -> None:
        world = HostWorld(self, image_there=False)
        done = self.on_host(world)
        reference = import_runner("host_checkout").pinned_reference("dagster", self.root)
        self.assert_blocked(done, world, f"image is not on this machine: pull it with docker pull {reference}")
        self.assertEqual([run_minimal.IMAGES_CASE], done.failed())

    def test_a_host_reading_that_failed_or_lacks_a_part_fails_the_case(self) -> None:
        failed = [{"reading": "host", "cause": "os_error"}]
        cases: dict[str, dict[str, Any]] = {
            "named as failed": {"reading": None, "missing": failed},
            "absent and not named": {"reading": None},
            "whole and named as failed": {"missing": failed},
            "another reading failed": {"missing": [{"reading": "memory", "cause": "timeout"}]},
            "no CPU line": {"reading": {**READING, "cpu": {}}},
            **{f"no {name}": {"reading": {key: value for key, value in READING.items() if key != name}} for name in READING},
            "no counter of the memory": {"reading": {**READING, "memory_kib": {}}},
            **{
                f"{part} without {name}": {"reading": {**READING, part: {key: value for key, value in READING[part].items() if key != name}}}
                for part in ("memory_kib", "disk")
                for name in READING[part]
            },
            "a memory counter with no value": {"reading": {**READING, "memory_kib": {**READING["memory_kib"], "available": None}}},
            "a memory counter as a text": {"reading": {**READING, "memory_kib": {**READING["memory_kib"], "available": "2"}}},
            "a memory counter as true": {"reading": {**READING, "memory_kib": {**READING["memory_kib"], "available": True}}},
            "a disk counter below zero": {"reading": {**READING, "disk": {**READING["disk"], "read_bytes": -1}}},
            "a free disk with no value": {"reading": {**READING, "free_disk_mib": None}},
            "a free disk as a text": {"reading": {**READING, "free_disk_mib": "0.0"}},
            "a CPU line with no counter": {"reading": {**READING, "cpu": {"cpu": []}}},
            "a CPU line cut short": {"reading": {**READING, "cpu": {"cpu": [1, 2, 3, 4, 5, 6, 7]}}},
            "a CPU counter with no value": {"reading": {**READING, "cpu": {"cpu": [1, 2, 3, 4, 5, 6, 7, None]}}},
            "one core with no counter": {"reading": {**READING, "cpu": {**READING["cpu"], "cpu0": []}}},
            "cores and no line of the whole": {"reading": {**READING, "cpu": {"cpu0": READING["cpu"]["cpu"]}}},
            "a part of another form": {"reading": {**READING, "disk": [0, 0]}},
            "a reading of another form": {"reading": [READING]},
            "a free disk that is no number": {"reading": {**READING, "free_disk_mib": float("nan")}},
            "a free disk without end": {"reading": {**READING, "free_disk_mib": float("inf")}},
            "a free disk too large for a number": {"written": ('"free_disk_mib": 0.0', '"free_disk_mib": 1e999')},
            "a free disk named twice": {"written": ('"free_disk_mib": 0.0', '"free_disk_mib": null, "free_disk_mib": 0.0')},
            "a line that is no object": {"written": ('{"kind": "header"}', '["header"]')},
        }
        for label, options in cases.items():
            with self.subTest(label):
                shutil.rmtree(self.root / "runs", ignore_errors=True)
                self.engine.held.clear()
                done = self.on_host(HostWorld(self, **options))
                self.assertEqual((1, "fail", [CASE]), (done.code, done.record["outcome"], done.failed()))

    def test_a_file_of_the_sampler_that_root_cannot_read_never_passes(self) -> None:
        for name in ("samples.jsonl", "out.txt", "err.txt"):
            with self.subTest(name):
                self.setUp()
                done = self.on_host(HostWorld(self, unreadable=name))
                self.assertNotEqual("pass", done.record["outcome"])
                self.assertEqual(run_minimal.CLEAN, done.record["cleanup"])

    def test_on_another_computer_the_blocked_run_prints_how_to_run_it_on_the_host(self) -> None:
        world = HostWorld(self)
        done = self.on_host(world, linux=False)
        self.assert_blocked(done, world, self.module.NOT_ON_HOST)
        self.assertIn(f'make host-runners-place RUNNERS="{" ".join(PLACED)}"', self.module.NOT_ON_HOST)
        self.assertEqual("no commit", done.record["revision"])

    def test_a_runner_folder_that_differs_from_its_records_is_blocked_before_any_command(self) -> None:
        for name in (*PLACED, "scripts/stack/capacity_sampler.py", "scripts/stack/host_figures.py", "compose/limits.yml", "compose/image_pins.yml"):
            with self.subTest(name):
                self.setUp()
                (self.root / name).write_text((self.root / name).read_text() + "\n# changed on the host\n")
                world = HostWorld(self)
                self.assert_blocked(self.on_host(world), world, self.module.CHECKOUT_DIFFERS)
                self.assertEqual([], world.programs)

    def test_an_argument_of_another_form_is_refused_and_nothing_runs(self) -> None:
        for words in (["host"], ["--host", "--host"], ["--host=yes"], ["--local"]):
            with self.subTest(words=words):
                errors = io.StringIO()
                with mock.patch.object(sys, "argv", ["runner", *words]), contextlib.redirect_stderr(errors):
                    self.assertEqual(2, self.module.main())
                self.assertEqual(self.module.USAGE, errors.getvalue())
                self.assertFalse((self.root / "runs").exists())

    def test_the_file_list_names_every_module_of_tests_that_the_runner_executes_and_what_root_runs_and_reads(self) -> None:
        self.assertEqual(executed_modules(ROOT, PLACED[0]) | {"scripts/stack/capacity_sampler.py", "compose/limits.yml"}, set(self.module.RUNNER_FILES))

    def test_the_placement_takes_the_two_named_files_and_refuses_the_runner_alone(self) -> None:
        texts, tree = {name: (ROOT / name).read_text() for name in PLACED}, tree_under_test()
        with contextlib.redirect_stdout(io.StringIO()):
            runner_place.check_imports(texts, tree, ROOT)
            with self.assertRaises(FixedHostError):
                runner_place.check_imports({PLACED[0]: texts[PLACED[0]]}, tree, ROOT)


class TheLocalFormStays(RunnerCase):
    name = "capacity_probe"

    def test_the_local_run_asks_no_host_record_and_uses_no_root(self) -> None:
        world, programs = SamplerWorld(self), []

        def sent(program: str, arguments: list[str], **options: Any) -> SimpleNamespace:
            programs.append(program)
            return world.run_command(program, arguments, **options)

        done = self.drive([mock.patch.object(self.module, "run_command", sent)])
        self.assertEqual((0, "pass", "full"), (done.code, done.record["outcome"], done.record["mode"]), done.failed())
        self.assertNotIn("sudo", programs)


if __name__ == "__main__":
    unittest.main()

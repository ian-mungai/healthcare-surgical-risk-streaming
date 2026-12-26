"""Design M4 (owner, Dec 5 2026): launch-unique names, the one launch path, one cleanup of exactly the registered names and the read-back by name.

Each case is offline: Docker is the stand-in engine of ``test_run_registry`` behind the runners' two-stream adapter, so no case needs Docker, a server or AWS.
"""

from __future__ import annotations

import ast
import re
import tempfile
import unittest
from collections.abc import Callable, Collection
from functools import cache
from pathlib import Path
from types import SimpleNamespace

from scripts.process import TimeoutExpired
from tests.fast import admitted_launch, launch_scan, run_minimal, run_registry
from tests.fast.test_run_registry import Engine

RUN = "0a1b2c3d"
WARNING = "synthetic engine read may be incomplete\n"


class Base(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="launch_names_")))
        self.registry = run_registry.Registry(self.root, RUN)
        self.engine = Engine()
        self.sent: list[str] = []

    def reader(self, change: Callable[[list[str]], tuple[int, str, str] | None] | None = None) -> run_registry.Reader:
        """The engine's replies with standard error apart, each first offered to ``change``, which may answer in its place."""

        def read(words: list[str]) -> tuple[int, str, str]:
            answer = change(words) if change is not None else None
            return answer if answer is not None else self.engine.apart(words)

        return read

    def send(self, entry: run_registry.Entry, code: int = 0) -> Callable[[], int]:
        """A launch that makes the entry's container in the engine and exits ``code``."""

        def launched() -> int:
            self.sent.append(entry.name)
            self.engine.add(entry.kind, entry.name, entry.label)
            return code

        return launched

    def made(self, entries: Collection[run_registry.Entry]) -> Callable[[], None]:
        """A launch that makes each entry's resource in the engine."""

        def launched() -> None:
            for entry in entries:
                self.engine.add(entry.kind, entry.name, entry.label)

        return launched

    def container(self, stem: str = "one-off") -> run_registry.Entry:
        return self.registry.add("container", run_registry.launch_name(self.registry, stem))

    def cleaner(self, read: run_registry.Reader | None = None) -> run_registry.Cleaner:
        return run_registry.Cleaner(self.registry, run_registry.TwoStreams(lambda words, *_: (read or self.reader())(words)))


class LaunchNames(Base):
    def test_each_launch_name_holds_the_run_token_and_a_fresh_suffix(self) -> None:
        names = {run_registry.launch_name(self.registry, "one-off") for _ in range(20)}
        self.assertEqual(20, len(names))
        for name in names:
            stem, token, suffix = name.rsplit("-", 2)
            self.assertEqual(("one-off", RUN), (stem, token))
            self.assertRegex(suffix, r"^[0-9a-f]{8}$")

    def test_a_free_name_is_marked_free_on_disk_and_launched_once(self) -> None:
        entry = self.container()
        self.assertEqual(0, admitted_launch.launch(self.registry, self.reader(), [entry], self.send(entry)))
        self.assertEqual([entry.name], self.sent)
        self.assertTrue(self.registry.cleared(entry))
        loaded = run_registry.Registry.load(self.registry.path)
        self.assertTrue(loaded.cleared(loaded.entries("container")[0]))
        self.assertTrue(self.registry.whole())

    def test_a_name_that_is_not_free_refuses_before_any_launch(self) -> None:
        """A taken name, a diagnostic beside an empty listing or a matching label, a blank or cut line, another name in the exact-name reply and a read
        that times out: nothing is launched and nothing is marked free."""
        label = f'{{"{run_registry.RUN_LABEL}":"{RUN}"}}\n'
        cases: dict[str, Callable[[str], Callable[[list[str]], tuple[int, str, str] | None]]] = {
            "taken": lambda name: lambda words: (0, label, "") if words[1:2] == ["inspect"] else None,
            "label beside a diagnostic": lambda name: lambda words: (0, label, WARNING) if words[1:2] == ["inspect"] else None,
            "diagnostic beside an empty listing": lambda name: lambda words: (0, "", WARNING) if words[:1] == ["ps"] else None,
            "blank line": lambda name: lambda words: (0, "\n", "") if words[:1] == ["ps"] else None,
            "cut line": lambda name: lambda words: (0, "synthetic-unfinished-name", "") if words[:1] == ["ps"] else None,
            "another name": lambda name: lambda words: (0, "a-different-container\n", "") if words[:1] == ["ps"] else None,
            "failed listing": lambda name: lambda words: (1, "", "") if words[:1] == ["ps"] else None,
        }
        for case, change in cases.items():
            with self.subTest(case=case):
                entry = self.container(case.replace(" ", "-"))
                with self.assertRaises(admitted_launch.NameTaken):
                    admitted_launch.launch(self.registry, self.reader(change(entry.name)), [entry], self.send(entry))
                self.assertEqual(([], False), (self.sent, self.registry.cleared(entry)))

    def test_a_refused_launch_is_marked_refused_on_disk_and_a_later_free_read_launches_it(self) -> None:
        """Lead answer (d): a launch refused because its name was not free launched nothing, and the registry says so; the mark holds after a reload."""
        entry = self.container()
        self.engine.add("container", entry.name, "other=owner")
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch(self.registry, self.reader(), [entry], self.send(entry))
        self.assertEqual((True, False, []), (self.registry.refused(entry), self.registry.cleared(entry), self.sent))
        loaded = run_registry.Registry.load(self.registry.path)
        self.assertTrue(loaded.refused(loaded.entries("container")[0]))
        self.assertTrue(self.registry.whole())
        self.assertEqual([], self.registry.unresolved(), "a refused launch is no pending entry")
        self.engine.held.pop(("container", entry.name))
        admitted_launch.launch(self.registry, self.reader(), [entry], self.send(entry))
        self.assertEqual((False, True, [entry.name]), (self.registry.refused(entry), self.registry.cleared(entry), self.sent))

    def test_a_read_that_times_out_launches_nothing(self) -> None:
        entry = self.container()

        def timed_out(words: list[str]) -> tuple[int, str, str]:
            raise TimeoutExpired("synthetic read", 1)

        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch(self.registry, timed_out, [entry], self.send(entry))
        self.assertEqual(([], False), (self.sent, self.registry.cleared(entry)))

    def test_one_taken_name_of_a_project_launches_none_and_marks_none(self) -> None:
        project = run_registry.launch_name(self.registry, "p-joined")
        entries = run_registry.register_compose(self.registry, project, ("kafka", "nessie"), ("lake",))
        self.engine.add("volume", f"{project}_lake", "other=owner")
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch(self.registry, self.reader(), entries, lambda: self.sent.append(project))
        self.assertEqual([], self.sent)
        self.assertFalse(any(self.registry.cleared(entry) for entry in entries))

    def test_a_later_command_of_a_launched_project_launches_under_its_marked_names(self) -> None:
        project = run_registry.launch_name(self.registry, "p-joined")
        entries = run_registry.register_compose(self.registry, project, ("kafka",), ())
        admitted_launch.launch(self.registry, self.reader(), entries, self.made(entries))
        self.assertEqual("again", admitted_launch.launch(self.registry, self.reader(), entries, lambda: "again"))

    def test_an_entry_of_another_registry_is_refused(self) -> None:
        (self.root / "other").mkdir()
        other = run_registry.Registry(self.root / "other", "0f0f0f0f")
        entry = other.add("container", run_registry.launch_name(other, "one-off"))
        with self.assertRaises(ValueError):
            admitted_launch.launch(self.registry, self.reader(), [entry], self.send(entry))
        self.assertEqual([], self.sent)

    def test_a_free_mark_that_cannot_be_written_launches_nothing(self) -> None:
        entry = self.container()
        self.registry.path.unlink()
        self.registry.path.mkdir()
        with self.assertRaises(run_registry.RegistryWriteError):
            admitted_launch.launch(self.registry, self.reader(), [entry], self.send(entry))
        self.assertEqual([], self.sent)

    def test_a_launch_is_open_until_its_command_returns(self) -> None:
        entry = self.container()
        seen: list[bool] = []
        admitted_launch.launch(self.registry, self.reader(), [entry], lambda: seen.append(admitted_launch.settled(0)))
        self.assertEqual([False], seen)
        self.assertTrue(admitted_launch.settled(0))


class Steps:
    """The teardown steps of a minimal run, with each step's result kept in place of the journal."""

    def __init__(self) -> None:
        self.taken: list[bool] = []
        # The run of the shared removal step takes the registry for its report of what stays.
        self.run = SimpleNamespace(take=lambda *_: None)

    def remove(self, step: str, action: Callable[[], object]) -> bool:
        self.taken.append(bool(action()))
        return self.taken[-1]


class Cleanup(Base):
    def launched(self, code: int = 0) -> run_registry.Entry:
        entry = self.container()
        admitted_launch.launch(self.registry, self.reader(), [entry], self.send(entry, code))
        return entry

    def sweep(
        self, cleaner: run_registry.Cleaner, kinds: tuple[str, ...] = run_registry.REMOVED_DOCKER_KINDS, keep: tuple[run_registry.Entry, ...] = ()
    ) -> bool:
        steps = Steps()
        run_minimal.remove_registered(steps, cleaner, kinds, keep)  # type: ignore[arg-type]
        return all(steps.taken)

    def test_a_valid_run_launches_cleans_and_reads_back_clean(self) -> None:
        entries = [self.launched(), self.launched()]
        cleaner = self.cleaner()
        self.assertTrue(self.sweep(cleaner))
        self.assertEqual(sorted(entry.name for entry in entries), sorted(self.engine.removed()))
        self.assertTrue(cleaner.read_back())

    def test_cleanup_removes_no_name_that_the_run_did_not_register_or_launch(self) -> None:
        launched = self.launched()
        refused = self.container("refused")
        self.engine.add("container", refused.name, "other=owner")
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch(self.registry, self.reader(), [refused], self.send(refused))
        unregistered = f"one-off-{RUN}-0badc0de"
        self.engine.add("container", unregistered, launched.label)
        cleaner = self.cleaner()
        self.sweep(cleaner)
        self.assertEqual([launched.name], self.engine.removed())
        self.assertIn(("container", refused.name), self.engine.held)
        self.assertIn(("container", unregistered), self.engine.held)
        named = {word.removeprefix("name=^/").removesuffix("$") for words in self.engine.commands for word in words if RUN in word}
        self.assertLessEqual(named, {launched.name, refused.name}, "a command names only registered names")
        self.assertTrue(cleaner.read_back(), "a refused launch launched nothing, so its taken name is no left resource (lead answer d)")

    def test_a_refused_name_held_by_another_owner_is_no_left_name_beside_a_runner_that_reads_back_by_listing(self) -> None:
        """Lead answer (d): the listing read-back of a runner that has an entry from before M4 does not count a refused launch's taken name as left."""
        self.container("before-m4")
        refused = self.container("refused")
        self.engine.add("container", refused.name, "other=owner")
        with self.assertRaises(admitted_launch.NameTaken):
            admitted_launch.launch(self.registry, self.reader(), [refused], self.send(refused))
        self.assertTrue(self.cleaner().docker_clear(()))

    def test_cleanup_reads_no_label_and_takes_no_id_from_a_reply(self) -> None:
        entry = self.launched()
        self.engine.held[("container", entry.name)] = {run_registry.RUN_LABEL: "different", "other": "owner"}
        cleaner = self.cleaner()
        self.assertTrue(self.sweep(cleaner))
        self.assertEqual([entry.name], self.engine.removed())
        for words in self.engine.commands:
            self.assertFalse(any(word.startswith("label=") for word in words), words)
            self.assertNotIn("{{.ID}}", words)

    def test_exit_255_after_a_visible_create_is_removed_by_its_exact_name(self) -> None:
        entry = self.launched(255)
        cleaner = self.cleaner()
        self.assertTrue(self.sweep(cleaner))
        self.assertEqual([entry.name], self.engine.removed())
        self.assertTrue(cleaner.read_back())

    def test_one_timed_out_absence_read_retries_and_does_not_stop_early(self) -> None:
        entry = self.launched()
        timeouts: list[list[str]] = []

        def once(words: list[str]) -> tuple[int, str, str] | None:
            if words[1:2] == ["inspect"] and not timeouts and ("container", entry.name) not in self.engine.held:
                timeouts.append(words)
                raise TimeoutExpired("synthetic absence read", 1)
            return None

        cleaner = self.cleaner(self.reader(once))
        self.assertTrue(cleaner.remove(entry))
        self.assertEqual((1, [entry.name, entry.name]), (len(timeouts), self.engine.removed()))
        self.assertTrue(cleaner.read_back())

    def test_a_removal_counts_only_when_a_later_clean_read_shows_the_name_absent(self) -> None:
        entry = self.launched()
        self.engine.removal_code = 0

        def kept(words: list[str]) -> tuple[int, str, str] | None:
            return (0, "", "") if words[:2] == ["rm", "--force"] else None

        cleaner = self.cleaner(self.reader(kept))
        self.assertFalse(cleaner.remove(entry))
        self.assertEqual({entry}, cleaner.left)
        self.assertFalse(cleaner.read_back())

    def test_an_unclear_absence_reply_leaves_the_name_possibly_left_behind(self) -> None:
        replies = {
            "another name": (0, "a-different-container\n", ""),
            "blank line": (0, "\n", ""),
            "diagnostic": (0, "", WARNING),
            "cut": (0, "synthetic-unfinished-name", ""),
            "failed": (1, "", ""),
        }
        for case, reply in replies.items():
            with self.subTest(case=case):
                entry = self.launched()

                def unclear(words: list[str], reply: tuple[int, str, str] = reply, entry: run_registry.Entry = entry) -> tuple[int, str, str] | None:
                    if words[:1] == ["ps"] and f"name=^/{entry.name}$" in words:
                        return reply
                    if words[1:2] == ["inspect"] and words[-1] == entry.name:
                        return 1, "", WARNING
                    return None

                cleaner = self.cleaner(self.reader(unclear))
                self.assertFalse(cleaner.remove(entry))
                self.assertIn(entry, cleaner.left)
                self.assertFalse(cleaner.read_back())
                self.engine.held.clear()

    def test_the_read_back_reads_each_registered_name_once_and_nothing_else(self) -> None:
        entries = [self.launched(), self.launched()]
        cleaner = self.cleaner()
        self.sweep(cleaner)
        self.engine.commands.clear()
        self.assertTrue(cleaner.read_back())
        inspected = [words[-1] for words in self.engine.commands if words[1:2] == ["inspect"]]
        self.assertEqual(sorted(entry.name for entry in entries), sorted(inspected))
        self.assertTrue(all(words[1:2] == ["inspect"] or "--filter" in words for words in self.engine.commands))

    def test_a_kept_container_reads_back_as_there_and_stopped(self) -> None:
        kept = self.launched()
        gone = self.launched()
        cleaner = self.cleaner()
        self.engine.running.add(kept.name)
        self.assertTrue(cleaner.stop(kept))
        self.sweep(cleaner, ("container",), (kept,))
        self.assertEqual([gone.name], self.engine.removed())
        self.assertTrue(cleaner.read_back(keep=(kept,)))
        self.engine.running.add(kept.name)
        self.assertFalse(cleaner.read_back(keep=(kept,)), "a kept container that runs is not clean")

    def test_a_stop_goes_to_the_exact_registered_name_only(self) -> None:
        entry = self.launched()
        self.engine.running.add(entry.name)
        unlaunched = self.container("unlaunched")
        self.engine.add("container", unlaunched.name, unlaunched.label, running=True)
        cleaner = self.cleaner()
        self.assertTrue(cleaner.stop(entry))
        self.assertFalse(cleaner.stop(unlaunched))
        stops = [words for words in self.engine.commands if words[0] == "stop"]
        self.assertEqual([entry.name], [words[-1] for words in stops])


class SourceScan(unittest.TestCase):
    def lines(self, source: str) -> list[int]:
        return launch_scan.unlaunched(source)

    def test_a_launch_inside_the_send_of_the_one_function_passes(self) -> None:
        self.assertEqual(
            [], self.lines('def go(registry, read, entry):\n    launch(registry, read, [entry], lambda: run_command("docker", ["run", "--rm", entry.name]))\n')
        )
        self.assertEqual(
            [],
            self.lines(
                "def go(registry, read, entry):\n"
                '    words = ["run", "--rm", entry.name]\n'
                '    admitted_launch.launch(registry, read, [entry], send=lambda: run_command("docker", words))\n'
            ),
        )

    def test_a_launch_outside_the_one_function_is_flagged(self) -> None:
        cases = {
            "direct": 'def go(entry):\n    run_command("docker", ["run", "--rm", entry.name])\n',
            "volume": 'def go(stack, name):\n    stack.docker("volume", "create", name)\n',
            "network": 'def go(name):\n    return ["docker", "network", "create", name]\n',
            "compose": 'def go(stack):\n    stack.compose_run("up", "--detach")\n',
            "kubectl": 'def go(host):\n    host.run(["k3s", "kubectl", "apply", "-f", "-"])\n',
            "build": 'def go(tag):\n    run_command("docker", ["build", "--tag", tag, "."])\n',
            "kubectl after its options": 'def go(host, name):\n    host.kubectl("--namespace", "data", "run", name, "--image", IMAGE)\n',
            "docker after its options": 'def go(name):\n    return ["docker", "--context", "default", "run", name]\n',
            "a namespace named as a program": 'def go(name):\n    return ["kubectl", "-n", "compose", "run", name, "--image", IMAGE]\n',
            "compose after an option of docker": 'def go():\n    return ["docker", "--debug", "compose", "up"]\n',
            "container run": 'def go(name):\n    return ["docker", "container", "run", name]\n',
            "compose after its options": (
                'def go(command, project):\n    words = [*command, "--project-name", project, "--profile", "x", "run", "job"]\n    one_off(words)\n'
            ),
            "words given to a function that sends them itself": (
                'def make(kind, *arguments):\n    docker(*arguments)\n\ndef go(name):\n    make("network", "network", "create", name)\n'
            ),
            "conditional": (
                "def go(registry, read, entry, allowed):\n"
                '    words = ["run", entry.name]\n'
                "    return launch(registry, read, [entry], lambda: docker(words)) if allowed else docker(words)\n"
            ),
            "annotated retry": (
                "def go(registry, read, entry, retry):\n"
                '    words = ["run", entry.name]\n'
                "    launch(registry, read, [entry], lambda: docker(words))\n"
                "    if retry:\n"
                '        words: list = ["run", entry.name]\n'
                "        docker(words)\n"
            ),
            "compose after a value option": 'def go(project):\n    run_command("docker", ["compose", "--project-name", project, "--profile", "spark", "up"])\n',
            "a launch after unpacked words": 'def go(stack, profile, s):\n    stack.target.run([*stack.compose, *profile, "run", s])\n',
            "another function's send": 'def go(entry):\n    elsewhere(1, 2, 3, lambda: run_command("docker", ["run", entry.name]))\n',
            "launch named, not called": 'def go(entry):\n    launch\n    run_command("docker", ["run", entry.name])\n',
            "words of a helper passed on": (
                'def words(name):\n    return ["run", name]\n\ndef go(registry, read, entry):\n'
                "    launch(registry, read, [entry], lambda: docker(words(entry.name)))\n    keep = words\n"
            ),
        }
        for case, source in cases.items():
            with self.subTest(case=case):
                self.assertNotEqual([], self.lines(source))

    def test_a_launch_word_after_a_plain_argument_is_no_command(self) -> None:
        self.assertEqual([], self.lines('def go(record):\n    record.check(record, "run", "setup", "a fixed expectation", True)\n'))

    def test_a_launch_word_before_prose_is_no_command(self) -> None:
        """A record's case name ``"run"`` before its step and expectation texts (each with a space, which no command word right after its subcommand holds)."""
        self.assertEqual([], self.lines('def go(record, error):\n    record.expect("run", "protected execution", "every step completes", str(error), False)\n'))
        self.assertNotEqual([], self.lines('def go(name):\n    docker("run", "--name", name, "sh", "-c", "echo a b")\n'))

    def test_a_set_of_command_words_is_no_command(self) -> None:
        self.assertEqual([], self.lines('KNOWN = frozenset({*("docker", "compose", "inspect", "exec", "run", "up")})\n'))

    def test_words_whose_maker_is_given_to_a_function_that_launches_them_pass(self) -> None:
        source = (
            'def words(entry):\n    return ["docker", "run", entry.name]\n\n'
            "def one_off(registry, read, make, send):\n    entry = registry.add()\n    return launch(registry, read, [entry], lambda: send(make(entry)))\n\n"
            "def maker(*arguments):\n    return lambda entry: [*words(entry), *arguments]\n\n"
            'def go(registry, read, send):\n    one_off(registry, read, maker("x"), send)\n'
        )
        self.assertEqual([], self.lines(source))

    def test_a_nested_helper_is_followed_in_its_own_function_beside_a_variable_of_its_name_elsewhere(self) -> None:
        source = (
            "def one_off(registry, read, make, send):\n    entry = registry.add()\n    return launch(registry, read, [entry], lambda: send(make(entry)))\n\n"
            "def go(registry, read, send):\n"
            '    def listing(prefix):\n        return lambda entry: ["docker", "run", entry.name, prefix]\n'
            '    one_off(registry, read, listing("x"), send)\n\n'
            "def other(listing):\n    return listing\n"
        )
        self.assertEqual([], self.lines(source))

    def test_a_helper_called_only_inside_a_send_passes(self) -> None:
        source = (
            'def words(name):\n    return ["run", name]\n\n'
            "def go(registry, read, entry):\n    launch(registry, read, [entry], lambda: docker(words(entry.name)))\n"
        )
        self.assertEqual([], self.lines(source))


E2E = Path(__file__).resolve().parents[1] / "e2e"
# The runners that still launch through their own calls (design M4 Part B, for the lead): each one's launches move to ``admitted_launch.launch``.
# ``stack_airbyte`` stays as it is in this change by the brief; the others were not reached by the deadline.
NOT_MIGRATED = frozenset(
    {
        "bronze_clinical_lab",
        "bronze_decode",
        "catalog_proof",
        "environment_plan",
        "fixed_sample",
        "gold_dimensions",
        "signal_profile",
        "silver_cases",
        "silver_hypotension",
        "silver_labels",
        "silver_patient_split",
        "silver_reconcile",
        "silver_reconcile_selftest",
        "silver_signals",
        "snapshot_retention",
        "stack_airbyte",
        "stack_jobs_records",
        "state_bootstrap",
        "test_silver_labels_interrupts",
    }
)
# The Spark slot's one container keeps its fixed host-wide name (``spark_slot``): a host-wide lock by design (lead answer b), so it is outside M4.
SPARK_SLOT = "the Spark slot's one container under its fixed host-wide name (spark_slot): a host-wide lock by design (lead answer b)"
# Statements that the scan flags but that launch no resource of the run, by runner and the whole statement's text, each with its reason.
NOT_A_RUN_LAUNCH = {
    ("run_record", 'case, step, expected = mint_written("run"), mint_written("output"), mint_written("the result is printed")'): "record texts, no command",
    ("deployed_faults", 'TRINO_RECREATE = ("up", "--detach", "--force-recreate", "--no-deps", "trino")'): (
        "outside M4 (lead answer e): it acts on the deployed Trino service under its earlier recorded behaviour, unchanged here; the deployed broker's stop by"
        " its confirmed ID (deployed_faults) is the same case, and is no launch, so the scan does not flag it"
    ),
    ("stream_host", 'MANAGING_VERBS = ("up", "stop", "start", "restart", "kill", "rm", "pause", "unpause", "down")'): (
        "the verbs that the runner refuses on the deployed project's services (compose_target): a word list, no command"
    ),
    (
        "ingestion_host",
        (
            'GRAPHQL_SCHEMA = { "LaunchRunSuccess": ("run",), "PythonError": ("message",), "RunConfigValidationInvalid": ("errors",), '
            '"TerminateRunSuccess": ("run",), "TerminateRunFailure": ("message",), "RunNotFoundError": ("message",), "Run": ("runId", '
            '"status", "jobName", "tags"), }  # fmt: skip'
        ),
    ): "the fields of the GraphQL reply types (GRAPHQL_SCHEMA): a word list, no command",
    (
        "ingestion_host",
        (
            'command = [ *compose, "--profile", SPARK_JOB_PROFILE, "run", "--no-TTY", "--no-deps", *slot_words(), "--user", '
            'f"{controller.SPARK_UID}:{controller.STAGING_GID}", "--volume", f"{project}_{controller.STAGING_VOLUME}:/staging:ro", '
            '"--entrypoint", "python", SPARK_JOB_SERVICE, "-m", "spark.launcher", SPARK_JOB, "--staging", f"/staging/{folder}", ]'
        ),
    ): SPARK_SLOT,
    ("stack_nessie", 'branch = references("run")'): "the stem of a Nessie branch of the run (References), no command",
    ("stack_nessie", 'return self.words("up", "--detach", *options, *services)'): (
        "the words of an up, which run only as the send of launch_up and launch_recreate (Stack.up, Stack.recreate), through the gate; the record's check names"
        " the same words as the step that the gate proved (proven_gate.engine_step), which runs nothing"
    ),
    ("stack_nessie", 'RECREATE = ("up", "--detach", "--no-deps", "--force-recreate")'): (
        "the words of the recreate, which run only in the send of launch_recreate (Stack.recreate), through the gate; the record's checks name the same words"
        " as the step that the gate proved (proven_gate.engine_step), which runs nothing"
    ),
    ("stack_groups", 'direct_code, direct = groups.cli("up", "no_such_group", available=LARGE_AVAILABLE_MIB)'): (
        "the group command asked to start a group that does not exist, which it refuses before it reaches Compose: it can create nothing"
    ),
    ("stack_dagster", 'run = self.answer(mutation, LAUNCH_SHAPE, listed).get("launchRun", {}).get("run", {})'): (
        "the run field of Dagster's reply to a launch of its job: a GraphQL field, no command"
    ),
    ("stack_caddy", 'found = timed(lambda: stack.compose_run("up", "--detach", *words, timeout=timeout))'): (
        "the timed Compose call inside timed_up, whose whole command is the send of local.launched: it goes through the one launch path"
    ),
    ("stack_monitoring", 'CHANGING_VERBS = ("up", "start")'): (
        "the Compose verbs that start a service, which the runner sends only to its own local project (compose_run): a word list, no command"
    ),
    (
        "record_load",
        (
            'return [ "run", *slot, "--user", user, *self.options(["--env", f"SPARK_WORKLOAD={workload_of(words[0])}", *extra], words[0]), '
            '"--entrypoint", "python", SPARK_IMAGE, "-m", "spark.launcher", *words, ]'
        ),
    ): SPARK_SLOT,
    ("record_load", 'code, _ = docker("create", *spark_slot.slot_options(owner), "--label", resources.label, "--pull", "never", image())'): (SPARK_SLOT),
    ("bronze_host", 'command = [*self.compose, *profile, "run", "--no-TTY", "--no-deps", *launch_options(words, SPARK_JOB), *flags, *service_words]'): (
        SPARK_SLOT
    ),
}

# Statements of a runner that the scan of rule M4.2 flags (``launch_scan.own_environments``) and that stay, by runner and the whole statement's text, each with
# its reason.
OWN_ENVIRONMENTS = {
    (
        "commit_guards",
        "result = run_command(program, list(args), cwd=self.repo, env=self.env, timeout=deadline)",
    ): "git and the commit hooks in the fixture's own repository, with the fixture's own environment: no Docker command",
    (
        "deadline",
        'result = run_command("sh", probe_command, timeout=remaining if attempt_seconds is None else attempt_seconds)',
    ): "the probe of a host wait, a shell that prints a value or starts a sleep: no Docker command",
    (
        "run_record",
        "return run_command(program, args, keep_newlines=True, **options)",
    ): "the timed form of run_command: the program, its words and its environment are its caller's, and the scan reads that caller",
    (
        "ingestion_host",
        "self.process = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.DEVNULL, stderr=errors, start_new_session=True)  # noqa: S603",
    ): "the sampler of the deployed host, which reads over ssh with kubectl there: no Docker command of this computer",
    (
        "secret_sinks",
        "result = run_command(args[0], args[1:], input_text=stdin, timeout=timeout, cwd=cwd, env=run_registry.docker_env(env), keep_newlines=True)",
    ): "a command of this computer that takes the environment its caller built: a deploy's own, on the run's daemon; with none, the run's closed one",
    (
        "secret_sinks",
        'reading = {"PATH": f"{self.shim}:{os.environ.get(\'PATH\', \'\')}", "VANISH": "1" if script != OWNER_LIST else ""} if self.shim is not None else None',
    ): "a stand-in process read of the runner's own regressions, which puts a shim before the path: no Docker command",
    (
        "stack_joined",
        'result = run_command("docker", list(arguments), timeout=COMMAND_SECONDS, env=run_registry.docker_env(self.environment), keep_newlines=True)',
    ): "a runner of a paused phase: its commands and its deploy take the environment that its run builds, on the run's daemon",
    (
        "stack_joined",
        (
            'found = timed( lambda: run_command( str(ROOT / ".venv" / "bin" / "ansible-playbook"), ["-v", "-i", "localhost,", "--extra-vars", f"@{values}", '
            "str(playbook)], cwd=self.scratch, env=run_registry.docker_env(self.environment), timeout=ANSIBLE_SECONDS, keep_newlines=True, ) )"
        ),
    ): "a runner of a paused phase: its commands and its deploy take the environment that its run builds, on the run's daemon",
    (
        "stack_joined",
        (
            'result = run_command( self.docker_command[0], [*self.docker_command[1:], "--project-name", self.project, *arguments], '
            "env=run_registry.docker_env(self.environment), timeout=timeout, input_text=input_text, keep_newlines=True, )"
        ),
    ): "a runner of a paused phase: its commands and its deploy take the environment that its run builds, on the run's daemon",
    (
        "stack_joined",
        "result = run_command(words[0], words[1:], env=run_registry.docker_env(run.environment), timeout=timeout, keep_newlines=True)",
    ): "a runner of a paused phase: its commands and its deploy take the environment that its run builds, on the run's daemon",
    (
        "stack_joined",
        (
            'result = run_command( python, ["-m", "scripts.stack.admission", BATCH_GROUP, "--available-mib", str(available), "--running", ",".join(running)], '
            'cwd=ROOT, env=run_registry.docker_env({**os.environ, "OPERATOR_LOCAL_FOLDER": str(local)}), timeout=COMMAND_SECONDS, keep_newlines=True, )'
        ),
    ): "a runner of a paused phase: its admission command takes the run's own folder for the decision that it keeps, on the run's daemon",
    (
        "stack_joined",
        (
            'result = run_command( python, ["-m", "scripts.stack.groups", "up", BATCH_GROUP, "--compose-directory", str(run.compose), "--project", '
            "run.project], cwd=ROOT, env=run_registry.docker_env({**os.environ, **run.environment}), timeout=COMMAND_SECONDS, keep_newlines=True, )"
        ),
    ): "a runner of a paused phase: its commands and its deploy take the environment that its run builds, on the run's daemon",
}

# The Compose one-offs that a runner on the one launch path still writes as free-form words (rule M4.3: such a runner passes typed values and no Compose word),
# by runner and the whole statement's text, each with its reason: a known gap.
FREE_FORM_ONE_OFFS = {
    ("bronze_host", 'command = [*self.compose, *profile, "run", "--no-TTY", "--no-deps", *launch_options(words, SPARK_JOB), *flags, *service_words]'): (
        "bronze_host bypasses the deployed resource check: its Spark one-off moves onto the typed launch with the Bronze runners (lead, Dec 9 2026: out of"
        " scope of the shared one-off shape, F4-0)"
    ),
    (
        "ingestion_host",
        (
            'command = [ *compose, "--profile", SPARK_JOB_PROFILE, "run", "--no-TTY", "--no-deps", *slot_words(), "--user", '
            'f"{controller.SPARK_UID}:{controller.STAGING_GID}", "--volume", f"{project}_{controller.STAGING_VOLUME}:/staging:ro", '
            '"--entrypoint", "python", SPARK_JOB_SERVICE, "-m", "spark.launcher", SPARK_JOB, "--staging", f"/staging/{folder}", ]'
        ),
    ): (
        "ingestion_host bypasses the deployed resource check: its table checks one-off moves onto the typed launch with the ingestion runner (lead, Dec 9 2026:"
        " out of scope of the shared one-off shape, F4-0)"
    ),
    (
        "stack_joined",
        (
            'command = [ *run.docker_command, "--progress", "quiet", "--project-name", run.project, "--profile", '
            'profile_of_job(PROOF_JOB), "run", "--no-TTY", "--no-deps", *slot_words(), *progress_off(), *job_command(PROOF_JOB, '
            '"--branch", branch, "--base", "main", "--rows", "10"), ]  # fmt: skip'
        ),
    ): (
        "stack_joined still writes its catalog proof one-off as Compose words and starts it through launch_in_slot: its move onto the typed launch is out of"
        " scope of the shared one-off shape (lead, Dec 9 2026, F4-0)"
    ),
    ("stack_caddy", 'words = ("--progress", "quiet", "run", "--rm", "--no-deps", "-T", "--name", entry.name, "-e", f"{variable}={value}", "caddy")'): (
        "the Caddy refusal cases' one-off is a named container of the deployed Caddy service that launches through admitted_launch.launch with its registered"
        " entry; the typed one-off (compose_model.OneOff) has no container name, --rm or other service form, so it moves when that form is added (found by the"
        " scan's attached-option and bare-list forms, M4.4 round 1)"
    ),
    ("stack_replay", 'sent = [*self.compose_words(*files, flags=flags), "run", "--name", entry.name]'): (
        "the replay and streaming runners change in their own phase (lead, Dec 8 2026): their cases up each dependency before such a one-off, and one that"
        " Compose started instead would be in no launch"
    ),
}

# The runners that re-create a container under the name that the run launched before (``admitted_launch.launch_again``), each with its reason: named
# exceptions to the fresh-name part of rule M4.1(c) (lead answer Q4 a and its standing rule, Dec 5 2026): the code under test names the resource and the
# case must reuse it. Each re-creation reads the name free again by a fresh whole, clean read.
SAME_NAME_AGAIN = {
    "stack_postgres": (
        "the recreate case's deploy after the run removed its own container and network by the IDs recorded at their creation: the case proves that"
        " the named volume survives it, and the deploy role names the"
        " container and network from the project (lead answer Q4 a)"
    ),
    "stack_kafka": (
        "the registry case's up of Apicurio after the run's own removal of Apicurio alone: the case proves that the registry keeps nothing but what"
        " PostgreSQL holds, and Compose names the service's container from the project (F3 of round 7, launch_up_again)"
    ),
}

# The runners that use the start hook (``admitted_launch.change_at_start``) for a change that is no Docker name of the run, each with the reason (lead answer
# Q2 a, Dec 5 2026): such a change is pending only once its process is admitted to start, so a command that never started leaves nothing pending.
CHANGE_AT_START = {
    "ingestion_host": "the Dagster run launch, the raw-copy sync start and the ingestion stop on the host: no Docker name of the run, outside M4",
    "stack_dagster": "the changes of the deployed stack that a host run sends over SSH: no Docker name of the run, outside M4",
    "secret_sinks": "the start of the ingestion group in the code location over SSH: no Docker name of the run, outside M4",
}
# The helpers of the start hook that no runner on the one launch path may use for its own Docker names (design M4); F4 removes them.
SENT_MARKS = ("marked_at_launch", "launched_one_off", "dispatched", "sending_compose", "sending_services", "prove_pending")


# The runners on the one launch path that still use a sent mark, with the reason; the removal of the legacy marks takes each.
SENT_MARK_EXCEPTIONS = {
    "bronze_host": "the start time of a launch through the one launch path, for its settlement window (rule M4.1(b)): no mark of a name",
    "spark_launch": (
        "the shared launch of the Spark slot's one-offs: on_start runs at the job's own start, for a runner on the one launch path the pending line of the"
        " slot's ledger (no mark of a name), for a runner of the Spark one-off family not moved yet also its marks"
    ),
}


# The words that keep a listed Spark one-off alone and inside its limits, by runner: the start of its command, then each of the words.
SAFETY_ARGUMENTS = {
    "stack_joined": ("    command = [\n        *run.docker_command,", ('"--no-TTY"', '"--no-deps"', "*slot_words()")),
    "ingestion_host": (
        "    command = [\n        *compose,",
        ('"--no-TTY"', '"--no-deps"', "*slot_words()", 'f"{controller.SPARK_UID}:{controller.STAGING_GID}"'),
    ),
    "bronze_host": ("command = [*self.compose, *profile,", ('"--no-TTY"', '"--no-deps"', "*launch_options(words, SPARK_JOB)")),
    "record_load": ('            return [\n                "run",', ("*slot", "user")),
}


def shared_helpers(tree: ast.AST) -> set[str]:
    """The helpers of ``admitted_launch`` and ``run_registry`` that a runner uses: imported by name, or named as an attribute of either module (and the
    cleaner's ``prove_pending``). A field or variable of the runner's own that has the same name is none of them."""
    found = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module in ("tests.fast.admitted_launch", "tests.fast.run_registry"):
            found |= {alias.name for alias in node.names}
        elif isinstance(node, ast.Attribute) and (
            (isinstance(node.value, ast.Name) and node.value.id in ("admitted_launch", "run_registry")) or node.attr == "prove_pending"
        ):
            found.add(node.attr)
    return found


@cache
def statements(source: str) -> list[tuple[int, int]]:
    """The first and the last line of each statement of ``source``, without the body of one that has a body."""
    found = [node for node in ast.walk(ast.parse(source)) if isinstance(node, ast.stmt)]
    return [(node.lineno, max(node.lineno, node.body[0].lineno - 1) if hasattr(node, "body") else node.end_lineno or node.lineno) for node in found]


def flagged_text(lines: list[str], line: int) -> str:
    """The whole statement that a flagged line stands in, its lines joined by one space: an entry of the lists above names every word of its command."""
    first, last = max((span for span in statements("\n".join(lines)) if span[0] <= line <= span[1]), default=(line, line))
    return " ".join(text.strip() for text in lines[first - 1 : last])


@unittest.skipUnless(E2E.is_dir(), "no runners in this checkout")
class RunnerSources(unittest.TestCase):
    """Design M4: every launch of a runner of ``tests/e2e`` goes through ``admitted_launch.launch``; the lists above name what is not yet moved."""

    def flagged(self) -> dict[str, list[str]]:
        problems = launch_scan.runner_problems(E2E)
        return {stem: [flagged_text((E2E / f"{stem}.py").read_text().splitlines(), line) for line in lines] for stem, lines in problems.items()}

    def test_every_launch_of_a_runner_goes_through_the_one_launch_function(self) -> None:
        left = {stem: [text for text in texts if (stem, text) not in NOT_A_RUN_LAUNCH] for stem, texts in self.flagged().items() if stem not in NOT_MIGRATED}
        self.assertEqual([], sorted(stem for stem, texts in left.items() if texts), "a launch outside admitted_launch.launch")

    def test_the_start_hook_serves_only_the_listed_changes_that_are_no_docker_names(self) -> None:
        """A runner on the one launch path uses no sent mark but where it is listed with its reason, and the start hook for a change that is no Docker name
        only where it is listed; a listed runner that no longer uses it is a stale entry."""
        users, marks = set(), {}
        present = {path.stem for path in E2E.glob("*.py")}
        for path in sorted(E2E.glob("*.py")):
            if path.stem in NOT_MIGRATED:
                continue
            used = shared_helpers(ast.parse(path.read_text()))
            if "change_at_start" in used:
                users.add(path.stem)
            if found := sorted(used & set(SENT_MARKS)):
                marks[path.stem] = found
        # A listed runner that is not in this checkout (a Git-ignored runner in a tracked-only checkout) is not checked: only a present one can be stale.
        self.assertEqual(
            {stem for stem in SENT_MARK_EXCEPTIONS if stem in present}, marks.keys(), "a sent mark in a runner on the one launch path, or a stale exception"
        )
        listed = sorted((set(CHANGE_AT_START) - NOT_MIGRATED) & present)
        self.assertEqual(listed, sorted(users & set(CHANGE_AT_START)), "a listed runner no longer uses the start hook")
        self.assertEqual([], sorted(users - set(CHANGE_AT_START)), "the start hook in a runner that is not listed")

    def test_only_the_listed_runners_launch_again_under_an_earlier_name(self) -> None:
        """A runner on the one launch path re-creates under an earlier name only where it is listed with its reason; a listed runner that no longer does is a
        stale entry."""
        users = {path.stem for path in E2E.glob("*.py") if {"launch_again", "launch_up_again"} & set(shared_helpers(ast.parse(path.read_text())))}
        present = {path.stem for path in E2E.glob("*.py")}
        self.assertEqual([], sorted(users - set(SAME_NAME_AGAIN)), "a re-creation under an earlier name in a runner that is not listed")
        self.assertEqual(
            sorted((set(SAME_NAME_AGAIN) - NOT_MIGRATED) & present), sorted(users & set(SAME_NAME_AGAIN)), "a listed runner no longer launches again"
        )

    def test_a_listed_command_without_one_of_its_safety_arguments_is_not_the_listed_one(self) -> None:
        def listed(stem: str, source: str) -> set[str]:
            texts = {flagged_text(source.splitlines(), line) for line in (*launch_scan.free_form_runs(source), *launch_scan.unlaunched(source))}
            return {text for text in texts if (stem, text) in FREE_FORM_ONE_OFFS or (stem, text) in NOT_A_RUN_LAUNCH}

        for stem, (start, words) in SAFETY_ARGUMENTS.items():
            path = E2E / f"{stem}.py"
            if not path.is_file():
                continue
            source = path.read_text()
            self.assertEqual(1, source.count(start), stem)
            before, command = source.split(start)
            for word in words:
                with self.subTest(runner=stem, dropped=word):
                    self.assertTrue(f"{word}," in command, "the listed command does not hold the argument")
                    without = before + start + re.sub(re.escape(word) + r",\s*", "", command, count=1)
                    self.assertEqual(1, len(listed(stem, source) - listed(stem, without)), "the entry still matches the command without the argument")

    def test_each_listed_runner_and_line_is_still_flagged(self) -> None:
        """Every listed runner that is in this checkout is still flagged: a runner that is no longer flagged, or a line that is no longer there, is a stale
        entry. A listed runner that is not in this checkout (a Git-ignored runner in a checkout of the tracked files only) has nothing to check."""
        flagged = self.flagged()
        present = {path.stem for path in E2E.glob("*.py")}
        self.assertEqual([], sorted(stem for stem in NOT_MIGRATED & present if stem not in flagged), "a migrated runner is still listed as not migrated")
        stale = sorted({stem for stem, text in NOT_A_RUN_LAUNCH if stem in present and text not in flagged.get(stem, [])})
        self.assertEqual([], stale, "a listed line is no longer flagged")


if __name__ == "__main__":
    unittest.main()

"""The host mode of the phase 8 live batch (``tests/e2e/stream_host.py``) never reaches the deployed stack by accident, and its rules read the deploy's files.

The runner is untracked, so the tests run only where it is on disk. Nothing starts: a stand-in answers every Docker command.

Failure modes covered here:

- A Compose command that names a platform service (the deployed broker) takes a verb the batch does not need (``rm``, ``kill``, ``restart``, ``down``), or names
  no service at all, and would stop or remove the deployed stack. A ``stop``, ``start`` or ``up`` of the broker is sent.
- The project name of the batch is not its own (it starts with the deployed project's name), so a cleanup by label reaches the deployed containers.
- The environment file that the one-off services read holds a variable of the host's own environment (a credential) or leaves out a name that the overlay needs.
- The host ports or the topic settings drift from the deploy's own files (the Compose service files and ``compose/kafka/topics.txt``), so the batch would
  test a topic that is not the deployed one.
- The images that the batch launches are not the pinned ones that the host pulls and runs (``compose/image_pins.yml``, rendered by
  ``scripts/images/pins.py``): a local tag of the deploy's build list (the host builds nothing, so it does not exist there), a pin file that the source
  manifest does not list or that differs from it, or a pin file with no replay or Spark pin.
- The overlay publishes a port, names a container, mounts a volume of the platform, restarts a container by itself, depends on a platform service (a start would
  recreate it), uses a literal memory limit or points a service at a host name that is not the platform's.
- A topic that is not the batch's own (``feature_ready`` itself, ``warnings``, ``risk_scores``) is created or deleted by the batch.
- The ten-room measurement accepts a run that sampled nothing, or reads the lag, the memory or the processor use from the wrong sample.
- A topic is made before the run registry holds it, or a topic that the broker already held (the creation answers ``TopicExistsException``) or whose creation
  gave no clear answer is taken as the run's own and deleted at the end.
- The run's input topics do not stamp the broker's own append time, so the overlap of rooms is judged from a time that the producer chose.
- The wait for the run's own registry sends a request or sleeps past its deadline, or takes an answer that arrives after it.
"""

from __future__ import annotations

import contextlib
import hashlib
import http.client
import os
import re
import tempfile
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

from replay.service import registry as registry_client
from replay.service.registry import RegistryClient
from scripts.images import pins
from scripts.process import CompletedProcess, TimeoutExpired
from scripts.stack.yaml_text import load_yaml
from tests.fast import run_minimal, run_registry
from tests.fast.docker_host_stand_in import without_daemon
from tests.fast.runner_import import import_runner

ROOT = Path(__file__).resolve().parents[2]
RUN_HEX = "0a1b2c3d"
RUNNER = ROOT / "tests" / "e2e" / "stream_host.py"
OVERLAY = ROOT / "tests" / "e2e" / "stream_stack" / "compose.host.yml"
COMPOSE = ROOT / "compose"
SERVICES = {"replay", "stream", "probe", "batch", "compat_registry"}


def done(code: int = 0, text: str = "", error: str = "") -> CompletedProcess[str]:
    return CompletedProcess(["docker"], code, text, error)


def host_record(module: Any) -> run_minimal.MinimalRecord:
    return run_minimal.MinimalRecord(feature="stand-in", slug="stream_host", rerun="none", sources=(Path(module.__file__),))


@unittest.skipUnless(RUNNER.is_file(), "the temporary host runner is not in this checkout")
class HostRunnerCase(unittest.TestCase):
    def setUp(self) -> None:
        self.module: ModuleType = import_runner("stream_host")
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.scratch = Path(scratch.name)
        self.calls: list[tuple[str, tuple[str, ...]]] = []

    def stack(self, answers: dict[str, CompletedProcess[str]] | None = None) -> Any:
        """A host stack of a run with a registry of its own, whose every command is answered by the first matching word of ``answers`` and recorded in
        ``self.calls``."""
        work = self.scratch / "work"
        run = work / "run"
        run.mkdir(parents=True, exist_ok=True)

        def runner(program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
            args = without_daemon(args) if program == "sudo" else args
            self.calls.append((program, tuple(args)))
            # The claim before a create reads the exact name by the shared rule (``run_registry.name_free``): Docker's missing-name answer.
            if args[2:4] == ["container", "inspect"]:
                return CompletedProcess(["docker"], 1, "", "Error: No such container: synthetic\n")
            for word, answer in (answers or {}).items():
                if word in args:
                    return answer
            if "--list" in args:
                return done(0, DEPLOYED_LISTING)
            return done()

        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="host_registry_"))), RUN_HEX)
        with mock.patch.object(self.module, "run_command", runner):
            stack = self.module.HostStack(host_record(self.module), registry, "replay:test", "spark:test", work / "landed", run, work)
        self.runner = runner
        return stack

    def run_stack(self, stack: Any, method: str, *args: Any, **options: Any) -> Any:
        with mock.patch.object(self.module, "run_command", self.runner):
            return getattr(stack, method)(*args, **options)


class WarnedReads(HostRunnerCase):
    """Reviewer case: a read whose reply is whole but has a diagnostic on standard error beside it is no answer."""

    WARNING = "WARNING: synthetic diagnostic\n"

    def test_an_address_document_with_a_diagnostic_beside_it_is_no_document(self) -> None:
        stack = self.stack({"inspect": done(0, '{"synthetic": 1}\n', self.WARNING)})
        self.assertIsNone(self.run_stack(stack, "engine_document", "network", "inspect", "synthetic"))

    def test_a_container_id_or_a_deployed_container_with_a_diagnostic_beside_it_blocks_the_run(self) -> None:
        identity = "b" * 64
        for method, word, argument in (("container_identity", "inspect", "synthetic"), ("platform_container", "ps", "apicurio")):
            with self.subTest(method):
                stack = self.stack({word: done(0, f"{identity}\n", self.WARNING)})
                with self.assertRaises(self.module.Blocked):
                    self.run_stack(stack, method, argument)


class PlatformTargetRules(HostRunnerCase):
    def test_a_platform_service_takes_only_the_verbs_the_batch_needs(self) -> None:
        for arguments in (
            ("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--list"),
            ("exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:9092", "--topic", "replay_events_p8h_abcd1234_control"),
        ):
            with self.subTest(arguments=arguments):
                self.assertEqual("platform", self.module.compose_target(arguments))

    def test_the_batchs_own_services_take_every_verb(self) -> None:
        for arguments in (
            ("run", "--rm", "-T", "stream"),
            ("run", "--detach", "-T", "stream"),
            ("up", "--detach", "replay"),
            ("kill", "replay"),
            ("rm", "--force", "replay"),
            ("run", "--rm", "-T", "--no-deps", "--entrypoint", "python", "replay", "/probe/plant_late.py"),
        ):
            with self.subTest(arguments=arguments):
                self.assertEqual("batch", self.module.compose_target(arguments))

    def test_a_verb_that_could_stop_or_remove_the_deployed_stack_is_refused(self) -> None:
        for arguments in (
            ("stop", "kafka"),
            ("start", "kafka"),
            ("rm", "--force", "kafka"),
            ("kill", "kafka"),
            ("restart", "kafka"),
            ("down",),
            ("down", "--volumes"),
            ("down", "replay"),
            ("stop",),
            ("up", "--detach"),
            ("stop", "apicurio"),
            ("exec", "-T", "nessie", "ls"),
            ("run", "--rm", "kafka"),
            ("pause", "kafka"),
            ("up", "--detach", "--wait", "--wait-timeout", "400", "kafka"),
            ("up", "--no-recreate", "kafka"),
            ("stop", "kafka", "apicurio"),
            ("stop", "kafka", "replay"),
            ("start", "kafka", "nessie"),
            ("start", "apicurio", "kafka"),
            ("stop", "--timeout", "1", "kafka"),
            ("exec", "-T", "kafka", "sh", "-c", "rm -rf /var/lib/kafka/data"),
            ("exec", "-T", "kafka", "/opt/kafka/bin/kafka-delete-records.sh"),
            ("exec", "-T", "kafka", "/opt/kafka/bin/../bin/kafka-topics.sh"),
            ("exec", "kafka", "/opt/kafka/bin/kafka-topics.sh"),
            ("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "&&", "nessie"),
        ):
            with self.subTest(arguments=arguments), self.assertRaises(self.module.PlatformRefusal):
                self.module.compose_target(arguments)

    def test_the_platform_command_names_the_deployed_project_and_its_three_env_files(self) -> None:
        stack = self.stack()
        self.run_stack(stack, "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--list")
        program, arguments = self.calls[-1]
        self.assertEqual("sudo", program)
        self.assertEqual(("-n", "docker", "compose"), arguments[:3])
        self.assertEqual("surgical_risk", arguments[arguments.index("--project-name") + 1])
        self.assertEqual("/opt/platform/compose", arguments[arguments.index("--project-directory") + 1])
        env_files = [arguments[index + 1] for index, word in enumerate(arguments) if word == "--env-file"]
        self.assertEqual(["/opt/platform/compose/limits.env", "/opt/platform/compose/host.env", "/opt/platform/compose/profiles.env"], env_files)
        self.assertEqual("/opt/platform/compose/compose.yml", arguments[arguments.index("--file") + 1])

    def test_the_batch_command_names_its_own_project_and_the_overlay(self) -> None:
        stack = self.stack()
        self.run_stack(stack, "one_off", "--rm", "-T", "stream")
        _, arguments = self.calls[-1]
        project = arguments[arguments.index("-p") + 1]
        self.assertTrue(project.startswith("p8-host-"))
        self.assertNotEqual("surgical_risk", project)
        self.assertEqual(str(self.module.OVERLAY), arguments[arguments.index("-f") + 1])
        self.assertEqual("/opt/platform/compose/limits.env", arguments[arguments.index("--env-file") + 1])

    def test_every_docker_command_runs_under_sudo_without_a_prompt(self) -> None:
        stack = self.stack()
        self.run_stack(stack, "docker", "ps")
        self.assertEqual(("sudo", ("-n", "docker", "ps")), self.calls[-1])

    def test_a_project_that_is_not_the_batchs_own_is_refused(self) -> None:
        for name in ("surgical_risk", "surgical_risk-x", "p8-stream-abcd"):
            with self.subTest(name=name), self.assertRaises(self.module.PlatformRefusal):
                self.module.check_project(name)
        self.module.check_project("p8-host-abcd1234-5d7bc46b")
        with self.assertRaises(self.module.PlatformRefusal):
            self.module.check_project("p8-host-abcd1234")

    def test_the_stack_project_passes_the_check(self) -> None:
        stack = self.stack()
        self.module.check_project(stack.project)


class Cleanup(HostRunnerCase):
    def test_the_teardown_refuses_a_project_that_is_not_the_batchs_own(self) -> None:
        with mock.patch.object(self.module, "run_command") as runner:
            self.assertEqual(2, self.module.teardown_host("surgical_risk"))
            runner.assert_not_called()


PLATFORM_TOPICS = ("replay_events", "feature_ready", "warnings", "risk_scores", "__consumer_offsets")
# The answer of a broker that lists what the deploy made: a listing that lacks one of these is not the broker's whole answer.
DEPLOYED_LISTING = "".join(f"{name}\n" for name in PLATFORM_TOPICS)


class Topics(HostRunnerCase):
    """The batch's topics are its own: named with the run's token, refused when they exist, deleted only when this run made them."""

    def topic_arguments(self, flag: str) -> list[tuple[str, ...]]:
        return [arguments for _, arguments in self.calls if flag in arguments]

    def test_a_run_topic_name_holds_the_kind_the_run_token_and_the_case(self) -> None:
        self.assertEqual("replay_events_p8h_0123abcd_control", self.module.run_topic("input", "0123abcd", "control"))
        self.assertEqual("feature_ready_p8h_0123abcd_control", self.module.run_topic("output", "0123abcd", "control"))

    def test_only_a_name_of_this_run_passes_the_check(self) -> None:
        for name in (
            *PLATFORM_TOPICS,
            "replay_events_",
            "feature_ready_control",
            "replay_events_p8h_ffffffff_control",
            "replay_events_p8h_0123abcd",
            "replay_events_p8h_0123abcd_Control",
        ):
            with self.subTest(name=name), self.assertRaises(self.module.PlatformRefusal):
                self.module.check_run_topic(name, "0123abcd")
        for name in ("replay_events_p8h_0123abcd_control", "feature_ready_p8h_0123abcd_broker_restart"):
            self.assertEqual(name, self.module.check_run_topic(name, "0123abcd"))

    def test_the_input_topic_is_made_with_the_settings_of_the_deployed_input_topic(self) -> None:
        rows = self.module.topic_rows()
        text = " ".join(self.module.create_arguments("replay_events_p8h_0123abcd_control", rows, "0123abcd"))
        for wanted in (
            "--partitions 10",
            "retention.ms=129600000",
            "retention.bytes=2147483648",
            "segment.bytes=134217728",
            "flush.messages=1",
            "cleanup.policy=delete",
        ):
            self.assertIn(wanted, text)
        self.assertIn("--topic replay_events_p8h_0123abcd_control", text)

    def test_a_run_output_topic_takes_the_settings_of_feature_ready(self) -> None:
        rows = self.module.topic_rows()
        private = " ".join(self.module.create_arguments("feature_ready_p8h_0123abcd_control", rows, "0123abcd"))
        deployed = " ".join(rows_arguments(self.module, rows))
        self.assertEqual(deployed.replace("--topic feature_ready", "--topic feature_ready_p8h_0123abcd_control"), private)

    def test_a_creation_never_says_if_not_exists(self) -> None:
        rows = self.module.topic_rows()
        for name in ("replay_events_p8h_0123abcd_a", "feature_ready_p8h_0123abcd_a"):
            self.assertNotIn("--if-not-exists", self.module.create_arguments(name, rows, "0123abcd"))

    def test_a_platform_topic_is_not_the_batchs_to_create(self) -> None:
        rows = self.module.topic_rows()
        for name in PLATFORM_TOPICS:
            with self.subTest(name=name), self.assertRaises(self.module.PlatformRefusal):
                self.module.create_arguments(name, rows, "0123abcd")

    def test_a_stack_refuses_to_create_a_platform_topic_or_one_of_another_run(self) -> None:
        stack = self.stack()
        for name in (*PLATFORM_TOPICS, "replay_events_p8h_ffffffff_control"):
            with self.subTest(name=name), self.assertRaises(self.module.PlatformRefusal):
                self.run_stack(stack, "create_topic", name)
        self.assertFalse(self.topic_arguments("--create"))
        self.assertEqual([], registered_topics(stack))

    def test_a_stack_refuses_a_topic_that_already_exists_and_sends_no_creation(self) -> None:
        answers = {"--never": done()}
        stack = self.stack(answers)
        existing = self.module.run_topic("input", stack.token, "control")
        answers["--list"] = done(0, f"{DEPLOYED_LISTING}{existing}\n")
        with self.assertRaises(self.module.Blocked):
            self.run_stack(stack, "create_topic", existing)
        self.assertFalse(self.topic_arguments("--create"))
        self.assertEqual([], registered_topics(stack))

    def test_a_stack_records_a_topic_it_made_before_its_creation_and_names_it_with_its_own_token(self) -> None:
        stack = self.stack()
        held: list[list[str]] = []

        def creating(program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
            self.calls.append((program, tuple(args)))
            if "--create" in args:
                held.append([name for name, _ in registered_topics(stack)])
            return done(0, DEPLOYED_LISTING if "--list" in args else "")

        self.runner = creating
        topic = self.run_stack(stack, "new_input_topic", "control")
        self.assertEqual(f"replay_events_p8h_{stack.token}_control", topic)
        self.assertEqual(topic, stack.input_topic)
        self.assertEqual(topic, stack.env["STREAM_INPUT_TOPIC"])
        output = self.run_stack(stack, "new_output_topic", "control")
        self.assertEqual(f"feature_ready_p8h_{stack.token}_control", output)
        self.assertEqual([[topic], [topic, output]], held)
        self.assertEqual([(topic, True), (output, True)], registered_topics(stack))
        self.assertEqual({topic, output}, {arguments[arguments.index("--topic") + 1] for arguments in self.topic_arguments("--create")})

    def broker(self, *, stays: str = "") -> set[str]:
        """The deployed broker's topics as the commands change them; a topic whose name ends with ``stays`` refuses its deletion."""
        held = set(PLATFORM_TOPICS)

        def broker(program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
            self.calls.append((program, tuple(args)))
            if "--create" in args:
                held.add(args[args.index("--topic") + 1])
            if "--delete" in args:
                name = args[args.index("--topic") + 1]
                if stays and name.endswith(stays):
                    return done(1, "", "no")
                held.discard(name)
            return done(0, "".join(f"{name}\n" for name in sorted(held)) if "--list" in args else "")

        self.runner = broker
        return held

    def remove_topics(self, stack: Any) -> list[bool]:
        with mock.patch.object(self.module, "run_command", self.runner):
            cleaner = stack.cleaner()
            return [cleaner.remove(entry) for entry in stack.registry.entries("topic")]

    def test_a_whole_run_of_topic_work_never_creates_or_deletes_a_platform_topic(self) -> None:
        stack = self.stack()
        held = self.broker()
        for case in ("control", "resent", "late"):
            self.run_stack(stack, "new_input_topic", case)
            self.run_stack(stack, "new_output_topic", case)
        self.assertEqual([True] * 6, self.remove_topics(stack))
        touched = [arguments[arguments.index("--topic") + 1] for flag in ("--create", "--delete") for arguments in self.topic_arguments(flag)]
        self.assertEqual(12, len(touched))
        for name in touched:
            self.assertIn(f"_p8h_{stack.token}_", name)
            self.assertNotIn(name, PLATFORM_TOPICS)
        self.assertEqual(set(PLATFORM_TOPICS), held)

    def test_a_deletion_that_fails_does_not_end_the_others_and_a_platform_topic_cannot_be_registered(self) -> None:
        stack = self.stack()
        held = self.broker(stays="_control")
        self.run_stack(stack, "new_input_topic", "control")
        second = self.run_stack(stack, "new_output_topic", "late")
        with self.assertRaises(ValueError):
            stack.registry.add("topic", "replay_events")
        self.assertEqual([False, True], self.remove_topics(stack))
        self.assertNotIn(second, held)

    def test_the_cleaner_never_sends_the_deletion_of_a_topic_of_another_form(self) -> None:
        stack = self.stack()
        held = self.broker()
        held.add(f"another_{stack.token}")
        stack.registry.created(stack.registry.add("topic", f"another_{stack.token}"))
        self.assertEqual([False], self.remove_topics(stack))
        self.assertFalse(self.topic_arguments("--delete"))

    def not_the_runs(self, stack: Any, topic: str) -> None:
        """The topic is on the registry with no proof that the run made it, and neither the run's cleaner nor the cleaner of a later teardown, which loads the
        registry, sends a deletion of it when the broker holds it."""
        self.assertEqual([(topic, False)], registered_topics(stack))

        def holding(program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
            self.calls.append((program, tuple(args)))
            return done(0, f"{DEPLOYED_LISTING}{topic}\n" if "--list" in args else "")

        self.runner = holding
        self.assertEqual([False], self.remove_topics(stack))
        loaded = run_registry.Registry.load(stack.registry.path)
        with mock.patch.object(self.module, "run_command", holding):
            self.assertFalse(self.module.host_cleaner(loaded, None).remove(loaded.entries("topic")[0]))
        self.assertFalse(self.topic_arguments("--delete"))

    def test_a_listing_that_lacks_a_deployed_topic_is_no_listing_and_nothing_is_registered_or_created(self) -> None:
        for listed in ("", "replay_events\nfeature_ready\n", "a warning of the tool\n"):
            with self.subTest(listed=listed):
                self.calls.clear()
                stack = self.stack({"--list": done(0, listed)})
                with self.assertRaises(self.module.Blocked):
                    self.run_stack(stack, "create_topic", self.module.run_topic("input", stack.token, "control"))
                self.assertEqual(([], []), (self.topic_arguments("--create"), registered_topics(stack)))

    def test_a_creation_that_ended_in_a_client_error_after_a_listing_that_hid_the_topic_is_never_deleted(self) -> None:
        stack = self.stack()
        topic = self.module.run_topic("input", stack.token, "control")

        def failing(program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
            self.calls.append((program, tuple(args)))
            if "--create" in args:
                raise RuntimeError("the client ended with an error")
            return done(0, DEPLOYED_LISTING)

        self.runner = failing
        with self.assertRaises(RuntimeError):
            self.run_stack(stack, "create_topic", topic)
        self.not_the_runs(stack, topic)

    def test_a_creation_that_answers_topic_exists_is_not_the_runs_and_is_never_deleted(self) -> None:
        stack = self.stack(
            {
                "--create": done(1, "", "Error while executing topic command : Topic 'x' already exists.\nTopicExistsException"),
                "--list": done(0, DEPLOYED_LISTING),
            }
        )
        topic = self.module.run_topic("input", stack.token, "control")
        with self.assertRaisesRegex(self.module.Blocked, "not this run's"):
            self.run_stack(stack, "create_topic", topic)
        self.not_the_runs(stack, topic)

    def test_a_creation_that_gave_no_answer_is_kept_for_inspection_and_never_deleted(self) -> None:
        stack = self.stack()
        topic = self.module.run_topic("input", stack.token, "control")

        def silent(program: str, args: list[str], **options: Any) -> CompletedProcess[str]:
            self.calls.append((program, tuple(args)))
            if "--create" in args:
                raise TimeoutExpired(args, 180)
            return done(0, DEPLOYED_LISTING)

        self.runner = silent
        with self.assertRaises(TimeoutExpired):
            self.run_stack(stack, "create_topic", topic)
        self.not_the_runs(stack, topic)

    def test_a_creation_that_failed_for_another_reason_may_have_made_the_topic_and_is_kept(self) -> None:
        stack = self.stack({"--create": done(1, "", "TimeoutException: Timed out waiting for a node assignment"), "--list": done(0, DEPLOYED_LISTING)})
        topic = self.module.run_topic("input", stack.token, "control")
        with self.assertRaises(self.module.Blocked):
            self.run_stack(stack, "create_topic", topic)
        self.not_the_runs(stack, topic)

    def test_the_input_topics_stamp_the_brokers_append_time_and_the_output_topics_keep_the_deployed_settings(self) -> None:
        rows = self.module.topic_rows()
        stamped = self.module.create_arguments("replay_events_p8h_0123abcd_control", rows, "0123abcd")
        self.assertIn("message.timestamp.type=LogAppendTime", stamped)
        plain = self.module.create_arguments("feature_ready_p8h_0123abcd_control", rows, "0123abcd")
        self.assertFalse([item for item in plain if "timestamp" in item])

    def test_the_input_topic_is_never_reset(self) -> None:
        stack = self.stack()
        with self.assertRaises(self.module.PlatformRefusal):
            stack.reset_input_topic()
        self.assertFalse(self.topic_arguments("--delete"))

    def test_starting_the_stack_registers_the_batchs_volumes_before_any_command_and_sends_no_creation_and_no_deletion(self) -> None:
        stack = self.stack({"ps": done(0, "abc\n"), "inspect": done(0, "healthy\n"), "--describe": done(0, "PartitionCount: 10")})
        self.run_stack(stack, "start")
        self.assertRegex(stack.project, rf"^p8-host-{RUN_HEX}-[0-9a-f]{{8}}$", "the project's name is launch-unique (design M4)")
        # What the batch's one-offs mount, as the overlay declares it.
        volumes = ("lake_warehouse", "probe_scratch", "replay_state", "stream_checkpoints", "stream_scratch")
        self.assertEqual([f"{stack.project}_{name}" for name in volumes], [entry.name for entry in stack.registry.entries("volume")])
        # The one network of the batch's project is the one of the run's own registry. Nothing here creates it or a container.
        self.assertEqual([f"{stack.project}_compat"], [entry.name for entry in stack.registry.entries("network", "container")])
        self.assertFalse(self.topic_arguments("--create"))
        self.assertFalse(self.topic_arguments("--delete"))

    def test_the_topic_tool_refuses_a_creation_deletion_or_change_of_a_topic_that_is_not_the_runs(self) -> None:
        stack = self.stack()
        for flag in ("--create", "--delete", "--alter"):
            for name in PLATFORM_TOPICS:
                with self.subTest(flag=flag, name=name), self.assertRaises(self.module.PlatformRefusal):
                    self.run_stack(stack, "topics_tool", flag, "--topic", name)
        self.assertFalse([arguments for _, arguments in self.calls if "kafka-topics.sh" in " ".join(arguments)])


def registered_topics(stack: Any) -> list[tuple[str, bool]]:
    """Each topic of the run's registry, by name, with whether the registry holds the proof that the run made it."""
    return [(entry.name, stack.registry.owns(entry)) for entry in stack.registry.entries("topic")]


def rows_arguments(module: ModuleType, rows: dict[str, Any]) -> list[str]:
    """The creation arguments of the deployed ``feature_ready`` topic as the old runner built them, for comparison with a run topic's."""
    row = rows["feature_ready"]
    configs = [item for key, value in row.configs().items() for item in ("--config", f"{key}={value}")]
    return ["--create", "--topic", "feature_ready", "--partitions", str(row.partitions), "--replication-factor", "1", *configs]


class Environment(HostRunnerCase):
    def test_the_env_file_holds_the_overlays_names_and_nothing_of_the_hosts_environment(self) -> None:
        stack = self.stack()
        with mock.patch.dict(os.environ, {"AWS_SECRET_ACCESS_KEY": "hunter2", "SOME_HOST_SETTING": "kept-out", "GITHUB_TOKEN": "t0ken"}):
            self.run_stack(stack, "one_off", "--rm", "-T", "stream")
        text = stack.env_file.read_text()
        self.assertNotIn("hunter2", text)
        self.assertNotIn("t0ken", text)
        self.assertNotIn("SOME_HOST_SETTING", text)
        self.assertNotIn("kept-out", text)
        values = self.module.parse_environment_file(text)
        for name in ("REPLAY_IMAGE", "SPARK_IMAGE", "RUN_DIR", "LANDED_DIR", "PROBE_DIR", "PLATFORM_NETWORK", "STREAM_CASE", "STREAM_BRANCH"):
            self.assertIn(name, values)
        self.assertEqual("surgical_risk_default", values["PLATFORM_NETWORK"])

    def test_the_run_s_own_registry_is_the_image_of_the_deployed_registry_s_service_file(self) -> None:
        service_file: Any = load_yaml((COMPOSE / "services" / "apicurio.yml").read_text())
        deployed = service_file["services"]["apicurio"]["image"]
        stack = self.stack()
        self.run_stack(stack, "one_off", "--rm", "-T", "stream")
        self.assertEqual(deployed, self.module.parse_environment_file(stack.env_file.read_text())["COMPAT_REGISTRY_IMAGE"])
        overlay: Any = load_yaml(OVERLAY.read_text())
        self.assertIn("COMPAT_REGISTRY_IMAGE", overlay["services"]["compat_registry"]["image"])

    def test_a_setting_of_the_job_reaches_the_file_on_the_next_command(self) -> None:
        stack = self.stack()
        self.run_stack(stack, "one_off", "--rm", "-T", "stream")
        stack.env["STREAM_MAX_SECONDS"] = "77"
        self.run_stack(stack, "one_off", "--rm", "-T", "stream")
        self.assertEqual("77", self.module.parse_environment_file(stack.env_file.read_text())["STREAM_MAX_SECONDS"])

    def test_parse_environment_file_reads_pairs_and_refuses_a_line_without_one(self) -> None:
        self.assertEqual({"A": "1", "B": "two words"}, self.module.parse_environment_file("# a comment\n\nA=1\nB=two words\n"))
        with self.assertRaises(ValueError):
            self.module.parse_environment_file("A=1\nnot a pair\n")

    def test_the_host_ports_come_from_the_host_file_and_default_to_the_compose_defaults(self) -> None:
        self.assertEqual((8123, 19999), self.module.host_ports({"APICURIO_HOST_PORT": "8123", "NESSIE_HOST_PORT": "19999"}))
        apicurio = re.search(r"APICURIO_HOST_PORT:-(\d+)", (COMPOSE / "services" / "apicurio.yml").read_text())
        nessie = re.search(r"NESSIE_HOST_PORT:-(\d+)", (COMPOSE / "services" / "nessie.yml").read_text())
        if apicurio is None or nessie is None:
            self.fail("a compose service file has no default host port")
        self.assertEqual((int(apicurio[1]), int(nessie[1])), self.module.host_ports({}))

    def test_the_compose_files_name_the_rendered_pin_variables_and_no_local_tag(self) -> None:
        for file, variable in (("replay.yml", "IMAGE_REPLAY"), ("spark_silver.yml", "IMAGE_SPARK")):
            with self.subTest(file=file):
                text = (COMPOSE / "services" / file).read_text()
                self.assertIn(f"image: ${{{variable}:?", text)
                self.assertNotIn("surgical-risk-", text)

    def test_the_deployed_network_is_the_compose_project_name_and_default(self) -> None:
        name = re.search(r"^name: (\S+)", (COMPOSE / "compose.yml").read_text(), re.MULTILINE)
        if name is None:
            self.fail("compose.yml names no project")
        self.assertEqual(f"{name[1]}_default", self.module.PLATFORM_NETWORK)
        self.assertEqual(name[1], self.module.DEPLOYED_PROJECT)


class Images(HostRunnerCase):
    """The host runs the pinned images that its Compose renders from ``compose/image_pins.yml``. It builds nothing, so a local tag is not there."""

    PIN = "compose/image_pins.yml"
    INVENTORY = "ansible/group_vars/all.yml"

    def checkout(self, text: str | None = None, *, listed: bool = True, digest: str | None = None) -> tuple[Path, Any]:
        """A checkout folder with the image inventory and a pin file (the real one unless ``text`` is given), and a manifest that lists both, or without the pin
        file when ``listed`` is false."""
        root = self.scratch / "checkout"
        (root / "compose").mkdir(parents=True, exist_ok=True)
        body = (COMPOSE / "image_pins.yml").read_text() if text is None else text
        (root / self.PIN).write_text(body)
        inventory = (ROOT / self.INVENTORY).read_text()
        (root / self.INVENTORY).parent.mkdir(parents=True, exist_ok=True)
        (root / self.INVENTORY).write_text(inventory)
        files = {"compose/services/kafka.yml": "1" * 64, self.INVENTORY: hashlib.sha256(inventory.encode()).hexdigest()}
        if listed:
            files[self.PIN] = digest or hashlib.sha256(body.encode()).hexdigest()
        return root, self.module.SourceManifest("0" * 40, files)

    def rendered(self) -> dict[str, str]:
        """The settings that the host's Compose reads, from the repository's own renderer and pin file."""
        names = [image["name"] for image in pins.load_images()]
        values: dict[str, str] = self.module.parse_environment_file(pins.render_environment(pins.load(), names))
        return values

    def test_the_references_equal_the_pin_files_as_the_compose_stack_renders_them(self) -> None:
        root, manifest = self.checkout()
        replay, spark = self.module.deployed_images(manifest, root)
        rendered = self.rendered()
        self.assertEqual((rendered["IMAGE_REPLAY"], rendered["IMAGE_SPARK"]), (replay, spark))
        found = pins.load()
        self.assertEqual((found["replay"]["digest"], found["spark"]["digest"]), (replay, spark))

    def test_a_reference_is_a_digest_of_the_pin_files_repository_and_never_a_local_tag_of_the_deploy_list(self) -> None:
        root, manifest = self.checkout()
        local_tags = {image["tag"] for image in pins.load_images()}
        for reference in self.module.deployed_images(manifest, root):
            with self.subTest(reference=reference):
                self.assertRegex(reference, r"^[^@\s]+@sha256:[0-9a-f]{64}$")
                self.assertNotIn(reference, local_tags)
                self.assertFalse(reference.startswith("surgical-risk-"))

    def test_the_runners_text_names_no_local_image_tag_and_does_not_read_the_deploy_list_for_what_it_launches(self) -> None:
        source = RUNNER.read_text()
        self.assertNotRegex(source, r"surgical-risk-(replay|spark|dagster)")
        self.assertNotIn("compose_stack_built_images", source)
        self.assertNotIn("GROUP_VARIABLES", source)

    def test_the_references_that_reach_the_overlays_file_are_the_pinned_ones(self) -> None:
        root, manifest = self.checkout()
        replay, spark = self.module.deployed_images(manifest, root)
        registry = run_registry.Registry(Path(self.enterContext(tempfile.TemporaryDirectory(prefix="host_registry_"))), RUN_HEX)
        stack = self.module.HostStack(host_record(self.module), registry, replay, spark, self.scratch / "l", self.scratch, self.scratch)
        self.assertEqual((replay, spark), (stack.env["REPLAY_IMAGE"], stack.env["SPARK_IMAGE"]))
        self.assertEqual(self.rendered()["IMAGE_REPLAY"], stack.env["REPLAY_IMAGE"])

    def test_the_references_come_from_the_bytes_that_were_hashed_and_not_from_a_second_read(self) -> None:
        root, manifest = self.checkout()
        pinned = pins.load()
        changed = pinned["spark"]["digest"].replace(pinned["spark"]["digest"][-64:], "e" * 64)
        other = (COMPOSE / "image_pins.yml").read_text().replace(pinned["spark"]["digest"], changed)
        self.assertNotEqual(other, (COMPOSE / "image_pins.yml").read_text())
        original = Path.read_bytes
        swapped: list[bool] = []

        def swap_after_the_read(path: Path) -> bytes:
            data = original(path)
            if path.name == "image_pins.yml" and not swapped:
                swapped.append(True)
                path.write_text(other)
            return data

        with mock.patch.object(Path, "read_bytes", swap_after_the_read):
            replay, spark = self.module.deployed_images(manifest, root)
        self.assertEqual([True], swapped)
        self.assertEqual((pinned["replay"]["digest"], pinned["spark"]["digest"]), (replay, spark))

    def test_an_image_inventory_that_was_altered_after_the_manifest_refuses_the_run(self) -> None:
        root, manifest = self.checkout()
        (root / self.INVENTORY).write_text((root / self.INVENTORY).read_text() + "# edited on the host\n")
        with self.assertRaisesRegex(self.module.Blocked, f"{self.INVENTORY} differs from the source manifest"):
            self.module.deployed_images(manifest, root)

    def test_an_image_inventory_that_the_manifest_does_not_list_refuses_the_run(self) -> None:
        root, manifest = self.checkout()
        del manifest.files[self.INVENTORY]
        with self.assertRaisesRegex(self.module.Blocked, f"no entry for {self.INVENTORY}"):
            self.module.deployed_images(manifest, root)

    def test_the_images_are_read_by_the_host_runners_shared_reader_against_the_runs_own_manifest(self) -> None:
        root, manifest = self.checkout()
        (root / "runner_manifest.json").write_text("not the manifest that the run read")
        asked: list[tuple[object, Path]] = []
        shared = import_runner("host_checkout").pinned_references

        def reader(files: object, given: Path) -> dict[str, str]:
            asked.append((files, given))
            found: dict[str, str] = shared(files, given)
            return found

        with mock.patch.object(self.module, "pinned_references", reader):
            self.module.deployed_images(manifest, root)
        self.assertEqual([(manifest.files, root)], asked)

    def test_the_shared_reader_is_a_runner_file_that_the_run_checks_against_its_manifest(self) -> None:
        self.assertIn("tests/e2e/host_checkout.py", self.module.runner_files(ROOT))

    def test_a_pin_file_that_the_manifest_does_not_list_refuses_the_run(self) -> None:
        root, manifest = self.checkout(listed=False)
        with self.assertRaises(self.module.Blocked):
            self.module.deployed_images(manifest, root)

    def test_a_pin_file_that_differs_from_the_manifest_refuses_the_run(self) -> None:
        root, manifest = self.checkout(digest="f" * 64)
        with self.assertRaises(self.module.Blocked):
            self.module.deployed_images(manifest, root)

    def test_a_missing_pin_file_refuses_the_run(self) -> None:
        root, manifest = self.checkout()
        (root / self.PIN).unlink()
        with self.assertRaises(self.module.Blocked):
            self.module.deployed_images(manifest, root)

    def test_a_pin_file_without_the_replay_or_spark_pin_refuses_the_run_and_names_no_tag(self) -> None:
        for name in ("replay", "spark"):
            with self.subTest(missing=name):
                found = {key: value for key, value in pins.load().items() if key != name}
                path = self.scratch / f"pins_{name}.yml"
                pins.write(path, found)
                root, manifest = self.checkout(path.read_text())
                with self.assertRaises(self.module.Blocked):
                    self.module.deployed_images(manifest, root)

    def test_a_pin_file_that_is_not_the_fixed_shape_refuses_the_run(self) -> None:
        root, manifest = self.checkout("images:\n  replay:\n    tag: surgical-risk-replay:1.7.2\n    digest: surgical-risk-replay:1.7.2\n")
        with self.assertRaises(self.module.Blocked):
            self.module.deployed_images(manifest, root)


class Clock:
    """A clock that moves only when a request or a sleep of the stand-in takes time."""

    def __init__(self) -> None:
        self.now = 0.0
        self.requests: list[float] = []
        self.sleeps: list[tuple[float, float]] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append((self.now, seconds))
        self.now += seconds


class RegistryWait(HostRunnerCase):
    """The wait for the run's own registry has one budget of 180 seconds."""

    def wait(self, *answers: tuple[float, bool]) -> tuple[Clock, bool]:
        """The wait with a registry whose requests take the given seconds and answer or fail, in order; the last repeats. Gives the clock, and whether the wait
        took an answer."""
        clock, left = Clock(), list(answers)

        def global_rule() -> None:
            clock.requests.append(clock.now)
            seconds, answered = left.pop(0) if len(left) > 1 else left[0]
            clock.now += seconds
            if not answered:
                raise self.module.RegistryError("the registry gave no answer")

        with mock.patch.object(self.module, "time", clock):
            try:
                self.module.await_registry(SimpleNamespace(global_rule=global_rule, timeout_seconds=30.0))
            except self.module.Blocked as blocked:
                self.assertEqual(self.module.OWN_REGISTRY_SILENT, str(blocked))
                return clock, False
        return clock, True

    def test_no_request_is_sent_and_no_sleep_runs_past_the_deadline(self) -> None:
        clock, answered = self.wait((179.0, False), (0.0, True))
        self.assertEqual((False, [0.0]), (answered, clock.requests))
        self.assertEqual([(179.0, 1.0)], clock.sleeps)

    def test_an_answer_that_arrives_after_the_deadline_is_refused(self) -> None:
        clock, answered = self.wait((181.0, True))
        self.assertEqual((False, [0.0]), (answered, clock.requests))

    def test_a_failure_that_arrives_after_the_deadline_starts_no_sleep(self) -> None:
        clock, answered = self.wait((181.0, False))
        self.assertEqual((False, []), (answered, clock.sleeps))

    def test_each_request_gets_at_most_the_rest_of_the_wait_as_its_timeout(self) -> None:
        """The real client, whose connection is stood in: the first request takes 158 seconds, so the next starts at 160 of 180 seconds."""
        clock, timeouts, takes = Clock(), [], [158.0, 20.0]

        class Connection:
            def __init__(self, host: str, port: int, timeout: float) -> None:
                timeouts.append((clock.now, timeout))

            def request(self, *_: Any, **__: Any) -> None:
                clock.now += takes.pop(0)
                raise TimeoutError("stand-in: no answer")

            def close(self) -> None:
                return None

        client = RegistryClient("http://172.30.0.9:8080/apis/registry/v3")
        stood = mock.patch.object(self.module, "time", clock), mock.patch.object(http.client, "HTTPConnection", Connection)
        unconnected = mock.patch.object(registry_client, "connected_socket", lambda *_: None)
        with stood[0], stood[1], unconnected, self.assertRaises(self.module.Blocked):
            self.module.await_registry(client)
        self.assertEqual([(0.0, 30.0), (160.0, 20.0)], timeouts)
        self.assertEqual(30.0, client.timeout_seconds, "the calls after the wait keep the client's own timeout")

    def test_an_answer_within_the_budget_is_taken(self) -> None:
        clock, answered = self.wait((100.0, False), (1.0, True))
        self.assertEqual((True, [0.0, 102.0]), (answered, clock.requests))


@unittest.skipUnless(OVERLAY.is_file(), "the temporary overlay is not in this checkout")
class Overlay(unittest.TestCase):
    def setUp(self) -> None:
        self.document: Any = load_yaml(OVERLAY.read_text())

    def test_the_run_s_own_registry_keeps_its_storage_in_memory_and_drops_every_capability(self) -> None:
        service = self.document["services"]["compat_registry"]
        self.assertNotIn("volumes", service)
        self.assertNotIn("secrets", service)
        self.assertEqual([], [name for name in service.get("environment", {}) if name.startswith("APICURIO_")])
        self.assertEqual((["ALL"], ["no-new-privileges:true"]), (service["cap_drop"], service["security_opt"]))

    def test_it_names_the_one_off_services_and_no_other(self) -> None:
        self.assertEqual(SERVICES, set(self.document["services"]))

    def test_every_service_joins_the_external_platform_network_but_the_run_s_own_registry_which_joins_its_own_network_only(self) -> None:
        network = self.document["networks"]["platform"]
        self.assertTrue(network["external"])
        self.assertIn("PLATFORM_NETWORK", network["name"])
        self.assertEqual({"platform", "compat"}, set(self.document["networks"]))
        # The run's own network is made by the batch's project under its default name, so the run's registry names it before it is there.
        own = self.document["networks"]["compat"] or {}
        self.assertEqual({}, {key: own[key] for key in ("external", "name") if key in own})
        for name, service in self.document["services"].items():
            with self.subTest(service=name):
                self.assertEqual(["compat" if name == "compat_registry" else "platform"], list(service["networks"]))

    def test_nothing_is_published_named_or_restarted_and_no_platform_service_is_a_dependency(self) -> None:
        for name, service in self.document["services"].items():
            with self.subTest(service=name):
                for forbidden in ("ports", "container_name", "depends_on", "links", "extends", "network_mode"):
                    self.assertNotIn(forbidden, service)
                self.assertEqual("no", service["restart"])

    def test_memory_limits_come_from_the_deployed_limits_file(self) -> None:
        for name, service in self.document["services"].items():
            with self.subTest(service=name):
                self.assertRegex(str(service["mem_limit"]), r"^\$\{MEM_LIMIT_(REPLAY|SPARK_SILVER|APICURIO):\?")

    def test_the_services_reach_the_platform_by_its_own_host_names(self) -> None:
        text = OVERLAY.read_text()
        self.assertIn("KAFKA_BOOTSTRAP: kafka:9092", text)
        self.assertIn("http://apicurio:8080/apis/registry/v3", text)
        self.assertIn("http://nessie:19120/api/v2", text)
        self.assertNotIn("http://registry:", text)

    def test_only_the_batchs_own_named_volumes_are_declared_and_none_is_external(self) -> None:
        volumes = self.document["volumes"]
        self.assertTrue(volumes)
        for name, body in volumes.items():
            with self.subTest(volume=name):
                self.assertFalse(body and body.get("external"))
                self.assertFalse(body and body.get("name"))
        for service in self.document["services"].values():
            for mount in service.get("volumes", []):
                source = mount.split(":", 1)[0]
                self.assertTrue(source in volumes or source.startswith("${"), mount)

    def test_the_images_and_folders_are_variables_not_literals(self) -> None:
        services = self.document["services"]
        self.assertEqual("${REPLAY_IMAGE:?name the replay image}", services["replay"]["image"])
        self.assertEqual("${REPLAY_IMAGE:?name the replay image}", services["batch"]["image"])
        for name in ("stream", "probe"):
            self.assertEqual("${SPARK_IMAGE:?name the Spark image}", services[name]["image"])


class Measurement(HostRunnerCase):
    def test_the_summary_takes_the_peaks_and_the_time_the_lag_took_to_drain(self) -> None:
        samples = [
            self.module.Sample(0.0, {0: 100, 1: 50}, {"stream": (10.0, 500.0), "kafka": (5.0, 900.0)}),
            self.module.Sample(5.0, {0: 400, 1: 10}, {"stream": (190.0, 2500.0), "kafka": (20.0, 1000.0)}),
            self.module.Sample(10.0, {0: 20, 1: 0}, {"stream": (120.0, 3100.0), "kafka": (8.0, 1100.0)}),
            self.module.Sample(15.0, {0: 0, 1: 0}, {"stream": (30.0, 3000.0)}),
        ]
        summary = self.module.summarize(samples, (0, 1))
        self.assertEqual(410, summary["peak_lag_events"])
        self.assertEqual(5.0, summary["peak_lag_at_seconds"])
        self.assertEqual(15.0, summary["drained_at_seconds"])
        self.assertEqual(10.0, summary["drain_seconds_after_peak"])
        self.assertEqual(3100.0, summary["peak_memory_mib"]["stream"])
        self.assertEqual(1100.0, summary["peak_memory_mib"]["kafka"])
        self.assertEqual(190.0, summary["peak_cpu_percent"]["stream"])
        self.assertEqual(4, summary["samples"])

    def test_a_lag_that_was_zero_before_its_peak_has_not_drained_after_it(self) -> None:
        samples = [self.module.Sample(0.0, {0: 0}, {}), self.module.Sample(5.0, {0: 100}, {}), self.module.Sample(10.0, {0: 90}, {})]
        summary = self.module.summarize(samples, (0,))
        self.assertEqual(5.0, summary["peak_lag_at_seconds"])
        self.assertIsNone(summary["drained_at_seconds"])

    def test_a_lag_that_never_drains_is_reported_as_not_drained(self) -> None:
        samples = [self.module.Sample(0.0, {0: 100}, {}), self.module.Sample(5.0, {0: 90}, {})]
        summary = self.module.summarize(samples, (0,))
        self.assertIsNone(summary["drained_at_seconds"])
        self.assertIsNone(summary["drain_seconds_after_peak"])

    def test_no_sample_is_refused_and_a_lag_free_run_has_no_peak_to_drain(self) -> None:
        with self.assertRaises(ValueError):
            self.module.summarize([], (0,))
        summary = self.module.summarize([self.module.Sample(0.0, {0: 0}, {"a": (1.0, 2.0)})], (0,))
        self.assertEqual(0, summary["peak_lag_events"])
        self.assertEqual(0.0, summary["drain_seconds_after_peak"])

    def test_the_lag_of_a_partition_is_the_end_offset_minus_the_committed_one_and_never_negative(self) -> None:
        self.assertEqual({0: 10, 1: 0, 2: 7}, self.module.lag_by_partition({0: 110, 1: 5, 2: 7}, {0: 100, 1: 5}))
        self.assertEqual({0: 0}, self.module.lag_by_partition({0: 3}, {0: 9}))

    def test_the_kafka_size_adds_the_partitions_of_each_topic(self) -> None:
        data = "/var/lib/kafka/data"
        text = f"100\t{data}/replay_events-0\n250\t{data}/replay_events-1\n7\t{data}/feature_ready_x-0\n9\t{data}/__cluster_metadata-0\n"
        self.assertEqual({"replay_events": 350, "feature_ready_x": 7, "__cluster_metadata": 9}, self.module.parse_topic_sizes(text))
        self.assertEqual({}, self.module.parse_topic_sizes(""))

    def test_the_ten_room_document_has_ten_rooms_the_control_cases_and_the_speed(self) -> None:
        document = self.module.ten_room_document("run_x")
        self.assertEqual(10, document["rooms"])
        self.assertEqual(list(self.module.ROOMS_CASES), document["cases"])
        self.assertEqual(self.module.stack_replay.SPEED, document["speed"])
        self.assertEqual(f"/opt/replay/state/{document['run_id']}", document["state_dir"])
        self.assertEqual([], self.module.rooms_plan_problems())

    def test_a_room_plan_with_a_case_of_the_test_set_is_refused(self) -> None:
        with mock.patch.object(self.module, "ROOMS_CASES", (908, 565)):
            self.assertTrue(self.module.rooms_plan_problems())


class Arguments(HostRunnerCase):
    def test_the_landed_cache_has_no_default(self) -> None:
        with contextlib.redirect_stderr(__import__("io").StringIO()), self.assertRaises(SystemExit) as caught:
            self.module.parse_arguments([])
        self.assertEqual(2, caught.exception.code)

    def test_the_parts_the_runner_can_run_alone_are_named(self) -> None:
        arguments = self.module.parse_arguments(["--landed-cache", "/data/landed", "--only", "rooms10"])
        self.assertEqual(Path("/data/landed"), arguments.landed_cache)
        self.assertEqual("rooms10", arguments.only)
        with contextlib.redirect_stderr(__import__("io").StringIO()), self.assertRaises(SystemExit):
            self.module.parse_arguments(["--landed-cache", "/data/landed", "--only", "everything"])

    def test_the_module_text_says_what_the_runner_does(self) -> None:
        text = " ".join((self.module.__doc__ or "").split())
        self.assertNotIn("up --no-recreate", text, "the broker is never sent an up")
        self.assertNotIn("the probe in the Spark image", text, "the parity probe runs in the replay image")
        self.assertIn("only ``exec`` of the topic and offset tools", text)
        self.assertIn("tests/e2e/deployed_faults.py", text)
        self.assertIn("the replay image", text)
        self.assertIn("runner_manifest.json", text)
        self.assertNotIn("repository root of the commit that ``make host-up`` deployed", text)

    def test_the_limits_name_what_the_host_run_does_not_prove(self) -> None:
        text = "\n".join(self.module.HOST_LIMITS)
        for phrase in (
            "S3 is not exercised",
            "the always-on replay service",
            "the phase 7 batch tables are not built on the host yet",
            "lifecycle-format upgrade",
            "compat_probe",
            "the deployed topics replay_events and feature_ready are never written, deleted or made again",
            "the run confirms no branch hash",
            "the parity probe runs in the replay image",
            "os._exit at a save",
            "the memory gate reads the host's MemAvailable",
            "--teardown",
            "flush.messages=1",
            "no full-release copy, no full-history load",
            "runner_manifest.json",
            "LogAppendTime",
            "only at the hash that Nessie answered to its creation",
            "tests/e2e/deployed_faults.py",
        ):
            with self.subTest(phrase=phrase):
                self.assertIn(phrase, text)


if __name__ == "__main__":
    unittest.main()

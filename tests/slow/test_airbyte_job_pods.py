"""The script that deletes Airbyte's ended job pods on the host, and the deploy's task that runs it. The deploy and the ingestion runner send the same script.

Airbyte 2.5.0 writes its storage key pair and its database password as plain environment values into the specs of its job pods (owner, Nov 26 2026: "A"), and
its own pod sweeper runs only while the workload launcher runs, so a pod from an earlier session can stay. Every pod that the launcher starts carries the label
``airbyte=job-pod`` (airbyte-platform at d5a0048, ``airbyte-workload-launcher``: ``PodLabeler.getSharedLabels`` adds it for each launch of ``KubePodClient``,
and ``KubernetesClientWrapper.listJobPods``, which the sweeper reads, selects it). No chart template sets it.

Isolation is necessary here: k3s runs on the host only. The same script and the same task run through the real ``ansible-playbook`` and ``kubectl`` against
a stand-in API in ``tests/slow/test_airbyte_job_pods_stand_in.py``.

The failures listed before the first code: the deploy never deletes, or deletes before Airbyte is up; it deletes a running or waiting pod; a failed or hanging
deletion passes or never ends; and a run with nothing to delete reports a change. Listed after the first review, before the second code: a pod is deleted by
name after it was listed, so a replacement of the same name that waits or runs is deleted; a pod that ends after the first listing stays; success is reported
without a listing that shows the pods gone; a slow command or wait runs past the one deadline; text of a ``kubectl`` stream reaches the output, also when
``kubectl`` hangs or the script fails; a listing that is not understood passes; and the playbook shows a result of the command, or hides why it failed.

Listed after the second review, before the third code: the deploy deletes before the connection step, whose source discovery starts a job pod, or skips the
deletion when that step fails; the script reports success while a job pod still runs or waits; a final listing that comes after the deadline passes; and a
listing whose ``items`` is no list, or is missing, is read as no pod.

Listed after the third review, before the fourth code (owner, Nov 27 2026: "A"): a deploy that stops before the connection playbook (AIStor's step, the key's
placement or an interrupt) leaves the job pods that it or an earlier run left, and the next deploy deletes them only at its end, after it already used the host;
or not at all while it keeps failing. So every deploy starts with the same deletion, once k3s is confirmed usable and before any later step.
"""

from __future__ import annotations

import contextlib
import inspect
import io
import os
import re
import sys
import tempfile
import time
import unittest
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import jinja2

from scripts.infra import host, state_bootstrap
from scripts.process import run_command
from scripts.project_config import ROOT
from scripts.stack.groups_k3s import FINISHED_PHASES, JOB_POD_LABEL
from scripts.stack.yaml_text import load_yaml
from tests.fast.job_pod_support import SCRIPT, kubectl_over, load_script
from tests.fast.temporary_folders import own_folder
from tests.fast.test_groups_k3s import Clock, Cluster
from tests.fast.test_host_budget import playbook_occurrences

TASKS = ROOT / "ansible" / "roles" / "airbyte" / "tasks"
MARKER = "synthetic-marker-in-a-stream-0123456789"


def tasks(name: str) -> list[dict[str, Any]]:
    document: Any = load_yaml((TASKS / name).read_text())
    return [task for task in document if isinstance(task, dict)]


class ScriptCase(unittest.TestCase):
    def setUp(self) -> None:
        self.names = load_script()
        self.cluster = Cluster()
        self.clock = Clock()
        self.faults: set[str] = set()

    def run_script(self, *options: str, seconds: float = 60, kubectl: Any = None) -> tuple[int, str]:
        output = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            code = self.names["main"](
                ["--namespace", "airbyte", "--seconds", str(seconds), *options],
                kubectl=kubectl or kubectl_over(self.cluster, self.faults),
                clock=self.clock,
                sleep=self.clock.sleep,
            )
        return code, output.getvalue().strip()

    def mixed(self) -> None:
        """Two ended job pods, a running and a waiting one, and a pod without the job label."""
        for name, phase in (("replication-job-1-attempt-0", "Succeeded"), ("source-check-2", "Failed"), ("replication-job-3-attempt-0", "Running")):
            self.cluster.job_pod(name, phase)
        self.cluster.job_pod("source-discover-4", "Pending")
        self.cluster.put("airbyte-airbyte-bootloader", "Succeeded", {"app": "airbyte"})


class DeletionScriptTest(ScriptCase):
    def test_the_script_selects_the_label_and_the_ended_phases_of_the_group_commands(self) -> None:
        self.assertEqual((JOB_POD_LABEL, FINISHED_PHASES), (self.names["LABEL"], self.names["FINISHED"]))

    def test_only_the_ended_job_pods_are_deleted_each_with_the_uid_and_resource_version_that_were_listed(self) -> None:
        for name, phase in (("replication-job-1-attempt-0", "Succeeded"), ("source-check-2", "Failed")):
            self.cluster.job_pod(name, phase)
        self.cluster.put("airbyte-airbyte-bootloader", "Succeeded", {"app": "airbyte"})
        self.cluster.put("airbyte-server-def", "Running", {"app": "airbyte"})
        self.cluster.ignores_selector = True
        listed = [self.cluster.identity(name) for name in ("replication-job-1-attempt-0", "source-check-2")]
        code, output = self.run_script()
        self.assertEqual((0, "job pods: result=done deleted=2 left=none kubectl=none"), (code, output))
        self.assertEqual({"airbyte-airbyte-bootloader", "airbyte-server-def"}, set(self.cluster.pods))
        self.assertEqual(
            [{"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": uid, "resourceVersion": version}} for uid, version in listed],
            self.cluster.bodies,
        )
        self.assertEqual("GET", self.cluster.calls[-1][0])
        self.assertEqual((0, "job pods: result=done deleted=0 left=none kubectl=none"), self.run_script())

    def test_a_running_or_waiting_job_pod_that_stays_to_the_deadline_is_a_failure_also_when_it_is_the_only_pod_and_is_never_deleted(self) -> None:
        for phase in ("Running", "Pending", "Unknown"):
            for also_ended in (False, True):
                with self.subTest(phase=phase, also_ended=also_ended):
                    self.cluster, self.clock = Cluster(), Clock()
                    self.cluster.job_pod("source-discover-7", phase)
                    if also_ended:
                        self.cluster.job_pod("source-check-2", "Failed")
                    code, output = self.run_script(seconds=10)
                    self.assertEqual((5, f"job pods: result=still_there deleted={int(also_ended)} left={phase}:1 kubectl=none"), (code, output))
                    self.assertEqual((10, {"source-discover-7": phase}), (self.clock.now, self.cluster.pods))

    def test_a_job_pod_that_runs_at_the_first_listing_and_ends_later_is_waited_for_and_deleted_before_success(self) -> None:
        self.cluster.job_pod("source-discover-7", "Running")

        def sleep(seconds: float) -> None:
            self.clock.sleep(seconds)
            if self.clock.now >= 6 and self.cluster.pods.get("source-discover-7") == "Running":
                self.cluster.change("source-discover-7", "Succeeded")

        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = self.names["main"](["--namespace", "airbyte", "--seconds", "60"], kubectl=kubectl_over(self.cluster), clock=self.clock, sleep=sleep)
        self.assertEqual((0, "job pods: result=done deleted=1 left=none kubectl=none"), (code, output.getvalue().strip()))
        self.assertEqual(({}, "GET"), (self.cluster.pods, self.cluster.calls[-1][0]))

    def test_a_replacement_that_waits_or_a_running_pod_without_the_label_that_took_the_name_is_not_deleted(self) -> None:
        # A replacement that is a job pod and waits keeps the script from success; one without the label is no job pod.
        for phase, labels, expected in (("Pending", {"airbyte": "job-pod"}, 5), ("Running", {"app": "other"}, 0)):
            with self.subTest(phase=phase):
                self.cluster = Cluster()
                self.cluster.job_pod("source-check-2", "Failed")
                self.cluster.before_delete["source-check-2"] = partial(self.cluster.put, "source-check-2", phase, labels)
                code, output = self.run_script(seconds=10)
                self.assertEqual((expected, {"source-check-2": phase}), (code, self.cluster.pods), output)

    # Finding 3: the deadline holds after the final listing.
    def test_a_final_listing_that_shows_nothing_left_but_comes_after_the_deadline_is_a_failure(self) -> None:
        def late(arguments: list[str], stdin: str | None, timeout: float) -> tuple[int | None, str]:
            self.clock.sleep(timeout + 1)
            return 0, '{"kind": "PodList", "items": []}'

        code, output = self.run_script(seconds=10, kubectl=late)
        self.assertEqual((5, "job pods: result=still_there deleted=0 left=unknown kubectl=none"), (code, output))

    # Finding 5: the items of a listing are a list.
    def test_a_listing_whose_items_are_no_list_or_are_missing_is_a_failed_listing(self) -> None:
        for text in ('{"items": {}}', '{"items": ""}', '{"items": "x"}', '{"items": 0}', '{"kind": "PodList"}', "[]"):
            with self.subTest(text=text):
                code, output = self.run_script(kubectl=lambda *_arguments, text=text: (0, text))
                self.assertEqual((3, "job pods: result=listing_failed deleted=0 left=unknown kubectl=0"), (code, output))

    def test_a_pod_that_ends_after_the_first_deletion_is_found_by_a_later_listing_and_deleted(self) -> None:
        self.cluster.job_pod("source-check-2", "Failed")
        self.cluster.job_pod("replication-job-3-attempt-0", "Running")
        self.cluster.before_delete["source-check-2"] = lambda: self.cluster.change("replication-job-3-attempt-0", "Succeeded")
        code, output = self.run_script()
        self.assertEqual((0, {}), (code, self.cluster.pods), output)

    def test_a_pod_that_stays_after_its_accepted_deletion_fails_at_the_deadline(self) -> None:
        self.cluster.job_pod("source-check-2", "Failed")
        self.cluster.pods_end_after_delete = False
        code, output = self.run_script(seconds=7)
        self.assertEqual((5, 7), (code, self.clock.now))
        self.assertRegex(output, r"^job pods: result=still_there deleted=1 left=Failed:1 kubectl=none$")

    def test_a_refused_deletion_fails_with_its_exit_status_after_the_others_were_tried(self) -> None:
        self.mixed()
        self.cluster.fail["pods/replication-job-1-attempt-0"] = 403
        code, output = self.run_script()
        self.assertEqual(4, code, output)
        self.assertRegex(output, r"^job pods: result=deletion_refused deleted=1 left=[A-Za-z:0-9,]*Succeeded:1 kubectl=1$")
        self.assertNotIn("source-check-2", self.cluster.pods)

    def test_a_listing_that_fails_or_is_not_understood_is_a_failure_that_deletes_nothing(self) -> None:
        for fault, status in (("listing fails", "1"), ("job_pod_listing_garbled", "0"), ("no uid", "0")):
            with self.subTest(fault=fault):
                self.cluster = Cluster()
                self.cluster.job_pod("source-check-2", "Failed")
                self.faults = {fault}
                if fault == "listing fails":
                    self.cluster.fail["/pods?"] = 500
                if fault == "no uid":
                    self.cluster.identities["source-check-2"] = ("", "")
                code, output = self.run_script()
                self.assertEqual((3, f"job pods: result=listing_failed deleted=0 left=unknown kubectl={status}"), (code, output))
                self.assertEqual([], self.cluster.deleted())

    def test_one_deadline_bounds_every_command_and_every_wait(self) -> None:
        for number in range(10):
            self.cluster.job_pod(f"source-check-{number}", "Failed")
        asked: list[tuple[float, float]] = []
        plain = kubectl_over(self.cluster)

        def slow(arguments: list[str], stdin: str | None, timeout: float) -> tuple[int | None, str]:
            asked.append((self.clock.now, timeout))
            self.clock.sleep(min(7, timeout))
            return (None, "") if timeout < 7 else plain(arguments, stdin, timeout)

        code, output = self.run_script(seconds=20, kubectl=slow)
        self.assertNotEqual(0, code, output)
        self.assertEqual(20, self.clock.now, output)
        self.assertEqual([], [(at, timeout) for at, timeout in asked if timeout > 20 - at])

    def test_an_unexpected_error_prints_one_fixed_line_and_none_of_its_text(self) -> None:
        def broken(arguments: list[str], stdin: str | None, timeout: float) -> tuple[int | None, str]:
            raise OSError(MARKER)

        code, output = self.run_script(kubectl=broken)
        self.assertEqual((6, "job pods: result=error deleted=0 left=unknown kubectl=none"), (code, output))


class RealKubectlCallTest(unittest.TestCase):
    """The script as a real process, with a stand-in ``k3s`` on PATH that writes the marker to both of its streams."""

    def run_with(self, body: str, seconds: str) -> tuple[int, str, float]:
        with tempfile.TemporaryDirectory() as folder:
            stand_in = Path(folder) / "k3s"
            stand_in.write_text(f"#!/bin/sh\necho {MARKER}\necho {MARKER} >&2\n{body}\n")
            stand_in.chmod(0o755)
            started = time.monotonic()
            with mock.patch.dict(os.environ, {"PATH": f"{folder}:/usr/bin:/bin"}):
                result = run_command(sys.executable, ["-I", str(SCRIPT), "--namespace", "airbyte", "--seconds", seconds], timeout=30)
            return result.returncode, result.stdout + result.stderr, time.monotonic() - started

    def test_wrong_usage_exits_2_and_repeats_no_word_of_the_command_line(self) -> None:
        for words in (["--namespace", "airbyte", "--seconds", MARKER], ["--namespace", f"{MARKER}!", "--seconds", "5"], [f"--{MARKER}"]):
            with self.subTest(words=len(words)):
                result = run_command(sys.executable, ["-I", str(SCRIPT), *words], timeout=30)
                self.assertEqual((2, "usage\n"), (result.returncode, result.stdout + result.stderr))

    def test_nothing_that_kubectl_writes_to_either_stream_is_printed_when_it_fails_answers_nonsense_or_hangs(self) -> None:
        for name, body, status in (("fails", "exit 1", "1"), ("answers nonsense", "exit 0", "0"), ("hangs", "exec sleep 20", "timeout")):
            with self.subTest(name=name):
                code, output, seconds = self.run_with(body, "2")
                self.assertEqual(3, code, output)
                self.assertEqual(f"job pods: result=listing_failed deleted=0 left=unknown kubectl={status}", output.strip())
                self.assertLess(seconds, 15)


class DeployStartSweepTest(unittest.TestCase):
    """The launcher's ``host_up`` with every step after Terraform replaced. Its playbook runs walk the tracked playbooks task by task, and at each place where
    a playbook runs the job pod command, the deploy's script runs against the stand-in cluster."""

    LATER_STEPS = ("place_external_secrets", "place_aistor_licence")

    def deploy(self, cluster: Cluster, events: list[tuple[str, ...]], fail_at: str = "", leaves: str = "") -> object:
        def run_ansible(_run: str, _address: str, _variables: object, playbook: str = "host.yml") -> None:
            for occurrence in playbook_occurrences(playbook):
                events.append((playbook, occurrence.role, occurrence.file))
                if occurrence.file == "job_pods.yml" and "ansible.builtin.command" in occurrence.task:
                    clock, output = Clock(), io.StringIO()
                    before = set(cluster.pods)
                    with contextlib.redirect_stdout(output):
                        code = load_script()["main"](
                            ["--namespace", "airbyte", "--seconds", "120"], kubectl=kubectl_over(cluster), clock=clock, sleep=clock.sleep
                        )
                    events.extend((playbook, "deleted", name) for name in sorted(before - set(cluster.pods)))
                    if code != 0:
                        raise host.FixedHostError("the job pod step failed")
            if playbook == "stack.yml" and leaves:
                cluster.job_pod(leaves, "Failed")
            if playbook == fail_at:
                raise host.FixedHostError(f"synthetic refusal of {playbook}")

        def step(name: str) -> Any:
            def run(*_arguments: object) -> str:
                events.append(("step", name, ""))
                if fail_at == name:
                    raise host.FixedHostError(f"synthetic refusal of {name}")
                if fail_at == f"interrupt at {name}":
                    raise KeyboardInterrupt
                return "absent"

            return run

        run = SimpleNamespace(backend="s3", provision_host=True, run_id="synthetic")
        peer = SimpleNamespace(address="synthetic", device_id="synthetic")
        quiet: dict[str, Any] = {
            "registry_user": lambda _configuration: None,
            "load_run": lambda _binding: run,
            "save_plan": lambda *_arguments: False,
            "state_json": lambda *_arguments: {},
            "saved_plan": lambda *_arguments, **_options: {},
            "require_current_inputs": lambda _run_id, _plan: None,
            "heavy_memory_variables": lambda *_arguments: {},
            "planned_heavy_figure": lambda _plan: None,
            "deploy_variables": lambda *_arguments: {},
            "platform_commit": lambda: "synthetic",
            "wait_until_reachable": lambda *_arguments: peer,
            "instance_id": lambda _state: "synthetic",
            "record_tailscale_device": lambda *_arguments: None,
            "workload_variables": lambda *_arguments: {},
            "run_ansible": run_ansible,
            "licence_fact": lambda _placement: {},
            "report_aistor_state": lambda *_arguments: None,
            "write_inventory": lambda _binding: None,
        } | {name: step(name) for name in self.LATER_STEPS}
        configuration = {"ENVIRONMENT": "dev", "AWS_REGION": "synthetic", "AWS_PROFILE": "no-such-profile"}
        aws: Any = SimpleNamespace()
        # The deploy's own folder: the launcher keeps its run folders, its cutover marker included, under this test's temporary folder and never under the
        # repository's runs folder.
        self.scratch = own_folder(self, "job_pods_root_")
        with (
            mock.patch.object(state_bootstrap, "create", return_value=0),
            mock.patch.multiple(host, **quiet),
            mock.patch.object(host, "ROOT", self.scratch),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            try:
                return host.host_up(aws, configuration, ROOT / "no_binding", "")
            except (host.FixedHostError, KeyboardInterrupt) as error:
                return type(error).__name__

    def test_a_pod_that_a_deploy_stopped_before_the_connection_step_left_is_deleted_by_the_next_deploy_before_any_later_step(self) -> None:
        for fail_at in ("storage.yml", "place_aistor_licence", "interrupt at place_aistor_licence"):
            with self.subTest(fail_at=fail_at):
                cluster = Cluster()
                first: list[tuple[str, ...]] = []
                self.assertNotEqual(0, self.deploy(cluster, first, fail_at=fail_at, leaves="source-check-synthetic"))
                self.assertNotIn("connection.yml", {event[0] for event in first})
                self.assertEqual({"source-check-synthetic": "Failed"}, cluster.pods)
                events: list[tuple[str, ...]] = []
                self.assertEqual(0, self.deploy(cluster, events))
                deletion = next(index for index, event in enumerate(events) if event[1:] == ("deleted", "source-check-synthetic"))
                before = events[:deletion]
                self.assertEqual({"host.yml"}, {event[0] for event in before}, "nothing but the host playbook may come before the deletion")
                later = {"workload_access", "unlock_key", "compose_stack", "runner_checkout", "openbao"}
                # The pod guard runs before k3s and reads the Tailscale address through compose_stack's tailscale_address.yml, which is no later step.
                steps = {event[1] for event in before if event[1:] != ("compose_stack", "tailscale_address.yml")}
                self.assertEqual(set(), later & steps, "the deletion comes before every step after k3s")

    def test_a_whole_deploy_keeps_its_cutover_marker_only_in_the_test_s_own_folder(self) -> None:
        """Low 1 of the lead's round 6: the deploy of this test writes nothing in the repository's runs folder."""
        kept = ROOT / "runs" / "synthetic" / host.CUTOVER_MARKER
        before = kept.lstat() if kept.exists() or kept.is_symlink() else None
        self.assertEqual(0, self.deploy(Cluster(), []))
        self.assertEqual("cut over\n", (self.scratch / "runs" / "synthetic" / host.CUTOVER_MARKER).read_text())
        after = kept.lstat() if kept.exists() or kept.is_symlink() else None
        self.assertEqual(None if before is None else (before.st_ino, before.st_mtime_ns), None if after is None else (after.st_ino, after.st_mtime_ns))

    def test_the_k3s_role_deletes_them_right_after_its_first_readiness_check_and_before_its_later_checks(self) -> None:
        document: Any = load_yaml((ROOT / "ansible" / "roles" / "k3s" / "tasks" / "main.yml").read_text())
        ready = next(index for index, task in enumerate(document) if task.get("ansible.builtin.include_tasks") == "wait_ready.yml")
        sweeps = [index for index, task in enumerate(document) if task.get("ansible.builtin.include_role") == {"name": "airbyte", "tasks_from": "job_pods.yml"}]
        self.assertEqual([ready + 1], sweeps)


STAYING_HINT = (
    "If Airbyte is stopped, start the ingestion group through its group command. Let the job finish or cancel it in Airbyte, then retry. If Airbyte cannot "
    "recover the job, verify that the pod is orphaned before removing it on the host."
)
INCONCLUSIVE_HINT = (
    "The last listing did not show whether a job pod is left, so no pod is known to remain. Retry; if it fails the same way, check that the cluster answers."
)


class DeployTaskTest(unittest.TestCase):
    def named(self, key: str) -> dict[str, Any]:
        return next(task for task in tasks("job_pods.yml") if key in task)

    def test_the_connection_tasks_delete_them_after_all_their_work_also_when_it_fails(self) -> None:
        connection = tasks("connection.yml")
        self.assertEqual(1, len(connection), "the connection work is one block, so that nothing runs outside its always")
        (work,) = connection
        self.assertEqual({"name", "block", "always"}, set(work))
        # The task that calls the module is in the inner block, which runs only when AIStor is started.
        inner = [task for part in work["block"] for task in (part, *part.get("block", []))]
        self.assertIn("airbyte_connection", [key for task in inner for key in task])
        (after,) = work["always"]
        self.assertEqual(["job_pods.yml"], [task.get("ansible.builtin.include_tasks") for task in after["block"]])

    def test_the_deploy_deletes_them_once_and_not_before_the_connection_step_that_starts_job_pods(self) -> None:
        self.assertNotIn("job_pods.yml", [task.get("ansible.builtin.include_tasks") for task in tasks("main.yml")])
        playbook: Any = load_yaml((ROOT / "ansible" / "connection.yml").read_text())
        roles = [task["ansible.builtin.include_role"] for task in playbook[0]["tasks"] if "ansible.builtin.include_role" in task]
        self.assertIn({"name": "airbyte", "tasks_from": "connection.yml"}, roles)
        source = inspect.getsource(host.host_up)
        self.assertGreater(source.index('"connection.yml"'), max(source.index(f'"{name}"') for name in ("stack.yml", "storage.yml")))

    def test_the_deploy_places_the_script_and_runs_it_with_one_deadline_below_the_tasks_own(self) -> None:
        place, command = self.named("ansible.builtin.copy"), self.named("ansible.builtin.command")
        self.assertEqual(SCRIPT.name, place["ansible.builtin.copy"]["src"])
        environment = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=True)
        values = {"airbyte_namespace": "space", "airbyte_directory": "/folder"}
        argv = [environment.from_string(str(word)).render(values) for word in command["ansible.builtin.command"]["argv"]]
        self.assertEqual(["python3", "-I", f"/folder/{SCRIPT.name}", "--namespace", "space", "--seconds", "120"], argv)
        self.assertEqual(f"/folder/{SCRIPT.name}", environment.from_string(place["ansible.builtin.copy"]["dest"]).render(values))
        for chosen, expected in (({}, 120), ({"airbyte_job_pods_seconds": 8}, 8)):
            with self.subTest(chosen=chosen):
                lenient = jinja2.Environment(autoescape=True)
                limit = int(lenient.from_string(str(command["timeout"])).render(chosen))
                seconds = int(lenient.from_string(str(command["ansible.builtin.command"]["argv"][-1])).render(chosen))
                self.assertEqual(expected, seconds)
                self.assertGreaterEqual(limit, seconds + 60)

    def rendered(self, status: int, report: str) -> str:
        """The failure message for an exit status and the script's line, with the filter that picks the line given its own meaning."""
        message = self.named("ansible.builtin.fail")["ansible.builtin.fail"]["msg"]
        environment = jinja2.Environment(autoescape=False)  # noqa: S701 - a failure message, not markup

        def regex_search(text: str, pattern: str) -> str | None:
            found = re.search(pattern, text)
            return found.group(0) if found else None

        environment.filters["regex_search"] = regex_search
        return " ".join(environment.from_string(message).render(airbyte_job_pods={"rc": status, "stdout": report}).split())

    def test_pods_that_stay_at_the_deadline_get_the_operators_steps_for_a_job_that_runs_or_is_orphaned(self) -> None:
        for left in ("Running:1", "Pending:2,Running:1", "Failed:1"):
            with self.subTest(left=left):
                message = self.rendered(5, f"job pods: result=still_there deleted=0 left={left} kubectl=none")
                self.assertIn(STAYING_HINT, message)
                self.assertNotIn(INCONCLUSIVE_HINT, message)

    def test_an_inconclusive_last_listing_gets_its_own_fixed_words(self) -> None:
        for report in ("job pods: result=still_there deleted=1 left=unknown kubectl=none", ""):
            with self.subTest(report=report):
                message = self.rendered(5, report)
                self.assertIn(INCONCLUSIVE_HINT, message)
                self.assertNotIn(STAYING_HINT, message)

    def test_no_other_exit_status_gets_either_of_the_two(self) -> None:
        for status, result in ((3, "listing_failed"), (4, "deletion_refused"), (6, "error")):
            with self.subTest(status=status):
                message = self.rendered(status, f"job pods: result={result} deleted=0 left=unknown kubectl=1")
                self.assertNotIn(INCONCLUSIVE_HINT, message)
                self.assertNotIn(STAYING_HINT, message)

    def test_the_commands_result_is_never_shown_and_its_failure_is_reported_by_a_task_of_its_own(self) -> None:
        command, report = self.named("ansible.builtin.command"), self.named("ansible.builtin.fail")
        self.assertEqual((True, False), (command.get("no_log"), command.get("failed_when")))
        self.assertEqual(f"{command['register']}.rc | default(1) != 0", report["when"])
        message = report["ansible.builtin.fail"]["msg"]
        self.assertNotRegex(message, r"stderr|\.msg\b|\.cmd\b")
        self.assertEqual([], [use for use in re.findall(r"\{\{(.*?)\}\}", message, re.DOTALL) if "stdout" in use and "regex_search" not in use])

    def test_the_task_reports_a_change_only_when_a_pod_was_deleted(self) -> None:
        task = self.named("ansible.builtin.command")
        environment = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=True)
        environment.tests["search"] = lambda value, pattern: re.search(pattern, value) is not None
        changed = environment.compile_expression(task["changed_when"])
        for output, expected in (("job pods: result=done deleted=0 left=none kubectl=none", False), ("job pods: result=done deleted=10 left=none", True)):
            with self.subTest(output=output):
                self.assertEqual(expected, bool(changed(**{task["register"]: {"stdout": output}})))


if __name__ == "__main__":
    unittest.main()

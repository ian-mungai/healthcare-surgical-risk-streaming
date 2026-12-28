"""The admission policy that holds the group commands' account to the deletion of Airbyte's ended job pods (owner, Nov 27 2026: "A").

The account's Role lets it delete any pod of Airbyte's namespace, because a Role cannot be held to a label or a phase. A ``ValidatingAdmissionPolicy`` and
its binding, which the Airbyte role applies, refuse that one account every pod deletion there unless the pod carries ``airbyte=job-pod`` and has succeeded or
failed, and leave every other request alone.

These tests hold the rendered objects to those exact conditions and hold the deploy to apply them, and to find them, before it deletes any pod. No test here,
and no stand-in, evaluates CEL: that the cluster enforces the policy is shown only on the host, by ``tests/e2e/stack_groups.py host k3s_job_pod_policy``.

The failures listed before the code was written: the policy matches another user, another resource, another operation or another namespace, so it blocks or
frees requests that are not its own; its condition lets a pod without the label, with another value or in another phase be deleted, or fails open when a pod
has no labels or status; it fails open when it cannot be evaluated; the binding only warns or audits, or binds another policy; and the deploy deletes pods
before the policy is there, or goes on when it or its binding is missing.
"""

from __future__ import annotations

import unittest
from typing import Any

import jinja2
import yaml

from scripts.project_config import ROOT
from scripts.stack.groups_k3s import FINISHED_PHASES, JOB_POD_LABEL
from scripts.stack.yaml_text import load_yaml
from tests.fast.test_host_budget import playbook_occurrences
from tests.fast.test_k3s_group_access import ACCOUNT, NAMESPACE

AIRBYTE = ROOT / "ansible" / "roles" / "airbyte"
TEMPLATE = AIRBYTE / "templates" / "job_pod_policy.yaml.j2"
NAME = f"{ACCOUNT}-ended-job-pods-only"
USER = f"system:serviceaccount:{NAMESPACE}:{ACCOUNT}"
LABEL_KEY, LABEL_VALUE = JOB_POD_LABEL
PHASES = ", ".join(f"'{phase}'" for phase in FINISHED_PHASES)
CONDITION = (
    f"has(oldObject.metadata.labels) && '{LABEL_KEY}' in oldObject.metadata.labels && oldObject.metadata.labels['{LABEL_KEY}'] == '{LABEL_VALUE}' && "
    f"has(oldObject.status) && has(oldObject.status.phase) && oldObject.status.phase in [{PHASES}]"
)


def render() -> list[dict[str, Any]]:
    text = (
        jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=True)
        .from_string(TEMPLATE.read_text())
        .render(airbyte_namespace=NAMESPACE, airbyte_group_account=ACCOUNT, airbyte_job_pod_policy=NAME)
    )
    return [document for document in yaml.safe_load_all(text) if document]


def tasks(name: str) -> list[dict[str, Any]]:
    document: Any = load_yaml((AIRBYTE / "tasks" / name).read_text())
    return [task for task in document if isinstance(task, dict)]


class RenderedPolicyTest(unittest.TestCase):
    def test_the_policy_matches_only_pod_deletions_in_airbytes_namespace_by_the_group_account_and_fails_closed(self) -> None:
        policy = render()[0]
        self.assertEqual(("admissionregistration.k8s.io/v1", "ValidatingAdmissionPolicy"), (policy["apiVersion"], policy["kind"]))
        self.assertEqual({"name": NAME}, policy["metadata"])
        spec = policy["spec"]
        self.assertEqual({"failurePolicy", "matchConstraints", "matchConditions", "validations"}, set(spec))
        self.assertEqual("Fail", spec["failurePolicy"])
        self.assertEqual(
            {
                "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": NAMESPACE}},
                "resourceRules": [{"apiGroups": [""], "apiVersions": ["v1"], "operations": ["DELETE"], "resources": ["pods"]}],
            },
            spec["matchConstraints"],
        )
        self.assertEqual([f'request.userInfo.username == "{USER}"'], [item["expression"] for item in spec["matchConditions"]])

    def test_the_one_validation_allows_only_an_ended_pod_with_the_job_label_and_refuses_with_the_forbidden_reason(self) -> None:
        (validation,) = render()[0]["spec"]["validations"]
        self.assertEqual(CONDITION, " ".join(validation["expression"].split()))
        self.assertEqual("Forbidden", validation["reason"])
        self.assertIn("airbyte=job-pod", validation["message"])

    def test_the_binding_binds_this_policy_and_denies(self) -> None:
        policy, binding = render()
        self.assertEqual(("admissionregistration.k8s.io/v1", "ValidatingAdmissionPolicyBinding"), (binding["apiVersion"], binding["kind"]))
        self.assertEqual({"name": NAME}, binding["metadata"])
        self.assertEqual({"policyName": policy["metadata"]["name"], "validationActions": ["Deny"]}, binding["spec"])

    def test_the_account_of_the_policy_is_the_account_of_the_role_and_of_its_access_step(self) -> None:
        access: Any = load_yaml((AIRBYTE / "tasks" / "group_access.yml").read_text())
        policy_vars = next(task for task in tasks("job_pod_policy.yml") if "block" in task)["vars"]
        self.assertEqual(access[0]["vars"]["airbyte_group_account"], policy_vars["airbyte_group_account"])
        self.assertEqual(ACCOUNT, policy_vars["airbyte_group_account"])
        self.assertEqual("{{ airbyte_group_account }}-ended-job-pods-only", policy_vars["airbyte_job_pod_policy"])


class DeployOrderTest(unittest.TestCase):
    def steps(self) -> list[tuple[str, dict[str, Any]]]:
        return [(occurrence.file, occurrence.task) for occurrence in playbook_occurrences("host.yml")]

    def test_the_policy_is_applied_and_found_before_the_first_deletion_of_the_deployment(self) -> None:
        steps = self.steps()
        first = next(index for index, (file, task) in enumerate(steps) if file == "job_pods.yml" and "ansible.builtin.command" in task)
        before = [task for file, task in steps[:first] if file == "job_pod_policy.yml"]
        commands = [task["ansible.builtin.command"]["argv"] for task in before if "ansible.builtin.command" in task]
        self.assertIn("apply", [word for argv in commands for word in argv], "the policy is applied before the first deletion")
        self.assertIn("get", [word for argv in commands for word in argv], "and read back before the first deletion")
        self.assertTrue(any("ansible.builtin.fail" in task for task in before), "a missing object stops the deployment before the first deletion")

    def test_every_deletion_step_of_the_role_applies_and_finds_the_policy_first(self) -> None:
        names = [task.get("ansible.builtin.include_tasks") or ("command" if "ansible.builtin.command" in task else "") for task in tasks("job_pods.yml")]
        self.assertEqual(1, names.count("job_pod_policy.yml"))
        self.assertLess(names.index("job_pod_policy.yml"), names.index("command"))

    def test_the_stack_playbook_alone_applies_and_finds_the_policy_before_each_grant_of_the_deletion(self) -> None:
        """``stack.yml`` can run on a host where no deletion step has applied the policy, so each run of the grant holds the policy's steps before it."""
        steps = [(occurrence.file, occurrence.task) for occurrence in playbook_occurrences("stack.yml")]

        def argv(task: dict[str, Any]) -> list[str]:
            command = task.get("ansible.builtin.command", {})
            return [str(word) for word in command.get("argv", [])] if isinstance(command, dict) else []

        grants = [index for index, (file, task) in enumerate(steps) if file == "group_access.yml" and "apply" in argv(task)]
        self.assertTrue(grants, "the stack playbook grants the account its Role")
        start = 0
        for grant in grants:
            with self.subTest(grant=grant):
                before = steps[start:grant]
                own = [task for file, task in before if file == "job_pod_policy.yml"]
                words = [word for task in own for word in argv(task)]
                self.assertIn("apply", words, "the policy is applied before the grant")
                self.assertIn("get", words, "and read back before the grant")
                self.assertTrue(any("ansible.builtin.fail" in task for task in own), "a missing object stops the deployment before the grant")
            start = grant + 1

    def test_the_check_reads_both_objects_by_name_and_stops_with_no_deletion_when_either_is_missing(self) -> None:
        block = next(task for task in tasks("job_pod_policy.yml") if "block" in task)["block"]
        check = next(task for task in block if "ansible.builtin.command" in task and "get" in task["ansible.builtin.command"]["argv"])
        stop = next(task for task in block if "ansible.builtin.fail" in task)
        words = " ".join(check["ansible.builtin.command"]["argv"])
        for kind in ("validatingadmissionpolicy.admissionregistration.k8s.io", "validatingadmissionpolicybinding.admissionregistration.k8s.io"):
            self.assertIn(f"{kind}/{{{{ airbyte_job_pod_policy }}}}", words)
        self.assertEqual((False, False), (check.get("failed_when"), check.get("check_mode")))
        self.assertIn("timeout", check)
        self.assertLess(block.index(check), block.index(stop))
        self.assertIn(f"{check['register']}.rc", stop["when"])


if __name__ == "__main__":
    unittest.main()

"""The deploy's check of the namespaces' network policies after they were applied: the routes on the k3s bridge address are kept from every namespace other
than Airbyte's by policy only, so the check passes only on a complete answer of the cluster and on the effective set of each namespace's policies.

Failure modes covered here, each with a passing control:

- An empty, cut or other answer for the namespaces or the policies passes for "every namespace has its policy" (an empty list names no namespace).
- A namespace that holds the deny policy beside another policy whose egress admits the bridge address passes: Kubernetes allows the union of the egress
  rules of every policy that selects a pod, so one rule that admits the address opens it, whatever the deny policy says.
- A deny policy that selects only some pods, or that is not an egress policy, passes for one that isolates every pod.
- A rule that admits the bridge address by a wider block, a port range, a named port or no port list passes; a rule that cannot reach it (a pod or
  namespace peer, another port, an exception of the address) fails.
- The answer of the pinned client is refused: ``kubectl get <resource> --output json`` prints a ``List`` of items that each carry their own kind, not
  the API's ``NamespaceList`` or ``NetworkPolicyList``. The fixtures are that printed form.
- An answer that is not complete passes: a list with a continue token (a part of the list), policy types that are not a list of the two types, or a name
  of another form than Kubernetes allows (a DNS-1123 label for a namespace, a DNS-1123 subdomain, dots included, for a policy).
- A list that is stale passes: it still shows a policy that is gone or changed, so each listed policy outside Airbyte's namespace is read by its own name,
  and a read that fails, does not come whole or says another identity or other rules than the list stops the deploy, as does a deny policy that does not
  hold the rules that the deploy writes.
- A namespace outside the deploy's allow list passes when it holds a deny policy: the admission policy refuses to create one, so one that is there was made
  before the policy and stops the deploy, counted and never named (owner decision, Dec 9 2026, "Namespace admission policy").
"""

from __future__ import annotations

import functools
import importlib.util
import json
import unittest
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

import jinja2
import yaml

from tests.fast.ansible_paths import shared_module

ROOT = Path(__file__).resolve().parents[2]
MODULE = ROOT / "ansible" / "roles" / "airbyte" / "library" / "namespace_policies.py"
TEMPLATE = ROOT / "ansible" / "roles" / "airbyte" / "templates" / "network_policies.yaml.j2"
TASKS = ROOT / "ansible" / "roles" / "airbyte" / "tasks" / "network_policy.yml"
BRIDGE = "10.42.0.1"
PORTS = (5432, 9000, 9100)
DENY = "deny-postgres-bridge"
ALLOWED = ("airbyte", "default", "kube-node-lease", "kube-public", "kube-system")


def load() -> ModuleType:
    shared_module("reply_schema")
    spec = importlib.util.spec_from_file_location("namespace_policies", MODULE)
    if spec is None or spec.loader is None:
        raise ImportError("the module cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# What ``kubectl get <resource> --output json`` prints for a list: kind List, apiVersion v1, a list metadata with an empty resourceVersion, and each item
# with its own apiVersion and kind and the metadata that the server keeps.
LIST_METADATA = {"resourceVersion": ""}


def printed_list(items: list[dict[str, Any]], **metadata: Any) -> str:
    return json.dumps({"apiVersion": "v1", "items": items, "kind": "List", "metadata": LIST_METADATA | metadata})


def namespace_item(name: str) -> dict[str, Any]:
    metadata = {
        "creationTimestamp": "2026-12-01T00:00:00Z",
        "labels": {"kubernetes.io/metadata.name": name},
        "name": name,
        "resourceVersion": "7",
        "uid": "00000000-0000-0000-0000-000000000001",
    }
    return {"apiVersion": "v1", "kind": "Namespace", "metadata": metadata, "spec": {"finalizers": ["kubernetes"]}, "status": {"phase": "Active"}}


def namespaces(*names: str) -> str:
    return printed_list([namespace_item(name) for name in names])


def policy(namespace: str, name: str, spec: dict[str, Any]) -> dict[str, Any]:
    metadata = {
        "creationTimestamp": "2026-12-01T00:00:00Z",
        "generation": 1,
        "name": name,
        "namespace": namespace,
        "resourceVersion": "9",
        "uid": "00000000-0000-0000-0000-000000000002",
    }
    return {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy", "metadata": metadata, "spec": spec}


def deny(namespace: str) -> dict[str, Any]:
    """The deny policy as network_policies.yaml.j2 writes it."""
    rule = {"to": [{"ipBlock": {"cidr": "0.0.0.0/0", "except": [f"{BRIDGE}/32"]}}]}
    return policy(namespace, DENY, {"podSelector": {}, "policyTypes": ["Egress"], "egress": [rule]})


def own() -> dict[str, Any]:
    rule = {"to": [{"ipBlock": {"cidr": f"{BRIDGE}/32"}}], "ports": [{"protocol": "TCP", "port": port} for port in PORTS]}
    return policy("airbyte", "postgres-bridge", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [rule]})


def policies(*items: dict[str, Any]) -> str:
    return printed_list(list(items))


NOT_FOUND = (1, "", "Error from server (NotFound): synthetic policy")


def by_name(policy_text: str) -> dict[tuple[str, str], str]:
    """What a cluster that holds exactly the listed policies answers for each by its name. A list that is not whole gives no policy by name."""
    try:
        items = json.loads(policy_text)["items"]
        return {(item["metadata"]["namespace"], item["metadata"]["name"]): json.dumps(item) for item in items}
    except ValueError, KeyError, TypeError:
        return {}


def kubectl_run(replies: dict[tuple[str, str], str]) -> Callable[[list[str]], tuple[int, str, str]]:
    """``kubectl get networkpolicy <name> --namespace <namespace>`` against the given policies."""

    def run(arguments: list[str]) -> tuple[int, str, str]:
        key = (arguments[arguments.index("--namespace") + 1], arguments[arguments.index("networkpolicy") + 1])
        return (0, replies[key], "") if key in replies else NOT_FOUND

    return run


def policy_reader(module: ModuleType, replies: dict[tuple[str, str], str]) -> Callable[[str, str], Any]:
    return functools.partial(module.read_policy, kubectl_run(replies), ["synthetic-kubectl"])


def listed_names(namespace_text: str) -> list[str]:
    """The names that a namespace answer lists, as the allow list of the cases that test something else; an answer that is not JSON lists none."""
    try:
        return [str(item["metadata"]["name"]) for item in json.loads(namespace_text)["items"]]
    except ValueError, KeyError, TypeError:
        return []


class NamespacePolicyTest(unittest.TestCase):
    def setUp(self) -> None:
        self.module = load()

    def problems(self, namespace_text: str, policy_text: str) -> list[str]:
        read = policy_reader(self.module, by_name(policy_text))
        return list(self.module.problems(namespace_text, policy_text, "airbyte", BRIDGE, PORTS, read, listed_names(namespace_text)))

    def test_control_every_other_namespace_with_its_deny_policy_passes_and_airbytes_own_needs_none(self) -> None:
        self.assertEqual([], self.problems(namespaces("airbyte", "default", "kube-system"), policies(own(), deny("default"), deny("kube-system"))))
        self.assertEqual([], self.problems(namespaces("airbyte"), policies(own())), "Airbyte's namespace alone passes")

    def test_an_answer_that_is_empty_cut_or_of_another_form_is_no_inventory_and_fails(self) -> None:
        whole = policies(own(), deny("default"))
        for label, namespace_text, policy_text in (
            ("no namespaces", "", whole),
            ("an empty object", "{}", whole),
            ("an empty list", namespaces(), whole),
            ("a list without Airbyte's namespace", namespaces("default"), whole),
            ("a cut answer", namespaces("airbyte", "default")[:-5], whole),
            ("another kind", json.dumps({"kind": "PodList", "items": [{"metadata": {"name": "airbyte"}}]}), whole),
            (
                "the API's list kind, which the client does not print",
                json.dumps({"apiVersion": "v1", "kind": "NamespaceList", "items": [namespace_item("airbyte")]}),
                whole,
            ),
            ("an item of another kind", printed_list([namespace_item("airbyte"), namespace_item("default") | {"kind": "Pod"}]), whole),
            ("an item without a name", printed_list([namespace_item("airbyte"), {"apiVersion": "v1", "kind": "Namespace", "metadata": {}}]), whole),
            ("a part of the namespaces", printed_list([namespace_item("airbyte")], **{"continue": "a-token"}), whole),
            ("no policies", namespaces("airbyte", "default"), ""),
            (
                "a policy list of the API's kind",
                namespaces("airbyte", "default"),
                json.dumps({"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicyList", "items": [own(), deny("default")]}),
            ),
            ("a policy of another kind", namespaces("airbyte", "default"), policies(own(), deny("default") | {"kind": "Namespace"})),
            ("a part of the policies", namespaces("airbyte", "default"), printed_list([own(), deny("default")], **{"continue": "a-token"})),
            ("a policy without a spec", namespaces("airbyte", "default"), policies({"metadata": {"namespace": "default", "name": DENY}})),
            ("namespaces with more items left", printed_list([namespace_item("airbyte"), namespace_item("default")], remainingItemCount=1), whole),
            ("policies with more items left", namespaces("airbyte", "default"), printed_list([own(), deny("default")], remainingItemCount=1)),
            ("a count of items left that is not a number", namespaces("airbyte", "default"), printed_list([own(), deny("default")], remainingItemCount="0")),
        ):
            with self.subTest(label):
                self.assertTrue(self.problems(namespace_text, policy_text))

    def test_a_namespace_without_the_deny_policy_is_counted_and_a_policy_of_another_name_or_namespace_is_no_deny_policy(self) -> None:
        found = self.problems(namespaces("airbyte", "default", "scratch"), policies(own(), deny("default")))
        self.assertEqual(["1 namespace has no deny policy that isolates every pod's egress"], found)
        renamed = deny("default") | {"metadata": {"namespace": "default", "name": "other-policy"}}
        self.assertTrue(self.problems(namespaces("airbyte", "default"), policies(own(), renamed)))
        self.assertTrue(self.problems(namespaces("airbyte", "default"), policies(own(), deny("elsewhere"))))

    def test_a_deny_policy_beside_a_policy_whose_egress_admits_the_bridge_address_fails_and_counts_it(self) -> None:
        for label, spec in (
            ("allow-all egress", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{}]}),
            ("egress with no policy types given", {"podSelector": {}, "egress": [{}]}),
            ("a rule of ports and no peers", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"ports": [{"port": 9000}]}]}),
            ("a wider block", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"ipBlock": {"cidr": "10.42.0.0/16"}}]}]}),
            ("the address itself", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"ipBlock": {"cidr": f"{BRIDGE}/32"}}]}]}),
            (
                "a port range",
                {
                    "podSelector": {},
                    "policyTypes": ["Egress"],
                    "egress": [{"to": [{"ipBlock": {"cidr": "0.0.0.0/0"}}], "ports": [{"port": 8000, "endPort": 9500}]}],
                },
            ),
            (
                "a named port",
                {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"ipBlock": {"cidr": "0.0.0.0/0"}}], "ports": [{"port": "s3"}]}]},
            ),
            ("some pods only", {"podSelector": {"matchLabels": {"app": "x"}}, "policyTypes": ["Egress"], "egress": [{}]}),
        ):
            with self.subTest(label):
                found = self.problems(namespaces("airbyte", "default"), policies(own(), deny("default"), policy("default", "allow-all", spec)))
                self.assertEqual(["in 1 namespace, 1 policy admits the k3s bridge address on a route's port"], found)

    def test_a_policy_that_cannot_reach_the_bridge_address_beside_the_deny_policy_passes(self) -> None:
        for label, spec in (
            ("pods of its namespace", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"podSelector": {}}]}]}),
            ("pods of other namespaces", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"namespaceSelector": {}}]}]}),
            (
                "another port",
                {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"ipBlock": {"cidr": "10.42.0.0/16"}}], "ports": [{"port": 443}]}]},
            ),
            (
                "UDP",
                {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"ipBlock": {"cidr": "10.42.0.0/16"}}], "ports": [{"protocol": "UDP"}]}]},
            ),
            (
                "a block that excepts the address",
                {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"ipBlock": {"cidr": "10.0.0.0/8", "except": ["10.42.0.0/24"]}}]}]},
            ),
            ("an ingress policy", {"podSelector": {}, "policyTypes": ["Ingress"], "ingress": [{}]}),
        ):
            with self.subTest(label):
                self.assertEqual([], self.problems(namespaces("airbyte", "default"), policies(own(), deny("default"), policy("default", "other", spec))))

    def test_a_deny_policy_that_isolates_only_some_pods_or_no_egress_is_no_deny_policy(self) -> None:
        for label, change in (
            ("some pods", {"podSelector": {"matchLabels": {"app": "x"}}}),
            ("ingress only", {"policyTypes": ["Ingress"]}),
            ("a rule that admits the address", {"egress": [{"to": [{"ipBlock": {"cidr": "0.0.0.0/0"}}]}]}),
        ):
            with self.subTest(label):
                weak = deny("default")
                weak["spec"] = weak["spec"] | change
                self.assertTrue(self.problems(namespaces("airbyte", "default"), policies(own(), weak)))

    def test_empty_policy_types_take_kubernetes_defaults_so_an_allow_all_egress_beside_them_is_found(self) -> None:
        spec: dict[str, Any] = {"podSelector": {}, "policyTypes": [], "egress": [{}]}
        found = self.problems(namespaces("airbyte", "default"), policies(own(), deny("default"), policy("default", "allow-all", spec)))
        self.assertEqual(["in 1 namespace, 1 policy admits the k3s bridge address on a route's port"], found)

    def test_a_policy_whose_rules_are_not_of_the_kubernetes_shape_is_no_complete_answer(self) -> None:
        for label, spec in (
            ("egress that is an object", {"podSelector": {}, "policyTypes": ["Egress"], "egress": {}}),
            ("egress of a rule that is not an object", {"podSelector": {}, "policyTypes": ["Egress"], "egress": ["all"]}),
            ("peers that are an object", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": {}}]}),
            ("a peer that is not an object", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": ["10.42.0.1"]}]}),
            ("an empty peer", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{}]}]}),
            ("an address block without a range", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"ipBlock": {}}]}]}),
            ("an address block that is not a range", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"ipBlock": {"cidr": "x"}}]}]}),
            (
                "exceptions that are not a list",
                {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"ipBlock": {"cidr": "0.0.0.0/0", "except": "10.42.0.1/32"}}]}]},
            ),
            ("ports that are an object", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"ports": {"port": 443}}]}),
            ("a port that is not an object", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"ports": [443]}]}),
            ("a port of another protocol name", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"ports": [{"protocol": "tcp", "port": 443}]}]}),
            ("a port number that is out of range", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"ports": [{"port": 70000}]}]}),
            ("an end port below its port", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"ports": [{"port": 443, "endPort": 80}]}]}),
            ("no pod selector", {"policyTypes": ["Ingress"]}),
        ):
            with self.subTest(label):
                found = self.problems(namespaces("airbyte", "default"), policies(own(), deny("default"), policy("default", "odd", spec)))
                self.assertEqual(["the cluster's answer for its network policies is not a complete list"], found)

    def test_a_policy_in_a_namespace_that_the_namespace_list_leaves_out_makes_the_answer_incomplete(self) -> None:
        """A namespace that holds a policy exists; a namespace list that leaves it out would leave it unchecked."""
        opener = policy("hidden", "allow-all", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{}]})
        found = self.problems(namespaces("airbyte", "default"), policies(own(), deny("default"), opener))
        self.assertEqual(["the cluster's answer for its namespaces is not a complete list that holds Airbyte's namespace"], found)
        whole = self.problems(namespaces("airbyte", "default", "hidden"), policies(own(), deny("default"), opener))
        self.assertTrue(whole, "control: with the namespace listed, its policy is checked")
        self.assertNotIn("not a complete list", " ".join(whole))

    def test_an_answer_that_holds_a_key_twice_is_no_complete_answer(self) -> None:
        """A JSON reader keeps the last of two equal keys: a second ``egress`` that admits nothing would hide a first that admits the bridge address."""
        opener = policy("default", "allow-all", {"podSelector": {}, "policyTypes": ["Egress"], "egress": []})
        text = policies(own(), deny("default"), opener).replace('"egress": []', '"egress": [{}], "egress": []')
        self.assertIn('"egress": [{}], "egress": []', text)
        self.assertEqual(["the cluster's answer for its network policies is not a complete list"], self.problems(namespaces("airbyte", "default"), text))
        twice = namespaces("airbyte", "default").replace('"kind": "List"', '"kind": "List", "kind": "List"')
        self.assertTrue(self.problems(twice, policies(own(), deny("default"))))

    def test_two_policies_of_one_name_in_one_namespace_are_no_complete_answer(self) -> None:
        """Kubernetes holds one policy per name in a namespace, so a list with two says two things: a narrow second deny policy beside the real one would
        let the check pick either."""
        narrow = policy("default", DENY, {"podSelector": {"matchLabels": {"app": "small"}}, "policyTypes": ["Egress"]})
        for order in ((deny("default"), narrow), (narrow, deny("default")), (deny("default"), deny("default"))):
            with self.subTest(first=order[0]["spec"]["podSelector"]):
                found = self.problems(namespaces("airbyte", "default"), policies(own(), *order))
                self.assertEqual(["the cluster's answer for its network policies is not a complete list"], found)
        control = self.problems(namespaces("airbyte", "default", "kube-system"), policies(own(), deny("default"), deny("kube-system")))
        self.assertEqual([], control, "control: one name in two namespaces is two policies")

    def test_a_namespace_that_the_list_names_twice_is_no_complete_answer(self) -> None:
        """A cluster holds one namespace of a name, so a list with two rows of one name says two things and is no complete answer."""
        incomplete = "the cluster's answer for its namespaces is not a complete list that holds Airbyte's namespace"
        for label, listed in (("another namespace twice", ("airbyte", "default", "default")), ("Airbyte's own twice", ("airbyte", "airbyte", "default"))):
            with self.subTest(label):
                self.assertEqual([incomplete], self.problems(namespaces(*listed), policies(own(), deny("default"))))
        self.assertEqual([], self.problems(namespaces("airbyte", "default"), policies(own(), deny("default"))), "control: each namespace once")

    def test_a_selector_that_is_not_of_the_label_selector_shape_is_no_complete_answer(self) -> None:
        for label, selector in (
            ("labels that are a list", {"matchLabels": ["app"]}),
            ("a label value that is not text", {"matchLabels": {"app": 1}}),
            ("expressions that are an object", {"matchExpressions": {"key": "app"}}),
            ("an expression of another operator", {"matchExpressions": [{"key": "app", "operator": "Near"}]}),
            ("an expression without a key", {"matchExpressions": [{"operator": "Exists"}]}),
            ("expression values that are text", {"matchExpressions": [{"key": "app", "operator": "In", "values": "a"}]}),
            ("an In expression with no values", {"matchExpressions": [{"key": "app", "operator": "In"}]}),
            ("a NotIn expression with an empty list of values", {"matchExpressions": [{"key": "app", "operator": "NotIn", "values": []}]}),
            ("an Exists expression with values", {"matchExpressions": [{"key": "app", "operator": "Exists", "values": ["a"]}]}),
            ("another field", {"matchFields": {"app": "a"}}),
        ):
            for place in ("podSelector", "peer"):
                with self.subTest(label, place=place):
                    if place == "podSelector":
                        spec: dict[str, Any] = {"podSelector": selector, "policyTypes": ["Egress"], "egress": []}
                    else:
                        spec = {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{"to": [{"podSelector": selector}]}]}
                    found = self.problems(namespaces("airbyte", "default"), policies(own(), deny("default"), policy("default", "odd", spec)))
                    self.assertEqual(["the cluster's answer for its network policies is not a complete list"], found)
        shaped = {"matchLabels": {"app": "a"}, "matchExpressions": [{"key": "tier", "operator": "In", "values": ["x"]}, {"key": "b", "operator": "Exists"}]}
        spec = {"podSelector": shaped, "policyTypes": ["Egress"], "egress": [{"to": [{"namespaceSelector": shaped, "podSelector": {}}]}]}
        control = self.problems(namespaces("airbyte", "default"), policies(own(), deny("default"), policy("default", "shaped", spec)))
        self.assertEqual([], control, "control: selectors of the API's shape pass")

    def test_policy_types_that_are_not_a_list_of_the_two_types_are_no_complete_answer(self) -> None:
        for label, types in (("text", "Egress"), ("another type", ["Egress", "Everything"]), ("a number", [1]), ("an object", {"Egress": True})):
            with self.subTest(label):
                weak = deny("default")
                weak["spec"] = weak["spec"] | {"policyTypes": types}
                self.assertEqual(
                    ["the cluster's answer for its network policies is not a complete list"],
                    self.problems(namespaces("airbyte", "default"), policies(own(), weak)),
                )

    def test_names_follow_kubernetes_rules_a_dotted_policy_name_passes_and_a_dotted_namespace_name_does_not(self) -> None:
        dotted = policy("default", "allow.dns.v1", {"podSelector": {}, "policyTypes": ["Ingress"]})
        self.assertEqual([], self.problems(namespaces("airbyte", "default"), policies(own(), deny("default"), dotted)))
        long_policy = policy("default", ".".join(["a" * 63] * 3), {"podSelector": {}, "policyTypes": ["Ingress"]})
        self.assertEqual([], self.problems(namespaces("airbyte", "default"), policies(own(), deny("default"), long_policy)))
        for length in (64, 253):
            with self.subTest(policy_length=length):
                one_part = policy("default", "a" * length, {"podSelector": {}, "policyTypes": ["Ingress"]})
                self.assertEqual([], self.problems(namespaces("airbyte", "default"), policies(own(), deny("default"), one_part)))
        for label, name in (("a dot", "team.one"), ("64 characters", "a" * 64), ("a capital", "Default"), ("a leading dash", "-x")):
            with self.subTest(namespace=label):
                found = self.problems(namespaces("airbyte", name), policies(own()))
                self.assertEqual(["the cluster's answer for its namespaces is not a complete list that holds Airbyte's namespace"], found)
        for label, name in (("an empty label", "a..b"), ("254 characters", "a" * 254), ("a capital", "Allow"), ("a trailing dot", "allow.")):
            with self.subTest(policy=label):
                odd = policy("default", name, {"podSelector": {}, "policyTypes": ["Ingress"]})
                found = self.problems(namespaces("airbyte", "default"), policies(own(), deny("default"), odd))
                self.assertEqual(["the cluster's answer for its network policies is not a complete list"], found)

    def test_a_message_is_fixed_text_with_counts_and_names_no_namespace_or_policy_of_the_answer(self) -> None:
        opened = policy("planted-marker-ns", "planted-marker-policy", {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{}]})
        found = self.problems(
            namespaces("airbyte", "default", "planted-marker-ns", "planted-marker-other"), policies(own(), deny("planted-marker-ns"), opened, deny("default"))
        )
        self.assertEqual(
            ["1 namespace has no deny policy that isolates every pod's egress", "in 1 namespace, 1 policy admits the k3s bridge address on a route's port"],
            found,
        )
        self.assertNotIn("planted-marker", " ".join(found))
        for text in ("", "not json at all", "<html>"):
            with self.subTest(text=text):
                for message in self.problems(text, policies(own())):
                    self.assertNotIn("html", message)
                    self.assertNotIn("json at all", message)


class NamespaceReplyRound17Test(unittest.TestCase):
    """Slice 4b round 17: an inventory that holds a part that it does not have, an error beside it included, is no complete answer."""

    def test_an_error_beside_either_inventory_or_in_an_item_fails(self) -> None:
        module = load()
        whole_namespaces = namespaces("airbyte", "other")
        whole_policies = printed_list([deny("other")])
        read = policy_reader(module, by_name(whole_policies))
        self.assertEqual([], list(module.problems(whole_namespaces, whole_policies, "airbyte", BRIDGE, PORTS, read, ["airbyte", "other"])), "control")
        for label, replies in (
            ("beside the namespaces", (json.dumps(json.loads(whole_namespaces) | {"error": {"message": "m"}}), whole_policies)),
            ("beside the policies", (whole_namespaces, json.dumps(json.loads(whole_policies) | {"error": {"message": "m"}}))),
            ("in a policy", (whole_namespaces, printed_list([deny("other") | {"error": {"message": "m"}}]))),
        ):
            with self.subTest(label):
                self.assertTrue(list(module.problems(*replies, "airbyte", BRIDGE, PORTS, read, ["airbyte", "other"])))


class Refused(Exception):
    pass


class NamespaceByNameReadTest(unittest.TestCase):
    """Slice 4b round 18 (H3): a stale list showed the deny policy while a read by its name found none, and the check reported success."""

    ONE = ": 1 listed policy was not confirmed by a read by name. "

    def setUp(self) -> None:
        self.module = load()

    def check(self, listed: list[dict[str, Any]], answers: dict[tuple[str, str], tuple[int, str, str]]) -> tuple[str, mock.Mock]:
        """The module's own entry with the listed policies and kubectl's answer for each read by name; returns the refusal (empty when it passed)."""
        module = mock.Mock(
            params={
                "operation": "check",
                "namespaces": namespaces("airbyte", "default"),
                "policies": policies(*listed),
                "airbyte_namespace": "airbyte",
                "bridge_address": BRIDGE,
                "ports": list(PORTS),
                "kubectl": ["synthetic-kubectl"],
                "allowed_namespaces": list(ALLOWED),
            }
        )

        def run(arguments: list[str]) -> tuple[int, str, str]:
            return answers.get((arguments[arguments.index("--namespace") + 1], arguments[arguments.index("networkpolicy") + 1]), NOT_FOUND)

        module.run_command.side_effect = run
        module.fail_json.side_effect = Refused
        with mock.patch("ansible.module_utils.basic.AnsibleModule", return_value=module):
            try:
                self.module.main()
            except Refused:
                module.exit_json.assert_not_called()
                return str(module.fail_json.call_args.kwargs["msg"]), module
        module.exit_json.assert_called_once_with(changed=False)
        return "", module

    def agreeing(self, *items: dict[str, Any]) -> dict[tuple[str, str], tuple[int, str, str]]:
        return {(item["metadata"]["namespace"], item["metadata"]["name"]): (0, json.dumps(item), "") for item in items}

    def test_control_each_listed_policy_outside_airbytes_namespace_is_read_by_its_name_within_a_limit(self) -> None:
        other = policy("default", "ingress-only", {"podSelector": {}, "policyTypes": ["Ingress"]})
        refusal, module = self.check([own(), deny("default"), other], self.agreeing(deny("default"), other))
        self.assertEqual("", refusal)
        reads = [call.args[0] for call in module.run_command.call_args_list]
        limits = ["timeout", "--kill-after=5s", "20s", "synthetic-kubectl", "get", "networkpolicy"]
        rest = ["--namespace", "default", "--output", "json", "--request-timeout=20s"]
        self.assertEqual([[*limits, DENY, *rest], [*limits, "ingress-only", *rest]], reads)

    def test_a_listed_deny_policy_that_is_not_there_or_not_the_one_listed_stops_the_deploy(self) -> None:
        listed = deny("default")

        def answered(**changes: Any) -> tuple[int, str, str]:
            return 0, json.dumps(listed | changes), ""

        def identity(**changes: Any) -> tuple[int, str, str]:
            return answered(metadata=listed["metadata"] | changes)

        without_uid = {name: value for name, value in listed["metadata"].items() if name != "uid"}
        for label, answer in (
            ("gone", NOT_FOUND),
            ("a read that timed out", (124, json.dumps(listed), "")),
            ("a read that failed", (1, json.dumps(listed), "error: synthetic")),
            ("another object of the name", identity(uid="00000000-0000-0000-0000-000000000009")),
            ("a reply with no identity", answered(metadata=without_uid)),
            ("another name", identity(name="synthetic-other")),
            ("another namespace", identity(namespace="synthetic-other")),
            ("other rules", answered(spec=listed["spec"] | {"egress": [{}]})),
            ("some pods only", answered(spec=listed["spec"] | {"podSelector": {"matchLabels": {"app": "x"}}})),
            ("an error beside the policy", answered(error={"message": "synthetic"})),
            ("another kind", answered(kind="List")),
            ("a cut reply", (0, json.dumps(listed)[:-5], "")),
            ("no text", (0, "", "")),
        ):
            with self.subTest(label):
                refusal, _ = self.check([own(), listed], {("default", DENY): answer})
                self.assertIn(self.ONE, refusal)
                self.assertNotIn("synthetic", refusal, "no text of the answers")

    def test_a_deny_policy_that_does_not_hold_the_deploys_own_rules_stops_the_deploy_even_when_both_reads_agree(self) -> None:
        for label, change in (
            ("no egress rule at all", {"egress": []}),
            ("a second exception", {"egress": [{"to": [{"ipBlock": {"cidr": "0.0.0.0/0", "except": [f"{BRIDGE}/32", "10.9.9.9/32"]}}]}]}),
            ("an ingress type too", {"policyTypes": ["Ingress", "Egress"]}),
        ):
            with self.subTest(label):
                changed = deny("default")
                changed["spec"] = changed["spec"] | change
                refusal, _ = self.check([own(), changed], self.agreeing(changed))
                self.assertIn(self.ONE, refusal)
        unnamed = deny("default")
        del unnamed["metadata"]["uid"]
        refusal, _ = self.check([own(), unnamed], self.agreeing(unnamed))
        self.assertIn(self.ONE, refusal, "neither read says which object it is")

    def test_an_empty_or_missing_identity_on_either_side_confirms_no_policy(self) -> None:
        """Round 19: two empty identities are equal and name no object."""

        def identified(item: dict[str, Any], uid: str | None) -> dict[str, Any]:
            metadata = {name: value for name, value in item["metadata"].items() if name != "uid"}
            return item | {"metadata": metadata | ({} if uid is None else {"uid": uid})}

        other = policy("default", "ingress-only", {"podSelector": {}, "policyTypes": ["Ingress"]})
        held = deny("default")["metadata"]["uid"]
        pairs = (("", ""), (None, None), ("", None), (None, ""), ("", held), (None, held), (held, ""), (held, None))
        for name, item in ((DENY, deny("default")), ("another policy", other)):
            for listed_uid, read_uid in pairs:
                with self.subTest(policy=name, listed=listed_uid, read=read_uid):
                    listed = [identified(item, listed_uid)] + ([] if name == DENY else [deny("default")])
                    answers = self.agreeing(*listed) | self.agreeing(identified(item, read_uid))
                    refusal, _ = self.check([own(), *listed], answers)
                    self.assertIn(self.ONE, refusal)

    def test_another_listed_policy_that_is_gone_or_admits_the_address_by_its_own_read_stops_the_deploy(self) -> None:
        other = policy("default", "ingress-only", {"podSelector": {}, "policyTypes": ["Ingress"]})
        opened = other | {"spec": {"podSelector": {}, "policyTypes": ["Egress"], "egress": [{}]}}
        for label, extra in (("gone", {}), ("now admits the address", self.agreeing(opened))):
            with self.subTest(label):
                refusal, _ = self.check([own(), deny("default"), other], self.agreeing(deny("default")) | extra)
                self.assertIn(self.ONE, refusal)

    def test_the_deny_policy_that_the_template_writes_is_the_one_that_the_check_confirms(self) -> None:
        environment = jinja2.Environment(trim_blocks=True, undefined=jinja2.StrictUndefined, autoescape=jinja2.select_autoescape(default_for_string=False))
        environment.filters["difference"] = lambda first, second: [item for item in first if item not in second]
        written = environment.from_string(TEMPLATE.read_text(encoding="utf-8")).render(
            airbyte_namespace="airbyte",
            airbyte_bridge_address=BRIDGE,
            airbyte_database_port=PORTS[0],
            airbyte_aistor_port=PORTS[1],
            airbyte_publisher_proxy_port=PORTS[2],
            compose_stack_tailscale_address="100.64.0.1",
            airbyte_allowed_namespaces=["airbyte", "default"],
        )
        held = {item["metadata"]["namespace"]: item for item in yaml.safe_load_all(written)}
        listed = policy("default", held["default"]["metadata"]["name"], held["default"]["spec"])
        refusal, _ = self.check([own(), listed], self.agreeing(listed))
        self.assertEqual("", refusal)


def changed_item(item: dict[str, Any], version: object) -> dict[str, Any]:
    """The item as the server keeps it after a write: a new resourceVersion."""
    return item | {"metadata": item["metadata"] | {"resourceVersion": version}}


class NetworkPolicyReadTest(unittest.TestCase):
    """Lead rule C11 for the tasks that write and check the policies: the namespaces and the apply's answer are read as whole JSON replies by their
    declarations, never split or searched as text. ``applied_change`` says whether the apply changed a policy, from the apply's whole answer and a whole list
    read before it."""

    def setUp(self) -> None:
        self.module = load()

    def entry(self, **params: Any) -> tuple[str, dict[str, Any]]:
        """The module's own entry with the operation's parameters; returns the refusal (empty when it passed) and what it gave."""
        module = mock.Mock(params={"namespaces": None, "policies": None, "applied": None, "other_namespaces": None, "airbyte_namespace": "airbyte"} | params)
        module.fail_json.side_effect = Refused
        with mock.patch("ansible.module_utils.basic.AnsibleModule", return_value=module):
            try:
                self.module.main()
            except Refused:
                module.exit_json.assert_not_called()
                return str(module.fail_json.call_args.kwargs["msg"]), {}
        return "", dict(module.exit_json.call_args.kwargs)

    def test_the_namespaces_of_the_check_come_only_from_a_whole_list_that_holds_airbytes_own(self) -> None:
        listed = namespaces("airbyte", "kube-system", "default")
        self.assertEqual(["airbyte", "kube-system", "default"], self.module.parse_namespaces(listed, "airbyte"), "control")
        whole = json.loads(namespaces("airbyte", "kube-system"))
        for label, text in (
            ("the names that jsonpath printed", "airbyte kube-system"),
            ("errors beside the list", json.dumps(whole | {"errors": ["synthetic"]})),
            ("error beside the list", json.dumps(whole | {"error": {"message": "synthetic"}})),
            ("an error in an item", printed_list([namespace_item("airbyte"), namespace_item("kube-system") | {"error": "synthetic"}])),
            ("an unknown field", json.dumps(whole | {"synthetic": 1})),
            ("items of another type", json.dumps(whole | {"items": "airbyte kube-system"})),
            ("a part of a list", printed_list([namespace_item("airbyte")], **{"continue": "synthetic"})),
            ("a list without Airbyte's own", namespaces("kube-system")),
            ("a name twice", namespaces("airbyte", "default", "default")),
            ("no output", ""),
        ):
            with self.subTest(label):
                self.assertIsNone(self.module.parse_namespaces(text, "airbyte"))

    def applied(self, before: list[dict[str, Any]], answer: Any, others: list[str]) -> tuple[str, dict[str, Any]]:
        text = answer if isinstance(answer, str) else json.dumps(answer)
        return self.entry(operation="applied", policies=policies(*before), applied=text, other_namespaces=others)

    def test_the_apply_counts_as_a_change_only_when_its_whole_answer_shows_a_policy_that_is_new_or_written(self) -> None:
        listed = [own(), deny("default")]
        answer = json.loads(printed_list(listed))
        self.assertEqual(("", {"changed": False}), self.applied(listed, answer, ["default"]), "an apply that changed nothing")
        written = json.loads(printed_list([own(), changed_item(deny("default"), "10")]))
        self.assertEqual(("", {"changed": True}), self.applied(listed, written, ["default"]), "a policy that the apply wrote")
        self.assertEqual(("", {"changed": True}), self.applied([own()], answer, ["default"]), "a policy that the apply created")
        self.assertEqual(("", {"changed": False}), self.applied([own()], own(), []), "the one policy, which kubectl prints alone")
        self.assertEqual(("", {"changed": True}), self.applied([], own(), []), "the one policy, created")

    def test_an_apply_answer_that_is_not_whole_or_not_the_policies_of_the_file_is_refused(self) -> None:
        listed = [own(), deny("default")]
        whole = json.loads(printed_list(listed))
        refusal_text = (
            "the cluster's answer to the apply of the network policies is not the whole list of the policies that were written, so the routes on the k3s "
            "bridge address may not be kept from other namespaces. Run the apply on the host"
        )
        for label, before, answer in (
            ("the text that kubectl prints without an output form", listed, "networkpolicy.networking.k8s.io/postgres-bridge configured"),
            ("no output", listed, ""),
            ("errors beside the list", listed, whole | {"errors": ["synthetic"]}),
            ("an error in an applied policy", listed, json.loads(printed_list([own(), deny("default") | {"error": "synthetic"}]))),
            ("an unknown field", listed, whole | {"synthetic": 1}),
            ("a resourceVersion of another type", listed, json.loads(printed_list([own(), changed_item(deny("default"), 10)]))),
            ("a policy that the file does not hold", listed, json.loads(printed_list([own(), deny("default"), deny("kube-system")]))),
            ("a policy of the file that the answer leaves out", listed, json.loads(printed_list([own()]))),
            ("a policy twice", listed, json.loads(printed_list([own(), deny("default"), deny("default")]))),
            ("an applied policy without its identity", listed, json.loads(printed_list([own(), changed_item(deny("default"), "")]))),
            ("a list read before that is not whole", [own(), deny("default") | {"errors": []}], whole),
        ):
            with self.subTest(label):
                self.assertEqual((refusal_text, {}), self.applied(before, answer, ["default"]))

    def test_a_list_read_before_the_apply_with_an_incomplete_identity_or_a_rule_that_the_api_refuses_confirms_no_change(self) -> None:
        """Round 2 (R2): a policy that the list before the apply shows with no uid or resourceVersion cannot show that the apply changed nothing or
        something, and a policy whose rule the API refuses (an end port below its port) is no whole answer, before or after the apply."""
        listed = [own(), deny("default")]
        answer = json.loads(printed_list(listed))
        refusal_text = (
            "the cluster's answer to the apply of the network policies is not the whole list of the policies that were written, so the routes on the k3s "
            "bridge address may not be kept from other namespaces. Run the apply on the host"
        )
        reversed_rule = own()
        reversed_rule["spec"]["egress"][0]["ports"] = [{"protocol": "TCP", "port": 9010, "endPort": 9000}]
        for field in ("uid", "resourceVersion"):
            incomplete = own()
            del incomplete["metadata"][field]
            with self.subTest(before_without=field):
                self.assertEqual((refusal_text, {}), self.applied([incomplete, deny("default")], answer, ["default"]))
            empty = own()
            empty["metadata"][field] = ""
            with self.subTest(before_empty=field):
                self.assertEqual((refusal_text, {}), self.applied([empty, deny("default")], answer, ["default"]))
        with self.subTest("a reversed port range in the apply's answer"):
            self.assertEqual((refusal_text, {}), self.applied(listed, json.loads(printed_list([reversed_rule, deny("default")])), ["default"]))
        with self.subTest("a reversed port range in the list before the apply"):
            self.assertEqual((refusal_text, {}), self.applied([reversed_rule, deny("default")], answer, ["default"]))

    def test_an_address_block_that_the_api_would_refuse_is_no_whole_answer_before_or_after_the_apply(self) -> None:
        """Round 3 (S1): an address block counts only in its canonical form (no host bit set), with each exception a strict subnet of it in the same
        address family, before the apply and in the apply's answer."""
        before_refused = (
            "the cluster's answer for its network policies before the apply is not a complete list, so no network policy is applied. Run the read on the host"
        )
        after_refused = (
            "the cluster's answer to the apply of the network policies is not the whole list of the policies that were written, so the routes on the k3s "
            "bridge address may not be kept from other namespaces. Run the apply on the host"
        )

        def with_block(cidr: str, excepted: list[str] | None, version: str = "9") -> dict[str, Any]:
            item = own()
            block: dict[str, Any] = {"cidr": cidr} if excepted is None else {"cidr": cidr, "except": excepted}
            item["spec"]["egress"][0]["to"] = [{"ipBlock": block}]
            item["metadata"]["resourceVersion"] = version
            return item

        good = with_block("192.0.2.0/24", ["192.0.2.128/25"])
        self.assertEqual(("", {"changed": False}), self.entry(operation="policies", policies=policies(good)), "control: an exception inside its block")
        self.assertEqual(("", {"changed": False}), self.applied([good], good, []), "control: the same block after the apply")
        for label, cidr, excepted in (
            ("an exception outside its block", "192.0.2.0/24", ["198.51.100.0/24"]),
            ("an exception that is the whole block", "192.0.2.0/24", ["192.0.2.0/24"]),
            ("an exception wider than its block", "192.0.2.0/25", ["192.0.2.0/24"]),
            ("a block with a host bit set", "192.0.2.1/24", None),
            ("an exception with a host bit set", "192.0.2.0/24", ["192.0.2.129/25"]),
            ("an exception of the other address family", "192.0.2.0/24", ["2001:db8::/64"]),
            ("an exception of the other address family whose numbers lie in the block", "0.0.0.0/0", ["::/120"]),
            ("a block that is not an address", "synthetic", None),
            ("a block in another text form", "2001:DB8::/32", None),
            # Round 4 (T2): a zone names an interface of one host, and no block of the API holds one.
            ("a block with a zone", "fe80::%eth0/64", None),
            ("a host block with a zone", "::1%lo0/128", None),
            ("an exception that differs from its block only by its zone", "fe80::/64", ["fe80::%eth1/64"]),
            ("an exception inside its block with a zone", "fe80::/64", ["fe80::%eth1/96"]),
            ("an exception in another text form", "2001:db8::/32", ["2001:0db8::/48"]),
        ):
            bad = with_block(cidr, excepted, "10")
            with self.subTest(before=label):
                self.assertEqual((before_refused, {}), self.entry(operation="policies", policies=policies(bad)))
            with self.subTest(after=label):
                self.assertEqual((after_refused, {}), self.applied([good], bad, []))

    def test_the_list_read_before_the_apply_is_checked_whole_by_its_own_operation(self) -> None:
        """Round 2 (R2): the read of the policies exits 0 with any text, so the module reads it whole before anything is applied."""
        refusal_text = (
            "the cluster's answer for its network policies before the apply is not a complete list, so no network policy is applied. Run the read on the host"
        )
        self.assertEqual(("", {"changed": False}), self.entry(operation="policies", policies=policies(own(), deny("default"))), "control")
        self.assertEqual(("", {"changed": False}), self.entry(operation="policies", policies=policies()), "control: no policy yet")
        whole = json.loads(policies(own()))
        reversed_rule = own()
        reversed_rule["spec"]["egress"][0]["ports"] = [{"protocol": "TCP", "port": 9010, "endPort": 9000}]
        no_uid = own()
        del no_uid["metadata"]["uid"]
        for label, text in (
            ("errors beside the list", json.dumps(whole | {"errors": ["synthetic"]})),
            ("an unknown field", json.dumps(whole | {"synthetic": 1})),
            ("a part of a list", printed_list([own()], **{"continue": "synthetic"})),
            ("a policy without its uid", policies(no_uid)),
            ("a reversed port range", policies(reversed_rule)),
            ("a policy twice", policies(own(), own())),
            ("no output", ""),
        ):
            with self.subTest(label):
                self.assertEqual((refusal_text, {}), self.entry(operation="policies", policies=text))

    def test_the_list_read_before_the_apply_is_checked_before_the_apply_task(self) -> None:
        tasks = yaml.safe_load(TASKS.read_text(encoding="utf-8"))
        checks = [
            index
            for index, task in enumerate(tasks)
            if task.get("namespace_policies", {}).get("operation") == "policies"
            and task["namespace_policies"].get("policies") == "{{ airbyte_policies_before.stdout }}"
        ]
        apply = next(index for index, task in enumerate(tasks) if task.get("ansible.builtin.command", {}).get("argv", [])[:3] == ["k3s", "kubectl", "apply"])
        self.assertEqual(1, len(checks), "one check of the list read before the apply")
        self.assertLess(checks[0], apply)

    def test_the_tasks_read_each_reply_whole_as_json_and_hand_it_to_the_module(self) -> None:
        """The tasks hold no reply text in an expression: each kubectl call prints JSON, and its output goes whole to the module as one parameter."""
        tasks = yaml.safe_load(TASKS.read_text(encoding="utf-8"))
        commands = [task["ansible.builtin.command"]["argv"] for task in tasks if "ansible.builtin.command" in task]
        reads = [argv for argv in commands if argv[:2] == ["k3s", "kubectl"]]
        self.assertEqual(2, len(reads), "the policies before the apply and the apply; the namespaces come from the deploy's allow list")
        for argv in reads:
            self.assertEqual(["--output", "json"], argv[argv.index("--output") : argv.index("--output") + 2], argv)

        def texts(value: Any, path: tuple[str, ...]) -> list[tuple[tuple[str, ...], str]]:
            if isinstance(value, dict):
                return [found for key, item in value.items() for found in texts(item, (*path, str(key)))]
            if isinstance(value, list):
                return [found for item in value for found in texts(item, path)]
            return [(path, value)] if isinstance(value, str) else []

        uses = [(path, text) for task in tasks for path, text in texts(task, ()) if "stdout" in text]
        self.assertEqual(3, len(uses), uses)
        for path, text in uses:
            self.assertEqual("namespace_policies", path[0], text)
            self.assertRegex(text, r"^\{\{ airbyte_[a-z_]+\.stdout \}\}$")


class AllowListTest(unittest.TestCase):
    """Owner decision, Dec 9 2026 ("Namespace admission policy"): an admission policy refuses to create a namespace outside the deploy's allow list
    (``airbyte_allowed_namespaces``), and the deploy writes the deny policy for each namespace of that list. A namespace outside it that the cluster holds was
    made before the policy, so the check counts it and stops the deploy, also when it holds a deny policy, and names none."""

    OUTSIDE = "1 namespace is not on the deploy's allow list"

    def setUp(self) -> None:
        self.module = load()

    def problems(self, names: tuple[str, ...], items: tuple[dict[str, Any], ...], allowed: tuple[str, ...] = ALLOWED) -> list[str]:
        policy_text = policies(*items)
        return list(self.module.problems(namespaces(*names), policy_text, "airbyte", BRIDGE, PORTS, policy_reader(self.module, by_name(policy_text)), allowed))

    def test_control_every_namespace_of_the_allow_list_with_its_deny_policy_passes(self) -> None:
        others = [name for name in ALLOWED if name != "airbyte"]
        self.assertEqual([], self.problems(ALLOWED, (own(), *(deny(name) for name in others))))
        self.assertEqual([], self.problems(("airbyte", "default"), (own(), deny("default"))), "a namespace of the list that the cluster lacks is no finding")

    def test_a_namespace_outside_the_allow_list_stops_the_deploy_even_with_its_deny_policy_and_is_counted_without_its_name(self) -> None:
        found = self.problems(("airbyte", "default", "planted-marker-ns"), (own(), deny("default"), deny("planted-marker-ns")))
        self.assertEqual([self.OUTSIDE], found)
        self.assertNotIn("planted-marker", " ".join(found))

    def test_two_namespaces_outside_the_list_are_counted_beside_the_other_findings(self) -> None:
        found = self.problems(("airbyte", "default", "outside-one", "outside-two"), (own(), deny("default")))
        self.assertEqual(["2 namespaces are not on the deploy's allow list", "2 namespaces have no deny policy that isolates every pod's egress"], found)

    def test_the_list_is_the_one_that_the_module_is_given(self) -> None:
        items = (own(), deny("default"), deny("tool"))
        self.assertEqual([], self.problems(("airbyte", "default", "tool"), items, allowed=("airbyte", "default", "tool")))
        self.assertEqual([self.OUTSIDE], self.problems(("airbyte", "default", "tool"), items, allowed=("airbyte", "tool")))

    def test_the_module_entry_takes_the_allow_list_as_a_parameter_and_refuses_with_fixed_text(self) -> None:
        listed = policies(own(), deny("default"), deny("planted-marker-ns"))
        module = mock.Mock(
            params={
                "operation": "check",
                "namespaces": namespaces("airbyte", "default", "planted-marker-ns"),
                "policies": listed,
                "airbyte_namespace": "airbyte",
                "bridge_address": BRIDGE,
                "ports": list(PORTS),
                "kubectl": ["synthetic-kubectl"],
                "allowed_namespaces": list(ALLOWED),
            }
        )
        module.run_command.side_effect = kubectl_run(by_name(listed))
        module.fail_json.side_effect = Refused
        with mock.patch("ansible.module_utils.basic.AnsibleModule", return_value=module), self.assertRaises(Refused):
            self.module.main()
        message = str(module.fail_json.call_args.kwargs["msg"])
        self.assertIn(self.OUTSIDE, message)
        self.assertNotIn("planted-marker", message)
        binding_first = (
            "first remove the binding of the namespace admission policy (sudo k3s kubectl delete validatingadmissionpolicybinding namespace-admission)"
        )
        self.assertIn(binding_first, message, "a namespace that holds a deny policy stays Terminating while the binding refuses that policy's deletion")
        self.assertLess(message.index(binding_first), message.index("remove a namespace that is not on the deploy's allow list"))
        spec = module_spec(self.module)
        self.assertEqual({"type": "list", "elements": "str", "required": True}, spec["allowed_namespaces"])


def module_spec(module: ModuleType) -> dict[str, Any]:
    """The argument spec that the module's entry gives AnsibleModule."""
    with mock.patch("ansible.module_utils.basic.AnsibleModule") as constructor:
        constructor.return_value.params = {"namespaces": "", "policies": "", "airbyte_namespace": "airbyte", "bridge_address": BRIDGE, "ports": []}
        constructor.return_value.params |= {"operation": "check", "kubectl": [], "allowed_namespaces": []}
        module.main()
    return dict(constructor.call_args.kwargs["argument_spec"])


if __name__ == "__main__":
    unittest.main()

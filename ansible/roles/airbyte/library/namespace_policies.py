"""Ansible module: read the cluster's answers about the namespaces' network policies, whole, and check the policies after the deploy applied them.

Three operations share the declarations below. ``applied`` takes the answer of ``kubectl apply
--output json`` for the policy file (``applied``: the one policy alone, or the ``List`` of them) and the list of every policy read just before the apply
(``policies``), and says whether the apply changed a policy: one that the list did not show or that the server now holds with another identity or version. The
answer must name exactly the
policies of the file (Airbyte's own and the deny policy of each of ``other_namespaces``), each once. It fails with fixed text when an answer
is not whole. ``policies`` checks that list alone before the apply, so a read that exited 0 with another answer stops the deploy before any
write. Each policy of these two lists and of the apply's answer must carry its uid and resourceVersion, neither empty, and rules that the API accepts.
``check`` (the default) is the check below.

The host's rule on the k3s bridge address cannot tell namespaces apart, so the routes on that address (PostgreSQL's, AIStor's and the publisher proxy's) are
kept from every namespace other than Airbyte's by NetworkPolicy only. ``namespaces`` and ``policies`` are the answers of ``kubectl get namespaces --output
json`` and ``kubectl get networkpolicies --all-namespaces --output json``. The check passes only on a complete answer: the ``List`` that the client prints
(not the API's ``NamespaceList`` or ``NetworkPolicyList``), with no continue token and no count of items left, each item of the resource's kind and named by
Kubernetes' rule for it (a DNS-1123 label for a namespace, a DNS-1123 subdomain for a policy), each policy of the API's shape (a pod selector, its types a
list of ``Ingress`` and ``Egress``, and each egress rule, peer and port of the form that the API accepts), and a list of namespaces that holds Airbyte's (an
empty list names no namespace, so it is no proof) and every namespace that a policy names. Each answer is taken only when the whole of it fits its one
declaration (``REPLIES``, lead rule C11): exactly its fields, each of its type, no key twice and no error beside them. For each other namespace it checks
the effective set of its policies, as Kubernetes applies them with its defaults (types that are absent or empty are Ingress, and Egress when the policy has
egress rules; a port's protocol is TCP): a pod that an egress policy selects may send what the union of the egress rules of all such policies admits. So the
namespace needs its deny policy (``deny-postgres-bridge``) as an egress policy that selects every pod, and no egress rule of any of its policies may admit
TCP to the bridge address on one of the routes' ports: no rule without peers, no address block that holds the address (less its exceptions), and no port
list that holds a route port (a range that spans one, a named port, or none at all). A pod or namespace peer never matches the host's address.

A list can be older than the cluster, so a list that passes certifies nothing alone: each policy that it names in a namespace other than Airbyte's is then
read by its own name (``kubectl get networkpolicy <name> --namespace <namespace>``, within ``READ_SECONDS``), and that read must be a whole answer for that
policy with the identity (``uid``, never empty or absent) and the spec that the list showed. The deny policy must hold exactly the spec that
network_policies.yaml.j2 writes for it (``deny_spec``). A policy that is gone, that answers otherwise or that cannot be read is a finding.

The deploy's allow list (``allowed_namespaces``) is the list that the admission policy admits and that the deny policies are written for. A namespace
outside it was made before that policy, which refuses to make one, so it is a finding too, also when it holds a deny policy.

Any finding fails the module with fixed text that counts the namespaces and policies and holds no name or other text of the answers. The module uses only
the standard library and runs on the host's Python.
"""

from __future__ import annotations

import functools
import ipaddress
import re
from collections.abc import Callable, Iterator, Sequence
from typing import Any

from ansible.module_utils.kubernetes_values import canonical_network, strict_subnet
from ansible.module_utils.reply_schema import Boolean, Choice, Either, Integer, ListOf, Record, Table, Text, accepted_json

DENY_POLICY = "deny-postgres-bridge"
OWN_POLICY = "postgres-bridge"
# The limit of one read of a policy by its name, and the time after it before the read is killed.
READ_SECONDS = 20
KILL_SECONDS = 5
# Kubernetes' name rules (apimachinery validation): a namespace is a DNS-1123 label of at most 63 characters, a NetworkPolicy a DNS-1123 subdomain of at
# most 253 characters, whose parts have no length of their own.
PART = r"[a-z0-9](?:[-a-z0-9]*[a-z0-9])?"
NAMESPACE_NAME = re.compile(rf"(?=.{{1,63}}$){PART}", re.ASCII)
SUBDOMAIN_NAME = re.compile(rf"(?=.{{1,253}}$){PART}(?:\.{PART})*", re.ASCII)


# The replies of ``kubectl get namespaces`` and ``kubectl get networkpolicies``, as the API types of Kubernetes name their fields (apimachinery ObjectMeta and
# LabelSelector, core/v1 Namespace, networking.k8s.io/v1 NetworkPolicy). kubectl leaves out managedFields. A field is optional where the API leaves it out.
OWNER_REFERENCE = Record(
    required={"apiVersion": Text(), "kind": Text(), "name": Text(), "uid": Text()}, optional={"controller": Boolean(), "blockOwnerDeletion": Boolean()}
)
CONDITION = Record(required={"type": Text(), "status": Text()}, optional={"lastTransitionTime": Text(), "reason": Text(), "message": Text()})
METADATA_OPTIONAL: dict[str, Any] = {
    "uid": Text(),
    "resourceVersion": Text(),
    "creationTimestamp": Text(),
    "generation": Integer(),
    "generateName": Text(),
    "labels": Table(Text()),
    "annotations": Table(Text()),
    "ownerReferences": ListOf(OWNER_REFERENCE),
    "finalizers": ListOf(Text()),
    "deletionTimestamp": Text(),
    "deletionGracePeriodSeconds": Integer(),
    "selfLink": Text(),
}
SELECTOR = Record(
    optional={
        "matchLabels": Table(Text()),
        "matchExpressions": ListOf(
            Record(required={"key": Text(), "operator": Choice(("In", "NotIn", "Exists", "DoesNotExist"))}, optional={"values": ListOf(Text())})
        ),
    }
)
PEER = Record(
    optional={
        "ipBlock": Record(required={"cidr": Text()}, optional={"except": ListOf(Text())}),
        "podSelector": SELECTOR,
        "namespaceSelector": SELECTOR,
    }
)
PORT = Record(
    optional={
        "protocol": Choice(("TCP", "UDP", "SCTP")),
        "port": Either((Integer(minimum=1, maximum=65535), Text(nonempty=True))),
        "endPort": Integer(minimum=1, maximum=65535),
    }
)
SPEC = Record(
    required={"podSelector": SELECTOR},
    optional={
        "policyTypes": ListOf(Choice(("Ingress", "Egress"))),
        "egress": ListOf(Record(optional={"to": ListOf(PEER), "ports": ListOf(PORT)})),
        "ingress": ListOf(Record(optional={"from": ListOf(PEER), "ports": ListOf(PORT)})),
    },
)
NAMESPACE_ITEM = Record(
    required={"apiVersion": Choice(("v1",)), "kind": Choice(("Namespace",)), "metadata": Record(required={"name": Text()}, optional=METADATA_OPTIONAL)},
    optional={
        "spec": Record(optional={"finalizers": ListOf(Text())}),
        "status": Record(optional={"phase": Choice(("Active", "Terminating")), "conditions": ListOf(CONDITION)}),
    },
)
POLICY_ITEM = Record(
    required={
        "apiVersion": Choice(("networking.k8s.io/v1",)),
        "kind": Choice(("NetworkPolicy",)),
        "metadata": Record(required={"name": Text(), "namespace": Text()}, optional=METADATA_OPTIONAL),
        "spec": SPEC,
    },
    optional={"status": Record(optional={"conditions": ListOf(CONDITION)})},
)


def list_of(item: Record) -> Record:
    """The ``List`` that kubectl prints for the items, whole: no continue token and no count of items left."""
    metadata = Record(optional={"resourceVersion": Text(), "continue": Choice(("",)), "remainingItemCount": Integer(minimum=0, maximum=0)})
    return Record(required={"apiVersion": Choice(("v1",)), "kind": Choice(("List",)), "metadata": metadata, "items": ListOf(item)})


REPLIES: dict[str, Any] = {
    "kubernetes.namespaces": list_of(NAMESPACE_ITEM),
    "kubernetes.network_policies": list_of(POLICY_ITEM),
    "kubernetes.network_policy": POLICY_ITEM,
    # kubectl apply --output json prints the one applied object alone and more than one as a List (kubectl/pkg/cmd/apply/apply.go, printObjects).
    "kubernetes.applied_policies": Either((list_of(POLICY_ITEM), POLICY_ITEM)),
}


def parser[Parsed](function: Callable[..., Parsed]) -> Callable[..., Parsed | None]:
    """The decorator of every parser of a reply (``parse_*``): any error of a parse is an answer that is not whole (None), with none of its text."""

    @functools.wraps(function)
    def parse(*arguments: Any, **keywords: Any) -> Parsed | None:
        try:
            return function(*arguments, **keywords)
        except Exception:
            return None

    return parse


def named(item: dict[str, Any], *fields: tuple[str, re.Pattern[str]]) -> tuple[str, ...] | None:
    """The metadata fields of an item, when each is a name of the form that Kubernetes allows for it."""
    names = tuple(str(item["metadata"][field]) for field, form in fields if form.fullmatch(item["metadata"][field]))
    return names if len(names) == len(fields) else None


def selector_valid(selector: dict[str, Any]) -> bool:
    """The API requires values for In and NotIn and refuses them for Exists and DoesNotExist (apimachinery, LabelSelectorRequirement validation)."""
    return all(bool(item.get("values")) == (item["operator"] in ("In", "NotIn")) for item in selector.get("matchExpressions", []))


def block_valid(block: dict[str, Any]) -> bool:
    """An address block as the API accepts one (networking validation of IPBlock), by the shared value forms: a canonical range with no zone, and each
    exception a canonical range with no zone that is a strict subnet of it in the same address family."""
    whole = canonical_network(block["cidr"])
    if whole is None:
        return False
    parts = [canonical_network(text) for text in block.get("except", [])]
    return all(part is not None and strict_subnet(part, whole) for part in parts)


def peer_valid(peer: dict[str, Any]) -> bool:
    """A peer is an address block of a range and its exceptions, or a pod or namespace selector (or both), as the API accepts one."""
    block = peer.get("ipBlock")
    if block is not None:
        return set(peer) == {"ipBlock"} and block_valid(block)
    return bool(peer) and all(selector_valid(selector) for selector in peer.values())


def port_valid(entry: dict[str, Any]) -> bool:
    """An end port comes only after a port number that it is not below."""
    port, end = entry.get("port"), entry.get("endPort")
    return end is None or (type(port) is int and port <= end)


def spec_valid(spec: dict[str, Any]) -> bool:
    """What the API's validation adds to the shape of a policy's spec."""
    rules = [*spec.get("egress", []), *spec.get("ingress", [])]
    peers = [peer for rule in rules for peer in [*rule.get("to", []), *rule.get("from", [])]]
    ports = [entry for rule in rules for entry in rule.get("ports", [])]
    return selector_valid(spec["podSelector"]) and all(peer_valid(peer) for peer in peers) and all(port_valid(entry) for entry in ports)


@parser
def parse_namespaces(text: str, own: str) -> list[str]:
    """The names of the namespaces of a whole answer that holds Airbyte's own, each of Kubernetes' form and none twice: a cluster holds one namespace of
    a name, so a list that names one twice says two things."""
    names = [named(item, ("name", NAMESPACE_NAME)) for item in accepted_json(REPLIES["kubernetes.namespaces"], text)["items"]]
    if None in names or (own,) not in names or len(set(names)) != len(names):
        raise ValueError("not a whole list of namespaces")
    return [name[0] for name in names if name is not None]


@parser
def parse_policies(text: str) -> dict[str, list[tuple[str, dict[str, Any], str | None]]]:
    """The policies of a whole answer by namespace, each with its name, spec and uid. Kubernetes holds one policy of a name in a namespace, so a list that
    names one twice says two things."""
    found: dict[str, list[tuple[str, dict[str, Any], str | None]]] = {}
    seen: set[tuple[str, ...]] = set()
    for item in accepted_json(REPLIES["kubernetes.network_policies"], text)["items"]:
        key = named(item, ("namespace", NAMESPACE_NAME), ("name", SUBDOMAIN_NAME))
        if key is None or key in seen or not spec_valid(item["spec"]):
            raise ValueError("not a whole list of policies")
        seen.add(key)
        found.setdefault(key[0], []).append((key[1], item["spec"], item["metadata"].get("uid")))
    return found


@parser
def parse_policy(text: str, namespace: str, name: str) -> tuple[str, dict[str, Any]]:
    """The uid and spec of a whole answer that is the one policy that was asked for."""
    item = accepted_json(REPLIES["kubernetes.network_policy"], text)
    metadata = item["metadata"]
    if (metadata["namespace"], metadata["name"]) != (namespace, name):
        raise ValueError("another policy")
    return metadata["uid"], item["spec"]


@parser
def parse_versions(text: str, kind: str) -> dict[tuple[str, str], tuple[str, str]]:
    """The identity and version (uid and resourceVersion) of each policy of a whole answer of ``kind`` by its namespace and name, each policy once, each
    with both, neither empty, and with rules that the API accepts."""
    document = accepted_json(REPLIES[kind], text)
    found: dict[tuple[str, str], tuple[str, str]] = {}
    for item in document["items"] if document["kind"] == "List" else [document]:
        key = named(item, ("namespace", NAMESPACE_NAME), ("name", SUBDOMAIN_NAME))
        identity = (item["metadata"].get("uid", ""), item["metadata"].get("resourceVersion", ""))
        if key is None or key in found or not all(identity) or not spec_valid(item["spec"]):
            raise ValueError("not a whole list of policies")
        found[(key[0], key[1])] = identity
    return found


def applied_change(policies: str, applied: str, own: str, others: Sequence[str]) -> bool | None:
    """Whether the apply's whole answer shows a policy that the list read before it did not show with the same identity and version; None when either answer
    is not whole, or the answer is not exactly the file's policies, each with its identity and version."""
    before = parse_versions(policies, "kubernetes.network_policies")
    after = parse_versions(applied, "kubernetes.applied_policies")
    if before is None or after is None:
        return None
    if set(after) != {(own, OWN_POLICY), *((namespace, DENY_POLICY) for namespace in others)}:
        return None
    return any(before.get(key) != held for key, held in after.items())


def read_policy(run: Callable[[list[str]], tuple[int, str, str]], kubectl: Sequence[str], namespace: str, name: str) -> tuple[str, dict[str, Any]] | None:
    """The uid and spec of the policy as a read by its name answers now, or None when the read failed or its answer is not that whole policy."""
    arguments = ["timeout", f"--kill-after={KILL_SECONDS}s", f"{READ_SECONDS}s", *kubectl, "get", "networkpolicy", name]
    code, output, _ = run([*arguments, "--namespace", namespace, "--output", "json", f"--request-timeout={READ_SECONDS}s"])
    return parse_policy(output, namespace, name) if code == 0 else None


def deny_spec(bridge: str) -> dict[str, Any]:
    """The spec of the deny policy as network_policies.yaml.j2 writes it, which the API keeps as written: it has no field that the API fills in."""
    rule = {"to": [{"ipBlock": {"cidr": "0.0.0.0/0", "except": [f"{bridge}/32"]}}]}
    return {"podSelector": {}, "policyTypes": ["Egress"], "egress": [rule]}


def policy_types(spec: dict[str, Any]) -> list[str]:
    """The types of a policy: the given list, or, when it is absent or empty, what Kubernetes defaults to (Ingress, and Egress when the policy has
    egress rules)."""
    given = spec.get("policyTypes")
    if given:
        return [str(item) for item in given]
    return ["Ingress", *(["Egress"] if spec.get("egress") else [])]


def block_holds(peer: dict[str, Any], address: ipaddress.IPv4Address) -> bool:
    """Whether a peer admits the address: an address block that holds it and does not except it. A pod or namespace peer is a pod and never the host."""
    block = peer.get("ipBlock")
    if block is None:
        return False
    if address not in ipaddress.ip_network(block["cidr"], strict=False):
        return False
    return not any(address in ipaddress.ip_network(item, strict=False) for item in block.get("except") or [])


def port_holds(entry: dict[str, Any], ports: Sequence[int]) -> bool:
    """Whether a port entry admits TCP to one of the ports. A named port or no port at all admits it."""
    if entry.get("protocol", "TCP") != "TCP":
        return False
    port, end = entry.get("port"), entry.get("endPort")
    if type(port) is not int:
        return True
    return any(port <= wanted <= (end if end is not None else port) for wanted in ports)


def rule_admits(rule: dict[str, Any], address: ipaddress.IPv4Address, ports: Sequence[int]) -> bool:
    """Whether one egress rule admits TCP to the address on one of the ports. A rule without peers admits every address, one without ports every port."""
    peers, entries = rule.get("to") or [], rule.get("ports") or []
    reaches = not peers or any(block_holds(peer, address) for peer in peers)
    return reaches and (not entries or any(port_holds(entry, ports) for entry in entries))


def admitting(spec: dict[str, Any], address: ipaddress.IPv4Address, ports: Sequence[int]) -> bool:
    """Whether a policy's egress admits the address: an egress policy one of whose rules does."""
    return "Egress" in policy_types(spec) and any(rule_admits(rule, address, ports) for rule in spec.get("egress") or [])


def isolates_all(spec: dict[str, Any]) -> bool:
    """Whether a policy makes every pod of its namespace egress-isolated: it selects every pod and is an egress policy."""
    return spec.get("podSelector") == {} and "Egress" in policy_types(spec)


def unconfirmed(found: dict[str, list[tuple[str, dict[str, Any], str | None]]], others: Sequence[str], bridge: str, read: Callable[[str, str], Any]) -> int:
    """How many listed policies of the other namespaces do not read back by their name with the uid and spec that the list showed; a policy that the list
    shows with an empty uid or none, which names no object, and a deny policy that does not hold the deploy's own spec count too."""
    count = 0
    for namespace in others:
        for name, spec, uid in found.get(namespace, []):
            expected = deny_spec(bridge) if name == DENY_POLICY else spec
            count += not uid or spec != expected or read(namespace, name) != (uid, spec)
    return count


def problems(
    namespaces: str, policies: str, own: str, bridge: str, ports: Sequence[int], read: Callable[[str, str], Any], allowed: Sequence[str]
) -> Iterator[str]:
    """What the check finds, each as one fixed sentence that counts namespaces or policies and holds no text of the answers. ``read`` gives a policy's uid
    and spec by its namespace and name (``read_policy``); it is called only for a list that passes. ``allowed`` is the deploy's allow list."""
    incomplete = "the cluster's answer for its namespaces is not a complete list that holds Airbyte's namespace"
    names = parse_namespaces(namespaces, own)
    if names is None:
        yield incomplete
        return
    found = parse_policies(policies)
    if found is None:
        yield "the cluster's answer for its network policies is not a complete list"
        return
    # A namespace that holds a policy exists: a namespace list that leaves it out is no complete list, and the namespace would go unchecked.
    if not set(found) <= set(names):
        yield incomplete
        return
    outside = len(set(names) - set(allowed))
    if outside:
        yield f"{counted(outside, 'namespace')} {'is' if outside == 1 else 'are'} not on the deploy's allow list"
    address = ipaddress.IPv4Address(bridge)
    unguarded, opened = 0, []
    others = sorted(set(names) - {own})
    for namespace in others:
        held = found.get(namespace, [])
        unguarded += not any(name == DENY_POLICY and isolates_all(spec) for name, spec, _ in held)
        opened.append(sum(admitting(spec, address, ports) for _, spec, _ in held))
    if unguarded:
        yield f"{counted(unguarded, 'namespace')} {'has' if unguarded == 1 else 'have'} no deny policy that isolates every pod's egress"
    if sum(opened):
        policies_open, namespaces_open = sum(opened), sum(1 for count in opened if count)
        verb = "admits" if policies_open == 1 else "admit"
        yield f"in {counted(namespaces_open, 'namespace')}, {counted(policies_open, 'policy')} {verb} the k3s bridge address on a route's port"
    if outside or unguarded or sum(opened):
        return
    missing = unconfirmed(found, others, bridge, read)
    if missing:
        yield f"{counted(missing, 'listed policy')} {'was' if missing == 1 else 'were'} not confirmed by a read by name"


def counted(number: int, noun: str) -> str:
    plural = noun[:-1] + "ies" if noun.endswith("y") else noun + "s"
    return f"{number} {noun if number == 1 else plural}"


BEFORE_REFUSED = (
    "the cluster's answer for its network policies before the apply is not a complete list, so no network policy is applied. Run the read on the host"
)
APPLY_REFUSED = (
    "the cluster's answer to the apply of the network policies is not the whole list of the policies that were written, so the routes on the k3s bridge "
    "address may not be kept from other namespaces. Run the apply on the host"
)


def main() -> None:
    from ansible.module_utils.basic import AnsibleModule

    module = AnsibleModule(
        argument_spec={
            "operation": {"type": "str", "default": "check", "choices": ["check", "policies", "applied"]},
            "namespaces": {"type": "str", "no_log": True},
            "policies": {"type": "str", "no_log": True},
            "applied": {"type": "str", "no_log": True},
            "airbyte_namespace": {"type": "str", "required": True},
            "other_namespaces": {"type": "list", "elements": "str"},
            "bridge_address": {"type": "str"},
            "ports": {"type": "list", "elements": "int"},
            "kubectl": {"type": "list", "elements": "str", "default": ["k3s", "kubectl"]},
            "allowed_namespaces": {"type": "list", "elements": "str", "required": True},
        },
        required_if=[
            ("operation", "check", ("namespaces", "policies", "bridge_address", "ports")),
            ("operation", "policies", ("policies",)),
            ("operation", "applied", ("policies", "applied", "other_namespaces")),
        ],
        supports_check_mode=True,
    )
    params = module.params
    if params["operation"] == "policies":
        if parse_versions(params["policies"], "kubernetes.network_policies") is None:
            module.fail_json(msg=BEFORE_REFUSED)
        module.exit_json(changed=False)
        return
    if params["operation"] == "applied":
        changed = applied_change(params["policies"], params["applied"], params["airbyte_namespace"], params["other_namespaces"])
        if changed is None:
            module.fail_json(msg=APPLY_REFUSED)
        module.exit_json(changed=changed)
        return
    read = functools.partial(read_policy, module.run_command, params["kubectl"])
    arguments = (params["namespaces"], params["policies"], params["airbyte_namespace"], params["bridge_address"], params["ports"])
    found = list(problems(*arguments, read, params["allowed_namespaces"]))
    if found:
        module.fail_json(
            msg=f"the routes on the k3s bridge address are not kept from every other namespace: {'; '.join(found)}. To fix it, first remove the binding of "
            "the namespace admission policy (sudo k3s kubectl delete validatingadmissionpolicybinding namespace-admission), then remove a namespace that is "
            "not on the deploy's allow list and a policy that admits the address, then run the deploy again, which writes the deny policy for every namespace "
            "of the list and applies the binding again"
        )
    module.exit_json(changed=False)


if __name__ == "__main__":
    main()

"""Genuine proofs of the gate for tests that stand in for a runner's write or merge.

Only ``tests/fast/proven_gate.py`` makes a proof, so a test that replaces a runner's job or merge takes one that the gate issued: each helper here runs
the gate's own entry points on a stand-in Nessie of its own, for the test's registry. The stand-in's hashes are not those of any other Nessie.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from tests.fast import proven_gate, run_registry
from tests.fast.host_nessie_stand_in import HostNessie


def namespace(name: str) -> dict[str, Any]:
    return {"type": "PUT", "key": {"elements": [name]}, "content": {"type": "NAMESPACE", "elements": [name]}}


def owned_branch(registry: run_registry.Registry, name: str, document: Mapping[str, Any] | None = None) -> proven_gate.Proven:
    """The run's branch ``name`` (which holds the run's token), owned with ``document`` at the head that the gate read after one commit on it."""
    nessie = HostNessie()
    nessie.commit("main", nessie.head("main"), "seed", [namespace("seed")])
    nessie.create_branch(name, "main")
    nessie.commit(name, nessie.head(name), "write", [namespace(name)])
    claim = proven_gate.Proven(proven_gate.State.CLAIMED, name, nessie.head(name), dict(document or {}))
    return proven_gate.settle_creation(nessie, registry, registry.add("branch", name), claim, 0)


def confirmed_merge(registry: run_registry.Registry, name: str, target: str = "main") -> proven_gate.Confirmed:
    """A merge of the run's branch ``name`` into ``target`` (main by default) that the gate confirmed."""
    nessie = HostNessie()
    nessie.commit("main", nessie.head("main"), "seed", [namespace("seed")])
    if target != "main":
        nessie.create_branch(target, "main")
    nessie.create_branch(name, "main")
    nessie.commit(name, nessie.head(name), "write", [namespace(name)])
    claim = proven_gate.Proven(proven_gate.State.CLAIMED, name, nessie.head(name))
    source = proven_gate.settle_creation(nessie, registry, registry.add("branch", name), claim, 0)
    merged = proven_gate.merge(nessie, registry, source, target, "merge", failed=list)
    if not isinstance(merged, proven_gate.Confirmed):
        raise RuntimeError("the stand-in Nessie did not confirm the merge")
    return merged

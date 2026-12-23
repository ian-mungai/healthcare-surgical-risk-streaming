"""The script that deletes Airbyte's ended job pods on the host, and a ``kubectl`` for it over the stand-in cluster of the group commands' tests."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from scripts.project_config import ROOT
from tests.fast.test_groups_k3s import Cluster

SCRIPT = ROOT / "ansible" / "roles" / "airbyte" / "files" / "delete_ended_job_pods.py"
Kubectl = Callable[[list[str], "str | None", float], "tuple[int | None, str]"]


def load_script(source: str | None = None, path: Path = SCRIPT) -> dict[str, Any]:
    """The names of the script, from its file or from the text that a caller sent to the host's interpreter."""
    names: dict[str, Any] = {"__name__": "delete_ended_job_pods"}
    exec(compile(path.read_text() if source is None else source, str(path), "exec"), names)  # noqa: S102 - the tracked script of this repository
    return names


def kubectl_over(cluster: Cluster, faults: set[str] | None = None) -> Kubectl:
    """``kubectl get --raw`` and ``kubectl delete --raw ... --filename -`` over the stand-in cluster: exit 0 with the answer, or exit 1 and nothing."""
    switched = faults if faults is not None else set()

    def run(arguments: list[str], stdin: str | None, timeout: float) -> tuple[int | None, str]:
        if arguments[:2] == ["get", "--raw"] and len(arguments) == 3 and stdin is None:
            status, answer = cluster.request("GET", arguments[2])
            if "job_pod_listing_garbled" in switched:
                return 0, "no listing\n"
            return (0, json.dumps(answer)) if status == 200 else (1, "")
        if arguments[:2] == ["delete", "--raw"] and arguments[3:] == ["--filename", "-"] and stdin is not None:
            status, _ = cluster.request("DELETE", arguments[2], json.loads(stdin))
            return (0 if status == 200 else 1), ""
        raise AssertionError(f"a kubectl command that the script must not send: {arguments[:2]}")

    return run

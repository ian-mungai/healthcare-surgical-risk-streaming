"""Wait for Airbyte's job pods to end and delete them, each only as it was listed. It runs on the host as root, with the host's Python and the standard
library only.

Airbyte 2.5.0 writes its storage key pair and its database password into the specs of its job pods as plain environment values (owner, Nov 26 2026: "A").
The deploy places and runs this file at its start, as soon as the k3s node is ready, and after the connection step (``tasks/job_pods.yml``). The ingestion host
runner sends it to the host's interpreter on standard input once its preflight verified the target, and again in its cleanup. It selects the label and the
phases of ``scripts.stack.groups_k3s``, which deletes the same pods through the API for the group commands.

``kubectl delete --selector`` lists the pods and then deletes each by its name, so a pod that took a listed name in between, a waiting or a running one, would
go too. Here every deletion is ``kubectl delete --raw`` with ``DeleteOptions`` whose preconditions are the UID and the resource version that were listed: the
API deletes that version of that object only, and answers a conflict otherwise. The script then lists again. A pod that it could not delete and that is listed
again with the same UID and resource version was refused; a changed or replaced one is judged as it is now. A running or waiting job pod can still end, and
holds the values until it does, so it is waited for and never deleted. Success means that a listing that came within the deadline shows no job pod at all: a
pod that still runs or waits at the deadline is a failure. One deadline of ``--seconds`` bounds every command and every wait, and the last listing.

A listing holds the pods' specifications, and a stream of ``kubectl`` can repeat what the server sent, so both streams are captured here and no byte of them
is printed. The one printed line holds a fixed result word, a count, phases from a fixed list and an exit status of ``kubectl`` (or ``timeout``).
Exit status: 0 done, 3 the listing failed, 4 a deletion was refused, 5 job pods were still there at the deadline or no listing within it showed that none is
left, 6 an unexpected error; 2 is wrong usage.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Callable
from typing import NoReturn
from urllib.parse import urlencode

LABEL = ("airbyte", "job-pod")
FINISHED = ("Succeeded", "Failed")
PHASES = ("Pending", "Running", "Succeeded", "Failed", "Unknown")
POLL_SECONDS = 3
EXIT_STATUS = {"done": 0, "listing_failed": 3, "deletion_refused": 4, "still_there": 5, "error": 6}
NAMESPACE = re.compile(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?")
POD_NAME = re.compile(r"[a-z0-9]([-a-z0-9.]*[a-z0-9])?")
# A call of kubectl: its arguments, its standard input and its time limit. The answer is the exit status (None at the time limit) and the standard output.
Kubectl = Callable[[list[str], "str | None", float], "tuple[int | None, str]"]
# A pod as it was listed: its name, its UID, its resource version and its phase.
Pod = tuple[str, str, str, str]


def run_kubectl(arguments: list[str], stdin: str | None, timeout: float) -> tuple[int | None, str]:
    try:
        done = subprocess.run(  # noqa: S603 - a fixed program with arguments that this file builds
            ["k3s", "kubectl", *arguments],  # noqa: S607 - k3s is found on root's PATH, as in the role's other commands
            input=stdin if stdin is not None else "",
            capture_output=True,
            text=True,
            errors="replace",
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return None, ""
    return done.returncode, done.stdout


def listed_job_pods(text: str) -> list[Pod] | None:
    """The job pods of a ``PodList``, or None when the text is not one: its ``items`` are a list that holds a name, a UID and a resource version for each."""
    key, value = LABEL
    found: list[Pod] = []
    try:
        items = json.loads(text)["items"]
        if not isinstance(items, list):
            return None
        for item in items:
            metadata = item["metadata"]
            if metadata.get("labels", {}).get(key) != value:
                continue
            name, uid, version = metadata["name"], metadata["uid"], metadata["resourceVersion"]
            if not (POD_NAME.fullmatch(name) and isinstance(uid, str) and uid and isinstance(version, str) and version):
                return None
            phase = item.get("status", {}).get("phase", "")
            found.append((name, uid, version, phase if phase in PHASES else "Unknown"))
    except (ValueError, KeyError, TypeError, AttributeError):
        return None
    return sorted(found)


def delete_ended(
    namespace: str, seconds: float, kubectl: Kubectl, clock: Callable[[], float], sleep: Callable[[float], None], deleted: set[str]
) -> tuple[str, str, str]:
    """Delete each job pod that ended and wait for the others, until a listing within the deadline shows no job pod. Returns the result word, what is left by
    phase and the status of the command that decided."""
    pods_path = f"/api/v1/namespaces/{namespace}/pods"
    listing = f"{pods_path}?{urlencode({'labelSelector': '='.join(LABEL)})}"
    ends = clock() + seconds
    failed: dict[tuple[str, str, str], int | None] = {}
    left = "unknown"
    while True:
        remaining = ends - clock()
        if remaining <= 0:
            return "still_there", left, "none"
        status, output = kubectl(["get", "--raw", listing], None, remaining)
        pods = listed_job_pods(output) if status == 0 else None
        if pods is None:
            return "listing_failed", "unknown", "timeout" if status is None else str(status)
        if not pods:
            # A listing that came after the deadline proves nothing.
            return ("done", "none", "none") if ends - clock() > 0 else ("still_there", "unknown", "none")
        counts = Counter(pod[3] for pod in pods)
        left = ",".join(f"{phase}:{counts[phase]}" for phase in PHASES if counts[phase])
        if failed:
            for name, uid, version, _ in pods:
                if (name, uid, version) in failed:
                    status = failed[(name, uid, version)]
                    return "deletion_refused", left, "timeout" if status is None else str(status)
            # Each pod whose deletion failed has changed or is gone: a conflict. Wait, so that a pod that keeps changing is not asked for without a pause.
            failed = {}
            sleep(max(min(POLL_SECONDS, ends - clock()), 0))
            continue
        for name, uid, version, phase in pods:
            remaining = ends - clock()
            if phase not in FINISHED or remaining <= 0:
                continue
            options = {"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": uid, "resourceVersion": version}}
            status, _ = kubectl(["delete", "--raw", f"{pods_path}/{name}", "--filename", "-"], json.dumps(options), remaining)
            if status == 0:
                deleted.add(uid)
            else:
                failed[(name, uid, version)] = status
        # A failed deletion is judged at once by a new listing: a conflict or a pod that is gone is no refusal.
        if not failed:
            sleep(max(min(POLL_SECONDS, ends - clock()), 0))


class QuietParser(argparse.ArgumentParser):
    """An argument parser whose only error output is the word ``usage``. It runs alone on the host, so it holds its own copy."""

    def error(self, message: str) -> NoReturn:
        sys.stderr.write("usage\n")
        raise SystemExit(2)


def main(
    argv: list[str] | None = None,
    *,
    kubectl: Kubectl = run_kubectl,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    parser = QuietParser(description="Wait for Airbyte's job pods to end and delete them.")
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--seconds", required=True, type=float, help="the one deadline of every command and wait")
    arguments = parser.parse_args(argv)
    if not NAMESPACE.fullmatch(arguments.namespace) or not 0 < arguments.seconds < float("inf"):
        parser.error("usage")
    deleted: set[str] = set()
    try:
        result, left, status = delete_ended(arguments.namespace, arguments.seconds, kubectl, clock, sleep, deleted)
    except Exception:  # noqa: BLE001 - an error's text can hold what a stream held, so only the fixed word is printed
        result, left, status = "error", "unknown", "none"
    sys.stdout.write(f"job pods: result={result} deleted={len(deleted)} left={left} kubectl={status}\n")
    return EXIT_STATUS[result]


if __name__ == "__main__":
    sys.exit(main())

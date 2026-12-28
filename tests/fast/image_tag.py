"""The one way in which an end-to-end runner builds an image tag, shared by the runners in ``tests/e2e``, and the operator's command that removes the
tags.

A runner builds its image tag through ``built_image``: one counted launch of the run registry's launch ledger (``admitted_launch.launch``), the one
record that every later step of the run reads. The tag is unique to its run (its name holds the run's token), is registered and read free before the
build, marked free before the build is sent, and the build's end is written to the ledger when its processes are confirmed gone (``admitted_launch``
failure modes 24 and 25: the read of the free check is a process of the launch too). A build whose client a signal ended (a negative exit code) is a
lost build, whatever number the runner's command gives back.

Owner decision B (Dec 15 2026): a run removes no image tag, on a pass, a failure, a deadline or a stop. The tag stays, named in the run's kept
``registry.jsonl``, and the run's record says so in one fixed line (``run_minimal.IMAGE_TAGS_KEPT_BY_DESIGN``). A tag of the name that was there
before the build is not the run's: the build is refused, nothing is sent, the record says "refused, not launched" (``REFUSED_FLAG``) and the tag
stays. The operator removes the tags of finished runs with ``python -m tests.fast.image_tag prune --registry <path to a registry.jsonl> [--registry
...]`` (``tests.fast.image_prune``), which no runner, teardown or test calls.
"""

from __future__ import annotations

import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TextIO

from scripts.ingestion.closed import QuietParser
from tests.e2e.run_record import Record
from tests.fast import admitted_launch, image_prune, proven_gate, run_minimal, run_registry

# What ``built_image`` answers for a build that was refused and never sent: no exit code, because no build ran. The refusal is the one observation of it.
NOT_LAUNCHED = None
REFUSED_CASE = "the image tag of the build"
# The flag of a launch that sent nothing (``admitted_launch.REFUSED``), written out here as a text of this module's own: a runner that records the refusal lists
# this file among the sources of its record, and a minimal record holds only texts of its sources (round 8, finding 7).
REFUSED_FLAG = "refused, not launched"
REFUSED_EXPECTED = "the image tag reads free before the build is sent"


def built_image(
    registry: run_registry.Registry, image: str, build: Callable[[run_registry.Entry], int], read: run_registry.Reader, record: Record | None = None
) -> int | None:
    """Register the image tag ``image`` and build it as one launch of the one launch path (``admitted_launch.launch``): the tag reads free through ``read``
    before anything is sent, the free mark and the launch line are written before ``build`` runs, and the build's end is written to the launch ledger.
    Returns the exit code of ``build``, which gets the entry; a code below 0 (a client that a signal ended) ends the launch as lost. A build that is refused
    because the name is taken, because no read showed it free or because a read of it may still run sends nothing, adds the observation "refused, not
    launched" to ``record`` (when the runner gives it) and answers ``NOT_LAUNCHED`` (None), not an exit code: a caller records no exit code of a build that
    never ran, and the refusal stays the one observation (round 6, finding 4). A timeout or a stop that ends the build is raised after the launch's end
    is written, or left unwritten when a process of the build may still run (``admitted_launch.counted``). The run never removes the tag."""
    entry = registry.add("image", image)
    try:
        return admitted_launch.launch(registry, read, [entry], lambda: build(entry))
    except admitted_launch.NameTaken:
        if record is not None:
            run_minimal.check(record, REFUSED_CASE, "setup", REFUSED_EXPECTED, False, flags={REFUSED_FLAG: True})
        return NOT_LAUNCHED


def proven_image(
    registry: run_registry.Registry, image: str, words: Sequence[str], *, timeout: float, read_seconds: float, record: Record
) -> proven_gate.Engine | None:
    """``built_image`` for a gated run: the build is ``docker <words>`` through the gate (``proven_gate.engine``), as one launch of the launch ledger, under
    a tag that a read within ``read_seconds`` showed free. Gives back the gate's proof of the build, whatever its exit, or None for a build that was refused
    and not sent, which ``record`` says. A lost client (an exit below 0) ends the launch as lost, as for any build."""
    proofs: list[proven_gate.Engine] = []

    def build(_: run_registry.Entry) -> int:
        proofs.append(proven_gate.engine(registry, words, timeout=timeout))
        return proofs[0].code

    code = built_image(registry, image, build, run_registry.local_reader(read_seconds), record)
    return None if code is None else proofs[0]


def main(argv: Sequence[str] | None = None, read: run_registry.Reader | None = None, out: TextIO | None = None) -> int:
    """The operator's command: ``prune --registry <registry.jsonl> [--registry ...]`` removes the image tags that those registry files list
    (``image_prune.prune_images``) and gives 0 only when none of them is left. ``read`` and ``out`` are the Docker reader and the console, for a test."""
    parser = QuietParser(prog="python -m tests.fast.image_tag", description="Remove the image tags that runs kept.")
    commands = parser.add_subparsers(dest="command", required=True)
    prune = commands.add_parser("prune", help="remove the image tags that the given registry files list as their run's")
    prune.add_argument("--registry", action="append", required=True, type=Path, help="the registry.jsonl of a finished run (repeat for several)")
    arguments = parser.parse_args(argv)
    return image_prune.prune_images(arguments.registry, read or run_registry.local_reader(image_prune.COMMAND_SECONDS), out or sys.stdout)


if __name__ == "__main__":
    sys.exit(main())

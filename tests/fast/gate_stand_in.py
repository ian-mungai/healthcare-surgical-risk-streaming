"""The Docker step gate's part in runner tests whose commands are stood in (``tests.fast.docker_gate``).

The gate starts each Docker command as ``docker --host <the record's endpoint> <words>`` through the runner's own launcher (``run_command`` of the runner's
module, looked up at each call), so a stand-in of that launcher still answers every command of the runner. ``bare`` gives a stand-in written for a runner's
words the words after the gate's own daemon option: the option is the gate's (rule G1) and ``tests.fast.test_docker_gate`` proves it, so a runner test checks
the runner's words alone. A command under ``sudo`` keeps its words: ``sudo -n docker --host <endpoint>`` was the round 6 form too.
"""

from __future__ import annotations

import tempfile
from collections.abc import Callable, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from tests.fast import admitted_launch, docker_gate, run_registry

# The folders of the run records that ``record`` made, each removed when this process ends.
FOLDERS: list[tempfile.TemporaryDirectory[str]] = []


def bare_words(program: str, arguments: Sequence[str]) -> list[str]:
    """The words of a launch of ``program`` after the gate's own daemon option of a plain Docker command."""
    words = list(arguments)
    if program == "docker" and words[:1] == ["--host"] and len(words) >= 2:
        return words[2:]
    return words


def bare(stand_in: Callable[..., Any]) -> Callable[..., Any]:
    """``stand_in``, a stand-in of a runner's launcher, called with the words of each command after the gate's own daemon option (``bare_words``)."""

    def call(program: str, arguments: Sequence[str], *rest: Any, **options: Any) -> Any:
        return stand_in(program, bare_words(program, arguments), *rest, **options)

    return call


def with_images(stand_in: Callable[..., Any]) -> Callable[..., Any]:
    """``stand_in``, a stand-in of a runner's launcher, on a machine that holds every image: a read of an image's ID answers with one ID."""

    def call(program: str, arguments: Sequence[str], *rest: Any, **options: Any) -> Any:
        if program == "docker" and list(arguments[:4]) == ["image", "inspect", "--format", "{{.Id}}"]:
            return SimpleNamespace(returncode=0, stdout="sha256:" + "e" * 64 + "\n", stderr="")
        return stand_in(program, arguments, *rest, **options)

    return call


def through_the_gate(stand_in: Callable[..., Any]) -> Callable[..., Any]:
    """``stand_in``, a stand-in of a runner's own call of its Docker step gate (a stack's ``docker``), whose process start, as the stand-in makes one through
    the project's launcher (``launch_stand_in.launched``), counts as the gate's own start, as the gate's launcher marks it (``docker_gate.STARTING``)."""

    def call(*arguments: Any, **options: Any) -> Any:
        docker_gate.STARTING.depth = getattr(docker_gate.STARTING, "depth", 0) + 1
        try:
            return stand_in(*arguments, **options)
        finally:
            docker_gate.STARTING.depth -= 1

    return call


def by_the_gate_alone(stand_in: Callable[..., Any]) -> Callable[..., Any]:
    """``stand_in``, a stand-in of a runner's own launcher, which only the Docker step gate may call: a start of the runner's own beside it is an error."""

    def call(*arguments: Any, **options: Any) -> Any:
        if not docker_gate.gate_starting():
            raise AssertionError("a runner started a process beside the gate")
        return stand_in(*arguments, **options)

    return call


# The run token of such a record: a synthetic one.
RUN = "0a1b2c3d"


def record(run: str = RUN) -> run_registry.Registry:
    """A run record of its own, in a folder of its own, for a runner's target that a test builds by hand: the gate of the target takes it (rule G1)."""
    folder = tempfile.TemporaryDirectory(prefix="gate_record_")
    FOLDERS.append(folder)
    return run_registry.Registry(Path(folder.name), run)


def launched_container(registry: run_registry.Registry, project: str, service: str, read: run_registry.Reader) -> run_registry.Entry:
    """The container of ``service`` that a start of ``project`` made in the run of ``registry``: ``read`` showed its name free before the start, which stands
    in for one that made it."""
    name = run_registry.generated_container(project, service)
    entry = registry.add("container", name, f"{run_registry.COMPOSE_LABEL}={project}")
    admitted_launch.launch(registry, read, [entry], lambda: 0)
    return entry


def on_engine(engine: Any) -> Callable[..., Any]:
    """A stand-in of a runner's launcher whose every Docker command, a read, a stop and a removal alike, the stand-in engine answers
    (``test_run_registry.Engine.apart``), with the words after the gate's own daemon option. Any other program is refused."""

    def call(program: str, arguments: Sequence[str], *_: Any, **__: Any) -> Any:
        if program != "docker":
            raise AssertionError("a program other than Docker reached the stand-in engine")
        code, out, err = engine.apart(bare_words(program, arguments))
        return SimpleNamespace(returncode=code, stdout=out, stderr=err)

    return call

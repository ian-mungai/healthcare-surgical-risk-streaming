"""A host stack of the streaming batch (``tests/e2e/stream_host.py``) for the tests of its rules: a minimal record and a run registry of its own, in a
temporary folder. Nothing starts: each test stands in the commands."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from typing import Any

from tests.fast import run_minimal, run_registry

RUN_HEX = "0a1b2c3d"


def host_record(host: ModuleType) -> run_minimal.MinimalRecord:
    """A record of the minimal form whose sources are the runner's file."""
    return run_minimal.MinimalRecord(feature="stand-in", slug="stream_host", rerun="none", sources=(Path(str(host.__file__)),))


def host_stack(case: unittest.TestCase, host: ModuleType, work: Path) -> Any:
    """The batch's stack over ``work``, whose run folder is ``work/run``."""
    (work / "run").mkdir(parents=True, exist_ok=True)
    registry = run_registry.Registry(Path(case.enterContext(tempfile.TemporaryDirectory(prefix="host_registry_"))), RUN_HEX)
    return host.HostStack(host_record(host), registry, "replay:test", "spark:test", work / "landed", work / "run", work)

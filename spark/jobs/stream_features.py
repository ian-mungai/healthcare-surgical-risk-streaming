"""The streaming job: replayed case events from Kafka to feature rows in the lake and feature-ready events in Kafka.

``python -m spark.jobs.stream_features``, which the always-on service ``spark_stream`` runs through ``spark.launcher``. One job writes a checkpoint at a
time: the job holds the checkpoint's lock for its whole life (``spark/streaming/checkpoint.py``). While its query is active the job keeps the mark that the
service's health check reads, in that checkpoint folder, and it removes the mark as soon as its wait for the query ends (``spark/streaming/health.py``). A job
that does not hold the lock changes no mark. Settings come from the
environment (``spark/streaming/settings.py``). The job writes the lake tables on its own Nessie branch, which it creates from ``main`` when it is missing,
and keeps its offsets and state in ``STREAM_CHECKPOINT_DIR``. With ``STREAM_MAX_SECONDS`` set it stops cleanly when that time has passed (a deadline for a
test or a batch run). With it unset the job is the always-on service and runs until it is stopped. A stop signal stops the query between batches.

Every line that the job itself writes is fixed text with at most an error's type name or fixed refusal: no count, offset or other value of the events or of
the query's progress, because the replayed events can hold held-out cases. A clean stop writes ``stream_features: stopped``. A failed query ends the
process with exit status 1, a setting that cannot be used with 2, a checkpoint of another state format or of other feature code, or one whose lock cannot be
taken, with 3, and a checkpoint that another job holds with 4.
"""

from __future__ import annotations

import os
import signal
import stat
import sys
import time
from functools import partial
from pathlib import Path
from typing import Any

from scripts.held_output import show
from scripts.stack.nessie import NessieClient, NessieConflict, NessieError
from spark.catalog import required_environment
from spark.session import build_session
from spark.settings import SettingsError
from spark.streaming import health
from spark.streaming.checkpoint import STATE_FORMAT_FILE, CheckpointFormatError, check_checkpoint, single_writer
from spark.streaming.clinical import ClinicalFileError, load_clinical
from spark.streaming.lake_sinks import LakeSinks
from spark.streaming.query import SESSION_OPTIONS, run_query, start_query
from spark.streaming.settings import StreamSettings, StreamSettingsError, from_environment

JOB = "stream_features"
WAIT_SLICE_SECONDS = 5.0
NESSIE_TIMEOUT_SECONDS = 30.0


def ensure_branch(client: NessieClient, branch: str) -> None:
    """Create the branch from ``main`` when it does not exist. A branch that exists is used as it is: a restart finds its tables there."""
    try:
        client.create_branch(branch)
    except NessieConflict:
        if client.reference(branch).kind != "BRANCH":
            raise NessieError(f"{branch} exists and is not a branch") from None


def open_client(uri: str) -> NessieClient:
    """The Nessie client for ``uri``. An address that cannot be used, such as a port that is not a number, is a ``SettingsError`` that names no value."""
    try:
        return NessieClient(uri, NESSIE_TIMEOUT_SECONDS)
    except NessieError:
        raise SettingsError("the Nessie address cannot be used") from None


def main() -> int:
    try:
        settings = from_environment(os.environ)
    except StreamSettingsError, SettingsError, ClinicalFileError:
        return show(f"{JOB}_settings")
    try:
        with single_writer(settings.checkpoint_dir) as only_writer:
            if only_writer:
                return run(settings)
    except CheckpointFormatError:
        return show(f"{JOB}_checkpoint_format")
    return show("stream_features_checkpoint_in_use_another")


def prepare_checkpoint(folder: Path) -> Path:
    """Remove the earlier health mark only in a folder that holds this job's state format marker (a checkpoint of this job, of any feature version), then
    check the folder. In a folder with no marker the mark is another program's file: it is left, and the check refuses the folder. A mark that is not a
    regular file is never removed and refuses the start, so a killed holder's mark cannot make a refused or restarting job look healthy."""
    checkpoint = folder.resolve()
    try:
        marker = (checkpoint / STATE_FORMAT_FILE).lstat()
    except OSError:
        marker = None
    if marker is not None and stat.S_ISREG(marker.st_mode):
        try:
            health.clear(checkpoint)
        except OSError:
            raise CheckpointFormatError("the checkpoint's earlier health mark cannot be removed, so the job does not start") from None
    check_checkpoint(folder)
    return checkpoint


def run(settings: StreamSettings) -> int:
    """Run the job as the checkpoint's one writer, which alone writes and removes the checkpoint's health mark."""
    checkpoint = prepare_checkpoint(Path(settings.checkpoint_dir))
    try:
        load_clinical(settings.clinical_file)
        client = open_client(required_environment("NESSIE_URI"))
        client.config()
        ensure_branch(client, settings.branch)
        from replay.service.registry import RegistryClient, RegistryError
        from replay.service.wire_codec import Writer

        try:
            registry = RegistryClient(settings.registry_url)
        except RegistryError:
            raise SettingsError("the registry address cannot be used") from None
        writer = Writer(registry)
    except SettingsError, ClinicalFileError:
        return show(f"{JOB}_settings")
    except NessieError:
        return show(f"{JOB}_catalog_error")
    session = build_session(JOB, settings.branch, extra=SESSION_OPTIONS)
    sinks = LakeSinks(session, writer, settings.bootstrap, settings.output_topic)
    sinks.create_tables()
    query = start_query(session, sinks, settings)
    stopped = {"signal": False}

    def request_stop(signum: int, frame: Any) -> None:
        stopped["signal"] = True

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    deadline = time.monotonic() + settings.max_seconds if settings.max_seconds else None
    beat, clear = partial(health.beat, checkpoint), partial(health.clear, checkpoint)
    failure = run_query(query, session, deadline, lambda: stopped["signal"], WAIT_SLICE_SECONDS, beat, clear)
    if failure is not None:
        return show(f"{JOB}_query_failed")
    sys.stdout.write(f"{JOB}: stopped\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""The mark that shows the streaming job's query is active, and the health check of its Compose service.

The mark is a file in the checkpoint folder, so it belongs to the job that holds that folder's lock (``spark/streaming/checkpoint.py``): only that job writes
or removes it. A job that never holds the lock (a setting that cannot be used, a checkpoint given as a URI, a lock that cannot be taken or that another job
holds) changes no mark, and a job on another checkpoint has a mark of its own. The holder removes the mark that an earlier holder left before it does anything
else, writes it after each slice of its wait in which the query is still active, and removes it as soon as that wait ends (the query ended or failed, or a
stop was asked for), before it stops the query. ``python -m spark.streaming.health`` reads the mark of the checkpoint that ``STREAM_CHECKPOINT_DIR`` names and
exits 0 only when it was written at most ``MAX_AGE_SECONDS`` ago. A job that is killed leaves its mark, which fails the check once it is older than that, or
as soon as the next holder removes it. The check says that the query is active, not that it keeps up with its topic.
"""

from __future__ import annotations

import os
import stat
import sys
import time
from pathlib import Path

from scripts.ingestion.output_file import replace_owned_file

HEALTH_NAME = "stream_features.health"
CHECKPOINT_VARIABLE = "STREAM_CHECKPOINT_DIR"
MAX_AGE_SECONDS = 60.0


def clear(checkpoint: Path) -> None:
    """Remove the mark of ``checkpoint``, if it has one. Only the job that holds the checkpoint's lock calls this. Anything at the mark's path that is not a
    regular file (a folder or a link) is not a mark: it is an ``OSError`` and is left as it is."""
    mark = checkpoint / HEALTH_NAME
    try:
        found = mark.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISREG(found.st_mode):
        raise IsADirectoryError("the health mark's path holds something other than a regular file")
    mark.unlink()


def beat(checkpoint: Path) -> None:
    """Write the mark of ``checkpoint`` anew, whole or not at all. Only the job that holds the checkpoint's lock calls this. ``checkpoint`` is the folder
    itself, not a link to it. A mark that cannot be written is a ``ClosedInputError`` with fixed text."""
    replace_owned_file(checkpoint / HEALTH_NAME, "active\n", state_root=checkpoint)


def main() -> int:
    """Exit status 0 when the mark is a fresh regular file, 1 when no checkpoint is named or its mark is missing, not a regular file, older than
    ``MAX_AGE_SECONDS`` or cannot be read."""
    checkpoint = os.environ.get(CHECKPOINT_VARIABLE, "")
    if not checkpoint:
        return 1
    try:
        found = (Path(checkpoint) / HEALTH_NAME).lstat()
    except OSError:
        return 1
    if not stat.S_ISREG(found.st_mode):
        return 1
    return 0 if time.time() - found.st_mtime <= MAX_AGE_SECONDS else 1


if __name__ == "__main__":
    sys.exit(main())

"""The one writer of a checkpoint folder, and its state format and feature code, checked before the query starts.

Spark keeps the keyed state of each case occurrence in the checkpoint as JSON of one format (``spark.streaming.state.STATE_FORMAT``), and the job reads the
state of a key only when an event of that key arrives. A checkpoint of another format would start, commit batches and fail at the first old key. The state
also keeps results of the feature code: the verdict of each arterial second that a cutoff judged, with the facts of the series. A job with another rule would
reuse them beside its own, and its rows would differ from the rows of a fresh start. So the job writes a marker file into a new checkpoint folder with the
format and the feature version (``spark.streaming.version.feature_version``, the hash of every feature source, which the feature IDs carry too), and refuses a
folder that holds a checkpoint with no marker or with another one. The checkpoints of the earlier jobs hold no marker, or a marker with the format alone.
A change to the feature code therefore needs a new checkpoint folder. The refusal has a fixed code in its text and a fixed exit code. The job makes it
before it calls Nessie, the registry or Spark.

One job writes a checkpoint at a time. A second copy of the service on the same checkpoint (``docker compose run`` beside the running service, or a second
start inside its container) would read the same topic and write the same branch, so the job holds an exclusive lock on the checkpoint folder itself for its
whole life (``single_writer``). The kernel holds that lock for the folder's open descriptor, so containers that mount the same volume share it, and it ends
with the process, however the process ends. The lock adds no file, so it changes nothing that the format check reads. A second job is refused at once with
the code ``checkpoint_in_use`` and its own exit code, before it reads or writes anything else. The holder also keeps the job's health mark in this folder
(``spark/streaming/health.py``) and removes an earlier one before the format check, so that check never counts the mark as checkpoint content.

The folder is a local path (a volume). A path that starts with a URI scheme (``s3a://``, ``file:/``, ``file:///``) cannot be read here, and Spark would read
it as another place than the folder this check marks, so it is refused too, before any marker is checked or made.
"""

from __future__ import annotations

import fcntl
import os
import re
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from scripts.ingestion.closed import ClosedInputError
from scripts.ingestion.folder import list_folder
from scripts.ingestion.notice import FixedTextError
from scripts.ingestion.output_file import write_new_file
from spark.streaming import version
from spark.streaming.state import STATE_FORMAT

STATE_FORMAT_FILE = "state_format"
TEMPORARY_FILE = f".{STATE_FORMAT_FILE}.tmp"
PART_FILE = re.compile(r"\.[0-9a-f]{8}\.part")
REFUSAL_CODE = "checkpoint_state_format_refused"
EXIT_CODE = 3
IN_USE_EXIT_CODE = 4
IN_USE_MESSAGE = "checkpoint_in_use: another streaming job holds the lock of this checkpoint, so this one did nothing"
URI_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.\-]*:")


class CheckpointFormatError(FixedTextError, RuntimeError):
    """The checkpoint folder holds a state of another format, or one whose format is not known. The text is fixed: it names no path and no value that was
    read from the folder, and the job shows it as it is (``describe_error``)."""

    code = REFUSAL_CODE

    def __init__(self, message: str) -> None:
        super().__init__(f"{REFUSAL_CODE}: {message}")


def local_folder(checkpoint: str | Path) -> Path:
    """The checkpoint as a local folder. A path that starts with a URI scheme is refused before anything is read or made there."""
    if URI_SCHEME.match(str(checkpoint)):
        raise CheckpointFormatError("the checkpoint is not a local folder, so its state format cannot be read before the query starts")
    return Path(checkpoint)


@contextmanager
def single_writer(checkpoint: str | Path) -> Iterator[bool]:
    """Take the exclusive lock of the checkpoint folder, which is made when it is missing, and hold it until the block ends. Yields True when this job holds
    it, and False at once when another job does: the caller then does nothing but report ``IN_USE_MESSAGE``. A lock that cannot be taken for any other reason
    is a ``CheckpointFormatError``. A link to the folder locks the folder it names."""
    refusal = "the checkpoint's lock cannot be taken, so the job does not start"
    folder = local_folder(checkpoint)
    try:
        folder.mkdir(parents=True, exist_ok=True)
        descriptor = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        raise CheckpointFormatError(refusal) from None
    try:
        only_writer = True
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            only_writer = False
        except OSError:
            raise CheckpointFormatError(refusal) from None
        yield only_writer
    finally:
        os.close(descriptor)


def write_marker(folder: Path, expected: str) -> None:
    """Write the marker as a new file of the checkpoint folder: whole or not at all. It is written only when the folder has none, so it never replaces one."""
    folder.mkdir(parents=True, exist_ok=True)
    try:
        write_new_file(folder / STATE_FORMAT_FILE, expected + "\n")
    except ClosedInputError:
        raise CheckpointFormatError("the state format marker cannot be written to the checkpoint folder") from None


def checkpoint_key() -> str:
    """What a checkpoint of this job is marked with: the state format and the version of the feature code that judges what the state keeps."""
    return f"{STATE_FORMAT} {version.feature_version()}"


def check_checkpoint(checkpoint: str | Path, expected: str | None = None) -> None:
    """Mark a new checkpoint folder with ``expected`` (``checkpoint_key`` by default) and pass, pass a folder marked with it, and refuse any other folder. A
    folder that cannot be listed, made or marked, or a feature source that cannot be read (a file-system error of any kind), is the same fixed refusal: the
    error text holds the path, so it is never shown."""
    try:
        check_folder(checkpoint, checkpoint_key() if expected is None else expected)
    except OSError:
        raise CheckpointFormatError("the checkpoint folder cannot be read or marked, so its state format cannot be checked before the query starts") from None


def held_by_this_job(path: Path) -> bool:
    """Whether ``path`` is a staging file that a marker write left: the ``.part`` file of ``write_new_file`` or the ``.state_format.tmp`` file of the earlier
    marker write. Both are regular files and neither holds checkpoint state, so a folder with only these is still a new folder. The same name on a folder or on
    a link (to anything, a missing target included) is checkpoint content: the check reads the entry itself, never the target, so it follows no link."""
    if path.name != TEMPORARY_FILE and not PART_FILE.fullmatch(path.name):
        return False
    return stat.S_ISREG(path.lstat().st_mode)


def check_folder(checkpoint: str | Path, expected: str) -> None:
    folder = local_folder(checkpoint)
    marker = folder / STATE_FORMAT_FILE
    if marker.is_symlink() or marker.exists():
        try:
            found = marker.read_text(encoding="utf-8").strip()
        except (OSError, UnicodeDecodeError) as error:
            raise CheckpointFormatError(f"the state format marker of the checkpoint cannot be read ({type(error).__name__})") from None
        if found != expected:
            raise CheckpointFormatError(
                f"the checkpoint holds the state of another format or of other feature code, and this job reads {expected}; use a new checkpoint folder"
            )
        return
    if folder.exists() and (not folder.is_dir() or any(not held_by_this_job(path) for path in list_folder(folder))):
        raise CheckpointFormatError(
            f"the checkpoint holds a checkpoint with no state format marker, as an older job wrote it, and this job reads {expected}; "
            "use a new checkpoint folder"
        )
    write_marker(folder, expected)

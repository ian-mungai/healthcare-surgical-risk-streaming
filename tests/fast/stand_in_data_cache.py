"""A data cache of stand-in files for the tests of the cache and of the runners that use it.

A test that runs a runner's own code with no input setting would copy from the owner's cache folder or download from the publisher's public bucket.
``isolated`` gives the test a cache in a new folder, with stand-in pins and a read that writes stand-in bytes, and makes it the cache that
``tests.fast.data_cache.run_cache`` and ``configured_cache`` return, so that no fast test reaches the publisher or the owner's own cache folder. ``snapshot``
reads every name of a folder with its kind, mode, size, inode, link count, change and modification times and the SHA-256 of a file's bytes, so a test can
prove that a run left the cache folder byte-identical.
"""

from __future__ import annotations

import hashlib
import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from tests.fast import data_cache
from tests.fast.data_cache import DataCache, Pin

Shape = tuple[int, int, int, int, int, int, str | None]


def body_of(relative: str) -> bytes:
    return f"stand-in {relative}".encode()


def pin_of(relative: str) -> Pin:
    if relative not in (data_cache.CLINICAL, data_cache.LAB) and data_cache.RECORDING.fullmatch(relative) is None:
        raise data_cache.DataCacheError(data_cache.NOT_PINNED)
    body = body_of(relative)
    return Pin(f"vitaldb/1.0.0/{relative}", len(body), hashlib.sha256(body).hexdigest())


def fill_placement(folder: Path) -> data_cache.Placement:
    """A stand-in for the placement of the fill command whose cache is ``folder``: it admits that folder and the folders above it."""
    return data_cache.Placement(folder, folder, folder, None, fill=True)


def snapshot(folder: Path) -> dict[str, Shape] | None:
    """Every name under ``folder`` and the folder itself, each with its mode, size, inode, link count, modification and change times and, for a regular file,
    the SHA-256 of its bytes; None when nothing is at ``folder``. Reading a file changes none of these."""
    try:
        os.lstat(folder)
    except FileNotFoundError:
        return None
    found: dict[str, Shape] = {}
    for root, folders, files in os.walk(folder):
        for path in (Path(root), *(Path(root) / name for name in (*folders, *files))):
            status = os.lstat(path)
            body = hashlib.sha256(path.read_bytes()).hexdigest() if stat.S_ISREG(status.st_mode) else None
            shape = (status.st_mode, status.st_size, status.st_ino, status.st_nlink, status.st_mtime_ns, status.st_ctime_ns, body)
            found[path.relative_to(folder).as_posix()] = shape
    return found


class StandInCache:
    """A data cache in a new folder whose pins are stand-ins and whose reads write the stand-in bytes. ``asked`` lists the runs' reads, by the file's name;
    ``fill`` fills the cache by the fill command's own code with reads that ``asked`` does not list."""

    def __init__(self, case: unittest.TestCase, *, fails: bool = False) -> None:
        scratch = tempfile.TemporaryDirectory(prefix="stand_in_cache_")
        case.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name).resolve()
        self.folder = self.root / "cache"
        self.asked: list[str] = []
        self.fails = fails
        self.cache = DataCache(self.folder, pin_of, self.read, fill_placement(self.folder))

    def read(self, key: str, target: Path) -> None:
        self.asked.append(key.removeprefix("vitaldb/1.0.0/"))
        if self.fails:
            raise OSError("stand-in read failure")
        data_cache.write_bytes(target, body_of(self.asked[-1]))

    def fill(self, *relatives: str) -> None:
        def write(key: str, target: Path) -> None:
            data_cache.write_bytes(target, body_of(key.removeprefix("vitaldb/1.0.0/")))

        DataCache(self.folder, pin_of, write, fill_placement(self.folder)).fill(*relatives)

    def stored(self, relative: str) -> Path:
        return self.folder / data_cache.SHA_FOLDER / pin_of(relative).sha256

    def snapshot(self) -> dict[str, Shape] | None:
        return snapshot(self.folder)


def isolated(case: unittest.TestCase, *, fails: bool = False) -> StandInCache:
    """The stand-in cache, made the cache of every run and of the fill command for the rest of the test."""
    held = StandInCache(case, fails=fails)
    # The run's cache stages by the run's own placement, as the real one does.
    case.enterContext(mock.patch.object(data_cache, "run_cache", lambda placement: DataCache(held.folder, held.cache.pin_for, held.cache.fetch, placement)))
    case.enterContext(mock.patch.object(data_cache, "configured_cache", lambda *_: held.cache))
    return held

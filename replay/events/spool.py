"""A private scratch database on disk, for the steps of the replay whose data grows with the number of messages.

SQLite keeps it in a temporary file that it removes when the database is closed. What grows with the messages waits in that file, and memory holds the
database's page cache of ``SPOOL_CACHE_KIB``. A table read in the order of its primary key needs no sort.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Iterator
from contextlib import contextmanager

from scripts.ingestion.notice import FixedTextError

SPOOL_CACHE_KIB = 2048
NAMES_TABLE = "CREATE TABLE IF NOT EXISTS names (scope TEXT NOT NULL, name BLOB NOT NULL, PRIMARY KEY (scope, name)) WITHOUT ROWID"


class SpoolError(FixedTextError, RuntimeError):
    """The scratch database cannot be written or read back. The text is fixed."""


@contextmanager
def private_spool(refusal: str) -> Iterator[sqlite3.Connection]:
    """A new scratch database that is closed, and so removed, on the way out. A failure of the database anywhere inside is ``SpoolError(refusal)``."""
    try:
        spool = sqlite3.connect("")
        try:
            spool.execute(f"PRAGMA cache_size = -{SPOOL_CACHE_KIB}")
            spool.execute("PRAGMA journal_mode = OFF")
            yield spool
        finally:
            spool.close()
    except sqlite3.Error:
        raise SpoolError(refusal) from None


def claimed_names(spool: sqlite3.Connection, scope: str) -> Callable[[str], bool]:
    """A claim for ``JsonStream.members``: the names of one object, ``scope``, kept on disk, which returns False for a name that came before. A name is kept
    as its bytes, so that one that is not valid Unicode text is kept too."""
    spool.execute(NAMES_TABLE)

    def claim(name: str) -> bool:
        return spool.execute("INSERT OR IGNORE INTO names VALUES (?, ?)", (scope, name.encode("utf-8", "surrogatepass"))).rowcount == 1

    return claim

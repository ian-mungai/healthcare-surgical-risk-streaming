"""A computer whose filesystem encoding is not UTF-8, for tests that check that a reply is read from its bytes.

A Latin-1 decoder turns a byte that is not UTF-8 (0xff) into a character that is valid text, and an ASCII one turns valid UTF-8 into characters that are
not: a reply that passes through ``os.fsdecode`` before its strict UTF-8 check is read wrongly on such a computer.
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import Iterator
from unittest import mock


@contextlib.contextmanager
def filesystem_decoder(encoding: str) -> Iterator[None]:
    """``os.fsdecode`` and ``os.fsencode`` as a computer whose filesystem encoding is ``encoding`` has them."""
    with (
        mock.patch.object(os, "fsdecode", lambda value: value.decode(encoding, "surrogateescape") if isinstance(value, bytes) else value),
        mock.patch.object(os, "fsencode", lambda value: value.encode(encoding, "surrogateescape") if isinstance(value, str) else value),
    ):
        yield

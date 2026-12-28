"""The one deadline of an operation: made once at the top of the operation and passed down to every call that reads a service on its behalf.

A ``Deadline`` is the only place where the raw copy, its Airbyte client, the Nessie client and the ingestion runner's Dagster and Nessie layers read the clock
for a budget. A call asks it for the time that one send may take (``budget``): with no time left it gets None and sends nothing. A reply is credited only when
``answered`` says that it came back by the end. No function starts a budget of its own: a helper that needs a shorter limit for one send passes ``most`` to
``budget``, which never gives more than what is left, and a part of the operation with a shorter limit of its own (one call) is ``within``, which keeps the
operation's absolute end: no part is ever rebuilt from the time that is left. An operation whose end was fixed earlier (a run's own limit) is made with
``at`` from that absolute end.
"""

from __future__ import annotations

import math
import time
from collections.abc import Callable


class Deadline:
    """The end of one operation on the monotonic clock (``clock``, ``time.monotonic`` by default, read at each call). ``seconds`` None is an operation with no
    end of its own, whose sends take ``most`` each."""

    def __init__(self, seconds: float | None, *, clock: Callable[[], float] | None = None) -> None:
        self.clock = clock
        self.ends = math.inf if seconds is None else self.now() + seconds

    @classmethod
    def at(cls, ends: float | None, *, clock: Callable[[], float] | None = None) -> Deadline:
        """The deadline that ends at ``ends``, an absolute reading of the same monotonic clock (None for no end): for an operation whose end was fixed when
        it started, such as a run's own limit, so no part of it is rebuilt from the time that is left."""
        made = cls(None, clock=clock)
        made.ends = math.inf if ends is None else ends
        return made

    def now(self) -> float:
        return (self.clock or time.monotonic)()

    def left(self) -> float:
        """The seconds that are left, 0 or less once the end has passed."""
        return self.ends - self.now()

    def within(self, most: float | None = None) -> Deadline:
        """A part of the operation (one call, one read) that ends ``most`` seconds from now or at the operation's end, whichever is earlier. The part keeps
        the absolute end and the clock, so a part made late never gets a fresh budget and a part never outlives its operation."""
        part = Deadline(None, clock=self.clock)
        part.ends = self.ends if most is None else min(self.ends, self.now() + most)
        return part

    def budget(self, most: float | None = None) -> float | None:
        """The seconds that one send may take: what is left, at most ``most``. None when nothing is left, so that nothing is sent."""
        left = self.left()
        if left <= 0:
            return None
        return left if most is None else min(left, most)

    def answered(self) -> bool:
        """Whether a reply that has just come back came back by the end: one that arrives after it is no reply."""
        return self.now() <= self.ends

    def pause(self, seconds: float, sleep: Callable[[float], None] | None = None) -> None:
        """Wait ``seconds``, never past the end."""
        (sleep or time.sleep)(max(min(seconds, self.left()), 0.0))

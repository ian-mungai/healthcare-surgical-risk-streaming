"""The one rule for a merge that follows a job or a verify that names a hash, shared by the runners in ``tests/e2e``: the merge takes the hash that the
result names, and only while the branch is still at it. A merge of a branch's current head would take a commit that no job or verify named.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from typing import Any

HASH = re.compile(r"[0-9a-f]{64}")


def unmoved_named(result: Mapping[str, Any], head: Callable[[str], str], branch: str) -> str | None:
    """The hash that ``result`` names for ``branch`` (its ``branch_hash``) while the branch is still at it, else None: no hash, a hash of another shape or a
    branch that moved gives nothing to merge. ``head`` reads the branch, once, and only for a named hash."""
    named = result.get("branch_hash")
    if not isinstance(named, str) or HASH.fullmatch(named) is None:
        return None
    return named if head(branch) == named else None

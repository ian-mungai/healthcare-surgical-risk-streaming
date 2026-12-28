"""Whether a ``docker inspect`` reply describes one named container, for a stack service runner's password scan.

Failure mode, written before the code: ``docker inspect`` exits 0 and prints nothing, other text or another container, and a scan takes the empty or
foreign text as the run's configuration with no password in it, or answers with the container's ID but no configuration to scan. Closed: only JSON of one
object, each key once, or of a list of one, with the container's full ID and a configuration whose environment is a list of strings counts.
"""

from __future__ import annotations

from tests.e2e.run_record import strict_document


def describes(output: str | None, found: str) -> bool:
    """Whether a reply of ``docker inspect`` describes exactly the container ``found``."""
    document = strict_document(output or "")
    items = document if isinstance(document, list) else [document]
    if not (bool(found) and len(items) == 1 and isinstance(items[0], dict) and items[0].get("Id") == found):
        return False
    config = items[0].get("Config")
    environment = config.get("Env") if isinstance(config, dict) else None
    return isinstance(environment, list) and all(isinstance(entry, str) for entry in environment)

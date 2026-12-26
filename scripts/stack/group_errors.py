"""The error of a service group that cannot be started or stopped, in a module of its own.

``scripts.stack.groups`` runs as a command (``python -m scripts.stack.groups``), and a module run so is a second copy of itself under the name ``__main__``.
A class that it defines is then not the class that ``scripts.stack.groups_k3s`` would import from it, so an error that the Kubernetes control raised passed the
command's ``except``: a stop that failed part way ended in a traceback with its ended job pods left behind. Both modules import the one class from here.
"""

from __future__ import annotations

from scripts.ingestion.notice import FixedTextError, RefusalCoded


class GroupError(RefusalCoded, RuntimeError):
    """A group cannot be started or stopped. The message names the group or the service and holds no text of a container, but it can hold a container's state,
    a pod's name or a reply's status, so a command shows only its type name and the fixed code that each raise gives it."""


class FixedGroupError(GroupError, FixedTextError):
    """A group refusal whose whole text is fixed advice: constants, the group names of the limits file, the namespace setting and the deadline that the
    command was given. A command shows it."""


class StartRefused(FixedGroupError):
    """A start was refused before any workload was scaled. Its whole text is the advice of one of the rows ``groups_start_refused_*`` of ``scripts.results``
    (``START_*`` of ``scripts.stack.groups_k3s``), whose status is ``EXIT_START_REFUSED`` of ``scripts.stack.groups``: the command ends with that row, so a
    caller knows that nothing changed without reading the cluster. The text holds no namespace, workload name, count or reply of the cluster."""

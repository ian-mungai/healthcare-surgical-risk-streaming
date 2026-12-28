"""What a run may stop: only what a confirmed report of its own says that it started, by exact name (rules a and c of the card "Runners stop whole service
groups they did not start", rounds 3 to 5).

Three things are kept apart:

- **The ledger authorizes.** A stop of a group is the group command with ``--only <service>`` for each service that the run's own ledger names for that group
  (``group_down_words``): in a local run the services whose container names are in a ``launch`` line of the run registry (``Registry.launched``), on the host
  the workloads that a confirmed report names: the warning rows of a start's own whole reply (``start_report``, ``owed_by``), which name each workload that
  it scaled up from zero, or the complete tags of a job (``job_owes``). A start does not claim the members of its group: a workload that wanted a
  replica before the run, or that a stale read showed at zero, is not the run's. A run that confirmed no start of a group sends no stop of it
  (``NothingStarted``). No listing, count or cluster read adds a name to a stop.
- **A read may only refuse.** A runner reads the running workloads of its project once, before its first launch (``read_inherited``), and refuses its start
  when the read is not whole, refuses the stop of a named service that ran before the run (``refuse_inherited``) and a project-wide ``down`` when anything ran
  (``require_nothing_inherited``). A read that fails, is cut short or is not whole is ``InheritedUnread``, never an empty set. Such a read can fail to
  refuse, and then the group command's own start (``--runner``) refuses with its exit 3, by its own two reads, when any workload of the group wants or shows a
  replica.
- **Uncertainty stops nothing (round 5).** Every workload whose ownership is not confirmed (a lost or cut reply, exit 255, 124 or 137, an interrupt, a start
  that reported the scale unconfirmed, a job that could not say, a refused stop inside a job, a reply that names another workload) is left running. It is
  named in the ledger from before its start is sent (``StartLedger.begin``) until a confirmed report settles it, and the run's cleanup is recorded inconclusive
  with those workloads named. No stop of the run's last step and no read of the cluster settles one.

A start that ended with its own refusal before it scaled anything owes nothing (``start_outcome``). A message holds fixed text, never a reply of the daemon, so
no name or value of a stack reaches a record or a log (a workload's name is a fixed label of the limits file).
"""

from __future__ import annotations

import re
from collections.abc import Collection
from dataclasses import dataclass
from typing import Any, NamedTuple

from scripts import results
from scripts.process import TimeoutExpired
from scripts.reply_reader import Invalid, process_reply
from scripts.stack.limits import SERVICE_NAME
from tests.fast.run_registry import Reader

COMPOSE_PROJECT_LABEL = "com.docker.compose.project"
COMPOSE_SERVICE_LABEL = "com.docker.compose.service"
# The listing of every container of the engine (``docker ps --all``), each row with its state, its project and its service. It is not filtered to the project:
# a reply that is cut after a whole row looks whole, so the end of the listing is proved by the count of the engine's containers, which a filtered listing
# could not be compared with.
LISTING_FORMAT = f'{{{{.ID}}}}|{{{{.State}}}}|{{{{.Label "{COMPOSE_PROJECT_LABEL}"}}}}|{{{{.Label "{COMPOSE_SERVICE_LABEL}"}}}}'
# The count of the engine's containers in every state (``docker info``), which the reader asks for before and after the listing.
COUNT_FORMAT = "{{.Containers}}"
# The states of a container that the engine gives, and those of them that are alive (``docker ps`` without ``--all`` lists them and no other).
ALIVE_STATES = frozenset({"running", "paused", "restarting"})
STATES = ALIVE_STATES | {"created", "removing", "exited", "dead"}
# The reads of the listing and of the count that agree on the number of containers: a container made or removed between them makes them differ, and the pair
# is read again, up to this many times.
READ_ATTEMPTS = 3
COUNT = re.compile(r"(0|[1-9][0-9]*)")
CONTAINER_ID = re.compile(r"[0-9a-f]{64}")
PROJECT_NAME = re.compile(r"[a-z0-9][a-z0-9_-]*")
# The fields of a row of the listing: the container's ID, its state, its project and its service (the last two are labels, and a label may hold a bar).
FIELDS = 4
# The case of a runner's record that holds the read of the workloads that ran before the run.
INHERITED_CASE = "inherited workloads"


class InheritedUnread(RuntimeError):
    """The running workloads were not read whole, or no read came before a stop. Its text is fixed: no reply of the daemon is in it."""


class InheritedStop(RuntimeError):
    """A stop would reach a workload that ran before the run. Its text is fixed."""


class NothingStarted(RuntimeError):
    """A stop of a group was asked for and the run's ledger names no service of it, so no stop is built. Its text is fixed."""


@dataclass(frozen=True)
class Inherited:
    """The services of ``project`` that were alive before the run. A read that can only refuse: it never names a service that a stop reaches."""

    project: str
    services: frozenset[str]


class Owed(NamedTuple):
    """What a start or a job leaves to the run: the workloads that a confirmed report names, which the run stops, and the workloads whose ownership is not
    confirmed, which the run leaves running and names."""

    stop: frozenset[str] = frozenset()
    unknown: frozenset[str] = frozenset()


class Reported(NamedTuple):
    """A start's whole report: its last row, the workloads that it confirmed that it scaled up from zero and those whose scale it could not confirm."""

    row: str
    scaled: frozenset[str]
    unconfirmed: frozenset[str]


class StartLedger:
    """What the run recorded of its starts, by exact name: the workloads that a confirmed report names (``of``), the one source of the names of a stop, and
    the workloads whose ownership is unknown (``unconfirmed``); of two starts that name a workload, the later decides. A start is written, unconfirmed for
    every member, before it is sent (``begin``) and settled by its result (``settle``), so an interrupt or an error anywhere before the result is read leaves
    its workloads named. A read of the engine or the cluster adds none, and a group is never claimed by its membership."""

    def __init__(self) -> None:
        self.entries: dict[int, Owed] = {}
        self.serial = 0
        # The latest start that a stop of the run has since taken to zero: a confirmed name is owed a stop only when the start that confirmed it is later.
        self.released = 0

    def begin(self, members: Collection[str]) -> int:
        """Record a start that is about to be sent, with every member unconfirmed, and give back its key."""
        self.serial += 1
        self.entries[self.serial] = Owed(frozenset(), frozenset(members))
        return self.serial

    def settle(self, key: int, owed: Owed) -> None:
        """Replace the provisional entry of the start ``key`` by what its result confirmed and left unknown."""
        if key not in self.entries:
            raise KeyError(key)
        self.entries[key] = owed

    def states(self) -> dict[str, bool]:
        """For each workload that a start names, whether the latest start that names it confirmed it: a start settled later decides over an earlier one, since
        a start of unknown result may have started again what an earlier start started and the run stopped. Within one start, a confirmed name wins."""
        found: dict[str, bool] = {}
        for key in sorted(self.entries):
            entry = self.entries[key]
            found.update(dict.fromkeys(entry.unknown, False))
            found.update(dict.fromkeys(entry.stop, True))
        return found

    def owed(self, members: Collection[str]) -> list[str]:
        """The confirmed workloads among ``members`` that no stop of the run has taken to zero since, in name order: the duty to stop, derived from the
        ledger alone, so that the one write that settles a start also owes its stop (no later write of a flag can be cut off)."""
        latest: dict[str, tuple[int, bool]] = {}
        for key in sorted(self.entries):
            entry = self.entries[key]
            latest.update(dict.fromkeys(entry.unknown, (key, False)))
            latest.update(dict.fromkeys(entry.stop, (key, True)))
        return sorted(name for name, (key, confirmed) in latest.items() if confirmed and key > self.released and name in set(members))

    def release(self) -> None:
        """Record that a stop of every confirmed workload ended with exit 0: what the ledger holds so far is no longer owed. A start that is written later
        owes its own stop."""
        self.released = self.serial

    def of(self, members: Collection[str]) -> list[str]:
        """The confirmed workloads that are among ``members`` (a group's services), in name order: what a stop may name."""
        return sorted(name for name, confirmed in self.states().items() if confirmed and name in set(members))

    def unconfirmed(self, members: Collection[str]) -> list[str]:
        """The workloads among ``members`` whose ownership is not confirmed, in name order: those that the latest start that names them did not confirm,
        which are left running."""
        return sorted(name for name, confirmed in self.states().items() if not confirmed and name in set(members))


def asked(read: Reader, words: list[str]) -> str:
    """The standard output of a read that exited 0 with nothing at all on standard error (a blank is text too: it can be what is left of a message that was
    cut). A read that cannot finish, cannot start or fails is ``InheritedUnread``."""
    try:
        code, out, error = read(words)
    except TimeoutExpired, OSError:
        raise InheritedUnread("the running workloads were not read: the read did not finish") from None
    if code != 0 or error:
        raise InheritedUnread("the running workloads were not read: the read failed")
    return out


def counted(read: Reader) -> int:
    """The number of containers that the engine has, in every state, as one whole number."""
    out = asked(read, ["info", "--format", COUNT_FORMAT])
    if not out.endswith("\n") or not COUNT.fullmatch(out[:-1]):
        raise InheritedUnread("the running workloads were not read: the count of the containers is not whole")
    return int(out[:-1])


def alive_services(out: str, project: str) -> tuple[int, frozenset[str]]:
    """The number of rows of a listing of every container, and the services of ``project`` among the alive ones. A row that is not one whole container ID,
    a known state, a project and a service in the listing's own form, a container twice, a service of the project that is no service name and a listing whose
    last line has no line break are ``InheritedUnread``."""
    if out and not out.endswith("\n"):
        raise InheritedUnread("the running workloads were not read: the listing is not whole")
    names: set[str] = set()
    seen: set[str] = set()
    # Lines end at a newline only: ``str.splitlines`` would also end one at a vertical tab or a form feed.
    for line in out.split("\n")[:-1]:
        row = line.split("|", FIELDS - 1)
        if len(row) != FIELDS or not CONTAINER_ID.fullmatch(row[0]) or row[1] not in STATES or row[0] in seen:
            raise InheritedUnread("the running workloads were not read: a row of the listing is not whole")
        seen.add(row[0])
        # A row of another project, or of a container with no project, is counted and read no further.
        if row[2] != project:
            continue
        if SERVICE_NAME.fullmatch(row[3]) is None:
            raise InheritedUnread("the running workloads were not read: a row of the listing is not whole")
        if row[1] in ALIVE_STATES:
            names.add(row[3])
    return len(seen), frozenset(names)


def read_inherited(read: Reader, project: str) -> Inherited:
    """The services of ``project`` that are alive now, read through ``read`` (a reader of the run's own Docker target). It counts only when the listing of
    every container is provably whole: each read exited 0 with nothing at all on standard error, the listing ends with its line break and every row is whole
    (``alive_services``), and the number of rows is the count of the engine's containers, which is read before and after the listing and has not changed. A
    listing cut after a whole row is no whole one, because it shows fewer rows than the count. Containers made or removed between the reads read again, up to
    ``READ_ATTEMPTS`` times."""
    if not PROJECT_NAME.fullmatch(project):
        raise InheritedUnread("the running workloads were not read: the project's name is not a name")
    words = ["ps", "--all", "--no-trunc", "--format", LISTING_FORMAT]
    for _ in range(READ_ATTEMPTS):
        before = counted(read)
        shown, names = alive_services(asked(read, words), project)
        if before == shown == counted(read):
            return Inherited(project, names)
    raise InheritedUnread("the running workloads were not read: the listing does not show as many containers as the engine counts")


def read_before_run(record: Any, read: Reader, project: str) -> Inherited | None:
    """The read that a runner makes once before its start, recorded as the case ``INHERITED_CASE`` of ``record``. A read that is not whole gives None and a
    failed case: the runner starts nothing, and every stop that it would send is refused for want of the read (``present``)."""
    try:
        found: Inherited | None = read_inherited(read, project)
    except InheritedUnread:
        found = None
    record.check(
        INHERITED_CASE,
        "setup",
        "the workloads that ran before the run are read whole, so that no stop of the run reaches one",
        found is not None,
        flags={"the read is whole": found is not None},
    )
    return found


def present(found: Inherited | None) -> Inherited:
    """``found`` itself, or ``InheritedUnread``: no stop is built or sent before the read."""
    if found is None:
        raise InheritedUnread("no read of the running workloads came before the stop")
    return found


def recorded(named: Collection[str]) -> list[str]:
    """The services that the run's ledger recorded for a group, in name order, or ``NothingStarted``: a stop that names none would stop the whole group."""
    if not named:
        raise NothingStarted("the run's ledger names no service of the group, so no stop of it is built")
    return sorted(named)


def group_down_words(group: str, named: Collection[str]) -> list[str]:
    """The arguments of ``python`` that stop ``group`` and only the services of ``named`` (what the run's ledger recorded that it started in that group): the
    command takes each by ``--only``."""
    return ["-m", "scripts.stack.groups", "down", group, *[word for name in recorded(named) for word in ("--only", name)]]


def refuse_inherited(found: Inherited | None, services: Collection[str]) -> None:
    """Refuse a stop that names a service that ran before the run."""
    if present(found).services & set(services):
        raise InheritedStop("a stop would reach a workload that ran before the run")


def require_nothing_inherited(found: Inherited | None, verb: str) -> None:
    """Refuse a project-wide ``verb`` (``down``) when anything ran before the run: it stops every service of the project and has no keep list."""
    del verb
    if present(found).services:
        raise InheritedStop("a project-wide stop would reach a workload that ran before the run")


# The rows of a start that the group command refused before it scaled any workload, all with ``EXIT_START_REFUSED``, and the warning rows by which every end of
# an ``up`` names what it scaled up from zero and what it could not confirm.
START_REFUSED_ROWS = frozenset({"groups_start_refused_unread", "groups_start_refused_scales_down", "groups_start_refused_live"})
# The rows of a start whose admission waited to the end of its wait, all with ``EXIT_WAIT``: it scaled nothing.
START_WAITED_ROWS = frozenset({"groups_waits_memory", "groups_waits_slot"})
# The rows of a start that scaled nothing: a refusal, a wait that ended, or a wrong usage.
MADE_NOTHING_ROWS = START_REFUSED_ROWS | START_WAITED_ROWS | {"notice_usage"}
# The rows of a start that failed at or after its scales (``scripts.stack.groups``: the scales, the wait for the workloads and the last read of the containers).
# A start that fails with any other row, such as one of the limits file, is no report: its workloads are named as unconfirmed and none is stopped.
START_FAILED_ROWS = frozenset(
    {
        "k3s_scale_failed",
        "k3s_not_ready",
        "k3s_workload_absent",
        "k3s_reply_refused",
        "k3s_no_answer",
        "k3s_access_file",
        "the_kubernetes_api_did_not_answer",
        "group_error",
        "docker_failed",
        "docker_timed_out",
        "listing_the_containers_the_reply_is",
        "reading_the_containers_a_row_is",
        "reading_the_containers_the_reply_is",
        "reading_the_containers_the_reply_is_2",
        "unexpected_error",
    }
)
START_ROWS = MADE_NOTHING_ROWS | START_FAILED_ROWS | {"groups_up_started", "groups_up_nothing_to_start"}
SCALED_WARNINGS = frozenset(f"groups_scaled_from_zero_{name}" for name in results.GROUP_WORKLOADS)
UNCONFIRMED_WARNINGS = frozenset(f"groups_scale_not_confirmed_{name}" for name in results.GROUP_WORKLOADS)
MADE_NOTHING, ENDED, UNKNOWN = "made nothing", "ended", "unknown"


def start_outcome(code: int, out: bytes | str, err: bytes | str) -> str:
    """What the reply of a start command says about what it scaled, by its whole report (``start_report``) and by no read of the cluster: ``MADE_NOTHING`` for a
    row that says that it scaled nothing (``MADE_NOTHING_ROWS``), ``ENDED`` for any other end of its own (done, or failed part way: what it started is the
    run's to stop), and ``UNKNOWN`` for a reply that is no report, so a scale of it can still land."""
    reported = start_report(code, out, err, results.GROUP_WORKLOADS)
    if reported is None:
        return UNKNOWN
    return MADE_NOTHING if reported.row in MADE_NOTHING_ROWS else ENDED


def start_report(code: int, out: bytes | str, err: bytes | str, members: Collection[str]) -> Reported | None:
    """The report of a start, from its whole reply: its last row, the members of the group that it confirmed that it scaled up from zero and those whose scale
    it could not confirm, each by the exact code of its warning row. It is the one reader of a start's reply. No report (None), so nothing is confirmed: a
    reply that is not whole; a last row with which no start ends (``START_ROWS``), such as the row of a stop; a warning of any other kind; a workload that is
    named twice or in both families, or that is no member; and a named workload beside a row that says that nothing was scaled (``MADE_NOTHING_ROWS``)
    or that nothing was to start."""
    verdict = process_reply(out, err, code)
    if isinstance(verdict, Invalid) or verdict.row not in START_ROWS or not set(verdict.warnings) <= SCALED_WARNINGS | UNCONFIRMED_WARNINGS:
        return None
    # The verdict keeps each warning once, so a workload that is named twice shows only in the number of lines.
    if len(err.splitlines()) != len(verdict.warnings) + 1:
        return None
    if verdict.warnings and verdict.row in MADE_NOTHING_ROWS | {"groups_up_nothing_to_start"}:
        return None
    scaled = frozenset(name for name in results.GROUP_WORKLOADS if f"groups_scaled_from_zero_{name}" in verdict.warnings)
    unconfirmed = frozenset(name for name in results.GROUP_WORKLOADS if f"groups_scale_not_confirmed_{name}" in verdict.warnings)
    if scaled & unconfirmed or not set(members) >= scaled | unconfirmed:
        return None
    return Reported(verdict.row, scaled, unconfirmed)


def owed_by(code: int, out: bytes | str, err: bytes | str, members: Collection[str]) -> Owed:
    """What a start command of ``members`` leaves to the run, from its own whole reply and from no read of the cluster: nothing when its end says that it
    scaled nothing (``MADE_NOTHING``); the stop of the workloads that it confirms and the name of those that it could not
    confirm when it ended in its own words (``ENDED``); and for every other reply (a lost, cut or killed one, one that contradicts itself, one that is no
    report) no stop and every member unknown."""
    reported = start_report(code, out, err, members)
    if reported is None:
        return Owed(frozenset(), frozenset(members))
    return Owed(reported.scaled, reported.unconfirmed)


def tag_names(tag: str | None, members: Collection[str]) -> frozenset[str] | None:
    """The names of a job's tag: ``none`` or members of the group, each once, joined by a comma. None for a tag that is missing, ``unknown``, empty, cut or
    names a workload that is no member."""
    if tag is None or tag == "unknown":
        return None
    if tag == "none":
        return frozenset()
    names = tag.split(",")
    if len(set(names)) != len(names) or not all(name in members for name in names):
        return None
    return frozenset(names)


def job_owes(ended: bool, left_running: str | None, not_confirmed: str | None, members: Collection[str]) -> Owed:
    """What a job that can start the group leaves to the run, from the job's own tags: ``left_running`` names the workloads that its own confirmed start scaled
    from zero and that its stop did not take to zero, and ``not_confirmed`` names the workloads that it could not confirm (an unconfirmed scale, a stop that
    was refused or not read). The run stops only what a complete record names. A job that gave no end, a tag that is missing, cut or names a workload that is
    no member, and a workload in both tags leave every member unknown and stop nothing; ``left_running`` of ``unknown`` with names in ``not_confirmed``
    leaves exactly those unknown. ``left_running`` of ``unknown`` with nothing named (its stop failed on something that is no workload of its own start,
    such as a pod of a sync that outlived the deadline) leaves every member unknown as well: no read and no cleanup of the run settles it (round 7)."""
    everything = Owed(frozenset(), frozenset(members))
    if not ended:
        return everything
    unknown = tag_names(not_confirmed, members)
    if unknown is None:
        return everything
    if left_running == "unknown":
        return Owed(frozenset(), unknown) if unknown else everything
    stop = tag_names(left_running, members)
    if stop is None or stop & unknown:
        return everything
    return Owed(stop, unknown)

"""The closed forms of the replies of the Bronze decoder job (``spark.jobs.bronze_decode``), for the runners in ``tests/e2e`` that start it, and the one rule
that says when its report of the checks is a passing one.

Its tables are Bronze signal tables, whose row counts and checksums cannot reflect an outcome. Every name in a reply (a table, a check, a guard) is one of the
names of the check plan (``spark.bronze.checks``) and of the publication (``spark.publication``). A report of the checks holds every planned check once, in the
plan's order and under its guard: a shorter, empty or other list is not read. A publication that names a guard that blocked it is not a passing one.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Collection, Mapping

from spark.bronze.checks import GUARDS, plan
from spark.bronze.library import READS
from spark.bronze.plan import MODES
from spark.bronze.tables import KIND_TABLE, TABLES
from spark.publication import BLOCKED, GUARD_BASE_MOVED, GUARD_BRANCH_MOVED, PUBLISHED, UNCHANGED
from tests.fast.closed_reply import HASH, NOTHING, Exactly, Items, ListOf, Matching, OneOf, SomeOf

TABLE_NAMES = tuple(table.name for table in TABLES)
CONTENT_KEYS = tuple(f"bronze.{name}" for name in TABLE_NAMES)
CHECK_NAMES = tuple(sorted({check.name for check in plan()}))
# The job runs the whole plan (``spark.bronze.quality.run_checks``), each check once.
PLANNED = Counter((check.table, check.name, check.guard) for check in plan())
BLOCKING_GUARDS = (*GUARDS, GUARD_BRANCH_MOVED, GUARD_BASE_MOVED)
VERSION = r"[0-9][0-9A-Za-z.+-]{0,40}"


def triples(entries: object) -> list[tuple[str, str, str]] | None:
    """The (table, name, guard) of each entry of a list of checks or of failures, in order, or ``None`` when it is not a list whose every entry names all
    three as text."""
    if not isinstance(entries, list) or not all(isinstance(item, Mapping) for item in entries):
        return None
    found: list[tuple[str, str, str]] = []
    for item in entries:
        table, name, guard = item.get("table"), item.get("name"), item.get("guard")
        if not (isinstance(table, str) and isinstance(name, str) and isinstance(guard, str)):
            return None
        found.append((table, name, guard))
    return found


def guards_hold(guards: object, failed: Collection[str] = ()) -> bool:
    """Whether a report's guards are exactly the two of the plan, each false when it is in ``failed`` and true otherwise."""
    return isinstance(guards, Mapping) and set(guards) == set(GUARDS) and all(guards[guard] is (guard not in failed) for guard in GUARDS)


def passing_problem(
    result: Mapping[str, object],
    planned: Collection[tuple[str, str, str]] = PLANNED,
    *,
    publishing: bool = False,
    head: object = None,
    destination: object = None,
) -> str | None:
    """Why a reply of the decoder job does not report a complete passing run of the checks ``planned``, as a fixed code, or ``None``.

    The reply's report must list no failure, hold exactly the planned (table, name, guard) triples, each once and passed, and say with the reply itself and
    with every guard that it passed. A reply that publishes (``publishing``, or one that holds a publication) must also hold a publication whose list of
    blockers is empty: a publication that names a guard that blocked it is not a passing one, whatever the rest of the reply says. A reply that publishes
    must also be bound to the branch: its ``checked_hash`` and the publication's ``published_hash`` must be one hash, and that hash must be ``head``, the
    head of the written or verified branch that the runner itself read from Nessie after the job. A reply without that ``head`` passes no publication.
    The branch that the publication moved or kept (``destination``) must be at that same hash in Nessie, read by the runner after the job: a reply that
    agrees with its source branch while the destination holds another commit passes nothing, and neither does one with no ``destination``."""
    checks = result.get("checks")
    if not isinstance(checks, Mapping):
        return "checks_plan"
    if checks.get("failed") != []:
        return "checks_failed"
    found = triples(checks.get("checks"))
    if found is None or Counter(found) != Counter(planned):
        return "checks_plan"
    if not all(item.get("passed") is True for item in checks["checks"]):
        return "checks_not_passed"
    if result.get("passed") is not True or checks.get("passed") is not True or not guards_hold(checks.get("guards")):
        return "checks_summary"
    publication = result.get("publication")
    if (publishing or publication is not None) and (not isinstance(publication, Mapping) or publication.get("blocked_by") != []):
        return "publication_blocked"
    if publishing:
        published = publication.get("published_hash") if isinstance(publication, Mapping) else None
        if not isinstance(published, str) or result.get("checked_hash") != published:
            return "published_hash"
        if not isinstance(head, str) or re.fullmatch(HASH, head) is None or head != published:
            return "branch_head"
        if not isinstance(destination, str) or re.fullmatch(HASH, destination) is None or destination != published:
            return "base_hash"
    return None


def checks_form() -> dict[str, object]:
    failure = {"table": OneOf(TABLE_NAMES), "name": OneOf(CHECK_NAMES), "guard": OneOf(GUARDS), "unexpected": int}
    executed = tuple(
        {"table": Exactly(check.table), "name": Exactly(check.name), "guard": Exactly(check.guard), "passed": bool, "unexpected": int} for check in plan()
    )
    return {"passed": bool, "guards": SomeOf(GUARDS, bool), "checks": Items(executed), "failed": ListOf(failure)}


def publication_form(base: str) -> dict[str, object]:
    return {
        "status": OneOf((PUBLISHED, UNCHANGED, BLOCKED)),
        "base": Exactly(base),
        "base_hash_before": (NOTHING, Matching(HASH)),
        "published_hash": (NOTHING, Matching(HASH)),
        "snapshots": SomeOf(CONTENT_KEYS, int),
        "blocked_by": ListOf(OneOf(BLOCKING_GUARDS)),
    }


def report_form(base: str, publishing: bool) -> dict[str, object]:
    """The checks of a branch and, when the job publishes, the publication (``spark.bronze.commands.branch_report``)."""
    form: dict[str, object] = {"checked_hash": Matching(HASH), "passed": bool, "checks": checks_form()}
    if publishing:
        form |= {"checks": (NOTHING, checks_form()), "publication": publication_form(base)}
    return form


def decoder_reply(branch: str, base: str, publishing: bool) -> dict[str, object]:
    """The reply of ``write`` for the branch and the base that the runner asked for, with its publication when it was asked to publish."""
    return {
        "branch": Exactly(branch),
        "branch_hash": Matching(HASH),
        "base": Exactly(base),
        "cases": ListOf(int),
        "manifest": {"key": str, "version_id": str, "sha256": Matching(HASH)},
        "tables": SomeOf(TABLE_NAMES, {"snapshot_id": int, "rows": int, "checksum": Matching(r"-?[0-9]+"), "duplicate_keys": int}),
        "parallelism": int,
        "passes": OneOf(MODES),
        "seconds": SomeOf(("check", *KIND_TABLE, "total"), float),
        "memory_limit_mib": int,
        "container_peak_mib": (NOTHING, int),
        "largest_worker_peak_mib": int,
        "library_reads": SomeOf(tuple(f"{kind}_{name}" for kind in KIND_TABLE for name in READS), int),
        "versions": {"spark": Matching(VERSION), "python": Matching(VERSION)},
        "uid": int,
        **report_form(base, publishing),
    }


def publish_reply(branch: str, base: str) -> dict[str, object]:
    """The reply of ``publish`` on a branch that exists."""
    return {"branch": Exactly(branch), **report_form(base, True)}


def checks_passed_at_branch(reply: Mapping[str, object]) -> bool:
    """Whether the checks of a ``write`` reply all passed at the hash that the reply names for its branch: the reply, its checks and both guards are exactly
    true, the reply holds exactly one passing result for each check of the plan and no other result, none is named as failed and ``checked_hash`` is
    ``branch_hash``. A runner merges the decoder's branch only then: its exit of 0 proves none of this."""
    checks, named = reply.get("checks"), reply.get("branch_hash")
    if not isinstance(checks, Mapping) or not isinstance(named, str) or reply.get("checked_hash") != named:
        return False
    guards, ran = checks.get("guards"), checks.get("checks")
    return (
        reply.get("passed") is True
        and checks.get("passed") is True
        and checks.get("failed") == []
        and isinstance(guards, Mapping)
        and set(guards) == set(GUARDS)
        and all(held is True for held in guards.values())
        and isinstance(ran, list)
        and all(isinstance(item, Mapping) and item.get("passed") is True for item in ran)
        and Counter((str(item.get("table")), str(item.get("name")), str(item.get("guard"))) for item in ran) == PLANNED
    )

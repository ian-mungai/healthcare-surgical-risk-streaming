"""A job that needs a service group declares the resource ``GroupResource`` and runs inside the group.

The resource asks the admission check, starts the group and waits for its services to be healthy before the first step. A service that ran before the job, or a
k3s workload that wanted a replica before it, is left running. The job's last step is ``stop_service_group``, with every other step wired before it: it stops
what the run started, and a stop that fails fails that step and so the run. The stop is a step because Dagster logs a resource teardown that raises and still
ends the run as a success. When a step before it fails, or the start itself fails, the stop step does not run and the resource's teardown stops what the run
started. A k3s workload is the run's to stop only when its own start confirmed that it scaled it up from zero (``start_group``'s ``scaled``: both of its reads
showed none and the API's answer to the scale showed none): a snapshot of what ran before the run can be stale, so it never decides what is stopped. The run's
tags record what the job stopped, what is left running (``left_running``: the workloads that its own start confirmed and its stop left, ``unknown`` after a
failed stop or a read that failed) and the workloads that it could not confirm (``not_confirmed``: a scale that the start could not confirm, a workload of its
own start that a stop that ended did not name as stopped, because every read of it showed zero, and after a failed stop the workloads of its own start that
still want or show a replica or whose state was not read), which a caller leaves running. The log says that the record
is in the tags only after the tag write succeeded. One failure is logged as one row of the result table: the stop step's boundary logs the failure of its stop,
the resource logs a failure of its start or of a teardown that runs by itself, and a teardown that fails after another failure adds no row and leaves that
failure as it is. A run in the always-on group stops nothing and records what it started that still runs. A run that selects steps must select
``stop_service_group`` with at least one other step, or it is refused before the group is touched: without the stop step a failed stop would not fail the run,
and the stop step alone, as a re-execution from a failed stop selects it, would take what the earlier run left up for a service that ran before it. The job's
log holds fixed text only: no group, service, state or figure of the admission check (lead rule E3); the run's tags hold what was stopped and what is left
running, and the stop step fails through ``fixed_failure``. Every wait has a deadline, and a failure names the service and holds no text of a container. The
job must use the in-process executor: the resource is set up once for the whole run.
"""

import contextlib
import os
from collections.abc import Generator

from dagster import ConfigurableResource, Failure, In, InitResourceContext, Nothing, OpExecutionContext, op
from pydantic import PrivateAttr

from scripts import results
from scripts.held_output import describe
from scripts.ingestion.notice import FixedTextError, Refusal
from scripts.stack.group_errors import FixedGroupError
from scripts.stack.groups import (
    ALWAYS_ON_GROUPS,
    GroupError,
    GroupWaits,
    Settings,
    find_group,
    no_log,
    read_states,
    running_services,
    settings_from_environment,
    start_group,
    stop_group,
    wanted_workloads,
)
from scripts.stack.groups_k3s import SCALED, control_from_environment
from scripts.stack.limits import Limits, load_limits

from .op_failure import fixed_failure, log_failure

TAG_PREFIX = "surgical_risk/group"
TAG_VALUE_LIMIT = 250
NOTHING = "none"
STOP_STEP = "stop_service_group"
GROUP_UP = "the service group is up and its services are healthy"
GROUP_RECORDED = results.TABLE["groups_record_written"].advice


def current_settings() -> Settings:
    return settings_from_environment(k3s=control_from_environment(os.environ))


def tag_text(names: list[str] | tuple[str, ...]) -> str:
    return (",".join(names) or NOTHING)[:TAG_VALUE_LIMIT]


def refuse_partial_selection(context: InitResourceContext, group: str) -> None:
    """Raise ``FixedGroupError`` for a run whose selected steps are not the stop step with at least one other step. A run with no selection runs the whole
    job."""
    run = context.dagster_run
    if run is None:
        return
    selected = run.step_keys_to_execute if run.step_keys_to_execute is not None else run.resolved_op_selection
    if selected is None or (STOP_STEP in selected and set(selected) != {STOP_STEP}):
        return
    row = "groups_partial_selection" if group in ALWAYS_ON_GROUPS else "groups_partial_selection_stop_first"
    raise FixedGroupError(results.TABLE[row].advice)


def fixed_error(failed: Exception) -> Exception:
    """The fixed failure of the resource, with no chained error: raised after the handler, it keeps no error that it replaced as its cause or its context,
    which Dagster would show."""
    if isinstance(failed, GroupWaits):
        # The row of the command's own wait, for memory or for the Spark slot (``scripts.stack.groups``): the error stays a wait.
        failed.args = (results.TABLE["groups_waits_slot" if failed.decision.slot_holders else "groups_waits_memory"].advice,)
    elif str(failed) not in results.BY_ADVICE:
        failed = FixedGroupError(results.TABLE[describe(failed)].advice)
    failed.__cause__ = None
    failed.__context__ = None
    return failed


def logged_failure(context: InitResourceContext, failed: Exception) -> Exception:
    """``fixed_error`` with its one line logged at error level, for a failure that leaves the resource itself."""
    failed = fixed_error(failed)
    log_failure(context.log, str(failed))
    return failed


class GroupResource(ConfigurableResource):
    """The service group that a job needs, with the deadlines of its waits in seconds."""

    group: str
    wait_seconds: float = 600.0
    start_deadline_seconds: float = 300.0
    stop_deadline_seconds: float = 120.0
    _held: tuple[Settings, Limits, frozenset[str], list[str], list[str]] | None = PrivateAttr(default=None)

    def services_ready(self) -> bool:
        """Whether every service of the group is ready now: the regular container of each Compose service runs and is healthy, or has no health check, and
        the k3s control reports a ready replica of each k3s workload that a start scales (``SCALED``; a job pod is started by Airbyte, not by the group). A
        group with such workloads and no k3s control is not ready."""
        settings = current_settings()
        found = find_group(load_limits(settings.limits_file), self.group)
        states = read_states(settings, regular=True)
        if not all(name in states and states[name].ready for name in found.compose):
            return False
        scaled = sorted(name for name in found.k3s if name in SCALED)
        if not scaled:
            return True
        return settings.k3s is not None and set(scaled) <= settings.k3s.running(scaled)

    @contextlib.contextmanager
    def yield_for_execution(self, context: InitResourceContext) -> Generator[GroupResource]:
        refuse_partial_selection(context, self.group)
        # The k3s workloads that the start confirms and those that it cannot confirm: the snapshot below can be stale, so the stop of a k3s workload goes by
        # these and by nothing else.
        scaled: list[str] = []
        unconfirmed: list[str] = []
        # Dagster shows the text of an exception that leaves a resource, so every failure before the job's steps leaves as fixed text: fixed advice as it
        # is (the group waits for memory, for one), any other error through describe_error, which shows its closed codes. That text is also logged at error
        # level, the one event that a stack runner compares whole (lead rule E6).
        failed: Exception | None = None
        try:
            settings = current_settings()
            limits = load_limits(settings.limits_file)
            # A workload that wanted a replica before the run, ready or not, is not the run's own, so the run's stop leaves it.
            self._held = (settings, limits, running_services(settings, limits) | wanted_workloads(settings, limits), scaled, unconfirmed)
        except FixedTextError as error:
            failed = error
        except Exception as error:  # noqa: BLE001 - every other error leaves as the row of its class
            failed = error
        if failed is not None:
            raise logged_failure(context, failed)
        try:
            try:
                start_group(
                    settings,
                    self.group,
                    wait_seconds=self.wait_seconds,
                    deadline_seconds=self.start_deadline_seconds,
                    log=no_log,
                    scaled=scaled,
                    unconfirmed=unconfirmed,
                )
            except FixedTextError as error:
                failed = error
            except Exception as error:  # noqa: BLE001 - every other error leaves as the row of its class
                failed = error
            if failed is not None:
                raise logged_failure(context, failed)
            context.log.info(GROUP_UP)
            yield self
        except BaseException:
            # The failure that is already leaving is the one result: what the teardown then fails on adds no row and does not replace it.
            with contextlib.suppress(Exception):
                self.stop_what_this_run_started(context)
            raise
        else:
            try:
                self.stop_what_this_run_started(context)
            except Exception as error:  # noqa: BLE001 - Dagster shows what leaves a resource, so every error leaves as its row, after the handler
                failed = error
            if failed is not None:
                raise logged_failure(context, failed)

    def stop_what_this_run_started(self, context: InitResourceContext | OpExecutionContext) -> None:
        """Stop the group once: a call after a stop that ended, with or without its failure, does nothing, so the teardown keeps the stop step's record."""
        if self._held is None:
            return
        try:
            self.close(context, *self._held)
        except GroupError:
            self._held = None
            raise
        self._held = None

    def close(
        self,
        context: InitResourceContext | OpExecutionContext,
        settings: Settings,
        limits: Limits,
        before: frozenset[str],
        scaled: list[str],
        unconfirmed: list[str],
    ) -> None:
        """Stop what this run started, write the run's record of what was started and what is left running, then raise if the stop or the record failed. A
        stop with one problem raises that problem's own row, and with two the row of an incomplete stop. A failed stop is the failure also when the record's
        write failed after it. The caller logs the failure. The k3s workloads that the stop reaches are those that the run's own start confirmed that it scaled
        up from zero (``scaled``): every other one of the group is kept, whatever the snapshot ``before`` showed."""
        problems: list[str] = []
        failed: Exception | None = None
        stopped: tuple[str, ...] = ()
        refused: list[str] = []
        uncredited: frozenset[str] = frozenset()
        left: list[str] | None = None
        stop_failed = False
        group = find_group(limits, self.group)
        mine = frozenset(scaled)
        if self.group not in ALWAYS_ON_GROUPS:
            try:
                stopped = stop_group(
                    settings,
                    self.group,
                    keep=(before | frozenset(group.k3s)) - mine,
                    deadline_seconds=self.stop_deadline_seconds,
                    log=no_log,
                    refused=refused,
                )
                uncredited = mine - set(stopped)
            except GroupError as error:
                problems.append(describe(error))
                stop_failed = True
        try:
            # What a Compose service of the group has left running is read as before; a k3s workload is the run's own only when its start confirmed it.
            left = sorted(name for name in running_services(settings, limits) - before if name not in group.k3s)
        except GroupError as error:
            problems.append(describe(error))
        own_live: set[str] = set()
        own_unread: set[str] = set(mine)
        if mine and settings.k3s is not None:
            try:
                live, unread = settings.k3s.observe(sorted(mine))
                own_live, own_unread = set(live) & mine, set(unread) & mine
            except GroupError as error:
                problems.append(describe(error))
        left = sorted({*left, *own_live}) if left is not None and not stop_failed and not own_unread else None
        # The workloads that the job could not confirm are named and never stopped: the scales that its start could not confirm and each workload whose stop
        # was refused or failed, whatever a read shows now (a read can be a stale one), each one of its own start that a stop that ended did not name as
        # stopped (every read of it showed zero), and after a failed stop or a read that failed those of its own start that still want or show a replica or
        # whose state was not read.
        named = set(unconfirmed) | set(refused) | uncredited
        not_confirmed = sorted(named | own_live | own_unread) if left is None else sorted(named)
        if context.dagster_run is not None and context.instance is not None:
            tags = {
                f"{TAG_PREFIX}/{self.group}/stopped": tag_text(stopped),
                f"{TAG_PREFIX}/{self.group}/left_running": "unknown" if left is None else tag_text(left),
                f"{TAG_PREFIX}/{self.group}/not_confirmed": tag_text(not_confirmed),
            }
            try:
                context.instance.add_run_tags(context.dagster_run.run_id, tags)
            except Exception as error:  # noqa: BLE001 - the tag storage's error leaves as the row of its class, after the handler
                failed = error
            else:
                context.log.info(GROUP_RECORDED)
        if problems:
            row = problems[0] if len(problems) == 1 else Refusal.GROUP_STOP_INCOMPLETE.value
            raise FixedGroupError(results.TABLE[row].advice)
        if failed is not None:
            raise fixed_error(failed)


@op(name=STOP_STEP, ins={"after": In(Nothing)})
@fixed_failure(Failure)
def stop_service_group(context: OpExecutionContext, group: GroupResource) -> None:
    """The last step of a job that has a group resource: wire every other step of the job into ``after``."""
    group.stop_what_this_run_started(context)

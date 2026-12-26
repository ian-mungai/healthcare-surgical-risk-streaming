"""Mark what a command can create at its admitted launch, for a runner of the minimal form (``tests.fast.run_registry``).

Failure modes (written before the code), each with the rule that closes it.

1. The mark is made before the command is submitted, and the stop rule then refuses the command (a stop while its program is found), so the run counts as sent
   what no process ever asked for, and a sweep could claim it. Closed: the mark is made only as the launch's own process is started, which under a stop rule
   is after the controller admitted it (``run_save.AdmittedPopen``).
2. The program cannot be started, and the mark stays. Closed: a start that provably never ran the program takes the mark back: an exception before the fork
   (an argument that no process can take, a stop), or the error that the child reported back before its program ran (``Popen`` reaps that child before it
   raises the error).
3. A process that started loses its reply (its deadline, a stop that ends it, an error while it is read), or the parent fails after the fork (an allocation
   failure, an interrupt, a failed handshake with the child), and the mark is taken back, so what it made is never proved. Closed: once the child exists and
   reported no start error, nothing takes the mark back.
4. Two launches share one mark or one admission state: another thread's command (the joined stack's sampler, a second submit at once) makes this launch's
   mark, takes it back, or ends its block. Closed: each launch holds its own state, in its own thread, made per call and never shared; only a process that
   this thread starts inside the launch's block counts for it, and the innermost block of a thread owns its process.
5. The last launch to end puts the start back while another thread's command is inside the hook, which then finds no start to call. Closed: each hook that
   is put in place holds the start that it replaced, and nothing that it holds is removed.
6. The parent fails after the fork (an allocation failure, an interrupt) and its child runs on, unreaped, so what it makes after the finalization is never
   proved or removed. Closed: the child of such a start is stopped with its process group and reaped before the error goes on; its mark stays.
7. The parent reaps a child that exited 0 and then fails, and the reaped child counts as one that never ran. Closed: only the child's own report of a start
   error, which it writes before its program could run, proves that it never ran; a reaped child keeps its mark.
8. A stop comes while the hook is put in or put back, and leaves it half in place or a launch counted that never ends: the next launch wraps the hook in
   itself and no command can start, or the finalization waits for that launch to its deadline and never reads back. A stop that another thread receives
   (a sampler's) runs its handler in the main thread whatever the main thread blocks. Closed: the stop rule never raises in the code that changes the hook
   (``run_save.HELD_CODES``), and the main thread blocks the stop signals there too; the launch is counted by one call, the append of its own token, after
   the hook is in place, so a launch is counted out exactly when it was counted in; and the hook is put in and put back from the start of ``Popen`` itself
   (``native``), so a hook left in place still works.
9. A one-off's name is taken when it launches (an earlier one-off of the run, or another create of the same name), and the run claims the resource of
   that name by its label. Closed: a one-off launches only after a read shows its name free (``launched_one_off``). The read is an answer only when it
   exits as Docker answers, its standard error is empty and its reply is whole: anything else refuses the launch.

Design M4 (owner, Dec 5 2026), the one launch path of every runner (``launch``):

10. A runner launches under a name that it did not register, or that a read did not show free, or by a path of its own. Closed: ``launch`` takes the
    registered entries of every name that the command makes, reads each name that the run did not mark free yet by the one shared rule
    (``run_registry.name_free``) and refuses the whole launch, before anything is sent or marked, unless each read shows its name free; it then writes each
    free mark (``Registry.clear``) and only then sends, as one counted launch (``settled``). ``tests.fast.launch_scan`` fails on any launch command of a
    runner that does not go through it.
11. A read of a name times out or cannot run, and the launch goes on. Closed: any error of a read refuses the launch as ``NameTaken``.
12. A one-off of a Compose service (``docker compose run --no-deps``) makes the project's network or a volume that no read showed free, or launches
    into a project that the run never registered, so that nothing of it is read or removed. Closed: ``launch_one_off`` takes the network and the volumes
    that the run registered for the project (as ``launch_up`` does), refuses a project with no registered network and launches them through ``launch``.
13. A name of the run's Compose project is found taken and a later command of the project that does not name it (a one-off, another service's ``up``, a
    new one-off container) still launches into a project that is not the run's. Closed: ``launch`` refuses every launch that carries the label of a
    Compose project with a refused name.
14. A one-off of a deployed project, whose network and volumes are not the run's, makes one that is missing: no registry entry names it, so nothing
    removes it and the read-back says clean. Closed: ``launch_deployed_one_off`` sends only when a whole, clean read shows every network and named volume
    that the command can create already there, and ``launch`` refuses to launch nothing.
15. Admission re-implements how Compose reads a free-form command, so the command that was checked and the command that is sent drift apart (round 5, the
    class of the fifth rejection). Closed (rule M4.3): a runner passes no Compose or Docker word to a launch. It passes typed values
    (``tests.fast.compose_model``) and ``launch_one_off`` and ``launch_deployed_one_off`` build the command, read Compose's own resolved model of the files
    that the command passes (``compose config <service>``, which holds the networks and volumes of that service and the services that it waits for, and no
    other), admit that model and give the built command to ``send``.
16. The reads of the admission end before the send starts, so the seal, which the finalization sets after ``settled`` returns, comes in between, or comes
    while the Spark slot is read after the checks. Closed: the reads and the send are one counted launch (``hooked``), and the start of each launch's own
    process refuses once the registry is sealed (``Launch.guard``, tested at the process start itself).
17. The send runs another command than the admitted one (an option that the runner added). Closed first by a match of the words of a free-form command
    (round 5), which a wrapper or a variant got past (the sixth rejection); now by items 20 to 22 below (rule M4.4): the guard accepts only the helper's own
    frozen commands (``CommandChanged``).
18. A network or volume that exists with another configuration is recreated by Compose, which removes a network that other containers use, and an orphan
    container of the project is removed by ``--remove-orphans`` or ``COMPOSE_REMOVE_ORPHANS``. Closed: a managed resource of the model whose recorded
    ``com.docker.compose.config-hash`` differs from the one that Compose computes (``compose_model.config_hash``), and any container of the project whose
    service the project does not declare, refuse the launch before it is sent.
19. The run's own project launches a network or volume that it did not register, or mounts a volume or folder that it did not make. Closed: each managed
    resource of the model is a registered name of the project, each mount is a registered volume or a folder that the run made and that is there.

Rule M4.4 (owner, Dec 9 2026, "B"; the sixth rejection of the free-form guard):

20. The guard matched the words of a free-form command, so a wrapper (``env``, ``sh -c``, ``sudo``, ``timeout``, ``nice``), an option before ``compose``,
    ``docker-compose``, a whitespace or case variant or an extra word passed it, and a send could carry another environment (``COMPOSE_PROFILES``,
    ``COMPOSE_ENV_FILES``). Closed: the helper builds one frozen ``compose_model.Built`` for each launch (the program, every word and the closed environment
    of the run context) and the guard accepts a process inside the launch only when it is equal to one of the helper's own commands (``Built.matches``) or is a
    plain Docker read of a fixed form (``PLAIN_READS``). No variant is matched: whatever is not equal is refused (``CommandChanged``).
21. Admission reads Compose's model with other inputs than the send. Closed: the model, the service list and the send are built from one ``ComposeTarget`` and
    carry one environment; ``compose_model.execute`` starts each with exactly it; a ``.env`` file or an ``env_file`` that the target did not name is refused.
22. The model is read before the seal check and outside the counted launch (``launch_one_off``, ``launch_up`` with a target). Closed: ``admitting`` opens the
    counted launch, checks the seal and only then lets a read of the model go (``read_model``, ``check_orphans``, ``check_present`` refuse outside it).

Rule M4.2 (lead, after the third rejected round of design M4), finding H1, "the cleanup reports clean before a launch settled":

23. A launch's command is cut after its process started and the engine still makes its names after the cleanup read them absent, or the process ends during
    the command and leaves no trace of the launch. Closed: each counted launch (``counted``) is pending in the run registry's launch ledger before its
    command is sent (``Registry.launch_sent``) and ends with one confirmed state (``Registry.launch_ended``): ``returned`` when the send came back with its
    own answer, ``unstarted`` when no process that can create anything started inside it (a plain Docker read, of ``PLAIN_READS``, creates nothing), else
    ``lost`` (the send raised after such a process started, or its answer is a client that a signal ended). A process counts for every open launch of its
    thread, also one that a launch opened inside the send started (``Launch.ran``). The registry keeps a pending launch unsettled, and a lost one until its
    names were seen and then proved absent, and the cleanup is inconclusive until then (``run_registry`` failure mode 23). An image tag is the exception: a run
    keeps its tags (owner decision B, Dec 15 2026), so a lost build of one is settled with no read of it. The slot ledger of the Spark one-offs
    (``slot_teardown.SlotLaunches``) has the same form: a durable pending line before the send, and only its own answer or a seen-then-gone read as proof.
    It is not used here as it is, because it proves one container of a fixed name by its owner label in the teardown journal, while a launch here makes
    several registered names, whose free marks and removals the registry already holds.

Round 4 of built images (lead, after the third rejected review), finding class "settlement decided by a signal of one step instead of one run-wide durable
record that every later step reads":

24. A launch is settled from what its command raised, answered or caught (a ``ProcessGroupSurvived`` in a cause or handled, a retry, a thread's watch of the
    launcher), so a process that may still run, a build's or a label reader's, is taken for gone: the cleanup reads clean, a stop leaves a watch attached, an
    error clears a count. Closed: the launch records each process that started inside it, a plain Docker read too
    (``Launch.children``), and writes its outcome line only when none of them, and no process of its group, may still run (``may_still_run``: the state of the
    machine, not an exception). Whatever the command did, a launch with such a process has no outcome line: ``Registry.awaiting`` holds, nothing of it is
    removed in this sweep or a later one, and the cleanup is inconclusive. Nothing is attached to the thread but the launch's own state, which ``opened``
    takes out.

Round 5 of built images (lead, after the fourth rejected review), finding class "a Docker process of the run that no counted launch holds":

25. Round 4 counted the build and the cleanup's settling reads, but other Docker processes of the same run started outside the ledger: the removal loop's reads
    and retries, the free-name check of a launch, the read of a typed one-off's Compose model, the orphan and presence reads. A survivor of any of them left no
    pending launch, so the cleanup read clean while a client of the run still ran, and a retry started beside it; and a client that a signal ended (a negative
    exit code that a command passed on as a bare number) was read as a return. Closed: every Docker process that a run starts is one of a counted launch
    (``counted``): the reads of a launch's admission and its free-name check are its ``before`` step, which one launch holds with the send
    (``counted(before=...)``, a refusal there is ``unstarted``), and any other read or removal is its own counted launch of no name (``reading``), or part
    of the counted launch that this thread holds already. A launch whose process may still run has no outcome line (failure mode 24), and a read whose
    process may still run is no answer: the launch is withheld (``unconfirmed``). A retry never starts while a process of the run may still run
    (``may_run``). A negative exit code is a lost reply as a bare number too (``lost_reply``). ``tests.fast.test_counted_docker_calls`` fails on a Docker
    call of this module, of ``run_registry`` or of ``image_tag`` that does not go through ``counted``. The legacy marks of the runners that are not on the
    ledger yet (``dispatched``, ``marked_at_launch``, ``change_at_start``) are the only exception, listed there with the reason.

Round 6 of built images (lead, after the fifth rejected review), finding class "settlement decided on a side path outside the one ledger":

26. Round 5 settled on three side paths: a launch line that could not be written let a removal run as it was, with no launch to hold its reader and no ledger to
    stop its retry; a wrapper of the cleanup's commands (``reading``) kept the real reply aside and handed ``counted`` none, so a client that a signal ended
    was recorded as returned; and the read-back of a sealed registry started processes that no record held, so a clean reply of a client that outlived its
    kill saved a pass. Closed by three rules. (1) ``counted`` is the only place that classifies the end of a launch, and it always gets the real reply,
    exit status included: the reply of the step of a top-level ``reading`` is the send's reply, and the reply of each command that a step starts inside a
    counted launch is handed to the launch it runs in (``noted``, ``Launch.replies``); ``tests.fast.test_counted_docker_calls`` fails on a launch line or a
    classification outside ``counted``. (2) A launch line that cannot be written starts nothing: ``reading`` raises ``RegistryWriteError``, no removal and no
    retry runs, the name stays, and the cleanup is inconclusive. (3) A process of a sealed registry's read-back is held by the run's in-memory record
    (``recorded``, ``LEFT``), and the finalization saves a pass only when no process of the ledger or of that record may still run (``may_run``).

It hooks the start of a process (``subprocess.Popen._execute_child``, which returns only once the program runs) while any launch is open, and puts it back
when the last one ends. ``settled`` waits until no launch of any thread is open, so the finalization of a minimal run sweeps what they made.
"""

from __future__ import annotations

import contextlib
import functools
import inspect
import itertools
import math
import os
import re
import signal
import subprocess
import threading
import time
import weakref
from collections.abc import Callable, Collection, Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from scripts import process
from tests.fast import compose_model, docker_gate, run_registry, run_save
from tests.fast.tool_reply import passed_deadline

Undo = Callable[[], None]
# The class whose start every launcher's process goes through, whatever stands in for ``subprocess.Popen`` (the stop rule's ``AdmittedPopen`` is a subclass).
BASE: Any = subprocess.Popen
# How long the group of a program that ended may still answer as one that runs, until the system has taken its last ended process away (``may_still_run``).
GROUP_END_SECONDS = 2.0
GROUP_ASK_SECONDS = 0.01


@dataclass(eq=False)
class Launch:
    """One launch's own state: its mark, the undo of a mark that was made, and whether its process started."""

    mark: Callable[[], Undo]
    undo: Undo | None = None
    started: bool = False
    # Called once, before the launch's own first process starts (and before its mark): it raises to refuse that start (the seal, ``counted``).
    guard: Callable[[], None] | None = None
    # The helper's own commands of the launch: no process starts inside it unless it is one of these or a plain Docker read (``CommandChanged``).
    exact: tuple[compose_model.Built, ...] | None = None
    # Whether a process that can create anything (any but a plain Docker read) started inside the launch, or inside a launch opened in it (failure mode 23).
    ran: bool = False
    # Each process that started inside the launch, or inside a launch opened in it, a plain Docker read too (failure mode 24): the launch's own record of the
    # programs whose end it must be able to confirm, whatever its command raised, handled or answered.
    children: list[Any] = field(default_factory=list)
    # The number of the launch's line in the run registry's ledger (``counted``), or None for a launch that holds no line (``admitting``, a legacy mark).
    ledger: int | None = None
    # The real reply of each command that a step started inside the launch handed back (``noted``): ``counted`` classifies the end of the launch from them too.
    replies: list[object] = field(default_factory=list)

    def restart(self) -> None:
        """Begin the launch's send after its ``before`` step: the guards run again at the send's first process (the seal may have come meanwhile) and only the
        send's processes count as ran. The processes of the earlier step stay in ``children``: a survivor of them still holds the launch pending."""
        self.ran, self.started, self.undo = False, False, None

    def unconfirmed(self) -> bool:
        """Whether a process that started inside the launch, or the process group that it leads, may still run (``may_still_run``)."""
        return any(may_still_run(child) for child in self.children)

    # The endpoint of the run record, which every Docker process inside the launch names (``run_registry`` failure mode 28), or empty for a launch with no
    # Docker command.
    daemon: str = ""
    # Whether the run record of the launch has a Docker step gate (``docker_gate.Gate``): then only the gate starts a process inside it (rule G1).
    gated: Callable[[], bool] = lambda: False


OWN = threading.local()
HOOK = threading.Lock()
# Notified each time a launch ends (``settled``).
ENDED = threading.Condition(HOOK)
# The token of each open launch: a launch is counted in and out by one call each.
OPEN: list[object] = []


def own_launches() -> list[Launch]:
    if not hasattr(OWN, "launches"):
        OWN.launches = []
    launches: list[Launch] = OWN.launches
    return launches


@contextlib.contextmanager
def asked_until(deadline: float, clock: Callable[[], float] = time.monotonic) -> Iterator[None]:
    """A part of a cleanup of this thread that ends at the moment ``deadline`` of ``clock``: every question of ``may_still_run`` in it ends by then, and no
    removal of the shared cleaner starts after it (``out_of_time``). The moment is kept as it is and read against its own clock each time, never turned into a
    duration, so the time that the caller spends before the block does not move it. A block inside another one keeps the earlier end."""
    before: tuple[tuple[float, Callable[[], float]], ...] = getattr(OWN, "asked_by", ())
    OWN.asked_by = (*before, (deadline, clock))
    try:
        yield
    finally:
        OWN.asked_by = before


def time_left() -> float | None:
    """The seconds until the earliest end of the ``asked_until`` blocks that this thread is in, or None outside one."""
    ends: tuple[tuple[float, Callable[[], float]], ...] = getattr(OWN, "asked_by", ())
    return min((deadline - clock() for deadline, clock in ends), default=None)


def out_of_time() -> bool:
    """Whether the time of this thread's ``asked_until`` has ended."""
    left = time_left()
    return left is not None and left <= 0


def may_still_run(child: Any) -> bool:
    """Whether the program that the process object ``child`` started, or a process of the group that it leads (the launcher starts each program in a session of
    its own, so the group is the child's pid), may still run: the program is not reaped, or the engine of the machine still holds a process of its group. The
    state of the machine decides, never an exception or what a command answered. A group that is gone, and a process that was never a group's leader, give
    ``False``; a process id that another group took since is read as the old group still running, which keeps a launch pending and never settles one. The
    group of a program that was reaped is asked again for about ``GROUP_END_SECONDS``: right after its last process ended it can still answer as one that
    runs, or (macOS) with a permission error. Only the answer that it is gone ends the question early. Inside ``asked_until`` the question ends with the
    time that the caller has left, and a group that is not gone by then may still run."""
    pid = getattr(child, "pid", None)
    if type(pid) is not int or pid <= 0:
        return False
    poll = getattr(child, "poll", None)
    if callable(poll) and poll() is None:
        return True
    # The asks are counted and no clock is read here: only the caller's own deadline (``time_left``) governs a time.
    for pauses_left in range(math.ceil(GROUP_END_SECONDS / GROUP_ASK_SECONDS), -1, -1):
        try:
            os.killpg(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            pass
        left = time_left()
        if not pauses_left or (left is not None and left <= 0):
            break
        time.sleep(GROUP_ASK_SECONDS if left is None else min(GROUP_ASK_SECONDS, left))
    return True


def unconfirmed() -> bool:
    """Whether a process that the innermost open launch of this thread started, or the group that it leads, may still run (``Launch.unconfirmed``): a step of
    a launch asks it before it removes anything that such a process could still make."""
    launches = own_launches()
    return bool(launches) and launches[-1].unconfirmed()


def ledgered() -> bool:
    """Whether this thread holds an open counted launch (one with a line in the ledger): a Docker process that it starts is counted there."""
    return any(launch.ledger is not None for launch in own_launches())


# The launches of a run that ended with a process that may still run, so with no outcome line, by registry: a retry of the same process asks it (``may_run``).
LEFT: weakref.WeakKeyDictionary[run_registry.Registry, list[Launch]] = weakref.WeakKeyDictionary()


def may_run(registry: run_registry.Registry) -> bool:
    """Whether a Docker process of this run, in the innermost open launch of this thread or in a launch of the run that ended with no outcome line because of
    it, may still run (``Launch.unconfirmed``). No retry of a step starts while it does."""
    return unconfirmed() or any(launch.unconfirmed() for launch in LEFT.get(registry, ()))


def never_ran(child: Any, error: BaseException, original: Any) -> bool:
    """Whether the program of a start that raised provably never ran: no child was made (the fork never returned one), or the child reported a start error
    back before its program could run (the error pipe that ``original``, the start of ``Popen``, read holds its report). A child that the parent reaped
    after it exited, or that runs on after an error of the parent, did run."""
    if getattr(child, "pid", None) is None:
        return True
    code = getattr(original, "__code__", None)
    trace = error.__traceback__
    while trace is not None:
        if trace.tb_frame.f_code is code:
            return bool(trace.tb_frame.f_locals.get("errpipe_data"))
        trace = trace.tb_next
    return False


def stop_child(child: Any) -> None:
    """Stop the child that an error of its parent left running, through the one cleanup engine (``process.stop_group``): it is killed by its own process ID
    and reaped, within the launcher's deadline, and no process group is signalled. A child that the parent reaped is left as it is. A process of its session
    that may be left does not replace the parent's error: the launch stays unconfirmed (``Launch.unconfirmed``)."""
    if getattr(child, "returncode", None) is not None:
        return
    with contextlib.suppress(process.ProcessGroupSurvived):
        process.stop_group(child)


class CommandChanged(RuntimeError):
    """A process was about to start inside a launch that holds the helper's own commands, and it is none of them: nothing of it is started."""


# The Docker commands that are no Compose command and that the steps of a launch start: the listings and inspects of a name, and the stop and removal of the
# Spark slot's container. A process of one of these forms is the program ``docker`` and these words first, whatever follows.
PLAIN_READS = (
    ("ps",),
    ("container", "ls"),
    ("container", "inspect"),
    ("container", "stop"),
    ("container", "rm"),
    ("volume", "ls"),
    ("volume", "inspect"),
    ("network", "ls"),
    ("network", "inspect"),
    ("image", "ls"),
    ("image", "inspect"),
)


def plain_read(argv: object) -> bool:
    """Whether the process words ``argv`` are a plain Docker read: the program ``docker`` and then one of ``PLAIN_READS``, with nothing before it but, in a
    read that the Docker step gate starts, the gate's own daemon option (``--host`` and the record's endpoint, rule G1)."""
    if not isinstance(argv, (list, tuple)) or not argv or any(type(word) is not str for word in argv):
        return False
    rest = tuple(argv[1:])
    if docker_gate.gate_starting() and rest[:1] == ("--host",):
        rest = rest[2:]
    return os.path.basename(argv[0]) == "docker" and any(rest[: len(form)] == form for form in PLAIN_READS)


def allowed(exact: tuple[compose_model.Built, ...], argv: object, env: object) -> bool:
    """Whether a process with the words ``argv`` and the environment ``env`` is one of the helper's own commands ``exact``, equal to it, or a plain read."""
    return any(built.matches(argv, env) for built in exact) or plain_read(argv)


def given_to(start: Any, args: tuple[Any, ...], kwargs: dict[str, Any]) -> dict[str, Any]:
    """The arguments that ``Popen``'s start ``start`` was given, by name."""
    return dict(inspect.signature(start).bind(*args, **kwargs).arguments)


def check_exact(launches: list[Launch], given: dict[str, Any]) -> None:
    """Refuse the start of a process in an open launch of this thread that holds the helper's commands, unless it is one of them (rule M4.4). The words and the
    environment are those that ``Popen`` was given (``given``), so a wrapper, a shell, a program other than the first word, an extra word and another
    environment are each no match."""
    held = [launch.exact for launch in launches if launch.exact is not None]
    if not held:
        return
    argv, env = given.get("args"), given.get("env")
    if given.get("shell") or given.get("executable") is not None or not all(allowed(exact, argv, env) for exact in held):
        raise CommandChanged("a process that is none of the helper's commands was about to start inside its launch: nothing of it is started")


# The round 6 check of a run that has no Docker step gate (a runner that is not on ``docker_gate`` yet): the programs that reach a Docker daemon themselves,
# and the global options of the Docker CLI that take a value of their own.
DOCKER_PROGRAMS = ("docker", "docker-compose")
VALUED_OPTIONS = ("--config", "-l", "--log-level", "--tlscacert", "--tlscert", "--tlskey")
DAEMON_OPTIONS = ("-H", "--host", "-c", "--context")


def options_of(words: Sequence[str]) -> Iterator[tuple[str, str]]:
    """Each global option of a Docker command line with its value (empty for none): the words before its first word that is no option."""
    rest = iter(words)
    for word in rest:
        if not word.startswith("-"):
            return
        name, equals, value = word.partition("=") if word.startswith("--") else (word[:2], word[2:], word[2:])
        if not equals and name in (*DAEMON_OPTIONS, *VALUED_OPTIONS):
            value = next(rest, "")
        yield name, value


def assignments_of(words: Sequence[str]) -> tuple[dict[str, str], list[str]]:
    """The variables that ``env`` sets before its program, and the program with its words. Options of ``env`` are skipped."""
    variables: dict[str, str] = {}
    for index, word in enumerate(words):
        name, equals, value = word.partition("=")
        if equals and not word.startswith("-"):
            variables[name] = value
        elif not word.startswith("-"):
            return variables, list(words[index:])
    return variables, []


def check_daemon(endpoint: str, given: dict[str, Any]) -> None:
    """Refuse the start of a process inside a launch that would reach another Docker daemon than ``endpoint``, the one of the run record (``DaemonChanged``):
    a Docker CLI whose environment names another daemon, none, a context or TLS settings, one with a daemon option of another value, and Docker under ``sudo``,
    which resets the environment, without the endpoint in its own words. Any other program is refused only for a ``DOCKER_HOST`` of another value."""
    argv = given.get("args")
    words = [os.fsdecode(word) for word in argv] if isinstance(argv, (list, tuple)) else [os.fsdecode(argv)] if argv is not None else []
    env = given.get("env")
    variables = dict(os.environ) if env is None else {os.fsdecode(key): os.fsdecode(value) for key, value in env.items()}
    named = variables.get("DOCKER_HOST")
    program = os.path.basename(words[0]) if words else ""
    under_sudo = program == "sudo"
    if under_sudo:
        words = words[1:]
        while words and words[0].startswith("-"):
            words = words[1:]
        named = None
        program = os.path.basename(words[0]) if words else ""
    if program == "env":
        # An option of env (``-u DOCKER_HOST``, ``-i``, ``--unset``, ``-S``) changes the environment out of sight, and Docker under env is never the gate's
        # form (round 7, Sol's finding 2): either is refused, whatever variables follow.
        if any(word.startswith("-") for word in itertools.takewhile(lambda word: word.startswith("-") or "=" in word, words[1:])):
            raise run_registry.DaemonChanged("a process of a launch changes its environment by an option of env: it is not started")
        given_by_env, words = assignments_of(words[1:])
        if words and os.path.basename(words[0]) in DOCKER_PROGRAMS:
            raise run_registry.DaemonChanged("a Docker command of a launch is wrapped in env: it is not started")
        variables = {**({} if under_sudo else variables), **given_by_env}
        named = variables.get("DOCKER_HOST")
        program = os.path.basename(words[0]) if words else ""
    if program not in DOCKER_PROGRAMS:
        if named is not None and named != endpoint:
            raise run_registry.DaemonChanged("a process of a launch names another Docker daemon than the run record: it is not started")
        return
    options = list(options_of(words[1:]))
    hosts = [value for name, value in options if name in ("-H", "--host")]
    selected = hosts[-1] if hosts else named
    other = selected != endpoint or any(value != endpoint for value in hosts)
    context = any(name in ("-c", "--context") for name, _ in options) or (not hosts and bool(variables.get("DOCKER_CONTEXT")))
    tls = any(name.startswith("--tls") for name, _ in options) or (not under_sudo and any(variables.get(key) for key in run_registry.TLS_VARIABLES))
    if other or context or tls:
        raise run_registry.DaemonChanged("a Docker command of a launch does not name the daemon of the run record: it is not started")


class NotGated(run_registry.DaemonChanged):
    """A process was about to start inside a launch of Docker names, and the Docker step gate did not start it (``docker_gate``): nothing of it is started."""


def check_gated(given: dict[str, Any]) -> None:
    """Refuse the start of a process inside a launch of Docker names that the Docker step gate did not start (rule G1): an ``env`` wrapper, another daemon,
    a program path or an environment of the caller's own never reach the daemon by a launch's send."""
    if not docker_gate.gate_starting():
        raise NotGated("a process of a launch was not started by the Docker step gate: it is not started")


def started_in(launches: list[Launch], creates: bool, child: Any, original: Any, *args: Any, **kwargs: Any) -> Any:
    """Start ``child`` with ``original``. Once its program may have run (it started, or its start failed after the child existed without a start error of
    its own: ``never_ran``), a process that ``creates`` counts as ran for every open launch of this thread (failure mode 23)."""
    try:
        result = original(child, *args, **kwargs)
    except BaseException as error:
        # A child that exists after a failed start is recorded too: an error after the fork does not say that the program is gone (failure mode 24).
        record_child(launches, child)
        if creates and not never_ran(child, error, original):
            for launch in launches:
                launch.ran = True
        raise
    record_child(launches, child)
    if creates:
        for launch in launches:
            launch.ran = True
    return result


def record_child(launches: list[Launch], child: Any) -> None:
    """Keep ``child`` in each open launch of this thread, whatever the program is (a plain Docker read too): a read that outlives its kill is a process that
    may still run."""
    if getattr(child, "pid", None) is not None:
        for launch in launches:
            launch.children.append(child)


def start_child(self: Any, original: Any, *args: Any, **kwargs: Any) -> Any:
    """The start of a process, with ``original``, the start that this hook replaced: the innermost open launch of this thread marks right before it and
    takes the mark back only when the program never ran. Before the first process of a launch starts, each open launch's guard runs (the seal), and every
    process of a launch that holds the helper's commands is one of them (``check_exact``). A process that is no plain Docker read counts as ran for each
    open launch of this thread (``started_in``)."""
    launches = own_launches()
    given = given_to(original, (self, *args), kwargs)
    check_exact(launches, given)
    for held in launches:
        if held.daemon and held.gated():
            check_gated(given)
        elif held.daemon:
            check_daemon(held.daemon, given)
    creates = not plain_read(given.get("args"))
    launch = launches[-1] if launches else None
    if launch is None or launch.started:
        return started_in(launches, creates, self, original, *args, **kwargs)
    if launch.undo is None:
        for held in launches:
            if held.guard is not None:
                held.guard()
        launch.undo = launch.mark()
    try:
        result = started_in(launches, creates, self, original, *args, **kwargs)
    except BaseException as error:
        if never_ran(self, error, original):
            undo, launch.undo = launch.undo, None
            undo()
        else:
            launch.started = True
            stop_child(self)
        raise
    launch.started = True
    return result


def native() -> Any:
    """The start of ``Popen`` itself, under every hook of this module that is in place."""
    start = vars(BASE)["_execute_child"]
    while isinstance(start, functools.partialmethod) and start.func is start_child:
        (start,) = start.args
    return start


@contextlib.contextmanager
def signals_held() -> Iterator[None]:
    """Block the stop signals in the main thread, where their handlers run, for one change of the hook: a signal that comes meanwhile waits."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, run_save.HELD_SIGNALS)
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, mask)


@contextlib.contextmanager
def hooked() -> Iterator[None]:
    """Hold the hook in place for one launch. The hook is put in first and the launch counted after it, by the one append of its own token; the end takes
    the token out only when it is there and puts the start back when no launch is open. So an interrupt at any point of the change (a signal that raises
    when it is delivered, outside the stop rule) leaves no launch counted that will not end, and no hook in place with no launch open but one that works."""
    token = object()
    try:
        with signals_held(), HOOK:
            if not OPEN:
                BASE._execute_child = functools.partialmethod(start_child, native())
            OPEN.append(token)
        yield
    finally:
        with signals_held(), HOOK:
            if token in OPEN:
                OPEN.remove(token)
            if not OPEN:
                BASE._execute_child = native()
            ENDED.notify_all()


def settled(seconds: float) -> bool:
    """Whether every launch of every thread ended within ``seconds``: a launch ends when its command returns, after its process ended or its group was
    stopped. A launch that dispatched nothing is not open."""
    with ENDED:
        return ENDED.wait_for(lambda: not OPEN, timeout=seconds)


@contextlib.contextmanager
def opened(launch: Launch) -> Iterator[Launch]:
    """Hold ``launch`` open in this thread, as its innermost launch, for one command of the project's launcher (``hooked``)."""
    launches = own_launches()
    with hooked():
        launches.append(launch)
        try:
            yield launch
        finally:
            launches.remove(launch)


@contextlib.contextmanager
def marked_at_launch(mark: Callable[[], Undo], *, guard: Callable[[], None] | None = None) -> Iterator[None]:
    """Run one command of the project's launcher. ``mark`` is called as its process starts, which under a stop rule is after the controller admitted it, and
    the undo that it gives back runs only when that start raised and never ran its program (``never_ran``). A process of another thread, or of a launch
    opened inside this one, never makes this mark."""
    with opened(Launch(mark, guard=guard)):
        yield


@contextlib.contextmanager
def change_at_start(mark: Callable[[], Undo]) -> Iterator[None]:
    """Run one command that makes a change that is no Docker name of the run (lead answer Q2 a, Dec 5 2026): a change of the deployed stack over SSH, a
    Dagster run launch, the raw-copy sync start or the ingestion group's start or stop. ``mark`` records the change as pending as the command's process
    starts, and its undo runs only when that start never ran its program, so a command that never started leaves nothing pending. A Docker name of the run
    never goes through it: that launches through ``launch``. The runners that use it are listed with their reasons (``test_launch_names.CHANGE_AT_START``)."""
    with marked_at_launch(mark):
        yield


def nothing_to_take_back() -> None:
    return None


def dispatched[Sent](mark: Callable[[], Undo | None], send: Callable[[], Sent], *, guard: Callable[[], None] | None = None) -> Sent:
    """``send``, one command of the project's launcher, with ``mark`` made once that command's process is admitted to start (``marked_at_launch``) and taken
    back only when the process never started. ``mark`` gives back its undo, or None when it marked nothing. ``guard`` is that of ``Launch``."""
    with marked_at_launch(lambda: mark() or nothing_to_take_back, guard=guard):
        return send()


class NameTaken(Exception):
    """A one-off's name is taken, or no read showed it free: the one-off is not launched and nothing is marked."""


def launched_one_off[Sent](
    registry: run_registry.Registry, entry: run_registry.Entry, read: run_registry.Reader, send: Callable[[], Sent], mark: Callable[[], Undo] | None = None
) -> Sent:
    """Launch the one-off container of ``entry`` with ``send``, one command of the project's launcher, only when its name is free by the one shared rule
    (``run_registry.name_free``, lead rule E6(1)): through ``read``, the runner's own reader, which gives standard error apart, the inspect shows nothing of
    that name (Docker's missing-name diagnostic is no obstacle) and an exact-name listing exits 0 with a whole, empty reply and no error text. A taken name,
    or a read with no answer, raises ``NameTaken`` before anything is launched or marked, so the run never claims a resource of that name that its launch
    did not make; a read that cannot run at all raises its own error, also before anything is launched. The entry is marked once the process is admitted
    to start (``dispatched``), by ``mark`` when the runner lists more with the mark (a Dagster change)."""
    require_unsealed(registry)
    registry.require_record()
    require_unspent(registry, [entry])
    if reading(registry, lambda: answered(run_registry.name_free(read, entry.kind, entry.name)), (entry,)) is not True:
        raise NameTaken("the one-off's name is taken, or no read showed it free")
    return dispatched(mark or (lambda: registry.sending(entry)), send)


def settled_one_off(
    registry: run_registry.Registry, entry: run_registry.Entry, docker: run_registry.Docker, launch: Callable[[], int], *, lost: int | None = None
) -> int:
    """The one way a run that is not gated launches and settles a one-off container that Docker removes when it exits (``run --rm``), under the name and label
    of its registered ``entry``. Returns the exit code that ``launch`` gives, ``run_registry.LOST_EXIT`` when it gave no answer, or ``NOT_LAUNCHED``.

    1. Before the run's first one-off, the name of every volume is read (``Registry.volumes_before``): an image can declare a volume that no mount covers,
       and the engine then makes one with no label, which only a read-back against this list finds. A listing that fails launches nothing.
    2. The one-off launches through ``launched_one_off``: only under a name that a read showed free (else ``NameTaken``), and marked once its process is
       admitted to start, so a client that a stop, a lost answer or an error of its own ends leaves a container that its exact name and label prove the run's.
    3. Its exit settles the entry (``Registry.one_off_returned``; ``lost`` is the exit of a lost connection to a host). After no answer, a container that is
       there with the exact name and label is proved the run's at once. The teardown settles any other survivor (``Cleaner.settle_launched``)."""
    if registry.gated:
        # Its exit comes from ``launch``, which the runner gives: a gated run's one-off runs through the gate (``proven_gate.one_off``).
        raise run_registry.GateRefused(run_registry.SETTLED_BESIDE_GATE)
    registry.require(entry)
    if entry.kind != "container":
        raise ValueError("only a container is launched as a one-off")
    if not volumes_listed(registry, docker):
        registry.end_creation(entry, run_registry.NOT_LAUNCHED)
        return run_registry.NOT_LAUNCHED
    try:
        code = launched_one_off(registry, entry, run_registry.replies_apart(docker), launch)
    except run_registry.NO_ANSWER:
        code = run_registry.LOST_EXIT
    registry.one_off_returned(entry, code, lost=lost)
    if entry in registry.unresolved():
        run_registry.Cleaner(registry, docker).prove(entry)
    return code


def volumes_listed(registry: run_registry.Registry, docker: run_registry.Docker) -> bool:
    """Whether the registry holds the name of every volume that was there before the run's first one-off, read now when it holds none yet: a listing that
    gives no answer, or whose process may still run, holds nothing."""
    if registry.volumes_before is None:
        registry.volumes_before = reading(registry, lambda: answered(run_registry.volume_names(docker)))
    return registry.volumes_before is not None


class NameSpent(RuntimeError):
    """Rule M4.1(c): a launch under a retired name, one whose removal the cleanup asked for or that a recreate replaced. A new creation (a retry, a recreate)
    registers a fresh name and reads it free; an earlier free read is never reused. A runner that does this has a defect, so the run fails."""


def require_unspent(registry: run_registry.Registry, entries: Collection[run_registry.Entry]) -> None:
    if any(registry.retired(entry) for entry in entries):
        raise NameSpent("a name that the run removed or replaced is never launched again: a new creation registers a fresh name")


# The fixed flag of a record that says a launch was refused before anything was sent (lead answer d): its name was not free, so nothing was launched.
REFUSED = "refused, not launched"


class ResourceMissing(NameTaken):
    """A network or volume that a one-off of a deployed project can create is not there, or no read showed it there: nothing is sent."""


def refuse(registry: run_registry.Registry, entries: Collection[run_registry.Entry]) -> None:
    """Mark each of ``entries`` refused: the launch that would make them sends nothing."""
    for entry in entries:
        registry.refuse(entry)


def launch[Sent](
    registry: run_registry.Registry,
    read: run_registry.Reader,
    entries: Collection[run_registry.Entry],
    send: Callable[[], Sent],
    *,
    lost: int | None = None,
    before: Callable[[], object] | None = None,
    prepare: Callable[[], None] | None = None,
) -> Sent:
    """The one launch path of a runner (design M4): register, check free, launch. ``entries`` are the registered names that ``send``, one command of the
    project's launcher, makes (a one-off's container, a Compose project's containers, volumes and network, an image tag). Each name that the run did not
    mark free yet must read free by the one shared rule through ``read``, the runner's reader that gives standard error apart; else nothing is sent or
    marked and ``NameTaken`` is raised. A name that the run marked free at an earlier launch (a later ``up`` of the run's own project) is not read again.
    The marks are written before ``send``; a mark that cannot be written raises ``RegistryWriteError`` and nothing is sent. A refused launch marks each of
    its names that was not marked free refused (``Registry.refuse``) before ``NameTaken``, so the cleanup leaves them and the read-back does not count them;
    the runner's record says so with the flag ``REFUSED``. The command is one launch of ``settled``, and its names are open (``Registry.launching``) until
    it returns, so the cleanup removes none of them meanwhile (rule M4.1(b)). Nothing launches once the registry is sealed (``RegistrySealed``), and
    no launch takes a retired name (``NameSpent``, rule M4.1(c)). A Compose project with a refused name is not the run's, so
    nothing more of it launches: the names of the launch that were not marked free are marked refused and ``NameTaken`` is raised. A launch of no name is
    a runner's defect (``ValueError``). ``lost`` is the exit code with which the runner's transport says that it lost the command's answer (255 of SSH):
    such a reply ends the launch as lost in the launch ledger (``counted``). The reads of the free check are Docker processes of the run, so they are part of
    the counted launch (``counted(before=...)``, failure mode 25), after ``before``, the caller's own reads of the admission: a read whose process may still
    run is no answer, so the launch is refused and stays pending, and a refusal leaves a launch that ended ``unstarted``. ``prepare`` writes what the command
    reads of the run record (a recreate's Compose override) and replaces what it replaces; it runs after the free marks and the launch's pending line, both
    read back, and before the command, and what it raises sends nothing (``counted``)."""
    entries = tuple(entries)
    if not entries:
        raise ValueError("a launch names what its command can make; a one-off of a deployed project is launched by launch_deployed_one_off")
    if len({entry.number for entry in entries}) != len(entries):
        raise ValueError("a launch names each of its entries once")
    for entry in entries:
        registry.require(entry)
        if entry.kind not in run_registry.LAUNCHED_KINDS:
            raise ValueError("only a Docker name or a probe pod's name is launched through the shared launch path")
    require_unsealed(registry)
    if any(entry.kind in run_registry.DOCKER_KINDS for entry in entries):
        registry.require_record()
    require_unspent(registry, entries)
    if prepare is None:
        require_overrides(registry, entries)
    fresh = [entry for entry in entries if not registry.cleared(entry)]
    projects = {entry.label for entry in entries if entry.label.startswith(f"{run_registry.COMPOSE_LABEL}=")}
    if any(entry.label in projects and registry.refused(entry) for entry in registry.entries()):
        refuse(registry, fresh)
        raise NameTaken("a name of the run's Compose project was refused at an earlier launch")

    def checked() -> None:
        if before is not None:
            before()
            if unconfirmed():
                refuse(registry, fresh)
                raise NameTaken("a read of the launch's admission may still run")
        for entry in fresh:
            try:
                free = answered(run_registry.name_free(read, entry.kind, entry.name))
            except run_registry.NO_ANSWER as error:
                refuse(registry, fresh)
                raise NameTaken("no read showed a launch name free") from error
            if free is not True:
                refuse(registry, fresh)
                raise NameTaken("a launch name is taken, or no read showed it free")
        for entry in fresh:
            registry.clear(entry)

    return counted(registry, entries, send, lost=lost, before=checked if fresh or before is not None else None, prepare=prepare)


def require_overrides(registry: run_registry.Registry, entries: Collection[run_registry.Entry], *, but: str | None = None) -> None:
    """Refuse a launch into a Compose project whose recorded overrides no longer name their containers: its command reads those files (``run_registry`` failure
    mode 31)."""
    prefix = f"{run_registry.COMPOSE_LABEL}="
    for project in {entry.label.removeprefix(prefix) for entry in entries if entry.label.startswith(prefix)}:
        registry.require_overrides(project, but=but)


def require_unsealed(registry: run_registry.Registry) -> None:
    if registry.sealed():
        raise run_registry.RegistrySealed("the registry is sealed: nothing launches after the settlement wait or the read-back began")


def lost_reply(reply: object, lost: int | None = None) -> bool:
    """Whether the reply of a send says nothing of what its command did (``run_registry.lost_answer``): the exit code of a process, of a gate's proof
    (``proven_gate.Engine``) or a bare one (``image_tag.built_image``), alone or first in a tuple, below 0 (a client that a signal ended), of a deadline
    (``tool_reply.passed_deadline``) or equal to ``lost``, the runner's own code of a lost answer."""
    first = reply[0] if isinstance(reply, tuple) and reply else reply
    code = getattr(first, "returncode", getattr(first, "code", first))
    return passed_deadline(code) or (type(code) is int and run_registry.lost_answer(code, lost))


def answered[Read](value: Read) -> Read | None:
    """``value``, the answer of a read that the innermost open launch of this thread holds, or ``None`` when a process of that launch may still run: such a
    read is no answer (failure mode 25)."""
    return None if unconfirmed() else value


def counted[Sent](
    registry: run_registry.Registry,
    entries: Collection[run_registry.Entry],
    send: Callable[[], Sent],
    *,
    lost: int | None = None,
    before: Callable[[], object] | None = None,
    prepare: Callable[[], None] | None = None,
) -> Sent:
    """``send`` as one counted launch (``settled``), with ``entries`` open until it returns. The start of its first process, whichever it is (a read of the
    Spark slot, the job), is refused once the registry is sealed. The launch is pending in the registry's launch ledger before ``send`` runs (a line that
    cannot be written sends nothing) and ends with its confirmed state (failure mode 23): ``returned``, ``unstarted`` when no process that can create
    anything started in it, else ``lost`` (also for a reply that ``lost_reply`` takes as lost with ``lost``). An outcome line that cannot be written leaves
    the launch pending and the registry not whole, and so does a process of the launch, or the group that it leads, that may still run (``Launch.unconfirmed``,
    failure mode 24): a launch with no outcome line is never settled, and nothing of it is removed. ``before`` is the launch's own step of reads (its
    admission and its free-name check, failure mode 25): it runs inside the launch, before the send, its processes count for the launch, a launch that ends
    in it is ``unstarted`` (a read creates nothing), and the send then starts afresh (``Launch.restart``). ``prepare`` (a recreate's override and the stop and
    removal of the container that it replaces) runs inside the launch too, after ``before`` and only once the pending line and then the whole record read
    back, and before ``send`` (F2 of round 7): a pending line that cannot be written stops and removes nothing; a ``prepare`` that raises ends the launch
    ``unstarted``."""
    # A launch of no name is a one-off of a deployed project, or a read or removal of the cleanup: its command is Docker's too.
    docker = not entries or any(entry.kind in run_registry.DOCKER_KINDS for entry in entries)
    daemon = registry.require_record() if docker else ""
    with registry.launching(entries):
        ledger = registry.launch_sent(entries)
        launch = Launch(lambda: nothing_to_take_back, guard=lambda: require_unsealed(registry), ledger=ledger, daemon=daemon, gated=lambda: registry.step_gated)
        state = run_registry.LOST
        sending = False
        try:
            with opened(launch):
                if before is not None:
                    before()
                if prepare is not None:
                    registry.require_record()
                    prepare()
                sending = True
                launch.restart()
                reply = send()
            # Rule 1 of round 6: the one classification, from the real replies: the send's own and each that a step of the launch handed back.
            lost_end = lost_reply(reply, lost) or any(lost_reply(each, lost) for each in launch.replies)
            state = run_registry.LOST if lost_end else run_registry.RETURNED
            return reply
        except BaseException:
            state = run_registry.LOST if sending and launch.ran else run_registry.UNSTARTED
            raise
        finally:
            # Failure mode 24: a process of the launch, or its group, that may still run leaves the launch with no outcome line, whatever the command raised,
            # handled or answered. The check comes before the one write, so a stop that arrives between them leaves the launch pending too.
            if launch.unconfirmed():
                LEFT.setdefault(registry, []).append(launch)
            else:
                with contextlib.suppress(run_registry.RegistryWriteError):
                    registry.launch_ended(ledger, state)


def noted[Reply](reply: Reply) -> Reply:
    """``reply``, the real reply of one command that a step started, given to each counted launch that this thread holds (``Launch.replies``): ``counted``
    classifies the end of the launch from it, exit status included, and a step never settles on its own (rule 1 of round 6)."""
    for launch in own_launches():
        if launch.ledger is not None:
            launch.replies.append(reply)
    return reply


@contextlib.contextmanager
def recorded(registry: run_registry.Registry) -> Iterator[None]:
    """Hold in the run's in-memory record every process that this thread starts inside the block, for a registry that takes no further line (sealed for the
    read-back): such a block holds no ledger line, so the record is the only thing that knows its processes. A launch of the block whose process, or the
    group that it leads, may still run when it ends stays in ``LEFT``, and ``may_run`` says so (rule 3 of round 6)."""
    launch = Launch(lambda: nothing_to_take_back)
    try:
        with opened(launch):
            yield
    finally:
        if launch.unconfirmed():
            LEFT.setdefault(registry, []).append(launch)


def reading[Result](registry: run_registry.Registry, step: Callable[[], Result], entries: Collection[run_registry.Entry] = ()) -> Result:
    """``step``, which starts Docker processes that create nothing (a read, a removal, the check of a name), as one counted launch of ``entries`` (failure
    mode 25): its line is on disk before the first process, and its outcome line is written only when none of its processes, nor the group of one, may still
    run. ``counted`` classifies the launch from the real reply of ``step``, which is the send's reply, and from the reply of each command that a step started
    inside it (``noted``): a client that a signal ended is a lost reply, whatever ``step`` then answers (failure mode 26, rule 1). A thread that holds a counted
    launch already counts them there. A launch line that cannot be written raises ``RegistryWriteError`` and ``step`` does not run: no removal and no retry
    starts on a ledger that cannot hold it (rule 2). A sealed registry holds no line: the processes of ``step`` are held by the run's in-memory record
    (``recorded``, rule 3). Whatever ``step`` raises is raised as it is."""
    if ledgered():
        return noted(step())
    if registry.sealed():
        with recorded(registry):
            return step()
    named = [entry for entry in entries if entry.kind in run_registry.LAUNCHED_KINDS]
    answer: list[Result] = []

    def run() -> None:
        answer.append(step())

    # ``step`` runs as the launch's own step of reads (a launch that ends in it is ``unstarted``), and its real reply is the send's: the one that ``counted``
    # classifies.
    return counted(registry, named, lambda: answer[0], before=run)


ADMITTING = threading.local()


def require_target(target: compose_model.ComposeTarget) -> str:
    """The endpoint of this process's run context, after the check that the commands of ``target`` go to it and to no other daemon: a target whose environment
    names another endpoint, none or TLS settings is refused before anything of it is read or admitted (``DaemonChanged``)."""
    endpoint = run_registry.CONTEXT.endpoint()
    variables = dict(target.context.docker)
    if variables.get("DOCKER_HOST") != endpoint or any(name in variables for name in run_registry.TLS_VARIABLES):
        raise run_registry.DaemonChanged("the launch targets another Docker daemon than the one of the run record")
    return endpoint


@contextlib.contextmanager
def admitting(registry: run_registry.Registry, target: compose_model.ComposeTarget, exact: Sequence[compose_model.Built]) -> Iterator[None]:
    """The counted launch that holds a Compose launch's reads and its send (rule M4.4 item 4). It is counted first (``settled`` waits for it); the seal, the
    daemon of ``target`` and the run record are checked before anything is read; and from then on a process that this thread starts is one of ``exact``, the
    helper's own commands, or a plain Docker read (``check_exact``). ``read_model``, ``check_orphans`` and ``check_present`` refuse to read outside it."""
    launches = own_launches()
    with hooked():
        require_unsealed(registry)
        require_target(target)
        daemon = registry.require_record()
        launch = Launch(
            lambda: nothing_to_take_back, guard=lambda: require_unsealed(registry), exact=tuple(exact), daemon=daemon, gated=lambda: registry.step_gated
        )
        launches.append(launch)
        ADMITTING.depth = getattr(ADMITTING, "depth", 0) + 1
        try:
            with docker_gate.admitted(registry):
                yield
        finally:
            ADMITTING.depth -= 1
            launches.remove(launch)


def project_entries(registry: run_registry.Registry, project: str, containers: Collection[str]) -> list[run_registry.Entry]:
    """The registered names that one command of the run's own Compose project ``project`` can make: the containers ``containers`` and the project's volumes
    and network (``run_registry.register_compose``)."""
    label = f"{run_registry.COMPOSE_LABEL}={project}"
    return [
        entry
        for entry in registry.entries("container", "volume", "network")
        if entry.name in containers or (entry.kind != "container" and entry.label == label)
    ]


def up_entries(registry: run_registry.Registry, project: str, services: Collection[str]) -> list[run_registry.Entry]:
    """The registered names that an ``up`` of ``services`` of ``project`` can make: the container of each and of each service that they wait for, and the
    project's volumes and network; and those of its trial project when the run registered it, because the start guard creates the services there first."""
    found = []
    for one in run_registry.guarded_projects(project):
        if one != project and registry.waits_of(one) is None:
            continue
        containers = {container_of(registry, one, service) for service in started_with(registry, one, services)}
        entries = project_entries(registry, one, containers)
        if not containers <= {entry.name for entry in entries}:
            raise ValueError("each service of an up is registered before the run's first command")
        found += entries
    return found


def launch_up[Sent](
    registry: run_registry.Registry,
    read: run_registry.Reader,
    project: str,
    services: Collection[str],
    send: Callable[..., Sent],
    *,
    target: compose_model.ComposeTarget | None = None,
    execute: Executor = compose_model.execute,
) -> Sent:
    """The ``up`` of ``services`` of the run's own Compose project ``project`` through the one launch path (``launch``): the container of each service and
    the project's volumes and network, registered before the run's first command, are read free before their first launch. With ``target`` (the typed form,
    rules M4.3 and M4.4) the helper builds the command (``compose_model.up_words``) and ``send`` receives exactly it, as ``send(built)``. The project is read
    from Compose's own resolved model for ``services``, which holds each service that they wait for, inside the counted launch and after the seal check
    (``admitting``), through ``execute`` with the built environment: the container of each, and each network and volume that the model makes, must be a
    registered name of the project (else ``NameTaken``, nothing sent), and the project holds no orphan and no registered resource that an earlier launch made
    and that Compose would recreate. Without it ``send`` takes no argument, and the services are ``services`` and each one that they wait for, as the project's
    Compose files declared them when it was registered (``run_registry.register_project``); the names of a registered trial project are launched with them
    (``up_entries``). In both forms the container of a service that was recreated is the
    one of its last recreate."""
    if target is None:
        return launch(registry, read, up_entries(registry, project, services), send)
    if target.project != project:
        raise ValueError("an up reads the model of the project that it starts")
    require_target(target)
    command = compose_model.up_words(target, services)
    with admitting(registry, target, permitted(target, command, *services)):
        # The model comes first, in a counted launch of its own: the entries of the launch that follows are known only from it.
        model = reading(registry, lambda: read_model(execute, target, *sorted(services)))
        containers = {container_of(registry, project, service) for service in model.services}
        if any(name != container_of(registry, project, service) for service, name in model.containers):
            raise ModelRefused("Compose's model gives a service a container name that the run record does not hold for it")
        entries = project_entries(registry, project, containers)
        if not containers <= {entry.name for entry in entries}:
            raise ValueError("each service of an up is registered before the run's first command")
        return launch(registry, read, entries, lambda: send(command), before=lambda: admit_registered(registry, read, execute, target, model, entries))


def started_with(registry: run_registry.Registry, project: str, services: Collection[str]) -> list[str]:
    """The services whose containers an ``up`` of ``services`` of ``project`` can start (``run_registry.started_with``), by what the run record holds for the
    project. A project that was not registered from its Compose files (``run_registry.register_project``) names every service of its start itself."""
    waits = registry.waits_of(project)
    if waits is None:
        return list(dict.fromkeys(services))
    try:
        return run_registry.started_with(waits, services)
    except KeyError:
        raise ValueError("a service of an up is not declared in the project's Compose files") from None


def container_of(registry: run_registry.Registry, project: str, service: str) -> str:
    """The effective name of the container that ``service`` of ``project`` has, as the run record holds it: the one that the override of its last recreate
    names, else the one that the project's files give it (``run_registry.effective_container``), whether or not the run retired it since."""
    recreated_as = registry.overridden(project, service)
    return registry.declared_container(project, service) if recreated_as is None else recreated_as.name


class ModelRefused(NameTaken):
    """Compose's model of a one-off is not one whole reply of the project, or an orphan container of the project is there, or Compose would read an input that
    the launch did not name: nothing is sent."""


class ReadOutsideLaunch(ModelRefused):
    """A read of the admission was asked outside the counted launch, or before its seal check (rule M4.4 item 4): it is refused and nothing is read."""


Executor = Callable[..., tuple[int, str, str]]


def permitted(target: compose_model.ComposeTarget, command: compose_model.Built, *services: str) -> tuple[compose_model.Built, ...]:
    """The commands of the helper that a launch of ``command`` holds: the send, the read of the model of ``services`` and the read of the service list."""
    return (command, compose_model.model_words(target, *sorted(services)), compose_model.services_words(target))


def require_admitting() -> None:
    if getattr(ADMITTING, "depth", 0) < 1:
        raise ReadOutsideLaunch("the model is read only inside the counted launch, after its seal check")


def read_model(execute: Executor, target: compose_model.ComposeTarget, *services: str) -> compose_model.Model:
    """Compose's own resolved model for ``services`` of the files that ``target`` passes, in one whole reply (``compose_model.parse_model``): the read is the
    helper's own command, started with exactly the target's environment (``execute``), and exits 0 with no text on standard error. A ``.env`` file or an
    ``env_file`` that the target did not name refuses it. Else ``ModelRefused``. It refuses outside ``admitting``."""
    require_admitting()
    try:
        code, out, err = execute(compose_model.model_words(target, *services))
        if code != 0 or err:
            raise ValueError("the read of the model did not end cleanly")
        model = compose_model.parse_model(out, project=target.project, services=services, target=target)
    except run_registry.NO_ANSWER as error:
        raise ModelRefused("no whole model of the project was read") from error
    if model.inputs is not None:
        raise ModelRefused(f"Compose would read an input that the launch did not name: {model.inputs}")
    if unconfirmed():
        raise ModelRefused("a read of the model may still run: it is no answer")
    return model


def lines_of(code: int, out: str, err: str) -> list[str]:
    """The lines of a listing that exits 0 with no text on standard error and ends with its line break, or ``ModelRefused``."""
    if code != 0 or err or (out and not out.endswith("\n")):
        raise ModelRefused("a listing of the project was not whole")
    return out.removesuffix("\n").split("\n") if out else []


def listed(run: Callable[[], tuple[int, str, str]]) -> list[str]:
    try:
        return lines_of(*run())
    except run_registry.NO_ANSWER as error:
        raise ModelRefused("a listing of the project was not read") from error


def check_orphans(read: run_registry.Reader, execute: Executor, target: compose_model.ComposeTarget) -> None:
    """Refuse when a container of the project has a service that the project does not declare (in any profile): ``--remove-orphans`` and
    ``COMPOSE_REMOVE_ORPHANS`` would stop and remove it. It refuses outside ``admitting``."""
    require_admitting()
    declared = set(listed(lambda: execute(compose_model.services_words(target))))
    if any(service not in declared for service in listed(lambda: read(compose_model.containers_words(target.project)))):
        raise ModelRefused("a container of the project belongs to no service that the project declares: Compose would remove it as an orphan")
    if unconfirmed():
        raise ModelRefused("a read of the project's containers may still run: it is no answer")


def would_recreate(resource: compose_model.Resource, labels: dict[str, str]) -> bool:
    """Whether Compose would recreate the live resource: it records a configuration hash, and the hash of the model differs. A resource with no recorded
    hash is left as it is (``pkg/compose/reconcile.go``)."""
    recorded = labels.get(compose_model.HASH_LABEL)
    return bool(recorded) and recorded != compose_model.config_hash(resource)


def check_present(read: run_registry.Reader, resource: compose_model.Resource, *, may_be_gone: bool = False) -> None:
    """Refuse unless the resource is there, shown by a whole inspect and a whole listing, and Compose would not recreate it. For a resource that the run made
    at an earlier launch (``may_be_gone``) a resource that a whole, clean read proves absent is no refusal: Compose makes it again under its registered name.
    A reply that proves neither (an unreadable label, a failed or cut listing) always refuses. It refuses outside ``admitting``."""
    require_admitting()
    try:
        labels = run_registry.present_labels(read, resource.kind, resource.name)
    except run_registry.NO_ANSWER as error:
        # ``run_registry`` failure mode 22: an unreadable label or a failed listing is no proof of absence, also for a resource that may be gone.
        raise ResourceMissing("no whole, clean read showed a network or volume of the project there or absent") from error
    if unconfirmed():
        raise ResourceMissing("a read of a network or volume of the project may still run: it is no answer")
    if labels is None and not may_be_gone:
        raise ResourceMissing("a network or volume that the one-off can create is not there, or no read showed it there")
    if labels is not None and would_recreate(resource, labels):
        raise ResourceMissing("a network or volume of the project exists with another configuration: Compose would recreate it")


def check_mounts(registry: run_registry.Registry, mounts: Sequence[compose_model.Mount], volumes: Collection[run_registry.Entry] | None) -> None:
    """Refuse a mount that is no volume that the run registered for its own project (``volumes``, none for a deployed project) and no folder that the run
    made (a registered folder with a proof of its creation) that is there (``ValueError``)."""
    for mount in mounts:
        if mount.kind == "volume":
            if volumes is None or not any(entry.kind == "volume" and entry.name == mount.source for entry in volumes):
                raise ValueError("a one-off mounts only a volume that the run registered for its own project")
            continue
        folder = next((entry for entry in registry.entries("folder", "hostfolder") if entry.name == mount.source), None)
        if folder is None or not registry.owns(folder) or (folder.kind == "folder" and not Path(mount.source).is_dir()):
            raise ValueError("a one-off mounts only a folder that the run made and that is there")


def admit_registered(
    registry: run_registry.Registry,
    read: run_registry.Reader,
    execute: Executor,
    target: compose_model.ComposeTarget,
    model: compose_model.Model,
    entries: Collection[run_registry.Entry],
) -> None:
    """Admit Compose's model for a launch into the run's own project: each network and volume that it makes is a registered name of the project (else the
    project's names that were not launched yet are refused and ``ModelRefused`` is raised), the project holds no orphan, and a registered resource that an
    earlier launch made is not one that Compose would recreate."""
    registered = {(entry.kind, entry.name): entry for entry in entries}
    if any((resource.kind, resource.name) not in registered for resource in model.managed()):
        refuse(registry, [entry for entry in entries if not registry.cleared(entry)])
        raise ModelRefused("the model makes a network or volume that the run did not register for the project")
    check_orphans(read, execute, target)
    for resource in model.managed():
        if registry.cleared(registered[(resource.kind, resource.name)]):
            check_present(read, resource, may_be_gone=True)


def launch_one_off[Sent](
    registry: run_registry.Registry,
    read: run_registry.Reader,
    target: compose_model.ComposeTarget,
    one_off: compose_model.OneOff,
    send: Callable[[compose_model.Built], Sent],
    *,
    execute: Executor = compose_model.execute,
) -> Sent:
    """A one-off (``docker compose run --no-deps``) of a service of the run's own Compose project through the one launch path (``launch``), built from typed
    values (rules M4.3 and M4.4): the command is ``compose_model.one_off_words(target, one_off)``, frozen with its closed environment, and ``send`` receives
    exactly it. Inside the counted launch and after the seal check (``admitting``), Compose's own resolved model of the files that the command passes is read
    through ``execute`` with the same environment (``read_model``): every network and volume that it makes is a name that the run registered for the project
    (else ``NameTaken``), the project holds no orphan, and a registered resource that an earlier launch made and that Compose would recreate refuses the
    launch. The registered network and volumes are then read free before their first launch. A project whose network the run never registered, or a mount
    that is no registered volume or folder of the run, is a runner's defect (``ValueError``). The one-off's container is none of these names: a Spark
    one-off's is the slot's one container (``spark_slot``), which ``send`` starts in the slot (``tests.e2e.spark_launch``)."""
    require_target(target)
    command = compose_model.one_off_words(target, one_off)
    entries = project_entries(registry, target.project, ())
    if not any(entry.kind == "network" for entry in entries):
        raise ValueError("a one-off's project is registered before the run's first command")
    check_mounts(registry, one_off.mounts, entries)

    def admit() -> None:
        admit_registered(registry, read, execute, target, read_model(execute, target, one_off.service), entries)

    # The reads of the admission are the ``before`` step of the one counted launch that sends the command (failure mode 25).
    with admitting(registry, target, permitted(target, command, one_off.service)):
        return launch(registry, read, entries, lambda: send(command), before=admit)


def launch_deployed_one_off[Sent](
    registry: run_registry.Registry,
    read: run_registry.Reader,
    target: compose_model.ComposeTarget,
    one_off: compose_model.OneOff,
    send: Callable[[compose_model.Built], Sent],
    *,
    execute: Executor = compose_model.execute,
) -> Sent:
    """A one-off (``docker compose run --no-deps``) of a service of a deployed Compose project, whose network and volumes are not the run's, built from typed
    values (rules M4.3 and M4.4): ``send`` receives exactly ``compose_model.one_off_words(target, one_off)``. ``send`` runs only when Compose's own resolved
    model of the files that the command passes (``read_model``) is whole, the project holds no orphan, and a whole inspect and a whole listing show every
    network and volume of that model there (``run_registry.present_labels``) with no recorded configuration hash that differs (Compose would recreate it).
    Else ``ResourceMissing`` or ``ModelRefused`` is raised and nothing is sent. The command registers no name and mounts no volume of the run, only a folder
    that the run made. The reads and the send are one counted launch (``admitting``: ``settled`` waits for the reads too), the seal is checked before the
    first read, and the start of the launch's process is refused once the registry is sealed, also when the seal came during the reads."""
    require_target(target)
    command = compose_model.one_off_words(target, one_off)
    check_mounts(registry, one_off.mounts, None)

    def admit() -> None:
        model = read_model(execute, target, one_off.service)
        check_orphans(read, execute, target)
        for resource in model.managed():
            check_present(read, resource)
        require_unsealed(registry)

    # The reads of the admission are the ``before`` step of the one counted launch that sends the command (failure mode 25).
    with admitting(registry, target, permitted(target, command, one_off.service)):
        return counted(registry, (), lambda: send(command), before=admit)


def launch_again[Sent](
    registry: run_registry.Registry,
    read: run_registry.Reader,
    entries: Collection[run_registry.Entry],
    send: Callable[[], Sent],
    *,
    brought: Collection[run_registry.Entry] = (),
) -> Sent:
    """A re-creation under names that the run launched before and that a command of its own removed since (by the IDs recorded at their creation,
    ``owned_removal.remove_proven``), where the code under test names the containers (lead answer Q4 a, Dec 5 2026: a named exception to the fresh-name part
    of rule M4.1(c), listed with its reason in ``test_launch_names.SAME_NAME_AGAIN``). Each name of ``entries`` is read free again now by a fresh whole, clean
    read (``run_registry.name_free``), never an earlier one; a name that is not free, or a read with no answer, raises ``NameTaken`` and nothing is sent. A
    name whose retirement the run's own removal wrote and read back is taken again (``Registry.again``, F3 of round 7), its line written and read back before
    the send; any other retired name (one that the cleanup removed or a recreate replaced, or whose retirement is not written) is spent (``NameSpent``).
    ``brought`` are the names of the same launch that were not removed (a service that the re-created ones wait for), launched as ``launch`` launches them.
    The names stay the run's, so the one cleanup still removes each by its name. A name that the run never launched is no re-creation (``ValueError``); the
    seal holds as in ``launch``."""
    entries = tuple(entries)
    if not all(registry.cleared(entry) for entry in entries):
        raise ValueError("launch_again re-creates only names that the run launched before")
    require_unsealed(registry)
    if any(entry.kind in run_registry.DOCKER_KINDS for entry in (*entries, *brought)):
        registry.require_record()
    taken = [entry for entry in entries if registry.removal_retired(entry)]
    require_unspent(registry, [entry for entry in entries if entry not in taken])
    for entry in entries:

        def free_again(entry: run_registry.Entry = entry) -> bool | None:
            return answered(run_registry.name_free(read, entry.kind, entry.name))

        try:
            free = reading(registry, free_again, (entry,))
        except run_registry.NO_ANSWER as error:
            raise NameTaken("no read showed a name of the re-creation free") from error
        if free is not True:
            raise NameTaken("a name of the re-creation does not read free again")
    registry.again(taken)
    return launch(registry, read, [*entries, *brought], send)


def launch_up_again[Sent](
    registry: run_registry.Registry, read: run_registry.Reader, project: str, services: Collection[str], send: Callable[[], Sent]
) -> Sent:
    """The ``up`` of ``services`` of the run's own project ``project`` after the run's own removal of some of them (``rm`` of a service), as ``launch_up``
    without a typed target: the names that the removal retired are re-created under the same names (``launch_again``) and the rest of the launch is launched
    as ``launch`` launches it."""
    entries = up_entries(registry, project, services)
    removed = [entry for entry in entries if registry.retired(entry)]
    return launch_again(registry, read, removed, send, brought=[entry for entry in entries if entry not in removed])


class RecreateUnproved(NameTaken):
    """An earlier container of the service was not proved absent, so the service is not recreated: nothing is registered, named or sent."""


def earlier_containers(registry: run_registry.Registry, project: str, service: str) -> list[run_registry.Entry]:
    """The registered containers that ``service`` of ``project`` has or had: the one of the name that the project's files give it, the one of the generated name
    and each one of an earlier recreate."""
    label = f"{run_registry.COMPOSE_LABEL}={project}"
    first = {registry.declared_container(project, service), run_registry.generated_container(project, service)}
    fresh = re.compile(rf"{re.escape(service)}-{re.escape(registry.run)}-[0-9a-f]{{8}}")
    held = [entry for entry in registry.entries("container") if entry.label == label and not registry.refused(entry)]
    return [entry for entry in held if entry.name in first or fresh.fullmatch(entry.name)]


def cleaner_of(registry: run_registry.Registry, read: run_registry.Reader) -> run_registry.Cleaner:
    """The shared cleaner on ``read``, the runner's reader: a reader of the Docker step gate gives the gate itself, whose stops and removals go through its
    ``destroy`` (rule G2); a test's stand-in engine is taken as it is."""
    gate = getattr(read, "gate", None)
    if isinstance(gate, docker_gate.Gate):
        return run_registry.Cleaner(registry, gate.apart(getattr(read, "timeout", docker_gate.DEFAULT_SECONDS)))
    return run_registry.Cleaner(registry, run_registry.TwoStreams(lambda words, *_: read(words)))


def replace_earlier(registry: run_registry.Registry, read: run_registry.Reader, entries: Collection[run_registry.Entry]) -> bool:
    """Whether every container of ``entries``, each already retired in the record (``Registry.replacing``), is absent by a whole, clean read of its exact name.
    One that is there, and whose name the run read free before its own launch, is stopped and removed through the gate first (``cleaner_of``), and counts
    only when a read after that proves it gone; any other is asked nothing."""
    cleaner = cleaner_of(registry, read)
    for entry in entries:
        if cleaner.absent(entry):
            continue
        if not registry.cleared(entry):
            return False
        cleaner.stop(entry)
        if not cleaner.remove_named(entry):
            return False
    return True


def launch_recreate[Sent](
    registry: run_registry.Registry, read: run_registry.Reader, override: Path, project: str, service: str, send: Callable[[], Sent]
) -> Sent:
    """A recreate of ``service`` of the run's own Compose project ``project`` (``up --force-recreate``) through the one launch path, by rules M4.1(c), M4.2 and
    rule G2 of the Docker step gate. In this order, each step only once the one before it held: the seal and the record are checked and every earlier
    container of the service is retired in the record (``Registry.replacing``), with no Docker command yet; the new container gets a fresh launch-unique
    name, registered with the project's label (its line read back) and read free; the Compose override file ``override``, which each command of the project
    reads, names it as the service's ``container_name``, the file and then the record's line of it written and read back (``Registry.name_in_override``),
    and the whole record and the file are read back once more; only then is each earlier container stopped and removed (``replace_earlier``), and one that
    is not proved absent raises ``RecreateUnproved``; and only then ``send`` runs, inside ``docker_gate.recreating``. A failure at any step leaves every
    earlier container as it was and sends nothing: a full disk on the override, its line or the new name's line raises ``RegistryWriteError``, a taken name
    ``NameTaken``. The registered container of each service that ``service`` waits for is in the same launch, since the recreate starts one that is not
    there."""
    require_unsealed(registry)
    registry.require_record()
    registry.require_overrides(project, but=service)
    earlier = earlier_containers(registry, project, service)
    if registry.unsettled_launches() or any(registry.open_launch(entry) or registry.awaiting(entry) for entry in earlier):
        # While a launch of the run is not settled nothing is proved, because a cut command can still make the container after a read: nothing is asked.
        raise RecreateUnproved("an earlier container of the service is not proved absent")
    registry.replacing(earlier)
    name = run_registry.launch_name(registry, service)
    label = f"{run_registry.COMPOSE_LABEL}={project}"
    entry = registry.add("container", name, label)
    waited = {container_of(registry, project, other) for other in started_with(registry, project, [service]) if other != service}
    brought = [held for held in registry.entries("container") if held.label == label and held.name in waited]

    def replace() -> None:
        registry.name_in_override(entry, project, service, override)
        registry.require_record()
        if run_registry.override_name(override, service) != entry.name or registry.overridden(project, service) is not entry:
            raise run_registry.RecordUnread(registry.state, "the replacement's override does not read back before the earlier container is stopped")
        if not replace_earlier(registry, read, earlier) or unconfirmed():
            raise RecreateUnproved("an earlier container of the service is not proved absent")

    def recreate() -> Sent:
        with docker_gate.recreating(registry, project):
            return send()

    return launch(registry, read, [entry, *brought], recreate, prepare=replace)


# A Compose override that names no service yet: each local project whose service a recreate can give a fresh name starts from it (``launch_recreate``).
EMPTY_OVERRIDE = "services: {}\n"


def recreated(registry: run_registry.Registry, override: Path, service: str) -> run_registry.Entry | None:
    """The registered container that the override ``override`` names for ``service`` (its last recreate), or None when it names none. When the run record holds
    a recreate of the service in its last registered project of the service and the file does not name it, or cannot be read, ``RecordUnread``
    is raised. An earlier project of the run has no word there: a fresh project starts with an empty override."""
    named = run_registry.override_name(override, service)
    found = next((entry for entry in registry.entries("container") if entry.name == named), None)
    projects = [value for key, value in map(run_registry.labels_of, registry.entries("container")) if key == run_registry.COMPOSE_LABEL]
    of_service = [project for project in projects if service in (registry.waits_of(project) or {}) or registry.overridden(project, service) is not None]
    recorded = registry.overridden(of_service[-1], service) if of_service else None
    if recorded is not None and found != recorded:
        raise run_registry.RecordUnread(registry.state, "a Compose override that the run record holds no longer names the recorded container")
    return found


# A stop never cuts the change of the hook short, also when another thread received it (failure mode 8).
run_save.HELD_CODES.update({hooked.__wrapped__.__code__, signals_held.__wrapped__.__code__})  # type: ignore[attr-defined]

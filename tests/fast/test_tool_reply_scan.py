"""No phase 2 runner reads a recap, a number, a time, a saved label, a memory figure, an expected failure or a deadline itself (owner decision "B",
Dec 10 2026, card "Shared tool-reply module").

``tests/fast/tool_reply.py`` holds the one reader of each: the strict Ansible recap, the one-number probe and its launch rule, the timer of one named call, the
evidence writer of fixed labels, and the whole-reply check of a command's own row and product. This scan reads the source of each phase 2 runner and fails for:

- ``recap``: a text that names a count of Ansible's recap (``changed=``, ``unreachable=``, ``failed=``, ``ok=``, ``skipped=``, ``rescued=``, ``ignored=``) or
  its ``PLAY RECAP`` header: a pattern or a comparison of a recap outside the module.
- ``number``: ``int``, ``float`` or ``Decimal`` of a value that comes from the ``stdout`` or ``stderr`` of a process's result, a test of one for digits
  (``isdigit``, ``isnumeric``, ``isdecimal``), and a pattern of digits applied to one. The number of a probe is read through ``tool_reply.probe_number``. A
  function that reads the text that a command layer gave (a parameter ``out`` or ``output``) is a recorded limit of ``tests/fast/test_reply_sources.py``.
- ``timer``: the time of a call measured as the difference of two clock readings (``time.monotonic``, ``perf_counter`` or ``process_time``, the later
  reading first) that is kept or returned, outside a loop. A difference that is only compared (a deadline) or taken in a poll loop is no measurement of a
  call. The time of a call is read through ``tool_reply.timed``, which reads the clock around that call alone.
- ``saved label``: a command label, a log line or a leak entry that a runner kept (``log``, ``commands``, ``outputs``, ``leaks``) read back by a substring
  test, a split, a prefix or suffix test or a pattern. A label is written through ``tool_reply.Evidence`` and never read back.
- ``memory``: a pattern of digits that names two units of ``docker stats`` or a class of their letters, or a table or list of two units: a memory figure
  read outside ``tool_reply.memory_usage`` and ``memory_rows`` (part B, a scope addition of part A's review).
- ``refusal``: a status that is not 0 (or is 124 or 255, which a runner gives a deadline) as one condition of an ``and`` or as a verdict that is returned, kept
  or given to a call. A deadline with the wanted text in its partial output passed such a check (fix round 2 of part B). The one condition is
  ``tool_reply.own_failure``. A plain ``if code != 0`` that refuses a reply is none, and a comparison with another number (``code == 2``) is one that no
  deadline equals. An answer of ``own_failure`` or ``passed_deadline`` in any place but those of ``failure_placed`` is one too (round 4 of part B): what
  is no failure of the command's own is no success, because a deadline is neither. A success is ``code == 0``.
- ``deadline``: a handler of ``TimeoutExpired`` that gives a status of its own or reads the partial output. The one reader is
  ``tool_reply.timed_out_reply``, whose status holds the deadline.

A stream is followed into every name bound from it, the names that a loop or a comprehension binds over it included (part B: ``for line in
stats.stdout.split(...)`` read past the first scan). The scan reads each runner of ``PHASE_2`` that is in the checkout, and a module of ``tests/e2e`` in neither
``PHASE_2`` nor ``OTHER_MODULES`` fails. Part B moved every breach of the runners onto the module, so the scan allows none: the list of part B's
breaches and its allowance code are gone.

``ONE_TEXT_READS`` is another list: each call that gives a reader one text and no standard error, with the reason why no diagnostic is lost there. A call of
a whole-reply reader is outside the list only in one of two shapes (``both_streams``); every other shape fails closed.

Limit of both allow-lists (accepted, "Reply readers outside slice 4b"): the scan reads the shape of one call and follows no data. A name bound to an empty
text and given as the standard error, an answer that is kept as part of a longer value and negated later, and a reader imported under another name are not
followed. No reader's own form rests on the scan.

Limit of the whole scan (accepted by the owner, Dec 22 2026): a name that holds a reply is not followed when a comprehension binds the same name again, when a
nested function sets it through ``nonlocal`` or ``global``, when it is set at module level, or when a class body imports the reader.
"""

from __future__ import annotations

import ast
import inspect
import re
import tempfile
import unittest
from collections.abc import Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from unittest import mock

from tests.fast import tool_reply, whole_reply
from tests.fast.test_reply_sources import STREAMS, derived, functions, reads_output, terminal

ROOT = Path(__file__).resolve().parents[2]
E2E = "tests/e2e"
# The phase 2 runners (README, "Runners judge a command's reply..."): the runners that start the project's commands and the tools of a stack, and the modules
# of ``tests/e2e`` that start a command for them. ``OTHER_MODULES`` holds every other module, so a new one is in neither and fails (``unlisted``).
PHASE_2 = (
    "capacity_probe",
    "catalog_proof",
    "environment_plan",
    "fixed_sample",
    "pinned_images",
    "run_record",
    "secret_sinks",
    "spark_launch",
    "stack_admission",
    "stack_airbyte",
    "stack_caddy",
    "stack_dagster",
    "stack_groups",
    "stack_jobs_records",
    "stack_joined",
    "stack_kafka",
    "stack_monitoring",
    "stack_nessie",
    "stack_openbao",
    "stack_postgres",
    "stack_replay",
    "state_bootstrap",
    "teardown_fixtures",
)
# The modules of ``tests/e2e`` that are no runner of phase 2, each with the work that it belongs to. A ``stack_`` runner is never one of them.
OTHER_MODULES: dict[str, str] = {
    "__init__": "the package",
    "commit_guards": "the repository's checks",
    "deadline": "the repository's checks",
    "host_checkout": "the state of a checkout (Silver and Gold)",
    "runner_checks": "self-checks of the later runners",
    "ingestion_check": "ingestion",
    "ingestion_host": "ingestion",
    "record_load": "the record load",
    "table_checks": "the record load",
    "bronze_clinical_lab": "Bronze",
    "bronze_clinical_lab_container": "Bronze",
    "bronze_decode": "Bronze",
    "bronze_host": "Bronze",
    "retention_stack": "snapshot retention",
    "snapshot_retention": "snapshot retention",
    "signal_profile": "Silver",
    "silver_cases": "Silver",
    "silver_hypotension": "Silver",
    "silver_labels": "Silver",
    "silver_patient_split": "Silver",
    "silver_reconcile": "Silver",
    "silver_reconcile_selftest": "Silver",
    "silver_reconcile_sql_smoke": "Silver",
    "silver_signals": "Silver",
    "test_silver_labels_interrupts": "Silver",
    "gold_dimensions": "Gold",
    "gold_dimensions_checks": "Gold",
    "deployed_faults": "streaming",
    "stream_features": "streaming",
    "stream_host": "streaming",
}
RECAP_WORDS = re.compile(r"\b(?:ok|changed|unreachable|failed|skipped|rescued|ignored)=|PLAY RECAP")
# The clocks that measure a span (``time.time`` and ``time_ns`` give a moment, which a runner may take a minute from).
CLOCKS = frozenset({"monotonic", "perf_counter", "process_time", "monotonic_ns", "perf_counter_ns"})
NUMBER_CASTS = frozenset({"int", "float", "Decimal"})
DIGIT_TESTS = frozenset({"isdigit", "isnumeric", "isdecimal"})
TEXT_TESTS = frozenset(
    {"startswith", "endswith", "split", "rsplit", "partition", "rpartition", "find", "rfind", "count", "index", "splitlines", "removeprefix"}
)
PATTERN_CALLS = frozenset({"search", "match", "fullmatch", "findall", "finditer", "sub", "split"})
# A pattern that is a run of digits and nothing else (``[0-9]+``, ``\\d{1,10}``, with a line break and anchors); a pattern of text with a digit in it is none.
DIGITS = re.compile(r"\(?\^?(?:\[0-9\]|\\d)(?:\+|\*|\{[0-9,]+\})?\)?(?:\\n)?\$?")
# A group that is a run of digits inside the text of a pattern (``health_answer=([0-9]{1,3})``, ``PartitionCount: (\d+)``): the number of a line of fixed
# text (part B's class search). A digit outside a group (``v1\.2``) is none.
DIGIT_GROUP = re.compile(r"\((?:\?P<[A-Za-z_]+>)?(?:\[0-9\]|\\d)(?:\+|\*|\{[0-9,]+\})?\)")
# The units of memory that ``docker stats`` and its kin print. A pattern that names two of them (or a class of their first letters, ``[KMGT]``), and a table
# or a list of two of them, read a memory figure of a reply: the one reader is ``tool_reply.memory_usage`` (part B, scope addition of part A's review).
MEMORY_UNITS = frozenset({"B", "KiB", "MiB", "GiB", "TiB", "kB", "KB", "MB", "GB", "TB"})
MEMORY_UNIT_WORDS = re.compile(r"(?<![A-Za-z])(?:[KMGT]iB|kB|[KMGT]B)(?![A-Za-z])")
MEMORY_UNIT_CLASS = re.compile(r"\[[KMGT]{2,}\]")
# A pattern of digits (``[0-9``, ``\d``): a text that names two units is a reading only when it is a pattern, never as the words of a description.
DIGIT_CLASS = re.compile(r"\[0-9|\\d")
# The first name of an unpacked reply that holds a command's exit status: the names after it hold its output, whatever they are called.
STATUS_NAMES = frozenset({"code", "status", "returncode", "exit_code", "exit_status", "rc"})
# The words of a status that is named with another word before or after it (``info_code``, ``script_code``, ``code_port``; part B's class search).
STATUS_WORDS = frozenset({"code", "status", "returncode", "rc", "exit"})
# The attributes that hold what a runner kept of its commands: the labels of the record's commands, the lines of ``log.txt``, the outputs and the leak entries.
SAVED = frozenset({"log", "commands", "outputs", "leaks"})
# The statuses that a runner gives a command that passed its deadline: a comparison with one of them is a judgment of a deadline.
DEADLINE_STATUSES = frozenset({124, 255})
# The attributes of ``TimeoutExpired`` that hold what arrived before the deadline.
PARTIAL_STREAMS = frozenset({"output", "stdout", "stderr"})
# The readers of a failure: what they do not affirm is no success, because a deadline and a signal are no failure of the command's own.
FAILURE_READERS = frozenset({"own_failure", "passed_deadline"})
# One reading: the function that holds it, the line and the column that it starts at, its kind, and the line and the column that it ends at.
Reading = tuple[str, int, str, int, int, int]

# The forms that the first version of the scan read past (review of round 1), each as a planted function and the kind that the scan must give it.
PLANT_HEAD = "import re\nimport time\n\n\n"
WIDENED_PLANTS: dict[str, tuple[str, str]] = {
    "an inline fullmatch of digits": ("number", 'def planted_reader(result):\n    return re.fullmatch(r"[0-9]+", result.stdout)\n'),
    "an inline search of digits in a group": ("number", 'def planted_reader(result):\n    return re.search(r"(\\d{1,10})", result.stderr)\n'),
    "a partition of a saved label": ("saved label", 'def planted_reader(host):\n    return host.log[-1].partition(": ")[0]\n'),
    "a substring test of a saved label": ("saved label", 'def planted_reader(host):\n    return "ansible" in host.commands[0]\n'),
    "a split stream read under other names": (
        "number",
        'def planted_reader(host):\n    code, text, warning = host.completed(["x"])\n    return int(text), warning.isdigit()\n',
    ),
    "a merged stream read under another name": ("number", 'def planted_reader(host):\n    code, text = host.run(["x"])\n    return int(text.strip())\n'),
    "a timer of two assigned readings": (
        "timer",
        "def planted_reader(call):\n    started = time.monotonic()\n    call()\n    ended = time.monotonic()\n    return ended - started\n",
    ),
    "a loop over the lines of a stream (part B: the memory reader of stack_replay)": (
        "number",
        'def planted_reader(result):\n    for line in result.stdout.split("\\n"):\n        figure = line.split("/")[0]\n        return float(figure[:-3])\n',
    ),
    "a comprehension over the lines of a stream": (
        "number",
        "def planted_reader(result):\n    return [int(line) for line in result.stdout.splitlines()]\n",
    ),
    "a pattern of a memory figure": ("memory", 'def planted_reader(text):\n    return re.fullmatch(r"([0-9.]+)(KiB|MiB|GiB)", text)\n'),
    "a class of the letters of a memory unit": ("memory", 'def planted_reader(text):\n    return re.match(r"([0-9.]+)\\s*([KMGT]?i?B)", text)\n'),
    "a table of memory units": ("memory", 'def planted_reader(number, unit):\n    return float(number) * {"KiB": 1 / 1024, "MiB": 1}[unit]\n'),
    "a loop over memory units": (
        "memory",
        'def planted_reader(figure):\n    for unit in ("GiB", "MiB", "KiB"):\n        if figure.endswith(unit):\n            return figure[: -len(unit)]\n',
    ),
    # The class search after part B's moves: a status named with a word before it (``info_code, total = ...`` of the monitoring runner,
    # ``script_code, output = ...`` of the Kafka runner) and a pattern with a group of digits inside its text (``health_answer=([0-9]{1,3})`` of the replay
    # runner, the summary of ``kafka-topics --describe``) kept number reads past the scan.
    "a stream after a status named with a word before it": (
        "number",
        'def planted_reader(stack):\n    info_code, total = stack.docker_out("info")\n    return total.strip().isdigit() and int(total.strip())\n',
    ),
    "a stream after a status named with a word after it": (
        "number",
        'def planted_reader(stack):\n    code_port, ports = stack.compose_run("port")\n    return int(ports.rsplit(":", 1)[-1])\n',
    ),
    "a group of digits inside the text of a pattern": (
        "number",
        'def planted_reader(done):\n    found = re.fullmatch(r"health_answer=([0-9]{1,3})", done.stdout.strip())\n    return int(found[1])\n',
    ),
    "a pattern with a group of digits bound to a name": (
        "number",
        'CLOCK = re.compile(r"([0-9]+)\\.([0-9]{9})")\n\n\n'
        'def planted_reader(stack):\n    code, output = stack.compose_run("exec")\n    return CLOCK.fullmatch(output.strip())\n',
    ),
    # Fix round 2 of part B (findings T1 and T2): an expected failure judged by a nonzero status beside a text, which a deadline with the text in its partial
    # output passed too, and a deadline handler that gives a status or a text of its own.
    "a refusal credited to any nonzero status": (
        "refusal",
        'def planted_reader(stack):\n    code, output = stack.psql("x")\n    return bool(code != 0 and "permission denied" in output)\n',
    ),
    "a refusal credited to a nonzero status in an argument": (
        "refusal",
        'def planted_reader(record, result):\n    named = "denied" in result.stderr\n    record.check("x", named and result.returncode != 0)\n',
    ),
    "a refusal credited to a nonzero status under a condition": (
        "refusal",
        'def planted_reader(stack, refused):\n    code, _ = stack.run("x")\n    if refused and 0 != code:\n        return "refused"\n    return ""\n',
    ),
    "an own failure compared with a flag": ("refusal", "def planted_reader(code, unreadable):\n    return own_failure(code) == unreadable\n"),
    "an own failure compared with a flag, the flag first": ("refusal", "def planted_reader(code, fails):\n    return fails is tool_reply.own_failure(code)\n"),
    "an own failure compared in a test": ("refusal", "def planted_reader(code, fails):\n    if own_failure(code, 1) != fails:\n        raise RuntimeError\n"),
    "an own failure made a flag and compared": ("refusal", "def planted_reader(code, fails):\n    return bool(own_failure(code)) == fails\n"),
    "a success read as no own failure": ("refusal", "def planted_reader(code, text):\n    return bool(text) and not own_failure(code)\n"),
    "a success kept as no own failure": ("refusal", "def planted_reader(cases, code):\n    cases['read'] = not own_failure(code)\n"),
    "a success read as no passed deadline": ("refusal", "def planted_reader(code):\n    return not passed_deadline(code)\n"),
    "a kept own failure compared with a flag": ("refusal", "def planted_reader(code, fails):\n    failed = own_failure(code)\n    return failed == fails\n"),
    "a kept own failure read as a success": ("refusal", "def planted_reader(code, text):\n    failed = own_failure(code)\n    return not failed and text\n"),
    "a refusal credited to a nonzero exit": ("refusal", "def planted_reader(check_exit, refused):\n    return check_exit != 0 and refused\n"),
    "a refusal credited to a status above zero": ("refusal", "def planted_reader(code, refused):\n    return refused and code > 0\n"),
    "a refusal credited to a status that is not zero, negated": ("refusal", "def planted_reader(code, refused):\n    return refused and not code == 0\n"),
    "a refusal credited to a status that is not among the successes": (
        "refusal",
        "def planted_reader(code, refused):\n    return refused and code not in (0,)\n",
    ),
    "a refusal credited to the first part of a reply": ("refusal", "def planted_reader(reply, refused):\n    return refused and reply[0] != 0\n"),
    "a nonzero status kept as the verdict": ("refusal", "def planted_reader(cases, pod_code):\n    cases['failed'] = pod_code != 0\n"),
    "a refusal credited to the status of a deadline": ("refusal", "def planted_reader(code, refused):\n    return code == 124 and refused\n"),
    "a refusal credited to a status among those of a deadline": ("refusal", "def planted_reader(code, refused):\n    return refused and code in (1, 255)\n"),
    "a deadline handler with a plain status": (
        "deadline",
        "def planted_reader(call):\n    try:\n        return call()\n    except TimeoutExpired as error:\n        return 255, '', type(error).__name__\n",
    ),
    "a deadline handler that shares its status with another error": (
        "deadline",
        "def planted_reader(call):\n    try:\n        return call()\n    except (HostError, subprocess.TimeoutExpired):\n        return AMBIGUOUS_EXIT, ''\n",
    ),
    "a deadline handler that reads the partial output": (
        "deadline",
        "def planted_reader(call, keep):\n    try:\n        return call()\n    except TimeoutExpired as error:\n        keep(error.stderr)\n        raise\n",
    ),
    "a deadline handler that assigns a plain status": (
        "deadline",
        "def planted_reader(call):\n    try:\n        code, out = call()\n    except TimeoutExpired:\n        code, out = 124, ''\n    return code, out\n",
    ),
    "a deadline handler that assigns the status alone": (
        "deadline",
        "def planted_reader(call):\n    code = 0\n    try:\n        call()\n    except TimeoutExpired:\n        code = 124\n    return code\n",
    ),
    "a timer of a clock reading and a name (control, found in round 1 too)": (
        "timer",
        "def planted_reader(call):\n    started = time.monotonic()\n    call()\n    return time.monotonic() - started\n",
    ),
}


COMPOSE_LISTING = "docker compose ps warns of an unset variable on standard error in a healthy run, and a listing that fails exits with an error"
# The two reads of a container's health through ``run_record.whole_line``, which takes the text of a reply whose exit code its caller read.
HEALTH_VALUE = "docker inspect fails with an error when it has no value, and a value of docker inspect does not judge standard error (README)"
# Each call in a phase 2 runner of a reader that is given one text alone, or its streams in a shape of its own (``one_text_reads``), with the reason why no
# diagnostic is lost there.
ENDED_READ = "the command writes its fixed last line only after the read before it exited 0, so a read that failed or was cut has no such line"
ONE_TEXT_READS: dict[tuple[str, str, str], str] = {
    (
        "secret_sinks",
        "http",
        "trailing_status",
    ): "curl with --show-error writes a diagnostic only when it fails, a failure is no answer, and execute keeps the text",
    ("catalog_proof", "health", "whole_line"): HEALTH_VALUE,
    ("stack_nessie", "health", "whole_line"): HEALTH_VALUE,
    ("stack_kafka", "container", "one_container"): COMPOSE_LISTING,
    ("stack_kafka", "dump", "whole_rows"): "the console consumer writes the number of messages that it read on standard error in a healthy run",
    ("stack_monitoring", "container", "one_container"): COMPOSE_LISTING,
    ("stack_nessie", "container", "one_container"): COMPOSE_LISTING,
    ("stack_openbao", "container", "one_container"): COMPOSE_LISTING,
    ("stack_postgres", "container", "one_container"): COMPOSE_LISTING,
    ("stack_postgres", "containers", "whole_rows"): COMPOSE_LISTING,
    ("stack_airbyte", "parse_health", "trailing_status"): "curl writes a diagnostic only when it fails, and a failure's exit code is no answer",
    ("stack_dagster", "http", "numbered_reply"): "the helper on the host writes the raw reply on standard error by design, and the whole text is kept",
    ("stack_groups", "webserver_port", "whole_port"): "the layer gives both streams as one text, so a diagnostic beside the address is no address",
    ("stack_jobs_records", "log_files", "whole_number"): "the layer gives both streams as one text, so a diagnostic beside the count is no count",
    ("secret_sinks", "read_to_end", "ended_text"): ENDED_READ,
    ("stack_dagster", "inbox_listing", "ended_text"): ENDED_READ,
    ("stack_jobs_records", "folder_listing", "ended_text"): ENDED_READ,
    ("stack_jobs_records", "secret_folder", "ended_text"): ENDED_READ,
    ("stack_replay", "measured", "job_product"): "the standard error is given whole but for the memory reading that the run's own wrapper wrote after it",
    ("stack_replay", "health_exit_of", "whole_numbers"): "docker compose run writes the progress of its container on standard error in a healthy run",
}


def readers_of(one_text: bool) -> frozenset[str]:
    """The names of the readers of an exit code and its output that take no standard error (``one_text``), or of those that take it, from their signatures in
    ``tool_reply`` and ``whole_reply``: a new reader is in one of the two sets with no list to extend."""
    return frozenset(name for name, taken in SIGNATURES.items() if {"code", "out"} <= set(taken) and ("err" not in taken) == one_text)


SIGNATURES = {
    name: inspect.signature(reader).parameters for module in (tool_reply, whole_reply) for name, reader in inspect.getmembers(module, inspect.isfunction)
}
ONE_TEXT_READERS, WHOLE_REPLY_READERS = readers_of(True), readers_of(False)


def owners_of(tree: ast.AST) -> dict[int, str]:
    """The name of the innermost function that holds each node; a node outside every function has none."""
    return {id(node): function.name for function in functions(tree) for node in ast.walk(function)}


def plain(node: ast.AST) -> bool:
    """Whether ``node`` is a name or an attribute of one (``err``, ``result.stderr``): no constant, no call and no value that the call itself makes."""
    return isinstance(node, ast.Name) or (isinstance(node, ast.Attribute) and plain(node.value))


def both_streams(call: ast.Call, reader: str) -> bool:
    """Whether ``call`` of a whole-reply reader has one of the two shapes that give it both streams: the exit code and the two streams as three plain arguments
    (``plain``), or one starred name in their place. After a starred name come exactly the arguments that the reader takes after the standard error, so a text
    for the standard error beside a starred pair is one too many. No other starred value and no keyword for the reply is of either shape."""
    named = {word.arg for word in call.keywords}
    if named & {None, "code", "out", "err"} or any(isinstance(value, ast.Starred) for value in call.args[1:]):
        return False
    if call.args and isinstance(call.args[0], ast.Starred):
        after = [name for name, taken in SIGNATURES[reader].items() if taken.kind is not inspect.Parameter.KEYWORD_ONLY and name not in named][3:]
        return isinstance(call.args[0].value, ast.Name) and len(call.args) - 1 == len(after)
    return len(call.args) >= 3 and all(plain(value) for value in call.args[:3])


type Scope = ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda | ast.Module
SCOPES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)


def own_nodes(scope: Scope) -> list[ast.AST]:
    """The nodes of ``scope`` outside every function that it holds: of a function its parameters and its body, of a module the bodies of its classes too. The
    name of an inner function, its defaults and its decorators are of the scope that holds it. A comprehension is of the scope that holds it."""
    found: list[ast.AST] = []
    waiting: list[ast.AST] = [scope.body] if isinstance(scope, ast.Lambda) else list(scope.body)
    if not isinstance(scope, ast.Module):
        waiting += [node for node in ast.walk(scope.args) if isinstance(node, ast.arg)]
    while waiting:
        node = waiting.pop()
        found.append(node)
        if isinstance(node, SCOPES):
            outside = [*node.args.defaults, *(item for item in node.args.kw_defaults if item is not None)]
            waiting += outside if isinstance(node, ast.Lambda) else [*outside, *node.decorator_list]
        elif not isinstance(node, ast.arg):
            waiting += ast.iter_child_nodes(node)
    return found


def bound_here(nodes: Iterable[ast.AST]) -> set[str]:
    """The names that a function whose own nodes are ``nodes`` binds, which are local in all of it (Python's rule), but those that it calls global or
    nonlocal."""
    names: set[str] = set()
    elsewhere: set[str] = set()
    for node in nodes:
        if isinstance(node, ast.arg):
            names.add(node.arg)
        elif isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load):
            names.add(node.id)
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            names.add(node.name)
        elif isinstance(node, ast.alias):
            names.add((node.asname or node.name).split(".")[0])
        elif isinstance(node, ast.ExceptHandler | ast.MatchAs | ast.MatchStar) and node.name is not None:
            names.add(node.name)
        elif isinstance(node, ast.Global | ast.Nonlocal):
            elsewhere.update(node.names)
    return names - elsewhere


def seen_from(nodes: Sequence[ast.AST], around: set[str], module: set[str]) -> set[str]:
    """What a scope with these own nodes sees of the names of the scope around it and of the module: none that it binds, and of those that it calls global the
    module's."""
    called_global = {name for node in nodes if isinstance(node, ast.Global) for name in node.names}
    return (around - bound_here(nodes) - called_global) | (module & called_global)


def scopes_of(tree: ast.Module) -> list[tuple[Scope, Scope | None, list[ast.AST]]]:
    """Each scope of a file with the one that holds it and its own nodes, the outer ones first."""
    found: list[tuple[Scope, Scope | None, list[ast.AST]]] = [(tree, None, own_nodes(tree))]
    for scope, _, nodes in found:
        found.extend((node, scope, own_nodes(node)) for node in nodes if isinstance(node, SCOPES))
    return found


def one_text_reads(source: str) -> list[tuple[str, str]]:
    """The function and the reader of each use of a reader that gives it no standard error: a reader that takes one text (``ONE_TEXT_READERS``), and a
    whole-reply reader (``WHOLE_REPLY_READERS``) in any shape but those of ``both_streams``, a reader that is handed on as a value included. A plain name is
    none when the scope that Python takes it from binds it by a ``def`` alone (``own_functions``): a method of that name is not what the name means."""
    tree = ast.parse(source)
    parents, owners = parents_of(tree), owners_of(tree)
    found: list[tuple[str, str]] = []
    own: dict[int, set[str]] = {}
    for scope, outer, nodes in scopes_of(tree):
        around = seen_from(nodes, own[id(outer)], own[id(tree)]) if outer is not None else set()
        own[id(scope)] = own_functions(scope, nodes, parents) | around
        for node in nodes:
            name = terminal(node)
            if name not in ONE_TEXT_READERS | WHOLE_REPLY_READERS or (isinstance(node, ast.Name) and name in own[id(scope)]):
                continue
            call = parents.get(id(node))
            whole = isinstance(call, ast.Call) and call.func is node and name in WHOLE_REPLY_READERS and both_streams(call, name)
            if not whole:
                found.append((owners.get(id(node), "<module>"), name))
    return found


def own_functions(scope: Scope, nodes: Sequence[ast.AST], parents: Mapping[int, ast.AST]) -> set[str]:
    """The names that ``scope`` binds by a ``def`` straight in its body and in no other way."""
    defined = {id(node): node.name for node in nodes if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and parents.get(id(node)) is scope}
    return set(defined.values()) - bound_here(node for node in nodes if id(node) not in defined and not in_class(node, scope, parents))


def in_class(node: ast.AST, scope: Scope, parents: Mapping[int, ast.AST]) -> bool:
    """Whether ``node`` is in the body of a class of ``scope``, whose names are the class's own."""
    current = parents.get(id(node))
    while current is not None and current is not scope:
        if isinstance(current, ast.ClassDef):
            return True
        current = parents.get(id(current))
    return False


def clock_call(node: ast.AST) -> bool:
    return isinstance(node, ast.Call) and terminal(node.func) in CLOCKS and (not isinstance(node.func, ast.Attribute) or terminal(node.func.value) == "time")


def parents_of(tree: ast.AST) -> dict[int, ast.AST]:
    return {id(child): node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}


def in_sleep(node: ast.AST, parents: dict[int, ast.AST]) -> bool:
    """Whether ``node`` is part of the argument of a ``sleep``: the time left to wait, which no one keeps."""
    current = parents.get(id(node))
    while current is not None and not isinstance(current, ast.FunctionDef | ast.AsyncFunctionDef):
        if isinstance(current, ast.Call) and terminal(current.func) == "sleep":
            return True
        current = parents.get(id(current))
    return False


def result_streams(nodes: Sequence[ast.AST], known: Iterable[str]) -> set[str]:
    """The names in a scope, given its own ``nodes``, that hold text of the ``stdout`` or ``stderr`` of a process's result (``result.stdout``), the ``out``
    and ``err`` that a three-value layer gives apart, and the names bound from such a value, until nothing more is bound. A parameter is none of them: what a
    layer gave is judged by its own caller. ``known`` are such names of the scopes around it."""
    names = set(known)
    for node in nodes:
        # ``code, out, err = layer(...)``: a layer that gives the two streams apart.
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) and isinstance(node.targets[0], ast.Tuple) and len(node.targets[0].elts) == 3:
            names.update(item.id for item in node.targets[0].elts if isinstance(item, ast.Name) and item.id in STREAMS)
        # ``code, text, warning = layer(...)`` and ``code, text = layer(...)``: whatever the names, what follows an exit status is the output of the command.
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
            for target in node.targets:
                if isinstance(target, ast.Tuple) and len(target.elts) in (2, 3):
                    first, *rest = target.elts
                    if isinstance(first, ast.Name) and status_name(first.id):
                        names.update(item.id for item in rest if isinstance(item, ast.Name) and item.id != "_")
    grown = True
    while grown:
        grown = False
        for node in nodes:
            targets: list[ast.expr] = []
            if isinstance(node, ast.Assign | ast.AnnAssign | ast.NamedExpr) and node.value is not None and derived(node.value, names):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            # ``for line in result.stdout.split("\n")`` and its comprehension: each line of a stream is a stream (part B: the memory reader of
            # ``stack_replay`` read each line of ``docker stats`` past the scan).
            elif isinstance(node, ast.For | ast.AsyncFor | ast.comprehension) and derived(node.iter, names):
                targets = [node.target]
            for target in targets:
                for item in ast.walk(target):
                    if isinstance(item, ast.Name) and item.id not in names and item.id != "_":
                        names.add(item.id)
                        grown = True
    return names


def in_loop(node: ast.AST, parents: dict[int, ast.AST]) -> bool:
    """Whether ``node`` is inside a ``while`` or ``for`` of its function."""
    current = parents.get(id(node))
    while current is not None and not isinstance(current, ast.FunctionDef | ast.AsyncFunctionDef):
        if isinstance(current, ast.While | ast.For | ast.AsyncFor):
            return True
        current = parents.get(id(current))
    return False


def saved_names(nodes: Sequence[ast.AST], known: Iterable[str]) -> set[str]:
    """The names in a scope, given its own ``nodes``, that hold a saved label or line: a name bound by a ``for`` or a comprehension over something that
    reads a saved list (``SAVED``), and a name bound from such a value, until nothing more is bound. ``known`` are such names of the scopes around it."""

    def reads_saved(node: ast.AST, names: set[str]) -> bool:
        return any((isinstance(item, ast.Attribute) and item.attr in SAVED) or (isinstance(item, ast.Name) and item.id in names) for item in ast.walk(node))

    names = set(known)
    grown = True
    while grown:
        grown = False
        for node in nodes:
            targets: list[ast.expr] = []
            if isinstance(node, ast.For | ast.comprehension) and reads_saved(node.iter, names):
                targets = [node.target]
            elif isinstance(node, ast.Assign) and isinstance(node.value, ast.Subscript | ast.Name | ast.Attribute) and reads_saved(node.value, names):
                targets = list(node.targets)
            for target in targets:
                for item in ast.walk(target):
                    if isinstance(item, ast.Name) and item.id not in names:
                        names.add(item.id)
                        grown = True
    return names


def saved_value(node: ast.AST, names: set[str]) -> bool:
    """Whether ``node`` is made of a saved label or line: an attribute of ``SAVED`` (``host.log``, ``record.commands``) and a part, a method result or a text
    made of one, or a name bound from one (``names``). ``host.log[-1].partition(": ")`` is one."""
    if isinstance(node, ast.Attribute):
        return node.attr in SAVED or saved_value(node.value, names)
    if isinstance(node, ast.Name):
        return node.id in names
    if isinstance(node, ast.Subscript):
        return saved_value(node.value, names)
    if isinstance(node, ast.Call):
        return isinstance(node.func, ast.Attribute) and saved_value(node.func.value, names)
    if isinstance(node, ast.BinOp):
        return saved_value(node.left, names) or saved_value(node.right, names)
    if isinstance(node, ast.IfExp):
        return saved_value(node.body, names) or saved_value(node.orelse, names)
    if isinstance(node, ast.Tuple | ast.List):
        return any(saved_value(item, names) for item in node.elts)
    return False


def clock_names(nodes: Sequence[ast.AST], known: Iterable[str]) -> set[str]:
    """The names in a scope, given its own ``nodes``, that hold one reading of a clock (``started = time.monotonic()``), and ``known``."""
    names = set(known)
    for node in nodes:
        if isinstance(node, ast.Assign | ast.AnnAssign | ast.NamedExpr) and node.value is not None and clock_call(node.value):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names.update(item.id for target in targets for item in ast.walk(target) if isinstance(item, ast.Name))
    return names


def reading(node: ast.AST, names: set[str]) -> bool:
    """Whether ``node`` is a reading of a clock: the call itself or a name that holds one."""
    return clock_call(node) or (isinstance(node, ast.Name) and node.id in names)


def breaches(source: str) -> list[Reading]:
    """The function, line, kind, column, end line and end column of each recap, number, timer and saved-label reading in ``source``. Each reading is its own
    syntax-tree node (round 4): two calls that start at the same place (``leak.split(": ")[0].startswith("x")``) are two readings that end at different
    places, and so are two readings on one line (round 3)."""
    tree = ast.parse(source)
    parents = parents_of(tree)
    owner = owners_of(tree)
    found: dict[tuple[int, str, str], Reading] = {}

    def add(where: str, kind: str, node: ast.expr) -> None:
        found[(id(node), where, kind)] = (where, node.lineno, kind, node.col_offset, node.end_lineno or node.lineno, node.end_col_offset or node.col_offset)

    for node in ast.walk(tree):
        where = owner.get(id(node), "<module>")
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and RECAP_WORDS.search(node.value):
            add(where, "recap", node)
        if isinstance(node, ast.expr) and memory_reading(node):
            add(where, "memory", node)
        if isinstance(node, ast.expr) and failed_status(node, parents) and credited(node, parents):
            add(where, "refusal", node)
        if isinstance(node, ast.ExceptHandler):
            for part in own_deadline(node):
                add(where, "deadline", part)
    # The names of each kind that a scope knows: its own, and those of the scopes around it that it does not bind itself.
    known: dict[int, tuple[set[str], set[str], set[str], set[str]]] = {}
    for scope, outer, nodes in scopes_of(tree):
        around = [set[str]()] * 4 if outer is None else [seen_from(nodes, *names) for names in zip(known[id(outer)], known[id(tree)], strict=True)]
        streams, saved = result_streams(nodes, around[0]), saved_names(nodes, around[1])
        failures, readings = failure_names(nodes, around[2]), clock_names(nodes, around[3])
        known[id(scope)] = streams, saved, failures, readings
        for node in nodes:
            where = owner.get(id(node), "<module>")
            # The later reading first: ``time.monotonic() - started`` and ``ended - started`` with both names assigned from a clock.
            if (
                isinstance(node, ast.BinOp)
                and isinstance(node.op, ast.Sub)
                and reading(node.left, readings)
                and (clock_call(node.left) or reading(node.right, readings))
                and not isinstance(parents.get(id(node)), ast.Compare)
                and not in_loop(node, parents)
                and not in_sleep(node, parents)
            ):
                add(where, "timer", node)
            if isinstance(node, ast.expr) and misplaced_failure(node, failures, parents):
                add(where, "refusal", node)
            if not isinstance(node, ast.Call):
                continue
            name = terminal(node.func)
            receiver = [node.func.value] if isinstance(node.func, ast.Attribute) else []
            operands = [*receiver, *node.args]
            if name in NUMBER_CASTS and any(reads_output(operand, streams) for operand in node.args):
                add(where, "number", node)
            if name in DIGIT_TESTS and any(derived(operand, streams) for operand in receiver):
                add(where, "number", node)
            if name in PATTERN_CALLS and digit_pattern(node, tree) and any(reads_output(operand, streams) for operand in node.args):
                add(where, "number", node)
            if (name in TEXT_TESTS or name in PATTERN_CALLS) and any(saved_value(operand, saved) for operand in operands):
                add(where, "saved label", node)
        for node in nodes:
            where = owner.get(id(node), "<module>")
            if not isinstance(node, ast.Compare):
                continue
            parts = (node.left, *node.comparators)
            if (
                any(isinstance(op, ast.In | ast.NotIn) for op in node.ops)
                and any(isinstance(part, ast.Constant) and isinstance(part.value, str) for part in parts)
                and any(saved_value(part, saved) for part in parts)
            ):
                add(where, "saved label", node)
    return sorted(found.values())


def constant(node: ast.AST, values: frozenset[int]) -> bool:
    return isinstance(node, ast.Constant) and type(node.value) is int and node.value in values


def status_value(node: ast.AST) -> bool:
    """Whether ``node`` is an exit status: a name or an attribute that names one (``status_name``), or the first part of a reply (``reply[0]``)."""
    if isinstance(node, ast.Subscript):
        return constant(node.slice, frozenset({0}))
    return isinstance(node, ast.Name | ast.Attribute) and status_name(terminal(node))


def failed_status(node: ast.AST, parents: dict[int, ast.AST]) -> bool:
    """Whether ``node`` compares an exit status so that a deadline can satisfy it: with other than 0 (``code != 0``, ``code > 0``, ``not code == 0``,
    ``code not in (0,)``) or with a status that a runner gives a deadline (``DEADLINE_STATUSES``). A comparison with another number (``code == 2``) is none."""
    if not isinstance(node, ast.Compare) or len(node.ops) != 1:
        return False
    left, comparison, right = node.left, node.ops[0], node.comparators[0]
    if isinstance(comparison, ast.In | ast.NotIn) and isinstance(right, ast.Tuple | ast.List | ast.Set) and status_value(left):
        wanted = DEADLINE_STATUSES if isinstance(comparison, ast.In) else frozenset({0})
        return any(constant(item, wanted) for item in right.elts)
    if status_value(right):
        left, right = right, left
    elif isinstance(comparison, ast.Lt | ast.LtE):
        return False
    if not status_value(left):
        return False
    if isinstance(comparison, ast.Eq):
        parent = parents.get(id(node))
        negated = isinstance(parent, ast.UnaryOp) and isinstance(parent.op, ast.Not)
        return constant(right, frozenset({0}) if negated else DEADLINE_STATUSES)
    # The first part of a tuple is a status when it is compared with success alone: a count of a recap (``recap[0] > 0``) is none.
    compared = ast.NotEq if isinstance(left, ast.Subscript) else ast.NotEq | ast.Gt | ast.Lt
    return isinstance(comparison, compared) and constant(right, frozenset({0}))


def credited(node: ast.AST, parents: dict[int, ast.AST]) -> bool:
    """Whether the comparison ``node`` counts for a verdict: it is one condition of an ``and``, or its whole expression is a value (returned, assigned or
    given to a call). A plain test of an ``if`` or a loop (``if code != 0: raise``), alone or in an ``or``, is the refusal of a reply and none."""
    current, parent = node, parents.get(id(node))
    while isinstance(parent, ast.BoolOp | ast.UnaryOp | ast.Compare):
        if isinstance(parent, ast.BoolOp) and isinstance(parent.op, ast.And):
            return True
        current, parent = parent, parents.get(id(parent))
    if isinstance(parent, ast.If | ast.While | ast.IfExp | ast.Assert):
        return current is not parent.test
    return not (isinstance(parent, ast.comprehension) and any(current is condition for condition in parent.ifs))


def failure_names(nodes: Sequence[ast.AST], known: Iterable[str]) -> set[str]:
    """The names that a scope, given its own ``nodes``, binds to the answer of one of ``FAILURE_READERS``, and ``known``."""
    return set(known) | {
        target.id
        for node in nodes
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) and terminal(node.value.func) in FAILURE_READERS
        for target in node.targets
        if isinstance(target, ast.Name)
    }


def failure_placed(node: ast.AST, parents: dict[int, ast.AST]) -> bool:
    """Whether an answer of ``FAILURE_READERS`` is in one of the places that can read no success from it: under ``and``, ``or`` and ``bool(...)`` and as the
    body of a conditional expression, up to a whole value (returned, assigned or given to a call) or the test of an ``if``. Every other place fails closed: a
    negation, a comparison, the test or the other branch of a conditional expression and a part of a list among them."""
    current, parent = node, parents.get(id(node))
    while (
        isinstance(parent, ast.BoolOp)
        or (isinstance(parent, ast.IfExp) and parent.body is current)
        or (isinstance(parent, ast.Call) and parent.func is not current and terminal(parent.func) == "bool")
    ):
        current, parent = parent, parents.get(id(parent))
    if isinstance(parent, ast.If):
        return parent.test is current
    return isinstance(parent, ast.Return | ast.Assign | ast.keyword) or (isinstance(parent, ast.Call) and parent.func is not current)


def misplaced_failure(node: ast.AST, names: set[str], parents: dict[int, ast.AST]) -> bool:
    """Whether ``node`` is an answer of ``FAILURE_READERS`` (its call, or one of ``names``) outside the places of ``failure_placed``, or such a reader that is
    handed on as a value. A deadline is no failure of the command's own, so any other place may take it for a success."""
    parent = parents.get(id(node))
    if isinstance(node, ast.Name | ast.Attribute) and terminal(node) in FAILURE_READERS:
        return not (isinstance(parent, ast.Call) and parent.func is node)
    asked = isinstance(node, ast.Call) and terminal(node.func) in FAILURE_READERS
    kept = isinstance(node, ast.Name) and node.id in names and isinstance(node.ctx, ast.Load)
    return (asked or kept) and not failure_placed(node, parents)


def own_deadline(handler: ast.ExceptHandler) -> list[ast.expr]:
    """The parts of a handler of ``TimeoutExpired`` that give the deadline a form of the runner's own: a status that is a number or a constant's name, given
    first in a tuple or assigned to a status, and a partial stream of the error (``PARTIAL_STREAMS``). The one reader is ``tool_reply.timed_out_reply``."""
    if handler.type is None or not any(terminal(item) == "TimeoutExpired" for item in ast.walk(handler.type) if isinstance(item, ast.Name | ast.Attribute)):
        return []

    def fixed(value: ast.AST) -> bool:
        number = isinstance(value, ast.Constant) and type(value.value) is int
        return number or (isinstance(value, ast.Name | ast.Attribute) and terminal(value).isupper())

    found: list[ast.expr] = []
    for node in (item for statement in handler.body for item in ast.walk(statement)):
        if isinstance(node, ast.Return | ast.Assign) and node.value is not None:
            to_status = isinstance(node, ast.Assign) and any(status_value(target) for target in node.targets)
            first = node.value.elts[0] if isinstance(node.value, ast.Tuple) and node.value.elts else node.value if to_status else None
            if first is not None and fixed(first):
                found.append(node.value)
        if isinstance(node, ast.Attribute) and node.attr in PARTIAL_STREAMS and isinstance(node.value, ast.Name) and node.value.id == handler.name:
            found.append(node)
    return found


def unlisted(modules: Iterable[str]) -> list[str]:
    """Each module of ``tests/e2e`` that no list names, and each ``stack_`` runner that is not in ``PHASE_2``: the scan would read past it."""
    return sorted(name for name in modules if name not in PHASE_2 and (name not in OTHER_MODULES or name.startswith("stack_")))


def memory_reading(node: ast.AST) -> bool:
    """Whether ``node`` reads a memory figure of a reply: a pattern of digits that names two units of ``docker stats``, a class of their letters
    (``[KMGT]?i?B``), or a table, list, tuple or set with two units of ``MEMORY_UNITS`` among its constant keys or items. A text that names one unit
    (``"11008 MiB"``) or names units in words with no pattern of digits (``"200 GiB ... 125 MiB/s"``) is none."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        named = len(set(MEMORY_UNIT_WORDS.findall(node.value))) >= 2
        return MEMORY_UNIT_CLASS.search(node.value) is not None or (named and DIGIT_CLASS.search(node.value) is not None)
    items: list[ast.expr | None] = []
    if isinstance(node, ast.Dict):
        items = list(node.keys)
    elif isinstance(node, ast.Tuple | ast.List | ast.Set):
        items = list(node.elts)
    units = {item.value for item in items if isinstance(item, ast.Constant) and isinstance(item.value, str) and item.value in MEMORY_UNITS}
    return len(units) >= 2


def status_name(name: str) -> bool:
    """Whether ``name`` names an exit status: one of ``STATUS_NAMES``, or a name whose words (split at ``_``) hold one of ``STATUS_WORDS``."""
    return name in STATUS_NAMES or not STATUS_WORDS.isdisjoint(name.split("_"))


def digits_in(pattern: str) -> bool:
    """Whether ``pattern`` reads a number: a run of digits and nothing else (``DIGITS``), or a group of digits inside its text (``DIGIT_GROUP``)."""
    return DIGITS.fullmatch(pattern) is not None or DIGIT_GROUP.search(pattern) is not None


def digit_pattern(call: ast.Call, tree: ast.AST) -> bool:
    """Whether ``call`` applies a pattern that reads a number (``digits_in``): ``PATTERN.match(...)`` of a name bound in the file to such a pattern, or
    ``re.fullmatch(...)`` and its kin with such a pattern written in the call or bound to a name."""
    func = call.func
    if not isinstance(func, ast.Attribute):
        return False
    receiver = func.value

    def holds_digits(name: str) -> bool:
        return any(
            isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == name for target in node.targets)
            and any(isinstance(item, ast.Constant) and isinstance(item.value, str) and digits_in(item.value) for item in ast.walk(node.value))
            for node in ast.walk(tree)
        )

    if isinstance(receiver, ast.Name) and receiver.id != "re":
        return holds_digits(receiver.id)
    if isinstance(receiver, ast.Name) and call.args:
        pattern = call.args[0]
        if isinstance(pattern, ast.Constant):
            return isinstance(pattern.value, str) and digits_in(pattern.value)
        return isinstance(pattern, ast.Name) and holds_digits(pattern.id)
    return False


def runner_path(name: str) -> Path:
    return ROOT / E2E / f"{name}.py"


def present_runners() -> Iterator[str]:
    return (name for name in PHASE_2 if runner_path(name).is_file())


class Scan(unittest.TestCase):
    def test_the_scan_flags_each_kind_of_reading(self) -> None:
        source = """
import re
import time

PATTERN = re.compile(r"changed=(\\d+) unreachable=(\\d+)")
NUMBERS = re.compile(r"[0-9]+")

def recap_reader(result):
    return PATTERN.search(result.stdout)

def number_reader(result, other):
    out = result.stdout
    a = int(out)
    z = int(other)
    b = int(result.stdout.strip())
    c = out.isdigit()
    d = NUMBERS.fullmatch(out)
    e = float(result.stderr)
    return a, b, c, d, e, z

def timer(call):
    started = time.monotonic()
    call()
    return time.monotonic() - started

def deadline(started, limit):
    while time.monotonic() - started < limit:
        pass
    return time.monotonic() < started + limit

def labels(host):
    a = [line for line in host.log if "ansible rotated" in line]
    for item in host.leaks:
        b = item.partition(": ")[0]
    c = [text.startswith("make") for text in host.record.commands]
    d = len(host.log)
    host.log.append("== x: exit 0")
    return a, b, c, d
"""
        found = breaches(source)
        self.assertEqual(
            [
                ("<module>", 5, "recap", 21, 5, 55),
                ("labels", 32, "saved label", 38, 32, 63),
                ("labels", 34, "saved label", 12, 34, 32),
                ("labels", 35, "saved label", 9, 35, 32),
                ("number_reader", 13, "number", 8, 13, 16),
                ("number_reader", 15, "number", 8, 15, 34),
                ("number_reader", 16, "number", 8, 16, 21),
                ("number_reader", 17, "number", 8, 17, 30),
                ("number_reader", 18, "number", 8, 18, 28),
                # The recap's pattern holds groups of digits: it reads numbers too (part B's widened scan).
                ("recap_reader", 9, "number", 11, 9, 40),
                ("timer", 24, "timer", 11, 24, 37),
            ],
            [item for item in found if item[2] != "recap" or item[0] == "<module>"],
        )
        self.assertEqual([("<module>", 5, "recap", 21, 5, 55)], [item for item in found if item[2] == "recap"])

    def test_a_clean_source_has_no_breach(self) -> None:
        source = """
import time
from tests.fast.tool_reply import recap_summary, probe_number, timed

def reads(result, host):
    counts = recap_summary(result.stdout, "localhost")
    number = probe_number(result.returncode, result.stdout, result.stderr)
    found = timed(lambda: host.run())
    until = time.monotonic() + 5
    while time.monotonic() < until:
        host.log.append(host.evidence.command("a label", 0))
    return counts, number, found, len(host.log), bool(host.commands)
"""
        self.assertEqual([], breaches(source))

    def test_a_test_of_a_status_that_refuses_a_reply_is_no_credit(self) -> None:
        source = """
def clean(stack, registry, record):
    code, output = stack.run("x")
    if code != 0:
        raise RuntimeError("x")
    if code != 0 or not output:
        return None
    first = [] if code != 0 else [output]
    kept = [item for item in first if item.returncode != 0]
    try:
        reply = stack.run("y")
    except TimeoutExpired as error:
        reply = timed_out_reply(error, 255)
    except HostError as error:
        return 255, "", type(error).__name__
    try:
        stack.run("z")
    except subprocess.TimeoutExpired:
        return None
    a = own_failure(code) and "refused" in output
    d = own_failure(code) if first else code == 0
    if own_failure(code) or passed_deadline(code):
        return None
    b = code == 0 and bool(output), code == 2 and "usage" in output, code in (1, 2) and output
    c = len(output) > 0 and output != 0
    return first, kept, reply, a, b, c, d
"""
        self.assertEqual([], breaches(source))

    def test_every_module_is_in_one_list(self) -> None:
        """T3: ``stack_nessie`` was in no list, and nothing said so. Each module of the folder is a phase 2 runner that the scan reads or is named with the
        other work that it belongs to."""
        self.assertEqual([], unlisted(path.stem for path in (ROOT / E2E).glob("*.py")))
        self.assertEqual(set(), set(PHASE_2) & set(OTHER_MODULES))
        self.assertEqual(sorted(set(PHASE_2)), sorted(PHASE_2))
        self.assertEqual([], [name for name in OTHER_MODULES if name.startswith("stack_")])

    def test_a_new_runner_in_no_list_is_found(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            for name in ("stack_nessie", "stack_planted", "planted_runner", "commit_guards"):
                (Path(folder) / f"{name}.py").write_text("from scripts.process import run_command\n")
            self.assertEqual(["planted_runner", "stack_planted"], unlisted(path.stem for path in Path(folder).glob("*.py")))
        with mock.patch.dict(OTHER_MODULES, {"stack_planted": "elsewhere"}):
            self.assertEqual(["stack_planted"], unlisted(["stack_planted"]))

    def test_every_phase_2_runner_has_no_breach(self) -> None:
        checked = 0
        for name in present_runners():
            checked += 1
            with self.subTest(runner=name):
                self.assertEqual([], breaches(runner_path(name).read_text()))
        if not checked:
            self.skipTest("no phase 2 runner is in this checkout")

    def test_each_widened_form_is_found_in_its_own_planted_file(self) -> None:
        """Round 2 (review of round 1): the forms below read a reply or a label past the scan. Each is one planted file that the scan must flag."""
        for form, (kind, plant) in WIDENED_PLANTS.items():
            with self.subTest(form), tempfile.TemporaryDirectory() as folder:
                path = Path(folder) / f"planted_{form.replace(' ', '_')}.py"
                path.write_text(PLANT_HEAD + plant)
                found = breaches(path.read_text())
                self.assertIn(kind, {item[2] for item in found if item[0] == "planted_reader"}, found)

    def test_each_widened_form_is_not_flagged_when_it_reads_no_reply_and_no_label(self) -> None:
        source = (
            PLANT_HEAD
            + """
def clean(call, host, flags):
    started = time.monotonic()
    value = call()
    elapsed_log = len(host.log)
    until = time.monotonic() + 5
    left = until - time.monotonic()
    count = int(host.counts.get("count", 0))
    a = re.fullmatch(r"[0-9]+", flags)
    b = host.record.checks.partition(":")
    c = "m6a.2xlarge with 200 GiB encrypted gp3 at 3,000 IOPS and 125 MiB/s"
    d = {"heavy figure": "11008 MiB", "units": ("MiB",)}
    for line in flags.split("\\n"):
        e = int(line)
    codec_name, text = host.run(["x"])
    f = re.fullmatch(r"v1\\.2", text), int(codec_name)
    code, out = host.run(["y"])
    g = re.fullmatch(r"version [a-z]+", out)
    return value, elapsed_log, left, count, a, b, started, c, d, e, f, g
"""
        )
        self.assertEqual([], breaches(source))

    def test_a_parser_planted_in_any_phase_2_runner_is_found(self) -> None:
        """Each planted reader, of each kind and each widened form, is added to the real source of each runner, so a runner that the scan cannot read, or
        reads past, fails here."""
        plants = {
            "recap": 'def planted_reader(result):\n    return re.search(r"changed=([0-9]+) unreachable=([0-9]+)", result.stdout)\n',
            "number": "def planted_reader(result):\n    return int(result.stdout.strip())\n",
            "timer": "def planted_reader(call):\n    import time\n    started = time.monotonic()\n    call()\n    return time.monotonic() - started\n",
            "saved label": 'def planted_reader(host):\n    return [line for line in host.log if "x" in line]\n',
            "memory": 'def planted_reader(usage):\n    return re.fullmatch(r"([0-9.]+)(KiB|MiB|GiB) / .*", usage)\n',
        }
        checked = 0
        wanted = {**{kind: (kind, plant) for kind, plant in plants.items()}, **WIDENED_PLANTS}
        # Every form is planted at once, each under its own name, so each runner is read once and not once for each form.
        named = {form: f"planted_reader_{number}" for number, form in enumerate(wanted)}
        planted = "\n\n".join(plant.replace("planted_reader", named[form]) for form, (_, plant) in wanted.items())
        for name in present_runners():
            checked += 1
            found = {(item[0], item[2]) for item in breaches(runner_path(name).read_text() + "\n\n" + planted)}
            for form, (kind, _) in wanted.items():
                with self.subTest(runner=name, form=form):
                    self.assertIn((named[form], kind), found)
        if not checked:
            self.skipTest("no phase 2 runner is in this checkout")

    def test_each_read_of_one_text_alone_in_the_runners_is_listed_with_its_reason(self) -> None:
        """Round 3: a diagnostic beside a whole output passed where the layer dropped standard error first. A reader that takes one text sees no diagnostic,
        and a whole-reply reader that is not called with both streams (``both_streams``) may see none, so each such call is listed with the reason why nothing
        is lost there."""
        runners = {name: runner_path(name).read_text() for name in present_runners()}
        if not runners:
            self.skipTest("no phase 2 runner is in this checkout")
        found = sorted((name, *read) for name, source in runners.items() for read in one_text_reads(source))
        self.assertEqual(sorted(read for read in ONE_TEXT_READS if read[0] in runners), found)
        self.assertEqual([], [read for read, reason in ONE_TEXT_READS.items() if len(reason.split()) < 5])

    def test_a_read_of_one_text_alone_is_found_in_each_form(self) -> None:
        for form, line in {
            "a number": "whole_number(code, out)",
            "a number through the module": "tool_reply.whole_number(code, out)",
            "a port": "whole_port(code, out)",
            "a numbered reply": "numbered_reply(code, out)",
            "a trailing status": "trailing_status(code, out)",
            "the lines of a tool": "whole_rows(code, out, form)",
            "a container": "one_container(*reply)",
            "no text for the diagnostic": 'topic_summary(code, out, "", "a")',
            "no text for the diagnostic, by name": 'probe_number(code, out, err="")',
            "None for the diagnostic": "whole_numbers(code, out, None, '{}')",
            "no text for the lines of a tool": 'tool_lines(code, out, "", form)',
            "no text for the document of a tool": 'tool_document(code, out, "")',
            "no text for the product row": 'own_reply(code, out, "", row="a")',
        }.items():
            with self.subTest(form):
                reader = line.partition("(")[0].rpartition(".")[2]
                self.assertEqual([("planted_reader", reader)], one_text_reads(f"def planted_reader(code, out):\n    return {line}\n"))

    def test_a_reader_call_of_another_shape_fails_closed(self) -> None:
        """Round 4, finding 5: ``probe_number(*pair, "")`` read past the scan, which looked for a constant in one place. A call passes only with three plain
        arguments, or with one starred name in their place and nothing more than the reader takes after them."""
        for line in (
            'probe_number(*pair, "")',
            'probe_number(code, out, err="")',
            "probe_number(code, out, err=err)",
            "probe_number(code=code, out=out, err=err)",
            "probe_number(**reply)",
            "probe_number(code, *pair)",
            "probe_number(*pair, *rest)",
            "probe_number(*pair, err)",
            "probe_number(*pair, err=err)",
            "probe_number(*(code, out, ''))",
            "probe_number(*reply[:2], '')",
            "probe_number(*read(code))",
            "probe_number(0, out, err)",
            "probe_number(code, out, str())",
            "probe_number(code, out, '' or err)",
            "probe_number(code, out, err or '')",
            "probe_number(code, out, reply[2])",
            "probe_number(code, out, f'')",
            "probe_number(code, out)",
            "probe_number(code, out + err, err)",
            "whole_numbers(*pair, '', '{}')",
            "whole_numbers(*pair, '', form='{}')",
            "topic_summary(*pair, '', 'a', 1)",
            "topic_summary(*pair, '', 'a', broker=1)",
            "own_reply(*pair, '', row='a')",
            "own_reply(*pair, **rest)",
            "own_reply(code, out, err, **rest)",
            "topic_summary(*pair, 'a')",
            "topic_summary(code, out, err, *rest)",
            "probe_number(code, out, read(code).stderr)",
            "list(map(probe_number, codes, outs, errors))",
            "partial(probe_number, code, out)",
            "(probe_number if flag else other)(code, out, '')",
        ):
            with self.subTest(line):
                reader = next(name for name in ("probe_number", "whole_numbers", "topic_summary", "own_reply") if name in line)
                source = f"def planted_reader(code, out, err, pair, reply):\n    return {line}\n"
                self.assertEqual([("planted_reader", reader)], one_text_reads(source))

    def test_a_reader_called_outside_a_function_is_read_once(self) -> None:
        self.assertEqual([("<module>", "probe_number")], one_text_reads('FOUND = probe_number(code, out, "")\n'))
        nested = 'def planted_reader(code, out):\n    def inner():\n        return probe_number(code, out, "")\n    return inner\n'
        self.assertEqual([("inner", "probe_number")], one_text_reads(nested))

    def test_a_function_of_the_runner_with_the_name_of_a_reader_is_no_reader(self) -> None:
        """``stack_openbao`` has a check named ``published_port``, which is no call of the module's reader."""
        self.assertEqual([], one_text_reads("def published_port(stack):\n    return stack\n\n\ndef local(stack):\n    published_port(stack)\n"))
        source = "def published_port(stack):\n    return stack\n\n\ndef local(code, out):\n    return tool_reply.published_port(code, out, '')\n"
        self.assertEqual([("local", "published_port")], one_text_reads(source))

    def test_a_method_or_an_inner_function_with_the_name_of_a_reader_hides_no_reader(self) -> None:
        """Round 5, finding 5: a method ``probe_number`` of any class of the file exempted each call of the reader, although a plain name never means it."""
        call = '\n\ndef planted_reader(code, out):\n    return probe_number(code, out, "")\n'
        inner = "def planted_reader(code, out):\n    def probe_number(code):\n        return 1\n    return probe_number(code)\n"
        self.assertEqual([], one_text_reads(inner))
        imported = "def probe_number():\n    return 1\n\n\ndef planted_reader(code, out):\n    from tests.fast.tool_reply import probe_number\n"
        self.assertEqual([("planted_reader", "probe_number")], one_text_reads(imported + "    return probe_number(code, out, '')\n"))
        rebound = "def probe_number():\n    return 1\n\n\nprobe_number = tool_reply.whole_text\n"
        self.assertEqual([("<module>", "probe_number"), ("planted_reader", "probe_number")], one_text_reads(rebound + call))
        for label, other in (
            ("a method", "class Other:\n    def probe_number(self):\n        return 1\n"),
            ("a function in another function", "def other():\n    def probe_number():\n        return 1\n    return 2\n"),
        ):
            with self.subTest(label):
                self.assertEqual([("planted_reader", "probe_number")], one_text_reads(other + call))

    def test_a_failure_answer_in_another_place_fails_closed(self) -> None:
        """Round 4, finding 5: ``True if not own_failure(code) else False`` read past the scan, which looked for some forms of a negation and a comparison. An
        answer passes only under ``and``, ``or`` and ``bool``, as the body of a conditional expression, as the test of an ``if`` or as a whole value."""
        answers = {"own_failure(code)": "", "passed_deadline(code)": "", "tool_reply.own_failure(code, 1)": "", "failed": "    failed = own_failure(code)\n"}
        for form in (
            "return True if not {} else False",
            "return True if {} else False",
            "return code == 0 if flag else {}",
            "return {} in flags",
            "return {} == flag",
            "return not {}",
            "return not bool({})",
            "return not ({} and flag)",
            "return not ({} or flag)",
            "return bool({} and flag) == flag",
            "return not ({} if flag else flag)",
            "return (flag if {} and flag else code)",
            "return {} ^ True",
            "return 1 - {}",
            "return [flag, {}]",
            "return (code, {})",
            "return {{'read': {}}}",
            "return f'{{{}}}'",
            "return [item for item in flags if {}]",
            "return lambda: {}",
            "return {}.real",
            "flag &= {}",
            "flag: bool = {}",
            "assert not {}",
            "if not {}:\n        return True",
            "if ({} and flag) is False:\n        return True",
            "if (kept := {}):\n        return True",
            "while {}:\n        flag = True",
            "match {}:\n        case False:\n            return True",
        ):
            for answer, before in answers.items():
                with self.subTest(form=form, answer=answer):
                    source = f"def planted_reader(code, flags, flag):\n{before}    {form.format(answer)}\n"
                    self.assertEqual({("planted_reader", "refusal")}, {(item[0], item[2]) for item in breaches(source)}, source)
        with self.subTest("the reader itself as a value"):
            self.assertEqual(["refusal"], [item[2] for item in breaches("def planted_reader(codes):\n    return list(map(own_failure, codes))\n")])

    def test_the_code_outside_every_function_is_read_as_a_function_is(self) -> None:
        """Round 5, finding 5: the rules that follow a name read each function and no code at module level or in the body of a class."""
        for kind, line in (
            ("refusal", "passed = not own_failure(code)"),
            ("refusal", "failed = own_failure(code)\npassed = not failed"),
            ("refusal", "answers = list(map(own_failure, codes))"),
            ("number", "code, out, err = layer()\ncount = int(out)"),
            ("number", "count = int(run_command('a', []).stdout)"),
            ("saved label", "found = 'a' in host.log"),
            ("timer", "started = time.monotonic()\ncall()\nseconds = time.monotonic() - started"),
            ("timer", "started = time.monotonic()\ncall()\nended = time.monotonic()\nseconds = ended - started"),
        ):
            body = "\n".join(f"    {part}" for part in line.split("\n"))
            for label, source in (("module", f"{line}\n"), ("class", f"class Planted:\n{body}\n"), ("condition", f"if flag:\n{body}\n")):
                with self.subTest(line=line, place=label):
                    self.assertEqual([("<module>", kind)], [(item[0], item[2]) for item in breaches(source)])

    def test_a_name_that_the_module_binds_is_followed_into_a_function(self) -> None:
        for kind, bound, read in (
            ("refusal", "failed = own_failure(code)", "return not failed"),
            ("number", "code, out, err = layer()", "return int(out)"),
            ("number", "code, out, err = layer()", "text = out.strip()\n    return int(text)"),
            ("saved label", "last = host.log[-1]", "return 'a' in last"),
            ("timer", "started = time.monotonic()", "return time.monotonic() - started"),
            ("timer", "started = time.monotonic()", "ended = time.monotonic()\n    return ended - started"),
        ):
            with self.subTest(bound=bound, read=read):
                source = f"{bound}\n\n\ndef planted_reader():\n    {read}\n"
                self.assertEqual([("planted_reader", kind)], [(item[0], item[2]) for item in breaches(source)])

    def test_a_name_that_a_function_binds_itself_is_its_own(self) -> None:
        """Round 6, finding 2: a function's own ``out`` was taken for the module's. Python's rule holds: a name that a function binds is local in all of it."""
        module = "code, out, err = layer()\nfailed = own_failure(code)\nlast = host.log[-1]\nstarted = time.monotonic()\n\n\n"
        for label, function in (
            ("assigned", "def planted_reader():\n    out = '42'\n    return int(out)\n"),
            ("a parameter", "def planted_reader(out):\n    return int(out)\n"),
            ("a keyword parameter", "def planted_reader(*, failed):\n    return not failed\n"),
            ("the other parameters", "def planted_reader(*out, **last):\n    return int(out), 'a' in last\n"),
            ("a loop", "def planted_reader(rows):\n    for out in rows:\n        yield int(out)\n"),
            ("a with", "def planted_reader(rows):\n    with rows() as last:\n        return 'a' in last\n"),
            ("an import", "def planted_reader():\n    from numbers import out\n    return int(out)\n"),
            ("a clock", "def planted_reader(started, ended):\n    return ended - started\n"),
            ("an inner function's", "def planted_reader():\n    def inner(out):\n        return int(out)\n    return inner('1')\n"),
            ("a lambda's", "def planted_reader():\n    return lambda out: int(out)\n"),
        ):
            with self.subTest(label):
                self.assertEqual([], breaches(module + function))

    def test_a_name_of_an_outer_function_is_followed_into_an_inner_one(self) -> None:
        for label, source, expected in (
            ("inner", "def outer():\n    code, out, err = layer()\n    def inner():\n        return int(out)\n    return inner\n", [("inner", "number")]),
            ("lambda", "def outer():\n    failed = own_failure(code)\n    return lambda: not failed\n", [("outer", "refusal")]),
            ("a lambda's own", "def outer():\n    code, out, err = layer()\n    return lambda out: int(out)\n", []),
            ("global past it", "def outer():\n    code, out, err = layer()\n    def inner():\n        global out\n        return int(out)\n", []),
            ("not outwards", "def outer(out):\n    def inner():\n        code, out, err = layer()\n    return int(out)\n", []),
            ("global", "code, out, err = layer()\ndef outer(out):\n    def inner():\n        global out\n        return int(out)\n", [("inner", "number")]),
        ):
            with self.subTest(label):
                self.assertEqual(expected, [(item[0], item[2]) for item in breaches(source)])

    def test_a_failure_answer_in_its_places_is_no_breach(self) -> None:
        for form in (
            "return {}",
            "return bool({} and flag)",
            "return flag and {} or flag",
            "return {} if flag else code == 0",
            "cases['x'] = {}",
            "kept = {} and flag",
            "record.check('x', {} and flag, flag)",
            "record.check('x', {})",
            "record.check('x', passed={})",
            "if {} and flag:\n        return flag",
            "if flag:\n        return code\n    elif {}:\n        return flag",
        ):
            for answer in ("own_failure(code)", "passed_deadline(code)", "tool_reply.own_failure(code, 1)"):
                with self.subTest(form=form, answer=answer):
                    self.assertEqual([], breaches(f"def planted_reader(code, record, cases, flag):\n    {form.format(answer)}\n"))

    def test_a_read_of_both_streams_is_not_listed(self) -> None:
        for line in (
            "probe_number(code, out, err)",
            "probe_number(result.returncode, result.stdout, result.stderr)",
            "probe_number(*reply)",
            "topic_summary(*reply, 'a', 1)",
            "topic_summary(*reply, 'a', broker=1)",
            "topic_summary(code, out, err, 'a', 1)",
            "whole_numbers(*reply, '{}')",
            "own_reply(*reply, row='a')",
            "own_reply(code, out, err, row='a')",
            "recap_summary(out, 'a')",
        ):
            with self.subTest(line):
                self.assertEqual([], one_text_reads(f"def planted_reader(code, out, err, reply):\n    return {line}\n"))

    def test_two_readings_on_one_line_are_two_occurrences(self) -> None:
        """Round 3 of part A: the scan counted each (function, line, kind), so two reads on one allowed line were one allowance and the second hid behind the
        first. Each read is counted by its line and its column."""
        for kind, line in (
            ("number", "    return int(result.stdout[0]), int(result.stdout[1])\n"),
            ("number", "    return int(result.stdout[0]) + int(result.stderr)\n"),
            ("timer", "    return time.monotonic() - started, time.monotonic() - started\n"),
            ("recap", '    return "changed=1", "failed=1"\n'),
        ):
            head = "def planted_reader(result, started):\n"
            with self.subTest(kind=kind, line=line):
                found = [item for item in breaches(PLANT_HEAD + head + line) if item[0] == "planted_reader" and item[2] == kind]
                self.assertEqual(2, len(found), found)
                self.assertEqual(1, len({item[1] for item in found}))
                self.assertEqual(2, len({item[3] for item in found}))

    def test_two_calls_that_share_a_line_and_a_start_column_are_two_occurrences(self) -> None:
        """Round 4: the scan counted each (function, line, kind, column), so ``leak.split(": ", 1)[0].startswith("canary")`` (two calls, which both start at
        ``leak``) was one allowance, and the second read hid behind the first. Each read is its own syntax-tree node, told apart by the start and the
        end of its call."""
        for kind, line in (
            ("saved label", '    return [leak.split(": ", 1)[0].startswith("canary") for leak in host.leaks]\n'),
            ("saved label", '    return host.log[-1].partition(": ")[0].startswith("canary")\n'),
        ):
            head = "def planted_reader(host, result):\n"
            with self.subTest(kind=kind, line=line):
                found = [item for item in breaches(PLANT_HEAD + head + line) if item[0] == "planted_reader" and item[2] == kind]
                self.assertEqual(2, len(found), found)
                self.assertEqual(1, len({item[1] for item in found}))
                self.assertEqual(1, len({item[3] for item in found}))
                self.assertEqual(2, len({item[4:] for item in found}), found)

    def test_two_chained_reads_planted_in_the_real_source_are_found(self) -> None:
        """The probe of round 4 of part A, on the real source: the leak question that part B moved onto the hits themselves (``marker_found``) is replaced by
        two chained calls on a leak line, which start at the same column. Both are found."""
        path = ROOT / "tests/e2e/secret_sinks.py"
        if not path.is_file():
            self.skipTest("the secret sinks runner is not in this checkout")
        source = path.read_text()
        old = 'results[mode] = stand_in.marker_found(label="canary")'
        self.assertEqual(1, source.count(old))
        planted = source.replace(old, 'results[mode] = any(leak.split(": ", 1)[0].startswith("canary") for leak in stand_in.leaks)')
        found = [item for item in breaches(planted) if item[0] == "stream_regressions" and item[2] == "saved label"]
        self.assertEqual(2, len(found), found)

    def test_a_reading_planted_beside_the_module_s_reader_in_the_real_source_is_found(self) -> None:
        """The probe of round 3 of part A, on the real source: a cast of the reply beside the preflight's ``probe_number`` is found."""
        path = ROOT / "tests/e2e/stack_groups.py"
        if not path.is_file():
            self.skipTest("the groups runner is not in this checkout")
        source = path.read_text()
        old = "enough = total is not None and total >= (services + reserve)"
        self.assertEqual(1, source.count(old))
        planted = source.replace(old, "enough = total is not None and total + int(result.stdout[0]) >= (services + reserve)")
        self.assertEqual([("preflight", "number")], [(item[0], item[2]) for item in breaches(planted)])


if __name__ == "__main__":
    unittest.main()

"""Rule E9 (lead, Dec 9 2026): the one module that judges a process's reply and a GraphQL answer is ``scripts/reply_reader.py``. This scan fails on a parse
of process output outside it, and on a reader that gives a constant, or a name that holds one, in the place of the exit status of the process.

The scan reads each file of ``SCOPE``: the readers of the project's own commands in ``scripts/``, ``spark/`` and ``tests/`` (the runners that start a
job, a launcher, a wrapper or a controller, and the shared helpers of the runners). In each function, the standard output and error of a process are the
values that come from an attribute ``stdout`` or ``stderr``, a parameter or an unpacked result named ``out``, ``err``, ``output``, ``stdout``,
``stderr``, ``error_text`` or ``errors``, and every name that one of them is bound to (``derived``). It fails for a ``json.loads``, a ``splitlines``, a
``findall`` or ``finditer``, a ``strict_json``, a read of one line of the result table (``code_of``) or a pattern of a row of the table that is applied
to such a value. A function that reads the output of a tool that is not the project's (Docker, Kubernetes, AWS, SSH, ``ps``, Git) or of a script of the
runner itself, which writes no row of the result table, is named in ``THIRD_PARTY`` with its reason. The runners of the Bronze host, Silver and signal
profile M4 redesign are outside the scope (owner, Dec 8 2026: moved to phases 5 to 7), but ``tests/e2e/silver_cases.py``, whose ``Stack.job`` the Gold runner
shares, is in it. The checks of runners in the scope that belong to a later phase and still credit a project command without the reader are named in
``LATER_PHASES`` with their phase and reason (owner, Dec 9 2026: phase 2 only, one final round); the phase 2 runners are in the scope.

Rule E9.5 to E9.7 (lead, Dec 9 2026): the bytes of a reply reach the reader unchanged, so in each file of ``SCOPE`` the scan also fails for a ``text=True`` or
``universal_newlines`` argument, a decode with ``replace`` (``decode(..., "replace")``, ``errors="replace"``), a line break appended to a value of a
process's output, a call of ``run_command`` that does not pass ``keep_newlines=True`` (the converted text of its default form), and a judgment of process
output by a substring (``in``, ``not in``, ``startswith``, ``endswith``, ``find``, ``count``, ``index``, ``partition``) outside the reader.
"""

from __future__ import annotations

import ast
import re
import unittest
from collections.abc import Iterator
from pathlib import Path
from unittest import mock

from scripts import results
from tests.fast.gate_sites import is_gate

ROOT = Path(__file__).resolve().parents[2]
SCOPE = (
    "scripts/held_output.py",
    "scripts/ingestion/record_job.py",
    "scripts/ingestion/record_load.py",
    "scripts/ingestion/table_checks.py",
    "scripts/stack/spark_run.py",
    "spark/launcher.py",
    "tests/fast/closed_reply.py",
    "tests/fast/whole_reply.py",
    "tests/e2e/capacity_probe.py",
    "tests/e2e/catalog_proof.py",
    "tests/e2e/deployed_faults.py",
    "tests/e2e/environment_plan.py",
    "tests/e2e/gold_dimensions.py",
    "tests/e2e/silver_cases.py",
    "tests/e2e/bronze_decode.py",
    "tests/e2e/ingestion_check.py",
    "tests/e2e/ingestion_host.py",
    "tests/e2e/snapshot_retention.py",
    "tests/e2e/stack_admission.py",
    "tests/e2e/stack_caddy.py",
    "tests/e2e/stack_dagster.py",
    "tests/e2e/stack_groups.py",
    "tests/e2e/stack_jobs_records.py",
    "tests/e2e/stack_joined.py",
    "tests/e2e/run_record.py",
    "tests/e2e/stack_replay.py",
    "tests/e2e/state_bootstrap.py",
    "tests/e2e/table_checks.py",
    "tests/e2e/teardown_fixtures.py",
    "tests/e2e/fixed_sample.py",
    "tests/e2e/stack_kafka.py",
    "tests/e2e/stack_openbao.py",
    "tests/e2e/stack_monitoring.py",
    "tests/e2e/stack_airbyte.py",
    "tests/e2e/secret_sinks.py",
)
REPLAY = "the replay image's commands (entrypoint python -m replay.service) are read without the reader; fixed on the replay service's card (lead, Dec 10 2026)"
DIRECT_SPARK = (
    "a direct ``python -m spark.jobs.<job>`` launch skips the launcher, and Spark writes its own lines to standard error on a normal start (5 lines on the "
    "VM), so the reply is never whole and the check reads the job's product without the reader"
)
# Checks in runners of the scope that belong to a later phase (owner, Dec 9 2026: "Error table after the 6th rejection: phase 2 only, one final round"):
# each still credits a project command without the reader's verdict and is fixed on its phase's card. (file, function) to its phase and reason.
LATER_PHASES: dict[tuple[str, str], str] = {
    ("tests/e2e/gold_dimensions.py", "gold"): f"phase 7 (Gold): {DIRECT_SPARK}",
    ("tests/e2e/gold_dimensions.py", "setup"): f"phase 7 (Gold): the Bronze decode job that the Gold runner starts; {DIRECT_SPARK}",
    ("tests/e2e/silver_cases.py", "silver"): f"phase 6 (Silver): {DIRECT_SPARK}",
    ("tests/e2e/silver_cases.py", "split"): f"phase 6 (Silver): the patient split job; {DIRECT_SPARK}",
    ("tests/e2e/silver_cases.py", "bounded_failure"): f"phase 6 (Silver): {DIRECT_SPARK}",
    (
        "tests/e2e/ingestion_check.py",
        "run_cases",
    ): "phase 4 (Ingestion): the fetch of the checksum list and the ingestion steps are credited by their exit status",
    ("tests/e2e/stack_replay.py", "control_run"): (
        f"phase 8 (replay service): the freeze, the run and the comparison in the image are credited by exit 0 alone (lines 1025, 1056 and 1074); {REPLAY}"
    ),
    (
        "tests/e2e/stack_replay.py",
        "skipped_first_occurrence",
    ): f"phase 8 (replay service): the run after the restart is credited by exit 0 alone (line 1269); {REPLAY}",
    ("tests/e2e/stack_replay.py", "substituted_version"): f"phase 8 (replay service): the control freeze is credited by exit 0 alone (line 1315); {REPLAY}",
    ("tests/e2e/stack_replay.py", "service_serve_cases"): (
        f"phase 8 (replay service): the service's health check after the planted records is credited by exit 0 alone (``Service.health_exit``); {REPLAY}"
    ),
    ("tests/e2e/stack_replay.py", "service_submit_cases"): (
        f"phase 8 (replay service): the accepted submit and the control reference's submit are credited by exit 0 alone (lines 1623 and 1655); {REPLAY}"
    ),
}
# The layers of a runner that run a command of the project and give its exit status alone (no reply is read): each function that calls one credits that
# command by its exit and so belongs to a later phase's card in ``LATER_PHASES`` (tool-reply module, part B: the phase 8 list lacked the health check).
EXIT_ONLY_LAYERS: dict[tuple[str, str], str] = {
    ("tests/e2e/stack_replay.py", "health_exit"): "the replay image's health command (``python -m replay.service health``), by its exit status alone",
}
# The command layers of a runner that start a command of the project through its image, whose entrypoint is that command: (file, layer) to the image's
# Dockerfile and the module of its entrypoint. A function that calls such a layer, in the same file and through any chain of its calls, runs that command.
IMAGE_COMMANDS: dict[tuple[str, str], tuple[str, str]] = {
    ("tests/e2e/stack_replay.py", "replay"): ("replay/Dockerfile", "replay.service"),
    ("tests/e2e/stack_replay.py", "submit"): ("replay/Dockerfile", "replay.service"),
}
STREAMS = frozenset({"out", "err", "output", "stdout", "stderr", "error_text", "errors"})
PARSE_METHODS = frozenset({"splitlines", "findall", "finditer", "loads", "startswith", "endswith", "find", "count", "index", "partition", "rpartition"})
PARSE_FUNCTIONS = frozenset({"loads", "strict_json", "code_of", "decode_reply", "reply_object"})
PATTERN_METHODS = frozenset({"search", "match", "fullmatch"})
# The calls that take the exit status of a process, and the place of the status in their arguments.
STATUS_READS = {"reply_row": 2, "process_reply": 2, "reply_warnings": 2, "job_product": 0}
# The calls that start a process: ``text=True`` on one of them gives the child's output in text mode, with every line break converted.
LAUNCHERS = frozenset({"run", "Popen", "check_output", "check_call", "call", "run_command", "run_bytes", "run_texts"})
SCRIPT_OF_RUNNER = "a script of this runner, not a command of the project: it writes no row of the result table"
TOOL = "the output of a tool that is not the project's"
# (file, function) of a change of bytes that is not on the way of a process's reply to the reader, each with its reason.
BYTES_ALLOWED: dict[tuple[str, str], str] = {
    ("tests/e2e/ingestion_host.py", "ready"): "a sampler's own file, read for the kind of its lines: not a process's reply",
    ("tests/e2e/ingestion_host.py", "stop_sampler"): "a sampler's own file: not a process's reply",
    ("tests/e2e/stack_caddy.py", "https_get"): "the body of an HTTPS answer of the proxy: not a process's reply",
    ("tests/e2e/stack_caddy.py", "only_line"): f"{TOOL}: the one value that a shell tool printed, compared with the value and its line break",
    ("tests/e2e/stack_dagster.py", "image_cases"): f"{TOOL}: the build of an image by Docker, whose two streams are searched for pip's own refusal text",
    ("tests/e2e/stack_dagster.py", "probe"): "an HTTP reply that a script of the runner received, which is no reply of a process of the project",
    ("tests/e2e/stack_groups.py", "log_files"): f"{TOOL}: the file listing of the Docker log folder",
    ("tests/e2e/stack_groups.py", "recorded_files"): f"{TOOL}: the file listing of the Docker log folder",
    ("tests/e2e/stack_joined.py", "only_line"): f"{TOOL}: the one value that a shell tool printed, compared with the value and its line break",
    ("tests/e2e/stack_openbao.py", "no_secret_outside_its_file"): "the files of the run's Compose folder, searched for a secret: not a process's reply",
    ("tests/e2e/stack_monitoring.py", "http"): "the body of an HTTP answer of a service: not a process's reply",
    ("tests/e2e/secret_sinks.py", "read_saved"): "a saved file of a run, searched for a marker: not a process's reply",
    ("tests/e2e/secret_sinks.py", "read_export"): "the text beside the members of an evidence archive, searched for a marker: not a process's reply",
    ("tests/e2e/secret_sinks.py", "read_member"): "a file of an evidence archive, searched for a marker: not a process's reply",
    ("tests/e2e/secret_sinks.py", "http"): "the body of an HTTP answer of a service: not a process's reply",
    ("tests/e2e/secret_sinks.py", "closed"): "the answer that a stand-in of this runner's own regressions makes: no process wrote it",
}
# (file, function) of a read of such output, each with its reason.
THIRD_PARTY: dict[tuple[str, str], str] = {
    ("tests/fast/whole_reply.py", "tool_document"): "the whole-form check of the one JSON document that a third-party program printed (lead answer Q2)",
    ("tests/fast/whole_reply.py", "ended_text"): "the whole-form check of a read whose command writes a fixed last line after all of it",
    (
        "tests/e2e/run_record.py",
        "output_lines",
    ): "the whole-form rule of the line reads: it splits only an output that ends with its line break, and names no row",
    ("tests/e2e/bronze_decode.py", "parity_report"): f"{TOOL}: the report of unittest on the parity tests",
    ("tests/e2e/ingestion_host.py", "checked_folder"): SCRIPT_OF_RUNNER,
    ("tests/e2e/ingestion_host.py", "helper_reply"): SCRIPT_OF_RUNNER,
    ("tests/e2e/ingestion_host.py", "receipt_flags"): SCRIPT_OF_RUNNER,
    ("tests/e2e/ingestion_host.py", "reply_object"): SCRIPT_OF_RUNNER,
    ("tests/e2e/stack_dagster.py", "addresses"): f"{TOOL}: the addresses of the computer",
    ("tests/e2e/stack_dagster.py", "local_addresses"): f"{TOOL}: the addresses of the computer",
    ("tests/e2e/stack_dagster.py", "no_docker_socket"): f"{TOOL}: Docker's inspection of a container",
    ("tests/e2e/stack_dagster.py", "web_server"): f"{TOOL}: Docker's inspection of a container",
    ("tests/e2e/stack_groups.py", "socket_mount"): f"{TOOL}: Docker's inspection of a container",
    ("tests/e2e/stack_groups.py", "probe_reply"): SCRIPT_OF_RUNNER,
    ("tests/e2e/stack_jobs_records.py", "folder"): "a record file that the Dagster step kept, not the reply of a process",
    ("tests/e2e/stack_jobs_records.py", "probe"): SCRIPT_OF_RUNNER,
    ("tests/e2e/ingestion_host.py", "_graphql_exchange"): SCRIPT_OF_RUNNER,
    ("tests/e2e/ingestion_host.py", "remove_job_pods"): SCRIPT_OF_RUNNER,
    ("tests/e2e/ingestion_host.py", "run_table_check_job"): f"{SCRIPT_OF_RUNNER}: it prints one word of ``JOB_WORDS``",
    ("tests/e2e/stack_caddy.py", "host_settings_cases"): f"{TOOL}: the output of ansible-playbook and a leak scan for configured values",
    ("tests/e2e/stack_caddy.py", "run"): f"{TOOL}: the output of ansible-playbook and a leak scan for configured values",
    ("tests/e2e/stack_caddy.py", "validation_cases"): f"{TOOL}: the caddy binary's own validation text",
    ("tests/e2e/stack_dagster.py", "environment_exposure"): SCRIPT_OF_RUNNER,
    ("tests/e2e/stack_dagster.py", "held"): f"{TOOL}: ls",
    ("tests/e2e/stack_dagster.py", "in_inbox"): f"{TOOL}: ls",
    ("tests/e2e/stack_dagster.py", "marker_owner"): SCRIPT_OF_RUNNER,
    ("tests/e2e/stack_dagster.py", "non_root_user"): f"{TOOL}: stat",
    ("tests/e2e/stack_dagster.py", "probe"): SCRIPT_OF_RUNNER,
    ("tests/e2e/stack_dagster.py", "remove_own_marker"): f"{TOOL}: ls",
    ("tests/e2e/stack_dagster.py", "sensor"): f"{TOOL}: ls",
    ("tests/e2e/stack_dagster.py", "there"): f"{TOOL}: ls",
    ("tests/e2e/stack_groups.py", "bound_inspect"): f"{TOOL}: Docker's inspection of a container",
    ("tests/e2e/stack_groups.py", "container_ids"): f"{TOOL}: Docker's container list",
    ("tests/e2e/stack_groups.py", "lines_of"): f"{TOOL}: the reads of the host (Docker, shell tools)",
    ("tests/e2e/stack_groups.py", "read_container_log"): f"{TOOL}: Docker's container log",
    ("tests/e2e/secret_sinks.py", "pod_identities"): f"{TOOL}: the names and UIDs of the pods from kubectl",
    ("tests/e2e/stack_groups.py", "service_list"): f"{TOOL}: Docker Compose's service list",
    ("tests/e2e/stack_groups.py", "token_file"): f"{TOOL}: stat and cat of one opened file",
    (
        "tests/e2e/stack_replay.py",
        "wait_for_log",
    ): "the log of the replay service, which no process replies and which holds no row of the table: a marker is waited for",
    ("tests/e2e/stack_kafka.py", "local_addresses"): f"{TOOL}: the addresses of the computer (ip, ifconfig)",
    ("tests/e2e/stack_kafka.py", "registry_case"): f"{TOOL}: ansible-playbook",
    ("tests/e2e/stack_kafka.py", "topics"): f"{TOOL}: ansible-playbook",
    ("tests/e2e/stack_openbao.py", "deadline"): f"{TOOL}: ansible-playbook",
    ("tests/e2e/stack_openbao.py", "idempotence"): f"{TOOL}: ansible-playbook",
    ("tests/e2e/stack_openbao.py", "local_addresses"): f"{TOOL}: the addresses of the computer (ip, ifconfig)",
    ("tests/e2e/stack_openbao.py", "published_port"): f"{TOOL}: Docker's inspection of a container",
    ("tests/e2e/stack_openbao.py", "tool_without_service"): f"{TOOL}: ansible-playbook",
    ("tests/e2e/stack_openbao.py", "widened_policy"): f"{TOOL}: ansible-playbook",
    ("tests/e2e/stack_monitoring.py", "create_alloy_account"): f"{TOOL}: psql",
    ("tests/e2e/stack_monitoring.py", "mounts_of"): f"{TOOL}: Docker's inspection of a container",
    ("tests/e2e/stack_airbyte.py", "parse_secret_value"): f"{TOOL}: cat of a secret file over SSH, from standard output alone",
    ("tests/e2e/secret_sinks.py", "execute_asking"): f"{TOOL}: a phrase of a tool's standard error (psql) or of a read script of this runner",
    ("tests/e2e/secret_sinks.py", "planted_faults"): f"{TOOL}: psql",
    ("tests/e2e/secret_sinks.py", "process_read_regressions"): SCRIPT_OF_RUNNER,
    ("tests/e2e/secret_sinks.py", "provisioning_environment_case"): f"{TOOL}: env in place of psql",
}

SAME_STREAMS = (
    "this runner reads a command's two streams merged (``Stack.run``, ``Remote.run``, ``in_code_location``), and on the host SSH and sudo add their own "
    "warnings to standard error, so a whole-form check needs the streams apart: a change of the runner's command layer, not made in round 6"
)
FREE_TEXT = "free text of a third-party program, which has no closed line form to check whole: only a fixed line or a figure of it is read"
FALLBACK_WHERE_MISSING = "read only where ip is missing (macOS)"
FALLBACK_AFTER_INVALID = "read where ip is missing or its reply is not whole"
ADDRESSES = f"ip -o -4 is read whole in its one-line form (``ip_addresses``); ifconfig, {FALLBACK_WHERE_MISSING}, is free text with no closed form"
ADDRESSES_AFTER_INVALID = (
    f"ip -o -4 is read whole in its one-line form (``ip_addresses``); ifconfig, {FALLBACK_AFTER_INVALID}, is free text with no closed form, read from "
    "standard output alone"
)
STDOUT_ALONE = (
    "standard output alone, which holds neither the warnings that SSH and sudo add nor a row of the table, read through a layer that drops standard error, so "
    "a whole-form check of the reply would need that layer changed"
)
ANSIBLE = (
    "ansible-playbook, whose output holds the text of the project's Ansible roles and modules: Ansible is outside the result table (README), so only a fixed "
    "phrase or the recap is read"
)
DOCKER_JSON = "Docker's JSON, read whole by json.loads after exit 0 from standard output alone"
READ_TO_ITS_END = "exit 0 and, after all of it, the fixed last line that the command writes only when it came to its end (``ended_text``)"
INBOX_LISTING = f"its listing goes through inbox_listing, which reads standard output alone: {READ_TO_ITS_END}"
# Lead answer Q2 to rule E9.9 (c), Dec 9 2026: each third-party program on the allowance has its own whole-form check of its output (exit status, standard
# error, every line whole and of its exact form), named here, or is a recorded limit with its reason.
WHOLE_FORM: dict[tuple[str, str], str] = {
    ("tests/fast/whole_reply.py", "tool_document"): "exit 0, empty standard error, one JSON document with no key twice and its line break",
    ("tests/fast/whole_reply.py", "ended_text"): READ_TO_ITS_END,
    ("tests/e2e/stack_dagster.py", "held"): INBOX_LISTING,
    ("tests/e2e/stack_dagster.py", "in_inbox"): INBOX_LISTING,
    ("tests/e2e/stack_dagster.py", "remove_own_marker"): INBOX_LISTING,
    ("tests/e2e/stack_dagster.py", "sensor"): INBOX_LISTING,
    ("tests/e2e/stack_dagster.py", "there"): INBOX_LISTING,
    ("tests/e2e/stack_jobs_records.py", "folder_listing"): f"sha256sum: {READ_TO_ITS_END}",
    ("tests/e2e/stack_jobs_records.py", "secret_folder"): f"cat of every file: {READ_TO_ITS_END}",
    ("tests/e2e/run_record.py", "address_inventory"): "each command exits 0 with a whole listing, and two inventories that hold the loopback addresses agree",
    ("tests/e2e/bronze_decode.py", "parity_report"): "whole lines: exactly every parity test, each once and ok, a summary that counts them and a last line OK",
    ("tests/e2e/stack_airbyte.py", "parse_secret_value"): "exit 0, one line of standard output with no space around it; every other reply is a failed read",
    ("tests/e2e/stack_groups.py", "bound_inspect"): "exit 0, clean standard error, one line ended by its line break that names the container's ID and labels",
    ("tests/e2e/stack_groups.py", "socket_mount"): "its reads go through bound_inspect",
    ("tests/e2e/stack_groups.py", "container_ids"): "exit 0, whole lines of full container IDs, none twice",
    ("tests/e2e/secret_sinks.py", "pod_identities"): "exit 0, whole lines of one name and one UID, equal to the pods of the judged listing",
    ("tests/e2e/stack_groups.py", "lines_of"): "exit 0, quiet standard error, whole lines; a read that must be whole ends with its own marker",
    ("tests/e2e/stack_groups.py", "read_container_log"): "lines_of, and the read of the files ends with a marker of its own",
    ("tests/e2e/stack_groups.py", "service_list"): "exit 0, empty standard error, ended by its line break, each name once and exactly the expected names",
    ("tests/e2e/stack_groups.py", "token_file"): "exit 0, a first line that is exactly the expected mode and owner, and the rest read whole by one_token",
}
# The command of each read of standard output alone that each recorded limit's function makes (``command_reads``), for each function that makes one: the reason
# says standard output alone, and these names bind that claim to each named command, so a ``stdout_only=True`` that moves to another command, a read that
# changes to the merged streams and a new read each fail (review of 2ef5ecc9, ``test_reply_sources.py:638``; round 2: the entry held a number, and moving the
# flag from one command of a function to another left it true).
ALONE_READS: dict[tuple[str, str], tuple[str, ...]] = {
    ("tests/e2e/stack_kafka.py", "registry_case"): ("apicurio",),
    ("tests/e2e/stack_openbao.py", "published_port"): ("of_container",),
    ("tests/e2e/secret_sinks.py", "planted_faults"): ("postgres: stop('postgres')", "start"),
    # Two commands of the name ``exec``, each told apart by its own arguments.
    ("tests/e2e/secret_sinks.py", "provisioning_environment_case"): (
        "exec: compose_run('exec', '-T', 'postgres', 'sh', '-c', f'ls /dev/shm && {READ_ENDED}')",
        """exec: compose_run('exec', '-T', 'postgres', 'sh', '-c', f"{script.replace('psql @OPTIONS@', 'env')} && {READ_ENDED}")""",
    ),
}
RECORDED_LIMITS: dict[tuple[str, str], str] = {
    ("tests/e2e/stack_dagster.py", "local_addresses"): ADDRESSES,
    ("tests/e2e/stack_dagster.py", "addresses"): f"ip over SSH on the host (``Remote.addresses``), its addresses read as free text: {SAME_STREAMS}",
    ("tests/e2e/stack_caddy.py", "validation_cases"): f"the caddy binary's validation text: {FREE_TEXT}",
    ("tests/e2e/stack_caddy.py", "host_settings_cases"): f"ansible-playbook: {FREE_TEXT}",
    ("tests/e2e/stack_caddy.py", "run"): f"ansible-playbook: {FREE_TEXT}",
    ("tests/e2e/stack_dagster.py", "no_docker_socket"): SAME_STREAMS,
    ("tests/e2e/stack_dagster.py", "web_server"): SAME_STREAMS,
    ("tests/e2e/stack_dagster.py", "non_root_user"): SAME_STREAMS,
    ("tests/e2e/stack_kafka.py", "local_addresses"): ADDRESSES,
    ("tests/e2e/stack_openbao.py", "local_addresses"): ADDRESSES,
    ("tests/e2e/stack_kafka.py", "registry_case"): f"{ANSIBLE}; psql's list of content IDs is read from standard output alone",
    ("tests/e2e/stack_kafka.py", "topics"): ANSIBLE,
    ("tests/e2e/stack_openbao.py", "deadline"): ANSIBLE,
    ("tests/e2e/stack_openbao.py", "idempotence"): ANSIBLE,
    ("tests/e2e/stack_openbao.py", "tool_without_service"): ANSIBLE,
    ("tests/e2e/stack_openbao.py", "widened_policy"): ANSIBLE,
    ("tests/e2e/stack_openbao.py", "published_port"): f"{DOCKER_JSON} (``Stack.docker_out``), as is the container's ID",
    (
        "tests/e2e/stack_monitoring.py",
        "mounts_of",
    ): "Docker's JSON of a container's mounts, read whole by json.loads after exit 0 from the reply that its caller passes",
    ("tests/e2e/stack_monitoring.py", "create_alloy_account"): f"psql's ERROR lines: {FREE_TEXT}",
    ("tests/e2e/secret_sinks.py", "planted_faults"): f"psql's refusal text: {FREE_TEXT}; the stop and start of PostgreSQL are read from {STDOUT_ALONE}",
    ("tests/e2e/secret_sinks.py", "execute_asking"): f"a phrase of psql's standard error: {FREE_TEXT}",
    ("tests/e2e/secret_sinks.py", "provisioning_environment_case"): f"env's listing, searched for a password file setting, from {STDOUT_ALONE}",
}


def terminal(node: ast.AST) -> str:
    return node.id if isinstance(node, ast.Name) else node.attr if isinstance(node, ast.Attribute) else ""


def stream_names(function: ast.FunctionDef | ast.AsyncFunctionDef) -> set[str]:
    """The names in ``function`` that hold the output of a process: a parameter or an unpacked result with a name of ``STREAMS``, a name bound from an
    attribute ``stdout`` or ``stderr``, and a name bound from a value made of one of these (``derived``), until nothing more is bound."""
    names = {argument.arg for argument in (*function.args.args, *function.args.kwonlyargs, *function.args.posonlyargs) if argument.arg in STREAMS}
    for node in ast.walk(function):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
            names.update(
                item.id for target in node.targets if isinstance(target, ast.Tuple) for item in target.elts if isinstance(item, ast.Name) and item.id in STREAMS
            )
    changed = True
    while changed:
        changed = False
        for node in ast.walk(function):
            if isinstance(node, ast.Assign | ast.AnnAssign | ast.NamedExpr) and node.value is not None and derived(node.value, names):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                for target in targets:
                    for item in ast.walk(target):
                        if isinstance(item, ast.Name) and item.id not in names and item.id != "_":
                            names.add(item.id)
                            changed = True
    return names


def derived(node: ast.AST, names: set[str]) -> bool:
    """Whether ``node`` is made of the output of a process: the output itself, a part of it, a method called on it or a text made of it. A comparison, a test
    of several values and a call of a function with the output among its arguments give a flag or another value, which is not output."""
    if isinstance(node, ast.Attribute):
        return node.attr in ("stdout", "stderr") or derived(node.value, names)
    if isinstance(node, ast.Name):
        return node.id in names
    if isinstance(node, ast.Subscript):
        return derived(node.value, names)
    if isinstance(node, ast.Call):
        return isinstance(node.func, ast.Attribute) and derived(node.func.value, names)
    if isinstance(node, ast.BinOp):
        return derived(node.left, names) or derived(node.right, names)
    if isinstance(node, ast.IfExp):
        return derived(node.body, names) or derived(node.orelse, names)
    if isinstance(node, ast.ListComp | ast.GeneratorExp | ast.SetComp):
        return any(derived(part.iter, names) for part in node.generators)
    if isinstance(node, ast.Tuple | ast.List):
        return any(derived(item, names) for item in node.elts)
    return False


def reads_output(node: ast.AST, names: set[str]) -> bool:
    return any(
        (isinstance(item, ast.Attribute) and item.attr in ("stdout", "stderr")) or (isinstance(item, ast.Name) and item.id in names) for item in ast.walk(node)
    )


def functions(tree: ast.AST) -> Iterator[ast.FunctionDef | ast.AsyncFunctionDef]:
    return (node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef))


ROW_WORDS = re.compile(r"results|TABLE|ADVICE|ROW|CODE")


def parses(call: ast.Call, names: set[str]) -> str | None:
    """The kind of parse that ``call`` is of a process's output, or None."""
    name = terminal(call.func)
    receiver = [call.func.value] if isinstance(call.func, ast.Attribute) else []
    operands = [*receiver, *call.args]
    if not any(reads_output(operand, names) for operand in operands):
        return None
    if name in PARSE_METHODS or name in PARSE_FUNCTIONS:
        return name
    if name in PATTERN_METHODS and ROW_WORDS.search(ast.unparse(call.func)) is not None:
        return f"{name} of a row"
    return None


def parsed_outputs(source: str) -> list[tuple[str, int, str]]:
    """The function, line and kind of each parse of a process's output in ``source``: a call of ``PARSE_METHODS``, ``PARSE_FUNCTIONS`` or a pattern of a row,
    and a substring test (``in``, ``not in``) of a value of the output."""
    found: list[tuple[str, int, str]] = []
    for function in functions(ast.parse(source)):
        names = stream_names(function)
        for node in ast.walk(function):
            if isinstance(node, ast.Call) and (kind := parses(node, names)) is not None:
                found.append((function.name, node.lineno, kind))
            if (
                isinstance(node, ast.Compare)
                and any(isinstance(op, ast.In | ast.NotIn) for op in node.ops)
                and any(derived(part, names) for part in (node.left, *node.comparators))
            ):
                found.append((function.name, node.lineno, "substring test"))
    return sorted(set(found))


def is_text(node: ast.AST, text: str) -> bool:
    return isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value == text


def appends_newline(node: ast.BinOp, streams: set[str]) -> bool:
    """Whether the sum ``node`` adds a line break to a value of a process's output, or a value of it to a line break."""
    return (is_text(node.right, "\n") and derived(node.left, streams)) or (is_text(node.left, "\n") and derived(node.right, streams))


def appends_to_output(node: ast.AugAssign, streams: set[str]) -> bool:
    """Whether the statement ``target += value`` adds a line break to a value of a process's output (``out += "\\n"``)."""
    holds_break = isinstance(node.value, ast.Constant) and isinstance(node.value.value, str) and "\n" in node.value.value
    return holds_break and derived(node.target, streams)


def translates_newline(call: ast.Call, streams: set[str]) -> bool:
    """Whether ``call`` replaces a line break in a value of a process's output (``out.replace("\\r\\n", "\\n")``)."""
    if not (isinstance(call.func, ast.Attribute) and call.func.attr == "replace" and derived(call.func.value, streams)):
        return False
    texts = [
        argument.value.decode("latin-1") if isinstance(argument.value, bytes) else argument.value
        for argument in call.args
        if isinstance(argument, ast.Constant)
    ]
    return any(isinstance(text, str) and ("\n" in text or "\r" in text) for text in texts)


def byte_changes(source: str) -> list[tuple[str, int, str]]:
    """The function, line and kind of each change of the bytes of a reply in ``source`` (rule E9.5): a ``text=True`` or ``universal_newlines`` argument, a
    decode with ``replace``, a line break appended to a value of a process's output, and a ``run_command`` that does not pass ``keep_newlines=True``."""
    tree = ast.parse(source)
    owner: dict[int, ast.FunctionDef | ast.AsyncFunctionDef] = {}
    for function in functions(tree):
        owner.update({id(node): function for node in ast.walk(function)})
    names = {id(function): stream_names(function) for function in functions(tree)}
    found: list[tuple[str, int, str]] = []
    for node in ast.walk(tree):
        inside = owner.get(id(node))
        where = inside.name if inside is not None else "<module>"
        streams = names[id(inside)] if inside is not None else set()
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add) and appends_newline(node, streams):
            found.append((where, node.lineno, "newline appended"))
        if isinstance(node, ast.AugAssign) and isinstance(node.op, ast.Add) and appends_to_output(node, streams):
            found.append((where, node.lineno, "newline appended"))
        if isinstance(node, ast.JoinedStr):
            parts = [part.value for part in node.values if isinstance(part, ast.FormattedValue)]
            if any(derived(part, streams) for part in parts) and any(isinstance(part, ast.Constant) and "\n" in str(part.value) for part in node.values):
                found.append((where, node.lineno, "newline appended"))
        if isinstance(node, ast.Call):
            found.extend((where, node.lineno, kind) for kind in call_changes(node))
            if translates_newline(node, streams):
                found.append((where, node.lineno, "newline translated"))
    return sorted(set(found))


def call_changes(call: ast.Call) -> list[str]:
    """The kinds of change of bytes that one call makes."""
    kinds = []
    for keyword in call.keywords:
        launches = terminal(call.func) in LAUNCHERS
        if launches and keyword.arg in ("text", "universal_newlines") and isinstance(keyword.value, ast.Constant) and keyword.value.value is True:
            kinds.append(f"{keyword.arg}=True")
        if keyword.arg == "errors" and isinstance(keyword.value, ast.Constant) and keyword.value.value == "replace":
            kinds.append("errors replace")
    if terminal(call.func) == "decode" and any(is_text(argument, "replace") for argument in call.args):
        kinds.append("decode with replace")
    if terminal(call.func) == "run_command":
        kept = next((keyword.value for keyword in call.keywords if keyword.arg == "keep_newlines"), None)
        if not (isinstance(kept, ast.Constant) and kept.value is True):
            kinds.append("run_command without keep_newlines")
    return kinds


def runs_project_command(source: str, function: str) -> bool:
    """Whether the function ``function`` of ``source`` names a module of the project as a command (``scripts.stack.caddy``, ``spark.launcher``,
    ``replay.service``): a command of the project is never on the third-party allowance (rule E9.9 c), whose reply is read only by ``process_reply``."""
    for node in functions(ast.parse(source)):
        if node.name != function:
            continue
        for item in ast.walk(node):
            if (
                isinstance(item, ast.Constant)
                and isinstance(item.value, str)
                and re.fullmatch(r"(?:scripts|spark|replay|orchestration)(?:\.[a-z_]+)+", item.value)
            ):
                return True
    return False


def calls_project_command(name: str, source: str) -> set[str]:
    """The functions of the file ``name`` that run a command of the project: those that name its module (``runs_project_command``), the layers that start
    it through its image (``IMAGE_COMMANDS``), and every function that calls one of them, through any chain of calls in the file."""
    every = list(functions(ast.parse(source)))
    found = {item.name for item in every if runs_project_command(source, item.name)} | {layer for (file, layer) in IMAGE_COMMANDS if file == name}
    grown = True
    while grown:
        callers = {item.name for item in every if any(isinstance(node, ast.Call) and terminal(node.func) in found for node in ast.walk(item))}
        grown = not callers <= found
        found |= callers
    return found


def unlisted_exit_only_callers(name: str, layer: str, source: str) -> list[str]:
    """The functions of the file ``name`` that call the exit-only layer ``layer`` directly and have no entry of ``LATER_PHASES``."""
    callers = {
        item.name for item in functions(ast.parse(source)) if any(isinstance(node, ast.Call) and terminal(node.func) == layer for node in ast.walk(item))
    }
    return sorted(caller for caller in callers if (name, caller) not in LATER_PHASES)


def constant_statuses(source: str) -> list[int]:
    """The lines of the calls of ``STATUS_READS`` in ``source`` that give no exit status: none, a number, or a name that some statement of the function binds
    to a number (``expected = 0``), also through a second name. A status that the runner wrote itself, and not the one that the process ended with, would
    credit any row. With a starred argument the status is the last argument."""
    found: list[int] = []
    for function in functions(ast.parse(source)):
        numbers = {
            target.id
            for node in ast.walk(function)
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
            for target in node.targets
            if isinstance(target, ast.Name)
        }
        changed = True
        while changed:
            changed = False
            for node in ast.walk(function):
                if isinstance(node, ast.Assign) and isinstance(node.value, ast.Name) and node.value.id in numbers:
                    for target in node.targets:
                        if isinstance(target, ast.Name) and target.id not in numbers:
                            numbers.add(target.id)
                            changed = True
        for node in ast.walk(function):
            if not (isinstance(node, ast.Call) and terminal(node.func) in STATUS_READS):
                continue
            place = STATUS_READS[terminal(node.func)]
            starred = any(isinstance(argument, ast.Starred) for argument in node.args)
            if starred:
                status = node.args[-1] if node.args and not isinstance(node.args[-1], ast.Starred) else None
            else:
                status = node.args[place] if len(node.args) > place else None
            if status is None:
                status = next((keyword.value for keyword in node.keywords if keyword.arg in ("status", "exit_status", "code")), None)
            if status is None or isinstance(status, ast.Constant) or (isinstance(status, ast.Name) and status.id in numbers):
                found.append(node.lineno)
    return sorted(set(found))


ADDRESS_TOOLS = ("ip", "ifconfig")
# The calls of a command layer whose last value is the standard error, which a ``_`` in that place drops.
STREAM_LAYERS = frozenset({"execute_streams", "completed", "streams"})


def named_functions(tree: ast.AST, function: str) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
    return [node for node in functions(tree) if node.name == function]


def address_tools_started(tree: ast.AST, function: str) -> set[str]:
    """The address tools (``ADDRESS_TOOLS``) that the functions named ``function`` start: the tool's name as a text constant in their body."""
    return {node.value for item in named_functions(tree, function) for node in ast.walk(item) if isinstance(node, ast.Constant) and node.value in ADDRESS_TOOLS}


# The methods of the Docker step gate (``docker_gate.Gate``) that run a command for a runner and give its reply.
GATE_SENDS = frozenset({"docker", "command", "group", "playbook", "admission", "sampler", "host_read"})


def command_layers(tree: ast.AST) -> tuple[set[str], set[str]]:
    """The functions of the file that run a command (they call ``run_command``, ``launch``, a stream layer, the Docker step gate or another such function), and
    those of them that give its standard output alone: an assignment of ``code, out, _`` from a stream layer (``STREAM_LAYERS``) drops the standard error, and
    a function that returns the call of such a layer gives what it gives."""
    every = list(functions(tree))
    layers: set[str] = {"run_command", "run_bytes", "run_texts", "launch", *STREAM_LAYERS}
    grown = True
    while grown:
        found = {
            item.name
            for item in every
            for node in ast.walk(item)
            if isinstance(node, ast.Call)
            and (
                terminal(node.func) in layers - {item.name}
                or (isinstance(node.func, ast.Attribute) and node.func.attr in GATE_SENDS and is_gate(node.func.value))
            )
        }
        grown = not found <= layers
        layers |= found
    alone: set[str] = set()
    for item in every:
        for node in ast.walk(item):
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) and terminal(node.value.func) in STREAM_LAYERS:
                target = node.targets[0]
                if isinstance(target, ast.Tuple) and len(target.elts) == 3 and isinstance(target.elts[2], ast.Name) and target.elts[2].id == "_":
                    alone.add(item.name)
        if item.name in layers and returned_texts(item) and all(text == "stdout" for text in returned_texts(item)):
            alone.add(item.name)
    grown = True
    while grown:
        found = {
            item.name
            for item in every
            if item.name in layers
            and (
                any(isinstance(node, ast.Return) and node.value is not None and gives_alone(node.value, alone) for node in ast.walk(item))
                or (bool(returned_texts(item)) and all(text in alone for text in returned_texts(item)))
            )
        }
        grown = not found <= alone
        alone |= found
    return layers, alone


def stdout_only(call: ast.Call) -> bool:
    return any(keyword.arg == "stdout_only" and isinstance(keyword.value, ast.Constant) and keyword.value.value is True for keyword in call.keywords)


def gives_alone(value: ast.expr, alone: set[str]) -> bool:
    """Whether a returned value is standard output alone: a call of a layer that gives it alone or with ``stdout_only=True``, or a choice between such a call
    and a fixed reply."""
    if isinstance(value, ast.Call):
        return terminal(value.func) in alone or stdout_only(value)
    if isinstance(value, ast.IfExp):
        branches = (value.body, value.orelse)
        return any(isinstance(item, ast.Call) for item in branches) and all(
            gives_alone(item, alone) or (isinstance(item, ast.Tuple) and all(isinstance(part, ast.Constant) for part in item.elts)) for item in branches
        )
    return False


def returned_texts(function: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
    """Where the text of each ``return code, text`` of ``function`` comes from: ``stdout`` for a process's standard output alone (``result.stdout``, or the
    second of three names unpacked from one call: its standard output, apart), the name of the called function for the second of two names unpacked from
    its call, and ``other`` for anything else (both streams joined, a choice between them)."""
    bound: dict[str, str] = {}
    for node in ast.walk(function):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) and isinstance(node.targets[0], ast.Tuple):
            names = node.targets[0].elts
            if len(names) in (2, 3) and isinstance(names[1], ast.Name):
                bound[names[1].id] = "stdout" if len(names) == 3 else terminal(node.value.func)
    texts = []
    for node in ast.walk(function):
        if isinstance(node, ast.Return) and isinstance(node.value, ast.Tuple) and len(node.value.elts) == 2:
            text = node.value.elts[1]
            if isinstance(text, ast.Attribute) and text.attr == "stdout":
                texts.append("stdout")
            elif isinstance(text, ast.Name) and text.id in bound:
                texts.append(bound[text.id])
            else:
                texts.append("other")
    return texts


def command_name(call: ast.Call) -> str:
    """The command that a call of a layer runs, as the source names it: the text of its ``label=``, else the program in the list that is its first argument
    (``["ip", "-o", ...]`` is ``ip``, and ``["bash", "-c", script]`` is ``bash``), else the name of the function that is called."""
    for keyword in call.keywords:
        if keyword.arg == "label" and isinstance(keyword.value, ast.Constant) and isinstance(keyword.value.value, str):
            return keyword.value.value
    first = call.args[0] if call.args else None
    if isinstance(first, ast.List | ast.Tuple) and first.elts and isinstance(first.elts[0], ast.Constant) and isinstance(first.elts[0].value, str):
        return first.elts[0].value
    if isinstance(first, ast.Constant) and isinstance(first.value, str):
        return first.value
    return terminal(call.func)


def own_arguments(call: ast.Call) -> str:
    """The layer that a call uses and its arguments as the source writes them (not its keywords: the stream flag, the time and the like are not the command)."""
    return f"{terminal(call.func)}({', '.join(ast.unparse(argument) for argument in call.args)})"


def command_reads(tree: ast.AST, function: str) -> list[tuple[str, bool]]:
    """Each call of a command layer of the file that the functions named ``function`` make, as the command that it runs (``command_name``) and whether it reads
    standard output alone, in source order. Commands of one name in the function are told apart by their own arguments (``own_arguments``), so a flag that
    moves from one of them to another changes the names (round 3: two unlabeled curl commands of different paths were both ``curl``)."""
    layers, alone = command_layers(tree)
    calls = [
        node for item in named_functions(tree, function) for node in ast.walk(item) if isinstance(node, ast.Call) and terminal(node.func) in layers - {function}
    ]
    calls.sort(key=lambda call: (call.lineno, call.col_offset))
    names = [command_name(call) for call in calls]
    return [
        (name if names.count(name) == 1 else f"{name}: {own_arguments(call)}", terminal(call.func) in alone or stdout_only(call))
        for name, call in zip(names, calls, strict=True)
    ]


def stream_reads(tree: ast.AST, function: str) -> tuple[int, int]:
    """How many calls of a command layer of the file (``command_layers``) the functions named ``function`` make that read standard output alone (a layer
    that gives it alone, or a call with ``stdout_only=True``), and how many read anything else."""
    layers, alone = command_layers(tree)
    calls = [
        node for item in named_functions(tree, function) for node in ast.walk(item) if isinstance(node, ast.Call) and terminal(node.func) in layers - {function}
    ]
    only = [terminal(call.func) in alone or stdout_only(call) for call in calls]
    return sum(only), len(only) - sum(only)


def falls_back_after_invalid_ip(tree: ast.AST, function: str) -> bool:
    """Whether the functions named ``function`` keep the verdict of ``ip_addresses`` and go on to ifconfig when it is None (an ip reply that is not whole),
    rather than return it: an assignment of its call, where a function that falls back only on a missing ip returns the call."""
    return any(
        isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) and terminal(node.value.func) == "ip_addresses"
        for item in named_functions(tree, function)
        for node in ast.walk(item)
    )


def stream_claim_problems(tree: ast.AST, function: str, reason: str, expected_alone: tuple[str, ...] = ()) -> list[str]:
    """How the reason of a recorded limit differs from the streams that its function reads (``stream_reads``): it says standard output alone exactly when
    the function reads one, and merged only when the function reads something else. The claim is bound to each named command: ``expected_alone`` names the
    command of each read of standard output alone that the entry records (``ALONE_READS``), so a ``stdout_only=True`` that moves from one command to another,
    a read that changes its stream and a new read each change the names."""
    alone, other = stream_reads(tree, function)
    reads = command_reads(tree, function)
    reading = sorted(name for name, only in reads if only)
    problems = []
    for name in sorted({name for name, _ in reads}):
        if len({only for read, only in reads if read == name}) > 1:
            problems.append(f"the commands named {name!r} read different streams: a label of each, or their own arguments, tell them apart")
    if reading != sorted(expected_alone):
        problems.append(f"reads standard output alone for the commands {reading}, and the entry records {sorted(expected_alone)}")
    if (alone > 0) != ("standard output alone" in reason):
        problems.append(f"reads standard output alone {alone} times, and the reason {'does not say' if alone else 'says'} so")
    if "merged" in reason and not other:
        problems.append("the reason says merged, and every read is of standard output alone")
    return problems


class Planted(unittest.TestCase):
    def test_a_function_that_runs_a_command_by_any_launcher_of_the_runners_is_a_command_layer(self) -> None:
        """Round 4: the Dagster runner launches each command through ``run_bytes`` (by ``run_texts``, its one decoder), so a scan that knew only ``run_command``
        no longer saw a function of it that runs a command: each launcher is a layer, and a ``text=True`` on one of them is a change of the reply's bytes."""
        for launcher in ("run_command", "run_bytes", "run_texts", "launch"):
            with self.subTest(launcher):
                tree = ast.parse(f"def reader(args):\n    return {launcher}(args[0], args[1:], timeout=5)\n")
                self.assertIn("reader", command_layers(tree)[0])
        for launcher in ("run_bytes", "run_texts"):
            with self.subTest(launcher, change="text=True"):
                found = byte_changes(f"def reader(args):\n    return {launcher}(args[0], args[1:], text=True)\n")
                self.assertEqual(["text=True"], [kind for _, _, kind in found])

    def test_a_reason_that_says_merged_of_a_function_that_reads_standard_output_alone_only_is_found(self) -> None:
        """The merged claim was checked by no plant (self-review of the delta recheck's fix round, N9): a reason that says both of a function whose every read
        is of standard output alone differs from its reads, and the same reason of a function that reads both does not."""
        source = (
            "def run(args, stdout_only=False):\n    result = run_command(args[0], args[1:])\n"
            "    return result.returncode, result.stdout if stdout_only else ''\n"
            "def case():\n    run(['a'], stdout_only=True)\n    {more}\n"
        )
        reason = "standard output alone for one read and the two streams merged for another"
        self.assertNotEqual([], stream_claim_problems(ast.parse(source.format(more="run(['b'], stdout_only=True)")), "case", reason, ("a", "b")))
        self.assertEqual([], stream_claim_problems(ast.parse(source.format(more="run(['b'])")), "case", reason, ("a",)))

    def test_a_claim_of_standard_output_alone_is_bound_to_the_number_of_reads_that_are_so(self) -> None:
        """The claim was one phrase for a whole function (review of 2ef5ecc9, ``test_reply_sources.py:638``): a read that changed to the merged streams, or a
        new read, left it true while a named read was not. The entry records the number of reads of standard output alone, and each change of it fails."""
        source = (
            "def run(args, stdout_only=False):\n    result = run_command(args[0], args[1:])\n"
            "    return result.returncode, result.stdout if stdout_only else result.stdout + result.stderr\n"
            "def case():\n    run(['a'], stdout_only=True)\n    run(['b'], stdout_only=True)\n    {more}\n"
        )
        reason = "standard output alone for two reads and the two streams merged for another"
        tree = ast.parse(source.format(more="run(['c'])"))
        self.assertEqual([], stream_claim_problems(tree, "case", reason, ("a", "b")))
        for plant, recorded in (
            (source.format(more="run(['c'], stdout_only=True)"), ("a", "b")),  # a third read of standard output alone: the entry says two
            (source.replace("run(['b'], stdout_only=True)", "run(['b'])").format(more="run(['c'])"), ("a", "b")),  # one read of the two changed to merged
            (source.format(more="run(['c'])"), ("a",)),  # an entry that records fewer reads than the function makes
            (source.format(more="run(['c'])"), ("a", "b", "c")),  # an entry that records more
        ):
            with self.subTest(recorded=recorded, plant=plant[-60:]):
                self.assertNotEqual([], stream_claim_problems(ast.parse(plant), "case", reason, recorded))

    def test_the_flag_that_moves_to_another_command_of_the_function_changes_the_claim(self) -> None:
        """Round 2 (review of round 1): the claim held a number, so ``stdout_only=True`` moved from one command of a function to another left the count of two
        unchanged. Each read is bound to its command (the program of its list, or its label), and the move changes the names."""
        source = (
            "def run(args, label='', stdout_only=False):\n    result = run_command(args[0], args[1:])\n"
            "    return result.returncode, result.stdout if stdout_only else result.stdout + result.stderr\n"
            "def case():\n    run(['curl', 'x'], label='curl caddy'{first})\n    run(['ip', 'addr']{second})\n"
        )
        reason = "standard output alone for the curl and the two streams merged for the ip"
        recorded = ("curl caddy",)
        self.assertEqual([], stream_claim_problems(ast.parse(source.format(first=", stdout_only=True", second="")), "case", reason, recorded))
        moved = ast.parse(source.format(first="", second=", stdout_only=True"))
        self.assertEqual((1, 1), stream_reads(moved, "case"))
        self.assertNotEqual([], stream_claim_problems(moved, "case", reason, recorded))
        # By label too: two commands of one program are told apart.
        labelled = (
            "def run(args, label='', stdout_only=False):\n    result = run_command(args[0], args[1:])\n"
            "    return result.returncode, result.stdout if stdout_only else result.stdout + result.stderr\n"
            "def case(args):\n    run(args, label='read a', stdout_only={a})\n    run(args, label='read b', stdout_only={b})\n"
        )
        self.assertEqual([], stream_claim_problems(ast.parse(labelled.format(a="True", b="False")), "case", "standard output alone, and merged", ("read a",)))
        self.assertNotEqual(
            [], stream_claim_problems(ast.parse(labelled.format(a="False", b="True")), "case", "standard output alone, and merged", ("read a",))
        )

    def test_the_flag_that_moves_between_two_unlabeled_commands_of_one_program_changes_the_claim(self) -> None:
        """Round 3: two unlabeled curl commands of different paths were both named ``curl``, so ``stdout_only=True`` swapped between them left the names, and
        the claim, unchanged. A command with no label is told apart by its own arguments."""
        source = (
            "def run(args, label='', stdout_only=False):\n    result = run_command(args[0], args[1:])\n"
            "    return result.returncode, result.stdout if stdout_only else result.stdout + result.stderr\n"
            "def case(base):\n    run(['curl', base + '/health']{first})\n    run(['curl', base + '/metrics']{second})\n"
        )
        reason = "standard output alone for the health read and the two streams merged for the metrics read"
        recorded = ("curl: run(['curl', base + '/health'])",)
        self.assertEqual([], stream_claim_problems(ast.parse(source.format(first=", stdout_only=True", second="")), "case", reason, recorded))
        swapped = ast.parse(source.format(first="", second=", stdout_only=True"))
        self.assertEqual((1, 1), stream_reads(swapped, "case"))
        self.assertNotEqual([], stream_claim_problems(swapped, "case", reason, recorded))
        # An entry that names only the program no longer binds the claim to a command.
        self.assertNotEqual([], stream_claim_problems(ast.parse(source.format(first=", stdout_only=True", second="")), "case", reason, ("curl",)))

    def test_two_commands_of_one_name_that_read_different_streams_are_found(self) -> None:
        """Round 3: a label that two commands share does not tell them apart, so a flag that sits on one of them can sit on the other: such a function fails
        until the commands are told apart by a label of each or by their arguments."""
        source = (
            "def run(args, label='', stdout_only=False):\n    result = run_command(args[0], args[1:])\n"
            "    return result.returncode, result.stdout if stdout_only else result.stdout + result.stderr\n"
            "def case(args):\n    run(args, label='read'{first})\n    run(args, label='read'{second})\n"
        )
        reason = "standard output alone for the read and the two streams merged for the other"
        for first, second in ((", stdout_only=True", ""), ("", ", stdout_only=True")):
            with self.subTest(first=first, second=second):
                self.assertNotEqual([], stream_claim_problems(ast.parse(source.format(first=first, second=second)), "case", reason, ("read",)))
        both = ast.parse(source.format(first=", stdout_only=True", second=", stdout_only=True"))
        self.assertEqual([], stream_claim_problems(both, "case", "standard output alone for both", ("read: run(args)", "read: run(args)")))

    def test_the_scan_flags_each_parse_of_a_process_s_output(self) -> None:
        source = """
def reader(result, run):
    code, out, err = run.command("g")
    a = json.loads(out)
    b = result.stdout.splitlines()
    text = result.stderr
    c = [item for item in text.splitlines()]
    d = results.code_of(err.strip())
    e = strict_json(result.stdout)
    f = ROW_PATTERN.fullmatch(err)
    g = re.findall("x", out)
    h = other.splitlines()
    i = same_reply(out, ["x"])

def worker(output):
    return json.loads(output)
"""
        found = parsed_outputs(source)
        self.assertEqual(
            [
                ("reader", 4, "loads"),
                ("reader", 5, "splitlines"),
                ("reader", 7, "splitlines"),
                ("reader", 8, "code_of"),
                ("reader", 9, "strict_json"),
                ("reader", 10, "fullmatch of a row"),
                ("reader", 11, "findall"),
                ("worker", 16, "loads"),
            ],
            found,
        )

    def test_the_scan_flags_a_substring_judgment_of_a_process_s_output(self) -> None:
        source = """
def reader(result, run):
    code, out, err = run.command("g")
    a = "tagged" in out
    b = "x" not in result.stderr
    c = out.startswith("x")
    d = err.endswith("y")
    e = out.find("z")
    f = err.count("q")
    g = "x" in names
    h = same_reply(out, ["x"])
    i = out.partition(":")
"""
        self.assertEqual(
            [
                ("reader", 4, "substring test"),
                ("reader", 5, "substring test"),
                ("reader", 6, "startswith"),
                ("reader", 7, "endswith"),
                ("reader", 8, "find"),
                ("reader", 9, "count"),
                ("reader", 12, "partition"),
            ],
            parsed_outputs(source),
        )

    def test_the_scan_flags_each_change_of_the_bytes_of_a_reply(self) -> None:
        source = """
done = subprocess.run(command, text=True)

def reader(raw, run, program):
    child = subprocess.Popen(command, universal_newlines=True)
    code, out, err = run.command("g")
    a = raw.decode("utf-8", "replace")
    b = raw.decode(errors="replace")
    c = out + "\\n"
    d = f"{err}\\n"
    e = run_command(program, [], timeout=1, keep_newlines=True)
    f = run_command(program, [], timeout=1)
    g = run_command(program, [], timeout=1, keep_newlines=False)
    h = "row\\n" + "other"
    i = raw.decode("utf-8")
    j = open(path, "w", encoding="utf-8", errors="replace")
    k = "\\n" + out
    out += "\\n"
    err += "\\r\\n"
    out += "row"
    l = out.replace("\\r\\n", "\\n")
    m = out.replace("a", "b")
"""
        self.assertEqual(
            [
                ("<module>", 2, "text=True"),
                ("reader", 5, "universal_newlines=True"),
                ("reader", 7, "decode with replace"),
                ("reader", 8, "errors replace"),
                ("reader", 9, "newline appended"),
                ("reader", 10, "newline appended"),
                ("reader", 12, "run_command without keep_newlines"),
                ("reader", 13, "run_command without keep_newlines"),
                ("reader", 16, "errors replace"),
                ("reader", 17, "newline appended"),
                ("reader", 18, "newline appended"),
                ("reader", 19, "newline appended"),
                ("reader", 21, "newline translated"),
            ],
            byte_changes(source),
        )

    def test_the_scan_flags_a_constant_in_the_place_of_the_exit_status(self) -> None:
        source = """
def case(run):
    code, out, err = run.command("g")
    a = reply_row(out, err, code) == "x"
    b = reply_row(out, err, 0) == "x"
    c = process_reply(out, err, status=2)
    expected = 0
    d = reply_row(out, err, expected)
    e = reply_row(out, err)
    f = job_product(1, out, err)
    g = job_product(code, out, err)
    h = reply_warnings(out, err, run.status)
    i = process_reply(out, err, result.returncode)
"""
        self.assertEqual([5, 6, 8, 9, 10], constant_statuses(source))

    def test_the_scan_sees_a_status_bound_to_a_number_through_a_second_name(self) -> None:
        source = "def case(out, err):\n    wanted = 0\n    code = wanted\n    return reply_row(out, err, code)\n"
        self.assertEqual([4], constant_statuses(source))


class Sources(unittest.TestCase):
    def test_no_reader_in_scope_parses_a_process_s_output(self) -> None:
        checked = 0
        for name in SCOPE:
            path = ROOT / name
            if not path.is_file():
                continue
            checked += 1
            with self.subTest(file=name):
                found = [(function, line, kind) for function, line, kind in parsed_outputs(path.read_text()) if (name, function) not in THIRD_PARTY]
                self.assertEqual([], found)
        if not checked:
            self.skipTest("no file of the scope is in this checkout")

    def test_no_file_in_scope_changes_the_bytes_of_a_reply_before_the_reader(self) -> None:
        checked = 0
        for name in SCOPE:
            path = ROOT / name
            if not path.is_file():
                continue
            checked += 1
            with self.subTest(file=name):
                found = [(function, line, kind) for function, line, kind in byte_changes(path.read_text()) if (name, function) not in BYTES_ALLOWED]
                self.assertEqual([], found)
        if not checked:
            self.skipTest("no file of the scope is in this checkout")

    def test_every_caller_of_an_exit_only_layer_is_a_later_phase_check(self) -> None:
        """A function that credits a command of the project by its exit status alone (through ``EXIT_ONLY_LAYERS``) is listed in ``LATER_PHASES``, so no
        exit-only credit is left out of its phase's list (part B: ``service_serve_cases`` called the replay health check and was not listed)."""
        for (name, layer), what in EXIT_ONLY_LAYERS.items():
            path = ROOT / name
            if not path.is_file():
                continue
            source = path.read_text()
            with self.subTest(file=name, layer=layer):
                self.assertTrue(named_functions(ast.parse(source), layer), what)
                self.assertTrue(runs_project_command(source, layer), what)
                self.assertEqual([], unlisted_exit_only_callers(name, layer, source), what)

    def test_a_planted_caller_of_an_exit_only_layer_is_found(self) -> None:
        for name, layer in EXIT_ONLY_LAYERS:
            path = ROOT / name
            if not path.is_file():
                continue
            planted = path.read_text() + f"\n\ndef planted_check(service):\n    return service.{layer}() == 0\n"
            with self.subTest(file=name, layer=layer):
                self.assertEqual(["planted_check"], unlisted_exit_only_callers(name, layer, planted))

    def test_every_later_phase_check_exists_runs_a_project_command_and_names_its_phase(self) -> None:
        for (name, function), reason in LATER_PHASES.items():
            path = ROOT / name
            if not path.is_file():
                continue
            with self.subTest(file=name, function=function):
                self.assertIn(name, SCOPE)
                self.assertNotIn((name, function), THIRD_PARTY)
                self.assertRegex(reason, r"\Aphase [4-9] \(")
                source = path.read_text()
                runs = runs_project_command(source, function) or function in calls_project_command(name, source)
                self.assertTrue(runs, "a check of a later phase that runs no project command needs no entry")

    def test_each_image_command_layer_exists_and_its_image_s_entrypoint_is_that_command(self) -> None:
        """The image's ENTRYPOINT is checked for each entry whether or not its runner is in this checkout (review of 2ef5ecc9, ``test_reply_sources.py:828``:
        the test passed with no runner, having checked nothing). The runner is git-ignored, so the layer's existence is checked where it is present, and a
        checkout without it is reported as skipped by name, never as a pass."""
        absent = []
        for (name, layer), (dockerfile, module) in IMAGE_COMMANDS.items():
            with self.subTest(file=name, layer=layer):
                entrypoints = [line for line in (ROOT / dockerfile).read_text().splitlines() if line.startswith("ENTRYPOINT")]
                self.assertEqual([f'ENTRYPOINT ["python", "-m", "{module}"]'], entrypoints)
                if (ROOT / name).is_file():
                    self.assertTrue(named_functions(ast.parse((ROOT / name).read_text()), layer))
                else:
                    absent.append(name)
        if absent:
            self.skipTest(f"the layer of {', '.join(sorted(set(absent)))} was not checked: the runner is not in this checkout")

    def test_every_allowed_function_exists_and_still_parses_output(self) -> None:
        for (name, function), reason in THIRD_PARTY.items():
            path = ROOT / name
            if not path.is_file():
                continue
            with self.subTest(file=name, function=function):
                self.assertTrue(reason)
                self.assertIn(function, {item for item, _, _ in parsed_outputs(path.read_text())}, "a function that parses no output needs no allowance")

    def test_each_third_party_program_has_a_whole_form_check_or_a_recorded_limit(self) -> None:
        tools = {key for key, reason in THIRD_PARTY.items() if reason.startswith(TOOL)} | set(WHOLE_FORM)
        self.assertEqual(set(), set(WHOLE_FORM) & set(RECORDED_LIMITS))
        self.assertEqual(tools, set(WHOLE_FORM) | set(RECORDED_LIMITS))
        self.assertTrue(all(WHOLE_FORM.values()) and all(RECORDED_LIMITS.values()))

    def test_each_recorded_limit_names_the_address_tools_and_the_streams_that_its_function_reads(self) -> None:
        """Recorded-limit reasons said what the code did not do (final review of the error table, L4): Dagster's remote address check named ifconfig, which it
        never starts; secret_sinks' Compose listing and Airbyte's subnet and secret reads, which take standard output alone, were said to read the two
        streams merged. A reason names exactly the address tools (``ip``, ``ifconfig``) that its function starts. It says standard output alone exactly when
        the function makes a read of standard output alone, and merged only when the function also makes a read of anything else: the two are no exclusive
        pair, and a function that makes both reads says both."""
        for (name, function), reason in RECORDED_LIMITS.items():
            path = ROOT / name
            if not path.is_file():
                continue
            tree = ast.parse(path.read_text())
            with self.subTest(file=name, function=function):
                tools = address_tools_started(tree, function)
                self.assertEqual(tools, {tool for tool in ADDRESS_TOOLS if re.search(rf"(?<![\w-]){tool}(?![\w-])", reason)})
                if set(ADDRESS_TOOLS) <= tools:
                    self.assertIn(FALLBACK_AFTER_INVALID if falls_back_after_invalid_ip(tree, function) else FALLBACK_WHERE_MISSING, reason)
                self.assertEqual([], stream_claim_problems(tree, function, reason, ALONE_READS.get((name, function), ())))

    def test_every_recorded_count_of_reads_of_standard_output_alone_is_of_a_recorded_limit(self) -> None:
        self.assertEqual(set(), set(ALONE_READS) - set(RECORDED_LIMITS))
        self.assertTrue(all(commands for commands in ALONE_READS.values()))

    def test_no_project_command_is_on_the_third_party_allowance(self) -> None:
        for (name, function), _ in THIRD_PARTY.items():
            path = ROOT / name
            if path.is_file():
                with self.subTest(file=name, function=function):
                    self.assertFalse(runs_project_command(path.read_text(), function), "a command of the project is read by process_reply alone")

    def test_the_scan_sees_a_project_command_in_an_allowed_function(self) -> None:
        planted = 'def render(run):\n    return run(["-m", "scripts.stack.caddy", "render"])\n'
        control = 'def listing(run):\n    return run(["docker", "ps"])\n'
        self.assertTrue(runs_project_command(planted, "render"))
        self.assertFalse(runs_project_command(control, "listing"))
        self.assertFalse(runs_project_command(planted, "listing"))

    def test_every_allowed_change_of_bytes_exists_and_still_changes_them(self) -> None:
        for (name, function), reason in BYTES_ALLOWED.items():
            path = ROOT / name
            if not path.is_file():
                continue
            with self.subTest(file=name, function=function):
                self.assertTrue(reason)
                self.assertIn(function, {item for item, _, _ in byte_changes(path.read_text())}, "a function that changes no bytes needs no allowance")

    def test_every_reader_in_scope_gives_its_exit_status(self) -> None:
        for name in SCOPE:
            path = ROOT / name
            if path.is_file():
                with self.subTest(file=name):
                    self.assertEqual([], constant_statuses(path.read_text()))
        for path in sorted((ROOT / "tests" / "e2e").glob("*.py")):
            with self.subTest(file=path.name):
                self.assertEqual([], constant_statuses(path.read_text()))

    def test_the_old_readers_of_the_result_table_are_gone(self) -> None:
        for name in ("terminal_reply", "result_of", "codes_of", "whole_lines", "Reply"):
            with self.subTest(name=name):
                self.assertFalse(hasattr(results, name))

    def test_a_recorded_limit_fails_when_its_function_s_streams_change_and_its_reason_stays(self) -> None:
        """Switching Airbyte's subnet read from standard output alone to the merged streams left its reason, which says standard output alone, passing (delta
        recheck of the error table, N9). The Airbyte runner now gives each reply, its two streams apart, to a whole-form parser and has no recorded limit, so
        the plants are in the two other runners with a read of standard output alone. Each planted change of the streams that a recorded function
        reads, with its reason unchanged, fails the check."""
        plants = (
            (
                "tests/e2e/stack_openbao.py",
                'stack.of_container(stack.container(), "inspect", "--format", "{{json .NetworkSettings.Ports}}")',
                'stack.docker("inspect", "--format", "{{json .NetworkSettings.Ports}}", stack.container())',
            ),
            ("tests/e2e/stack_openbao.py", 'code, output = self.target.read(["docker", *arguments])', 'code, output = self.target.run(["docker", *arguments])'),
            ("tests/e2e/secret_sinks.py", 'stack.compose_run("start", "postgres")', 'stack.compose_reply("start", "postgres")'),
        )
        read_text = Path.read_text
        for name, before, after in plants:
            if not (ROOT / name).is_file():
                continue
            with self.subTest(file=name, plant=after):
                self.assertEqual(1, (ROOT / name).read_text().count(before), "the plant has no place in the runner")

                def planted(path: Path, *args: object, name: str = name, before: str = before, after: str = after, **kwargs: object) -> str:
                    source = read_text(path, *args, **kwargs)  # type: ignore[arg-type]
                    if path.as_posix().endswith(name):
                        self.assertEqual(1, source.count(before))
                        return source.replace(before, after, 1)
                    return source

                case = Sources("test_each_recorded_limit_names_the_address_tools_and_the_streams_that_its_function_reads")
                outcome = case.defaultTestResult()
                with mock.patch.object(Path, "read_text", planted):
                    case.run(outcome)
                self.assertFalse(outcome.wasSuccessful())
                self.assertEqual([], outcome.errors)

    def test_the_module_is_stdlib_and_the_table_only(self) -> None:
        tree = ast.parse((ROOT / "scripts" / "reply_reader.py").read_text())
        imported = {node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module} | {
            alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names
        }
        self.assertLessEqual(imported, {"__future__", "json", "re", "dataclasses", "typing", "scripts"})


if __name__ == "__main__":
    unittest.main()

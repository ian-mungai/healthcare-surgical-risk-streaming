"""Only the guarding start module starts Compose services, and every Compose call reads only the deploy's settings.

The deploy starts and recreates services through one project module, ``ansible/roles/compose_stack/library/compose_start.py``, a thin wrapper of the
shared guard (``scripts/stack/guard/compose_guard.py``), which the group command runs too. Each call renders the project with Compose under an empty
environment, has Compose create the selected services' containers without starting them, checks what Docker created (each container's mounts,
environment and labels) and starts only those containers, in the same call, so no task order, block or keyword around it can start a service without the
check. ``tests/fast/test_created_check.py`` is the guard's check against a stand-in engine, ``tests/slow/test_start_guard.py`` runs it through the real
``ansible-playbook`` and Compose, and ``tests/fast/test_guarded_starts.py`` is the search of the repository's Python starts.

This module is a plain search, not a model of Ansible, in two layers. The line layer reads every file under ``ansible`` in the staged snapshot, whatever
its suffix or place (task files, playbooks, templates, scripts, modules, extensionless included files), line by line; comments are passed over (lines
that start with ``#``, and in Python the comments and docstrings), and a template expression that spans lines is read as one line. Every line that names
Docker or Compose (a word whose base name is ``docker``, ``docker-compose`` or ``compose``, or a variable that holds the Compose command or the docker
program) must be one of ``ALLOWED``, within its count; a start word quoted or as a list item, an option that only a start takes and any Docker module
(also in a compact ``action`` or ``local_action`` or a flow mapping) fail on any line but those of ``START_LINES``. The command layer reads each YAML task of
a command module (``command``, ``shell``, ``raw``, ``script``, ``expect``) and takes its argv list, its argv template, its cmd or shell text and its free
form: each such command that names Docker or Compose must be exactly one of the read forms of ``ALLOWED_COMMANDS``. The words of a text command are split as a
shell splits them, so a quoted option value is one word and never counts as a verb. Only the module's own file is exempt.
"""

from __future__ import annotations

import ast
import atexit
import contextlib
import functools
import importlib
import importlib.util
import io
import json
import os
import posixpath
import re
import shlex
import shutil
import sys
import tempfile
import tokenize
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

import yaml

from tests.fast.scan_forms import yaml_documents
from tests.fast.test_vm_target_switches import snapshot
from tests.fast.tool_answers import compose_model

MODULE = "roles/compose_stack/library/compose_start.py"
GUARD = Path("scripts/stack/guard/compose_guard.py")
# The base names of the programs that start Compose services: a token whose base name is one of them names Docker or Compose wherever it stands.
PROGRAMS = {"docker", "docker-compose", "compose"}
# A program of the command line whose base name is docker, docker-compose or compose, alone or at the end of an absolute or relative path (``/usr/bin/docker``,
# ``./bin/docker``, ``{{ folder }}/docker``); never part of a name or an option, and never a folder of a longer path (``/etc/docker/daemon.json``).
COMMAND_WORD = re.compile(r"(?<![\w.$-])(?:[\w.~-]*/)*(docker-compose|docker|compose)(?![\w/.-])")
# The variables that hold the Compose command, the cleared environment or the docker program, and the names that the project modules take them by.
SHARED = re.compile(
    r"(?<![\w.])(compose_stack_docker|compose_stack_command|compose_stack_clean_environment|compose_command|compose_stack_docker_command|docker_command)(?!\w)"
)
# A Docker module: its collection name anywhere, or a short name as a task's key or as the module of ``action``, ``local_action`` or ``module``.
# The name that a task registers its result under, which is a variable and never a module.
REGISTERED = re.compile(r"^\s*register\s*:\s*[A-Za-z_][A-Za-z0-9_]*\s*$")
# A Docker module by its collection or its own name, in any place of a line: a task key, a compact or flow action, a module argument.
DOCKER_MODULE = re.compile(r"community\.docker\.|(?<![\w./-])docker_(compose|container|stack|swarm)\w*(?![\w/.-])")
START_OPTION = re.compile(r"--(force-recreate|no-recreate|always-recreate-deps|wait-timeout|renew-anon-volumes|abort-on-container-exit|no-start)(?![\w-])")
# ``create`` makes a container without starting it and is a common word of other tools (OpenBao's capabilities), so it counts only as a list item.
QUOTED_START = re.compile(r"""(['"])(up|start|restart|run|unpause|scale|watch)\1""")
LISTED_START = re.compile(r"^\s*-\s+(up|start|restart|run|create|unpause|scale|watch)\s*$")
# The punctuation of YAML, Jinja and Python around a word, taken off both ends of a token.
EDGE = "[]{}(),'\"`;|&<>:=+*"
# The Ansible modules that run a command: the last part of a task's key (``ansible.builtin.shell``, ``command``, ``ansible.legacy.raw``).
COMMAND_MODULES = {"command", "shell", "raw", "script", "expect"}
# Three commands of the lists below, each longer than a line.
LAKE_CONTAINERS = (
    "{{ compose_stack_docker + ['ps', '--all', '--quiet'] + compose_stack_lake_services + compose_stack_orchestration_services + compos"
    "e_stack_stream_services }}"
)
GROUP_ONE_OFF = (
    "{{ compose_stack_docker + ['run', '--rm', '--no-deps', '--pull', 'never', '-T', '--name', airbyte_group_container, 'dagster_code_l"
    "ocation'] + ['timeout', '--kill-after=30', airbyte_group_command_seconds | string, 'python', '-m', 'scripts.stack.groups', airbyte"
    "_group_action, 'ingestion'] + airbyte_group_arguments }}"
)
PULL_EVERY_PROFILE = (
    "env -u DOCKER_AUTH_CONFIG \"DOCKER_CONFIG=$folder\" {{ compose_stack_docker | map('quote') | join(' ') }} --profile '*' pull --quiet"
    " {{ compose_stack_pull_listing.stdout_lines | difference(compose_stack_storage_services) | sort | map('quote') | join(' ') }} < /d"
    "ev/null > /dev/null 2>&1 &"
)
# The commands that name Docker or Compose and start nothing, each by (file under ansible/, the command: a list of argv as JSON, or one line of a cmd or
# shell text as YAML gives it): the reason. These are the only read forms; every other command that names Docker or Compose fails.
ALLOWED_COMMANDS = {
    ("roles/compose_stack/tasks/start.yml", "{{ compose_stack_docker + ['ps', '--all', '--quiet'] }}"): "lists the stack's containers",
    (
        "roles/compose_stack/tasks/start.yml",
        "{{ [compose_stack_docker_command, 'inspect', '--format', '{{ .Id }} {{ .State.StartedAt }}'] + compose_stack_before.stdout_lines }}",
    ): "reads the start time of each container before the start",
    (
        "roles/compose_stack/tasks/start.yml",
        "{{ [compose_stack_docker_command, 'inspect', '--format', '{{ .Id }} {{ .State.StartedAt }}'] + compose_stack_after.stdout_lines }}",
    ): "reads the start time of each container after the start",
    (
        "roles/compose_stack/tasks/start_failure.yml",
        "{{ compose_stack_docker + ['ps', '--all', '--format', 'table {{ .Service }}\\t{{ .State }}\\t{{ .Status }}'] }}",
    ): "lists the state of each service after a failed start",
    (
        "roles/compose_stack/tasks/nessie.yml",
        "{{ compose_stack_docker + ['exec', '-T', 'dagster_code_location'] + compose_stack_nessie_command }}",
    ): "runs the Nessie client in the running code location",
    (
        "roles/compose_stack/tasks/formats.yml",
        "{{ compose_stack_docker + ['exec', '-T', 'replay'] + compose_stack_formats_command }}",
    ): "registers the message formats from the running replay container",
    (
        "roles/compose_stack/tasks/start_orchestration.yml",
        "{{ compose_stack_docker + ['exec', '-T', 'dagster_code_location'] + compose_stack_admission_command }}",
    ): "runs the admission check in the running code location",
    ("roles/docker/tasks/main.yml", "docker info --format {% raw %}'{{ .LoggingDriver }}'{% endraw %}"): "reads the daemon's log driver",
    ("roles/docker/tasks/main.yml", '["docker", "compose", "--project-name", "{{ compose_stack_project }}", "version", "--short"]'): "reads Compose's version",
    (
        "connection.yml",
        "{{ [compose_stack_docker_command, 'update', '--restart', 'no'] + compose_stack_lake_containers.stdout_lines }}",
    ): "sets the restart policy of those containers to no, so Docker never starts them on its own",
    (
        "connection.yml",
        LAKE_CONTAINERS,
    ): "reads the containers of the services that use the lake",
    (
        "connection.yml",
        "{{ compose_stack_docker + ['stop'] + compose_stack_lake_services + compose_stack_orchestration_services + compose_stack_stream_services }}",
    ): "stops the services that use the lake",
    (
        "roles/airbyte/tasks/group_command.yml",
        '["{{ compose_stack_docker_command }}", "container", "ls", "--all", "--quiet", "--filter", "name=^/{{ airbyte_group_container }}$"]',
    ): "lists the named temporary container of the group command",
    (
        "roles/airbyte/tasks/group_command.yml",
        '["{{ compose_stack_docker_command }}", "rm", "--force", "{{ airbyte_group_container }}"]',
    ): "removes the named temporary container of the group command",
    (
        "roles/airbyte/tasks/group_command.yml",
        GROUP_ONE_OFF,
    ): "the group command's one-off (compose run), which waits for the lead's answer (START_LINES)",
    (
        "roles/compose_stack/tasks/pull_images.yml",
        PULL_EVERY_PROFILE,
    ): "pulls the pinned images of the listed services",
    (
        "roles/compose_stack/tasks/pull_images.yml",
        "{{ compose_stack_docker + ['--profile', '*', 'config', '--services'] }}",
    ): "lists the services of every profile for the pull",
}
# Lines that name Docker or Compose, each by (file under ansible/, the line without its indent): how often it may stand in that file, and the reason. A
# line beyond its count, or any other line that names Docker or Compose, fails.
ALLOWED = {
    ("group_vars/all.yml", 'compose_stack_compose_directory: "{{ compose_stack_directory }}/compose"'): (1, "names the Compose folder on the host"),
    ("group_vars/all.yml", "stack_compose: compose"): (1, "names the Compose folder of the checkout"),
    ("group_vars/all.yml", "compose_stack_clean_environment:"): (1, "defines the cleared environment of the reads"),
    ("group_vars/all.yml", "compose_stack_docker_command: docker"): (1, "defines the docker program"),
    ("group_vars/all.yml", "compose_stack_command:"): (1, "defines the Compose command of the reads"),
    ("group_vars/all.yml", "- docker"): (1, "the first word of the Compose command"),
    ("group_vars/all.yml", "- compose"): (1, "the second word of the Compose command"),
    (
        "group_vars/all.yml",
        "compose_stack_docker: \"{{ compose_stack_clean_environment + compose_stack_command + ['--project-name', compose_stack_project] }}\"",
    ): (1, "defines the shared Compose command of the reads"),
    ("host.yml", "- docker"): (1, "the Docker role in the play's role list"),
    ("roles/docker/tasks/main.yml", "unit_start_unit: docker"): (1, "the Docker service that a changed configuration restarts"),
    ("roles/docker/tasks/main.yml", "name: docker"): (1, "the Docker service that the role enables"),
    ("roles/docker/tasks/main.yml", "path: /etc/docker"): (1, "Docker's configuration folder"),
    ("roles/docker/tasks/main.yml", "deploy_docker_inventory_accepted: [docker=absent, docker=none, docker=ours]"): (2, "the inventory states it accepts"),
    ("roles/docker/tasks/main.yml", "deploy_docker_inventory_accepted: [docker=none, docker=ours]"): (1, "the inventory states it accepts"),
    ("roles/docker/tasks/main.yml", "cmd: \"docker info --format {% raw %}'{{ .LoggingDriver }}'{% endraw %}\""): (1, "reads the daemon's log driver"),
    ("roles/docker/tasks/main.yml", 'argv: [docker, compose, --project-name, "{{ compose_stack_project }}", version, --short]'): (1, "reads Compose's version"),
    ("roles/compose_stack/tasks/start.yml", "argv: \"{{ compose_stack_docker + ['ps', '--all', '--quiet'] }}\""): (2, "lists the stack's containers"),
    (
        "roles/compose_stack/tasks/start.yml",
        "argv: \"{{ [compose_stack_docker_command, 'inspect', '--format', '{{ .Id }} {{ .State.StartedAt }}'] + compose_stack_before.stdout_lines }}\"",
    ): (1, "reads the start time of each container before the start"),
    (
        "roles/compose_stack/tasks/start.yml",
        "argv: \"{{ [compose_stack_docker_command, 'inspect', '--format', '{{ .Id }} {{ .State.StartedAt }}'] + compose_stack_after.stdout_lines }}\"",
    ): (1, "reads the start time of each container after the start"),
    ("roles/compose_stack/tasks/start.yml", 'docker_command: "{{ compose_stack_docker_command }}"'): (
        3,
        "hands the docker program to the start module and the stale check",
    ),
    ("roles/compose_stack/tasks/start.yml", 'compose_command: "{{ compose_stack_docker }}"'): (1, "hands the shared read command to the stale check"),
    (
        "roles/compose_stack/tasks/start_failure.yml",
        "argv: \"{{ compose_stack_docker + ['ps', '--all', '--format', 'table {{ .Service }}\\\\t{{ .State }}\\\\t{{ .Status }}'] }}\"",
    ): (1, "lists the state of each service after a failed start"),
    ("roles/compose_stack/tasks/start_failure.yml", 'compose_command: "{{ compose_stack_docker }}"'): (
        1,
        "hands the shared read command to the PostgreSQL slot read",
    ),
    ("roles/compose_stack/tasks/aistor_project_user.yml", 'compose_command: "{{ compose_stack_docker }}"'): (
        1,
        "hands the shared read command to the AIStor module",
    ),
    ("roles/compose_stack/tasks/kafka.yml", 'compose_command: "{{ compose_stack_docker }}"'): (1, "hands the shared read command to the topic module"),
    ("roles/compose_stack/tasks/provision.yml", 'compose_command: "{{ compose_stack_docker }}"'): (1, "hands the shared read command to the account module"),
    (
        "roles/compose_stack/tasks/nessie.yml",
        "argv: \"{{ compose_stack_docker + ['exec', '-T', 'dagster_code_location'] + compose_stack_nessie_command }}\"",
    ): (1, "runs the Nessie client in the running code location"),
    (
        "roles/compose_stack/tasks/formats.yml",
        "argv: \"{{ compose_stack_docker + ['exec', '-T', 'replay'] + compose_stack_formats_command }}\"",
    ): (1, "registers the message formats from the running replay container"),
    (
        "roles/compose_stack/tasks/start_orchestration.yml",
        "argv: \"{{ compose_stack_docker + ['exec', '-T', 'dagster_code_location'] + compose_stack_admission_command }}\"",
    ): (1, "runs the admission check in the running code location"),
    ("roles/compose_stack/library/aistor_project_user.py", "def command_line(compose: list[str], service: str, call: Call) -> list[str]:"): (
        1,
        "the AIStor module runs mc in the running AIStor container through the shared read command",
    ),
    ("roles/compose_stack/library/aistor_project_user.py", 'return [*compose, "exec", "-T", service, "sh", "-c", SCRIPTS[call.kind], "mc", *call.arguments]'): (
        1,
        "the AIStor module runs mc in the running AIStor container through the shared read command",
    ),
    ("roles/compose_stack/library/aistor_project_user.py", "def module_runner(module: AnsibleModule, compose: list[str], service: str) -> Runner:"): (
        1,
        "the AIStor module runs mc in the running AIStor container through the shared read command",
    ),
    ("roles/compose_stack/library/aistor_project_user.py", '"compose_command": {"type": "list", "elements": "str", "required": True},'): (
        1,
        "the AIStor module runs mc in the running AIStor container through the shared read command",
    ),
    ("roles/compose_stack/library/aistor_project_user.py", 'module_runner(module, list(params["compose_command"]), params["service"]),'): (
        1,
        "the AIStor module runs mc in the running AIStor container through the shared read command",
    ),
    (
        "roles/compose_stack/library/kafka_topics.py",
        "def __init__(self, run: Callable[[list[str]], tuple[int, str, str]], compose_command: list[str]) -> None:",
    ): (1, "the topic module runs the Kafka client in the running broker through the shared read command"),
    ("roles/compose_stack/library/kafka_topics.py", "self.compose_command = compose_command"): (
        1,
        "the topic module runs the Kafka client in the running broker through the shared read command",
    ),
    (
        "roles/compose_stack/library/kafka_topics.py",
        'argument_spec={"topics_file": {"type": "path", "required": True}, "compose_command": {"type": "list", "elements": "str", "required": True}},',
    ): (1, "the topic module runs the Kafka client in the running broker through the shared read command"),
    (
        "roles/compose_stack/library/kafka_topics.py",
        'broker = Broker(lambda args: module.run_command(args, check_rc=False), module.params["compose_command"])',
    ): (1, "the topic module runs the Kafka client in the running broker through the shared read command"),
    (
        "roles/compose_stack/library/postgres_accounts.py",
        "def __init__(self, run: Callable[[list[str], str], tuple[int, str, str]], compose_command: list[str]) -> None:",
    ): (1, "the account module runs psql in the running server through the shared read command"),
    ("roles/compose_stack/library/postgres_accounts.py", "self.compose_command = compose_command"): (
        1,
        "the account module runs psql in the running server through the shared read command",
    ),
    ("roles/compose_stack/library/postgres_accounts.py", '"compose_command": {"type": "list", "elements": "str"},'): (
        1,
        "the account module runs psql in the running server through the shared read command",
    ),
    ("roles/compose_stack/library/postgres_accounts.py", 'if not module.params["compose_command"]:'): (
        1,
        "the account module runs psql in the running server through the shared read command",
    ),
    ("roles/compose_stack/library/postgres_accounts.py", 'raise AccountError("the provision step needs compose_command")'): (
        1,
        "the account module runs psql in the running server through the shared read command",
    ),
    (
        "roles/compose_stack/library/postgres_accounts.py",
        'server = Server(lambda args, data: module.run_command(args, data=data, check_rc=False), module.params["compose_command"])',
    ): (1, "the account module runs psql in the running server through the shared read command"),
    ("roles/compose_stack/library/stale_services.py", 'NO_DOCKER = "the docker program was not found"'): (
        1,
        "the stale check lists and inspects the stack's containers",
    ),
    ("roles/compose_stack/library/stale_services.py", 'raise StaleError(f"docker {step} exited with {code} (reason: {reason(error)})")'): (
        1,
        "the stale check lists and inspects the stack's containers",
    ),
    ("roles/compose_stack/library/stale_services.py", '"compose_command": {"type": "list", "elements": "str", "required": True},'): (
        1,
        "the stale check lists and inspects the stack's containers",
    ),
    ("roles/compose_stack/library/stale_services.py", '"docker_command": {"type": "str", "required": True},'): (
        1,
        "the stale check lists and inspects the stack's containers",
    ),
    ("roles/compose_stack/library/stale_services.py", 'command: list[str] = module.params["compose_command"]'): (
        1,
        "the stale check lists and inspects the stack's containers",
    ),
    ("roles/compose_stack/library/stale_services.py", 'docker = module.get_bin_path(module.params["docker_command"]) or ""'): (
        1,
        "the stale check lists and inspects the stack's containers",
    ),
    ("roles/compose_stack/library/stale_services.py", "if not docker or not module.get_bin_path(wrapper):"): (
        1,
        "the stale check lists and inspects the stack's containers",
    ),
    (
        "roles/compose_stack/library/stale_services.py",
        'lines = run(module, [docker, "inspect", "--format", "{{ .Id }} {{ .State.StartedAt }}", *containers.values()]).splitlines()',
    ): (1, "the stale check lists and inspects the stack's containers"),
    (
        "connection.yml",
        f'argv: "{LAKE_CONTAINERS}"',
    ): (1, "reads the containers of the services that use the lake"),
    ("connection.yml", "argv: \"{{ [compose_stack_docker_command, 'update', '--restart', 'no'] + compose_stack_lake_containers.stdout_lines }}\""): (
        1,
        "sets the restart policy of those containers to no, so Docker never starts them on its own",
    ),
    (
        "connection.yml",
        "argv: \"{{ compose_stack_docker + ['stop'] + compose_stack_lake_services + compose_stack_orchestration_services + compose_stack_stream_services }}\"",
    ): (2, "stops the services that use the lake"),
    ("group_vars/all.yml", "sources: [orchestration, scripts, compose, spark, tests/fixtures/vitaldb, ansible/roles/secret_files/module_utils]"): (
        1,
        "names the Compose folder as a source of an image",
    ),
    ("roles/airbyte/tasks/group_command.yml", 'argv: ["{{ compose_stack_docker_command }}", rm, --force, "{{ airbyte_group_container }}"]'): (
        2,
        "removes the named temporary container of the group command",
    ),
    (
        "roles/airbyte/tasks/group_command.yml",
        GROUP_ONE_OFF,
    ): (1, "the group command's one-off (compose run), which waits for the lead's answer (START_LINES)"),
    (
        "roles/airbyte/tasks/group_command.yml",
        'argv: ["{{ compose_stack_docker_command }}", container, ls, --all, --quiet, --filter, "name=^/{{ airbyte_group_container }}$"]',
    ): (1, "lists the named temporary container of the group command"),
    (
        "roles/airbyte/tasks/group_command.yml",
        "{{ airbyte_group_left.rc | default('unknown') }}). Remove it with docker rm --force {{ airbyte_group_container }} on the host, then run the deploy",
    ): (1, "names the command that removes that container in a failure's text"),
    ("roles/compose_stack/library/aistor_bucket_ready.py", "def module_runner(module: AnsibleModule, compose: list[str], service: str) -> Runner:"): (
        1,
        "runs mc in the running AIStor container through the shared read command",
    ),
    (
        "roles/compose_stack/library/aistor_bucket_ready.py",
        'command = [*compose, "exec", "-T", service, "sh", "-c", SCRIPTS[call.kind], "mc", *call.arguments]',
    ): (1, "runs mc in the running AIStor container through the shared read command"),
    ("roles/compose_stack/library/aistor_bucket_ready.py", '"compose_command": {"type": "list", "elements": "str", "required": True},'): (
        1,
        "runs mc in the running AIStor container through the shared read command",
    ),
    (
        "roles/compose_stack/library/aistor_bucket_ready.py",
        'module_runner(module, list(params["compose_command"]), params["service"]), params["user"], params["bucket"], kept_password(stored, params["user"])',
    ): (1, "runs mc in the running AIStor container through the shared read command"),
    (
        "roles/compose_stack/library/aistor_project_user.py",
        "status, output, errors = module.run_command(command_line(compose, service, call), data=call.stdin, check_rc=False, binary_data=False, encoding=None)",
    ): (1, "runs mc in the running AIStor container through the shared read command"),
    ("roles/compose_stack/library/aistor_workload_users.py", "def command_line(compose: list[str], service: str, call: Call) -> list[str]:"): (
        1,
        "runs mc in the running AIStor container through the shared read command",
    ),
    (
        "roles/compose_stack/library/aistor_workload_users.py",
        'return [*compose, "exec", "-T", service, "sh", "-c", SCRIPTS[call.kind], "mc", *call.arguments]',
    ): (1, "runs mc in the running AIStor container through the shared read command"),
    ("roles/compose_stack/library/aistor_workload_users.py", "def module_runner(module: AnsibleModule, compose: list[str], service: str) -> Runner:"): (
        1,
        "runs mc in the running AIStor container through the shared read command",
    ),
    (
        "roles/compose_stack/library/aistor_workload_users.py",
        "status, output, _ = module.run_command(command_line(compose, service, call), data=call.stdin, check_rc=False, binary_data=False)",
    ): (1, "runs mc in the running AIStor container through the shared read command"),
    ("roles/compose_stack/library/aistor_workload_users.py", '"compose_command": {"type": "list", "elements": "str", "required": True},'): (
        1,
        "runs mc in the running AIStor container through the shared read command",
    ),
    ("roles/compose_stack/library/aistor_workload_users.py", 'module_runner(module, list(params["compose_command"]), params["service"]),'): (
        1,
        "runs mc in the running AIStor container through the shared read command",
    ),
    ("roles/compose_stack/tasks/aistor_bucket_ready.yml", 'compose_command: "{{ compose_stack_docker }}"'): (
        1,
        "hands the shared read command to the AIStor module",
    ),
    ("roles/compose_stack/tasks/aistor_workload_users.yml", 'compose_command: "{{ compose_stack_docker }}"'): (
        1,
        "hands the shared read command to the AIStor module",
    ),
    ("roles/compose_stack/tasks/pull_images.yml", "argv: \"{{ compose_stack_docker + ['--profile', '*', 'config', '--services'] }}\""): (
        1,
        "lists the services of every profile for the pull",
    ),
    (
        "roles/compose_stack/tasks/pull_images.yml",
        PULL_EVERY_PROFILE,
    ): (1, "pulls the pinned images of the listed services"),
}
# The lines that hold a start word and are listed with their reason, each by (file under ansible/, the line without its indent), once in its file: two that
# start nothing, and one start that waits for the lead's answer as the Python one-offs do (``PENDING`` of ``tests/fast/test_guarded_starts.py``).
START_LINES = {
    (
        "roles/secret_files/module_utils/k3s_status.py",
        'STAGES = ("start", "prepare", "rotate", "reencrypt_request", "reencrypt_active", "reencrypt_finished")',
    ): "the name of a stage of k3s's key rotation, not a command",
    (
        "roles/secret_files/module_utils/k3s_status.py",
        'ACCEPTED_STAGES = ("start", "reencrypt_finished")',
    ): "the name of a stage of k3s's key rotation, not a command",
    (
        "roles/airbyte/tasks/group_command.yml",
        GROUP_ONE_OFF,
    ): "the one-off (compose run, which has no create-only form) that runs the ingestion group's command; it starts no service",
}
# The cleared environment of the shared read command: only the program search path and Docker's own client settings pass, each only when it is set; no
# name that a Compose file reads, and not HOME. The start does not use it: the guard runs Compose with an empty environment.
CLEARED = (
    'exec env -i PATH="$PATH" ${DOCKER_HOST+"DOCKER_HOST=$DOCKER_HOST"} ${DOCKER_CONTEXT+"DOCKER_CONTEXT=$DOCKER_CONTEXT"}'
    ' ${DOCKER_CONFIG+"DOCKER_CONFIG=$DOCKER_CONFIG"} "$@"'
)
KEPT_NAMES = ("PATH", "DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG")
REQUIRED = re.compile(r"\$\{[A-Za-z_][A-Za-z0-9_]*:\?[^}]*\}")


def code_lines(relative: str, text: str) -> list[tuple[int, str]]:
    """The lines of a file that can run, each with its number: comment lines are passed over, in Python also comments and docstrings, and a template
    expression that spans lines is one line at its first line's number."""
    lines = text.splitlines()
    if relative.endswith(".py"):
        blank: set[int] = set()
        try:
            tree = ast.parse(text)
        except SyntaxError:
            tree = None
        for node in ast.walk(tree) if tree else []:
            body = getattr(node, "body", None)
            first = body[0] if isinstance(body, list) and body else None
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
                blank.update(range(first.lineno, (first.end_lineno or first.lineno) + 1))
        try:
            for token in tokenize.generate_tokens(io.StringIO(text).readline):
                if token.type == tokenize.COMMENT:
                    row, column = token.start
                    lines[row - 1] = lines[row - 1][:column]
        except tokenize.TokenError, SyntaxError:
            pass
        lines = ["" if number in blank else line for number, line in enumerate(lines, 1)]
    found: list[tuple[int, str]] = []
    index = 0
    while index < len(lines):
        number, line = index + 1, lines[index]
        while not relative.endswith(".py") and line.count("{{") > line.count("}}") and index + 1 < len(lines):
            index += 1
            line += " " + lines[index].strip()
        index += 1
        if not line.strip().startswith("#"):
            found.append((number, line))
    return found


def tokens(text: str) -> list[str]:
    """The words of a command as the shell splits them (a quoted value is one word), each word that holds a space split again (a script handed to a
    shell or to xargs), and the punctuation of YAML, Jinja and Python taken off both ends of each."""
    try:
        words = shlex.split(text, comments=False)
    except ValueError:
        words = text.split()
    found: list[str] = []
    for word in words:
        found += tokens(word) if any(space in word for space in " \t\n") and word != text else [word.strip(EDGE)]
    return [word for word in found if word]


def names_docker(text: str) -> bool:
    """Whether a text names Docker or Compose: a word whose base name is docker, docker-compose or compose, or a variable that holds the command."""
    return bool(COMMAND_WORD.search(text) or SHARED.search(text) or [word for word in tokens(text) if posixpath.basename(word) in PROGRAMS])


def start_problems(place: str, line: str) -> list[str]:
    problems: list[str] = []
    if DOCKER_MODULE.search(REGISTERED.sub("", line)):
        problems.append(f"{place}: a Docker module, which can start a service outside the start module")
    if START_OPTION.search(line) or QUOTED_START.search(line) or LISTED_START.match(line):
        problems.append(f"{place}: a start word or a start option outside the start module")
    return problems


class LineLoader(yaml.SafeLoader):
    """PyYAML's safe loader that keeps the line of each mapping under the key ``__line__``."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        mapping = super().construct_mapping(node, deep=deep)
        mapping["__line__"] = node.start_mark.line + 1
        return mapping


def commands(value: Any) -> list[str]:
    """The commands of a command module's value: an argv list as JSON, and each line of an argv template, a cmd, a shell text or a free-form text as YAML
    gives it."""
    if isinstance(value, dict):
        return commands(value.get("argv")) + commands(value.get("cmd", value.get("_raw_params")))
    if isinstance(value, list):
        return [json.dumps(value)]
    return [line.strip() for line in str(value).splitlines() if line.strip()] if value is not None else []


def task_commands(node: Any) -> list[tuple[int, str]]:
    """Every command of a command module in a YAML document, each with its task's line."""
    found: list[tuple[int, str]] = []
    if isinstance(node, list):
        for item in node:
            found += task_commands(item)
    elif isinstance(node, dict):
        for key, value in node.items():
            if isinstance(key, str) and key.rsplit(".", 1)[-1] in COMMAND_MODULES:
                plain = {name: item for name, item in value.items() if name != "__line__"} if isinstance(value, dict) else value
                found += [(node.get("__line__", 0), command) for command in commands(plain)]
            found += task_commands(value)
    return found


def all_commands(document: Any) -> list[str]:
    return [command for _, command in task_commands(document)]


def command_problems(relative: str, document: Any) -> list[str]:
    """Every command of a task in a YAML document that names Docker or Compose and is not one of ``ALLOWED_COMMANDS``, by its task's line."""
    return [
        f"ansible/{relative}:{line}: a Docker or Compose command that is not one of the listed read forms"
        for line, command in task_commands(document)
        if names_docker(command) and (relative, command) not in ALLOWED_COMMANDS
    ]


def search_problems(root: Path) -> list[str]:
    """Every problem of the search in the ``ansible`` folder ``root``, by file and line, in order: each line that names Docker or Compose must be an
    allowed line within its count, each command of a YAML task that names them must be an allowed command, and no line may hold a start word or option."""
    problems: list[str] = []
    for path in sorted(item for item in root.rglob("*") if item.is_file() and "__pycache__" not in item.parts):
        relative = path.relative_to(root).as_posix()
        if relative == MODULE:
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            problems.append(f"ansible/{relative}:0: a file that the search cannot read as text")
            continue
        seen: dict[str, int] = {}
        listed: set[str] = set()
        for number, line in code_lines(relative, text):
            place = f"ansible/{relative}:{number}"
            if (relative, line.strip()) not in START_LINES or line.strip() in listed:
                problems += start_problems(place, line)
            listed.add(line.strip())
            if names_docker(line):
                seen[line.strip()] = seen.get(line.strip(), 0) + 1
                allowed = ALLOWED.get((relative, line.strip()), (0, ""))[0]
                if seen[line.strip()] > allowed:
                    problems.append(f"{place}: a line that names Docker or Compose and is not one of the listed lines")
        if relative.endswith((".yml", ".yaml")):
            try:
                documents = list(yaml.load_all(text, Loader=LineLoader))
            except yaml.YAMLError:
                documents = []
            for document in documents:
                problems += command_problems(relative, document)
    return problems


def snapshot_ansible() -> Path:
    return snapshot() / "ansible"


class StartSearchTest(unittest.TestCase):
    def test_no_file_under_ansible_starts_a_service_outside_the_start_module(self) -> None:
        problems = search_problems(snapshot_ansible())
        if problems:
            raise AssertionError("\n".join(problems))

    def test_the_start_module_is_there_and_the_start_runs_it(self) -> None:
        root = snapshot_ansible()
        self.assertTrue((root / MODULE).is_file(), "the start module is missing")
        start = (root / "roles" / "compose_stack" / "tasks" / "start.yml").read_text()
        self.assertEqual(2, start.count("compose_start:"), "the start does not start and recreate through the module, each rendering in its own call")

    def test_each_allowed_line_is_still_there(self) -> None:
        root = snapshot_ansible()
        missing = [key for key in (*ALLOWED, *START_LINES) if key[1] not in {line.strip() for _, line in code_lines(key[0], (root / key[0]).read_text())}]
        self.assertEqual([], missing, "an allowed line that is gone stays in the list")
        found = set()
        for relative in {key[0] for key in ALLOWED_COMMANDS}:
            found |= {(relative, command) for document in yaml.load_all((root / relative).read_text(), Loader=LineLoader) for command in all_commands(document)}
        self.assertEqual([], [key for key in ALLOWED_COMMANDS if key not in found], "an allowed command that is gone stays in the list")


class StartPlantTest(unittest.TestCase):
    """Each form plants one file or line in a copy of the snapshot's ``ansible`` folder and must fail by that file and line."""

    def plant(self, files: dict[str, str]) -> list[str]:
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch) / "ansible"
            for relative, text in files.items():
                (root / relative).parent.mkdir(parents=True, exist_ok=True)
                (root / relative).write_text(text)
            return search_problems(root)

    def assertFails(self, files: dict[str, str], place: str) -> None:
        problems = self.plant(files)
        self.assertTrue(any(problem.startswith(f"ansible/{place}:") for problem in problems), f"no failure at {place}: {problems}")

    def test_each_reviewer_form_of_a_start_fails_by_its_line(self) -> None:
        for label, line in (
            ("argv", "    argv: [docker, compose, up, --detach, alpha]"),
            ("sh -ec", "    argv: [sh, -ec, 'docker compose up -d alpha']"),
            ("forwarded arguments", "    argv: [sh, -c, 'exec \"$@\"', wrapper, docker, compose, up, -d, alpha]"),
            ("xargs", "    argv: [sh, -ec, 'docker compose version; printf %s\\\\n alpha | xargs docker compose up -d']"),
            ("shared command", "    argv: \"{{ compose_stack_docker + ['up', '--detach'] }}\""),
            ("shared command with an option", "    argv: \"{{ compose_stack_docker + ['--env-file', 'extra.env', 'up'] }}\""),
            ("docker run", "    cmd: docker run --rm example.invalid/alpha:1"),
            ("docker container start", "    cmd: docker container start alpha"),
            ("a variable verb", '    argv: "{{ compose_stack_docker + [compose_verb] }}"'),
            ("an absolute docker path", "    cmd: /usr/bin/docker container start alpha"),
            ("an absolute docker-compose plugin", "    cmd: /usr/libexec/docker/cli-plugins/docker-compose up -d alpha"),
            ("a relative docker path with global options", "    argv: [./bin/docker, --host, unix:///synthetic.sock, start, alpha]"),
            ("a docker path in an expression", '    cmd: "{{ docker_folder }}/docker run --rm example.invalid/alpha:1"'),
            ("a docker-compose path with global options", "    cmd: /opt/bin/docker-compose --project-name x --file c.yml up -d"),
            ("an absolute docker path with a log level", "    cmd: /opt/synthetic/bin/docker --log-level debug container start alpha"),
            ("a relative docker-compose with its folder", "    cmd: ./bin/docker-compose --project-directory /synthetic up -d"),
            ("a quoted option value that holds a read word", "    cmd: /opt/synthetic/bin/docker --config 'fixture inspect' container start alpha"),
            ("a quoted folder that holds config", "    cmd: ./bin/docker-compose --project-directory 'fixture config' up -d"),
            ("a quoted folder after docker compose", "    cmd: /opt/synthetic/bin/docker compose --project-directory 'fixture config' up -d"),
            ("a docker path with a space", "    cmd: \"'/opt/synthetic dir/docker' --config 'x ps' start alpha\""),
        ):
            with self.subTest(label):
                self.assertFails({"roles/x/tasks/main.yml": f"- name: Synthetic\n  ansible.builtin.command:\n{line}\n"}, "roles/x/tasks/main.yml:3")

    def test_a_start_across_lines_of_a_list_or_an_expression_fails(self) -> None:
        listed = "- ansible.builtin.command:\n    argv:\n      - docker\n      - compose\n      - up\n"
        self.assertFails({"roles/x/tasks/main.yml": listed}, "roles/x/tasks/main.yml:5")
        folded = "- ansible.builtin.command:\n    argv: >-\n      {{ compose_stack_docker\n      + ['up'] }}\n"
        self.assertFails({"roles/x/tasks/main.yml": folded}, "roles/x/tasks/main.yml:3")

    def test_a_quoted_option_value_never_counts_as_the_command_s_verb(self) -> None:
        """The reviewer's form: the read word stands inside a quoted option value, so a search that skips one word per option reads it as the verb. The
        whole command must be one of the listed read forms, whatever words it holds."""
        listed = "- ansible.builtin.command:\n    argv:\n      - /opt/synthetic/docker\n      - --config\n      - fixture inspect\n"
        listed += "      - container\n      - unpause\n"
        self.assertFails({"roles/x/tasks/main.yml": listed}, "roles/x/tasks/main.yml:1")
        self.assertFails({"roles/x/tasks/main.yml": listed}, "roles/x/tasks/main.yml:3")

    def test_an_allowed_line_beyond_its_count_or_an_allowed_read_with_more_words_fails(self) -> None:
        line = "    argv: \"{{ compose_stack_docker + ['ps', '--all', '--quiet'] }}\"\n"
        task = f"- ansible.builtin.command:\n{line}"
        self.assertEqual([], self.plant({"roles/compose_stack/tasks/start.yml": task * 2}))
        self.assertFails({"roles/compose_stack/tasks/start.yml": task * 3}, "roles/compose_stack/tasks/start.yml:6")
        longer = "- ansible.builtin.command:\n    argv: \"{{ compose_stack_docker + ['ps', '--all', '--quiet'] + extra }}\"\n"
        self.assertFails({"roles/compose_stack/tasks/start.yml": longer}, "roles/compose_stack/tasks/start.yml:1")

    def test_a_start_in_any_file_of_any_name_fails(self) -> None:
        for relative in ("review_play", "roles/x/tasks/review_nested/followups", "roles/x/templates/start.sh.j2", "roles/x/files/start.sh", "playbook.yaml"):
            with self.subTest(relative):
                self.assertFails({relative: "docker compose up -d alpha\n"}, f"{relative}:1")

    def test_a_docker_module_fails_whatever_its_state(self) -> None:
        for state in ("present", "absent", "stopped"):
            with self.subTest(state):
                task = f"- community.docker.docker_compose_v2:\n    project_src: /opt/synthetic\n    state: {state}\n"
                self.assertFails({"roles/x/tasks/main.yml": task}, "roles/x/tasks/main.yml:1")

    def test_a_docker_module_in_a_compact_or_flow_action_fails(self) -> None:
        """The round 30 reviewer's forms: a local_action or an action that names the module with its arguments on the same line, or in a flow mapping."""
        for label, line in (
            ("compact local_action", "  local_action: docker_compose_v2 project_src=/synthetic/project state=present"),
            ("compact action", "  action: docker_container name=alpha image=example.invalid/alpha:1 state=started"),
            ("flow-style module action", "  action: {module: docker_compose_v2, project_src: /synthetic/project, state: present}"),
        ):
            with self.subTest(label):
                self.assertFails({"roles/x/tasks/main.yml": f"- name: Synthetic\n{line}\n"}, "roles/x/tasks/main.yml:2")

    def test_a_project_module_that_starts_with_the_handed_command_fails(self) -> None:
        code = 'def start(command):\n    return [*command, "up", "--detach"]\n'
        self.assertFails({"roles/compose_stack/library/stale_services.py": code}, "roles/compose_stack/library/stale_services.py:2")

    def test_an_unknown_use_of_docker_or_compose_fails_closed(self) -> None:
        for line in (
            "    cmd: docker compose --project-name x frobnicate",
            "    cmd: docker system prune -f",
            "    argv: [docker, \\",
            '    argv: "{{ compose_stack_docker }}"',
        ):
            with self.subTest(line):
                self.assertFails({"roles/x/tasks/main.yml": f"- ansible.builtin.command:\n{line}\n"}, "roles/x/tasks/main.yml:2")

    def test_comments_docstrings_and_a_listed_read_in_its_own_file_pass(self) -> None:
        tasks = "# docker compose up in a comment\n- ansible.builtin.command:\n"
        tasks += '    argv: [docker, compose, --project-name, "{{ compose_stack_project }}", version, --short]\n'
        module = '"""Runs docker compose up nowhere."""\n\n\ndef read():\n    return 1  # docker compose up\n'
        self.assertEqual([], self.plant({"roles/docker/tasks/main.yml": tasks, "roles/x/library/reader.py": module}))
        self.assertFails({"roles/x/tasks/main.yml": tasks}, "roles/x/tasks/main.yml:3")

    def test_the_start_module_s_own_file_alone_is_exempt(self) -> None:
        code = 'ARGUMENTS = ["up", "--detach", "--force-recreate"]\n'
        self.assertEqual([], self.plant({MODULE: code}))
        self.assertFails({"roles/compose_stack/library/compose_start_copy.py": code}, "roles/compose_stack/library/compose_start_copy.py:1")

    def test_a_listed_start_line_passes_once_in_its_own_file_and_fails_twice_changed_or_in_another_file(self) -> None:
        relative, line = next(key for key in START_LINES if key[0].endswith("k3s_status.py"))
        self.assertEqual([], self.plant({relative: f"{line}\n"}))
        self.assertFails({relative: f"{line}\n{line}\n"}, f"{relative}:2")
        self.assertFails({relative: f"{line} + ('up',)\n"}, f"{relative}:1")
        self.assertFails({"roles/x/library/other.py": f"{line}\n"}, "roles/x/library/other.py:1")

    def test_a_failure_names_the_place_and_never_the_text_of_the_line(self) -> None:
        problems = self.plant({"roles/x/tasks/main.yml": "- ansible.builtin.command:\n    cmd: docker compose up synthetic-value-91d2\n"})
        self.assertTrue(problems)
        self.assertFalse([problem for problem in problems if "synthetic-value-91d2" in problem])


def group_variable(name: str) -> Any:
    content: Any = yaml_documents("ansible/group_vars/all.yml", (snapshot_ansible() / "group_vars" / "all.yml").read_bytes())[0]
    return content[name]


def role_tasks(name: str) -> list[dict[str, Any]]:
    relative = f"ansible/roles/compose_stack/tasks/{name}"
    found: Any = yaml_documents(relative, (snapshot() / relative).read_bytes())[0]
    return list(found)


def module_task(tasks: list[dict[str, Any]], step: str) -> dict[str, Any]:
    """The one task that calls the start module with ``step`` among ``tasks`` and their blocks."""
    found: list[dict[str, Any]] = []
    for task in tasks:
        found += [task] if isinstance(task.get("compose_start"), dict) and task["compose_start"].get("step") == step else []
        for section in ("block", "rescue", "always"):
            found += [module_task([inner], step) for inner in task.get(section) or [] if json.dumps(inner).count('"step": "' + step + '"')]
    (task,) = found
    return task


class ComposeCommandTest(unittest.TestCase):
    """Every Compose call runs under a cleared environment, so only the deploy's settings files give a project variable, and Compose decides."""

    def test_the_compose_command_clears_the_environment_and_reads_only_the_deploy_s_settings_files(self) -> None:
        self.assertEqual(["sh", "-c", CLEARED, "compose_stack"], group_variable("compose_stack_clean_environment"))
        self.assertEqual(
            "{{ compose_stack_clean_environment + compose_stack_command + ['--project-name', compose_stack_project] }}", group_variable("compose_stack_docker")
        )
        command = group_variable("compose_stack_command")
        self.assertFalse([word for word in command if str(word).startswith("--env-file=")], "a settings file given in the joined form")
        env_files = [command[index + 1] for index, word in enumerate(command) if word == "--env-file"]
        self.assertEqual(
            ["{{ compose_stack_compose_directory }}/limits.env", "{{ compose_stack_compose_directory }}/host.env", "{{ compose_stack_profiles_file }}"],
            env_files,
            "another settings source",
        )

    def test_each_start_and_recreate_renders_in_its_own_call_and_names_the_daemon_by_a_flag(self) -> None:
        """No step renders alone: the start and the recreate each render the project, check it and start from those bytes. The module builds its own
        Compose command from the Compose folder and runs it with an empty environment, so it takes no command or environment from the play; the daemon is
        a flag (lead rule S4(3))."""
        tasks = role_tasks("start.yml")
        self.assertNotIn('"step": "render"', json.dumps(tasks), "a render of its own, whose file a later start could read")
        self.assertEqual("{{ docker_endpoint_environment.DOCKER_HOST }}", group_variable("compose_stack_docker_host"))
        for step in ("start", "recreate"):
            with self.subTest(step):
                arguments = module_task(tasks, step)["compose_start"]
                self.assertFalse({"compose_command", "clean_environment"} & set(arguments), "the play hands the module a command or an environment")
                self.assertEqual("{{ compose_stack_docker_host }}", arguments["docker_host"])
                self.assertEqual("{{ compose_stack_limits_text }}", arguments["limits_text"], "limits.env compared with another text")
                self.assertEqual("{{ compose_stack_resolved_file }}", arguments["resolved_file"])

    def test_every_task_of_the_two_modules_hides_its_arguments_from_the_log(self) -> None:
        """Ansible's controller hands each module its task's no_log (false by default), and a module that is told false logs every argument, each of
        which can hold a path; the tasks set no_log as well as the modules."""
        tasks = role_tasks("start.yml")
        for step in ("start", "recreate"):
            with self.subTest(step):
                self.assertIs(True, module_task(tasks, step).get("no_log"))
        (stale,) = [task for task in tasks if "stale_services" in task]
        self.assertIs(True, stale.get("no_log"))

    def test_no_compose_file_reads_a_name_that_the_cleared_environment_keeps(self) -> None:
        written = json.dumps(compose_model(snapshot(), interpolate=False))
        for name in KEPT_NAMES:
            with self.subTest(name):
                self.assertNotRegex(written, r"\$\{?" + name + r"\b", f"a Compose file reads {name}, which the cleared environment passes on")

    def test_the_cleared_environment_passes_no_home_and_host_env_holds_plain_values(self) -> None:
        """HOME is not passed, and the host.env that the deploy writes holds no ``$`` or quote of its own (the render refuses one at run time too)."""
        self.assertNotIn("HOME", CLEARED)
        self.assertEqual(set(KEPT_NAMES), set(re.findall(r'([A-Z_]+)="\$', CLEARED)) | set(re.findall(r"\$\{([A-Z_]+)\+", CLEARED)))
        written = next(task for task in role_tasks("render_environment.yml") if str(task.get("ansible.builtin.copy", {}).get("dest", "")).endswith("/host.env"))
        content = re.sub(r"\{\{.*?\}\}", "", str(written["ansible.builtin.copy"]["content"]), flags=re.DOTALL)
        self.assertFalse(set(content) & set("$'\"`\\"), "host.env holds a $, a quote or a backslash of its own")

    def test_every_setting_that_a_secret_file_s_path_reads_is_required(self) -> None:
        """``${NAME:?message}`` only: Compose refuses a missing or empty setting, so no fallback or default can choose the file."""
        secrets = compose_model(snapshot(), interpolate=False).get("secrets") or {}
        self.assertTrue(secrets, "Compose's model holds no secret")
        for name, secret in sorted(secrets.items()):
            with self.subTest(name):
                path = str(secret.get("file", "")).replace("$$", "")
                self.assertNotIn("$", REQUIRED.sub("", path), f"{name}: a secret whose path reads a setting in another form than ${{NAME:?message}}")


def env_files_constant() -> tuple[str, ...]:
    """The guard's ``ENV_FILES``, read from its source in the snapshot."""
    tree = ast.parse((snapshot() / GUARD).read_text())
    for node in tree.body:
        if isinstance(node, ast.Assign) and [target.id for target in node.targets if isinstance(target, ast.Name)] == ["ENV_FILES"]:
            value = ast.literal_eval(node.value)
            return tuple(value)
    raise AssertionError("the start module holds no ENV_FILES list")


def include_targets(compose: Path, relative: str = "compose.yml") -> list[str]:
    """The Compose files of the project: the root file and each file that it or an included file includes, relative to the Compose folder."""
    document: Any = yaml_documents(f"compose/{relative}", (compose / relative).read_bytes())[0]
    found = [relative]
    for entry in document.get("include") or []:
        paths = [entry] if isinstance(entry, str) else entry.get("path") if isinstance(entry, dict) else None
        for path in [paths] if isinstance(paths, str) else paths or []:
            found += include_targets(compose, posixpath.normpath(posixpath.join(posixpath.dirname(relative), path)))
    return found


class SettingsSourceTest(unittest.TestCase):
    """The env files and owners that the guard accepts are the deploy's, and limits.env is only the render of the limits file."""

    def test_the_listed_env_files_are_the_files_that_the_deploy_writes_and_every_tracked_env_file_is_listed(self) -> None:
        """The guard's one list of the env files whose lines a created container's environment may hold (``ENV_FILES``): each is a file that a task
        of the role writes in the Compose folder, and every env_file of the tracked Compose files names one of them."""
        listed = env_files_constant()
        self.assertEqual({"host.env", "limits.env", "caddy/host.env", "heavy.env"}, set(listed))
        tasks_folder = snapshot_ansible() / "roles" / "compose_stack" / "tasks"
        written = set()
        for path in sorted(tasks_folder.glob("*.yml")):
            for task in role_tasks(path.name):
                destination = str((task.get("ansible.builtin.copy") or {}).get("dest", ""))
                prefix = "{{ compose_stack_compose_directory }}/"
                written |= {destination[len(prefix) :]} if destination.startswith(prefix) else set()
        self.assertFalse(set(listed) - written, "a listed env file that no task of the role writes")
        compose = snapshot() / "compose"
        named = []
        for relative in include_targets(compose):
            document: Any = yaml_documents(f"compose/{relative}", (compose / relative).read_bytes())[0]
            for service in (document.get("services") or {}).values():
                entries = service.get("env_file") or []
                for entry in [entries] if isinstance(entries, str) else entries:
                    source = entry if isinstance(entry, str) else entry["path"]
                    named.append(posixpath.normpath(posixpath.join(posixpath.dirname(relative), source)))
        self.assertTrue(named, "no tracked service reads an env_file")
        self.assertFalse(set(named) - set(listed), "a tracked service reads an env_file that the list does not hold")

    def test_the_guard_s_owners_of_secret_files_equal_the_play_s(self) -> None:
        """The group command starts services with the guard's own owners of the secret files, since it runs outside the play; they must equal the
        play's, which the start module hands the guard."""
        guard = load_guard()
        users = {name: "{{ grafana_user }}" for name in guard.SECRET_USERS}
        self.assertEqual(users, group_variable("compose_stack_secret_users"))
        self.assertEqual(guard.SECRET_USERS["grafana"], group_variable("grafana_user"))
        self.assertEqual(guard.ROOT_OWNER, group_variable("secret_files_root_owner"))
        self.assertEqual("{{ secret_files_root_owner }}", group_variable("compose_stack_start_root_owner"), "the deploy's start checks the role's own owner")

    def test_limits_env_can_set_only_memory_limit_names_and_no_secret_path_reads_one(self) -> None:
        from scripts.stack import limits

        rendered = limits.render_environment(limits.parse_limits((snapshot() / "compose" / "limits.yml").read_text()))
        self.assertTrue(rendered)
        for line in rendered.splitlines():
            self.assertRegex(line, r"^MEM_LIMIT_[A-Z0-9_]+=[0-9]+m$")
        self.assertRegex(limits.variable_name("any_service9"), r"^MEM_LIMIT_[A-Z0-9_]+$")
        secrets = compose_model(snapshot(), interpolate=False).get("secrets") or {}
        self.assertFalse([name for name, secret in secrets.items() if "MEM_LIMIT_" in str(secret.get("file"))], "a secret path reads a limit")

    def test_the_render_of_limits_env_is_shared_by_its_writer_and_the_start(self) -> None:
        for name in ("render_environment.yml", "start.yml"):
            with self.subTest(name):
                tasks = role_tasks(name)
                self.assertTrue([task for task in tasks if task.get("ansible.builtin.include_tasks") == "render_limits.yml"], "no include of the shared render")
                self.assertNotIn("scripts.stack.limits", json.dumps(tasks), "a render of its own")
        written = next(
            task for task in role_tasks("render_environment.yml") if str(task.get("ansible.builtin.copy", {}).get("dest", "")).endswith("/limits.env")
        )
        self.assertEqual("{{ compose_stack_limits_text }}", written["ansible.builtin.copy"]["content"])


def load_source(path: Path, name: str) -> Any:
    """The Python file at ``path`` of the snapshot, loaded under ``name``."""
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(name)
    module = importlib.util.module_from_spec(spec)
    # No bytecode beside the snapshot's source: the other scans of the shared snapshot read every file in it. A dataclass finds its module by name
    # while the module loads; only that one name is taken back, so the modules that it imports stay loaded.
    sys.modules[name] = module
    try:
        with mock.patch.object(sys, "dont_write_bytecode", True):
            spec.loader.exec_module(module)
    finally:
        sys.modules.pop(name, None)
    return module


@functools.cache
def ansible_scratch() -> dict[str, str]:
    """The settings that point Ansible's home and local temporary folder at a scratch folder of this process (removed at its exit), never one in the
    home folder, which a test must not write and which a sandbox or a folder of another owner can refuse."""
    scratch = tempfile.mkdtemp(prefix="start_guard_ansible_")
    atexit.register(shutil.rmtree, scratch, True)
    return {"ANSIBLE_HOME": scratch, "ANSIBLE_LOCAL_TEMP": scratch}


@functools.cache
def ansible_basic() -> Any:
    """Ansible's module support, as the modules import it, loaded by name here (it ships no type information) so that importing this file loads no
    Ansible. Ansible reads its settings when it is first imported and again when a module decodes its arguments, and another test module of the same
    run may import it first, so every use here runs with ``ansible_scratch``."""
    with mock.patch.dict(os.environ, ansible_scratch()):
        return importlib.import_module("ansible.module_utils.basic")


def load_guard() -> Any:
    """The shared guard of the snapshot, loaded under a name of its own."""
    return load_source(snapshot() / GUARD, "snapshot_compose_guard")


def load_library(name: str) -> Any:
    """A project module of the compose_stack role, loaded from the snapshot under a name of its own, with the snapshot's guard as the module_utils
    file that ansible.cfg hands it."""
    ansible_basic()
    sys.modules["ansible.module_utils.compose_guard"] = load_guard()
    try:
        return load_source(snapshot_ansible() / "roles" / "compose_stack" / "library" / f"{name}.py", f"snapshot_{name}")
    finally:
        sys.modules.pop("ansible.module_utils.compose_guard", None)


class HostSettingsTest(unittest.TestCase):
    """host.env holds plain NAME=value lines of printable ASCII that end with a line feed alone; any other byte refuses the start before Compose runs."""

    def test_a_line_with_a_control_or_non_ascii_byte_refuses_and_a_plain_file_passes(self) -> None:
        guard = load_guard()
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "host.env"
            path.write_bytes(b"SYNTHETIC_DIR=/run/synthetic\nOTHER=a-b_c.d:e/f@g\n\n")
            self.assertEqual({"SYNTHETIC_DIR": "/run/synthetic", "OTHER": "a-b_c.d:e/f@g"}, guard.host_settings(path))
            for value in (b"a\rb", b"a\x00b", b"a\x1bb", b"a\tb", b"a b", b"a`b", b"a$b", b'a"b', b"a'b", b"a\\b", b"a\xc2\x85b", b"a\xe2\x80\xa8b", b"a\x7fb"):
                with self.subTest(value):
                    path.write_bytes(b"SYNTHETIC_DIR=" + value + b"\n")
                    with self.assertRaises(guard.Refusal) as caught:
                        guard.host_settings(path)
                    self.assertEqual(str(guard.refusal("settings")), str(caught.exception))
            for line in (b"SYNTHETIC_DIR=/a\r\n", b"export SYNTHETIC_DIR=/a\n", b"SYNTHETIC_DIR\n", b"# SYNTHETIC\n", b"1SYNTHETIC=/a\n"):
                with self.subTest(line):
                    path.write_bytes(line)
                    with self.assertRaises(guard.Refusal):
                        guard.host_settings(path)


class ModuleOutputTest(unittest.TestCase):
    """The start module and the stale check write nothing to the system log and name no path in a result, whatever the task's no_log: their arguments
    hold the Compose folder, the resolved file and the docker program, and a message or a log line that holds one shows the host's layout. Ansible's
    controller hands every module ``_ansible_no_log`` (false unless the task sets no_log), which overrides the module's own no_log, so every case here
    runs with it false."""

    FOLDER = "/synthetic-start-folder-5c1e"

    def run_main(self, name: str, arguments: dict[str, Any], guard: dict[str, Any] | None = None, **patched: Any) -> tuple[dict[str, Any], list[str]]:
        library = load_library(name)
        # The guard module's own names, which the start module's start function reads.
        shared = getattr(library, "start", library.main).__globals__
        basic = ansible_basic()
        logged: list[str] = []
        output = io.StringIO()
        controller = {"_ansible_inject_invocation": True, "_ansible_no_log": False}
        with (
            mock.patch.dict(os.environ, ansible_scratch()),
            # Ansible adds every argument to a result when its INJECT_INVOCATION setting is on, the reviewer's form.
            mock.patch.object(basic, "_ANSIBLE_ARGS", json.dumps({"ANSIBLE_MODULE_ARGS": arguments | controller}).encode()),
            mock.patch.object(basic, "_ANSIBLE_PROFILE", "legacy"),
            mock.patch.object(basic._logging, "log_to_system", lambda message, **_: logged.append(message)),
            contextlib.redirect_stdout(output),
            mock.patch.multiple(library, **patched) if patched else contextlib.nullcontext(),
            mock.patch.dict(shared, guard) if guard else contextlib.nullcontext(),
            self.assertRaises(SystemExit),
        ):
            library.main()
        result = json.loads(output.getvalue())
        # Ansible's own channel that hands the hidden arguments to the controller, which masks them in everything it shows and drops this key.
        result.pop("_ansible_new_secrets", None)
        return result, logged

    def start_arguments(self, folder: str, **changed: str) -> dict[str, Any]:
        return {
            "step": "start",
            "compose_directory": folder,
            "resolved_file": f"{folder}/resolved.json",
            "docker_command": "/bin/sh",
            "docker_host": "unix:///var/run/docker.sock",
            "owner": "0",
            "group": "0",
            "limits_text": "",
            "project": "synthetic",
        } | changed

    def assert_quiet(self, result: dict[str, Any], logged: list[str], folder: str) -> None:
        self.assertTrue(result.get("failed"), "the module did not refuse")
        self.assertNotIn(folder, json.dumps(result), "the result names a path")
        self.assertEqual([], logged, "the module wrote to the system log")

    def test_a_refusal_of_either_module_names_no_path_in_its_result_or_the_system_log(self) -> None:
        stale = {"compose_command": ["docker", "compose"], "docker_command": "docker", "resolved_file": f"{self.FOLDER}/resolved.json"}
        for case, name, arguments in (
            ("missing folder", "compose_start", self.start_arguments(self.FOLDER)),
            ("missing docker program", "compose_start", self.start_arguments(self.FOLDER, docker_command="synthetic-missing-docker-5c1e")),
            ("stale check, missing resolved file", "stale_services", stale | {"docker_command": "/bin/sh", "compose_command": ["/bin/sh"]}),
            ("stale check, missing docker program", "stale_services", stale | {"docker_command": "synthetic-missing-docker-5c1e"}),
        ):
            with self.subTest(case):
                result, logged = self.run_main(name, arguments)
                self.assert_quiet(result, logged, self.FOLDER)

    def test_a_failed_lookup_of_the_resolved_file_s_group_refuses_with_no_path_and_no_log(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:

            def checked(run: Any, request: Any, save: Any) -> list[str]:
                del run, request
                save("{}")
                return []

            result, logged = self.run_main("compose_start", self.start_arguments(scratch, group="synthetic-missing-group-5c1e"), start=checked)
            self.assertFalse((Path(scratch) / "resolved.json").exists(), "a resolved file with no owner")
        self.assert_quiet(result, logged, scratch)
        self.assertIn("could not be written or given its owner", result["msg"])

    def test_a_host_python_with_no_yaml_reader_refuses_before_any_compose_call(self) -> None:
        basic = ansible_basic()
        with tempfile.TemporaryDirectory() as scratch:
            (Path(scratch) / "host.env").write_text("SYNTHETIC=1\n")
            (Path(scratch) / "limits.env").write_text("")
            with mock.patch.object(basic.AnsibleModule, "run_command") as compose:
                result, _ = self.run_main("compose_start", self.start_arguments(scratch), guard={"HAS_YAML": False})
        self.assertTrue(result.get("failed"))
        self.assertIn("no YAML reader (PyYAML)", result["msg"])
        self.assertEqual([], compose.call_args_list, "a Compose call ran before the check that the guard can read the Compose files")


if __name__ == "__main__":
    unittest.main()

"""How the stack role starts the stack and pulls the images the project pushed, through the real ``ansible-playbook`` and a stand-in ``docker``.

The stand-in is a small script that logs each call and answers like Docker for the calls the role makes, so the cases prove the order and the form of the
commands and that the registry token reaches Docker through standard input only. Real containers and a real pull are the acceptance test's job.
"""

from __future__ import annotations

import base64
import contextlib
import functools
import grp
import json
import os
import pwd
import re
import signal
import stat
import subprocess
import tempfile
import threading
import time
import unittest
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from scripts import results
from scripts.project_config import ROOT
from scripts.stack.limits import load_limits, parse_limits, render_environment
from scripts.stack.yaml_text import load_yaml
from tests.fast.test_vm_target_switches import track
from tests.slow.ansible_support import ROLES, failed_command, load_variable, run_playbook, staged_ansible, staged_repository
from tests.slow.openbao_stand_in import Role, StandIn

ROLE = ROLES / "compose_stack"
# The start module's Compose call: the resolved file on standard input, no settings file, the case's project.
DAEMON = "unix:///var/run/docker.sock"
# The start's Compose call as the shared guard makes it (scripts/stack/guard/compose_guard.py): the daemon by --host, the resolved model on standard input
# and -- before the service names.
UP = f"--host {DAEMON} compose --project-directory @DIR@ --file - --env-file /dev/null --project-name sample up --no-start"
START = f"--host {DAEMON} compose --project-directory @DIR@ --file - --env-file /dev/null --project-name sample start --wait --wait-timeout 30"
ENGINE = staged_ansible().parent / "tests" / "slow" / "engine_stand_in.py"
DEFAULT_SERVICES = ("postgres", "nessie", "dagster_code_location", "dagster_daemon", "dagster_webserver", "spark_stream")
CHANGED_NONE = re.compile(r"changed=0\s")
SOURCE_PATH = r"[A-Za-z0-9_][A-Za-z0-9_.-]*(/[A-Za-z0-9_][A-Za-z0-9_.-]*)*"

STAND_IN = r"""#!/bin/sh
here="$(dirname "$0")"
FILTER='import json, sys
model = json.load(open(sys.argv[1]))
words = sys.argv[2:]
named = [word for word in words[words.index("json") + 1 :] if not word.startswith("-")] if "json" in words and "config" in words else []
if named:
    model["services"] = {name: body for name, body in model.get("services", {}).items() if name in named}
print(json.dumps(model))'
printf '%s\n' "$*" >> "$here/calls.log"
# The guard's create, reads, start and removal go to the stand-in engine (tests/slow/engine_stand_in.py). A create marks the containers as started
# now (the start times that the stale check reads); a create that recreates marks the start that follows, which fails while fail_recreate exists.
case " $* " in
  *"-guardtrial "*) exec '@PYTHON@' -I '@ENGINE@' "$here" "$@" ;;
  *" up --no-start "*)
    touch "$here/started"
    case " $* " in *" --force-recreate "*)
      touch "$here/recreating"
      sed -i.bak 's/ .*$/ 2099-01-01T00:00:00Z/' "$here/inspect.txt"; rm -f "$here/inspect.txt.bak" ;; *)
      if [ -f "$here/up_recreates" ]; then
        while read -r name; do sed -i.bak "s/^id_$name .*$/id_$name 2099-01-01T00:00:00Z/" "$here/inspect.txt"; done < "$here/up_recreates"
        rm -f "$here/inspect.txt.bak"
      fi ;;
    esac
    exec '@PYTHON@' -I '@ENGINE@' "$here" "$@" ;;
  *" compose "*" start "*)
    if [ -f "$here/recreating" ]; then rm -f "$here/recreating"; [ -f "$here/fail_recreate" ] && { echo "unhealthy" >&2; exit 1; }; fi
    exec '@PYTHON@' -I '@ENGINE@' "$here" "$@" ;;
  *" ps --all --no-trunc --quiet "*|*" inspect --type container "*|*" image inspect "*|*" volume inspect "*|*" rm --force "*)
    exec '@PYTHON@' -I '@ENGINE@' "$here" "$@" ;;
  *" network ls "*|*" volume ls "*|*" network rm "*|*" volume rm "*)
    exec '@PYTHON@' -I '@ENGINE@' "$here" "$@" ;;
esac
store="${DOCKER_CONFIG:-$here/default_config}"
printf '%s|%s\n' "${DOCKER_CONFIG-unset}" "$(ls -ld "${DOCKER_CONFIG:-/nonexistent}" 2>/dev/null | cut -c1-10)" >> "$here/config.log"
printf '%s: %s\n' "$1" "$(env | cut -d= -f1 | grep -E '^(IMAGE_|DOCKER_AUTH_CONFIG$)' | sort | tr '\n' ' ')" >> "$here/names.log"
env >> "$here/env.log"
# The admission check that the deploy runs inside the code location: the real module over the tracked limits, with the memory figure and the running services of
# the case. Its only docker call, the listing of the running services, comes back to this stand-in.
# Containers carry the label of the deploy's project, so a listing of another project finds none. Compose sets COMPOSE_PROJECT_NAME to the effective project for
# its interpolation (compose-go, loader.projectName), so the check inside the code location knows the project only when the service passes that value on.
case " $* " in
  *" ps --filter label=com.docker.compose.project=sample "*) cat "$here/running.txt"; exit 0 ;;
  *" ps --filter label=com.docker.compose.project="*) exit 0 ;;
  *" scripts.stack.admission "*)
    project=""
    previous=""
    for word in "$@"; do
      if [ "$previous" = "--project-name" ]; then project="$word"; fi
      previous="$word"
    done
    unset COMPOSE_PROJECT_NAME
    service='@ROOT@/compose/services/dagster_code_location.yml'
    if grep -qF 'COMPOSE_PROJECT_NAME: ${COMPOSE_PROJECT_NAME}' "$service"; then export COMPOSE_PROJECT_NAME="$project"; fi
    while [ "$1" != "scripts.stack.admission" ]; do shift; done
    group="$2"
    if [ "$3 $4" != "--limits /opt/dagster/limits.yml" ]; then echo "unexpected admission command" >&2; exit 99; fi
    shift 4
    cd '@ROOT@' || exit 99
    export PATH="$here:$PATH" OPERATOR_LOCAL_FOLDER="$here/local"
    exec '@PYTHON@' -m scripts.stack.admission "$group" --limits compose/limits.yml --available-mib "$(cat "$here/available_mib")" "$@" ;;
esac
for word in "$@"; do
  case "$word" in
    inspect) verb=inspect ;;
    up) verb=up ;;
    ps) verb=ps ;;
    login) verb=login ;;
    logout) verb=logout ;;
    pull) verb=pull ;;
  esac
done
case " $* " in *" config "*) verb=config ;; esac
case " $* " in *" --services "*) verb=config_services ;; esac
case " $* " in *" --variables "*) verb=config_variables ;; esac
case " $* " in *" --format json "*) case "$verb" in ps) verb=ps_json ;; esac ;; esac
case "$verb" in
  config_services) cat "$here/services.txt" ;;
  # The settings that the stand-in's config reads: none, so host.env and limits.env set every one.
  config_variables) echo '{}' ;;
  config)
    # Like Compose, a config that names services holds only those services; this stand-in adds no dependency. The start module's render asks for all.
    if [ -f "$here/config.json" ]; then '@PYTHON@' -I -c "$FILTER" "$here/config.json" "$@"; else echo '{"services": {}}'; fi ;;
  ps_json) if [ -f "$here/ps.json" ]; then cat "$here/ps.json"; fi ;;
  login|logout) echo "the role must not run docker $verb" >&2; exit 1 ;;
  pull)
    mine=$(ps -o pgid= -p $$ | tr -d ' ')
    parents=$(ps -o pgid= -p "$PPID" | tr -d ' ')
    ps -ww -eo pgid=,args= | awk -v a="$mine" -v b="$parents" '$1 == a || $1 == b { sub(/^ *[0-9]+ +/, ""); print }' >> "$here/ps.log"
    grep -rlF -- '@TOKEN@' "$here/.." 2>/dev/null | grep -v "/bin/docker$" >> "$here/token_files.log"
    if [ -f "$here/fail_pull" ]; then echo "pull failed" >&2; exit 1; fi
    if [ ! -f "$store/config.json" ]; then echo "pull denied: not logged in" >&2; exit 1; fi
    cp "$store/config.json" "$here/pull_config.json"
    ls -l "$store/config.json" | cut -c1-10 >> "$here/pull_file_mode.log"
    if [ -f "$here/ignore_term_pull" ]; then
      trap 'echo term >> "$here/term.log"' TERM
      echo $$ > "$here/pull.pid"
      echo "$PPID" > "$here/shell.pid"
      if [ -f "$here/kill_shell" ]; then kill -s KILL "$PPID"; fi
      # Longer than any test waits for its end, and never without one: a test run that is cut off leaves no client behind for good.
      for _ in $(seq 300); do
        [ -d "$DOCKER_CONFIG" ] || touch "$here/folder_gone_early"
        sleep 1
      done
      exit 1
    fi
    if [ -f "$here/hang_pull" ]; then exec sleep 30; fi ;;
  up)
    case " $* " in *" --force-recreate "*) [ -f "$here/fail_recreate" ] && { echo "unhealthy" >&2; exit 1; } ;; esac
    touch "$here/started"
    case " $* " in *" --force-recreate "*) sed -i.bak 's/ .*$/ 2099-01-01T00:00:00Z/' "$here/inspect.txt"; rm -f "$here/inspect.txt.bak" ;; esac
    # The containers that a start replaces itself (Compose recreates a container whose configuration changed): each starts anew.
    case " $* " in *" --force-recreate "*) ;; *)
      if [ -f "$here/up_recreates" ]; then
        while read -r name; do sed -i.bak "s/^id_$name .*$/id_$name 2099-01-01T00:00:00Z/" "$here/inspect.txt"; done < "$here/up_recreates"
        rm -f "$here/inspect.txt.bak"
      fi ;;
    esac ;;
  ps) if [ -f "$here/started" ]; then echo abc123; fi ;;
  inspect) if [ -f "$here/inspect.txt" ]; then cat "$here/inspect.txt"; else echo "abc123 2026-01-01T00:00:00Z"; fi ;;
esac
"""


def prepare(folder: Path) -> Path:
    """The stand-in ``docker`` in ``folder``."""
    bin_folder = folder / "bin"
    bin_folder.mkdir()
    stand_in = bin_folder / "docker"
    script = STAND_IN.replace("@ROOT@", str(staged_ansible().parent)).replace("@PYTHON@", str(ROOT / ".venv" / "bin" / "python"))
    stand_in.write_text(script.replace("@ENGINE@", str(ENGINE)))
    stand_in.chmod(0o755)
    # The host settings and the memory limits that the start module's render reads: host.env is empty (the stand-in's config names no setting) and
    # limits.env is the render of the staged limits file, as the deploy writes it. The config holds the services that the start cases name; a case that
    # needs others writes its own.
    (folder / "compose").mkdir()
    # The root Compose file that the start module reads for its includes; the stand-in answers every config call from config.json.
    (folder / "compose" / "compose.yml").write_text("name: sample\n")
    (bin_folder / "config.json").write_text(json.dumps({"services": {name: {} for name in DEFAULT_SERVICES}}))
    (folder / "compose" / "host.env").write_text("")
    (folder / "compose" / "limits.env").write_text(render_environment(parse_limits((staged_ansible().parent / "compose" / "limits.yml").read_text())))
    return stand_in


def calls(stand_in: Path) -> list[str]:
    """The logged calls, with the case's Compose folder written as ``@DIR@``."""
    log = stand_in.parent / "calls.log"
    folder = str(stand_in.parent.parent / "compose")
    lines = log.read_text().splitlines() if log.exists() else []
    # The trial project's calls (the guard's trial create, its reads and its removal) are the guard's own; the cases read the real project's calls.
    return [line.replace(f" {folder} ", " @DIR@ ") for line in lines if "-guardtrial" not in line]


def mirror_config(values: dict[str, object]) -> None:
    """Write the case's root Compose file with the names of the stand-in's config: the guard reads the Compose files itself and refuses a config that
    holds other services, secrets, configs or volumes than the files that it read."""
    config = Path(str(values["compose_stack_docker_command"])).parent / "config.json"
    model = json.loads(config.read_text()) if config.is_file() else {}
    kinds = ("services", "secrets", "configs", "volumes")
    root: dict[str, object] = {"name": "sample"} | {kind: dict.fromkeys(model[kind], {}) for kind in kinds if model.get(kind)}
    (Path(str(values["compose_stack_compose_directory"])) / "compose.yml").write_text(json.dumps(root) + "\n")


def run_tasks(task_file: str, values: dict[str, object], environment: dict[str, str] | None = None, options: Sequence[str] = ()) -> tuple[int, str]:
    """Run one task file of the role. ``environment`` is the environment that every task of the play inherits, like a host's own, and ``options`` are more
    words of ``ansible-playbook``."""
    if "compose_stack_docker_command" in values and "compose_stack_compose_directory" in values:
        mirror_config(values)
    with tempfile.TemporaryDirectory() as scratch:
        work = Path(scratch)
        playbook = work / "check.yml"
        include = f"    - ansible.builtin.include_role:\n        name: {ROLE}\n        tasks_from: {task_file}\n"
        inherited = "".join(
            f"  environment:\n    {name}: {json.dumps(value)}\n" if index == 0 else f"    {name}: {json.dumps(value)}\n"
            for index, (name, value) in enumerate((environment or {}).items())
        )
        playbook.write_text(f"- hosts: localhost\n  connection: local\n  gather_facts: false\n{inherited}  tasks:\n{include}")
        result = run_playbook(work, playbook, [*options, "-v", "-i", "localhost,", "--extra-vars", json.dumps(values)])
    return result.returncode, result.stdout + result.stderr


@functools.cache
def clean_prefix() -> tuple[str, ...]:
    """The words that the role's Compose command starts with, as the group variables define them: a shell that runs the command under a cleared
    environment (``compose_stack_clean_environment``)."""
    found: Any = load_variable(staged_ansible() / "group_vars" / "all.yml", "compose_stack_clean_environment")
    return tuple(found)


def variables(folder: Path, stand_in: Path, **more: object) -> dict[str, object]:
    return {
        "compose_stack_directory": str(folder / "platform"),
        "compose_stack_registry_config_directory": str(folder / "platform" / "registry_docker"),
        "compose_stack_owner": pwd.getpwuid(os.getuid()).pw_name,
        "compose_stack_group": grp.getgrgid(os.getgid()).gr_name,
        "compose_stack_docker_command": str(stand_in),
        "compose_stack_docker_host": DAEMON,
        "compose_stack_docker": [*clean_prefix(), str(stand_in), "compose", "--project-name", "sample"],
        "compose_stack_clean_environment": list(clean_prefix()),
        "compose_stack_resolved_file": str(folder / "compose" / "resolved.json"),
        "compose_stack_pull_deadline_seconds": 60,
        "compose_stack_start_deadline_seconds": 60,
        "compose_stack_health_deadline_seconds": 30,
        "compose_stack_compose_directory": str(folder / "compose"),
        "compose_stack_project": "sample",
        "compose_stack_start_root_owner": f"{os.getuid()}:{os.getgid()}",
        **more,
    }


class StartTest(unittest.TestCase):
    def start(self, services: list[str]) -> tuple[list[str], int, str]:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in = prepare(folder)
            code, output = run_tasks("start.yml", variables(folder, stand_in, compose_stack_start_services=services))
            return calls(stand_in), code, output

    def test_the_start_names_the_services_it_is_given_and_waits_for_their_health_with_the_deadline(self) -> None:
        logged, code, output = self.start(["postgres"])
        self.assertEqual(0, code, output)
        ups = [line for line in logged if " up " in f" {line} "]
        self.assertEqual([f"{UP} -- postgres"], ups)

    def test_a_start_with_no_service_named_starts_every_service(self) -> None:
        logged, code, output = self.start([])
        self.assertEqual(0, code, output)
        self.assertEqual([f"{UP} -- {' '.join(sorted(DEFAULT_SERVICES))}"], [line for line in logged if " up " in f" {line} "])

    def start_except(
        self, left_out: list[str], names: str = "postgres\nnessie\ndagster_code_location\ndagster_daemon\ndagster_webserver\n"
    ) -> tuple[list[str], int, str]:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in = prepare(folder)
            (stand_in.parent / "config.json").write_text(json.dumps({"services": {name: {} for name in names.split()}}))
            values = variables(folder, stand_in, compose_stack_start_services=[], compose_stack_start_except=left_out)
            code, output = run_tasks("start.yml", values)
            return calls(stand_in), code, output

    def test_an_empty_start_with_services_left_out_starts_every_other_service_by_name(self) -> None:
        logged, code, output = self.start_except(["dagster_code_location", "dagster_daemon", "dagster_webserver"])
        self.assertEqual(0, code, output)
        self.assertEqual([f"{UP} -- nessie postgres"], [line for line in logged if " up " in f" {line} "])
        self.assertNotIn("compose --project-name sample config --services", logged, "the start reads the services from the resolved file")

    def test_a_start_whose_selection_is_empty_after_the_services_left_out_stops_before_compose_starts_anything(self) -> None:
        # An up that names no service starts every service, the ones left out too, so a resolved file without a service or one that holds only services left
        # out must stop the start, with the guard's fixed text for it.
        for label, names in (("an empty answer", ""), ("only services left out", "trino\nreplay\n")):
            with self.subTest(label=label):
                logged, code, output = self.start_except(["trino", "replay"], names=names)
                self.assertNotEqual(0, code, output)
                self.assertIn("Every service is left out of this start", output)
                self.assertIn("(refusal nothing_left)", output)
                self.assertEqual([], [line for line in logged if " up " in f" {line} "])

    def test_nothing_is_left_out_when_the_list_is_empty_and_the_service_names_are_not_read(self) -> None:
        logged, code, output = self.start_except([])
        self.assertEqual(0, code, output)
        everything = "-- dagster_code_location dagster_daemon dagster_webserver nessie postgres"
        self.assertEqual([f"{UP} {everything}"], [line for line in logged if " up " in f" {line} "])
        self.assertNotIn("compose --project-name sample config --services", logged)

    def test_a_start_that_names_services_ignores_the_ones_left_out(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in = prepare(folder)
            values = variables(folder, stand_in, compose_stack_start_services=["postgres"], compose_stack_start_except=["postgres"])
            code, output = run_tasks("start.yml", values)
            self.assertEqual(0, code, output)
            self.assertEqual([f"{UP} -- postgres"], [line for line in calls(stand_in) if " up " in f" {line} "])

    def test_the_containers_are_read_through_the_same_docker_command_as_the_start(self) -> None:
        logged, code, output = self.start(["postgres"])
        self.assertEqual(0, code, output)
        self.assertTrue(any(line.startswith("inspect --format") for line in logged), logged)

    def test_the_second_start_of_the_same_containers_changes_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in = prepare(folder)
            values = variables(folder, stand_in, compose_stack_start_services=[])
            first, _ = run_tasks("start.yml", values)
            code, output = run_tasks("start.yml", values)
        self.assertEqual((0, 0), (first, code), output)
        self.assertRegex(output, CHANGED_NONE)


class StreamAdmissionTest(unittest.TestCase):
    """The orchestration start asks the real admission check whether the streaming job fits before Compose starts it, as every group start does."""

    found: Any = load_variable(ROOT / "ansible" / "group_vars" / "all.yml", "compose_stack_lake_services")
    LAKE: tuple[str, ...] = tuple(found)
    LISTS: dict[str, object] = {
        "compose_stack_lake_services": list(LAKE),
        "compose_stack_orchestration_services": ["dagster_code_location"],
        "compose_stack_stream_services": ["spark_stream"],
    }

    kept_wait: str | None = None

    def deploy(self, available_mib: int, *, stream: str = "down", lists: dict[str, object] | None = None) -> tuple[list[str], int, str]:
        """The orchestration start with every other supporting service running. ``stream`` is ``down`` (no container), ``running`` or ``stale`` (running with
        a mounted file that is newer than its container). ``lists`` replaces the lists of services to start; a list given as None is not defined."""
        chosen = self.LISTS | (lists or {})
        limits = load_limits()
        running = sorted(name for name, entry in limits.services.items() if entry.group == "supporting" and (stream != "down" or name != "spark_stream"))
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in = prepare(folder)
            (stand_in.parent / "running.txt").write_text("".join(f"{name}\n" for name in running))
            (stand_in.parent / "available_mib").write_text(str(available_mib))
            # The guard starts only services that the Compose files hold, so the config holds the lake services too.
            named: dict[str, object] = {name: {} for name in (*DEFAULT_SERVICES, *self.LAKE)}
            (stand_in.parent / "config.json").write_text(json.dumps({"services": named}))
            if stream == "stale":
                mounted = folder / "compose" / "client_config"
                mounted.write_text("x")
                config = {
                    "services": named | {"spark_stream": {"configs": ["stream_config"]}},
                    "configs": {"stream_config": {"file": str(mounted)}},
                }
                (stand_in.parent / "config.json").write_text(json.dumps(config))
                (stand_in.parent / "ps.json").write_text(json.dumps({"Service": "spark_stream", "ID": "id_spark_stream"}) + "\n")
                (stand_in.parent / "inspect.txt").write_text("id_spark_stream 2026-01-01T00:00:00Z\n")
                (stand_in.parent / "started").write_text("")
            values = variables(
                folder, stand_in, compose_stack_nessie_namespace="surgical_risk", **{name: value for name, value in chosen.items() if value is not None}
            )
            code, output = run_tasks("start_orchestration.yml", values)
            kept = stand_in.parent / "local" / "admission_wait.txt"
            self.kept_wait = kept.read_text() if kept.exists() else None
            return calls(stand_in), code, output

    def assert_waits_for_memory(self, code: int, output: str) -> None:
        """The deploy stops on the check's wait: the one row of a wait for memory (exit status 75) is what the check shows, and the group, the four figures and
        the shortfall are shown nowhere (lead rule E3: a failure shows no configured group and no figure); the check keeps the code of the wait as its file.
        The check's own reply is judged on its own: the status of the row, nothing on standard output and the row's line alone on standard error."""
        self.assertNotEqual(0, code, output)
        row = results.TABLE["admission_waits_memory"]
        failed = failed_command(output)
        # The status is the card's fixed 75 (a wait), written here and not read from the table, so a changed row fails the test.
        self.assertEqual((75, "", row.advice), (failed["rc"], failed["stdout"], failed["stderr"]))
        self.assertNotIn("MiB short", output)
        self.assertNotIn("MiB needed in all", output)
        self.assertNotIn("group supporting waits", output)
        self.assertEqual("admission_waits_memory\n", self.kept_wait)

    def needed_mib(self) -> int:
        limits = load_limits()
        return limits.host_reserve_mib + limits.services["spark_stream"].memory_limit_mib

    def stream_starts(self, logged: list[str]) -> list[int]:
        return [index for index, line in enumerate(logged) if " up " in f" {line} " and line.endswith(" spark_stream")]

    def test_a_host_without_room_for_the_stream_stops_the_deploy_with_the_wait_row_before_compose_starts_it(self) -> None:
        logged, code, output = self.deploy(self.needed_mib() - 1)
        self.assert_waits_for_memory(code, output)
        self.assertEqual([], self.stream_starts(logged))

    def test_a_host_with_room_starts_the_stream_after_the_check_and_after_nessie_s_first_commit(self) -> None:
        logged, code, output = self.deploy(self.needed_mib())
        self.assertEqual(0, code, output)
        first_commit = next(index for index, line in enumerate(logged) if "scripts.stack.nessie initialise" in line)
        (check,) = [index for index, line in enumerate(logged) if "scripts.stack.admission" in line]
        self.assertTrue(
            logged[check].endswith(
                "exec -T dagster_code_location python -m scripts.stack.admission supporting --limits /opt/dagster/limits.yml --starting spark_stream"
            ),
            logged[check],
        )
        (start,) = self.stream_starts(logged)
        self.assertLess(first_commit, check)
        self.assertLess(check, start)

    def test_a_planned_recreation_of_a_running_stream_waits_when_it_does_not_fit_and_nothing_of_it_is_started(self) -> None:
        logged, code, output = self.deploy(self.needed_mib() - 1, stream="stale")
        self.assert_waits_for_memory(code, output)
        self.assertNotIn("nothing to start", output)
        self.assertEqual([], self.stream_starts(logged))
        self.assertEqual([], [line for line in logged if "--force-recreate" in line])

    def test_a_planned_recreation_that_fits_follows_the_check(self) -> None:
        logged, code, output = self.deploy(self.needed_mib(), stream="stale")
        self.assertEqual(0, code, output)
        (check,) = [index for index, line in enumerate(logged) if "scripts.stack.admission" in line]
        (recreation,) = [index for index, line in enumerate(logged) if "--force-recreate" in line]
        self.assertTrue(logged[recreation].endswith("--no-deps -- spark_stream"), logged[recreation])
        self.assertLess(check, recreation)

    def test_the_lake_services_start_first_and_by_name_before_the_code_location(self) -> None:
        logged, code, output = self.deploy(self.needed_mib())
        self.assertEqual(0, code, output)
        ups = [line for line in logged if " up " in f" {line} "]
        self.assertEqual([f"{UP} -- trino replay", f"{UP} -- dagster_code_location"], ups[:2])

    def test_a_list_of_services_that_is_empty_or_not_defined_stops_the_start_before_compose_starts_anything(self) -> None:
        # Compose starts every service for an up that names none, so an empty list would start the streaming job before its admission check.
        for name in self.LISTS:
            empty: tuple[list[str] | None, ...] = ([], None)
            for value in empty:
                with self.subTest(name=name, value=value):
                    logged, code, output = self.deploy(self.needed_mib(), lists={name: value})
                    self.assertNotEqual(0, code, output)
                    self.assertIn(name, output)
                    self.assertEqual([], [line for line in logged if " up " in f" {line} "])

    def test_a_running_stream_is_counted_too_because_compose_can_replace_it_when_its_definition_changed(self) -> None:
        logged, code, output = self.deploy(self.needed_mib() - 1, stream="running")
        self.assert_waits_for_memory(code, output)
        self.assertEqual([], self.stream_starts(logged))


class RecreateTest(unittest.TestCase):
    """A service whose placed configuration file is newer than its container is recreated, alone, and a second run changes nothing."""

    def setup(self, folder: Path, *, started: dict[str, str]) -> tuple[Path, Path, Path]:
        stand_in = prepare(folder)
        # The configuration files lie in the Compose folder, the one folder whose files the guard lets a container mount as configuration.
        files = {"alloy": folder / "compose" / "alloy.alloy", "grafana": folder / "compose" / "grafana.yml"}
        for path in files.values():
            path.write_text("x")
            os.utime(path, (1_700_000_000, 1_700_000_000))
        config = {
            "services": {"alloy": {"configs": [{"source": "alloy_config"}]}, "grafana": {"configs": ["grafana_config"]}, "nessie": {}, "postgres": {}},
            "configs": {"alloy_config": {"file": str(files["alloy"])}, "grafana_config": {"file": str(files["grafana"])}},
        }
        (stand_in.parent / "config.json").write_text(json.dumps(config))
        (stand_in.parent / "ps.json").write_text("".join(json.dumps({"Service": name, "ID": f"id_{name}"}) + "\n" for name in started))
        (stand_in.parent / "inspect.txt").write_text("".join(f"id_{name} {moment}\n" for name, moment in started.items()))
        (stand_in.parent / "started").write_text("")
        return stand_in, files["alloy"], files["grafana"]

    def recreations(self, stand_in: Path) -> list[str]:
        return [line for line in calls(stand_in) if "--force-recreate" in line]

    def start(self, folder: Path, stand_in: Path, services: list[str]) -> tuple[int, str]:
        return run_tasks("start.yml", variables(folder, stand_in, compose_stack_start_services=services))

    def test_only_the_service_whose_file_is_newer_than_its_container_is_recreated_without_its_dependencies(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, alloy_file, _ = self.setup(folder, started={"alloy": "2025-01-01T00:00:00Z", "grafana": "2025-01-01T00:00:00Z"})
            os.utime(alloy_file, (1_800_000_000, 1_800_000_000))
            code, output = self.start(folder, stand_in, [])
            forced = self.recreations(stand_in)
        self.assertEqual(0, code, output)
        self.assertEqual([f"{UP} --force-recreate --no-deps -- alloy"], forced)

    def test_a_recreate_whose_health_wait_fails_stops_with_the_slots_line_first_and_the_state_of_each_service(self) -> None:
        """The forced recreate waits for health like the start does, so a code location that cannot connect to a full server is diagnosed the same way."""
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, alloy_file, _ = self.setup(folder, started={"alloy": "2025-01-01T00:00:00Z", "grafana": "2025-01-01T00:00:00Z"})
            os.utime(alloy_file, (1_800_000_000, 1_800_000_000))
            (stand_in.parent / "fail_recreate").write_text("")
            (folder / "tools.txt").write_text("nessie\n")
            (folder / "secrets").mkdir()
            code, output = run_tasks(
                "start.yml",
                variables(
                    folder,
                    stand_in,
                    compose_stack_start_services=[],
                    compose_stack_tools_file=str(folder / "tools.txt"),
                    compose_stack_secrets_directory=str(folder / "secrets"),
                ),
            )
        self.assertNotEqual(0, code)
        self.assertIn("The recreated services did not become healthy within 30 seconds", output)
        self.assertLess(output.index("PostgreSQL connection slots could not be read"), output.index("The recreated services did not become healthy"))
        self.assertIn("State of each service:", output)

    def test_the_recreate_set_is_read_after_the_start_so_a_container_that_the_start_replaced_is_not_recreated_again(self) -> None:
        """Alloy ran before the start with an older copy of its file and is recreated. Grafana did too, but the start replaced its container (its
        configuration changed), so it already runs with the new file and is not recreated again; a read before the start would recreate it a second
        time. Nessie's container is newer than its file and is not recreated."""
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in = prepare(folder)
            files = {name: folder / "compose" / f"{name}.conf" for name in ("alloy", "grafana", "nessie")}
            for name, path in files.items():
                path.write_text("x")
                moment = 1_600_000_000 if name == "nessie" else 1_800_000_000
                os.utime(path, (moment, moment))
            config = {
                "services": {name: {"configs": [f"{name}_config"]} for name in files},
                "configs": {f"{name}_config": {"file": str(path)} for name, path in files.items()},
            }
            (stand_in.parent / "config.json").write_text(json.dumps(config))
            (stand_in.parent / "ps.json").write_text("".join(json.dumps({"Service": name, "ID": f"id_{name}"}) + "\n" for name in files))
            (stand_in.parent / "inspect.txt").write_text("".join(f"id_{name} 2025-01-01T00:00:00Z\n" for name in files))
            (stand_in.parent / "started").write_text("")
            (stand_in.parent / "up_recreates").write_text("grafana\n")
            code, output = self.start(folder, stand_in, [])
            forced = self.recreations(stand_in)
        self.assertEqual(0, code, output)
        self.assertNotIn("grafana", " ".join(forced), "the container that the start replaced was recreated a second time")
        self.assertNotIn("nessie", " ".join(forced), "a container that is newer than its file was recreated")
        self.assertEqual([f"{UP} --force-recreate --no-deps -- alloy"], forced)

    def test_a_second_run_recreates_nothing_and_changes_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, alloy_file, _ = self.setup(folder, started={"alloy": "2025-01-01T00:00:00Z", "grafana": "2025-01-01T00:00:00Z"})
            os.utime(alloy_file, (1_800_000_000, 1_800_000_000))
            self.start(folder, stand_in, [])
            code, output = self.start(folder, stand_in, [])
            forced = self.recreations(stand_in)
        self.assertEqual(0, code, output)
        self.assertEqual(1, len(forced), forced)
        self.assertRegex(output, CHANGED_NONE)

    def test_a_stack_whose_files_are_older_than_its_containers_recreates_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, _, _ = self.setup(folder, started={"alloy": "2025-01-01T00:00:00Z", "grafana": "2025-01-01T00:00:00Z"})
            code, output = self.start(folder, stand_in, [])
            forced = self.recreations(stand_in)
        self.assertEqual(0, code, output)
        self.assertEqual([], forced)

    def test_the_first_start_of_postgresql_alone_leaves_a_stale_service_of_the_second_start(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, alloy_file, _ = self.setup(folder, started={"alloy": "2025-01-01T00:00:00Z", "grafana": "2025-01-01T00:00:00Z"})
            os.utime(alloy_file, (1_800_000_000, 1_800_000_000))
            code, output = self.start(folder, stand_in, ["postgres"])
            forced = self.recreations(stand_in)
        self.assertEqual(0, code, output)
        self.assertEqual([], forced)

    def test_a_service_that_is_named_in_the_start_and_stale_is_recreated(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, alloy_file, grafana_file = self.setup(folder, started={"alloy": "2025-01-01T00:00:00Z", "grafana": "2025-01-01T00:00:00Z"})
            os.utime(alloy_file, (1_800_000_000, 1_800_000_000))
            os.utime(grafana_file, (1_800_000_000, 1_800_000_000))
            code, output = self.start(folder, stand_in, ["grafana"])
            forced = self.recreations(stand_in)
        self.assertEqual(0, code, output)
        self.assertEqual([f"{UP} --force-recreate --no-deps -- grafana"], forced)

    def test_every_compose_command_of_the_start_runs_with_no_project_image_setting_even_when_the_host_environment_holds_stale_ones(self) -> None:
        planted = {name: f"stale/{name.lower()}@sha256:{'a' * 64}" for name in ("IMAGE_DAGSTER", "IMAGE_REPLAY", "IMAGE_SPARK")}
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, alloy_file, _ = self.setup(folder, started={"alloy": "2025-01-01T00:00:00Z", "grafana": "2025-01-01T00:00:00Z"})
            os.utime(alloy_file, (1_800_000_000, 1_800_000_000))
            code, output = run_tasks("start.yml", variables(folder, stand_in, compose_stack_start_services=[]), environment=planted)
            names = (stand_in.parent / "names.log").read_text().splitlines()
            forced = self.recreations(stand_in)
        self.assertEqual(0, code, output)
        self.assertEqual(1, len(forced))
        # The shared read command's calls log their first word, compose; the guard's calls log theirs, --host (scripts/stack/guard/compose_guard.py).
        compose = [line for line in names if line.startswith(("compose:", "--host:"))]
        self.assertGreaterEqual(len(compose), 5, "config, ps, the start, the recreation and the second ps")
        self.assertEqual({" "}, {line.split(":", 1)[1] for line in compose})
        self.assertIn("inspect: IMAGE_DAGSTER IMAGE_REPLAY IMAGE_SPARK ", names, "the stale settings did reach a command that is not a Compose command")


class CommandVariableTest(unittest.TestCase):
    GROUP_VARIABLES = ROOT / "ansible" / "group_vars" / "all.yml"

    def test_the_compose_command_runs_under_the_cleared_environment_that_passes_no_project_image_setting_and_the_docker_command_is_its_own_variable(
        self,
    ) -> None:
        from scripts.stack.groups import PROJECT_IMAGE_SETTINGS
        from tests.fast.test_start_guard import CLEARED

        prefix = list(clean_prefix())
        self.assertEqual(["sh", "-c", CLEARED, "compose_stack"], prefix)
        self.assertFalse(
            [name for name in (*PROJECT_IMAGE_SETTINGS, "COMPOSE_PROFILES") if name in CLEARED], "the cleared environment passes an image or the profiles"
        )
        command: Any = load_variable(self.GROUP_VARIABLES, "compose_stack_docker")
        self.assertEqual([*prefix, "docker", "compose"], command[: len(prefix) + 2])
        self.assertEqual("docker", load_variable(self.GROUP_VARIABLES, "compose_stack_docker_command"))

    def test_no_task_builds_a_docker_command_of_its_own_and_no_module_takes_a_word_of_the_compose_command_as_the_docker_command(self) -> None:
        for path in sorted(ROLE.glob("tasks/*.yml")):
            code = "\n".join(line for line in path.read_text().splitlines() if not line.lstrip().startswith("#"))
            with self.subTest(path=path.name):
                self.assertNotRegex(code, r"docker compose|'compose'|\"compose\"")
                self.assertNotIn("compose_stack_docker[0]", code)
        for path in sorted(ROLE.glob("library/*.py")):
            with self.subTest(path=path.name):
                self.assertNotIn("command[0]", path.read_text())


class SecretRecreateTest(unittest.TestCase):
    """A service whose secret file was replaced after its container started is recreated alone by the Compose command; only a named service is read."""

    RECREATE = f"{UP} --force-recreate --no-deps -- dagster_code_location"

    def setup(self, folder: Path, *, secret_age: int | None) -> tuple[Path, Path]:
        """The stand-in with two containers that started in 2025, and a secret file of the code location that is as old as ``secret_age`` or absent."""
        stand_in = prepare(folder)
        # The secret lies in the secrets folder that host.env names, for the owner that the start passes (the guard checks the created container's file).
        (folder / "secrets").mkdir(exist_ok=True)
        (folder / "compose" / "host.env").write_text(f"SECRETS_DIR={folder / 'secrets'}\n")
        secret = folder / "secrets" / "client_id"
        if secret_age is not None:
            secret.write_text("x")
            os.chown(secret, -1, os.getgid())
            secret.chmod(0o400)
            os.utime(secret, (secret_age, secret_age))
        config = {
            "services": {"postgres": {}, "dagster_code_location": {"secrets": [{"source": "airbyte_client_id"}]}},
            "secrets": {"airbyte_client_id": {"file": str(secret)}},
        }
        started = {"postgres": "2025-01-01T00:00:00Z", "dagster_code_location": "2025-01-01T00:00:00Z"}
        (stand_in.parent / "config.json").write_text(json.dumps(config))
        (stand_in.parent / "ps.json").write_text("".join(json.dumps({"Service": name, "ID": f"id_{name}"}) + "\n" for name in started))
        (stand_in.parent / "inspect.txt").write_text("".join(f"id_{name} {moment}\n" for name, moment in started.items()))
        (stand_in.parent / "started").write_text("")
        return stand_in, secret

    def start(self, folder: Path, stand_in: Path, services: list[str]) -> tuple[int, str]:
        return run_tasks("start.yml", variables(folder, stand_in, compose_stack_start_services=services))

    def recreations(self, stand_in: Path) -> list[str]:
        return [line for line in calls(stand_in) if "--force-recreate" in line]

    def test_a_secret_file_that_was_replaced_after_the_start_is_recreated_by_the_compose_command_and_a_second_run_recreates_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, _ = self.setup(folder, secret_age=1_800_000_000)
            code, output = self.start(folder, stand_in, ["dagster_code_location"])
            self.assertEqual(0, code, output)
            self.assertEqual([self.RECREATE], self.recreations(stand_in))
            code, output = self.start(folder, stand_in, ["dagster_code_location"])
            self.assertEqual((0, 1), (code, len(self.recreations(stand_in))), output)
            self.assertRegex(output, CHANGED_NONE)

    def test_a_secret_file_older_than_its_container_recreates_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, _ = self.setup(folder, secret_age=1_700_000_000)
            code, output = self.start(folder, stand_in, ["dagster_code_location"])
        self.assertEqual(0, code, output)
        self.assertEqual([], self.recreations(stand_in))

    def test_a_start_that_does_not_name_the_service_does_not_look_for_its_secret_file_that_is_not_there_yet(self) -> None:
        """The in-place redeploy: the PostgreSQL start comes before the step that writes a copy that is missing, and it must reach that step."""
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, _ = self.setup(folder, secret_age=None)
            code, output = self.start(folder, stand_in, ["postgres"])
        self.assertEqual(0, code, output)
        self.assertEqual([], self.recreations(stand_in))

    def test_a_start_that_names_the_service_refuses_its_missing_secret_file_by_name(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, _ = self.setup(folder, secret_age=None)
            code, output = self.start(folder, stand_in, ["dagster_code_location"])
            logged = calls(stand_in)
        self.assertNotEqual(0, code)
        self.assertIn("(refusal mount)", output, "the start module refuses the missing file of the created container before the start")
        self.assertEqual([], [line for line in logged if " start " in f" {line} "], "a service started after the start module refused")


class PullTest(unittest.TestCase):
    """The pull reads the token that the deploy consumer takes from the host's OpenBao (here a stand-in server) on its standard input. No file holds it."""

    TOKEN = "dckr_pat_example_token_value_0123"  # noqa: S105 - a stand-in value that proves the token never reaches a command line, an environment or the output
    LOGIN = "deploy-login-marker"
    USER = "example_account"
    SHAPE = "login.[A-Za-z0-9]+"
    # The services that the stand-in's compose files name. AIStor is left out of the pull: its own step pulls it, and only when its licence is on the host.
    SERVICES = ("postgres", "aistor", "spark_bronze", "grafana")
    # The listing and the pull turn every profile on with the one selection '*', which the stand-in logs unquoted.
    PROFILES = "--profile *"
    LIST_CALL = f"compose --project-name sample {PROFILES} config --services"
    PULL_CALL = f"compose --project-name sample {PROFILES} pull --quiet grafana postgres spark_bronze"

    def prepare_pull(self, folder: Path, *, stored: str | None = TOKEN) -> tuple[Path, dict[str, object]]:
        stand_in = prepare(folder)
        stand_in.write_text(stand_in.read_text().replace("@TOKEN@", self.TOKEN))
        (folder / "platform").mkdir()
        secrets = folder / "secrets"
        (secrets / "openbao").mkdir(parents=True)
        (secrets / "openbao" / "deploy.secret_id").write_text(self.LOGIN)
        server = StandIn({"deploy": Role(self.LOGIN, "deploy-token", ("secret/data/external/dockerhub_read",))})
        server.__enter__()
        self.addCleanup(server.__exit__)
        if stored is not None:
            server.versions["external/dockerhub_read"] = [stored]
        (stand_in.parent / "services.txt").write_text("".join(f"{name}\n" for name in self.SERVICES))
        values = variables(
            folder,
            stand_in,
            compose_stack_storage_services=load_variable(staged_ansible() / "group_vars" / "all.yml", "compose_stack_storage_services"),
            compose_stack_registry_user=self.USER,
            openbao_address=server.address,
            openbao_secrets_directory=str(secrets),
            openbao_external_secrets_file=str(staged_ansible().parent / "compose" / "external_secrets.txt"),
        )
        return stand_in, values

    def parent(self, folder: Path) -> Path:
        """The parent that the role's own login folders are made in (the variable's value)."""
        return folder / "platform" / "registry_docker"

    def plant_old_folder(self, folder: Path) -> dict[str, str]:
        """A folder at the old path of the configuration folder with a login in it and a file beside it: the role must change nothing in it."""
        parent = self.parent(folder)
        (parent / "keep").mkdir(parents=True)
        (parent / "config.json").write_text("old-login\n")
        (parent / "keep" / "note.txt").write_text("note\n")
        parent.chmod(0o700)
        return self.snapshot(parent)

    def snapshot(self, parent: Path) -> dict[str, str]:
        return {str(path.relative_to(parent)): path.read_text() if path.is_file() else "<dir>" for path in sorted(parent.rglob("*"))}

    def plant_existing_login(self, stand_in: Path) -> Path:
        """A login of the host's own Docker client, which the role must never read, replace or remove."""
        existing = stand_in.parent / "default_config" / "config.json"
        existing.parent.mkdir()
        existing.write_text("existing-login\n")
        return existing

    @staticmethod
    def pulls(stand_in: Path) -> list[str]:
        """The docker calls that pull. The listing of the services' names comes before them and is no pull."""
        return [call for call in calls(stand_in) if " pull " in f" {call} "]

    def configurations(self, stand_in: Path) -> list[tuple[str, str]]:
        """The ``DOCKER_CONFIG`` value and the folder mode that each docker call saw, in the order of the calls."""
        log = stand_in.parent / "config.log"
        return [tuple(line.split("|")) for line in log.read_text().splitlines()] if log.exists() else []  # type: ignore[misc]

    def helper_path(self, folder: Path) -> str:
        helpers = folder / "helpers"
        helpers.mkdir()
        (helpers / "docker-credential-fake").write_text("#!/bin/sh\n")
        (helpers / "docker-credential-fake").chmod(0o755)
        return f"/usr/bin:/bin:{helpers}"

    def test_the_pull_runs_once_in_a_fresh_folder_under_the_parent_with_no_login_and_no_logout_and_nothing_is_left(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            code, output = run_tasks("pull_images.yml", values)
            logged = calls(stand_in)
            seen = self.configurations(stand_in)
            parent = self.parent(folder)
            listing = os.listdir(parent)
            parent_mode = stat.S_IMODE(parent.stat().st_mode)
            used = json.loads((stand_in.parent / "pull_config.json").read_text())
            file_mode = (stand_in.parent / "pull_file_mode.log").read_text().strip()
            running = self.running_from(scratch)
            holders = (stand_in.parent / "token_files.log").read_text()
        self.assertEqual(0, code, output)
        self.assertEqual([], running, "the task left a process of its own: the pull, the shell or its watchdog")
        self.assertEqual([self.LIST_CALL, self.PULL_CALL], logged)
        self.assertEqual(2, len(seen))
        self.assertEqual("unset", seen[0][0], "the listing runs with no login")
        used_folder, mode = seen[1]
        self.assertRegex(used_folder, re.escape(str(parent)) + "/" + self.SHAPE + "$")
        self.assertEqual("drwx------", mode)
        self.assertEqual("-rw-------", file_mode)
        auth = base64.b64encode(f"{self.USER}:{self.TOKEN}".encode()).decode()
        self.assertEqual({"auths": {"https://index.docker.io/v1/": {"auth": auth}}}, used, "one auth entry for Docker Hub and nothing else")
        self.assertEqual([], listing, "the folder is removed and the parent stays")
        self.assertEqual(0o700, parent_mode)
        self.assertEqual("", holders, "no file under the scratch folder held the token while the pull ran")

    def test_the_token_is_on_no_command_line_in_no_environment_and_in_no_output(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            code, output = run_tasks("pull_images.yml", values)
            seen = {name: (stand_in.parent / name).read_text() for name in ("calls.log", "env.log", "ps.log", "names.log")}
        self.assertEqual(0, code, output)
        auth = base64.b64encode(f"{self.USER}:{self.TOKEN}".encode()).decode()
        for name, text in {**seen, "output": output}.items():
            self.assertNotIn(self.TOKEN, text, name)
            self.assertNotIn(auth, text, name)
        self.assertIn(self.PULL_CALL, seen["ps.log"], "the process list was read while the pull ran")

    def test_the_pull_sees_neither_a_docker_auth_setting_nor_a_project_image_setting_of_the_hosts_environment(self) -> None:
        planted = {"DOCKER_AUTH_CONFIG": '{"auths": {}}', "IMAGE_SPARK": "stale/x@sha256:" + "a" * 64, "IMAGE_DAGSTER": "stale/y", "IMAGE_REPLAY": "stale/z"}
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            code, output = run_tasks("pull_images.yml", values, environment=planted)
            names = (stand_in.parent / "names.log").read_text().splitlines()
        self.assertEqual(0, code, output)
        self.assertEqual("compose: ", names[-1], "the pull, the last call, has none of the three names and no DOCKER_AUTH_CONFIG")
        self.assertFalse([line for line in names if "IMAGE_" in line], "no call keeps a project image setting of the host")

    def test_a_docker_credential_helper_on_the_path_does_not_stop_the_pull_because_the_one_entry_file_gives_it_no_helper_to_use(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            code, output = run_tasks("pull_images.yml", values, environment={"PATH": self.helper_path(folder)})
            logged = calls(stand_in)
            used = json.loads((stand_in.parent / "pull_config.json").read_text())
        self.assertEqual(0, code, output)
        self.assertEqual([self.LIST_CALL, self.PULL_CALL], logged)
        self.assertEqual(["auths"], list(used))
        self.assertEqual(1, len(used["auths"]))

    def test_a_login_file_that_is_not_exactly_one_auth_entry_with_no_credential_store_or_helper_key_is_refused_before_the_pull(self) -> None:
        """The auth value comes from ``base64`` on the PATH. A program there that adds a key of the file's own shape must not reach Docker."""
        shims = {
            "credsStore": 'eA==","credsStore":"desktop',
            "credHelpers": 'eA=="},"credHelpers":{"index.docker.io":"fake',
            "second entry": 'eA=="},"https://other.example":{"auth":"eA==',
            "empty": "",
            "space": "eA== ",
        }
        for label, value in shims.items():
            with self.subTest(case=label), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                stand_in, values = self.prepare_pull(folder)
                helpers = folder / "helpers"
                helpers.mkdir()
                shim = helpers / "base64"
                shim.write_text(f"#!/bin/sh\ncat > /dev/null\nprintf '%s' '{value}'\n")
                shim.chmod(0o755)
                code, output = run_tasks("pull_images.yml", values, environment={"PATH": f"{helpers}:/usr/bin:/bin"})
                left = os.listdir(self.parent(folder))
                self.assertNotEqual(0, code, output)
                self.assertIn("the pull's login file is not a file with exactly one auth entry and no credsStore or credHelpers key", output)
                self.assertEqual([], self.pulls(stand_in), "no pull ran with that file")
                self.assertEqual([], left)
                self.assertNotIn(self.TOKEN, output)

    def test_the_login_file_is_checked_as_raw_bytes_so_a_nul_or_other_stray_byte_is_refused_before_the_pull(self) -> None:
        """A program on the PATH that runs right after the file is written (``chmod``) changes its bytes. A shell read that drops NUL would not see it."""
        head = '{"auths": {"https://index.docker.io/v1/": {"auth": "'
        changes = {
            "nul at the end": "printf '\\000' >> \"$2\"",
            "nul inside": f'printf \'{head}eA\\000=="}}}}\\n\' > "$2"',
            "non-ascii byte": f'printf \'{head}eA\\303\\251="}}}}\\n\' > "$2"',
            "second line": "printf '{}\\n' >> \"$2\"",
            "carriage return": "printf '\\r' >> \"$2\"",
            "no final newline": 'printf \'%s\' "$(cat "$2")" > "$2"',
        }
        for label, change in changes.items():
            with self.subTest(case=label), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                stand_in, values = self.prepare_pull(folder)
                helpers = folder / "helpers"
                helpers.mkdir()
                shim = helpers / "chmod"
                shim.write_text(f'#!/bin/sh\n{change}\nexec /bin/chmod "$@"\n')
                shim.chmod(0o755)
                code, output = run_tasks("pull_images.yml", values, environment={"PATH": f"{helpers}:/usr/bin:/bin"})
                left = os.listdir(self.parent(folder))
                self.assertNotEqual(0, code, output)
                self.assertIn("the pull's login file is not a file with exactly one auth entry and no credsStore or credHelpers key", output)
                self.assertEqual([], self.pulls(stand_in), "no pull ran with that file")
                self.assertEqual([], left)

    def test_the_task_file_has_no_refusal_for_a_credential_helper_on_the_path(self) -> None:
        text = (ROLE / "tasks" / "pull_images.yml").read_text()
        code = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
        self.assertNotIn("docker-credential", code)

    def test_an_existing_folder_at_the_old_path_and_an_existing_docker_login_are_untouched_by_every_outcome(self) -> None:
        outcomes: dict[str, dict[str, object]] = {
            "success": {},
            "blank_token": {"stored": "  "},
            "wrong_form": {"stored": "not a docker hub token"},
            "failed_pull": {"marker": "fail_pull"},
            "helper": {"helper": True},
        }
        for label, more in outcomes.items():
            with self.subTest(outcome=label), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                prepared = {key: more[key] for key in ("stored",) if key in more}
                stand_in, values = self.prepare_pull(folder, **prepared)  # type: ignore[arg-type]
                before = self.plant_old_folder(folder)
                existing = self.plant_existing_login(stand_in)
                if "marker" in more:
                    (stand_in.parent / str(more["marker"])).write_text("")
                environment = {"PATH": self.helper_path(folder)} if more.get("helper") else None
                run_tasks("pull_images.yml", values, environment=environment)
                self.assertEqual(before, self.snapshot(self.parent(folder)), "the old folder holds what it held, and no login folder is left in it")
                self.assertEqual(0o700, stat.S_IMODE(self.parent(folder).stat().st_mode))
                self.assertEqual("existing-login\n", existing.read_text())
                self.assertEqual(["config.json"], os.listdir(existing.parent))
                made = zip(calls(stand_in), [configuration for configuration, _ in self.configurations(stand_in)], strict=True)
                self.assertNotIn("unset", [configuration for call, configuration in made if call != self.LIST_CALL], "every call but the listing")

    def test_a_parent_that_is_not_a_root_only_folder_is_refused_and_left_as_it_is(self) -> None:
        for label in ("open_mode", "symbolic_link", "plain_file"):
            with self.subTest(parent=label), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                stand_in, values = self.prepare_pull(folder)
                parent = self.parent(folder)
                if label == "open_mode":
                    parent.mkdir()
                    parent.chmod(0o755)
                elif label == "symbolic_link":
                    (folder / "elsewhere").mkdir(mode=0o700)
                    parent.symlink_to(folder / "elsewhere")
                else:
                    parent.write_text("x")
                code, output = run_tasks("pull_images.yml", values)
                self.assertNotEqual(0, code)
                self.assertIn("is not a directory with mode 0700", output)
                self.assertEqual([], self.pulls(stand_in))
                if label == "open_mode":
                    self.assertEqual(0o755, stat.S_IMODE(parent.stat().st_mode), "the folder's mode is not changed")
                if label == "symbolic_link":
                    self.assertEqual([], os.listdir(folder / "elsewhere"))

    def test_a_pull_that_fails_stops_the_deploy_with_a_fixed_message_and_removes_its_folder(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            (stand_in.parent / "fail_pull").write_text("")
            code, output = run_tasks("pull_images.yml", values)
            left = os.listdir(self.parent(folder))
            holders = (stand_in.parent / "token_files.log").read_text()
        self.assertNotEqual(0, code, output)
        self.assertIn("the image pull failed with status 1", output)
        self.assertEqual([], left)
        self.assertEqual("", holders)
        self.assertNotIn(self.TOKEN, output)

    def pull_numbers(self) -> dict[str, int]:
        """The reserve, the TERM grace and the KILL wait that the pull task's block sets, read from the file."""
        tasks: Any = load_yaml((ROLE / "tasks" / "pull_images.yml").read_text())
        block = next(task for task in tasks if "block" in task)
        return {name: int(block["vars"][f"compose_stack_pull_{name}_seconds"]) for name in ("reserve", "grace", "reap")}

    def ignoring_run(self, folder: Path, deadline: int, *markers: str) -> tuple[Path, int, str]:
        """A run whose pull ignores TERM, with the given marker files, at an Ansible timeout of ``deadline`` seconds."""
        stand_in, values = self.prepare_pull(folder)
        for marker in ("ignore_term_pull", *markers):
            (stand_in.parent / marker).write_text("")
        code, output = run_tasks("pull_images.yml", values | {"compose_stack_pull_deadline_seconds": deadline})
        return stand_in, code, output

    @staticmethod
    def running_from(scratch: str) -> list[str]:
        """The processes whose command line holds the run's folder, after at most three seconds for the last one to go."""
        found: list[str] = []
        for _ in range(30):
            listing = subprocess.run(["/bin/ps", "-ww", "-axo", "args="], capture_output=True, text=True, check=False).stdout  # noqa: S603
            found = [line for line in listing.splitlines() if scratch in line and "ps -ww" not in line]
            if not found:
                break
            time.sleep(0.1)
        return found

    @staticmethod
    def terms(stand_in: Path) -> list[str]:
        """One line for each TERM that the pull received."""
        log = stand_in.parent / "term.log"
        return log.read_text().splitlines() if log.exists() else []

    def watch_pull(self, stand_in: Path) -> int:
        """The pull's pid, once the pull has started, and an end of the test that kills it if it is still there."""
        pid = int((stand_in.parent / "pull.pid").read_text())
        self.addCleanup(self.kill_quietly, pid)
        return pid

    def signal_shell(self, stand_in: Path, count: int, gap: float) -> threading.Thread:
        """Send TERM to the task's shell ``count`` times, ``gap`` seconds apart, once the pull has started, while the test waits for the run."""

        def send() -> None:
            marker = stand_in.parent / "shell.pid"
            for _ in range(300):
                if marker.exists() and marker.read_text().strip():
                    break
                time.sleep(0.1)
            pid = int(marker.read_text())
            for index in range(count):
                if index:
                    time.sleep(gap)
                os.kill(pid, signal.SIGTERM)

        thread = threading.Thread(target=send)
        thread.start()
        self.addCleanup(thread.join)
        return thread

    def test_a_pull_deadline_that_leaves_no_time_for_the_shells_own_end_is_refused_before_any_docker_call(self) -> None:
        reserve = self.pull_numbers()["reserve"]
        for deadline in (3, reserve):
            with self.subTest(deadline=deadline), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                stand_in, code, output = self.ignoring_run(folder, deadline)
                made = self.parent(folder).exists()
                self.assertNotEqual(0, code, output)
                self.assertIn(f"compose_stack_pull_deadline_seconds must be more than {reserve}", output)
                self.assertEqual([], calls(stand_in))
                self.assertFalse(made)
                self.assertNotIn("expected time frame", output, "Ansible's own timeout ended the task: the role's own end did not fit inside it")

    def test_a_pull_that_runs_past_its_deadline_is_ended_by_the_task_with_a_fixed_message_and_its_folder_is_removed(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            (stand_in.parent / "hang_pull").write_text("")
            deadline = self.pull_numbers()["reserve"] + 1
            code, output = run_tasks("pull_images.yml", values | {"compose_stack_pull_deadline_seconds": deadline})
            left = os.listdir(self.parent(folder))
        self.assertNotEqual(0, code, output)
        self.assertIn(f"the image pull ran past its deadline of {deadline} seconds", output)
        self.assertEqual([], left)
        self.assertNotIn(self.TOKEN, output)

    def test_a_pull_that_ignores_term_is_killed_with_its_group_before_the_folder_goes_and_the_deadline_is_named_inside_ansibles_timeout(self) -> None:
        deadline = self.pull_numbers()["reserve"] + 5
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, code, output = self.ignoring_run(folder, deadline)
            left = os.listdir(self.parent(folder))
            pid = self.watch_pull(stand_in)
            gone = self.is_gone(pid, tries=1)
            early = (stand_in.parent / "folder_gone_early").exists()
            terms = self.terms(stand_in)
        self.assertNotEqual(0, code, output)
        self.assertIn(f"the image pull ran past its deadline of {deadline} seconds", output)
        self.assertNotIn("expected time frame", output, "Ansible's own timeout ended the task before the role's own end")
        self.assertTrue(gone, "the pull was still there when the task returned: one TERM is not enough")
        self.assertFalse(early, "the folder was removed while the pull still ran")
        self.assertEqual([], left, "the folder was still there when the task returned")
        self.assertEqual(["term"], terms, "the group got TERM once and then KILL")
        self.assertNotIn(self.TOKEN, output)

    def test_a_pull_that_ends_on_the_term_signal_is_not_held_for_the_whole_grace(self) -> None:
        """A run that ends on TERM takes about the time of a run that ends by itself, plus the one second of the deadline, and not the grace on top."""
        numbers = self.pull_numbers()
        times = {}
        for marker in ("none", "hang_pull"):
            with tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                stand_in, values = self.prepare_pull(folder)
                if marker != "none":
                    (stand_in.parent / marker).write_text("")
                started = time.monotonic()
                run_tasks("pull_images.yml", values | {"compose_stack_pull_deadline_seconds": numbers["reserve"] + 1})
                times[marker] = time.monotonic() - started
        self.assertLess(times["hang_pull"], times["none"] + numbers["grace"] - 2, str(times))

    def test_a_cancelled_task_keeps_the_login_folder_until_the_client_that_ignores_term_is_reaped(self) -> None:
        deadline = self.pull_numbers()["reserve"] + 20
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            (stand_in.parent / "ignore_term_pull").write_text("")
            self.signal_shell(stand_in, 1, 0)
            code, output = run_tasks("pull_images.yml", values | {"compose_stack_pull_deadline_seconds": deadline})
            left = os.listdir(self.parent(folder))
            pid = self.watch_pull(stand_in)
            gone = self.is_gone(pid, tries=1)
            early = (stand_in.parent / "folder_gone_early").exists()
            terms = self.terms(stand_in)
        self.assertNotEqual(0, code, output)
        self.assertFalse(early, "the folder was removed while the client was still alive on the signal path")
        self.assertTrue(gone, "the client was still there when the task returned")
        self.assertEqual([], left)
        self.assertEqual(["term"], terms)

    def test_a_second_term_during_the_cleanup_changes_nothing_and_the_cleanup_runs_once(self) -> None:
        deadline = self.pull_numbers()["reserve"] + 20
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            (stand_in.parent / "ignore_term_pull").write_text("")
            self.signal_shell(stand_in, 2, 1.5)
            code, output = run_tasks("pull_images.yml", values | {"compose_stack_pull_deadline_seconds": deadline})
            left = os.listdir(self.parent(folder))
            pid = self.watch_pull(stand_in)
            gone = self.is_gone(pid, tries=1)
            early = (stand_in.parent / "folder_gone_early").exists()
            terms = self.terms(stand_in)
        self.assertNotEqual(0, code, output)
        self.assertTrue(gone, "a second TERM interrupted the cleanup and left the client")
        self.assertEqual([], left, "a second TERM interrupted the cleanup and left the folder")
        self.assertFalse(early)
        self.assertEqual(["term"], terms, "the cleanup ran more than once")

    def test_a_killed_shell_leaves_its_watchdog_to_kill_the_pull_group_and_remove_the_folder_after_the_client_is_gone(self) -> None:
        deadline = self.pull_numbers()["reserve"] + 20
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, code, output = self.ignoring_run(folder, deadline, "kill_shell")
            pid = self.watch_pull(stand_in)
            gone = self.is_gone(pid, tries=300)
            for _ in range(50):
                left = os.listdir(self.parent(folder))
                if not left:
                    break
                time.sleep(0.1)
            early = (stand_in.parent / "folder_gone_early").exists()
            terms = self.terms(stand_in)
        self.assertNotEqual(0, code, output)
        self.assertTrue(gone, "nothing killed the pull group after its shell was killed")
        self.assertEqual([], left, "nothing removed the folder after its shell was killed")
        self.assertFalse(early, "the folder was removed while the client still ran")
        self.assertEqual(["term"], terms)

    def test_a_pull_that_survives_kill_keeps_its_login_folder_fails_with_a_fixed_message_and_the_watchdog_removes_the_folder_once_the_client_is_gone(
        self,
    ) -> None:
        deadline = self.pull_numbers()["reserve"] + 5
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            (stand_in.parent / "ignore_term_pull").write_text("")
            swallow = folder / "swallow_kill.sh"
            swallow.write_text('kill() { case "$*" in "-s KILL -- -$pull") return 0 ;; esac; builtin kill "$@"; }\n')
            code, output = run_tasks("pull_images.yml", values | {"compose_stack_pull_deadline_seconds": deadline}, environment={"BASH_ENV": str(swallow)})
            pid = self.watch_pull(stand_in)
            alive = not self.is_gone(pid, tries=1)
            left = os.listdir(self.parent(folder))
            early = (stand_in.parent / "folder_gone_early").exists()
            os.kill(pid, signal.SIGKILL)
            for _ in range(150):
                after = os.listdir(self.parent(folder))
                if not after:
                    break
                time.sleep(0.1)
        self.assertNotEqual(0, code, output)
        self.assertIn("the image pull could not be stopped", output)
        self.assertNotIn("ran past its deadline", output, "the deadline message hid that the pull could not be stopped")
        self.assertTrue(alive, "the injected KILL failure did not leave the client alive: the case proves nothing")
        self.assertEqual(1, len(left), "the folder was removed while the client was alive")
        self.assertFalse(early, "the folder was removed while the client was alive")
        self.assertNotIn(self.TOKEN, output)
        self.assertNotIn(left[0], output)
        self.assertEqual([], after, "the watchdog did not remove the folder once the client was gone")

    def test_a_login_folder_that_cannot_be_removed_fails_the_task_with_a_fixed_message(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            failing = folder / "failing_rm.sh"
            failing.write_text('rm() { case "$*" in *login.*) return 1 ;; esac; command rm "$@"; }\n')
            code, output = run_tasks("pull_images.yml", values, environment={"BASH_ENV": str(failing)})
            left = os.listdir(self.parent(folder))
            running = self.running_from(scratch)
        self.assertNotEqual(0, code, output)
        self.assertIn("the pull's login folder could not be removed", output)
        self.assertEqual(1, len(left), "the injected removal failure left no folder: the case proves nothing")
        self.assertNotIn(left[0], output)
        self.assertNotIn(self.TOKEN, output)
        self.assertEqual([], running, "the task left a process of its own")

    @staticmethod
    def is_gone(pid: int, tries: int = 50) -> bool:
        for _ in range(tries):
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return True
            time.sleep(0.1)
        return False

    @staticmethod
    def kill_quietly(pid: int) -> None:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)

    def test_the_process_list_that_the_pull_takes_holds_nothing_from_outside_the_runs_process_groups(self) -> None:
        outsider = subprocess.Popen(["/bin/sleep", "4711"], start_new_session=True)  # noqa: S603 - a process in a session of its own, to prove the list is scoped
        self.addCleanup(outsider.wait)
        self.addCleanup(outsider.kill)
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            code, output = run_tasks("pull_images.yml", values)
            listing = (stand_in.parent / "ps.log").read_text()
        self.assertEqual(0, code, output)
        self.assertNotIn("sleep 4711", listing, "a process outside the run's groups is in the list")
        self.assertIn(self.PULL_CALL, listing)

    def test_a_second_run_changes_nothing_on_the_host_and_runs_the_same_pull(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            first, _ = run_tasks("pull_images.yml", values)
            code, output = run_tasks("pull_images.yml", values)
            left = os.listdir(self.parent(folder))
            count = len(calls(stand_in))
        self.assertEqual((0, 0), (first, code), output)
        self.assertRegex(output, CHANGED_NONE)
        self.assertEqual(4, count)
        self.assertEqual([], left)

    def test_a_service_list_that_holds_only_the_storage_services_is_refused_so_the_pull_never_names_no_service(self) -> None:
        """``docker compose pull`` with no service name pulls every image, AIStor's too."""
        with tempfile.TemporaryDirectory() as scratch:
            stand_in, values = self.prepare_pull(Path(scratch))
            (stand_in.parent / "services.txt").write_text("aistor\n")
            code, output = run_tasks("pull_images.yml", values)
            logged = calls(stand_in)
        self.assertNotEqual(0, code, output)
        self.assertIn("the Compose files name no service to pull", output)
        self.assertEqual([self.LIST_CALL], logged)

    def test_an_empty_path_or_a_stored_value_in_the_wrong_form_stops_the_deploy_before_any_write_and_leaves_no_file(self) -> None:
        cases = {"empty path": None, "wrong form": "not a docker hub token", "white space only": "  "}
        for label, stored in cases.items():
            with self.subTest(case=label), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                stand_in, values = self.prepare_pull(folder, stored=stored)
                code, output = run_tasks("pull_images.yml", values)
                self.assertNotEqual(0, code)
                self.assertEqual([], self.pulls(stand_in), "no pull at all")
                self.assertFalse(self.parent(folder).exists(), "nothing was written, not even the parent")
                self.assertNotIn(self.TOKEN, output)
                self.assertNotIn("not a docker hub token", output)

    def test_a_policy_that_does_not_let_the_deploy_consumer_read_stops_the_deploy_before_any_docker_call(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            stand_in, values = self.prepare_pull(folder)
            # The login of another consumer's role is not accepted: the secret ID file holds a text that the server does not know.
            (folder / "secrets" / "openbao" / "deploy.secret_id").write_text("some-other-login")
            code, output = run_tasks("pull_images.yml", values)
            logged = self.pulls(stand_in)
        self.assertNotEqual(0, code)
        self.assertEqual([], logged)
        self.assertNotIn(self.TOKEN, output)
        self.assertIn("the login of role deploy was refused", output)

    def test_an_unset_user_setting_is_refused_by_name_before_any_read_or_docker_call(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            stand_in, values = self.prepare_pull(Path(scratch))
            values["compose_stack_registry_user"] = ""
            code, output = run_tasks("pull_images.yml", values)
        self.assertNotEqual(0, code)
        self.assertIn("set compose_stack_registry_user", output)
        self.assertNotIn("Read the registry token", output)
        self.assertEqual([], calls(stand_in))

    def test_the_task_file_runs_no_docker_login_or_logout_and_hands_the_token_from_a_hidden_read_to_the_shell_without_a_file(self) -> None:
        text = (ROLE / "tasks" / "pull_images.yml").read_text()
        code = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
        for word in (
            "login'",
            "logout'",
            "docker login",
            "docker logout",
            "slurp",
            "b64decode",
            "--password",
            "registry_token_file",
            "fetch_external",
            "dest:",
        ):
            self.assertNotIn(word, code)
        parsed: Any = load_yaml(text)
        tasks = parsed[1]["block"]
        pull = next(task for task in tasks if "ansible.builtin.shell" in task)
        self.assertEqual("{{ openbao_external_read.value }}", pull["ansible.builtin.shell"]["stdin"])
        self.assertTrue(pull.get("no_log"))
        reading: Any = load_yaml((ROLES / "openbao" / "tasks" / "read_external.yml").read_text())
        self.assertEqual(1, len(reading))
        self.assertTrue(reading[0].get("no_log"), "the read of the token is hidden")
        self.assertEqual("openbao_external_read", reading[0]["register"])
        self.assertNotIn("compose_stack_registry_token_file", (staged_ansible() / "group_vars" / "all.yml").read_text())


class SourceCoverageTest(unittest.TestCase):
    def test_a_path_is_held_by_a_source_that_is_it_or_a_folder_above_it_and_not_by_a_sibling_with_the_same_prefix(self) -> None:
        sources = ["spark", "tests/fixtures/vitaldb"]
        self.assertEqual(set(), uncovered({"spark", "spark/Dockerfile", "tests/fixtures/vitaldb/release.json", "tests/fixtures/vitaldb"}, sources))
        self.assertEqual(
            {"tests", "tests/fixtures", "tests/fixtures/vitaldb2/release.json", "tests/other.json", "sparkle/x"},
            uncovered({"tests", "tests/fixtures", "tests/fixtures/vitaldb2/release.json", "tests/other.json", "sparkle/x"}, sources),
        )

    def test_the_paths_that_a_dockerfile_copies_are_found_with_their_full_path(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            dockerfile = Path(scratch) / "Dockerfile"
            dockerfile.write_text("FROM scratch\nCOPY a/b.txt /x/\nCOPY --from=other c /y\nCOPY scripts/ingestion \\\n  /z\n")
            found = copied_paths(dockerfile)
        self.assertEqual({"a/b.txt", "scripts/ingestion"}, found)


def from_contexts(dockerfile: Path) -> set[str]:
    """The named build contexts that a Dockerfile copies from: every ``COPY --from=<name>`` whose name is neither an image nor a stage of the file."""
    text = dockerfile.read_text()
    stages = set(re.findall(r"(?im)^FROM\s.*\sAS\s+(\S+)\s*$", text))
    return {name for name in re.findall(r"--from=(\S+)", text) if ":" not in name and "@" not in name and name not in stages}


def copied_paths(dockerfile: Path) -> set[str]:
    """Each path that a Dockerfile copies from its build context, without a trailing slash."""
    lines = dockerfile.read_text().replace("\\\n", " ").splitlines()
    copied = [line.split()[1:-1] for line in lines if line.startswith("COPY ") and "--from=" not in line]
    return {source.rstrip("/") for sources in copied for source in sources}


def uncovered(paths: set[str], sources: list[str]) -> set[str]:
    """The paths that no source of the image holds: a source holds itself and every path below it, and a sibling that only shares its prefix is not held."""
    return {path for path in paths if not any(path == source or path.startswith(source + "/") for source in sources)}


class BuiltImagesTest(unittest.TestCase):
    def test_a_staged_service_file_that_names_an_image_outside_the_catalog_fails_the_catalog_check_when_the_work_tree_copy_is_restored(self) -> None:
        name = "test_the_images_the_publish_command_builds_are_the_project_images_that_the_service_files_name_and_each_dockerfile_is_in_its_sources"
        with tempfile.TemporaryDirectory() as scratch, staged_repository(Path(scratch)) as ansible:
            loki = ansible.parent / "compose" / "services" / "loki.yml"
            original = loki.read_text()
            written = original.split("    image: ", 1)[1].split("\n", 1)[0]
            track(loki, original.replace(f"    image: {written}\n", "    image: ${IMAGE_PLANTED:?render the image pins first}\n", 1))
            loki.write_text(original)
            with self.assertRaises(AssertionError) as failed:
                getattr(BuiltImagesTest(name), name)()
        self.assertIn("IMAGE_PLANTED", str(failed.exception))

    def test_the_images_the_publish_command_builds_are_the_project_images_that_the_service_files_name_and_each_dockerfile_is_in_its_sources(self) -> None:
        built: Any = load_variable(staged_ansible() / "group_vars" / "all.yml", "compose_stack_built_images")
        named = set()
        for service_file in sorted((staged_ansible().parent / "compose" / "services").glob("*.yml")):
            document: Any = load_yaml(service_file.read_text())
            (service,) = document["services"].values()
            if str(service["image"]).startswith("${IMAGE_"):
                named.add(str(service["image"]).split(":")[0].removeprefix("${"))
        self.assertTrue(named)
        self.assertEqual(named, {"IMAGE_" + image["name"].upper() for image in built})
        for image in built:
            context = image.get("context", image["sources"][0])
            dockerfile = image.get("dockerfile", f"{context}/Dockerfile")
            with self.subTest(image=image["tag"]):
                self.assertEqual(set(), uncovered({dockerfile}, image["sources"]))
                self.assertTrue((staged_ansible().parent / dockerfile).is_file())
                self.assertTrue(context == "." or context in image["sources"])
                self.assertTrue(all(re.fullmatch(SOURCE_PATH, source) for source in image["sources"]), image["sources"])
                self.assertEqual(from_contexts(staged_ansible().parent / dockerfile), set(image.get("build_contexts", {})))
                if context == ".":
                    self.assertEqual(set(), uncovered(copied_paths(staged_ansible().parent / dockerfile), image["sources"]))
                self.assertTrue(set(image.get("build_contexts", {}).values()) <= set(image["sources"]))

    def test_the_spark_image_stages_the_release_pin_folder_of_tests_and_no_other_file_of_tests(self) -> None:
        images: Any = load_variable(staged_ansible() / "group_vars" / "all.yml", "compose_stack_built_images")
        sources = {image["name"]: image["sources"] for image in images}
        self.assertEqual(["tests/fixtures/vitaldb"], [source for source in sources["spark"] if source.split("/")[0] == "tests"])
        self.assertEqual(["spark", "scripts", "replay", "casefile", "features"], [source for source in sources["spark"] if source.split("/")[0] != "tests"])
        self.assertEqual(
            ["orchestration", "scripts", "compose", "spark", "tests/fixtures/vitaldb", "ansible/roles/secret_files/module_utils"], sources["dagster"]
        )
        self.assertEqual(["replay", "casefile", "scripts", "features", "tests"], sources["replay"])
        self.assertTrue((staged_ansible().parent / "tests" / "fixtures" / "vitaldb" / "release.json").is_file())

    def test_the_dagster_image_gets_the_scripts_and_compose_folders_and_the_spark_image_is_built_from_the_folder_above_its_dockerfile(self) -> None:
        images: Any = load_variable(staged_ansible() / "group_vars" / "all.yml", "compose_stack_built_images")
        built = {image["name"]: image for image in images}
        self.assertEqual(
            {
                "stack_scripts": "scripts",
                "stack_compose": "compose",
                "stack_spark": "spark",
                "stack_fixtures": "tests/fixtures/vitaldb",
                "stack_shared_checks": "ansible/roles/secret_files/module_utils",
            },
            built["dagster"]["build_contexts"],
        )
        self.assertIn("tests/fixtures/vitaldb", built["dagster"]["sources"])
        self.assertEqual(("spark/Dockerfile", "."), (built["spark"]["dockerfile"], built["spark"]["context"]))
        self.assertEqual("surgical-risk-spark:4.1.4", built["spark"]["tag"])


if __name__ == "__main__":
    unittest.main()

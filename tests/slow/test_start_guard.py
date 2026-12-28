"""The shared Compose start guard (``scripts/stack/guard/compose_guard.py``) through the real ``ansible-playbook``, the role's real ``start.yml``, the
start module (``compose_stack/library/compose_start.py``) and the real Compose, and through the group command (``python -m scripts.stack.groups up``), on
a synthetic project or the deploy's own Compose tree in a scratch folder.

Each start renders the project with Compose under an empty environment, checks it, saves the resolved model and starts services from those bytes in
one call; the checks cover every mount source (secret and config files, bind folders and files, bind volumes' folders) of the services that Compose
itself selects. A stand-in ``docker`` in the pattern of ``tests/slow/test_compose_stack_start.py`` logs every call, hands each ``config`` call to the
real Docker (Compose answers the render and the selection itself), keeps the standard input of each ``up`` (the bytes that the start hands Compose) and
answers the other calls from small files of the case. The project's root file includes its services from a file in a subfolder, as the deploy's does.
Each case plants one fault in the secret files, the mounts, the settings files, the Compose files, the play's environment or the play itself, in the
forms of the reviewer's probes, and shows that no ``up`` runs and that the fixed message names no path, setting or content. One test compares the
Compose files that the guard reads with those that Compose reads, with the real Compose. The values are synthetic.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
import unittest
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from scripts.stack.groups import AISTOR_STATE_NAME
from scripts.stack.guard import compose_guard as guard
from scripts.stack.limits import parse_limits, render_environment
from tests.fast.git_fixture import ROOT
from tests.fast.read_audit import run_tool
from tests.fast.test_start_guard import CLEARED, search_problems
from tests.slow.ansible_support import PLAYBOOK_SECONDS, ansible_command, environment, staged_ansible

REAL_DOCKER = shutil.which("docker", path="/usr/local/bin:/usr/bin:/bin")
PLANTED_CONTENT = "synthetic-guard-content-7f3a91"
PATH_MARKER = "fixture-guard-path-value-0e3c"
PROBE = "GUARD_PROBE_INHERITED"
PROJECT = "guardcase"
DAEMON = "unix:///var/run/docker.sock"
LISTING = "Compose refused to read the project (a setting that it requires is missing or empty, or a Compose file is not valid), so the deploy stops."
TRACKED = staged_ansible().parent / "compose"
ENGINE = staged_ansible().parent / "tests" / "slow" / "engine_stand_in.py"
# The eleven bind volumes of the tracked Compose files, each a local volume whose device is a folder on the host, by the setting that names its folder:
# the nine workload credential folders and the host starter's request and result folders.
ACCESS_VOLUMES = {
    **{
        f"{name.upper()}_ACCESS_DIR": f"workload_access_{name}"
        for name in ("records", "bronze", "silver", "gold", "maintenance", "stream", "orchestrator", "trino", "replay")
    },
    "START_REQUESTS_ACCESS_DIR": "start_requests",
    "START_RESULTS_ACCESS_DIR": "start_results",
}

# Logs whether the inherited probe variable and HOME reached it, then the call; hands each config call to the real Docker with a scratch client folder
# (by --config, so the stand-in adds no setting to Compose's environment);
# keeps the standard input of each up; answers the container list and the start times from the case's files, when it has them.
STAND_IN = r"""#!/bin/sh
PATH=/usr/bin:/bin
here="$(dirname "$0")"
printf '%s %s|%s\n' "${@PROBE@-cleared}" "${HOME-cleared}" "$*" >> "$here/calls.log"
case " $* " in
  *"-guardtrial "*) exec '@PYTHON@' -I '@ENGINE@' "$here" "$@" ;;
  *" config "*) exec '@DOCKER@' --config "$here/docker_config" "$@" ;;
  *" up "*)
    count=$(ls "$here" | grep -c '^up_input_')
    cat > "$here/up_input_$count.json"
    exec '@PYTHON@' -I '@ENGINE@' "$here" "$@" < "$here/up_input_$count.json" ;;
  *" compose "*" start "*)
    if [ -f "$here/start_fails" ]; then printf '%s\n' "$(cat "$here/start_fails")" >&2; exit 3; fi
    exec '@PYTHON@' -I '@ENGINE@' "$here" "$@" ;;
  *" ps --all --no-trunc --quiet "*|*" inspect --type container "*|*" image inspect "*|*" volume inspect "*|*" rm --force "*)
    exec '@PYTHON@' -I '@ENGINE@' "$here" "$@" ;;
  *" network ls "*|*" volume ls "*|*" network rm "*|*" volume rm "*)
    exec '@PYTHON@' -I '@ENGINE@' "$here" "$@" ;;
  *" ps "*" --format json "*) if [ -f "$here/ps.json" ]; then cat "$here/ps.json"; fi ;;
  *" inspect "*) if [ -f "$here/inspect.txt" ]; then cat "$here/inspect.txt"; fi ;;
esac
exit 0
"""


def refusal_text(code: str) -> str:
    """The fixed message of a refusal code, as the guard writes it."""
    return str(guard.refusal(code))


def compose_file(alpha_user: str, beta_file: str = "${BETA_KEY_FILE:?BETA_KEY_FILE is not set}") -> str:
    """The included file of the project. Alpha runs as ``alpha_user`` and needs beta, which names no user (``compose_stack_secret_users`` names its
    owner). Both paths read a required setting (``${NAME:?message}``), so Compose refuses the config when the setting is missing or empty. Alpha reads one
    optional setting with a default (``MODE``), which the deploy leaves to Compose's default."""
    return f"""services:
  alpha:
    image: example.invalid/alpha:1
    user: "{alpha_user}"
    depends_on: [beta]
    secrets: [alpha_key]
    environment:
      MODE: ${{MODE:-plain}}
  beta:
    image: example.invalid/beta:1
    secrets:
      - source: beta_key
        target: /run/secrets/beta_custom
  other:
    image: example.invalid/other:1
    secrets: [other_key]
secrets:
  alpha_key:
    file: ${{SECRETS_DIR:?SECRETS_DIR is not set}}/alpha_key
  beta_key:
    file: {beta_file}
  other_key:
    file: /nonexistent/other_key
"""


def rendered_limits() -> str:
    """The text of limits.env as the deploy renders it from the staged limits file."""
    return render_environment(parse_limits((staged_ansible().parent / "compose" / "limits.yml").read_text()))


def tracked_settings(case: Case) -> dict[str, str]:
    """A synthetic value for every setting that the tracked Compose files read, from Compose's own list: each path setting names a folder of the case,
    each port and figure a number, and each other setting a plain word."""
    result = run_tool(
        str(REAL_DOCKER),
        ["compose", "--project-directory", str(case.compose), "--file", str(case.compose / "compose.yml"), "--env-file", "/dev/null", "config"]
        + ["--variables", "--format", "json"],
        cwd=case.compose,
        env={"PATH": "/usr/local/bin:/usr/bin:/bin", "DOCKER_CONFIG": str(case.stand_in.parent / "docker_config")},
        timeout=30,
        places=[case.folder],
    )
    names = sorted(json.loads(result.stdout or "{}"))
    settings: dict[str, str] = {}
    for name in names:
        if name.startswith("MEM_LIMIT_") or name == "COMPOSE_PROJECT_NAME":
            continue
        if name.endswith(("_PORT", "_GID", "_UID", "_MIB")):
            settings[name] = "20001"
        elif name.startswith("IMAGE_"):
            settings[name] = "example.invalid/synthetic:1"
        elif name.endswith(("_DIR", "_FILE", "_PATH", "_DIRECTORY", "_FOLDER")):
            settings[name] = str(case.secrets)
        else:
            settings[name] = "synthetic"
    return settings


class Case:
    """A scratch folder with the stand-in, the synthetic project, its limits.env and host.env and its secret files, each valid for the start."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        bin_folder = folder / "bin"
        bin_folder.mkdir()
        (bin_folder / "docker_config").mkdir()
        self.stand_in = bin_folder / "docker"
        script = STAND_IN.replace("@DOCKER@", str(REAL_DOCKER)).replace("@PROBE@", PROBE)
        self.stand_in.write_text(script.replace("@PYTHON@", sys.executable).replace("@ENGINE@", str(ENGINE)))
        self.stand_in.chmod(0o755)
        self.compose = folder / "compose"
        (self.compose / "services").mkdir(parents=True)
        self.secrets = folder / "secrets"
        self.secrets.mkdir()
        # A new file takes the group of its folder on macOS and the user's group on Linux; the folder's group is the files' group on both here.
        self.owner = f"{os.getuid()}:{self.secrets.stat().st_gid}"
        self.secret_users = {"beta": self.owner}
        self.extra: dict[str, object] = {}
        self.other = self.secrets / "other_beta"
        for path in (self.secrets / "alpha_key", self.secrets / "beta_key", self.other):
            self.secret(path)
        (self.compose / "compose.yml").write_text(f"name: {PROJECT}\ninclude:\n  - services/project.yml\n")
        self.write_compose(self.owner)
        (self.compose / "limits.env").write_text(rendered_limits())
        self.host_env = {"SECRETS_DIR": str(self.secrets), "BETA_KEY_FILE": str(self.secrets / "beta_key")}
        self.write_host_env(self.host_env)

    def secret(self, path: Path, mode: int = 0o400) -> None:
        path.write_text(PLANTED_CONTENT)
        path.chmod(mode)

    def write_compose(self, alpha_user: str, **beta: str) -> None:
        (self.compose / "services" / "project.yml").write_text(compose_file(alpha_user, **beta))

    @staticmethod
    def env_text(settings: dict[str, str]) -> str:
        return "".join(f"{name}={value}\n" for name, value in settings.items())

    def write_host_env(self, settings: dict[str, str]) -> None:
        (self.compose / "host.env").write_text(self.env_text(settings))

    def marker(self) -> str:
        """A path under the secrets folder that names the path marker and does not exist."""
        return str(self.secrets / PATH_MARKER)

    @property
    def resolved(self) -> Path:
        return self.compose / "resolved.json"

    def variables(self) -> dict[str, object]:
        clean = ["sh", "-c", CLEARED, "compose_stack"]
        command = [str(self.stand_in), "compose", "--project-directory", str(self.compose), "--file", str(self.compose / "compose.yml")]
        settings = ["--env-file", str(self.compose / "limits.env"), "--env-file", str(self.compose / "host.env")]
        return {
            "compose_stack_clean_environment": clean,
            "compose_stack_docker": [*clean, *command, *settings, "--project-name", PROJECT],
            "compose_stack_docker_command": str(self.stand_in),
            "compose_stack_docker_host": DAEMON,
            "compose_stack_compose_directory": str(self.compose),
            "compose_stack_resolved_file": str(self.resolved),
            "compose_stack_owner": str(os.getuid()),
            "compose_stack_group": str(self.secrets.stat().st_gid),
            "compose_stack_project": PROJECT,
            "compose_stack_start_services": ["alpha"],
            "compose_stack_start_deadline_seconds": 60,
            "compose_stack_health_deadline_seconds": 30,
            "compose_stack_secret_users": self.secret_users,
            "compose_stack_start_root_owner": "0:0",
            **self.extra,
        }

    def log(self) -> list[tuple[str, str]]:
        path = self.stand_in.parent / "calls.log"
        lines = path.read_text().splitlines() if path.exists() else []
        return [(flags, call) for flags, _, call in (line.partition("|") for line in lines)]

    def calls(self) -> list[str]:
        return [call for _, call in self.log()]

    def ups(self) -> list[str]:
        """The real project's creates; the trial project's are ``trial_ups``."""
        return [line for line in self.calls() if " up " in f" {line} " and "-guardtrial " not in line]

    def trial_ups(self) -> list[str]:
        return [line for line in self.calls() if " up " in f" {line} " and "-guardtrial " in line]

    def trial_left(self) -> list[str]:
        """What the trial project left in the stand-in engine: containers, networks and volumes."""
        state = self.engine()
        names = [key for key, value in state["containers"].items() if value["Config"]["Labels"]["com.docker.compose.project"].endswith("-guardtrial")]
        names += [name for name, owner in (state.get("networks") or {}).items() if owner.endswith("-guardtrial")]
        names += [name for name in state.get("volumes") or {} if "-guardtrial_" in name]
        return names

    def starts(self) -> list[str]:
        """The services of each start that reached the stand-in engine, one line for each start."""
        path = self.stand_in.parent / "started.log"
        return path.read_text().splitlines() if path.exists() else []

    def engine(self) -> dict[str, Any]:
        path = self.stand_in.parent / "engine.json"
        return json.loads(path.read_text()) if path.exists() else {"containers": {}, "counter": 0}

    def up_inputs(self) -> list[bytes]:
        return [(self.stand_in.parent / f"up_input_{index}.json").read_bytes() for index in range(len(self.ups()))]

    def run(
        self,
        before: Sequence[dict[str, object]] = (),
        ansible: Path | None = None,
        *,
        play_environment: dict[str, str] | None = None,
        verbosity: str = "-v",
        tasks_from: str = "start.yml",
        ignored_block: bool = False,
    ) -> tuple[int, str]:
        """Run the tasks ``before`` (the deploy's own writes of host.env), then ``tasks_from`` of the role in ``ansible`` (the staged snapshot's by
        default), under the play environment ``play_environment``, at ``verbosity`` (empty for Ansible's default). With ``ignored_block`` the include
        stands in a block with ``ignore_errors`` after a task of its own, the reviewer's form."""
        roles = (ansible or staged_ansible()) / "roles"
        work = self.folder / "play"
        work.mkdir(exist_ok=True)
        playbook = work / "check.json"
        include: dict[str, object] = {"ansible.builtin.include_role": {"name": str(roles / "compose_stack"), "tasks_from": tasks_from}}
        if ignored_block:
            note = {"name": "Read progress note", "ansible.builtin.debug": {"msg": "Checking services"}}
            include = {"name": "Synthetic block", "ignore_errors": True, "block": [note, include]}
        play = {"hosts": "localhost", "connection": "local", "gather_facts": False, "environment": play_environment or {}, "tasks": [*before, include]}
        playbook.write_text(json.dumps([play]))
        result = ansible_command(
            "ansible-playbook",
            [*([verbosity] if verbosity else []), "-i", "localhost,", "--extra-vars", json.dumps(self.variables()), str(playbook)],
            cwd=work,
            env=environment(work, roles),
            timeout=PLAYBOOK_SECONDS,
            places=[self.folder, roles.parent.parent],
            executes=True,
        )
        return result.returncode, result.stdout + result.stderr

    def write_task(self, settings: dict[str, str]) -> dict[str, object]:
        return {"ansible.builtin.copy": {"dest": str(self.compose / "host.env"), "content": self.env_text(settings), "mode": "0600"}}


@unittest.skipIf(REAL_DOCKER is None, "the render asks the real Compose for its config, and this computer has no docker")
class GuardTest(unittest.TestCase):
    def case(self) -> Case:
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        return Case(Path(scratch.name))

    def refused(
        self,
        case: Case,
        code: str,
        before: Sequence[dict[str, object]] = (),
        *,
        play_environment: dict[str, str] | None = None,
        verbosity: str = "-v",
        tasks_from: str = "start.yml",
        hidden: Sequence[str] = (),
        ignored_block: bool = False,
    ) -> str:
        """Run the start and assert that it refused with ``code``, started nothing, left no container that it created and no resolved file."""
        code_seen, output = case.run(before, play_environment=play_environment, verbosity=verbosity, tasks_from=tasks_from, ignored_block=ignored_block)
        if not ignored_block:
            self.assertNotEqual(0, code_seen, "the deploy went on past the check")
        self.assertIn(refusal_text(code), output, "the fixed message is missing")
        self.assertEqual([], case.starts(), "a service started after the check refused")
        self.assertEqual({}, case.engine()["containers"], "a container that this start created is left after its refusal")
        self.assertEqual([], case.trial_left(), "the trial left a container, network or volume after the refusal")
        self.assertFalse(case.resolved.exists(), "a refused start left a resolved file")
        for text in (PLANTED_CONTENT, PATH_MARKER, str(case.secrets), *hidden):
            self.assertNotIn(text, output, "the output holds a secret file's content, a path or a setting")
        return output

    def started(self, case: Case, *, play_environment: dict[str, str] | None = None, verbosity: str = "-v") -> str:
        code, output = case.run(play_environment=play_environment, verbosity=verbosity)
        self.assertEqual(0, code, "the start refused a valid project")
        self.assertEqual(1, len(case.trial_ups()), "the start did not create its trial once")
        self.assertEqual([], case.trial_left(), "the trial left a container, network or volume")
        self.assertEqual(1, len(case.ups()))
        self.assertEqual(1, len(case.starts()))
        for text in (PLANTED_CONTENT, str(case.secrets)):
            self.assertNotIn(text, output, "the output of a start holds a secret file's content or a path")
        return output

    def beta_text(self, case: Case, extra: str) -> None:
        """Add ``extra`` lines to beta's definition in the project's file."""
        project = case.compose / "services" / "project.yml"
        beta = "    image: example.invalid/beta:1\n"
        project.write_text(project.read_text().replace(beta, beta + extra))

    def test_a_valid_project_is_created_checked_and_started_from_the_exact_bytes_of_the_resolved_file(self) -> None:
        case = self.case()
        self.started(case)
        (up,) = case.ups()
        self.assertIn(" --file - ", f" {up} ", "the create reads another Compose file than the one it rendered")
        self.assertIn(" --env-file /dev/null ", f" {up} ", "the create can read a settings file")
        self.assertTrue(up.endswith(" up --no-start -- alpha"), "the create starts the services or names another service")
        self.assertEqual(["alpha beta"], case.starts(), "the start names other services than Compose's selection")
        self.assertEqual([case.resolved.read_bytes()], case.up_inputs(), "the create handed Compose other bytes than the resolved file")
        self.assertEqual(0o600, case.resolved.stat().st_mode & 0o777, "the resolved file is not for its owner alone")
        inspects = [call for call in case.calls() if " inspect --type container " in f" {call} "]
        self.assertEqual(2, len(inspects), "the trial's and the real project's created containers were not each read with one inspect")

    def test_re_reading_the_resolved_file_yields_identical_bytes(self) -> None:
        """Compose writes every $ of the resolved file as $$, so a second read interpolates nothing: Compose's own config of the resolved file, under
        an empty environment and no settings file, is the same bytes (Compose 5.8). The check reads a copy by its path, which Compose loads as it loads
        the standard input of the create."""
        case = self.case()
        self.started(case)
        resolved = case.resolved.read_bytes()
        copy = case.folder / "resolved_copy.json"
        copy.write_bytes(resolved)
        arguments = ["compose", "--project-directory", str(case.compose), "--file", str(copy), "--env-file", "/dev/null", "--project-name", PROJECT]
        result = run_tool(
            str(REAL_DOCKER),
            [*arguments, "--profile", "*", "config", "--format", "json", "--no-env-resolution"],
            cwd=case.compose,
            env={"PATH": "/usr/local/bin:/usr/bin:/bin", "DOCKER_CONFIG": str(case.stand_in.parent / "docker_config")},
            timeout=30,
            places=[case.folder],
        )
        self.assertEqual(0, result.returncode, "Compose refused its own resolved file")
        self.assertEqual(resolved.decode(), result.stdout, "a second read of the resolved file changed it")

    def test_every_docker_call_runs_without_the_inherited_environment_or_home(self) -> None:
        case = self.case()
        self.started(case, play_environment={PROBE: "inherited", "HOME": str(case.secrets)})
        guarded = [flags for flags, call in case.log() if call.startswith("--host ")]
        self.assertTrue(guarded, "the start made no call of the guard")
        self.assertEqual({"cleared cleared"}, set(guarded), "a call of the guard saw a variable of the inherited environment or HOME")

    def test_a_missing_secret_file_is_refused_after_the_create(self) -> None:
        case = self.case()
        (case.secrets / "alpha_key").unlink()
        self.refused(case, "mount")
        self.assertEqual((1, 0), (len(case.trial_ups()), len(case.ups())), "the refusal did not come at the trial's create, or the real project was created")

    def test_a_dependency_s_faulty_secret_file_stops_the_start_of_the_service_that_needs_it(self) -> None:
        """The start names alpha alone; Compose creates beta with it, so beta's container is checked too."""
        for label in ("directory", "link", "mode", "another group", "root instead of its named owner"):
            with self.subTest(label):
                case = self.case()
                beta = case.secrets / "beta_key"
                if label == "directory":
                    beta.unlink()
                    beta.mkdir(mode=0o700)
                elif label == "link":
                    beta.unlink()
                    beta.symlink_to(case.other)
                elif label == "mode":
                    beta.chmod(0o440)
                elif label == "another group":
                    case.secret_users = {"beta": f"{os.getuid()}:{case.secrets.stat().st_gid + 1}"}
                else:
                    case.secret_users = {}
                self.refused(case, "mount")

    def test_a_secret_file_of_another_user_than_the_service_s_is_refused(self) -> None:
        case = self.case()
        case.write_compose(f"{os.getuid() + 1}:{case.secrets.stat().st_gid}")
        self.refused(case, "mount")

    def test_a_setting_that_host_env_reads_from_elsewhere_stops_the_deploy_before_compose_reads_it(self) -> None:
        """The reviewer's forms: host.env reads DOCKER_CONFIG, HOME or another setting, an unset reference or a quoted $NAME; host.env holds plain
        values only."""
        for label, value in (
            ("DOCKER_CONFIG", "$DOCKER_CONFIG/beta_key"),
            ("HOME", "$HOME/beta_key"),
            ("a fallback", "${OTHER_PATH:-@MARKER@}"),
            ("an unset reference", "$OTHER_PATH"),
            ("a quoted $NAME", "'@SECRETS@/beta$REVIEW_NAME'"),
        ):
            with self.subTest(label):
                case = self.case()
                config_folder = case.stand_in.parent / "docker_config"
                case.secret(config_folder / "beta_key")
                value = value.replace("@MARKER@", case.marker()).replace("@SECRETS@", str(case.secrets))
                case.write_host_env(case.host_env | {"BETA_KEY_FILE": value})
                environment = {"DOCKER_CONFIG": str(config_folder), "HOME": str(case.secrets), "REVIEW_NAME": "_replacement"}
                self.refused(case, "settings", play_environment=environment, hidden=("REVIEW_NAME",))
                self.assertEqual([], [call for call in case.calls() if " config " in f" {call} "], "Compose read a host.env that is not plain")

    def test_a_value_across_lines_that_holds_an_assignment_stops_the_deploy(self) -> None:
        case = self.case()
        case.write_host_env({"SECRETS_DIR": case.host_env["SECRETS_DIR"], "UNRELATED": f"'first\nBETA_KEY_FILE={case.host_env['BETA_KEY_FILE']}\nlast'"})
        self.refused(case, "settings")

    def test_a_required_setting_that_host_env_does_not_set_or_sets_empty_stops_the_render(self) -> None:
        """Missing from host.env, supplied by the play's environment only, empty, or emptied by a last duplicate: Compose, with an empty environment,
        refuses the required ``${NAME:?message}`` of a secret's path, before anything is created."""
        for label in ("missing", "the inherited environment", "empty", "an empty last duplicate"):
            with self.subTest(label):
                case = self.case()
                play_environment = None
                if label in ("missing", "the inherited environment"):
                    case.write_host_env({"SECRETS_DIR": case.host_env["SECRETS_DIR"]})
                    play_environment = {"BETA_KEY_FILE": case.host_env["BETA_KEY_FILE"]} if label == "the inherited environment" else None
                elif label == "empty":
                    case.write_host_env(case.host_env | {"BETA_KEY_FILE": ""})
                else:
                    with (case.compose / "host.env").open("a") as handle:
                        handle.write("BETA_KEY_FILE=\n")
                self.refused(case, "render", play_environment=play_environment)
                self.assertEqual([], case.ups(), "Compose created containers from a project that it refused to render")

    def test_an_environment_value_that_another_file_gives_is_refused_after_the_create(self) -> None:
        """Round 30's forms: an include's env_file gives alpha's MODE another value, an extends file gives alpha a variable of its own, and a Docker
        client variable fills a value. Each reaches the created container, which holds a value that no settings file, image or own file gives."""
        for label in ("an include's env_file", "an extends file", "a Docker client variable"):
            with self.subTest(label):
                case = self.case()
                project = case.compose / "services" / "project.yml"
                if label == "an include's env_file":
                    (case.compose / "settings.env").write_text("MODE=other\n")
                    (case.compose / "compose.yml").write_text(f"name: {PROJECT}\ninclude:\n  - path: services/project.yml\n    env_file: settings.env\n")
                elif label == "an extends file":
                    (case.compose / "extra").mkdir()
                    (case.compose / "extra" / "other.yml").write_text("services:\n  base:\n    environment:\n      REVIEW_KEY: review_value\n")
                    text = project.read_text().replace(
                        "    depends_on: [beta]\n", "    depends_on: [beta]\n    extends: {file: ../extra/other.yml, service: base}\n"
                    )
                    project.write_text(text)
                else:
                    project.write_text(project.read_text().replace("MODE: ${MODE:-plain}", "MODE: ${DOCKER_CLI_PLUGIN_ORIGINAL_CLI_COMMAND:-plain}"))
                self.refused(case, "environment")
                self.assertEqual((1, 0), (len(case.trial_ups()), len(case.ups())), "the refusal did not come at the trial's create")

    def test_a_label_file_is_refused_after_the_create(self) -> None:
        case = self.case()
        (case.compose / "services" / "labels.env").write_text("review.label=review_value\n")
        self.beta_text(case, "    label_file: [labels.env]\n")
        self.refused(case, "labels")

    def test_volumes_from_is_refused_after_the_create(self) -> None:
        case = self.case()
        self.beta_text(case, "    volumes_from: [other]\n")
        self.refused(case, "volume")

    def test_two_defaults_of_one_optional_setting_start(self) -> None:
        """The reviewer's finding 5: two legitimate defaults of one optional setting are not a second settings source."""
        case = self.case()
        project = case.compose / "services" / "project.yml"
        project.write_text(project.read_text().replace("      MODE: ${MODE:-plain}\n", "      MODE: ${MODE:-plain}\n      SECOND: ${MODE:-extended}\n"))
        self.started(case)
        alpha = json.loads(case.resolved.read_text())["services"]["alpha"]["environment"]
        self.assertEqual(("plain", "extended"), (alpha["MODE"], alpha["SECOND"]))

    def test_only_the_env_files_that_the_deploy_writes_may_give_a_service_its_environment(self) -> None:
        """host.env, limits.env, caddy/host.env and heavy.env give a container its environment; another env file, a variable with no value (which
        Compose would fill from its caller, in the mapping and the list form) and a service that only an included subfolder defines are refused."""
        listed = "    env_file:\n      - path: ../host.env\n        required: false\n      - ../heavy.env\n      - ../caddy/host.env\n"
        for label, code in (
            ("the listed files", None),
            ("another file", "environment"),
            ("a variable with no value", "environment"),
            ("a variable with no value in the list form", "environment"),
            ("a service in an included subfolder", "environment"),
        ):
            with self.subTest(label):
                case = self.case()
                (case.compose / "heavy.env").write_text("HEAVY_MEMORY_MIB=1024\n")
                (case.compose / "caddy").mkdir()
                (case.compose / "caddy" / "host.env").write_text("TS_ADDRESS=192.0.2.10\n")
                project = case.compose / "services" / "project.yml"
                if label == "the listed files":
                    self.beta_text(case, listed)
                elif label == "another file":
                    (case.compose / "services" / "extra.env").write_text("EXTRA=1\n")
                    self.beta_text(case, "    env_file: [extra.env]\n")
                elif label == "a variable with no value":
                    project.write_text(project.read_text().replace("      MODE: ${MODE:-plain}\n", "      MODE: ${MODE:-plain}\n      DOCKER_CONFIG:\n"))
                elif label == "a variable with no value in the list form":
                    self.beta_text(case, "    environment:\n      - DOCKER_CONFIG\n")
                else:
                    part = case.compose / "services" / "part"
                    part.mkdir()
                    (part / "child.yml").write_text(project.read_text())
                    project.write_text("include:\n  - path: part/child.yml\n")
                play_environment = {"DOCKER_CONFIG": str(case.secrets)}
                if code is None:
                    self.started(case, play_environment=play_environment)
                else:
                    self.refused(case, code, play_environment=play_environment)

    def tracked(self, case: Case, **settings: str) -> None:
        """Replace the case's project with the deploy's own Compose tree, with synthetic settings for every setting that it reads (each folder setting
        names the case's secrets folder) and the files that the deploy writes beside it."""
        shutil.rmtree(case.compose)
        shutil.copytree(TRACKED, case.compose)
        (case.compose / "limits.env").write_text(rendered_limits())
        (case.compose / "heavy.env").write_text("HEAVY_MEMORY_MIB=1024\n")
        (case.compose / "caddy" / "host.env").write_text("TS_ADDRESS=192.0.2.10\nTS_HOST_NAME=synthetic\n")
        case.write_host_env(tracked_settings(case) | settings)

    def test_the_tracked_compose_files_start_kafka_and_refuse_an_env_file_that_the_deploy_does_not_write(self) -> None:
        """The deploy's own Compose tree: Kafka (no host bind and no secret file, so it starts on any test computer) starts with its environment
        filled from host.env; an env_file of Kafka that the deploy does not write gives a value that no source gives, and is refused."""
        for label in ("tracked", "another env file"):
            with self.subTest(label):
                case = self.case()
                self.tracked(case)
                case.extra["compose_stack_start_services"] = ["kafka"]
                if label == "another env file":
                    kafka = case.compose / "services" / "kafka.yml"
                    kafka.write_text(kafka.read_text().replace("    environment:\n", "    env_file: [../caddy/other.env]\n    environment:\n", 1))
                    (case.compose / "caddy" / "other.env").write_text("TS_ADDRESS=192.0.2.99\n")
                    self.refused(case, "environment")
                else:
                    self.started(case)
                    self.assertTrue(case.ups()[0].endswith(" -- kafka"), "the create does not name kafka after --")

    def test_each_of_the_eleven_tracked_bind_volumes_is_checked_by_its_folder(self) -> None:
        """High 2: each tracked bind volume (a local volume with driver_opts type none, o bind and a device) names a folder by a setting of host.env.
        With every folder missing, the start of the services that mount them is refused for a volume, and nothing starts; with every folder
        present, no volume is refused (their other mounts, secret files of users that this computer cannot own, may still refuse)."""
        services = {
            "workload_access_records": "spark_records",
            "workload_access_bronze": "spark_bronze",
            "workload_access_silver": "spark_silver",
            "workload_access_gold": "spark_gold",
            "workload_access_maintenance": "spark_maintenance",
            "workload_access_stream": "spark_stream",
            "workload_access_orchestrator": "dagster_code_location",
            "workload_access_trino": "trino",
            "workload_access_replay": "replay",
            "start_requests": "dagster_code_location",
            "start_results": "dagster_code_location",
        }
        self.assertEqual(set(ACCESS_VOLUMES.values()), set(services))
        self.assertEqual(set(ACCESS_VOLUMES), set(guard.ACCESS_SETTINGS))
        for label in ("missing", "present"):
            with self.subTest(label):
                case = self.case()
                missing = {name: f"{case.marker()}_{name.lower()}" for name in ACCESS_VOLUMES} if label == "missing" else {}
                self.tracked(case, **missing)
                case.extra["compose_stack_start_services"] = sorted(set(services.values()))
                code, output = case.run()
                self.assertNotEqual(0, code)
                self.assertEqual([], case.starts(), "a service started")
                self.assertEqual({}, case.engine()["containers"], "a created container is left")
                self.assertEqual(label == "missing", refusal_text("volume") in output)
                self.assertNotIn(PATH_MARKER, output)

    def test_every_mount_source_of_a_selected_service_is_checked_by_its_root_and_kind(self) -> None:
        """High 2, Medium 3 and round 30 on the synthetic project: beta, which alpha needs, mounts a config file of the Compose folder and a bind
        volume of a workload folder. A missing source, a link, a folder or a FIFO where a file belongs, a folder outside the allowed roots, a device of
        another setting, of another driver form or of a default that host.env does not set each stop the start."""
        for label, code in (
            ("valid", None),
            ("a missing config file", "mount"),
            ("a config file that is a link", "mount"),
            ("a folder in place of the config file", "mount"),
            ("a FIFO in place of the config file", "mount"),
            ("a bind outside the allowed roots", "mount"),
            ("a missing device", "volume"),
            ("a device that is a link", "volume"),
            ("a device that is a file", "volume"),
            ("a device of a setting that names no workload folder", "volume"),
            ("a device with a default that host.env does not set", "volume"),
            ("a device by another driver form", "volume"),
        ):
            with self.subTest(label):
                case = self.case()
                config, device = case.compose / "data.txt", case.folder / "access"
                config.write_text("synthetic\n")
                device.mkdir()
                settings = {"RECORDS_ACCESS_DIR": str(device)}
                variable = "OTHER_DIR" if label == "a device of a setting that names no workload folder" else "RECORDS_ACCESS_DIR"
                access = f"${{{variable}:-/run/synthetic_access}}" if label.endswith("host.env does not set") else f"${{{variable}:?required}}"
                kind = "type: nfs, o: addr=192.0.2.1" if label == "a device by another driver form" else "type: none, o: bind"
                mounts = "    configs: [beta_config]\n    volumes:\n      - synthetic_access:/run/access:ro\n"
                if label == "a bind outside the allowed roots":
                    outside = case.folder / "outside"
                    outside.mkdir()
                    mounts += f"      - {outside}:/outside:ro\n"
                self.beta_text(case, mounts)
                project = case.compose / "services" / "project.yml"
                volume = f"volumes:\n  synthetic_access:\n    driver: local\n    driver_opts: {{{kind}, device: '{access}'}}\n"
                project.write_text(project.read_text() + volume + "configs:\n  beta_config:\n    file: ../data.txt\n")
                if label == "a missing config file":
                    config.unlink()
                elif label == "a config file that is a link":
                    config.rename(case.compose / "data_target.txt")
                    config.symlink_to(case.compose / "data_target.txt")
                elif label == "a folder in place of the config file":
                    config.unlink()
                    config.mkdir()
                elif label == "a FIFO in place of the config file":
                    config.unlink()
                    os.mkfifo(config, mode=0o600)
                elif label == "a missing device":
                    settings["RECORDS_ACCESS_DIR"] = case.marker()
                elif label == "a device that is a link":
                    (case.folder / "access_link").symlink_to(device)
                    settings["RECORDS_ACCESS_DIR"] = str(case.folder / "access_link")
                elif label == "a device that is a file":
                    settings["RECORDS_ACCESS_DIR"] = str(case.secrets / "alpha_key")
                elif label == "a device of a setting that names no workload folder":
                    (case.folder / "other_access").mkdir()
                    settings["OTHER_DIR"] = str(case.folder / "other_access")
                elif label.endswith("host.env does not set"):
                    del settings["RECORDS_ACCESS_DIR"]
                case.write_host_env(case.host_env | settings)
                if code is None:
                    self.started(case)
                else:
                    self.refused(case, code, hidden=(str(case.folder),))

    def test_a_setting_of_docker_s_client_in_the_play_gives_compose_no_value(self) -> None:
        """High 3: Compose runs with an empty environment, so DOCKER_CONFIG of the play (a setting that Docker's client keeps) cannot give a required
        variable its value, in a service's environment or in a mount's path: Compose refuses the render."""
        for label in ("an environment value", "a secret's path"):
            with self.subTest(label):
                case = self.case()
                project = case.compose / "services" / "project.yml"
                if label == "an environment value":
                    text = project.read_text().replace("      MODE: ${MODE:-plain}\n", "      MODE: ${MODE:-plain}\n      CLIENT: ${DOCKER_CONFIG:?required}\n")
                    project.write_text(text)
                else:
                    case.write_compose(case.owner, beta_file="${DOCKER_CONFIG:?required}/beta_key")
                config_folder = case.stand_in.parent / "docker_config"
                case.secret(config_folder / "beta_key")
                self.refused(case, "render", play_environment={"DOCKER_CONFIG": str(config_folder)})

    def test_a_host_env_line_with_a_control_character_stops_the_deploy_before_compose_reads_it(self) -> None:
        for label, ending in (("a carriage return", b"\r\n"), ("a NUL", b"\x00\n"), ("a line separator", "\u2028\n".encode())):
            with self.subTest(label):
                case = self.case()
                case.write_host_env(case.host_env)
                with (case.compose / "host.env").open("ab") as handle:
                    handle.write(b"SYNTHETIC=value" + ending)
                self.refused(case, "settings")
                self.assertEqual([], [call for call in case.calls() if " config " in f" {call} "], "Compose read a host.env with a control character")

    def test_a_linked_env_file_stops_the_deploy_before_compose_reads_it(self) -> None:
        """Round 30: heavy.env, a listed file, is a link to another file; the guard reads no settings file through a link."""
        case = self.case()
        (case.folder / "alternate.env").write_text("REVIEW_KEY=review_value\n")
        (case.compose / "heavy.env").symlink_to(case.folder / "alternate.env")
        self.beta_text(case, "    env_file: [../heavy.env]\n")
        self.refused(case, "settings")
        self.assertEqual([], case.ups(), "Compose created containers with a linked settings file")

    def test_a_service_name_that_starts_with_a_dash_is_refused_and_names_follow_a_double_dash(self) -> None:
        """High 5: a requested name or a service of the Compose files that starts with - is refused (Compose would read it as an option), and the
        create and the start put -- before the names they hand Compose."""
        for label in ("requested", "in the Compose files"):
            with self.subTest(label):
                case = self.case()
                if label == "requested":
                    case.extra["compose_stack_start_services"] = ["-d"]
                else:
                    project = case.compose / "services" / "project.yml"
                    project.write_text(project.read_text().replace("  other:\n", "  -d:\n    image: example.invalid/dash:1\n  other:\n"))
                self.refused(case, "request")
                self.assertEqual([], case.ups())
        case = self.case()
        self.started(case)
        self.assertIn(" -- alpha", case.ups()[0])

    def test_a_missing_required_env_file_refuses_at_the_create_and_leaves_nothing(self) -> None:
        """Medium 1: beta requires heavy.env, a listed file; with it missing, Compose's create fails, so nothing starts and no resolved file stays."""
        case = self.case()
        self.beta_text(case, "    env_file: [../heavy.env]\n")
        self.refused(case, "create")
        (case.compose / "heavy.env").write_text("HEAVY_MEMORY_MIB=1024\n")
        code, output = case.run()
        self.assertEqual(0, code, output[-2000:])
        self.assertEqual((2, 1, 1), (len(case.trial_ups()), len(case.ups()), len(case.starts())), "the second start did not create and start once")

    def test_an_inactive_optional_dependency_that_compose_does_not_select_does_not_block_the_start(self) -> None:
        """Medium 3: the checked services are the ones that Compose itself selects. Alpha's optional dependency gamma is in a profile that is not
        active, so Compose does not create it, and its missing secret file does not stop alpha. A required dependency in a profile that is not active
        makes Compose itself refuse its selection, as its own start would, before anything is created. To name alpha activates the profiles of alpha, so an
        optional gamma of the same profile is created and checked, and its missing secret file stops the start."""
        for label in ("optional", "required", "optional, in a profile of alpha"):
            with self.subTest(label):
                case = self.case()
                project = case.compose / "services" / "project.yml"
                required = "true" if label == "required" else "false"
                needs = "    depends_on:\n      beta: {condition: service_started}\n"
                needs += f"      gamma: {{condition: service_started, required: {required}}}\n"
                gamma = "  gamma:\n    image: example.invalid/gamma:1\n    profiles: [extra]\n    secrets: [gamma_key]\n"
                text = project.read_text().replace("    depends_on: [beta]\n", needs).replace("  other:\n", gamma + "  other:\n")
                if label.endswith("of alpha"):
                    text = text.replace("  alpha:\n", "  alpha:\n    profiles: [extra]\n")
                project.write_text(text + "  gamma_key:\n    file: ${SECRETS_DIR:?SECRETS_DIR is not set}/gamma_key\n")
                if label.endswith("of alpha"):
                    self.refused(case, "mount")
                    self.assertEqual([], case.ups())
                elif label == "optional":
                    self.started(case)
                    self.assertTrue(case.ups()[0].endswith(" -- alpha"))
                else:
                    self.refused(case, "render")
                    self.assertEqual([], case.ups())

    def test_group_up_starts_compose_only_through_the_guard_and_a_missing_mounted_config_stops_it_before_any_start(self) -> None:
        """High 4's runtime route: make group-up runs ``python -m scripts.stack.groups up``, which starts Compose only through the same guard. On the
        deploy's own tree, the workloads' client config missing stops the always-on group with the guard's fixed refusal, no service starts and no
        created container is left."""
        case = self.case()
        self.tracked(case, AWS_CLIENT_CONFIG_FILE=case.marker())
        # group-up asks for the deploy's record of the AIStor step first; this one records no start, so AIStor and the lake services are left out.
        (case.compose / AISTOR_STATE_NAME).write_text("skipped\n")
        root = staged_ansible().parent
        result = run_tool(
            sys.executable,
            ["-m", "scripts.stack.groups", "up", "supporting", "--compose-directory", str(case.compose), "--project", PROJECT, "--available-mib", "1000000"],
            cwd=root,
            env={"PATH": f"{case.stand_in.parent}:/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1"},
            timeout=300,
            places=[case.folder, root],
            checkouts=(ROOT,),
        )
        output = result.stdout + result.stderr
        self.assertEqual(1, result.returncode, output[-2000:])
        self.assertIn(refusal_text("mount"), output)
        self.assertEqual([], case.starts(), "group-up started a service past the guard")
        self.assertEqual({}, case.engine()["containers"], "group-up left a created container")
        self.assertTrue([call for call in case.calls() if " up --no-start " in f" {call} "], "group-up did not create through the guard")
        self.assertNotIn(PATH_MARKER, output)

    def test_a_refused_start_after_a_valid_one_starts_nothing_and_leaves_no_resolved_file(self) -> None:
        """The reviewer's finding 3: a valid start, then a fault, then the start again. Each start renders in its own call, so the second start
        refuses and no older resolved file is left for a later task, also when a block ignores the refusal."""
        case = self.case()
        self.started(case)
        (case.secrets / "beta_key").chmod(0o440)
        (case.stand_in.parent / "engine.json").unlink()
        code, output = case.run()
        self.assertNotEqual(0, code)
        self.assertIn(refusal_text("mount"), output)
        self.assertEqual(1, len(case.starts()), "the second start reached Compose's start")
        self.assertFalse(case.resolved.exists(), "the refused start left the older resolved file")
        case.run(ignored_block=True)
        self.assertEqual(1, len(case.starts()), "an ignored refusal let a start reach Compose")
        self.assertFalse(case.resolved.exists(), "an ignored refusal left a resolved file")

    def test_a_named_service_of_a_profile_starts_and_its_container_is_checked(self) -> None:
        """The reviewer's finding 5 (Medium): the render holds every profile, so a named service of one is selectable, as Compose's own call allows."""
        for label in ("valid", "missing secret"):
            with self.subTest(label):
                case = self.case()
                case.secret(case.secrets / "batch_key")
                project = case.compose / "services" / "project.yml"
                batch = "  batch:\n    image: example.invalid/batch:1\n    profiles: [batch_records]\n    secrets: [batch_key]\nsecrets:\n"
                batch_definition = "  batch_key:\n    file: ${SECRETS_DIR:?SECRETS_DIR is not set}/batch_key\n"
                project.write_text(project.read_text().replace("secrets:\n  alpha_key:", batch + "  alpha_key:").rstrip("\n") + "\n" + batch_definition)
                case.extra["compose_stack_start_services"] = ["batch"]
                case.secret_users = {"beta": case.owner, "batch": case.owner}
                if label == "valid":
                    self.started(case)
                    self.assertTrue(case.ups()[0].endswith(" batch"))
                else:
                    (case.secrets / "batch_key").unlink()
                    self.refused(case, "mount")

    def test_an_except_list_that_leaves_out_every_service_starts_nothing(self) -> None:
        """Compose starts every service for an up that names none, so the start refuses before it creates anything."""
        case = self.case()
        case.extra |= {"compose_stack_start_services": [], "compose_stack_start_except": ["alpha", "beta", "other"]}
        self.refused(case, "nothing_left")
        self.assertEqual([], case.trial_ups(), "a start with every service left out created its trial")
        self.assertEqual([], case.ups(), "a start with every service left out created containers")
        self.assertEqual([], case.starts(), "a start with every service left out started some")

    def test_limits_env_that_differs_from_its_render_or_is_missing_stops_the_deploy(self) -> None:
        for label in ("an extra setting", "missing"):
            with self.subTest(label):
                case = self.case()
                case.write_host_env({"SECRETS_DIR": case.host_env["SECRETS_DIR"]})
                if label == "missing":
                    (case.compose / "limits.env").unlink()
                else:
                    with (case.compose / "limits.env").open("a") as handle:
                        handle.write(f"BETA_KEY_FILE={case.secrets / 'beta_key'}\n")
                self.refused(case, "settings", hidden=("MEM_LIMIT_",), verbosity="-vvv")

    def test_the_inherited_environment_can_neither_empty_nor_redirect_a_setting(self) -> None:
        for value in ("", "@MARKER@"):
            with self.subTest(value or "empty"):
                case = self.case()
                self.started(case, play_environment={"BETA_KEY_FILE": value.replace("@MARKER@", case.marker())})
                self.assertNotIn(PATH_MARKER, case.resolved.read_text(), "the inherited environment reached the resolved file")

    def test_a_later_write_of_host_env_that_redirects_a_mount_to_a_missing_file_stops_the_deploy(self) -> None:
        case = self.case()
        self.refused(case, "mount", [case.write_task(case.host_env), case.write_task(case.host_env | {"BETA_KEY_FILE": case.marker()})])

    def test_host_env_removed_after_it_was_written_stops_the_deploy_before_any_start(self) -> None:
        """The start module refuses the missing host.env before its own Compose calls (the stand-in answers the listing before the start, which the
        real Compose would refuse with its own fixed message), and no config, create or start call follows."""
        case = self.case()
        removal: dict[str, object] = {"ansible.builtin.file": {"path": str(case.compose / "host.env"), "state": "absent"}}
        self.refused(case, "settings", [case.write_task(case.host_env), removal])
        self.assertEqual([], [call for call in case.calls() if " config " in f" {call} "], "Compose read the project after host.env was removed")

    def test_a_start_in_a_block_that_ignores_errors_after_a_task_of_its_own_still_starts_nothing(self) -> None:
        """The reviewer's form: the check is inside the start's own call, so a block that lets the failure pass cannot start the services."""
        case = self.case()
        (case.secrets / "beta_key").unlink()
        self.refused(case, "mount", ignored_block=True)

    def test_a_refusal_and_a_start_name_no_path_or_checksum_at_the_default_verbosity_or_at_v(self) -> None:
        for verbosity in ("", "-v"):
            with self.subTest(verbosity or "default"):
                case = self.case()
                case.write_host_env(case.host_env | {"BETA_KEY_FILE": case.marker()})
                self.refused(case, "mount", verbosity=verbosity)
                case = self.case()
                output = self.started(case, verbosity=verbosity)
                self.assertNotIn(str(case.compose), output, "the start printed a path of the project")

    def test_a_failed_start_stops_the_deploy_and_shows_nothing_of_compose_s_error(self) -> None:
        case = self.case()
        (case.stand_in.parent / "start_fails").write_text(case.marker())
        case.extra |= {"compose_stack_tools_file": str(case.folder / "empty-tools"), "compose_stack_secrets_directory": str(case.secrets)}
        code, output = case.run(verbosity="")
        self.assertNotEqual(0, code, "the deploy went on after a failed start")
        self.assertNotIn(PATH_MARKER, output, "the output shows Compose's error")

    def test_the_pull_s_listing_with_no_host_env_stops_with_a_fixed_message(self) -> None:
        case = self.case()
        (case.compose / "host.env").unlink()
        case.extra |= {"compose_stack_registry_user": "synthetic", "compose_stack_pull_deadline_seconds": 60}
        code, output = case.run(verbosity="", tasks_from="pull_images.yml")
        self.assertNotEqual(0, code)
        self.assertIn(LISTING, output)
        for text in ("couldn't find env file", "host.env:", str(case.secrets)):
            self.assertNotIn(text, output)

    def test_an_empty_start_that_leaves_services_out_starts_the_others_by_name_from_the_resolved_file(self) -> None:
        case = self.case()
        (case.secrets / "other_key").write_text(PLANTED_CONTENT)
        case.extra |= {"compose_stack_start_services": [], "compose_stack_start_except": ["other"]}
        self.started(case)
        (up,) = case.ups()
        self.assertTrue(up.endswith(" alpha beta"), "the create does not name every service but the one left out")
        self.assertEqual(["alpha beta"], case.starts())

    def test_a_stale_service_whose_plain_file_is_newer_than_its_container_is_recreated_once_from_the_resolved_file(self) -> None:
        case = self.case()
        case.extra["compose_stack_start_services"] = ["beta"]
        (case.stand_in.parent / "ps.json").write_text('[{"Service":"beta","ID":"abc123"}]\n')
        (case.stand_in.parent / "inspect.txt").write_text("abc123 2000-01-01T00:00:00.000000000Z\n")
        code, output = case.run()
        self.assertEqual(0, code, "the start with a stale service failed")
        ups = case.ups()
        self.assertEqual(2, len(ups))
        self.assertTrue(ups[1].endswith(" up --no-start --force-recreate --no-deps -- beta"), "the recreate names another service or its dependencies")
        self.assertEqual([case.resolved.read_bytes()] * 2, case.up_inputs())
        self.assertEqual(["beta", "beta"], case.starts())
        self.assertNotIn(PLANTED_CONTENT, output)

    def test_a_start_outside_the_module_starts_with_a_missing_file_and_the_fast_search_names_its_place(self) -> None:
        """Without the module the same fault reaches Compose, so the module is what stops it; the fast search refuses that tree."""
        case = self.case()
        ansible = case.folder / "ansible"
        shutil.copytree(staged_ansible(), ansible)
        # The guard that ansible.cfg's module_utils path hands the start module, beside the copied tree as in the checkout.
        shutil.copytree(staged_ansible().parent / "scripts" / "stack" / "guard", case.folder / "scripts" / "stack" / "guard")
        start = ansible / "roles" / "compose_stack" / "tasks" / "start.yml"
        planted = "- name: Synthetic start\n  ansible.builtin.command:\n    argv: \"{{ compose_stack_docker + ['up', '--detach', 'alpha'] }}\"\n\n"
        start.write_text(planted + start.read_text())
        (case.secrets / "alpha_key").unlink()
        case.run(ansible=ansible)
        self.assertEqual(1, len([call for call in case.ups() if " up --detach alpha" in call]), "the planted start did not run")
        problems = search_problems(ansible)
        self.assertTrue(any(problem.startswith("ansible/roles/compose_stack/tasks/start.yml:3:") for problem in problems), "the fast search missed the start")


if __name__ == "__main__":
    unittest.main()

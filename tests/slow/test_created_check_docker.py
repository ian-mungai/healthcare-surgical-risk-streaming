"""The created-container check of the start guard against the real Docker engine and Compose: a heavy run, not part of the Mac's targeted checks.

Run it where a Docker engine is reachable and no project of the same name exists: ``GUARD_REAL_DOCKER=1 .venv/bin/python -m unittest
tests.slow.test_created_check_docker``. ``GUARD_DOCKER_HOST`` names the daemon (default ``unix:///var/run/docker.sock``). The stand-in image is built
here from an empty context (``FROM scratch``, no pull); the start of a valid project needs a program in the image, so ``GUARD_STAND_IN_BASE`` names a
local image with ``/bin/sh`` (none named: that case is skipped). Each case has a project of its own name and removes only that project's containers,
volumes and image at its end. The values are synthetic.

Each case of the round 30 review is planted in a real Compose file and must be refused by the check of what Docker created: Compose creates the
containers, the guard reads them, refuses, and no container of the project is left.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import tempfile
import unittest
import uuid
from dataclasses import replace
from pathlib import Path

from scripts.stack.guard import compose_guard as guard

DOCKER = shutil.which("docker", path="/usr/local/bin:/usr/bin:/bin")
DAEMON = os.environ.get("GUARD_DOCKER_HOST", "unix:///var/run/docker.sock")
BASE = os.environ.get("GUARD_STAND_IN_BASE", "")
SECONDS = 120


def run(arguments: list[str], data: str | None, seconds: float) -> tuple[int, str, str]:
    """The guard's runner: one command with an empty environment."""
    try:
        result = subprocess.run(arguments, input=data, capture_output=True, text=True, env={}, timeout=seconds, check=False)  # noqa: S603 - test runner
    except subprocess.TimeoutExpired:
        return 1, "", "timeout"
    return result.returncode, result.stdout, result.stderr


@unittest.skipUnless(DOCKER and os.environ.get("GUARD_REAL_DOCKER") == "1", "a heavy run: set GUARD_REAL_DOCKER=1 where a Docker engine is reachable")
class RealCreatedCheckTest(unittest.TestCase):
    def setUp(self) -> None:
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.folder = Path(scratch.name)
        self.project = f"guardreal{uuid.uuid4().hex[:10]}"
        self.image = f"{self.project}-image:1"
        self.compose = self.folder / "compose"
        (self.compose / "services").mkdir(parents=True)
        self.secrets = self.folder / "secrets"
        self.secrets.mkdir()
        self.owner = f"{os.getuid()}:{self.secrets.stat().st_gid}"
        secret = self.secrets / "alpha_key"
        secret.write_text("synthetic")
        secret.chmod(0o400)
        context = self.folder / "image"
        context.mkdir()
        (context / "Dockerfile").write_text(f"FROM {BASE}\n" if BASE else 'FROM scratch\nCMD ["/none"]\n')
        self.docker("build", "--quiet", "--pull=false", "--tag", self.image, str(context))
        self.addCleanup(self.clean)
        (self.compose / "compose.yml").write_text(f"name: {self.project}\ninclude:\n  - services/alpha.yml\n")
        (self.compose / "limits.env").write_text("")
        (self.compose / "host.env").write_text(f"SECRETS_DIR={self.secrets}\nPLATFORM_COMMIT=abc123\n")

    def docker(self, *words: str) -> str:
        code, output, errors = run([str(DOCKER), "--host", DAEMON, *words], None, SECONDS)
        if code != 0:
            raise AssertionError(f"docker {words[0]} exited {code}: {errors[-300:]}")
        return output

    def clean(self) -> None:
        for project in (self.project, f"{self.project}{guard.TRIAL_SUFFIX}"):
            for identifier in self.docker("ps", "--all", "--quiet", "--filter", f"label=com.docker.compose.project={project}").split():
                self.docker("rm", "--force", "--volumes", identifier)
            for name in self.docker("volume", "ls", "--quiet", "--filter", f"label=com.docker.compose.project={project}").split():
                self.docker("volume", "rm", name)
            for name in self.docker("network", "ls", "--quiet", "--filter", f"label=com.docker.compose.project={project}").split():
                self.docker("network", "rm", name)
        self.docker("image", "rm", "--force", self.image)

    def service(self, extra: str = "", remainder: str = "") -> None:
        text = f"""services:
  alpha:
    image: {self.image}
    user: "{self.owner}"
    command: ["/bin/sh", "-c", "sleep 300"]
    environment:
      MODE: plain
      COMMIT: ${{PLATFORM_COMMIT:-unknown}}
    secrets: [alpha_key]
{extra}secrets:
  alpha_key:
    file: ${{SECRETS_DIR:?required}}/alpha_key
{remainder}"""
        (self.compose / "services" / "alpha.yml").write_text(text)

    def request(self, host_paths: dict[str, str] | None = None) -> guard.Request:
        return guard.Request(
            step="start",
            compose_directory=self.compose,
            project=self.project,
            docker=str(DOCKER),
            docker_host=DAEMON,
            limits_text="",
            services=("alpha",),
            secret_users={},
            root_owner=self.owner,
            host_paths=host_paths or {},
            health_deadline_seconds=30,
        )

    def containers(self) -> list[str]:
        return self.docker("ps", "--all", "--quiet", "--filter", f"label=com.docker.compose.project={self.project}").split()

    def refused(self, host_paths: dict[str, str] | None = None) -> str:
        with self.assertRaises(guard.Refusal) as caught:
            guard.start(run, self.request(host_paths))
        self.assertEqual([], self.containers(), "a container of the refused start is left")
        return caught.exception.code

    def test_an_extended_file_s_environment_is_refused_after_the_create(self) -> None:
        (self.compose / "extra").mkdir()
        (self.compose / "extra" / "other.yml").write_text("services:\n  base:\n    environment:\n      REVIEW_KEY: review_value\n")
        self.service("    extends:\n      file: ../extra/other.yml\n      service: base\n")
        self.assertEqual("environment", self.refused())

    def test_a_label_file_is_refused_after_the_create(self) -> None:
        (self.compose / "services" / "labels.env").write_text("review.label=review_value\n")
        self.service("    label_file: [labels.env]\n")
        self.assertEqual("labels", self.refused())

    def test_a_docker_client_variable_is_refused_after_the_create(self) -> None:
        self.service()
        path = self.compose / "services" / "alpha.yml"
        path.write_text(path.read_text().replace("MODE: plain", "MODE: ${DOCKER_CLI_PLUGIN_ORIGINAL_CLI_COMMAND:-plain}"))
        self.assertEqual("environment", self.refused())

    def test_a_linked_env_file_is_refused(self) -> None:
        (self.folder / "alternate.env").write_text("REVIEW_KEY=review_value\n")
        (self.compose / "heavy.env").symlink_to(self.folder / "alternate.env")
        self.service("    env_file: [../heavy.env]\n")
        self.assertEqual("settings", self.refused())

    def test_a_folder_in_place_of_a_socket_is_refused_after_the_create(self) -> None:
        holder = self.folder / "engine.sock"
        holder.mkdir()
        self.service(f"    volumes: ['{holder}:/run/engine.sock:ro']\n")
        self.assertEqual("mount", self.refused({str(holder): "socket"}))

    def test_volumes_from_is_refused_after_the_create(self) -> None:
        other = f"{self.project}_other"
        self.docker("create", "--name", other, "--label", f"com.docker.compose.project={self.project}", self.image)
        self.service(f"    volumes_from: ['container:{other}']\n")
        with self.assertRaises(guard.Refusal) as caught:
            guard.start(run, self.request())
        self.assertIn(caught.exception.code, ("volume", "labels"))
        self.assertEqual([other], [name for name in self.docker("ps", "--all", "--format", "{{.Names}}").split() if name.startswith(self.project)])

    @unittest.skipUnless(BASE, "the start of a valid project needs a local image with /bin/sh in GUARD_STAND_IN_BASE")
    def test_a_valid_project_starts_only_its_created_containers(self) -> None:
        self.service()
        self.assertEqual(["alpha"], guard.start(run, self.request()))
        states = self.docker("ps", "--all", "--format", "{{.State}}", "--filter", f"label=com.docker.compose.project={self.project}").split()
        self.assertEqual(["running"], states)

    def states(self) -> dict[str, str]:
        """The state of each container of the project, by its service."""
        lines = self.docker(
            "ps", "--all", "--format", '{{.Label "com.docker.compose.service"}} {{.State}}', "--filter", f"label=com.docker.compose.project={self.project}"
        )
        return dict(line.split(" ", 1) for line in lines.splitlines() if line)

    @unittest.skipUnless(BASE, "the start of a valid project needs a local image with /bin/sh in GUARD_STAND_IN_BASE")
    def trial_left(self) -> list[str]:
        """The containers, networks and volumes of the trial project."""
        label = f"label=com.docker.compose.project={self.project}{guard.TRIAL_SUFFIX}"
        return [
            *self.docker("ps", "--all", "--quiet", "--filter", label).split(),
            *self.docker("network", "ls", "--quiet", "--filter", label).split(),
            *self.docker("volume", "ls", "--quiet", "--filter", label).split(),
        ]

    def test_a_refused_create_of_a_changed_running_service_keeps_its_running_container(self) -> None:
        """Owner decision of Dec 5 2026 13:43 PST: the guard checks the trial project first, so a refused deploy never removes a running service's
        container. Without the trial, Compose's create would replace the running container of the changed service before the check."""
        self.service()
        guard.start(run, self.request())
        self.assertEqual({"alpha": "running"}, self.states())
        (self.compose / "extra").mkdir()
        (self.compose / "extra" / "other.yml").write_text("services:\n  base:\n    environment:\n      REVIEW_KEY: review_value\n")
        self.service("    extends:\n      file: ../extra/other.yml\n      service: base\n")
        with self.assertRaises(guard.Refusal) as caught:
            guard.start(run, self.request())
        self.assertEqual("environment", caught.exception.code)
        self.assertEqual({"alpha": "running"}, self.states(), "the refused create removed or stopped the running container")
        self.assertEqual([], self.trial_left(), "the trial left a container, network or volume")

    @unittest.skipUnless(BASE, "the start of a valid project needs a local image with /bin/sh in GUARD_STAND_IN_BASE")
    def test_a_refused_create_leaves_an_unchanged_running_service_running(self) -> None:
        """A running service whose configuration did not change keeps its container: Compose creates nothing for it, and the refusal of another
        service's new container removes only that container."""
        self.service()
        guard.start(run, self.request())
        path = self.compose / "services" / "alpha.yml"
        (self.compose / "services" / "labels.env").write_text("review.label=review_value\n")
        beta = f'  beta:\n    image: {self.image}\n    command: ["/bin/sh", "-c", "sleep 300"]\n    label_file: [labels.env]\n'
        path.write_text(path.read_text().replace("secrets:\n  alpha_key:", beta + "secrets:\n  alpha_key:"))
        with self.assertRaises(guard.Refusal) as caught:
            guard.start(run, replace(self.request(), services=("alpha", "beta")))
        self.assertEqual("labels", caught.exception.code)
        self.assertEqual({"alpha": "running"}, self.states())
        self.assertEqual([], self.trial_left(), "the trial left a container, network or volume")

    def test_a_socket_in_place_of_a_socket_passes_the_mount_check(self) -> None:
        holder = self.folder / "engine.sock"
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(str(holder))
        self.addCleanup(listener.close)
        self.service(f"    volumes: ['{holder}:/run/engine.sock:ro']\n")
        try:
            guard.start(run, self.request({str(holder): "socket"}))
        except guard.Refusal as refusal:
            self.assertEqual("start", refusal.code, "the check refused a socket that is in place")


if __name__ == "__main__":
    unittest.main()

"""A deploy that stopped after it wrote a unit or a script is finished by the next deploy, through the real ``ansible-playbook``.

``systemctl`` stands in on the PATH of the run and keeps what systemd keeps: a reload copies the unit files to the loaded units, and a start or a restart
makes the loaded units and the files that they run the running ones. So each case reads what would run, not which task ran. Real units are proven on the host.

Failure modes, each with a case for each of Airbyte's routes: the deploy stops after the files and before the reload, the reload fails, the restart fails, the
unit starts by itself in between from the old definition, and a deploy with nothing to do restarts a route, which would cut a running copy. Docker and k3s go
through the same step (the role ``unit_start``) with the files that they read at each start. Their failure modes, each with a case for both: a file written in
the second of the start, a file time in the future or from a clock that was set back, other bytes with the size, mode and time of the earlier ones, a restart
that fails, a stop between the restart and the stamp and then a deploy of the earlier files, a host that has no stamp yet or one of an earlier form, a daemon
that does not run, a check run that changes something, and a digest that a verbose run prints or that another user can read. A file that is written again with
the same content restarts nothing.

Limit: the stamp says what the last whole deploy started. A unit that systemd starts by itself from the files of a deploy that stopped, before a later deploy
puts the earlier files back, runs with the files of the stopped deploy until its next start.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import unittest
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from scripts.process import run_command
from scripts.stack.yaml_text import load_yaml
from tests.fast.ansible_paths import group_variables
from tests.slow.ansible_support import PLAYBOOK_SECONDS, ROLES, ansible_command, environment
from tests.slow.test_airbyte_role import CHANGED_NONE, values

SYSTEMCTL = """#!/bin/sh
root="{folder}"
printf '%s\\n' "$*" >> "$root/commands.log"
[ -e "$root/fail_$1" ] && {{ echo "planted" >&2; exit 1; }}
copy() {{ rm -rf "$2"; cp -R "$1" "$2"; }}
case "$1" in
  daemon-reload) copy "$root/units" "$root/loaded" ;;
  start|restart) copy "$root/loaded" "$root/running"; copy "$root/sbin" "$root/running_sbin"; date +%s > "$root/started" ;;
  is-enabled) echo enabled ;;
  show)
    case "$*" in
      *--value*) [ -e "$root/started" ] && echo "@$(cat "$root/started")" ;;
      *) echo LoadState=loaded; if [ -e "$root/started" ]; then echo ActiveState=active; else echo ActiveState=inactive; fi ;;
    esac ;;
esac
[ -e "$root/fail_after_$1" ] && {{ echo "planted" >&2; exit 1; }}
exit 0
"""
ROUTE = {"airbyte_route_unit": "airbyte-api-route", "airbyte_route_listen_port": 8001, "airbyte_route_target_port": 8000}
# Each route: the file that writes its units, the file that also starts them, and a setting whose change gives another unit.
ROUTES: dict[str, tuple[str, str, dict[str, object]]] = {
    "PostgreSQL": ("postgres_route_units.yml", "postgres_route.yml", {"airbyte_database_port": 5433}),
    "AIStor and the API": ("record_route_units.yml", "record_route.yml", {"airbyte_route_listen_port": 8002}),
    "the publisher": ("publisher_route_units.yml", "publisher_route.yml", {"airbyte_publisher_proxy_port": 9101}),
    "the web forwarder": ("web_forward_unit.yml", "web_forward.yml", {"airbyte_web_port": 8010}),
}


def texts(folder: Path) -> dict[str, str]:
    return {path.name: path.read_text() for path in sorted(folder.iterdir())} if folder.exists() else {}


class Host:
    """A scratch host whose ``systemctl`` is the stand-in."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        for name in ("bin", "units", "sbin", "loaded"):
            (folder / name).mkdir()
        program = folder / "bin" / "systemctl"
        program.write_text(SYSTEMCTL.format(folder=folder))
        program.chmod(0o755)

    def run(self, include: dict[str, object], variables: dict[str, object], *options: str) -> tuple[int, str]:
        playbook = self.folder / "check.yml"
        playbook.write_text(json.dumps([{"hosts": "localhost", "connection": "local", "gather_facts": False, "tasks": [include]}]))
        env = environment(self.folder)
        env["PATH"] = f"{self.folder / 'bin'}:{env['PATH']}"
        arguments = ["-v", *options, "-i", "localhost,", "--extra-vars", json.dumps(variables), str(playbook)]
        result = ansible_command("ansible-playbook", arguments, cwd=self.folder, env=env, timeout=PLAYBOOK_SECONDS, places=(self.folder,), executes=True)
        return result.returncode, result.stdout + result.stderr

    def route(self, task_file: str, changes: dict[str, object], *options: str) -> tuple[int, str]:
        variables = values(self.folder) | ROUTE | {"airbyte_web_unit": str(self.folder / "units" / "airbyte-web.service")}
        variables |= {
            "airbyte_publisher_proxy_unit": "airbyte-publisher-route",
            "airbyte_publisher_proxy_script": str(self.folder / "sbin" / "publisher_proxy"),
            "daemon_stamp_directory": str(self.folder / "stamps"),
        }
        return self.run({"ansible.builtin.include_role": {"name": "airbyte", "tasks_from": task_file}}, variables | changes, *options)

    def verbs(self) -> list[str]:
        """The verbs that ``systemctl`` was given since the last call."""
        log = self.folder / "commands.log"
        found = [line.split()[0] for line in log.read_text().splitlines()] if log.exists() else []
        log.unlink(missing_ok=True)
        return found

    def systemd(self, verb: str) -> None:
        """What systemd does by itself, with no deploy: a reload of another role or a start after a failure."""
        run_command(str(self.folder / "bin" / "systemctl"), [verb], timeout=30, check=True)


class RouteStartTest(unittest.TestCase):
    def host(self) -> Host:
        return Host(Path(self.enterContext(tempfile.TemporaryDirectory())).resolve())

    def deploy(self, host: Host, task_file: str, changes: dict[str, object]) -> None:
        code, output = host.route(task_file, changes)
        self.assertEqual(0, code, output)

    def assert_new_runs_and_the_next_deploy_does_nothing(self, host: Host, task_file: str, changes: dict[str, object]) -> None:
        self.assertEqual((texts(host.folder / "units"), texts(host.folder / "sbin")), (texts(host.folder / "running"), texts(host.folder / "running_sbin")))
        host.verbs()
        code, output = host.route(task_file, changes)
        self.assertEqual(0, code, output)
        self.assertRegex(output, CHANGED_NONE)
        self.assertEqual(set(), {"start", "restart", "stop"} & set(host.verbs()), "a restart cuts a running copy")

    def test_the_first_deploy_starts_the_route_and_the_second_changes_and_restarts_nothing(self) -> None:
        for label, (_, whole, _) in ROUTES.items():
            with self.subTest(route=label):
                host = self.host()
                self.deploy(host, whole, {})
                self.assert_new_runs_and_the_next_deploy_does_nothing(host, whole, {})

    def test_a_deploy_that_stopped_after_the_files_is_finished_by_the_next_one(self) -> None:
        for label, (units, whole, changes) in ROUTES.items():
            # systemd starts only the forwarder by itself: a socket has no restart of its own.
            for between in ((), ("start",), ("daemon-reload",)) if label == "the web forwarder" else ((),):
                with self.subTest(route=label, between=between):
                    host = self.host()
                    self.deploy(host, whole, {})
                    self.deploy(host, units, changes)
                    self.assertNotEqual(texts(host.folder / "units"), texts(host.folder / "running"), "the control: the old unit still runs")
                    for verb in between:
                        host.systemd(verb)
                    self.deploy(host, whole, changes)
                    self.assert_new_runs_and_the_next_deploy_does_nothing(host, whole, changes)

    def test_a_deploy_whose_reload_or_restart_failed_is_finished_by_the_next_one(self) -> None:
        for label, (_, whole, changes) in ROUTES.items():
            for verb in ("daemon-reload", "restart") if label == "the web forwarder" else ("restart",):
                with self.subTest(route=label, failed=verb):
                    host = self.host()
                    self.deploy(host, whole, {})
                    (host.folder / f"fail_{verb}").touch()
                    code, output = host.route(whole, changes)
                    self.assertNotEqual(0, code, output)
                    (host.folder / f"fail_{verb}").unlink()
                    self.deploy(host, whole, changes)
                    self.assert_new_runs_and_the_next_deploy_does_nothing(host, whole, changes)

    def written(self, host: Host) -> list[Path]:
        """The files of the route on the host."""
        return [path for name in ("units", "sbin") for path in sorted((host.folder / name).iterdir())]

    def test_another_unit_with_the_size_mode_and_time_of_the_earlier_one_is_started(self) -> None:
        for label, (units, whole, changes) in ROUTES.items():
            with self.subTest(route=label):
                host = self.host()
                self.deploy(host, whole, {})
                before = {path: path.stat() for path in self.written(host)}
                self.deploy(host, units, changes)
                for path, state in before.items():
                    os.utime(path, ns=(state.st_atime_ns, state.st_mtime_ns))
                self.assertEqual([(state.st_size, state.st_mode) for state in before.values()], [(path.stat().st_size, path.stat().st_mode) for path in before])
                self.assertNotEqual(texts(host.folder / "units"), texts(host.folder / "running"), "the control: the old unit still runs")
                self.deploy(host, whole, changes)
                self.assert_new_runs_and_the_next_deploy_does_nothing(host, whole, changes)

    def test_a_route_whose_files_are_written_again_with_the_same_content_is_not_restarted(self) -> None:
        for label, (units, whole, changes) in ROUTES.items():
            with self.subTest(route=label):
                host = self.host()
                self.deploy(host, whole, {})
                for path in self.written(host):
                    path.write_bytes(path.read_bytes())
                    os.utime(path, (0, 0))
                self.assert_new_runs_and_the_next_deploy_does_nothing(host, whole, {})
                self.deploy(host, units, changes)
                self.deploy(host, units, {})
                self.assert_new_runs_and_the_next_deploy_does_nothing(host, whole, {})

    def test_a_check_run_restarts_nothing_and_leaves_the_restart_to_the_deploy(self) -> None:
        units, whole, changes = ROUTES["the web forwarder"]
        host = self.host()
        self.deploy(host, whole, {})
        self.deploy(host, units, changes)
        host.verbs()
        code, output = host.route(whole, changes, "--check")
        self.assertEqual(0, code, output)
        self.assertEqual(set(), {"start", "restart", "daemon-reload"} & set(host.verbs()))
        self.deploy(host, whole, changes)
        self.assert_new_runs_and_the_next_deploy_does_nothing(host, whole, changes)


class DaemonStartTest(unittest.TestCase):
    """Docker and k3s: restarted once for each change of their files, whatever the clock says, and otherwise never. Each case runs the role's own step."""

    FILES = {
        "docker": ["/etc/docker/daemon.json"],
        "k3s": ["/etc/rancher/k3s/config.yaml", "/usr/local/bin/k3s", "/etc/systemd/system/k3s.service", "/etc/systemd/system/k3s.service.env"],
    }
    STAMPS = group_variables()["daemon_stamp_directory"]

    def each_file(self) -> Iterator[tuple[str, str]]:
        yield from ((role, file) for role, files in self.FILES.items() for file in files)

    def daemon(self, role: str) -> Host:
        """A host whose daemon runs with the files of an earlier release, which kept no stamp."""
        host = Host(Path(self.enterContext(tempfile.TemporaryDirectory())).resolve())
        for file in self.FILES[role]:
            (host.folder / "sbin" / Path(file).name).write_text("first\n")
        host.systemd("start")
        host.verbs()
        return host

    def deploy(self, host: Host, role: str, *options: str) -> tuple[int, str]:
        """The role's step as it is, with its files, its stamps and their owner in the scratch folder."""
        tasks: Any = load_yaml((ROLES / role / "tasks" / "main.yml").read_text())
        (step,) = [task for task in tasks if task.get("ansible.builtin.include_role") == {"name": "unit_start"}]
        given = {"unit_start_unit": role, "unit_start_files": self.FILES[role]}
        self.assertEqual(given | {"unit_start_owner": "root", "unit_start_group": "root", "unit_start_seconds": 300}, step["vars"])
        files = [str(host.folder / "sbin" / Path(file).name) for file in self.FILES[role]]
        here: dict[str, object] = {"unit_start_files": files, "unit_start_owner": os.getuid(), "unit_start_group": os.getgid()}
        return host.run(step, here | {"daemon_stamp_directory": str(host.folder / "stamps")}, *options)

    def assert_restarts(self, host: Host, role: str, count: int, verb: str = "restart") -> None:
        """This deploy starts the daemon ``count`` times and leaves it with its files; the next one changes nothing."""
        for expected in (count, 0):
            code, output = self.deploy(host, role)
            self.assertEqual(0, code, output)
            self.assertEqual([verb] * expected, [done for done in host.verbs() if done in ("start", "restart", "stop")])
            self.assertEqual(texts(host.folder / "sbin"), texts(host.folder / "running_sbin"))
            if not expected:
                self.assertRegex(output, CHANGED_NONE)

    def released(self, role: str) -> Host:
        """A host after its first whole deploy with a stamp."""
        host = self.daemon(role)
        code, output = self.deploy(host, role)
        self.assertEqual(0, code, output)
        self.assertEqual(1, host.verbs().count("restart"))
        return host

    def write(self, host: Host, file: str, seconds: int = 0) -> None:
        """Another content of ``file``, written ``seconds`` after the daemon's last start by the host's clock: a deploy that stopped before the restart."""
        path = host.folder / "sbin" / Path(file).name
        path.write_text("second\n")
        written = int((host.folder / "started").read_text()) + seconds
        os.utime(path, (written, written + 0.5))

    def test_the_stamps_are_in_a_folder_of_roots_own_that_a_restart_of_the_host_keeps(self) -> None:
        self.assertRegex(self.STAMPS, r"\A/var/lib/\w+\Z")

    def test_a_host_with_no_stamp_restarts_the_daemon_once_and_the_next_deploy_changes_nothing(self) -> None:
        for role in self.FILES:
            with self.subTest(role=role):
                self.assert_restarts(self.daemon(role), role, 1)

    def test_a_changed_file_restarts_the_daemon_once_whatever_its_time_says(self) -> None:
        for role, file in self.each_file():
            for label, seconds in (("the same second", 0), ("a time in the future", 86_400), ("a clock that was set back", -86_400)):
                with self.subTest(role=role, file=file, label=label):
                    host = self.released(role)
                    self.write(host, file, seconds)
                    self.assert_restarts(host, role, 1)

    def test_other_bytes_with_the_size_mode_and_time_of_the_earlier_ones_restart_the_daemon_once(self) -> None:
        for role, file in self.each_file():
            with self.subTest(role=role, file=file):
                host = self.released(role)
                path = host.folder / "sbin" / Path(file).name
                state = path.stat()
                path.write_text("other\n")
                os.utime(path, ns=(state.st_atime_ns, state.st_mtime_ns))
                self.assertEqual((state.st_size, state.st_mode, state.st_mtime_ns), (path.stat().st_size, path.stat().st_mode, path.stat().st_mtime_ns))
                self.assert_restarts(host, role, 1)

    def test_the_same_content_at_another_time_restarts_nothing_and_another_mode_or_no_file_restarts_once(self) -> None:
        for role in self.FILES:
            with self.subTest(role=role):
                host = self.released(role)
                path = host.folder / "sbin" / Path(self.FILES[role][-1]).name
                os.utime(path, (0, 0))
                self.assert_restarts(host, role, 0)
                path.chmod(0o600)
                self.assert_restarts(host, role, 1)
                path.unlink()
                self.assert_restarts(host, role, 1)

    def test_a_stamp_of_the_earlier_form_counts_as_none(self) -> None:
        for role, files in self.FILES.items():
            with self.subTest(role=role):
                host = self.released(role)
                states = [(host.folder / "sbin" / Path(file).name) for file in files]
                earlier = "".join(f"{path.stat().st_size} 0644 {path.stat().st_mtime} {path}\n" for path in states)
                (host.folder / "stamps" / f"{role}.started").write_text(earlier)
                self.assert_restarts(host, role, 1)

    def test_the_stamp_holds_digest_owner_group_and_mode_for_its_owner_alone_and_no_run_prints_a_digest(self) -> None:
        for role, files in self.FILES.items():
            with self.subTest(role=role):
                host = self.daemon(role)
                shown = [self.deploy(host, role, "-vvv", "--diff"), self.deploy(host, role, "-vvv", "--diff")]
                paths = [host.folder / "sbin" / Path(file).name for file in files]
                stamp = host.folder / "stamps" / f"{role}.started"
                digests = [hashlib.sha256(path.read_bytes()).hexdigest() for path in paths]
                lines = [f"{digest} {path.stat().st_uid}:{path.stat().st_gid} 0644 {path}" for digest, path in zip(digests, paths, strict=True)]
                self.assertEqual(lines, stamp.read_text().splitlines())
                self.assertEqual((0o600, 0o700), (stamp.stat().st_mode & 0o777, stamp.parent.stat().st_mode & 0o777))
                for code, output in shown:
                    self.assertEqual(0, code, output)
                    self.assertEqual([], [digest for digest in digests if digest in output])

    def test_a_restart_that_failed_leaves_no_stamp_and_the_next_deploy_restarts(self) -> None:
        for role, file in self.each_file():
            for earlier in (0, 1):
                with self.subTest(role=role, file=file, earlier=earlier):
                    host = self.released(role) if earlier else self.daemon(role)
                    self.assertEqual(earlier, len(texts(host.folder / "stamps")))
                    self.write(host, file)
                    (host.folder / "fail_restart").touch()
                    code, output = self.deploy(host, role)
                    self.assertNotEqual(0, code, output)
                    self.assertIn("planted", output)
                    self.assertEqual({}, texts(host.folder / "stamps"))
                    (host.folder / "fail_restart").unlink()
                    host.verbs()
                    self.assert_restarts(host, role, 1)

    def test_a_deploy_that_stopped_after_the_restart_and_before_the_stamp_is_finished_by_one_more_restart(self) -> None:
        for role, file in self.each_file():
            for later in ("second\n", "first\n"):
                with self.subTest(role=role, file=file, later=later):
                    host = self.released(role)
                    self.write(host, file)
                    (host.folder / "fail_after_restart").touch()
                    code, output = self.deploy(host, role)
                    self.assertNotEqual(0, code, output)
                    self.assertEqual("second\n", texts(host.folder / "running_sbin")[Path(file).name], "the control: the new file runs")
                    (host.folder / "fail_after_restart").unlink()
                    host.verbs()
                    (host.folder / "sbin" / Path(file).name).write_text(later)
                    self.assert_restarts(host, role, 1)

    def test_a_daemon_that_does_not_run_is_started_once(self) -> None:
        for role in self.FILES:
            with self.subTest(role=role):
                host = self.daemon(role)
                (host.folder / "started").unlink()
                self.assert_restarts(host, role, 1, "start")
                (host.folder / "started").unlink()
                self.assert_restarts(host, role, 1, "start")

    def test_a_check_run_changes_nothing_with_a_stamp_and_without_one(self) -> None:
        for role, file in self.each_file():
            for earlier in (0, 1):
                with self.subTest(role=role, file=file, earlier=earlier):
                    host = self.released(role) if earlier else self.daemon(role)
                    if earlier:
                        self.write(host, file)
                    before = texts(host.folder / "stamps"), texts(host.folder / "running_sbin")
                    code, output = self.deploy(host, role, "--check")
                    self.assertEqual(0, code, output)
                    self.assertEqual(set(), {"start", "restart", "stop", "daemon-reload"} & set(host.verbs()))
                    self.assertEqual(before, (texts(host.folder / "stamps"), texts(host.folder / "running_sbin")))
                    self.assertEqual(bool(earlier), (host.folder / "stamps").exists())
                    self.assert_restarts(host, role, 1)


if __name__ == "__main__":
    unittest.main()

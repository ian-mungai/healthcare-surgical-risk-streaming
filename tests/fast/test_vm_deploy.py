"""The existing-machine adapter: it cannot reach AWS by construction, it trusts one approved SSH host key, it changes only what it owns and its figures
come from the machine.

The cases that run the launcher as a real process with fake ``ssh``, ``ssh-keyscan`` and ``tailscale`` programs start stand-in programs, so they run in
the slow group (project standard, Q39): ``tests/slow/test_vm_deploy_launcher.py``, with ``run_launcher`` and its fakes from this module. The probe command
run on a scratch machine is in ``tests/slow/test_vm_deploy_probe.py``.
The Ansible runs are proven by the lead's heavy runs on the machine, not here.
"""

from __future__ import annotations

import base64
import configparser
import contextlib
import hashlib
import io
import json
import os
import re
import shlex
import shutil
import stat
import sys
import tempfile
import time
import traceback
import types
import unittest
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, cast
from unittest import mock

from scripts import results
from scripts.infra import aistor_licence, external_intake, host, vm_deploy
from scripts.infra.host import Connection, FixedHostError
from scripts.process import CompletedProcess, Deadline, run_command
from scripts.project_config import ROOT
from scripts.stack.heavy_inputs import heavy_inputs_document
from tests.fast import test_vm_target_switches as switches
from tests.fast.git_fixture import ScanRefusal
from tests.fast.scan_forms import yaml_document
from tests.fast.test_vm_target_switches import scratch_ansible, snapshot, track
from tests.fast.tool_answers import DEFAULT_HOST, MACHINE_HOST, compose_model, host_variables, inventory_layers, staged_limits

PLANTED = "AKIAPLANTEDVALUE0000"
NAME = "examplehost"
LOGIN = "exampleuser"
ADDRESS = f"{NAME}.example.ts.net"
FAKE_TAILSCALE = '#!/bin/sh\necho "tailscale $@" >> "$FAKE_CALLS"\ncat "$FAKE_TAILSCALE_STATUS"\n'
# The fake ssh records the call and, when it is held, waits (at most 60 seconds) for the test's release file. Then it records the content of the known-hosts
# file that the call names, because that is the key that the real ssh would read for this connection.
FAKE_SSH = (
    '#!/bin/sh\necho "ssh $@" >> "$FAKE_CALLS"\n'
    'for argument in "$@"; do case "$argument" in UserKnownHostsFile=*) pin="${argument#UserKnownHostsFile=}";; esac; done\n'
    'if [ -n "$FAKE_HOLD" ]; then\n  echo started > "$FAKE_HOLD.started"; waited=0\n'
    '  while [ ! -e "$FAKE_HOLD.go" ] && [ "$waited" -lt 600 ]; do sleep 0.1; waited=$((waited + 1)); done\nfi\n'
    'if [ -n "$pin" ] && [ -r "$pin" ]; then cat "$pin" >> "$FAKE_PINS"; fi\n'
    'if [ -n "$FAKE_STDIN" ]; then cat > "$FAKE_STDIN"; fi\ncat "$FAKE_SSH_ANSWER"\nexit "${FAKE_SSH_EXIT:-0}"\n'
)
FAKE_KEYSCAN = '#!/bin/sh\necho "ssh-keyscan $@" >> "$FAKE_CALLS"\ncat "$FAKE_KEYSCAN"\nexit "${FAKE_KEYSCAN_EXIT:-0}"\n'


def key_blob(seed: int) -> str:
    """A well-formed ed25519 public key in base64: the type name and 32 bytes, as ``ssh-keygen`` writes it."""
    blob = b"\x00\x00\x00\x0bssh-ed25519\x00\x00\x00\x20" + bytes((seed + index) % 256 for index in range(32))
    return base64.b64encode(blob).decode()


BLOB = key_blob(1)
FINGERPRINT = vm_deploy.fingerprint_of(base64.b64decode(BLOB))
OTHER_BLOB = key_blob(77)
OTHER_FINGERPRINT = vm_deploy.fingerprint_of(base64.b64decode(OTHER_BLOB))
KEYSCAN_LINE = f"# {ADDRESS}:22 SSH-2.0-OpenSSH_9.6\n{ADDRESS} ssh-ed25519 {BLOB}\n"
MACHINE_ID = "0123456789ab"
ID_A = "a1b2c3d4e5f6"
ID_B = "f6e5d4c3b2a1"
GOOD_ANSWER = (
    f"user={LOGIN}\ngroup={LOGIN}\narch=x86_64\nos=ubuntu-24.04\nsudo=ok\nmemory_kib=15728640\ndisk_kib=209715200\n"
    f"machine_id={MACHINE_ID}\nmarker=ours\ndocker=none\n"
)
CLEAN_ANSWER = GOOD_ANSWER.replace("marker=ours", "marker=absent")
ARGUMENTS = ["--address", NAME, "--user", LOGIN, "--host-key-fingerprint", FINGERPRINT]
CONFIGURATION = {
    "AWS_REGION": "us-west-2",
    "ENVIRONMENT": "dev",
    "S3_BUCKET": "example-bucket",
    "IMAGE_REPOSITORY": "exampleaccount/example_repository",
}


def connection() -> Connection:
    return Connection(LOGIN, Path("/etc/example/pinned"), "inventory_vm.yml", vm_deploy.NO_CLOUD)


def ansible_tree() -> Path:
    """The ``ansible`` folder of the staged snapshot (``snapshot``): every file that these tests read comes from what the index holds, never the work tree."""
    return snapshot() / "ansible"


def yaml_file(relative: str) -> dict[str, Any]:
    """The mapping that a file under ``ansible/`` of the staged snapshot holds, read by the scans' strict reader."""
    return cast(dict[str, Any], yaml_document(relative, (ansible_tree() / relative).read_bytes()))


def status(*peers: dict[str, object]) -> str:
    return json.dumps({"BackendState": "Running", "Peer": {str(index): peer for index, peer in enumerate(peers)}})


def peer(name: str = NAME, *, online: bool = True) -> dict[str, object]:
    return {"HostName": name, "DNSName": f"{name}.example.ts.net.", "ID": "n123", "Online": online, "Tags": []}


class Run:
    """The exit code, the two outputs and the recorded calls of one launcher run, what the known-hosts files that its logins named held when ssh would read
    them (``pinned``), those files' paths and whether any of them is still there after the run."""

    def __init__(self, code: int, out: str, error: str, calls: list[str], pinned: str) -> None:
        self.code = code
        self.out = out
        self.error = error
        self.calls = calls
        self.pinned = pinned
        self.pin_files = sorted({path for call in calls for path in re.findall(r"UserKnownHostsFile=(\S+)", call)})
        self.pins_left = [path for path in self.pin_files if Path(path).exists()]


def run_launcher(
    command: str,
    answer: str = GOOD_ANSWER,
    tailscale: str | None = None,
    *,
    keyscan: str = KEYSCAN_LINE,
    extra_environment: dict[str, str] | None = None,
    ssh_exit: int = 0,
    keyscan_exit: int = 0,
    arguments: list[str] | None = None,
) -> Run:
    """Run ``vm_deploy <command>`` with the fake programs. The test removes nothing: what the run made it removes itself, and the test checks that."""
    with tempfile.TemporaryDirectory() as scratch:
        folder = Path(scratch)
        for name, text in (("ssh", FAKE_SSH), ("tailscale", FAKE_TAILSCALE), ("ssh-keyscan", FAKE_KEYSCAN)):
            (folder / name).write_text(text)
            (folder / name).chmod(stat.S_IRWXU)
        (folder / "answer").write_text(answer)
        (folder / "keyscan").write_text(keyscan)
        (folder / "status.json").write_text(tailscale if tailscale is not None else status(peer()))
        environment = {
            "PATH": f"{folder}:/usr/bin:/bin",
            "FAKE_CALLS": str(folder / "calls"),
            "FAKE_PINS": str(folder / "pins"),
            "FAKE_SSH_ANSWER": str(folder / "answer"),
            "FAKE_KEYSCAN": str(folder / "keyscan"),
            "FAKE_TAILSCALE_STATUS": str(folder / "status.json"),
            "FAKE_SSH_EXIT": str(ssh_exit),
            "FAKE_KEYSCAN_EXIT": str(keyscan_exit),
            "HOME": str(folder),
        }
        result = run_command(
            sys.executable,
            ["-m", "scripts.infra.vm_deploy", command, *(ARGUMENTS if arguments is None else arguments)],
            cwd=ROOT,
            env=environment | (extra_environment or {}),
            timeout=60,
        )
        calls = (folder / "calls").read_text().splitlines() if (folder / "calls").exists() else []
        pinned = (folder / "pins").read_text() if (folder / "pins").exists() else ""
    return Run(result.returncode, result.stdout, result.stderr, calls, pinned)


def logins(calls: list[str]) -> list[str]:
    return [call for call in calls if call.startswith("ssh ") and "@" in call]


class NoCloudTest(unittest.TestCase):
    def test_the_environment_that_the_launcher_hands_on_holds_the_three_no_cloud_values(self) -> None:
        environment = vm_deploy.no_cloud_environment({"PATH": "/usr/bin", "AWS_PROFILE": "no-such-profile"})
        self.assertEqual("no-such-profile", environment["AWS_PROFILE"])
        self.assertEqual("/dev/null", environment["AWS_CONFIG_FILE"])
        self.assertEqual("/dev/null", environment["AWS_SHARED_CREDENTIALS_FILE"])
        self.assertEqual("/usr/bin", environment["PATH"])
        self.assertNotIn("ANSIBLE_INVENTORY", environment)

    def test_the_launcher_holds_no_call_to_the_aws_command_line_or_to_terraform(self) -> None:
        text = (ROOT / "scripts" / "infra" / "vm_deploy.py").read_text()
        for forbidden in (
            "Aws(",
            "aws.call",
            "state_bootstrap",
            "terraform_wrapper",
            "exported_key",
            "place_project_key",
            "load_run",
            "vm_user_key",
            "vm_host_role",
            "AssumeRole",
        ):
            self.assertNotIn(forbidden, text)

    def test_each_cloud_variable_has_its_own_row_and_a_set_one_is_refused_by_its_name_and_never_by_its_value(self) -> None:
        self.assertEqual(results.CLOUD_VARIABLES, tuple(vm_deploy.CREDENTIAL_ROWS))
        for name, code in vm_deploy.CREDENTIAL_ROWS.items():
            with self.subTest(name=name):
                shown = io.StringIO()
                with contextlib.redirect_stderr(shown), self.assertRaises(FixedHostError):
                    vm_deploy.refuse_credentials({name: PLANTED})
                self.assertEqual(results.line(code), shown.getvalue())
                self.assertIn(name, shown.getvalue())
                self.assertNotIn(PLANTED, shown.getvalue())
        vm_deploy.refuse_credentials(dict(vm_deploy.NO_CLOUD))


class HostKeyPinTest(unittest.TestCase):
    """The approved fingerprint binds the connection: every SSH and Ansible call trusts the one key that the owner approved and no other."""

    def test_the_fingerprint_of_a_key_is_the_one_that_ssh_keygen_prints(self) -> None:
        if shutil.which("ssh-keygen") is None:
            self.skipTest("ssh-keygen is not installed")
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "key.pub"
            path.write_text(f"ssh-ed25519 {BLOB}\n")
            printed = run_command("ssh-keygen", ["-lf", str(path)], timeout=20, check=True).stdout.split()[1]
        self.assertEqual(printed, FINGERPRINT)

    def test_the_connection_of_a_machine_differs_from_the_ec2_hosts_and_the_hosts_own_arguments_are_unchanged(self) -> None:
        pinned = host.ssh_arguments("any_run", connection())
        self.assertIn("StrictHostKeyChecking=yes", pinned)
        self.assertIn("UserKnownHostsFile=/etc/example/pinned", pinned)
        with tempfile.TemporaryDirectory() as scratch, mock.patch.object(host, "ROOT", Path(scratch)):
            self.assertIn("StrictHostKeyChecking=accept-new", host.ssh_arguments("any_run"))
            self.assertTrue((Path(scratch) / "runs" / "any_run").is_dir())
        self.assertEqual("ubuntu", host.login_user(None))
        self.assertEqual(LOGIN, host.login_user(connection()))


HOSTILE_SSH_CONFIGURATION = """Host *
  UserKnownHostsFile /etc/example/hostile_known
  GlobalKnownHostsFile /etc/example/hostile_global
  KnownHostsCommand /etc/example/hostile_command %H
  CheckHostIP yes
  ControlMaster auto
  ControlPath /etc/example/hostile_%C
  ControlPersist 10m
  StrictHostKeyChecking no
  HostKeyAlgorithms ssh-rsa
  NoHostAuthenticationForLocalhost yes
  ProxyCommand /etc/example/hostile_proxy %h %p
  HostKeyAlias hostile_alias
  VerifyHostKeyDNS yes
"""
# A keyword that only Apple's OpenSSH knows: portable OpenSSH, Ubuntu 24.04's included, refuses a file or an argument that names it.
APPLE_ONLY_SSH_SETTING = "  NoHostAuthenticationForProxyCommand yes\n"
# The ssh_config keywords of portable OpenSSH 9.6p1, the release of Ubuntu 24.04, that the deploy passes: an argument with any other keyword can stop SSH before
# it logs in on the machine.
PORTABLE_SSH_OPTIONS = {
    "BatchMode",
    "CheckHostIP",
    "ConnectTimeout",
    "ControlMaster",
    "ControlPath",
    "GlobalKnownHostsFile",
    "HostKeyAlgorithms",
    "KnownHostsCommand",
    "NoHostAuthenticationForLocalhost",
    "StrictHostKeyChecking",
    "UpdateHostKeys",
    "UserKnownHostsFile",
    "VerifyHostKeyDNS",
}


def apple_ssh() -> bool:
    """Whether this computer's ssh accepts the Apple-only keyword."""
    return run_command("ssh", ["-G", "-o", APPLE_ONLY_SSH_SETTING.strip().replace(" ", "="), f"{LOGIN}@{ADDRESS}"], timeout=20).returncode == 0


def effective_ssh_options(configuration: Path, arguments: Sequence[str]) -> dict[str, str]:
    """What ssh would use for the machine with this configuration file and these arguments (``ssh -G`` connects to nothing)."""
    shown = run_command("ssh", ["-G", "-F", str(configuration), *arguments, f"{LOGIN}@{ADDRESS}"], timeout=20, check=True).stdout
    return {key: value for key, _, value in (line.partition(" ") for line in shown.splitlines())}


def wait_for(path: Path, seconds: float = 30) -> bool:
    """True when ``path`` exists within ``seconds``."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if path.exists():
            return True
        time.sleep(0.05)
    return path.exists()


class PinTest(unittest.TestCase):
    """Each invocation owns one immutable pin: a second approval, an earlier file or a failed run never changes the key that a connection reads."""

    def test_each_approval_gets_its_own_pin_file_that_nobody_can_write(self) -> None:
        paths = []
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            (folder / "ssh-keyscan").write_text(FAKE_KEYSCAN)
            (folder / "ssh-keyscan").chmod(stat.S_IRWXU)
            for index, blob in enumerate((BLOB, OTHER_BLOB)):
                (folder / f"keyscan_{index}").write_text(f"{ADDRESS} ssh-ed25519 {blob}\n")
            for index, blob in enumerate((BLOB, OTHER_BLOB)):
                environment = {"PATH": f"{folder}:/usr/bin:/bin", "FAKE_CALLS": str(folder / "calls"), "FAKE_KEYSCAN": str(folder / f"keyscan_{index}")}
                with mock.patch.dict(os.environ, environment):
                    connection_made = vm_deploy.pin_host_key(ADDRESS, vm_deploy.fingerprint_of(base64.b64decode(blob)), LOGIN)
                self.addCleanup(connection_made.pinned_known_hosts.unlink, missing_ok=True)
                paths.append(connection_made.pinned_known_hosts)
        self.assertNotEqual(paths[0], paths[1])
        self.assertEqual(f"{ADDRESS} ssh-ed25519 {BLOB}\n", paths[0].read_text())
        self.assertEqual(f"{ADDRESS} ssh-ed25519 {OTHER_BLOB}\n", paths[1].read_text())
        for path in paths:
            self.assertEqual(0, stat.S_IMODE(path.stat().st_mode) & 0o222, "the pin can be written")

    def test_a_hostile_ssh_configuration_cannot_add_a_host_key_lookup_or_a_shared_connection(self) -> None:
        if shutil.which("ssh") is None:
            self.skipTest("ssh is not installed")
        with tempfile.TemporaryDirectory() as scratch:
            configuration = Path(scratch) / "config"
            apple = apple_ssh()
            configuration.write_text(HOSTILE_SSH_CONFIGURATION + (APPLE_ONLY_SSH_SETTING if apple else ""))
            hostile = effective_ssh_options(configuration, [])
            self.assertTrue(hostile["globalknownhostsfile"].startswith("/etc/example/hostile"))
            self.assertIn("knownhostscommand", hostile)
            self.assertEqual("yes", hostile["checkhostip"])
            self.assertEqual("auto", hostile["controlmaster"])
            self.assertTrue(hostile["controlpath"].startswith("/etc/example/hostile"))
            self.assertEqual("yes", hostile["nohostauthenticationforlocalhost"])
            self.assertEqual("hostile_alias", hostile["hostkeyalias"])
            used = effective_ssh_options(configuration, host.ssh_arguments("any_run", connection()))
            last = effective_ssh_options(configuration, [*host.ssh_arguments("any_run", connection()), "-F", str(configuration)])
        self.assertEqual("/etc/example/pinned", used["userknownhostsfile"])
        self.assertEqual("/dev/null", used["globalknownhostsfile"])
        self.assertNotIn("knownhostscommand", used)
        self.assertEqual("no", used["checkhostip"])
        self.assertEqual("false", used["controlmaster"])
        self.assertNotIn("controlpath", used)
        self.assertEqual("true", used["stricthostkeychecking"])
        self.assertEqual("ssh-ed25519", used["hostkeyalgorithms"])
        self.assertEqual("no", used["nohostauthenticationforlocalhost"])
        self.assertEqual("no", last["nohostauthenticationforlocalhost"], "the localhost bypass when a hostile file is read after the controlled arguments")
        if apple:
            self.assertEqual("yes", hostile["nohostauthenticationforproxycommand"])
            self.assertEqual("no", used["nohostauthenticationforproxycommand"])
        for name in ("hostkeyalias", "proxycommand"):
            self.assertNotIn(name, used, name)
        self.assertEqual("false", used["verifyhostkeydns"])

    def test_the_connection_reads_no_configuration_file_and_passes_only_keywords_that_portable_openssh_knows(self) -> None:
        arguments = host.ssh_arguments("any_run", connection())
        self.assertEqual(["-F", "/dev/null"], arguments[:2])
        names = [value.partition("=")[0] for option, value in zip(arguments, arguments[1:], strict=False) if option == "-o"]
        self.assertEqual(len(names), arguments.count("-o"))
        self.assertEqual([], [name for name in names if name not in PORTABLE_SSH_OPTIONS])

    def test_the_playbook_runs_take_the_same_closed_arguments_and_the_ansible_configuration_adds_no_shared_connection(self) -> None:
        environment = host.ansible_environment("vm", ADDRESS, connection())
        self.assertEqual(host.ssh_arguments("vm", connection()), shlex.split(environment["ANSIBLE_SSH_COMMON_ARGS"]))
        parser = configparser.ConfigParser()
        parser.read(ansible_tree() / "ansible.cfg")
        arguments = parser["ssh_connection"]["ssh_args"]
        self.assertNotIn("ControlPersist", arguments)
        self.assertIn("ControlMaster=no", arguments)

    def test_a_staged_shared_connection_fails_the_settings_test_when_the_work_tree_copy_is_restored(self) -> None:
        """The SSH settings come from the staged ``ansible.cfg``: a staged shared connection fails the test even when the work tree holds the original."""
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            settings = ansible / "ansible.cfg"
            original = settings.read_text()
            track(settings, original.replace("ControlMaster=no", "ControlMaster=auto -o ControlPersist=60s"))
            settings.write_text(original)
            name = "test_the_playbook_runs_take_the_same_closed_arguments_and_the_ansible_configuration_adds_no_shared_connection"
            with self.assertRaises(AssertionError):
                getattr(PinTest(name), name)()


class ExistingMachineTest(unittest.TestCase):
    """The slice 2 contract of an existing machine: create does nothing, the owner gives the address and the host key, start and stop refuse, state reads it."""

    def test_create_does_nothing_and_reaches_no_program(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            for name in ("ssh", "tailscale", "ssh-keyscan"):
                (Path(scratch) / name).write_text(f'#!/bin/sh\necho {name} >> "{scratch}/calls"\n')
                (Path(scratch) / name).chmod(stat.S_IRWXU)
            with mock.patch.dict(os.environ, {"PATH": f"{scratch}:/usr/bin:/bin"}):
                vm_deploy.ExistingMachine().create()
            self.assertFalse((Path(scratch) / "calls").exists())


class PreflightTest(unittest.TestCase):
    """AWS state on the machine and what the deploy did not make: each is refused by name, and the probe changes nothing."""

    def test_the_probe_reads_and_never_removes_stops_or_writes(self) -> None:
        command = vm_deploy.PROBE_COMMAND
        for forbidden in (
            r"\brm\b",
            r"systemctl (stop|disable|restart|start|mask)",
            r"\bkill",
            r"docker (rm|stop|kill)",
            r"\btee\b",
            r"\bmv\b",
            r"sed -i",
            r"\bchmod\b",
        ):
            self.assertIsNone(re.search(forbidden, command), forbidden)
        self.assertIsNone(re.search(r"(?<![0-9&])>(?!&|/dev/null)", command.replace("exec 3<>", "")))
        for name in (*vm_deploy.FOREIGN_TEXTS, *vm_deploy.AWS_TEXTS):
            self.assertIn(f"found {name}", command)

    def test_the_probe_command_is_valid_shell(self) -> None:
        if shutil.which("bash") is None:
            self.skipTest("bash is not installed")
        checked = run_command("bash", ["-n", "-c", vm_deploy.PROBE_COMMAND], timeout=20)
        self.assertEqual(0, checked.returncode, checked.stderr)

    def test_docker_is_part_of_the_probe_and_every_state_of_it_is_printed_by_it(self) -> None:
        for state in ("absent", "none", "ours", "foreign", "unreadable"):
            self.assertIn(f"docker={state}", vm_deploy.PROBE_COMMAND)

    def test_the_ssh_command_is_one_call_of_sh_with_an_empty_environment_and_the_root_part_runs_the_same_way_through_sudo(self) -> None:
        words = shlex.split(vm_deploy.PROBE_COMMAND)
        self.assertEqual(["/usr/bin/env", "-i", "PATH=/usr/sbin:/usr/bin", "LC_ALL=C", "/bin/sh", "-c"], words[:6])
        self.assertEqual(7, len(words))
        self.assertTrue(words[6].startswith("set -eu\n"))
        root = shlex.join(["sudo", "-n", "/usr/bin/env", "-i", "PATH=/usr/sbin:/usr/bin", "LC_ALL=C", "HOME=/root", "/bin/sh", "-c", vm_deploy.root_script()])
        self.assertIn(root, words[6])
        self.assertTrue(vm_deploy.root_script().startswith("set -eu\n"))
        self.assertIn("env -u DOCKER_CONTEXT DOCKER_HOST=unix:///var/run/docker.sock", vm_deploy.root_script())

    def test_the_project_name_that_marks_the_deploys_own_containers_is_the_one_of_the_compose_file(self) -> None:
        self.assertTrue(compose_model(ansible_tree().parent).get("name") == vm_deploy.COMPOSE_PROJECT, "Compose does not give the deploy's project name")

    def test_a_staged_project_name_fails_the_project_name_test_when_the_work_tree_copy_is_restored(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            root = ansible.parent / "compose" / "compose.yml"
            original = root.read_text()
            track(root, re.sub(r"(?m)^name: .*$", "name: planted_project", original))
            root.write_text(original)
            name = "test_the_project_name_that_marks_the_deploys_own_containers_is_the_one_of_the_compose_file"
            with self.assertRaises(AssertionError):
                getattr(PreflightTest(name), name)()

    def test_the_marker_of_the_launcher_is_the_marker_of_the_playbooks(self) -> None:
        for inventory_host in (DEFAULT_HOST, MACHINE_HOST):
            variables = host_variables(snapshot(), *inventory_host)
            self.assertTrue(variables.get("deploy_owner_marker_path") == vm_deploy.MARKER_PATH, "Ansible does not give the launcher's marker path")
            self.assertTrue(variables.get("deploy_owner_marker_content") == vm_deploy.MARKER_CONTENT, "Ansible does not give the launcher's marker")
        defaults = inventory_layers(snapshot(), DEFAULT_HOST[0])[0]
        self.assertTrue(defaults.get("deploy_owner_marker_path") == vm_deploy.MARKER_PATH, "the group defaults do not give the launcher's marker path")
        self.assertTrue(defaults.get("deploy_owner_marker_content") == vm_deploy.MARKER_CONTENT, "the group defaults do not give the launcher's marker")


class ProbeMachine(unittest.TestCase):
    """A machine for the probe command, with the machine's folders moved under a scratch root, and the probe run on it by a login shell. It holds no test.

    The root's ``usr/bin`` holds links to the plain tools that the probe reads with and fakes of the others (``sudo``, ``df``, ``sha256sum``, ``getent``,
    ``systemctl``, ``timeout`` and, where a case puts it, ``docker`` or a stand-in in place of a tool). The probe empties its environment, so each fake
    reads its case from files under the root's ``fake`` folder, never from a variable. Nothing of this computer's is reachable but those links and
    ``/bin/sh``."""

    FOLDERS = re.compile(r"(?<![\w$.}/-])(/(?:etc|opt|proc|root|run|snap|usr|var)/)")
    KEY_FILES = (
        "opt/platform/secrets/airbyte/aws_access_key_id",
        "opt/platform/secrets/airbyte/aws_secret_access_key",
        "opt/platform/secrets/airbyte_api/aws_access_key_id",
        "opt/platform/secrets/airbyte_api/aws_secret_access_key",
    )
    AWS_FOLDERS = ("home/.aws/credentials", "home/.aws/config", "root/.aws/credentials", "root/.aws/config")
    LINKS = ("awk", "cat", "cut", "env", "find", "grep", "id", "od", "sh", "tail", "test", "tr", "true", "uname")
    LOGIN_SHELLS = ("bash", "zsh", "dash")
    PROBE_SHELLS = ("/bin/sh", "/bin/dash")
    DIGEST = "0123456789abcdef" * 4
    TCP_HEADER = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
    activated = False
    connections: list[str] = []

    def fakes(self, base: Path, broken: Iterable[str]) -> dict[str, str]:
        """The fake programs of the root at ``base``. A tool in ``broken`` prints what it would print and then exits 1."""
        fake = base / "fake"
        known = f'known() {{ while IFS= read -r line; do [ "$line" = "$1" ] && return 0; done < {fake}/units; return 1; }}\n'
        programs = {
            "sudo": f'#!/bin/sh\n[ ! -e {fake}/sudo_down ] || exit 1\nwhile [ "$1" = -n ]; do shift; done\nPATH={base}/usr/sbin:{base}/usr/bin\nexport PATH\n'
            'exec "$@"\n',
            "df": "#!/bin/sh\nprintf '1K-blocks\\n209715200\\n'\n",
            "sha256sum": f"#!/bin/sh\nprintf '{self.DIGEST}  %s\\n' \"$1\"\n",
            "getent": f"#!/bin/sh\nprintf '%s:x:1000:1000::{base}/home:/bin/sh\\n' \"$2\"\n",
            "systemctl": "#!/bin/sh\n"
            + known
            + 'case "$1" in\n  show) if known "$5"; then echo loaded; else echo not-found; fi ;;\n  cat) known "$2"; exit $? ;;\n'
            f'  is-active) while IFS= read -r line; do [ "$line" = "$3" ] && exit 0; done < {fake}/active; exit 3 ;;\n'
            "  list-unit-files) ;;\n  *) exit 3 ;;\nesac\n",
            "timeout": f'#!/bin/sh\nprintf "%s\\n" "$*" >> {fake}/timeout_calls\n'
            f'while IFS= read -r address; do case "$*" in *"/dev/tcp/$address/"*) exit 0 ;; esac; done < {fake}/reachable\nexit 1\n',
        }
        for name in broken:
            programs[name] = programs[name] + "exit 1\n"
        return programs

    def docker_fake(self, base: Path) -> str:
        """A ``docker`` that lists the containers of the local daemon only when DOCKER_HOST names it and no context is set, and another daemon's otherwise."""
        return (
            f"#!{sys.executable}\nimport json, os, sys\nfake = {str(base / 'fake')!r}\n"
            "if os.path.exists(fake + '/docker_down'):\n    sys.exit(1)\n"
            "arguments = sys.argv[1:]\n"
            "if arguments[:2] != ['ps', '-a'] or '--format' not in arguments:\n    sys.exit(3)\n"
            "form = arguments[arguments.index('--format') + 1]\n"
            "if 'docker.service' not in open(fake + '/active').read().split():\n    open(fake + '/activated', 'w').write('x')\n"
            "daemons = json.load(open(fake + '/daemons.json'))\n"
            "local = os.environ.get('DOCKER_HOST') == 'unix:///var/run/docker.sock' and 'DOCKER_CONTEXT' not in os.environ\n"
            "rows = daemons['local' if local else 'context']\n"
            "if form == '{{.ID}} {{json (.Label \"com.docker.compose.project\")}}':\n"
            "    lines = [row[0] + ' ' + json.dumps(row[1], ensure_ascii=False) for row in rows]\n"
            "elif form == '{{.ID}} {{.Label \"com.docker.compose.project\"}}':\n"
            "    lines = [row[0] + ' ' + row[1] for row in rows]\n"
            "else:\n    sys.exit(3)\n"
            "sys.stdout.write(daemons['raw'] if local and daemons['raw'] is not None else ''.join(line + '\\n' for line in lines))\n"
            "sys.exit(1 if os.path.exists(fake + '/docker_fails') else 0)\n"
        )

    def machine(
        self,
        base: Path,
        *,
        files: Iterable[str] = (),
        texts: Mapping[str, str] | None = None,
        folders: Iterable[str] = (),
        docker_at: str | None = None,
        local: Sequence[tuple[str, str]] = (),
        context: Sequence[tuple[str, str]] = (),
        raw: str | None = None,
        active: Iterable[str] | None = None,
        flags: Iterable[str] = (),
        units: Iterable[str] = (),
        reachable: Iterable[str] = (),
        broken: Iterable[str] = (),
        filters_fail: bool = False,
        stand_ins: Mapping[str, str] | None = None,
        no_timeout: bool = False,
        tcp: str = "",
        tcp6: str | None = None,
        login_path: Iterable[str] = (),
        probe_shell: str = "/bin/sh",
    ) -> tuple[str, dict[str, str]]:
        """The probe command for a machine under ``base`` and the environment of its login."""
        programs = base / "usr" / "bin"
        programs.mkdir(parents=True)
        (base / "usr" / "sbin").mkdir()
        for name in self.LINKS:
            found = shutil.which(name)
            if found is not None:
                (programs / name).symlink_to(found)
        written = self.fakes(base, broken)
        if no_timeout:
            written.pop("timeout")
        if filters_fail:
            (programs / "awk").unlink()
            written["awk"] = "#!/bin/sh\necho none\nexit 2\n"
        for name, text in (stand_ins or {}).items():
            (programs / name).unlink(missing_ok=True)
            written[name] = text
        for name, text in written.items():
            (programs / name).write_text(text)
            (programs / name).chmod(stat.S_IRWXU)
        if docker_at is not None:
            (base / docker_at).mkdir(parents=True, exist_ok=True)
            (base / docker_at / "docker").write_text(self.docker_fake(base))
            (base / docker_at / "docker").chmod(stat.S_IRWXU)
        fake = base / "fake"
        fake.mkdir()
        (fake / "units").write_text("".join(f"{unit}\n" for unit in units))
        (fake / "reachable").write_text("".join(f"{address}\n" for address in reachable))
        (fake / "daemons.json").write_text(json.dumps({"local": list(local), "context": list(context), "raw": raw}))
        running = ("docker.service",) if active is None and docker_at is not None else (active or ())
        (fake / "active").write_text("".join(f"{unit}\n" for unit in running))
        for flag in flags:
            (fake / flag).write_text("x\n")
        for relative, text in {
            "etc/os-release": "ID=ubuntu\nVERSION_ID=24.04\n",
            "etc/machine-id": "0123456789abcdef0123456789abcdef\n",
            "proc/meminfo": "MemTotal:       15728640 kB\n",
            "proc/net/tcp": self.TCP_HEADER + tcp,
            **({"proc/net/tcp6": self.TCP_HEADER + tcp6} if tcp6 is not None else {}),
            **{relative: "x\n" for relative in files},
            **(texts or {}),
        }.items():
            (base / relative).parent.mkdir(parents=True, exist_ok=True)
            (base / relative).write_text(text)
        for relative in (*folders, "home", "root"):
            (base / relative).mkdir(parents=True, exist_ok=True)
        command = self.FOLDERS.sub(lambda found: f"{base}{found.group(1)}", vm_deploy.PROBE_COMMAND).replace("/bin/sh ", f"{probe_shell} ")
        path = ":".join([*(str(base / folder) for folder in login_path), str(programs)])
        return command, {"PATH": path, "HOME": str(base / "home")}

    def probe(self, login: str = "bash", **options: Any) -> tuple[dict[str, str], int]:
        """The ``name=value`` lines that the probe prints for the machine of ``options`` under the login shell ``login``, and its exit status."""
        shell = shutil.which(login)
        if shell is None:
            self.skipTest(f"{login} is not installed")
        if not Path(options.get("probe_shell", "/bin/sh")).exists():
            self.skipTest("the probe shell is not installed")
        with tempfile.TemporaryDirectory() as scratch:
            command, environment = self.machine(Path(scratch), **options)
            result = run_command(shell, ["-c", command], env=environment, timeout=60)
            self.activated = (Path(scratch) / "fake" / "activated").exists()
            calls = Path(scratch) / "fake" / "timeout_calls"
            self.connections = calls.read_text().splitlines() if calls.exists() else []
        return {key: value for key, _, value in (line.partition("=") for line in result.stdout.splitlines())}, result.returncode

    def state(self, **options: Any) -> dict[str, str]:
        """The fields of a probe that ended well."""
        fields, code = self.probe(**options)
        self.assertEqual(0, code)
        return fields

    @staticmethod
    def findings(fields: Mapping[str, str]) -> list[str]:
        return sorted(name for name, value in fields.items() if value == "found")


class UpTest(unittest.TestCase):
    """The order and the arguments of ``up`` with the playbooks and the host module's steps replaced by recorders."""

    def machine_state(self, ownership: str) -> tuple[host.Peer, vm_deploy.MachineState, vm_deploy.Probe, Connection]:
        probe = vm_deploy.Probe({"group": "example_group", "memory_kib": "15728640", "disk_kib": "209715200"})
        state = vm_deploy.MachineState(ADDRESS, FINGERPRINT, MACHINE_ID, 15360, 200, ownership)
        return host.Peer(ADDRESS, "n123"), state, probe, connection()

    def run_up(self, ownership: str) -> tuple[list[str], list[tuple[str, tuple[Any, ...], dict[str, Any]]]]:
        order: list[str] = []
        calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

        def recorder(name: str, result: Any = None) -> Any:
            def record(*args: Any, **kwargs: Any) -> Any:
                order.append(name)
                calls.append((name, args, kwargs))
                return result

            return record

        inputs = {"host_reserve_mib": 1000, "always_on_limits_mib": 1000, "spark_limit_mib": 1000}
        before = (host.HOST_USER, dict(os.environ))
        with (
            mock.patch.object(vm_deploy.ExistingMachine, "state", lambda _self: self.machine_state(ownership)),
            mock.patch.object(vm_deploy, "vm_configuration", lambda: CONFIGURATION),
            mock.patch.object(vm_deploy, "claim_machine", recorder("claim")),
            mock.patch.object(vm_deploy, "vm_heavy_inputs", lambda: inputs),
            mock.patch.object(host, "platform_commit", lambda *_args, **_kwargs: "a" * 40),
            mock.patch.object(host, "run_ansible", recorder("ansible")),
            mock.patch.object(host, "place_external_secrets", recorder("secrets")),
            mock.patch.object(host, "place_aistor_licence", recorder("licence", "absent")),
            mock.patch.object(host, "report_aistor_state", recorder("report")),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            self.assertEqual(0, vm_deploy.vm_up(vm_deploy.ExistingMachine(NAME, LOGIN, FINGERPRINT)))
        self.assertEqual(before, (host.HOST_USER, dict(os.environ)))
        return order, calls

    def test_up_claims_a_clean_machine_before_the_first_playbook_and_never_claims_a_marked_one(self) -> None:
        self.assertEqual(["claim", "ansible", "secrets", "ansible", "licence", "ansible", "report", "ansible"], self.run_up("clean")[0])
        self.assertEqual(["ansible", "secrets", "ansible", "licence", "ansible", "report", "ansible"], self.run_up("marked")[0])

    def test_every_step_gets_the_connection_of_the_machine_and_the_host_modules_state_is_unchanged(self) -> None:
        _, calls = self.run_up("marked")
        self.assertEqual(7, len(calls))
        for name, args, kwargs in calls:
            with self.subTest(step=name):
                found = [item for item in (*args, *kwargs.values()) if isinstance(item, Connection)]
                self.assertEqual(1, len(found))
                self.assertEqual(LOGIN, found[0].user)
                self.assertEqual("inventory_vm.yml", found[0].inventory)
        self.assertEqual("ubuntu", host.HOST_USER)

    def test_the_variables_of_every_playbook_name_the_machines_user_and_group_for_the_files_of_the_unlock_key_and_the_checkout(self) -> None:
        _, calls = self.run_up("marked")
        playbooks = [call for call in calls if call[0] == "ansible"]
        self.assertEqual(4, len(playbooks))
        for _, args, _ in playbooks:
            variables = args[2]
            for name in ("unlock_key_owner", "runner_checkout_owner"):
                self.assertEqual(LOGIN, variables[name])
            for name in ("unlock_key_group", "runner_checkout_group"):
                self.assertEqual("example_group", variables[name])
            self.assertEqual("vm", variables["deploy_target"])

    def test_the_launcher_never_changes_the_host_modules_state_or_this_process_environment(self) -> None:
        text = (ROOT / "scripts" / "infra" / "vm_deploy.py").read_text()
        for forbidden in ("host.HOST_USER =", "os.environ.update", "os.environ[", "ANSIBLE_INVENTORY"):
            self.assertNotIn(forbidden, text)


class UpAtTheProcessBoundaryTest(unittest.TestCase):
    """``up`` from the first Tailscale call to the last playbook, with only each module's one process launcher replaced: every program that it starts is
    recorded with the environment it got, and the answers are those of a good machine."""

    def run_up(self, ownership: str, licence: str, memory_mib: int = 32768) -> list[tuple[str, list[str], dict[str, Any]]]:
        calls: list[tuple[str, list[str], dict[str, Any]]] = []
        answer = (GOOD_ANSWER if ownership == "marked" else CLEAN_ANSWER).replace("memory_kib=15728640", f"memory_kib={memory_mib * 1024}")
        policies = {host.LICENCE_SUDOERS_FILE: host.LICENCE_POLICY_SOURCE, host.INTAKE_SUDOERS: host.INTAKE_POLICY_SOURCE}

        def fake(program: str, arguments: list[str], **options: Any) -> Any:
            calls.append((program, list(arguments), options))
            name, code, text = Path(program).name.lower(), 0, ""
            if name == "tailscale":
                text = status(peer())
            elif name == "ssh-keyscan":
                text = KEYSCAN_LINE
            elif name == "git":
                text = "a" * 40 + "\n"
            elif name == "security":
                code = 44
            elif name == "ansible-playbook":
                text = AnsibleRunTest.RECAP_OK
            elif name == "ssh" and arguments[-1] == vm_deploy.PROBE_COMMAND:
                text = answer
            elif name == "ssh" and arguments[-2] == "/usr/bin/sha256sum":
                text = f"{hashlib.sha256(policies[arguments[-1]].read_bytes()).hexdigest()}  {arguments[-1]}\n"
            elif name == "ssh" and arguments[-1] == f"cat {host.AISTOR_STATE_FILE}":
                text = "started\n"
            elif name == "ssh" and arguments[-len(host.LICENCE_COMMAND) :] == host.LICENCE_COMMAND:
                text = "placed\n"
            return mock.Mock(returncode=code, stdout=text, stderr="")

        def fake_bytes(program: str, arguments: list[str], **options: Any) -> CompletedProcess[bytes]:
            result = fake(program, arguments, **options)
            return CompletedProcess([program, *arguments], result.returncode, result.stdout.encode(), b"")

        def fake_session(program: str, arguments: list[str], *, answer: Any, **options: Any) -> tuple[bool, CompletedProcess[bytes]]:
            """A session whose script says that it is ready: the answer is read inside it, as the real call reads it."""
            result = fake_bytes(program, arguments, **options)
            answer(Deadline(time.monotonic() + 60))
            return True, result

        def intake(_declared: list[Any], ask_host: Any, send_value: Any, source: Any, _write: Any) -> None:
            item = types.SimpleNamespace(name="example_secret", key="example_key")
            ask_host(item.name, lambda _deadline: "{}")

            def document(deadline: Deadline) -> str:
                with contextlib.suppress(external_intake.IntakeError):
                    source(item, deadline)
                return "{}"

            send_value(item.name, document)

        machine = vm_deploy.ExistingMachine(NAME, LOGIN, FINGERPRINT)
        with contextlib.ExitStack() as stack:
            for module in (host, vm_deploy, aistor_licence, external_intake):
                stack.enter_context(mock.patch.object(module, "run_command", fake))
            stack.enter_context(mock.patch.object(host, "run_bytes", fake_bytes))
            stack.enter_context(mock.patch.object(host, "run_after_ready", fake_session))
            stack.enter_context(mock.patch.object(host, "kept_note", lambda *_args, **_kwargs: "kept"))
            stack.enter_context(mock.patch.object(vm_deploy, "vm_configuration", lambda: CONFIGURATION | {"EXTERNAL_SECRETS_SOURCE": "openbao"}))
            stack.enter_context(mock.patch.object(external_intake, "run_intake", intake))
            if licence == "present":
                stack.enter_context(mock.patch.object(aistor_licence, "read_licence", lambda *_args, **_kwargs: "licence text"))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            try:
                self.assertEqual(0, vm_deploy.vm_up(machine))
            finally:
                machine.release()
        return calls

    @staticmethod
    def guarded(options: Mapping[str, Any]) -> bool:
        environment = options.get("env")
        return environment is not None and "PATH" in environment and all(environment.get(name) == value for name, value in vm_deploy.NO_CLOUD.items())

    def test_every_program_that_up_starts_gets_the_guarded_no_cloud_environment(self) -> None:
        for ownership, licence in (("clean", "keychain"), ("marked", "present")):
            with self.subTest(ownership=ownership, licence=licence):
                calls = self.run_up(ownership, licence)
                self.assertLessEqual({"tailscale", "ssh-keyscan", "ssh", "git", "security", "ansible-playbook"}, {Path(call[0]).name.lower() for call in calls})
                unguarded = [f"call {index}: {Path(program).name}" for index, (program, _, options) in enumerate(calls) if not self.guarded(options)]
                self.assertEqual([], unguarded)

    def test_the_heavy_figure_that_every_playbook_gets_is_the_machines_memory_less_the_three_limits(self) -> None:
        for memory, figure in ((32768, 5888), (28060, 1180)):
            with self.subTest(memory=memory):
                calls = self.run_up("marked", "present", memory)
                playbooks = [args for program, args, _ in calls if Path(program).name == "ansible-playbook"]
                self.assertEqual(4, len(playbooks))
                for args in playbooks:
                    self.assertEqual(figure, json.loads(args[args.index("--extra-vars") + 1])["compose_stack_heavy_memory_mib"])

    def test_up_removes_the_pin_that_it_made(self) -> None:
        calls = self.run_up("marked", "present")
        pins = {path for _, args, _ in calls for argument in args for path in re.findall(r"UserKnownHostsFile=(\S+)", argument)}
        self.assertEqual(1, len(pins))
        self.assertFalse(Path(next(iter(pins))).exists())


class AnsibleRunTest(unittest.TestCase):
    """A playbook run on a machine is proven by positive evidence, and its environment holds nothing inherited that could change which plays run."""

    RECAP_OK = "PLAY RECAP *****\nplatform                   : ok=12   changed=3    unreachable=0    failed=0    skipped=1    rescued=0    ignored=0\n"

    def run_playbook(self, stdout: str, stderr: str = "", returncode: int = 0, link: Connection | None = None) -> list[Any]:
        seen: list[Any] = []

        def fake(program: str, arguments: list[str], **options: Any) -> Any:
            seen.append((program, arguments, options))
            return mock.Mock(returncode=returncode, stdout=stdout, stderr=stderr)

        with (
            mock.patch.object(host, "run_command", fake),
            mock.patch.object(host, "kept_note", lambda *_args, **_kwargs: "kept"),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            host.run_ansible("vm", ADDRESS, {"x": 1}, "host.yml", link)
        return seen

    def test_a_run_with_a_recap_of_the_host_passes(self) -> None:
        seen = self.run_playbook(self.RECAP_OK, link=connection())
        _, arguments, options = seen[0]
        self.assertEqual(["--inventory", "inventory_vm.yml", "host.yml"], arguments[:3])
        self.assertEqual(LOGIN, options["env"]["PLATFORM_USER"])
        self.assertEqual(ADDRESS, options["env"]["PLATFORM_HOST"])
        self.assertEqual("no-such-profile", options["env"]["AWS_PROFILE"])

    def test_a_run_that_matched_no_host_is_no_deploy_even_with_exit_status_zero(self) -> None:
        for label, stdout, stderr in (
            ("no recap", "PLAY [x] ***\nskipping: no hosts matched\n", ""),
            ("warning", self.RECAP_OK, "[WARNING]: Could not match supplied host pattern, ignoring: platform"),
            ("only localhost", "PLAY RECAP ***\nlocalhost : ok=1 changed=0 unreachable=0 failed=0 skipped=0 rescued=0 ignored=0\n", ""),
            ("nothing passed", self.RECAP_OK.replace("ok=12", "ok=0"), ""),
            ("unreachable", self.RECAP_OK.replace("unreachable=0", "unreachable=1"), ""),
            ("failed", self.RECAP_OK.replace("failed=0", "failed=2"), ""),
        ):
            with self.subTest(label=label), self.assertRaises(FixedHostError):
                self.run_playbook(stdout, stderr, link=connection())

    def test_an_inherited_ansible_setting_is_dropped_for_a_machine_and_kept_for_the_ec2_host(self) -> None:
        inherited = {"ANSIBLE_INVENTORY_ENABLED": "ini", "ANSIBLE_INVENTORY": "/etc/example/other", "ANSIBLE_STDOUT_CALLBACK": "json", "KEEP_ME": "yes"}
        with mock.patch.dict(os.environ, inherited):
            machine = host.ansible_environment("vm", ADDRESS, connection())
            ec2 = host.ansible_environment("vm", ADDRESS, None)
        for name in ("ANSIBLE_INVENTORY_ENABLED", "ANSIBLE_INVENTORY", "ANSIBLE_STDOUT_CALLBACK"):
            self.assertNotIn(name, machine)
            self.assertIn(name, ec2)
        self.assertEqual("yes", machine["KEEP_ME"])
        self.assertEqual("ansible.cfg", machine["ANSIBLE_CONFIG"])
        self.assertNotIn("PLATFORM_USER", ec2)

    def test_the_ec2_hosts_run_needs_no_recap_and_gets_no_inventory_argument(self) -> None:
        seen = self.run_playbook("")
        self.assertEqual(["host.yml", "--extra-vars"], seen[0][1][:2])


class VariablesTest(unittest.TestCase):
    def test_the_workload_variables_name_each_project_workload_with_its_fixed_group_and_no_role(self) -> None:
        variables = vm_deploy.vm_variables(CONFIGURATION, "a" * 40, 5000, LOGIN, "example_group")
        self.assertEqual(host.AISTOR_REGION, variables["workload_access_region"])
        self.assertEqual("us-west-2", variables["airbyte_aws_region"])
        workloads = {item["name"]: item for item in variables["workload_access_workloads"]}
        self.assertEqual(set(host.PROJECT_WORKLOAD_GIDS), set(workloads))
        for name, gid in host.PROJECT_WORKLOAD_GIDS.items():
            self.assertEqual({"name": name, "gid": gid}, workloads[name])

    def test_the_heavy_figure_is_the_machines_memory_less_the_three_limits_and_not_an_instance_type(self) -> None:
        inputs = heavy_inputs_document(staged_limits(snapshot()))
        self.assertEqual(40000 - sum(inputs.values()), vm_deploy.heavy_memory_mib(40000, inputs))

    def test_the_figure_of_a_machine_counts_every_always_on_service_as_the_ec2_hosts_does(self) -> None:
        """The machine starts what the EC2 host starts, so its inputs are the same document. The limits sum to 26880 MiB: a 28 GiB machine keeps a small
        heavy figure and a 24 GiB machine is refused."""
        inputs = heavy_inputs_document(staged_limits(snapshot()))
        self.assertTrue(vm_deploy.vm_heavy_inputs() == inputs, "the machine's inputs are not the ones of the limits file")
        self.assertTrue(vm_deploy.heavy_memory_mib(40000, inputs) == 13120, "the figure of the limits is not the recorded one")
        self.assertTrue(vm_deploy.heavy_memory_mib(28060, inputs) == 1180, "the 28 GiB machine's figure is not the recorded one")
        with self.assertRaises(FixedHostError):
            vm_deploy.heavy_memory_mib(24576, inputs)

    def test_a_staged_limit_fails_the_figure_test_when_the_work_tree_copy_is_restored(self) -> None:
        """A staged PostgreSQL limit 1024 MiB above the committed one changes the machine's figure: the test reads what the index holds."""
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            limits = ansible.parent / "compose" / "limits.yml"
            original = limits.read_text()
            postgres = "  postgres:\n    runtime: compose\n    group: supporting\n    memory_limit_mib: 1024\n"
            self.assertIn(postgres, original)
            track(limits, original.replace(postgres, postgres.replace("1024", "2048")))
            limits.write_text(original)
            name = "test_the_figure_of_a_machine_counts_every_always_on_service_as_the_ec2_hosts_does"
            with self.assertRaises(AssertionError) as failed:
                getattr(VariablesTest(name), name)()
        self.assertFalse("12096" in "".join(traceback.format_exception(failed.exception)), "the failure shows the staged figure")

    def test_a_machine_with_too_little_memory_for_a_heavy_job_is_refused_like_terraform_refuses_it(self) -> None:
        inputs = {"host_reserve_mib": 4096, "always_on_limits_mib": 8000, "spark_limit_mib": 4000}
        for memory in (16096, 100):
            with self.subTest(memory=memory), self.assertRaises(FixedHostError) as raised:
                vm_deploy.heavy_memory_mib(memory, inputs)
            self.assertIn("heavy", str(raised.exception))
        self.assertEqual(1, vm_deploy.heavy_memory_mib(16097, inputs))

    def test_the_deploy_variables_mark_the_machine_target_and_hold_the_host_figures_of_the_same_function(self) -> None:
        variables = vm_deploy.vm_variables(CONFIGURATION, "a" * 40, 5000, LOGIN, "example_group")
        self.assertEqual("vm", variables["deploy_target"])
        self.assertEqual(5000, variables["compose_stack_heavy_memory_mib"])
        self.assertNotIn("workload_access_vm_host_role_arn", variables)
        host_side = host.deploy_variables({**CONFIGURATION, "AWS_PROFILE": "unused"}, "a" * 40)
        for name, value in host_side.items():
            self.assertEqual(value, variables[name])
        self.assertEqual("fixed_sample", variables["airbyte_connection_scope"])


class InventoryTest(unittest.TestCase):
    def test_the_machine_inventory_is_its_own_file_with_no_ec2_name_and_the_address_and_user_from_the_environment(self) -> None:
        """The static half: the file names no EC2 host or login and Ansible gives its hosts the machine target and a local controller. That the address
        and the login come from PLATFORM_HOST and PLATFORM_USER, each on its own, is Ansible's own answer in tests/slow/test_vm_deploy_ansible.py
        (MachineInventoryTest): the ad hoc run that renders them starts Ansible's local worker channel, so it runs in the slow group."""
        text = (ansible_tree() / "inventory_vm.yml").read_text()
        self.assertFalse("platform-dev" in text or "ubuntu" in text, "the machine inventory names an EC2 host or its login")
        self.assertTrue(host_variables(snapshot(), *MACHINE_HOST).get("deploy_target") == "vm", "Ansible does not give the machine the machine target")
        local = host_variables(snapshot(), "inventory_vm.yml", "localhost")
        self.assertTrue(local.get("ansible_connection") == "local", "Ansible does not run the controller's tasks locally")

    def test_a_wrong_staged_target_fails_the_inventory_test_by_a_fixed_reason_and_never_by_its_value(self) -> None:
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            inventory = ansible / "inventory_vm.yml"
            original = inventory.read_text()
            track(inventory, original.replace("deploy_target: vm", "deploy_target: plantedtarget"))
            inventory.write_text(original)
            name = "test_the_machine_inventory_is_its_own_file_with_no_ec2_name_and_the_address_and_user_from_the_environment"
            with self.assertRaises(AssertionError) as failed:
                getattr(InventoryTest(name), name)()
        self.assertFalse("plantedtarget" in "".join(traceback.format_exception(failed.exception)), "the failure shows the staged target")

    def test_a_staged_variable_that_ansible_merges_fails_the_owner_and_marker_tests_by_a_fixed_reason(self) -> None:
        owners = "test_the_owners_of_the_unlock_key_and_the_checkout_come_from_the_launcher_and_not_from_the_inventory"
        group = "  children:\n    planted_group:\n      hosts:\n        platform:\n"
        plants = (
            (InventoryTest, owners, (("inventory_vm.yml", group), ("group_vars/planted_group.yml", "unlock_key_owner: plantedowner\n"))),
            (
                PreflightTest,
                "test_the_marker_of_the_launcher_is_the_marker_of_the_playbooks",
                (("host_vars/platform.yml", "deploy_owner_marker_path: /plantedowner\n"),),
            ),
        )
        for case, name, files in plants:
            with self.subTest(test=name), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                for relative, added in files:
                    planted = ansible / relative
                    track(planted, f"{planted.read_text() if planted.exists() else ''}{added}")
                with self.assertRaises(AssertionError) as failed:
                    getattr(case(name), name)()
                self.assertFalse("plantedowner" in "".join(traceback.format_exception(failed.exception)), "the failure shows the staged value")

    def test_a_staged_inventory_value_that_ansible_merges_into_the_same_answer_still_fails_the_layer_checks_by_a_fixed_reason(self) -> None:
        """A value that an inventory writes beside an equal default gives the same merged answer; Ansible's layers (``inventory_layers``) still tell it."""
        ec2_target = ("inventory.yml", "      ansible_user: ubuntu\n", "      ansible_user: ubuntu\n      deploy_target: host\n")
        group = "all:\n  children:\n    planted:\n      hosts:\n        platform:\n      vars:\n        {}\n  hosts:\n"
        plants = (
            (InventoryTest, "test_the_ec2_inventory_and_the_defaults_stay_the_host_target", (ec2_target,)),
            (
                InventoryTest,
                "test_the_ec2_inventory_and_the_defaults_stay_the_host_target",
                (("inventory.yml", "all:\n  hosts:\n", "all:\n  vars:\n    deploy_target: host\n  hosts:\n"),),
            ),
            (
                switches.SwitchListTest,
                "test_the_target_is_host_by_default_vm_in_the_machine_inventory_and_absent_from_the_ec2_inventory",
                (("inventory.yml", "all:\n  hosts:\n", group.format("deploy_target: host")),),
            ),
            (
                InventoryTest,
                "test_the_owners_of_the_unlock_key_and_the_checkout_come_from_the_launcher_and_not_from_the_inventory",
                (("inventory_vm.yml", "all:\n  hosts:\n", group.format("runner_checkout_group: '{{ runner_checkout_group | default(omit) }}'")),),
            ),
            (
                InventoryTest,
                "test_the_ec2_inventory_and_the_defaults_stay_the_host_target",
                (("group_vars/all.yml", "deploy_target: host\n", "deploy_target: vm\n"), ec2_target),
            ),
            (
                InventoryTest,
                "test_the_owners_of_the_unlock_key_and_the_checkout_come_from_the_launcher_and_not_from_the_inventory",
                (("inventory_vm.yml", "      deploy_target: vm\n", "      deploy_target: vm\n      unlock_key_owner: ubuntu\n"),),
            ),
            (
                PreflightTest,
                "test_the_marker_of_the_launcher_is_the_marker_of_the_playbooks",
                (
                    ("group_vars/all.yml", f"deploy_owner_marker_path: {vm_deploy.MARKER_PATH}\n", "deploy_owner_marker_path: /plantedowner\n"),
                    ("inventory.yml", "      ansible_user: ubuntu\n", f"      ansible_user: ubuntu\n      deploy_owner_marker_path: {vm_deploy.MARKER_PATH}\n"),
                    ("inventory_vm.yml", "      deploy_target: vm\n", f"      deploy_target: vm\n      deploy_owner_marker_path: {vm_deploy.MARKER_PATH}\n"),
                ),
            ),
            (
                switches.SwitchListTest,
                "test_the_target_is_host_by_default_vm_in_the_machine_inventory_and_absent_from_the_ec2_inventory",
                (ec2_target,),
            ),
        )
        for case, name, files in plants:
            with self.subTest(test=name, files=len(files)), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                for relative, old, new in files:
                    planted = ansible / relative
                    original = planted.read_text()
                    self.assertIn(old, original)
                    track(planted, original.replace(old, new, 1))
                    planted.write_text(original)
                with self.assertRaises(AssertionError) as failed:
                    getattr(case(name), name)()
                self.assertFalse("plantedowner" in "".join(traceback.format_exception(failed.exception)), "the failure shows the staged value")

    def test_the_owners_of_the_unlock_key_and_the_checkout_come_from_the_launcher_and_not_from_the_inventory(self) -> None:
        ec2, machine = host_variables(snapshot(), *DEFAULT_HOST), host_variables(snapshot(), *MACHINE_HOST)
        for name in ("unlock_key_owner", "unlock_key_group", "runner_checkout_owner", "runner_checkout_group"):
            self.assertTrue(machine.get(name) == ec2.get(name), f"Ansible gives the machine its own {name} from its inventory")
            _, declared, exported = inventory_layers(snapshot(), MACHINE_HOST[0])
            self.assertTrue(name not in declared[MACHINE_HOST[1]], f"the machine's inventory sets {name} itself")
            self.assertTrue(name not in exported[MACHINE_HOST[1]], f"a variables file gives the machine {name}")

    def test_the_ec2_inventory_and_the_defaults_stay_the_host_target(self) -> None:
        ec2 = host_variables(snapshot(), *DEFAULT_HOST)
        self.assertTrue(ec2.get("deploy_target") == "host", "Ansible does not give the EC2 host the host target")
        self.assertTrue(ec2.get("ansible_user") == "ubuntu", "Ansible does not give the EC2 host its login")
        defaults, own, exported = inventory_layers(snapshot(), DEFAULT_HOST[0])
        self.assertTrue(defaults.get("deploy_target") == "host", "the group defaults do not give the host target")
        self.assertTrue(own[DEFAULT_HOST[1]].get("ansible_user") == "ubuntu", "the EC2 inventory does not set its login")
        self.assertTrue("deploy_target" not in own[DEFAULT_HOST[1]], "the EC2 inventory sets the target itself")
        self.assertTrue(
            all(own[DEFAULT_HOST[1]].get(name, Ellipsis) == value for name, value in exported[DEFAULT_HOST[1]].items()),
            "a variables file adds or changes a variable of the EC2 host",
        )

    def test_a_wrong_login_in_the_ec2_inventory_is_found_when_a_variables_file_gives_the_host_the_right_one(self) -> None:
        """Ansible's export merges ``host_vars`` into a host's variables, so a staged ``host_vars/platform.yml`` that gives ``ubuntu`` would hide a wrong
        login that ``inventory.yml`` itself declares; each layer is checked as it is declared."""
        name = "test_the_ec2_inventory_and_the_defaults_stay_the_host_target"
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            inventory = ansible / "inventory.yml"
            original = inventory.read_text()
            self.assertIn("      ansible_user: ubuntu\n", original)
            track(inventory, original.replace("      ansible_user: ubuntu\n", "      ansible_user: plantedlogin\n", 1))
            inventory.write_text(original)
            track(ansible / "host_vars" / "platform.yml", "ansible_user: ubuntu\n")
            with self.assertRaises(AssertionError) as failed:
                getattr(InventoryTest(name), name)()
        self.assertNotIn("plantedlogin", "".join(traceback.format_exception(failed.exception)))


class YamlReaderTest(unittest.TestCase):
    """The YAML files that these tests read themselves go through one strict reader: a file that does not load is refused by its place, never its text."""

    def test_a_key_that_overrides_a_merged_key_is_read_and_a_key_written_twice_in_one_mapping_is_refused(self) -> None:
        chain = b"base: &base {a: 1}\nmiddle: &middle\n  <<: *base\n  a: 2\nchild:\n  <<: *middle\n  b: 3\n"
        self.assertEqual({"base": {"a": 1}, "middle": {"a": 2}, "child": {"a": 2, "b": 3}}, yaml_document("chain.yml", chain))
        with self.assertRaises(ScanRefusal) as refused:
            yaml_document("twice.yml", b"base: &base {a: 1}\nchild:\n  <<: *base\n  a: 2\n  a: 3\n")
        self.assertIn("twice.yml:5", str(refused.exception))

    def test_a_file_that_does_not_load_or_repeats_a_key_is_refused_by_its_place_and_never_by_its_text(self) -> None:
        for text in ("a: 1\nb: plantedsecretvalue: here\n", "a: 1\nb: !!int plantedsecretvalue\n", "true: 1\nyes: plantedsecretvalue\n"):
            with (
                self.subTest(text=text),
                tempfile.TemporaryDirectory() as scratch,
                mock.patch.object(sys.modules[__name__], "ansible_tree", lambda: Path(scratch) / "ansible"),
            ):
                (Path(scratch) / "ansible").mkdir()
                (Path(scratch) / "ansible" / "planted.yml").write_text(text)
                try:
                    yaml_file("planted.yml")
                except Exception as error:
                    printed = "".join(traceback.format_exception(error))
                    self.assertIsInstance(error, ScanRefusal, printed)
                else:
                    self.fail("a file that does not load was read")
                self.assertIn("planted.yml:2", printed)
                self.assertNotIn("plantedsecretvalue", printed)


class InventoryLayersTest(unittest.TestCase):
    def test_a_host_declared_only_as_a_member_of_a_child_group_is_read_with_its_group_s_variables(self) -> None:
        """The machine named only under a child group's ``hosts``, with no variables of its own: the export lists it as a member and not under
        ``hostvars``, and each layer still holds it, with the variables that the group declares."""
        inventory = (
            "all:\n  children:\n    planted_group:\n      hosts:\n        platform:\n"
            "      vars:\n        ansible_user: planted_user\n        deploy_target: vm\n"
        )
        with tempfile.TemporaryDirectory() as scratch:
            tree = Path(scratch) / "tree"
            (tree / "ansible").mkdir(parents=True)
            (tree / "ansible" / "ansible.cfg").write_text("[defaults]\n")
            (tree / "ansible" / "inventory.yml").write_text(inventory)
            _, declared, exported = inventory_layers(tree, "inventory.yml")
        self.assertEqual({"ansible_user": "planted_user", "deploy_target": "vm"}, declared["platform"])
        self.assertEqual({}, exported["platform"])


if __name__ == "__main__":
    unittest.main()

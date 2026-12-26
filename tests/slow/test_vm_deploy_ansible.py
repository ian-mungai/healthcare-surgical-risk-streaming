"""The existing-machine deploy's Docker checks and Docker endpoint, run through the real ``ansible-playbook`` on this computer.

The Docker role's check task runs the launcher's Docker read on a scratch machine (``tests.fast.test_vm_deploy.ProbeMachine``) with values in the
environment that a login on the machine could hand Ansible's modules. Each playbook's environment runs a Compose call, a Docker call and a shell call
against a recording ``docker``. These runs use stand-in commands, not each playbook's own tasks: the static tests in
``tests/fast/test_vm_target_switches.py`` show that every Docker and Compose call of the playbooks is of these forms.
"""

from __future__ import annotations

import json
import tempfile
import traceback
import unittest
from collections.abc import Sequence
from pathlib import Path
from typing import Any, cast

from scripts.infra import vm_deploy
from tests.fast.scan_forms import yaml_document
from tests.fast.test_vm_deploy import CONFIGURATION, ID_A, ID_B, LOGIN, ProbeMachine, ansible_tree
from tests.fast.test_vm_target_switches import scratch_ansible, track
from tests.slow.ansible_support import PLAYBOOK_SECONDS, ansible_command, run_playbook
from tests.slow.test_vm_deploy_probe import LISTINGS, failing

# The Docker role's check task, relative to the ansible folder of the staged snapshot (``ansible_tree``) that every run of this module reads.
CHECK = Path("roles") / "docker" / "tasks" / "inventory.yml"
FIRST_CHECK = ("docker=absent", "docker=none", "docker=ours")
# Values that a login on the machine could hand Ansible's modules: names of the script's own variables, another daemon and another Compose project. None
# may change the read or the endpoint.
HOSTILE = {
    "state": "ours",
    "list": "",
    "listing": ".",
    "client": "",
    "format": "x",
    "daemon": "",
    "DOCKER_HOST": "tcp://192.0.2.1:2375",
    "DOCKER_CONTEXT": "other",
    "COMPOSE_PROJECT_NAME": "another_project",
}


def run_play(folder: Path, plays: list[dict[str, Any]], variables: dict[str, Any], inherited: dict[str, str]) -> Any:
    """Run ``plays`` on localhost with ``variables`` as one JSON document, as the launcher passes them, and the ``inherited`` environment."""
    playbook = folder / "play.yml"
    playbook.write_text(json.dumps(plays))
    return run_playbook(folder, playbook, ["-i", "localhost,", "-c", "local", "-e", json.dumps(variables)], inherited=inherited)


class DockerCheckTest(ProbeMachine):
    """The Docker role's check task reads the machine's Docker as the probe does and passes only one accepted state and its newline."""

    def check(self, command: list[str], accepted: Sequence[str] = FIRST_CHECK) -> tuple[str, int, bool]:
        """What the role's check task read with ``command`` as the inventory command: the output and exit status that Ansible's command module saw, and
        whether the check refused the machine."""
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            result = folder / "result.json"
            record = "{{ {'rc': deploy_docker_inventory.rc, 'stdout': deploy_docker_inventory.stdout, 'refused': refused | default(false)} | to_json }}"
            block = {
                "block": [{"ansible.builtin.include_tasks": str(ansible_tree() / CHECK), "vars": {"deploy_docker_inventory_accepted": list(accepted)}}],
                "rescue": [{"ansible.builtin.set_fact": {"refused": True}}],
                "always": [{"ansible.builtin.copy": {"dest": str(result), "content": record}}],
            }
            ran = run_play(folder, [{"hosts": "localhost", "gather_facts": False, "tasks": [block]}], {"deploy_docker_inventory_command": command}, HOSTILE)
            self.assertTrue(result.exists(), ran.stdout[-2000:] + ran.stderr[-2000:])
            seen = json.loads(result.read_text())
        return seen["stdout"], seen["rc"], seen["refused"]

    def inventory(self, **options: Any) -> tuple[str, int, bool]:
        """What the check read for the machine of ``options`` with the launcher's own inventory command."""
        argv = vm_deploy.vm_variables(CONFIGURATION, "a" * 40, 5000, LOGIN, "example_group")["deploy_docker_inventory_command"]
        with tempfile.TemporaryDirectory() as scratch:
            base = Path(scratch)
            self.machine(base, **options)
            return self.check([self.FOLDERS.sub(lambda found: f"{base}{found.group(1)}", part) for part in argv])

    def test_the_check_reads_the_machines_docker_as_the_probe_does_whatever_the_login_hands_ansible(self) -> None:
        cases: dict[str, dict[str, Any]] = {
            "no docker": {},
            "no container": {"docker_at": "usr/bin"},
            "only the deploy's own": {"docker_at": "usr/bin", "local": [(ID_A, "surgical_risk")]},
            "one other": {"docker_at": "usr/bin", "local": [(ID_A, "surgical_risk"), (ID_B, "another_project")]},
            "a label with a newline": {"docker_at": "usr/bin", "local": [(ID_A, "surgical_risk\n")], "context": [(ID_A, "surgical_risk\n")]},
            "another only in a context": {"docker_at": "usr/bin", "local": [(ID_A, "surgical_risk")], "context": [(ID_B, "other")]},
            "another in the local daemon only": {"docker_at": "usr/bin", "local": [(ID_B, "other")], "context": []},
            "a client in snap": {"docker_at": "snap/bin", "local": [(ID_B, "other")]},
            "a socket without a client": {"files": ["run/docker.sock"]},
            "docker that does not answer": {"docker_at": "usr/bin", "local": [(ID_A, "surgical_risk")], "flags": ["docker_down"]},
            "an own row and a blank row": {"docker_at": "usr/bin", "raw": f'{ID_A} "surgical_risk"\n\n'},
            "a NUL byte in the project label": {"docker_at": "usr/bin", "raw": f'{ID_A} "surgical\x00_risk"\n'},
            "a stopped service": {"docker_at": "usr/bin", "local": [(ID_B, "other")], "units": ["docker.service", "docker.socket"], "active": []},
        }
        for label, options in cases.items():
            with self.subTest(case=label):
                state = f"docker={self.state(**options)['docker']}"
                self.assertEqual((f"{state}\n", 0, state not in FIRST_CHECK), self.inventory(**options))

    def test_the_check_refuses_a_filter_that_prints_a_state_and_fails(self) -> None:
        for label, rows in (("foreign", [(ID_B, "other")]), ("own", [(ID_A, "surgical_risk")])):
            with self.subTest(list=label):
                printed, code, refused = self.inventory(docker_at="usr/bin", local=rows, filters_fail=True)
                self.assertTrue(refused, (printed, code))

    def test_the_check_refuses_a_list_or_a_byte_reader_that_prints_a_current_listing_and_fails(self) -> None:
        """Each listing is in the format that the probe reads now, and the same byte reader with status 0 gives its state, so removing either exit-status
        check of the probe alone fails this test."""
        for state, printed in LISTINGS.items():
            listing = " ".join(str(byte) for byte in printed.encode())
            cases: dict[str, dict[str, Any]] = {
                "a list that fails": {"docker_at": "usr/bin", "raw": printed, "flags": ["docker_fails"]},
                "a byte reader that exits 2": {"docker_at": "usr/bin", "stand_ins": {"od": failing(listing, 2)}},
            }
            for label, options in cases.items():
                with self.subTest(state=state, case=label):
                    self.assertEqual(("docker=unreadable\n", 0, True), self.inventory(**options))
            with self.subTest(state=state, case="a byte reader that ends well"):
                expected = (f"docker={state}\n", 0, f"docker={state}" not in FIRST_CHECK)
                self.assertEqual(expected, self.inventory(docker_at="usr/bin", stand_ins={"od": failing(listing, 0)}))

    def test_the_check_passes_only_one_accepted_state_and_one_newline(self) -> None:
        cases = {
            "docker=ours\n": False,
            "docker=none\n": False,
            "docker=ours\n\n": True,
            "docker=ours": True,
            "docker=ours\r\n": True,
            "\ndocker=ours\n": True,
            "docker=ours\ndocker=foreign\n": True,
            "docker=foreign\n": True,
            "\n": True,
        }
        for printed, refused in cases.items():
            with self.subTest(printed=printed):
                self.assertEqual((printed, 0, refused), self.check(["/bin/sh", "-c", 'printf "%s" "$0"', printed]))


class DockerEndpointTest(unittest.TestCase):
    """Each playbook's environment binds Docker to the local daemon that the Docker role manages and Compose to the project whose label the probe reads,
    whatever DOCKER_HOST, DOCKER_CONTEXT or COMPOSE_PROJECT_NAME the login hands Ansible."""

    PLAYBOOKS = ("host.yml", "stack.yml", "storage.yml", "connection.yml")
    RECORDER = (
        "#!/bin/sh\nproject=none\nprevious=\n"
        'for argument in "$@"; do\n  if [ "$previous" = --project-name ]; then project=$argument; fi\n  previous=$argument\ndone\n'
        'printf \'%s %s %s %s %s\\n\' "$1" "${DOCKER_HOST-unset}" "${DOCKER_CONTEXT-unset}" "${COMPOSE_PROJECT_NAME-unset}" "$project" '
        '>> "${0%/bin/docker}/calls.txt"\n'
    )

    def test_every_playbooks_docker_and_compose_calls_reach_the_local_socket_and_the_deploys_project_whatever_the_login_hands_ansible(self) -> None:
        staged = ansible_tree()
        for playbook in self.PLAYBOOKS:
            plays = cast(list[dict[str, Any]], yaml_document(playbook, (staged / playbook).read_bytes()))
            with self.subTest(playbook=playbook), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch)
                (folder / "bin").mkdir()
                (folder / "bin" / "docker").write_text(self.RECORDER)
                (folder / "bin" / "docker").chmod(0o700)
                record = folder / "calls.txt"
                header = {"hosts": "localhost", "gather_facts": False, "vars_files": [str(staged / "group_vars" / "all.yml")]}
                header |= {"environment": plays[0]["environment"]} if "environment" in plays[0] else {}
                tasks = [
                    {"ansible.builtin.command": {"argv": "{{ compose_stack_docker + ['ps'] }}"}},
                    {"ansible.builtin.command": {"argv": "{{ [compose_stack_docker_command, 'inspect'] }}"}},
                    {"ansible.builtin.shell": "docker info"},
                ]
                inherited = HOSTILE | {"PATH": f"{folder / 'bin'}:/usr/bin:/bin"}
                ran = run_play(folder, [header | {"tasks": tasks}], {}, inherited)
                self.assertEqual(0, ran.returncode, ran.stdout[-2000:])
                # Compose runs in the cleared environment (compose_stack_clean_environment), which keeps the daemon's settings and drops the project's:
                # its call names the project itself.
                daemon, project = f"{vm_deploy.LOCAL_DOCKER_HOST} default", vm_deploy.COMPOSE_PROJECT
                expected = [f"compose {daemon} unset {project}", f"inspect {daemon} {project} none", f"info {daemon} {project} none"]
                self.assertEqual(expected, record.read_text().splitlines())

    def test_a_staged_playbook_environment_fails_the_endpoint_test_when_the_work_tree_copy_is_restored(self) -> None:
        """The endpoint test reads each playbook and the variables from the snapshot of the index, never the work tree."""
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            playbook = ansible / "host.yml"
            original = playbook.read_text()
            track(playbook, original.replace('  environment: "{{ docker_endpoint_environment }}"\n', "  environment: {}\n", 1))
            playbook.write_text(original)
            test = DockerEndpointTest(
                "test_every_playbooks_docker_and_compose_calls_reach_the_local_socket_and_the_deploys_project_whatever_the_login_hands_ansible"
            )
            with self.assertRaisesRegex(AssertionError, HOSTILE["DOCKER_HOST"]):
                test.test_every_playbooks_docker_and_compose_calls_reach_the_local_socket_and_the_deploys_project_whatever_the_login_hands_ansible()


def machine_connection(ansible: Path, address: str, login: str) -> tuple[str, str] | None:
    """The address and login that Ansible gives the machine of ``inventory_vm.yml`` of the ansible folder ``ansible`` when the environment holds
    ``PLATFORM_HOST=address`` and ``PLATFORM_USER=login``: its own answer (an ad hoc ``debug`` run, which connects to nothing; it starts Ansible's local
    worker channel, so it runs in this group), or ``None`` when it gives none. Its output is never shown, because it can quote the file."""
    with tempfile.TemporaryDirectory() as scratch:
        environment = {
            "PATH": "/usr/bin:/bin",
            "HOME": scratch,
            "TMPDIR": scratch,
            "ANSIBLE_HOME": scratch,
            "ANSIBLE_LOCAL_TEMP": scratch,
            "ANSIBLE_NOCOLOR": "1",
        }
        result = ansible_command(
            "ansible",
            ["-i", "inventory_vm.yml", "platform", "-m", "ansible.builtin.debug", "-a", "msg={{ [ansible_host, ansible_user] | to_json }}"],
            cwd=ansible,
            env=environment | {"PLATFORM_HOST": address, "PLATFORM_USER": login},
            timeout=PLAYBOOK_SECONDS,
            places=(ansible.parent, Path(scratch)),
        )
    _, marker, answer = result.stdout.partition("platform | SUCCESS => ")
    try:
        message = json.loads(answer)["msg"] if result.returncode == 0 and marker else None
        found = json.loads(message) if isinstance(message, str) else message
    except ValueError, KeyError, TypeError:
        return None
    return (found[0], found[1]) if isinstance(found, list) and len(found) == 2 and all(isinstance(item, str) for item in found) else None


# Each pair changes one of the two inputs from the first, so an address or a login derived from the other input gives a wrong answer.
CONNECTIONS = (("examplehostone", "exampleuserone"), ("examplehostone", "exampleusertwo"), ("examplehosttwo", "exampleuserone"))


class MachineInventoryTest(unittest.TestCase):
    """Ansible takes the machine's address from PLATFORM_HOST and its login from PLATFORM_USER, each on its own, in the staged inventory."""

    def test_the_address_and_the_login_each_come_from_their_own_setting(self) -> None:
        for address, login in CONNECTIONS:
            with self.subTest(case=CONNECTIONS.index((address, login))):
                self.assertTrue(machine_connection(ansible_tree(), address, login) == (address, login), "Ansible does not take the two settings apart")

    def test_a_staged_lookup_written_with_double_quotes_gives_the_same_address_and_login(self) -> None:
        """The check compares what Ansible renders, so a lookup that Ansible reads alike in either quote style passes it."""
        written = {
            key: f'{key}: \'{{{{ lookup("ansible.builtin.env", "{setting}") }}}}\''
            for key, setting in (("ansible_host", "PLATFORM_HOST"), ("ansible_user", "PLATFORM_USER"))
        }
        with tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
            inventory = ansible / "inventory_vm.yml"
            original = inventory.read_text()
            lines = [
                next((line[: len(line) - len(line.lstrip())] + text for key, text in written.items() if line.strip().startswith(f"{key}:")), line)
                for line in original.split("\n")
            ]
            self.assertNotEqual(original.split("\n"), lines)
            track(inventory, "\n".join(lines))
            inventory.write_text(original)
            self.test_the_address_and_the_login_each_come_from_their_own_setting()

    def test_a_staged_login_derived_from_the_address_fails_the_test_when_the_work_tree_copy_is_restored(self) -> None:
        derived = "ansible_user: \"{{ lookup('ansible.builtin.env', 'PLATFORM_HOST') | replace('host', 'user') }}\""
        for key, planted in (
            ("ansible_user", derived),
            ("ansible_user", "ansible_user: plantedlogin"),
            ("ansible_host", "ansible_host: PLATFORM_HOST.example"),
        ):
            with self.subTest(form=planted.partition(":")[2][:12]), tempfile.TemporaryDirectory() as scratch, scratch_ansible(Path(scratch)) as ansible:
                inventory = ansible / "inventory_vm.yml"
                original = inventory.read_text()
                lines = original.split("\n")
                track(inventory, "\n".join(line[: len(line) - len(line.lstrip())] + planted if line.strip().startswith(f"{key}:") else line for line in lines))
                inventory.write_text(original)
                with self.assertRaises(AssertionError) as failed:
                    MachineInventoryTest(
                        "test_the_address_and_the_login_each_come_from_their_own_setting"
                    ).test_the_address_and_the_login_each_come_from_their_own_setting()
                self.assertFalse("plantedlogin" in "".join(traceback.format_exception(failed.exception)), "the failure shows the staged login")


if __name__ == "__main__":
    unittest.main()

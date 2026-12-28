"""The launcher's probe command run by a login shell on a scratch machine (``tests.fast.test_vm_deploy.ProbeMachine``), whose ``docker`` and tools are
stand-in programs, and the Docker read with a ``docker``, a byte reader or a filter stand-in that prints a listing or a state in the current format and
then fails: a state comes only from a list, a byte reader and a filter that each ended well.

These cases start stand-in programs, so they run in the slow group (project standard, Q39). The Docker role's check runs the same command in
``tests/slow/test_vm_deploy_ansible.py``.
"""

from __future__ import annotations

import shlex
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Any

from scripts.infra import vm_deploy
from scripts.process import run_command
from tests.fast.test_vm_deploy import ID_A, ID_B, ProbeMachine

MARKER = {vm_deploy.MARKER_PATH.removeprefix("/"): f"{vm_deploy.MARKER_CONTENT}\n"}
SESSION_FILES = ("run/workload_access/trino/credentials.json", "etc/workload_access/trino/credentials.json")
RENEWAL_FILE = vm_deploy.RENEWAL_UNIT.removeprefix("/")
RENEWAL_UNITS = ("workload-credentials.service", "workload-credentials.timer")
AISTOR_SESSION = '{"AccessKeyId": "synthetic", "Issuer": "synthetic", "Workload": "synthetic"}\n'
AISTOR_RENEWAL = "[Unit]\nDescription=Renew the AIStor sessions of the workloads\n"
OWN_ROW = f'{ID_A} "surgical_risk"\n'
# Listings in the format that the probe reads now, one for each state that a list which ended well gives.
LISTINGS = {"none": "", "ours": OWN_ROW, "foreign": f'{ID_A} "surgical_risk"\n{ID_B} "other"\n'}


def failing(printed: str, code: int) -> str:
    """A tool that reads its input to the end, prints ``printed`` and exits with ``code``."""
    return f"#!/bin/sh\ncat >/dev/null\nprintf '%s\\n' '{printed}'\nexit {code}\n"


def classifying(state: str, code: int) -> str:
    """An ``awk`` whose Docker filter (the call with ``-v``) reads its input to the end, prints ``state`` and exits with ``code``; every other call runs
    this computer's ``awk``."""
    real = shutil.which("awk") or "/usr/bin/awk"
    return f'#!/bin/sh\nif [ "$1" = -v ]; then cat >/dev/null; printf \'%s\\n\' {state}; exit {code}; fi\nexec {shlex.quote(real)} "$@"\n'


class DockerListStatusTest(ProbeMachine):
    def test_the_current_listings_give_their_states_when_every_command_ends_well(self) -> None:
        for state, printed in LISTINGS.items():
            for probe_shell in self.PROBE_SHELLS:
                with self.subTest(state=state, probe_shell=probe_shell):
                    self.assertEqual(state, self.state(docker_at="usr/bin", raw=printed, probe_shell=probe_shell)["docker"])

    def test_a_list_that_prints_a_current_listing_and_fails_is_unreadable(self) -> None:
        for state, printed in LISTINGS.items():
            for probe_shell in self.PROBE_SHELLS:
                with self.subTest(state=state, probe_shell=probe_shell):
                    self.assertEqual("unreadable", self.state(docker_at="usr/bin", raw=printed, flags=["docker_fails"], probe_shell=probe_shell)["docker"])

    def test_a_byte_reader_that_prints_a_current_listing_and_exits_2_is_unreadable(self) -> None:
        for state, printed in LISTINGS.items():
            listing = " ".join(str(byte) for byte in printed.encode())
            for probe_shell in self.PROBE_SHELLS:
                with self.subTest(state=state, probe_shell=probe_shell):
                    fields = self.state(docker_at="usr/bin", stand_ins={"od": failing(listing, 2)}, probe_shell=probe_shell)
                    self.assertEqual("unreadable", fields["docker"])
                    self.assertEqual(state, self.state(docker_at="usr/bin", stand_ins={"od": failing(listing, 0)}, probe_shell=probe_shell)["docker"])

    def test_a_filter_that_prints_a_state_and_exits_2_is_unreadable(self) -> None:
        for state, printed in LISTINGS.items():
            for probe_shell in self.PROBE_SHELLS:
                with self.subTest(state=state, probe_shell=probe_shell):
                    fields = self.state(docker_at="usr/bin", raw=printed, stand_ins={"awk": classifying(state, 2)}, probe_shell=probe_shell)
                    self.assertEqual("unreadable", fields["docker"])
                    self.assertEqual(
                        state, self.state(docker_at="usr/bin", raw=printed, stand_ins={"awk": classifying(state, 0)}, probe_shell=probe_shell)["docker"]
                    )

    def test_a_nul_byte_anywhere_in_the_listing_is_unreadable(self) -> None:
        cases = {
            "only a NUL byte": "\x00",
            "a NUL byte and a newline": "\x00\n",
            "a NUL byte inside the project label": f'{ID_A} "surgical\x00_risk"\n',
            "a NUL byte after the project label": f'{ID_A} "surgical_risk"\x00\n',
        }
        for label, printed in cases.items():
            for probe_shell in self.PROBE_SHELLS:
                with self.subTest(case=label, probe_shell=probe_shell):
                    self.assertEqual("unreadable", self.state(docker_at="usr/bin", raw=printed, probe_shell=probe_shell)["docker"])


class ProbeShellTest(ProbeMachine):
    """The probe command itself, run here by a login shell on the machines of ``ProbeMachine``."""

    def test_the_fixture_reaches_no_program_of_this_computer_but_its_links_and_fakes(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            base = Path(scratch)
            _, environment = self.machine(base)
            names = ("docker", "dockerd", "bash", "timeout", "systemctl", "df", "sha256sum", "getent", "sudo")
            seen = run_command(
                "/usr/bin/env",
                ["-i", f"PATH={base}/usr/sbin:{base}/usr/bin", "/bin/sh", "-c", f"for n in {' '.join(names)}; do command -v $n || true; done"],
                env=environment,
                timeout=20,
            )
        found = seen.stdout.split()
        self.assertEqual(6, len(found))
        for path in found:
            self.assertTrue(path.startswith(f"{base}/usr/bin/"), path)

    def test_a_clean_machine_ends_well_under_every_login_shell_and_both_probe_shells_and_reports_nothing(self) -> None:
        for login in self.LOGIN_SHELLS:
            for probe_shell in self.PROBE_SHELLS:
                with self.subTest(login=login, probe_shell=probe_shell):
                    fields = self.state(login=login, probe_shell=probe_shell)
                    self.assertEqual([], self.findings(fields))
                    self.assertEqual(("ok", "absent", "absent"), (fields["sudo"], fields["marker"], fields["docker"]))
                    self.assertEqual(("15728640", "209715200", self.DIGEST[:12]), (fields["memory_kib"], fields["disk_kib"], fields["machine_id"]))

    def test_each_file_of_an_aws_key_in_the_current_or_the_retired_folder_is_found_alone(self) -> None:
        for relative in self.KEY_FILES:
            with self.subTest(file=relative):
                self.assertIn("aws_key", self.findings(self.state(files=[relative])))

    def test_each_aws_credentials_or_configuration_file_of_the_login_or_of_root_is_found_alone(self) -> None:
        for relative in self.AWS_FOLDERS:
            with self.subTest(file=relative):
                self.assertIn("aws_environment", self.findings(self.state(files=[relative])))

    def test_an_aws_setting_in_the_environment_files_is_found_under_every_login_shell_also_with_an_empty_folder_beside_it(self) -> None:
        for login in self.LOGIN_SHELLS:
            for relative, text in (("etc/environment", "AWS_PROFILE=example\n"), ("etc/profile.d/example.sh", "export AWS_REGION=us-west-2\n")):
                with self.subTest(login=login, file=relative):
                    fields = self.state(login=login, texts={relative: text}, folders=["etc/environment.d", "etc/profile.d"])
                    self.assertIn("aws_environment", self.findings(fields))

    def test_the_aistor_sessions_and_their_renewal_pass_only_on_a_machine_with_this_deploys_marker(self) -> None:
        texts = dict.fromkeys(SESSION_FILES, AISTOR_SESSION) | {RENEWAL_FILE: AISTOR_RENEWAL}
        for probe_shell in self.PROBE_SHELLS:
            with self.subTest(probe_shell=probe_shell):
                marked = self.state(texts=texts | MARKER, units=RENEWAL_UNITS, probe_shell=probe_shell)
                self.assertEqual(("ours", []), (marked["marker"], self.findings(marked)))
                clean = self.state(texts=texts, units=RENEWAL_UNITS, probe_shell=probe_shell)
                self.assertEqual(["aws_credentials", "aws_renewal"], self.findings(clean))

    def test_a_credential_file_without_both_fields_of_an_aistor_session_is_found_also_beside_a_good_one_on_a_marked_machine(self) -> None:
        for relative in SESSION_FILES:
            for label, text in (
                ("an AWS session", '{"AccessKeyId": "synthetic", "SessionToken": "synthetic"}\n'),
                ("no workload", '{"Issuer": "synthetic"}\n'),
                ("no issuer", '{"Workload": "synthetic"}\n'),
                ("an empty file", ""),
            ):
                with self.subTest(file=relative, case=label):
                    texts = {relative: text, relative.replace("trino", "spark"): AISTOR_SESSION}
                    self.assertEqual(["aws_credentials"], self.findings(self.state(texts=texts | MARKER)))

    def test_a_renewal_that_does_not_name_aistor_or_has_no_unit_file_is_found_on_a_marked_machine(self) -> None:
        for label, texts in (("an AWS renewal", {RENEWAL_FILE: "[Unit]\nDescription=Renew the AWS sessions of the workloads\n"}), ("no file", {})):
            for unit in RENEWAL_UNITS:
                with self.subTest(case=label, unit=unit):
                    self.assertEqual(["aws_renewal"], self.findings(self.state(texts=texts | MARKER, units=[unit])))

    def test_a_tool_that_fails_after_printing_stops_the_probe_before_its_output_is_read(self) -> None:
        for login in self.LOGIN_SHELLS:
            for tool in ("df", "sha256sum", "getent"):
                with self.subTest(login=login, tool=tool):
                    self.assertNotEqual(0, self.probe(login=login, broken=[tool])[1])

    def test_a_tcp_test_that_cannot_run_stops_the_probe(self) -> None:
        self.assertNotEqual(0, self.probe(no_timeout=True)[1])

    def test_without_passwordless_sudo_the_probe_names_the_login_and_reads_nothing_as_root(self) -> None:
        fields = self.state(flags=["sudo_down"], docker_at="usr/bin", local=[(ID_B, "")])
        self.assertEqual({"user", "group"}, set(fields))

    def test_docker_that_lists_no_container_is_none_and_only_the_deploys_own_is_ours(self) -> None:
        self.assertEqual("none", self.state(docker_at="usr/bin")["docker"])
        self.assertEqual("ours", self.state(docker_at="usr/bin", local=[(ID_A, "surgical_risk"), (ID_B, "surgical_risk")])["docker"])

    def test_one_container_that_is_not_the_deploys_own_is_foreign_also_when_it_has_no_project_at_all(self) -> None:
        for label, rows in (
            ("another project", [(ID_A, "surgical_risk"), (ID_B, "another_project")]),
            ("no project", [(ID_A, "surgical_risk"), (ID_B, "")]),
            ("a name that ends the same", [(ID_B, "not_surgical_risk")]),
        ):
            with self.subTest(list=label):
                self.assertEqual("foreign", self.state(docker_at="usr/bin", local=rows)["docker"])

    def test_a_label_that_only_starts_or_ends_like_the_project_is_foreign_whatever_it_holds(self) -> None:
        for label in ("surgical_risk\n", "surgical_risk ", " surgical_risk", "surgical_risk\nsurgical_risk", 'surgical_risk"', "x\na1b2c3d4e5f6 surgical_risk"):
            for probe_shell in self.PROBE_SHELLS:
                with self.subTest(label=label, probe_shell=probe_shell):
                    self.assertEqual(
                        "foreign", self.state(docker_at="usr/bin", local=[(ID_A, label)], context=[(ID_A, label)], probe_shell=probe_shell)["docker"]
                    )

    def test_the_list_is_the_local_daemons_and_never_the_one_of_a_docker_context(self) -> None:
        self.assertEqual("foreign", self.state(docker_at="usr/bin", local=[(ID_B, "")], context=[])["docker"])
        self.assertEqual("none", self.state(docker_at="usr/bin", local=[], context=[(ID_B, "")])["docker"])

    def test_a_client_in_any_folder_is_read_also_when_the_login_finds_it_and_root_does_not(self) -> None:
        for folder in ("usr/local/bin", "usr/local/sbin", "snap/bin", "usr/sbin"):
            with self.subTest(folder=folder):
                self.assertEqual("foreign", self.state(docker_at=folder, local=[(ID_B, "")], login_path=[folder])["docker"])

    def test_without_a_client_any_sign_of_a_local_daemon_is_unreadable_and_never_absent(self) -> None:
        cases: dict[str, dict[str, Any]] = {
            "a socket in run": {"files": ["run/docker.sock"]},
            "a socket in var/run": {"files": ["var/run/docker.sock"]},
            "the service": {"units": ["docker.service"]},
            "the socket unit": {"units": ["docker.socket"]},
            "a daemon program": {"files": ["usr/bin/dockerd"]},
            "a client that cannot run": {"files": ["usr/local/bin/docker"]},
            "systemd that does not answer": {"broken": ["systemctl"]},
        }
        for label, options in cases.items():
            with self.subTest(case=label):
                self.assertEqual("unreadable", self.state(**options)["docker"])

    def test_docker_that_does_not_answer_or_fails_after_its_list_is_unreadable(self) -> None:
        for flag in ("docker_down", "docker_fails"):
            with self.subTest(flag=flag):
                self.assertEqual("unreadable", self.state(docker_at="usr/bin", local=[(ID_A, "surgical_risk")], flags=[flag])["docker"])

    def test_a_listing_is_trusted_only_in_its_exact_framing(self) -> None:
        own, other = f'{ID_A} "surgical_risk"', f'{ID_B} "other"'
        cases = {
            "no bytes": ("", "none"),
            "one own row": (f"{own}\n", "ours"),
            "one other row": (f"{other}\n", "foreign"),
            "one blank row": ("\n", "unreadable"),
            "two blank rows": ("\n\n", "unreadable"),
            "an own row and a blank row": (f"{own}\n\n", "unreadable"),
            "a blank row and an own row": (f"\n{own}\n", "unreadable"),
            "an own row without its newline": (own, "unreadable"),
            "an own row and another without its newline": (f"{own}\n{own}", "unreadable"),
            "a carriage return before the newline": (f"{own}\r\n", "unreadable"),
            "an escape byte inside the label": (f'{ID_A} "surgical_\x1brisk"\n', "unreadable"),
            "a delete byte inside the label": (f'{ID_A} "surgical_risk\x7f"\n', "unreadable"),
            "a tab inside the label": (f'{ID_A} "surgical\trisk"\n', "unreadable"),
            "a label in another script": (f'{ID_A} "surgical_risk_\u00e9"\n', "foreign"),
        }
        for label, (printed, state) in cases.items():
            for probe_shell in self.PROBE_SHELLS:
                with self.subTest(case=label, probe_shell=probe_shell):
                    self.assertEqual(state, self.state(docker_at="usr/bin", raw=printed, probe_shell=probe_shell)["docker"])

    def test_an_airbyte_listener_is_read_from_the_kernel_table_and_no_port_is_connected_to(self) -> None:
        listen, established = "0A", "01"
        cases = {
            "loopback on the airbyte port": (
                f"   0: 0100007F:1F40 00000000:0000 {listen} 00000000:00000000 00:00000000 00000000     0        0 1\n",
                None,
                True,
            ),
            "any address on the airbyte port": (
                f"   0: 00000000:1F40 00000000:0000 {listen} 00000000:00000000 00:00000000 00000000     0        0 1\n",
                None,
                True,
            ),
            "an IPv6 listener on the airbyte port": (
                "",
                f"   0: {'0' * 32}:1F40 {'0' * 32}:0000 {listen} 00000000:00000000 00:00000000 00000000     0        0 1\n",
                True,
            ),
            "a connection from the airbyte port": (
                f"   0: 0100007F:1F40 0100007F:9C40 {established} 00000000:00000000 00:00000000 00000000     0        0 1\n",
                None,
                False,
            ),
            "a listener on another port": (f"   0: 0100007F:1F41 00000000:0000 {listen} 00000000:00000000 00:00000000 00000000     0        0 1\n", "", False),
        }
        for label, (tcp, tcp6, found) in cases.items():
            with self.subTest(case=label):
                fields = self.state(tcp=tcp, tcp6=tcp6)
                self.assertEqual(found, fields.get("foreign_airbyte") == "found")
                self.assertEqual([], [call for call in self.connections if "127.0.0.1" in call])

    def test_a_docker_whose_service_is_not_running_is_stopped_and_its_socket_is_never_asked(self) -> None:
        for label, options in (
            ("the socket unit listens", {"units": ["docker.service", "docker.socket"], "active": ["docker.socket"]}),
            ("nothing runs", {"units": ["docker.service"], "active": []}),
        ):
            with self.subTest(case=label):
                self.assertEqual("stopped", self.state(docker_at="usr/bin", local=[(ID_B, "other")], **options)["docker"])
                self.assertFalse(self.activated)
        self.assertEqual("foreign", self.state(docker_at="usr/bin", local=[(ID_B, "other")])["docker"])
        self.assertFalse(self.activated)


if __name__ == "__main__":
    unittest.main()

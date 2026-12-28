"""The existing-machine launcher run as a real process (``python -m scripts.infra.vm_deploy``) with stand-in ``ssh``, ``ssh-keyscan`` and ``tailscale``
programs first on the path (``tests.fast.test_vm_deploy.run_launcher``). The stand-ins record every call, so a test sees whether the launcher reached the
network at all and with which options. The marker write (``claim_machine``) runs here too, with a stand-in ``ssh``.

These cases start stand-in programs, so they run in the slow group (project standard, Q39). The launcher's other tests are in
``tests/fast/test_vm_deploy.py``.
"""

from __future__ import annotations

import os
import stat
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

from scripts.infra import vm_deploy
from scripts.infra.host import FixedHostError
from scripts.project_config import ROOT
from scripts.results import line
from tests.fast.test_vm_deploy import (
    ADDRESS,
    BLOB,
    CLEAN_ANSWER,
    FAKE_SSH,
    FINGERPRINT,
    GOOD_ANSWER,
    KEYSCAN_LINE,
    LOGIN,
    MACHINE_ID,
    NAME,
    OTHER_BLOB,
    OTHER_FINGERPRINT,
    PLANTED,
    Run,
    connection,
    logins,
    peer,
    run_launcher,
    status,
    wait_for,
)

# The one row that a command which ended well writes to its error stream.
FINISHED = line("exited_0")


class NoCloudTest(unittest.TestCase):
    def test_each_visible_aws_credential_stops_the_launcher_before_any_call_and_its_value_is_never_printed(self) -> None:
        for name in (
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_WEB_IDENTITY_TOKEN_FILE",
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        ):
            with self.subTest(name=name):
                run = run_launcher("check", extra_environment={name: PLANTED})
                self.assertEqual(1, run.code)
                self.assertIn(name, run.error)
                self.assertNotIn(PLANTED, run.out + run.error)
                self.assertEqual([], run.calls)

    def test_a_profile_or_credential_file_other_than_the_no_cloud_values_stops_the_launcher(self) -> None:
        for name, value in (
            ("AWS_PROFILE", "a_real_profile"),
            ("AWS_DEFAULT_PROFILE", "a_real_profile"),
            ("AWS_CONFIG_FILE", "/etc/example/aws_config"),
            ("AWS_SHARED_CREDENTIALS_FILE", "/etc/example/aws_credentials"),
        ):
            with self.subTest(name=name):
                run = run_launcher("check", extra_environment={name: value})
                self.assertEqual(1, run.code)
                self.assertIn(name, run.error)
                self.assertNotIn(value, run.out + run.error)
                self.assertEqual([], run.calls)

    def test_the_no_cloud_values_themselves_are_accepted(self) -> None:
        run = run_launcher(
            "check", extra_environment={"AWS_PROFILE": "no-such-profile", "AWS_CONFIG_FILE": "/dev/null", "AWS_SHARED_CREDENTIALS_FILE": "/dev/null"}
        )
        self.assertEqual(0, run.code)


class HostKeyPinTest(unittest.TestCase):
    """The approved fingerprint binds the connection: every SSH and Ansible call trusts the one key that the owner approved and no other."""

    def test_every_login_of_the_run_trusts_only_the_pinned_key_and_the_pinned_file_holds_exactly_that_key(self) -> None:
        run = run_launcher("check")
        self.assertEqual((0, FINISHED), (run.code, run.error))
        self.assertEqual(f"{ADDRESS} ssh-ed25519 {BLOB}\n", run.pinned)
        self.assertEqual(1, len(logins(run.calls)))
        for call in logins(run.calls):
            self.assertIn("StrictHostKeyChecking=yes", call)
            self.assertIn("known_hosts_pinned", call)
            self.assertIn("GlobalKnownHostsFile=/dev/null", call)
            self.assertIn("HostKeyAlgorithms=ssh-ed25519", call)
            self.assertNotIn("accept-new", call)
            self.assertIn(f"{LOGIN}@{ADDRESS}", call)

    def test_a_machine_that_presents_another_key_than_the_approved_one_is_refused_before_any_login(self) -> None:
        run = run_launcher("check", keyscan=f"{ADDRESS} ssh-ed25519 {OTHER_BLOB}\n")
        self.assertEqual(1, run.code)
        self.assertIn("another SSH host key", run.error)
        self.assertNotIn(OTHER_FINGERPRINT, run.out + run.error)
        self.assertEqual([], logins(run.calls))
        self.assertEqual("", run.pinned)

    def test_a_rebuilt_machine_is_refused_until_the_owner_approves_its_new_key_and_then_it_is_the_only_one_trusted(self) -> None:
        rebuilt = f"{ADDRESS} ssh-ed25519 {OTHER_BLOB}\n"
        self.assertEqual(1, run_launcher("check", keyscan=rebuilt).code)
        approved = run_launcher("check", keyscan=rebuilt, arguments=["--address", NAME, "--user", LOGIN, "--host-key-fingerprint", OTHER_FINGERPRINT])
        self.assertEqual(0, approved.code)
        self.assertEqual(f"{ADDRESS} ssh-ed25519 {OTHER_BLOB}\n", approved.pinned)

    def test_check_without_a_fingerprint_shows_the_presented_key_and_makes_no_login(self) -> None:
        run = run_launcher("check", arguments=["--address", NAME, "--user", LOGIN])
        self.assertEqual((0, FINISHED), (run.code, run.error))
        self.assertIn(FINGERPRINT, run.out)
        self.assertIn("not approved", run.out)
        self.assertEqual([], logins(run.calls))
        self.assertNotIn("memory", run.out)

    def test_a_scan_with_no_key_two_keys_a_bad_key_or_a_failure_is_refused(self) -> None:
        for label, keyscan, exit_code in (
            ("no key", "# only a comment\n", 0),
            ("two keys", f"{ADDRESS} ssh-ed25519 {BLOB}\n{ADDRESS} ssh-ed25519 {OTHER_BLOB}\n", 0),
            ("bad key", f"{ADDRESS} ssh-ed25519 not*base64\n", 0),
            ("scan failed", KEYSCAN_LINE, 1),
        ):
            with self.subTest(label=label):
                run = run_launcher("check", keyscan=keyscan, keyscan_exit=exit_code)
                self.assertEqual(1, run.code)
                self.assertEqual([], logins(run.calls))


class PinTest(unittest.TestCase):
    """Each invocation owns one immutable pin: a second approval, an earlier file or a failed run never changes the key that a connection reads."""

    def test_a_second_approval_of_the_same_address_leaves_the_key_that_the_first_connection_reads_unchanged(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            hold = Path(scratch) / "hold"
            results: dict[str, Run] = {}
            first = threading.Thread(target=lambda: results.__setitem__("first", run_launcher("check", extra_environment={"FAKE_HOLD": str(hold)})))
            first.start()
            try:
                self.assertTrue(wait_for(Path(f"{hold}.started")), "the first connection did not start")
                other = ["--address", NAME, "--user", LOGIN, "--host-key-fingerprint", OTHER_FINGERPRINT]
                second = run_launcher("check", keyscan=f"{ADDRESS} ssh-ed25519 {OTHER_BLOB}\n", arguments=other)
            finally:
                Path(f"{hold}.go").write_text("go")
                first.join(90)
            self.assertFalse(first.is_alive())
        self.assertEqual(0, second.code)
        self.assertEqual(0, results["first"].code)
        self.assertEqual(f"{ADDRESS} ssh-ed25519 {BLOB}\n", results["first"].pinned)
        self.assertEqual(f"{ADDRESS} ssh-ed25519 {OTHER_BLOB}\n", second.pinned)
        self.assertNotEqual(results["first"].pin_files, second.pin_files)

    def test_a_file_in_the_run_folder_that_was_there_before_the_run_is_neither_replaced_nor_removed(self) -> None:
        folder = ROOT / "runs" / vm_deploy.VM_RUN_ID
        folder.mkdir(parents=True, exist_ok=True)
        earlier = folder / "known_hosts_pinned"
        try:
            descriptor = os.open(earlier, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            self.skipTest("a file of that name is in the run folder and this test did not make it")
        self.addCleanup(earlier.unlink, missing_ok=True)
        with os.fdopen(descriptor, "w") as handle:
            handle.write("an earlier approval\n")
        run = run_launcher("check")
        self.assertEqual(0, run.code)
        self.assertEqual("an earlier approval\n", earlier.read_text())

    def test_the_run_removes_the_pin_it_made_when_it_ends_well_and_when_it_fails(self) -> None:
        for label, options in (
            ("ends well", {}),
            ("probe fails", {"ssh_exit": 255}),
            ("refused machine", {"answer": GOOD_ANSWER.replace("arch=x86_64", "arch=aarch64")}),
        ):
            with self.subTest(label=label):
                run = run_launcher("check", **options)
                self.assertEqual(1, len(run.pin_files))
                self.assertEqual([], run.pins_left)


class CheckTest(unittest.TestCase):
    def test_a_good_machine_passes_and_the_launcher_prints_its_real_memory_and_disk(self) -> None:
        run = run_launcher("check")
        self.assertEqual((0, FINISHED), (run.code, run.error))
        self.assertIn("memory 15360 MiB", run.out)
        self.assertIn("disk 200 GiB", run.out)
        self.assertIn(FINGERPRINT, run.out)
        self.assertIn(f"machine {MACHINE_ID}\n", run.out)

    def test_each_fault_of_the_machine_stops_the_check_with_its_own_message(self) -> None:
        faults = {
            f"user={LOGIN}": ("user=someone_else", "another user"),
            "arch=x86_64": ("arch=aarch64", "x86-64"),
            "os=ubuntu-24.04": ("os=ubuntu-22.04", "Ubuntu 24.04"),
            "sudo=ok\n": ("", "passwordless sudo"),
        }
        for good, (bad, expected) in faults.items():
            with self.subTest(fault=expected):
                run = run_launcher("check", GOOD_ANSWER.replace(good, bad))
                self.assertEqual(1, run.code)
                self.assertIn(expected, run.error)

    def test_a_peer_that_is_offline_or_absent_or_twice_present_stops_the_check(self) -> None:
        for label, document in (
            ("offline", status(peer(online=False))),
            ("absent", status(peer("another_machine"))),
            ("twice", status(peer(), peer())),
        ):
            with self.subTest(label=label):
                run = run_launcher("check", tailscale=document)
                self.assertEqual(1, run.code)
                self.assertIn("the name that --address gives", run.error)
                self.assertNotIn(NAME, run.error)
                self.assertEqual([], logins(run.calls))

    def test_an_ssh_that_fails_stops_the_check_and_names_no_answer_text(self) -> None:
        run = run_launcher("check", "secret_looking_text\n", ssh_exit=255)
        self.assertEqual(1, run.code)
        self.assertNotIn("secret_looking_text", run.out + run.error)

    def test_a_malformed_figure_is_no_figure(self) -> None:
        for bad in ("memory_kib=lots\n", "memory_kib=0\n", "memory_kib=-5\n"):
            with self.subTest(bad=bad):
                run = run_launcher("check", GOOD_ANSWER.replace("memory_kib=15728640\n", bad))
                self.assertEqual(1, run.code)
                self.assertIn("memory", run.error)

    def test_the_machine_id_is_hashed_on_the_machine_and_a_raw_id_on_the_wire_is_refused(self) -> None:
        self.assertIn("sha256sum /etc/machine-id", vm_deploy.PROBE_COMMAND)
        self.assertNotIn("cat /etc/machine-id", vm_deploy.PROBE_COMMAND)
        raw = "0123456789abcdef0123456789abcdef"
        run = run_launcher("check", GOOD_ANSWER.replace(f"machine_id={MACHINE_ID}", f"machine_id={raw}"))
        self.assertEqual(1, run.code)
        self.assertNotIn(raw, run.out + run.error)


class ExistingMachineTest(unittest.TestCase):
    """The slice 2 contract of an existing machine: create does nothing, the owner gives the address and the host key, start and stop refuse, state reads it."""

    def test_start_and_stop_refuse_with_a_fixed_message_and_reach_no_program(self) -> None:
        for command in ("start", "stop"):
            with self.subTest(command=command):
                run = run_launcher(command)
                self.assertEqual(1, run.code)
                self.assertEqual("", run.out)
                self.assertIn("starts and stops this machine", run.error)
                self.assertEqual([], run.calls)

    def test_the_owner_gives_the_address_and_the_user_and_neither_has_a_default(self) -> None:
        run = run_launcher(
            "check",
            tailscale=status(peer("homeserver")),
            keyscan=KEYSCAN_LINE.replace(ADDRESS, "homeserver.example.ts.net"),
            arguments=["--address", "homeserver", "--user", LOGIN, "--host-key-fingerprint", FINGERPRINT],
        )
        self.assertEqual(0, run.code)
        self.assertIn("homeserver", run.out)
        for arguments in ([], ["--address", NAME], ["--user", LOGIN], ["--address=-bad", "--user", LOGIN], ["--address", NAME, "--user", "bad user"]):
            with self.subTest(arguments=arguments):
                run = run_launcher("check", arguments=arguments)
                self.assertEqual(1, run.code)
                self.assertIn("--address", run.error)
                self.assertEqual([], run.calls)

    def test_a_malformed_host_key_is_refused_before_any_program_runs(self) -> None:
        run = run_launcher("check", arguments=["--address", NAME, "--user", LOGIN, "--host-key-fingerprint", "not a fingerprint"])
        self.assertEqual(1, run.code)
        self.assertEqual([], run.calls)

    def test_up_refuses_to_start_without_the_host_key_before_any_program_runs(self) -> None:
        run = run_launcher("up", arguments=["--address", NAME, "--user", LOGIN])
        self.assertEqual(1, run.code)
        self.assertIn("--host-key-fingerprint", run.error)
        self.assertEqual([], run.calls)


class PreflightTest(unittest.TestCase):
    """AWS state on the machine and what the deploy did not make: each is refused by name, and the probe changes nothing."""

    def test_each_aws_finding_stops_the_check_names_itself_and_gives_the_owners_step(self) -> None:
        for name, text in vm_deploy.AWS_TEXTS.items():
            with self.subTest(name=name):
                run = run_launcher("check", GOOD_ANSWER + f"{name}=found\n")
                self.assertEqual(1, run.code)
                self.assertIn(text, run.error)
                self.assertIn("removes nothing", run.error)
                self.assertEqual(1, len(logins(run.calls)))

    def test_every_aws_finding_is_named_when_there_are_several(self) -> None:
        run = run_launcher("check", GOOD_ANSWER + "".join(f"{name}=found\n" for name in vm_deploy.AWS_TEXTS))
        for text in vm_deploy.AWS_TEXTS.values():
            self.assertIn(text, run.error)

    def test_without_the_marker_each_thing_that_the_deploy_did_not_make_is_refused_by_name(self) -> None:
        for name, text in vm_deploy.FOREIGN_TEXTS.items():
            with self.subTest(name=name):
                run = run_launcher("check", CLEAN_ANSWER + f"{name}=found\n")
                self.assertEqual(1, run.code)
                self.assertIn(text, run.error)
                self.assertIn("no ownership marker", run.error)

    def test_all_of_them_are_named_together(self) -> None:
        run = run_launcher("check", CLEAN_ANSWER + "".join(f"{name}=found\n" for name in vm_deploy.FOREIGN_TEXTS))
        for text in vm_deploy.FOREIGN_TEXTS.values():
            self.assertIn(text, run.error)

    def test_docker_without_positive_proof_is_refused_on_every_machine_marked_or_not(self) -> None:
        refused = {
            "docker=unreadable\n": "unreadable",
            "docker=foreign\n": "foreign",
            "docker=stopped\n": "stopped",
            "docker=garbage\n": "unreadable",
            "docker=found\n": "unreadable",
            "docker=\n": "unreadable",
            "": "unreadable",
        }
        for row, finding in refused.items():
            for label, answer in (("marked", GOOD_ANSWER), ("clean", CLEAN_ANSWER)):
                with self.subTest(row=row, machine=label):
                    run = run_launcher("check", answer.replace("docker=none\n", row))
                    self.assertEqual(1, run.code)
                    self.assertIn(vm_deploy.DOCKER_TEXTS[finding], run.error)
                    self.assertEqual(1, len(logins(run.calls)))

    def test_a_container_of_the_deploys_project_label_is_the_deploys_own_only_on_a_machine_with_its_marker(self) -> None:
        marked = run_launcher("check", GOOD_ANSWER.replace("docker=none\n", "docker=ours\n"))
        self.assertEqual((0, FINISHED), (marked.code, marked.error))
        unmarked = run_launcher("check", CLEAN_ANSWER.replace("docker=none\n", "docker=ours\n"))
        self.assertEqual(1, unmarked.code)
        self.assertIn(vm_deploy.DOCKER_TEXTS["ours_without_marker"], unmarked.error)
        self.assertEqual(1, len(logins(unmarked.calls)))

    def test_a_machine_whose_docker_is_confirmed_absent_or_empty_passes_marked_or_not(self) -> None:
        for state in ("absent", "none"):
            for label, answer in (("marked", GOOD_ANSWER), ("clean", CLEAN_ANSWER)):
                with self.subTest(state=state, machine=label):
                    run = run_launcher("check", answer.replace("docker=none\n", f"docker={state}\n"))
                    self.assertEqual((0, FINISHED), (run.code, run.error))

    def test_a_probe_that_stops_before_its_end_is_refused_with_its_own_text_whatever_it_printed(self) -> None:
        for answer in (GOOD_ANSWER, CLEAN_ANSWER):
            for code in (1, 4, 5):
                with self.subTest(code=code, marked=answer is GOOD_ANSWER):
                    run = run_launcher("check", answer, ssh_exit=code)
                    self.assertEqual(1, run.code)
                    self.assertIn("the machine's probe stopped with a failure before it read the machine in full: nothing was started", run.error)
                    self.assertNotIn("clean machine", run.out)

    def test_with_the_marker_the_same_things_are_the_deploys_own_and_pass(self) -> None:
        run = run_launcher("check", GOOD_ANSWER + "".join(f"{name}=found\n" for name in vm_deploy.FOREIGN_TEXTS))
        self.assertEqual((0, FINISHED), (run.code, run.error))
        self.assertIn("this deploy's marker is on the machine", run.out)

    def test_a_marker_with_other_content_or_no_answer_is_refused(self) -> None:
        for marker in ("marker=other\n", "marker=garbage\n", ""):
            with self.subTest(marker=marker):
                run = run_launcher("check", GOOD_ANSWER.replace("marker=ours\n", marker))
                self.assertEqual(1, run.code)

    def test_a_clean_machine_passes_the_check_and_says_that_the_first_deploy_writes_the_marker(self) -> None:
        run = run_launcher("check", CLEAN_ANSWER)
        self.assertEqual((0, FINISHED), (run.code, run.error))
        self.assertIn("clean machine", run.out)


class ClaimMachineTest(unittest.TestCase):
    def test_claim_machine_writes_the_marker_with_one_sudo_tee_and_nothing_else(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch)
            (folder / "ssh").write_text(FAKE_SSH)
            (folder / "ssh").chmod(stat.S_IRWXU)
            (folder / "answer").write_text("")
            environment = {
                "PATH": f"{folder}:/usr/bin:/bin",
                "FAKE_CALLS": str(folder / "calls"),
                "FAKE_SSH_ANSWER": str(folder / "answer"),
                "FAKE_STDIN": str(folder / "stdin"),
            }
            with mock.patch.dict(os.environ, environment):
                vm_deploy.claim_machine(ADDRESS, connection())
            calls = (folder / "calls").read_text().splitlines()
            self.assertEqual(1, len(calls))
            self.assertTrue(calls[0].endswith(f"{LOGIN}@{ADDRESS} sudo -n tee {vm_deploy.MARKER_PATH}"), calls[0])
            self.assertIn("StrictHostKeyChecking=yes", calls[0])
            self.assertEqual(f"{vm_deploy.MARKER_CONTENT}\n", (folder / "stdin").read_text())
            with mock.patch.dict(os.environ, environment | {"FAKE_SSH_EXIT": "1"}), self.assertRaises(FixedHostError):
                vm_deploy.claim_machine(ADDRESS, connection())


if __name__ == "__main__":
    unittest.main()

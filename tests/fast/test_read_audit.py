"""The read audit (``tests/fast/read_audit.py``) finds every file that a tool opened outside the snapshot, the call's own folders, the tool's install and
the system's folders.

The reading of a trace is checked on every platform with a written ``strace`` trace. The tool runs themselves are traced only on Linux with a working
``strace``; elsewhere ``AuditedRunTest`` says so in one skip line, and the Linux VM runs it.
"""

from __future__ import annotations

import ast
import contextlib
import functools
import os
import re
import sys
import sysconfig
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from unittest import mock

from scripts.process import TimeoutExpired, run_command
from tests.fast import own_process, read_audit, tool_answers
from tests.fast.ansible_paths import GROUP_VARIABLES
from tests.fast.git_fixture import ScanRefusal, clean_git_env, git_in, staged_tree, tracked_tree
from tests.fast.import_probe_walk import outer_parts
from tests.fast.read_audit import SKIP, TRACER, ReadOutside, audit_trace, executed_files, opened_files, outside_reads, run_tool
from tests.slow import ansible_support

TREE = Path("/planted_tree/snapshot")
TESTS = Path(__file__).resolve().parents[1]
# The standard library's calls that start a program, and the keywords that name the program when it is not the first argument.
SUBPROCESS_LAUNCHERS = {"run", "Popen", "check_output", "check_call", "call", "getoutput", "getstatusoutput"}
OS_LAUNCHERS = {"system", "popen", "execv", "execve", "execvp", "execvpe", "execl", "execlp", "spawnv", "spawnve", "spawnvp", "posix_spawn", "posix_spawnp"}
# The program of the record route's calls.
ROUTE = "the record route's command against a planted k3s"
# The launcher calls whose program is not literal, by file and by the exact key of the call (``launches``: the function or class that holds it, the
# launcher and the program expression), each with the program it starts: none runs Ansible or Compose on the snapshot. Any other call whose program
# is not literal is refused, and an entry that matches no call, or more than one, is refused too.
NOT_LITERAL = {
    "tests/fast/process_stand_in.py": {
        "root: subprocess.Popen(argv('leader', folder))": "this Python, as a process of the stand-in",
        "root: subprocess.Popen(argv('peer', folder))": "this Python, as a process of the stand-in",
        "peer: subprocess.Popen(argv('helper', folder))": "this Python, as a process of the stand-in",
    },
    "tests/fast/proven_gate.py": {
        "launch: run_command(program)": "the program of the gate's command on the run's own Docker or over SSH, never the snapshot",
    },
    "tests/fast/test_cleanup_engine.py": {
        (
            "CreationTest.test_a_signal_that_arrives_while_the_start_time_is_read_stops_the_program_and_is_raised.popen: real_popen(*arguments)"
        ): "the program that the cleanup engine starts, through the recording stand-in of its launcher",
        (
            "CreationTest.test_an_interrupt_error_that_ends_the_read_of_the_start_time_leaves_the_program_unconfirmed_and_unsignalled"
            ".popen: real_popen(*arguments)"
        ): "the program that the cleanup engine starts, through the recording stand-in of its launcher",
        (
            "CreationTest.test_an_interrupt_whose_stop_cannot_be_confirmed_raises_the_survivor_error_chained_to_it.popen: real_popen(*arguments)"
        ): "the program that the cleanup engine starts, through the recording stand-in of its launcher",
        (
            "CallerBoundaryTest.interrupt_after_start.popen: real(*arguments)"
        ): "the program that the cleanup engine starts, through the recording stand-in of its launcher",
    },
    "tests/fast/test_docker_gate.py": {
        (
            "G1CommandAndEnvironment.test_the_sampler_s_shell_prints_one_number_and_no_error_while_the_output_is_not_there_yet: start(shell)"
        ): "the system's shell and dash, which run the gate's sampler command",
    },
    "tests/fast/test_exact_launch.py": {
        "Exact.start: subprocess.run(argv)": "the planted stub in place of the program of the built command",
        (
            "Guard.test_a_process_with_a_shell_or_another_program_than_its_first_word_is_refused.send: subprocess.run(list(built.words))"
        ): "the planted stub in place of the program of the built command",
    },
    "tests/fast/test_launch_rules.py": {
        "ComposeOneOffs.slot.send.run: run_command(str(self.stub))": "the planted docker stub",
        "ComposeOneOffs.test_a_job_whose_program_never_started_is_proved_never_sent.send.run: run_command(str(self.stub))": "the planted docker stub",
        "cut_after_start: run_command(TRUE)": "the system's true",
        "LaunchLedger.test_a_launch_whose_client_a_signal_ended_is_lost.ended: run_command(TRUE)": "the system's true",
        (
            "LaunchLedger.test_a_launch_whose_transport_lost_its_answer_is_lost_where_the_runner_names_that_code.over_ssh: run_command(TRUE)"
        ): "the system's true",
        (
            "LaunchLedger.test_a_reloaded_registry_settles_nothing_of_a_launch_that_has_no_outcome_yet.appears_then_teardown_reloads: run_command(TRUE)"
        ): "the system's true",
        "LaunchLedger.test_a_proof_of_absence_from_before_the_outcome_settles_no_lost_launch.gone_too_early: run_command(TRUE)": "the system's true",
        (
            "LaunchLedger.test_an_unsettled_launch_fails_the_read_back_whatever_the_runner_s_read_back_says.ended_by_a_signal: run_command(TRUE)"
        ): "the system's true",
    },
    "tests/fast/test_result_coverage.py": {
        "run_guard: subprocess.run([located_shell, '-c', script])": "the shell that runs one shell guard of the deploy with planted programs",
    },
    "tests/fast/test_runner_admitted_marks.py": {
        "SparkSlot.test_a_one_off_is_marked_only_at_its_admitted_launch.site.run: run_command(words[0])": "the planted docker stub",
        "OwnLaunches.launch: run_command(program)": "a planted or system program of the mark cases",
        "OwnLaunches.other: run_command(program)": "a planted or system program of the mark cases",
        "OneOffMarks.through.run: run_command(args[0])": "the planted docker stub",
    },
    "tests/fast/test_runner_built_images.py": {
        "Ends.exits.end: process.run_command(TRUE)": "the system's true",
        "Ends.past_its_deadline: process.run_command(SLEEP)": "the system's sleep",
        "Ends.stopped: process.run_command(TRUE)": "the system's true",
        "Ends.survivor_after_exit: process.run_command(SHELL)": "the system's shell",
        "Ends.survivor_in_place_of_timeout: process.run_command(SLEEP)": "the system's sleep",
        "Ends.stop_cut_the_kill_short: process.run_command(SLEEP)": "the system's sleep",
        "Engine.inspect: process.run_command(str(self.survivors.docker))": "the planted docker stand-in of the survivor cases",
        "WithEngine.reader_over_a_survivor.read: process.run_command(str(self.survivors.docker))": "the planted docker stand-in of the survivor cases",
        "Ledger.test_a_start_that_failed_after_the_fork_is_a_lost_launch_that_the_run_keeps_by_design: process.run_command(SLEEP)": "the system's sleep",
        "Ledger.test_an_error_after_a_survivor_does_not_clear_it.send: process.run_command(SLEEP)": "the system's sleep",
        "Ledger.test_a_start_that_failed_after_the_fork_whose_child_outlives_the_kill_stays_pending: process.run_command(SLEEP)": "the system's sleep",
        "Ledger.test_a_stop_signal_leaves_no_state_attached_to_the_thread.end: process.run_command(SLEEP)": "the system's sleep",
        "Ledger.test_a_stop_signal_that_cuts_the_kill_short_keeps_the_launch_pending.end: process.run_command(SLEEP)": "the system's sleep",
        "DagsterBuilds.run_cases.command: process.run_command(TRUE)": "the system's true",
    },
    "tests/fast/test_runner_ingestion_host.py": {
        "HostScriptsTest.setUp.in_code: subprocess.run(command)": "the Python stand-in of the runner's job launcher",
        "PlantedJobTest.host_run: subprocess.run(command)": "the runner's table-check script",
    },
    "tests/fast/test_runner_secret_sinks_fixes.py": {
        "CredentialHost.capture: launch(program)": "the shell or Python of the credential host's stand-in",
    },
    "tests/fast/test_run_record_rule.py": {
        "SendDaemon.launch: run_command(program)": "the planted docker or sudo stub",
    },
    "tests/fast/test_runner_tool_checks.py": {
        (
            "CapacitySamplerRun.test_a_stalled_sampler_whose_stop_is_not_confirmed_fails_the_timeout_check_and_nothing_more_runs_beside_it"
            ".stalled: run_command(program)"
        ): "the system's shell, as the stalled sampler",
    },
    "tests/fast/test_silver_host_minimal.py": {
        "entry_run: run_command(entry)": "the entrypoint shell of a one-off's command",
    },
    "tests/fast/test_vm_deploy.py": {
        "ProbeMachine.probe: run_command(shell)": "the login shell that runs the deploy command",
    },
    "tests/slow/terraform_support.py": {
        "Terraform.run: run_command(str(pinned_terraform()))": "the pinned Terraform",
    },
    "tests/slow/test_airbyte_record_routes.py": {
        "ReadWaitTest.run_argv: run_command(argv[0])": ROUTE,
        "ReadWaitTest.test_only_a_value_with_both_parts_ends_the_wait: run_command(argv[0])": ROUTE,
        "ReadFailureTest.run_wait: run_command(argv[0])": ROUTE,
        "ReadFailureTest.test_control_a_wait_that_ends_with_both_values_prints_nothing_on_stderr_and_leaves_no_file_behind: run_command(argv[0])": ROUTE,
        "ReadFailureTest.test_no_file_holds_kubectls_text_after_the_wait_is_killed_without_a_signal_to_catch: run_command(argv[0])": ROUTE,
    },
    "tests/slow/test_airbyte_rendered_environment.py": {
        "render: run_command(HELM)": "Helm",
    },
    "tests/slow/test_created_check_docker.py": {
        (
            "run: subprocess.run(arguments)"
        ): "the guard's runner in the real-Docker heavy run: the docker program that the guard names, with the render on stdin",
    },
    "tests/slow/test_push_gate_run.py": {
        (
            "PushGateTest.test_the_hosted_history_scan_finds_the_secret_that_only_a_merge_adds: run_command(str(ROOT / program))"
        ): "the gitleaks hook of the commit settings",
        (
            "PushGateTest.test_a_committed_allowlist_is_read_from_the_same_listing_and_batch_as_the_other_blobs.counting_run: real_run(program)"
        ): "Git, through the counting stand-in of the push gate's launcher",
    },
    "tests/slow/test_record_https.py": {
        "LoopbackTlsTest.setUpClass: run_command(openssl)": "OpenSSL",
    },
    "tests/slow/test_runner_dagster_safety.py": {
        (
            "TheWholeReplyIsSearched.test_a_helper_whose_alarm_cannot_be_made_or_started_is_killed_at_once_with_its_pipes_closed.recorded: launch(*arguments)"
        ): "the helper program of the reply search, through the recording stand-in of its launcher",
    },
    "tests/slow/test_runner_deployed_faults.py": {
        "gate_over_ssh: run_command(program)": "the gate's own command on this computer's stand-ins",
    },
    "tests/slow/test_runner_stack_replay.py": {
        (
            "CreationProof.test_a_health_command_that_could_not_start_or_crashed_gives_no_answer: run_command(str(program))"
        ): "the Python of the replay service's planted package",
        (
            "FailedReads.docker: run_command(sys.executable if program == 'python' else program)"
        ): "the program inside a planted container command, never Compose",
    },
    "tests/slow/test_silver_reconcile_smoke.py": {
        "Wrapper.run_wrapper: run_command(shell)": "the login shell that runs the smoke command",
    },
    "tests/slow/test_tailscale_join_script.py": {
        "Case.run_as_launched: run_command(words[0])": "the join script's shell with planted programs",
    },
}
PROGRAM_KEYWORDS = ("program", "args", "file", "path", "cmd", "command")
LAUNCHERS = frozenset(
    {
        "scripts.process.run_command",
        *(f"subprocess.{name}" for name in SUBPROCESS_LAUNCHERS),
        *(f"os.{name}" for name in OS_LAUNCHERS),
        "asyncio.create_subprocess_exec",
        "asyncio.create_subprocess_shell",
    }
)
SCRATCH = Path("/planted_tree/scratch")
STDLIB = str(Path(sysconfig.get_paths()["stdlib"]).resolve())
LIBDIR = str(Path(str(sysconfig.get_config_var("LIBDIR"))).resolve())
# Lines of an ``strace -f -y -e trace=%file`` trace: the opens that succeeded (their descriptor's path after ``=``), an open that failed, a folder
# listing, another file call and an open that another process's call split in two.
# The line that the Linux VM's strace wrote for the outside read of AuditedRunTest at ff9431c4.
VM_LINE = '1172950 openat(AT_FDCWD</tmp/tmpr31l0tez>, "/tmp/tmplyjqczj8/planted.env", O_RDONLY|O_CLOEXEC) = 3</tmp/tmplyjqczj8/planted.env>'
TRACE = "\n".join(
    [
        '101 openat(AT_FDCWD, "/etc/ld.so.cache", O_RDONLY|O_CLOEXEC) = 3</etc/ld.so.cache>',
        '101 openat(AT_FDCWD, "compose/compose.yml", O_RDONLY|O_CLOEXEC) = 3</planted_tree/snapshot/compose/compose.yml>',
        '101 openat(AT_FDCWD, "/planted_tree/scratch/synthetic.env", O_RDONLY|O_CLOEXEC) = 4</planted_tree/scratch/synthetic.env>',
        f'101 openat(AT_FDCWD, "{STDLIB}/os.py", O_RDONLY|O_CLOEXEC) = 5<{STDLIB}/os.py>',
        '101 openat(AT_FDCWD, "/planted_home/missing", O_RDONLY) = -1 ENOENT (No such file or directory)',
        '101 openat(AT_FDCWD, "/planted_home", O_RDONLY|O_NONBLOCK|O_CLOEXEC|O_DIRECTORY) = 6</planted_home>',
        '101 newfstatat(AT_FDCWD, "/planted_home/other", {st_mode=S_IFREG|0644, st_size=1, ...}, 0) = 0',
        '102 openat(AT_FDCWD, "../../planted_home/planted.env", O_RDONLY|O_CLOEXEC <unfinished ...>',
        "101 close(3)                               = 0",
        "102 <... openat resumed>) = 7</planted_home/planted.env>",
        '101 open("/planted_outside/second", O_RDONLY) = 8</planted_outside/second>',
    ]
)


class TraceReadingTest(unittest.TestCase):
    def test_every_file_that_a_call_opened_is_read_from_the_trace_and_only_the_ones_outside_the_allowed_places_are_named(self) -> None:
        self.assertEqual(
            [
                "/etc/ld.so.cache",
                "/planted_tree/snapshot/compose/compose.yml",
                "/planted_tree/scratch/synthetic.env",
                f"{STDLIB}/os.py",
                "/planted_home/planted.env",
                "/planted_outside/second",
            ],
            opened_files(TRACE),
        )
        self.assertEqual(["/planted_home/planted.env", "/planted_outside/second"], outside_reads(TRACE, (TREE, SCRATCH)))

    def test_a_file_whose_name_holds_a_flag_is_a_read_and_a_folder_listing_is_known_by_its_flags_even_when_another_call_splits_it(self) -> None:
        trace = "\n".join(
            [
                '101 openat(AT_FDCWD, "/planted_outside/O_DIRECTORY.env", O_RDONLY|O_CLOEXEC) = 3</planted_outside/O_DIRECTORY.env>',
                '101 openat(AT_FDCWD, "/planted_outside/a, O_DIRECTORY", O_RDONLY) = 4</planted_outside/a, O_DIRECTORY>',
                '102 openat(AT_FDCWD, "/planted_listing", O_RDONLY|O_NONBLOCK|O_CLOEXEC|O_DIRECTORY <unfinished ...>',
                '101 openat(AT_FDCWD, "/planted_outside/b", O_RDONLY <unfinished ...>',
                "102 <... openat resumed>) = 5</planted_listing>",
                "101 <... openat resumed>) = 6</planted_outside/b>",
                '101 openat(3</planted_listing>, "c", O_RDONLY|O_DIRECTORY) = 7</planted_listing/c>',
                '101 openat2(AT_FDCWD, "/planted_outside/d", {flags=O_RDONLY|O_CLOEXEC, resolve=0}, 24) = 8</planted_outside/d>',
                '101 openat2(AT_FDCWD, "/planted_listing/e", {flags=O_RDONLY|O_DIRECTORY, resolve=0}, 24) = 9</planted_listing/e>',
                '101 creat("/planted_outside/O_DIRECTORY", 0644) = 10</planted_outside/O_DIRECTORY>',
            ]
        )
        self.assertEqual(
            [
                "/planted_outside/O_DIRECTORY.env",
                "/planted_outside/a, O_DIRECTORY",
                "/planted_outside/b",
                "/planted_outside/d",
                "/planted_outside/O_DIRECTORY",
            ],
            opened_files(trace),
        )

    def test_only_the_exact_system_files_and_the_exact_install_folders_are_allowed_and_a_sibling_or_a_share_folder_is_not(self) -> None:
        allowed = [
            "/etc/hosts",
            "/etc/ld.so.cache",
            "/etc/nsswitch.conf",
            "/proc/101/status",
            "/planted_tools/bin/helper",
            f"{STDLIB}/json/__init__.py",
        ]
        refused = [
            "/etc/hosts.scratch",
            "/etc/planted.conf",
            "/etc/ssl/planted.pem",
            "/usr/local/share/planted_project/extra.env",
            "/usr/share/planted_project/extra.env",
            "/planted_tools/extra.env",
            "/planted_tools/share/extra.env",
            f"{STDLIB}.planted/extra.env",
            f"{LIBDIR}/planted.env",
            f"{LIBDIR}/planted/libplanted.so",
            f"{LIBDIR}/libplanted.so.1",
            f"{LIBDIR}/libc.so.6.planted",
            "/planted_libraries/libc.so.6",
        ]
        trace = "\n".join(f'101 openat(AT_FDCWD, "{name}", O_RDONLY|O_CLOEXEC) = 3<{name}>' for name in allowed + refused)
        self.assertEqual(refused, outside_reads(trace, (TREE,), "/planted_tools/bin/tool"))

    def test_only_the_named_kernel_files_are_allowed_and_any_other_file_under_proc_or_sys_is_refused(self) -> None:
        allowed = ["/proc/101/status", "/proc/self/maps", "/proc/101/task/101/stat", "/proc/meminfo", "/sys/devices/system/cpu/online"]
        refused = [
            "/proc/101/environ",
            "/proc/101/root/planted_outside/secret.env",
            "/proc/101/cwd/planted.env",
            "/proc/planted.env",
            "/proc/101/status.planted",
            "/sys/planted.env",
            "/sys/devices/system/cpu/planted",
        ]
        trace = "\n".join(f'101 openat(AT_FDCWD</planted_tree>, "{name}", O_RDONLY|O_CLOEXEC) = 3<{name}>' for name in allowed + refused)
        self.assertEqual(refused, outside_reads(trace, (TREE,), "/planted_tools/bin/tool"))

    def test_the_locale_aliases_the_gconv_cache_and_this_environment_s_settings_file_are_read_and_a_file_beside_them_is_not(self) -> None:
        """The four reads that refused the inside control on the Linux VM: the C library's locale aliases and its gconv cache, the settings file of the
        active virtual environment and the installed Compose plugin (``ComposePluginTest``)."""
        allowed = ["/etc/locale.alias", "/usr/lib/x86_64-linux-gnu/gconv/gconv-modules.cache", str(Path(sys.prefix) / "pyvenv.cfg")]
        refused = [
            "/etc/locale.alias.planted",
            "/usr/lib/x86_64-linux-gnu/gconv/planted.so",
            str(Path(sys.prefix) / "planted.cfg"),
            "/usr/libexec/docker/cli-plugins/docker-planted",
        ]
        trace = "\n".join(f'101 openat(AT_FDCWD</planted_tree>, "{name}", O_RDONLY|O_CLOEXEC) = 3<{name}>' for name in allowed + refused)
        self.assertEqual(refused, outside_reads(trace, (TREE,), "/planted_tools/bin/tool"))

    def test_only_a_new_semaphore_file_that_the_process_makes_exclusively_is_allowed_and_any_other_file_of_dev_shm_is_refused(self) -> None:
        """The C library's ``sem_open`` makes a new named semaphore as a file of six random letters and digits, opened with ``O_CREAT|O_EXCL``: the
        Linux VM showed 209 such files of ``ansible-playbook``'s locks. An open of an existing file, a create that is not exclusive and any other
        name of ``/dev/shm`` stay refused."""
        allowed = [
            '101 openat(AT_FDCWD, "/dev/shm/sem.Ab12Cd", O_RDWR|O_CREAT|O_EXCL, 0600) = 5</dev/shm/sem.Ab12Cd>',
            '102 openat(AT_FDCWD, "/dev/shm/sem.Zz09Yy", O_RDWR|O_CREAT|O_EXCL, 0600 <unfinished ...>',
            "102 <... openat resumed>) = 6</dev/shm/sem.Zz09Yy>",
            '101 openat2(AT_FDCWD, "/dev/shm/sem.Qq77Rr", {flags=O_RDWR|O_CREAT|O_EXCL, mode=0600, resolve=0}, 24) = 7</dev/shm/sem.Qq77Rr>',
        ]
        refused = [
            'openat(AT_FDCWD, "/dev/shm/sem.Ab12Ce", O_RDWR|O_NOFOLLOW|O_CLOEXEC) = 8</dev/shm/sem.Ab12Ce>',
            'openat(AT_FDCWD, "/dev/shm/sem.Ab12Cf", O_RDWR|O_CREAT, 0600) = 9</dev/shm/sem.Ab12Cf>',
            'creat("/dev/shm/sem.Ab12Cg", 0600) = 10</dev/shm/sem.Ab12Cg>',
            'openat(AT_FDCWD, "/dev/shm/sem.mp-plant3d1", O_RDWR|O_CREAT|O_EXCL, 0600) = 11</dev/shm/sem.mp-plant3d1>',
            'openat(AT_FDCWD, "/dev/shm/sem.Ab12Cd7", O_RDWR|O_CREAT|O_EXCL, 0600) = 12</dev/shm/sem.Ab12Cd7>',
            'openat(AT_FDCWD, "/dev/shm/planted.Ab12Cd", O_RDWR|O_CREAT|O_EXCL, 0600) = 13</dev/shm/planted.Ab12Cd>',
            'openat(AT_FDCWD, "/planted_outside/sem.Ab12Cd", O_RDWR|O_CREAT|O_EXCL, 0600) = 14</planted_outside/sem.Ab12Cd>',
        ]
        trace = "\n".join([*allowed, *(f"103 {line}" for line in refused)])
        self.assertEqual(opened_files("\n".join(refused)), outside_reads(trace, (TREE,), "/planted_tools/bin/tool"))
        self.assertEqual(7, len(opened_files("\n".join(refused))))

    def test_a_started_command_s_named_files_are_allowed_only_in_a_trace_that_shows_it_started_from_a_system_folder_and_a_sibling_never(self) -> None:
        """The Linux VM showed the commands that the tools start themselves: ``ldconfig`` (for ``ctypes.util.find_library``, then the crypt library
        that it finds), ``ip`` (for ``uuid.getnode``), ``lsattr`` (Ansible's file attributes) and ``sed`` (the PostgreSQL account step's script).
        Each command's exact files count only after that command's own start, and a file beside one never does."""
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch).resolve()
            for name in ("libbpf.so.1.3.0", "libbpf.so.0.9.0", "libelf-0.190.so", "libmnl.so.0", "libcap.so.2", "libacl.so.1", "libe2p.so.2"):
                (folder / name).write_text("")
            for link, target in (("libbpf.so.1", "libbpf.so.1.3.0"), ("libbpf.so.0", "libbpf.so.0.9.0"), ("libelf.so.1", "libelf-0.190.so")):
                (folder / link).symlink_to(target)
            ip_files = ["/etc/iproute2/group", f"{folder}/libbpf.so.1.3.0", f"{folder}/libelf-0.190.so", f"{folder}/libmnl.so.0", f"{folder}/libcap.so.2"]
            siblings = ["/etc/iproute2/rt_tables", "/etc/iproute2/group.planted", f"{folder}/libbpf.so.0.9.0", f"{folder}/libacl.so.1", f"{folder}/libe2p.so.2"]
            started = '201 execve("/usr/bin/ip", ["ip", "link"], 0x7ffd /* 3 vars */) = 0'
            elsewhere = '201 execve("/planted_tools/bin/ip", ["ip", "link"], 0x7ffd /* 3 vars */) = 0'
            failed = '201 execve("/usr/bin/ip", ["ip", "link"], 0x7ffd /* 3 vars */) = -1 ENOENT (No such file or directory)'
            ldconfig = [
                '202 execve("/usr/sbin/ldconfig", ["/sbin/ldconfig", "-p"], 0x7ffd /* 2 vars */) = 0',
                '202 openat(AT_FDCWD, "/usr/sbin/ldconfig", O_RDONLY|O_CLOEXEC) = 3</usr/sbin/ldconfig>',
                '202 execve("/usr/sbin/ldconfig.real", ["/sbin/ldconfig.real", "-p"], 0x7ffd /* 2 vars */) = 0',
            ]
            opens = [f'201 openat(AT_FDCWD, "{name}", O_RDONLY|O_CLOEXEC) = 4<{name}>' for name in ip_files + siblings]
            with mock.patch.object(read_audit, "library_folders", return_value={folder}):
                for label, start, outside in (
                    ("started from a system folder", [started], siblings),
                    ("started from another folder", [elsewhere], [*ip_files, *siblings]),
                    ("a start that failed", [failed], [*ip_files, *siblings]),
                    ("another command started", ldconfig, [*ip_files, *siblings]),
                ):
                    with self.subTest(label):
                        self.assertEqual(outside, outside_reads("\n".join([*start, *opens]), (TREE,), "/planted_tools/bin/tool"))
                with self.subTest("ldconfig reads its own script and program only after its own start"):
                    self.assertEqual([], outside_reads("\n".join(ldconfig), (TREE,), "/planted_tools/bin/tool"))
                    self.assertEqual(["/usr/sbin/ldconfig"], outside_reads(ldconfig[1], (TREE,), "/planted_tools/bin/tool"))

    def test_a_command_s_file_is_allowed_only_for_a_read_only_open_after_its_start_and_a_semaphore_only_for_a_create_that_the_trace_shows_done(self) -> None:
        """The reviewer's forms: ``ip``'s group file opened for writing, or before ``ip`` started, and a semaphore create whose end strace did not see
        (``= ?``), each passed on the code before the fix. A read-only open after the command's start and a create whose descriptor the trace shows
        stay allowed."""
        group = "/etc/iproute2/group"
        ip = '202 execve("/usr/bin/ip", ["ip", "link"], 0x7ffd /* 2 vars */) = 0'
        read = f'202 openat(AT_FDCWD, "{group}", O_RDONLY|O_CLOEXEC) = 3<{group}>'
        made = str(Path("/dev") / "shm" / "sem.A1b2C3")
        semaphore = f'101 openat(AT_FDCWD, "{made}", O_RDWR|O_CREAT|O_EXCL, 0600)'
        for label, events, outside in (
            ("a read-only open after the command's start", [ip, read], []),
            ("a read-write open", [ip, read.replace("O_RDONLY|O_CLOEXEC", "O_RDWR|O_CLOEXEC")], [group]),
            ("a write-only open", [ip, read.replace("O_RDONLY|O_CLOEXEC", "O_WRONLY|O_TRUNC|O_CLOEXEC")], [group]),
            ("a read-only open that truncates", [ip, read.replace("O_RDONLY|O_CLOEXEC", "O_RDONLY|O_TRUNC")], [group]),
            ("a create through creat", [ip, f'202 creat("{group}", 0644) = 3<{group}>'], [group]),
            ("an open whose flags the trace does not hold", [ip, f"202 <... openat resumed>) = 3<{group}>"], [group]),
            ("a read-only open before the command's start", [read.replace("202 ", "101 ", 1), ip], [group]),
            ("a create that the trace shows done", [f"{semaphore} = 4<{made}>"], []),
            ("a create whose end strace did not see", [f"{semaphore} = ?"], [made]),
            ("a create whose resumed end strace did not see", [f"{semaphore} <unfinished ...>", "101 <... openat resumed>) = ?"], [made]),
        ):
            with self.subTest(label):
                self.assertEqual(outside, outside_reads("\n".join(events), (TREE,), "/planted_tools/bin/tool", cgroup=""))

    def test_a_command_s_file_is_allowed_only_for_an_open_issued_after_the_command_started_even_when_the_open_ends_after_it(self) -> None:
        """The reviewer's form: an open of ``ip``'s group file issued before ``ip`` started, which another process's ``execve`` splits in two, so its
        end comes after the start. The allowance follows the order in which the trace issued the calls: the open counts at its unfinished line."""
        group = "/etc/iproute2/group"
        ip = '202 execve("/usr/bin/ip", ["ip", "link"], 0x7ffd /* 2 vars */) = 0'
        issued = f'101 openat(AT_FDCWD, "{group}", O_RDONLY|O_CLOEXEC <unfinished ...>'
        ended = f"101 <... openat resumed>) = 3<{group}>"
        for label, events, outside in (
            ("an open issued before the start that ends after it", [issued, ip, ended], [group]),
            (
                "an open issued after the start that another call splits",
                [ip, issued, '202 openat(AT_FDCWD, "/etc/hosts", O_RDONLY) = 4</etc/hosts>', ended],
                [],
            ),
        ):
            with self.subTest(label):
                self.assertEqual(outside, outside_reads("\n".join(events), (TREE,), "/planted_tools/bin/tool", cgroup=""))

    def test_a_system_file_is_allowed_only_for_a_read_only_open_and_the_null_device_for_any_open(self) -> None:
        """The reviewer's form: ``/etc/hosts`` opened for writing and truncated passed on the code before the fix. A system file is allowed for a
        read-only open only; ``/dev/null``, a device that holds no file, for any open."""
        for label, line, outside in (
            ("a read-only open of a system file", '101 openat(AT_FDCWD, "/etc/hosts", O_RDONLY|O_CLOEXEC) = 7</etc/hosts>', []),
            ("a write that truncates a system file", '101 openat(AT_FDCWD, "/etc/hosts", O_WRONLY|O_TRUNC) = 7</etc/hosts>', ["/etc/hosts"]),
            ("a read and write open of a system file", '101 openat(AT_FDCWD, "/etc/passwd", O_RDWR|O_CLOEXEC) = 7</etc/passwd>', ["/etc/passwd"]),
            ("an append to a system file", '101 openat(AT_FDCWD, "/etc/hosts", O_RDONLY|O_APPEND) = 7</etc/hosts>', ["/etc/hosts"]),
            ("a create of a system file", '101 creat("/etc/localtime", 0644) = 7</etc/localtime>', ["/etc/localtime"]),
            ("a system file whose open flags the trace does not hold", "101 <... openat resumed>) = 7</etc/hosts>", ["/etc/hosts"]),
            ("a write to the null device", '101 openat(AT_FDCWD, "/dev/null", O_WRONLY|O_CLOEXEC) = 7</dev/null>', []),
        ):
            with self.subTest(label):
                self.assertEqual(outside, outside_reads(line, (TREE,), "/planted_tools/bin/tool", cgroup=""))

    def test_a_process_s_own_descriptor_folder_is_allowed_only_for_a_read_only_open_by_that_process(self) -> None:
        """The Linux VM showed Python's ``subprocess`` child open ``/proc/self/fd`` read-only (no ``O_DIRECTORY``) to close its descriptors, which
        strace's ``-y`` shows as ``/proc/<its pid>/fd``. Only that process's own folder, opened read-only by that process, is allowed: never another
        process's, a write open or an open whose process the trace does not name."""
        own = '1649685 openat(AT_FDCWD, "/proc/self/fd", O_RDONLY|O_CLOEXEC) = 3</proc/1649685/fd>'
        other = '1649686 openat(AT_FDCWD, "/proc/1649685/fd", O_RDONLY) = 4</proc/1649685/fd>'
        for label, line, outside in (
            ("its own folder, read-only", own, []),
            ("its own folder as a listing", own.replace("O_RDONLY|O_CLOEXEC", "O_RDONLY|O_NONBLOCK|O_CLOEXEC|O_DIRECTORY"), []),
            ("another process's folder", own.replace("= 3</proc/1649685/fd>", "= 3</proc/1649686/fd>"), ["/proc/1649686/fd"]),
            ("another traced process's folder", f"{own}\n{other}", ["/proc/1649685/fd"]),
            ("its own folder opened for writing", own.replace("O_RDONLY|O_CLOEXEC", "O_RDWR|O_CLOEXEC"), ["/proc/1649685/fd"]),
            ("an open whose process the trace does not name", own.removeprefix("1649685 "), ["/proc/1649685/fd"]),
            ("a file in its own folder", own.replace("/proc/1649685/fd>", "/proc/1649685/fd/3>"), ["/proc/1649685/fd/3"]),
        ):
            with self.subTest(label):
                self.assertEqual(outside, outside_reads(line, (TREE,), "/planted_tools/bin/tool", cgroup=""))

    def test_a_process_file_is_read_only_for_a_process_of_the_trace_and_a_cpu_limit_only_in_the_workload_s_own_control_group(self) -> None:
        """The workload's processes are the ones that its trace shows; its control group is the auditing process's, which the workload inherits, and
        the Go runtime reads the limit of that group and of each group above it."""
        own = "0::/planted.slice/planted.scope\n"
        allowed = [
            "/proc/701/status",
            "/proc/702/cmdline",
            "/proc/701/task/702/stat",
            "/proc/self/maps",
            "/proc/thread-self/stat",
            "/sys/fs/cgroup/planted.slice/planted.scope/cpu.max",
            "/sys/fs/cgroup/planted.slice/cpu.max",
            "/sys/fs/cgroup/cpu.max",
        ]
        refused = [
            "/proc/703/status",
            "/proc/701/task/703/stat",
            "/proc/702/environ",
            "/sys/fs/cgroup/unrelated.scope/cpu.max",
            "/sys/fs/cgroup/planted.slice/planted.scope/child/cpu.max",
            "/sys/fs/cgroup/planted.slice/other.scope/cpu.max",
        ]
        lines = [f'{701 + index % 2} openat(AT_FDCWD</planted_tree>, "{name}", O_RDONLY|O_CLOEXEC) = 3<{name}>' for index, name in enumerate(allowed + refused)]
        self.assertEqual(refused, outside_reads("\n".join(lines), (TREE,), "/planted_tools/bin/tool", cgroup=own))

    def test_a_control_group_of_version_one_allows_the_cpu_limits_of_its_own_controller_folders_only(self) -> None:
        own = "5:cpu,cpuacct:/planted.slice\n3:memory:/planted.slice\n"
        allowed = ["/sys/fs/cgroup/cpu,cpuacct/planted.slice/cpu.cfs_quota_us", "/sys/fs/cgroup/cpu/planted.slice/cpu.cfs_period_us"]
        refused = ["/sys/fs/cgroup/cpu,cpuacct/other.slice/cpu.cfs_quota_us", "/sys/fs/cgroup/memory/other.slice/cpu.max"]
        trace = "\n".join(f'101 openat(AT_FDCWD</planted_tree>, "{name}", O_RDONLY|O_CLOEXEC) = 3<{name}>' for name in allowed + refused)
        self.assertEqual(refused, outside_reads(trace, (TREE,), "/planted_tools/bin/tool", cgroup=own))

    def test_a_library_is_read_only_as_the_installed_file_of_its_name_and_never_a_numbered_sibling_or_another_library(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            folder = Path(scratch).resolve()
            for name in ("libz.so.1.3.1", "libz.so.1.99", "libc.so.6", "libplanted.so.1"):
                (folder / name).write_text("")
            (folder / "libz.so.1").symlink_to("libz.so.1.3.1")
            allowed = [str(folder / "libz.so.1.3.1"), str(folder / "libz.so.1"), str(folder / "libc.so.6")]
            refused = [str(folder / "libz.so.1.99"), str(folder / "libc.so.6.1"), str(folder / "libplanted.so.1"), str(folder / "sub" / "libc.so.6")]
            trace = "\n".join(f'101 openat(AT_FDCWD</planted_tree>, "{name}", O_RDONLY|O_CLOEXEC) = 3<{name}>' for name in allowed + refused)
            with mock.patch.object(read_audit, "library_folders", return_value={folder}):
                self.assertEqual(refused, outside_reads(trace, (TREE,), "/planted_tools/bin/tool"))

    def test_the_execution_form_refuses_only_a_file_of_a_checkout_outside_its_places_and_the_tool_s_install_and_the_checker_form_the_others_too(self) -> None:
        checkout = Path("/planted_checkout")
        stand_in = checkout / "tests" / "slow" / "planted_stand_in.py"
        allowed = ["/planted_tree/snapshot/ansible/roles/planted/tasks/main.yml", str(stand_in), "/planted_checkout/tools/bin/helper", f"{STDLIB}/os.py"]
        outside = ["/etc/planted.conf", "/usr/lib/planted/libplanted.so.1", "/proc/7/stat", "/planted_home/planted.env"]
        refused = [
            "/planted_checkout/ansible/roles/planted/tasks/main.yml",
            "/planted_checkout/scripts/planted.py",
            f"{stand_in}.planted",
            "/planted_checkout/tools/extra.env",
            "/planted_checkout/scripts/planted.sh",
            "./planted_relative.sh",
        ]
        opens = [f'101 openat(AT_FDCWD, "{name}", O_RDONLY|O_CLOEXEC) = 3<{name}>' for name in allowed + outside + refused[:-2]]
        trace = "\n".join([*opens, *(f'101 execve("{name}", ["planted"], 0x7ffd /* 0 vars */) = 0' for name in refused[-2:])])
        program, places = "/planted_checkout/tools/bin/tool", (TREE, stand_in)
        self.assertEqual(refused, outside_reads(trace, places, program, checkouts=(checkout,)), "the execution form refuses the checkout's files alone")
        self.assertEqual(outside + refused, outside_reads(trace, places, program), "the checker form refuses every file outside its lists")

    def test_a_checkout_that_is_named_through_a_link_refuses_its_file_by_the_real_path_that_the_trace_shows(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            real, link = Path(scratch).resolve() / "real", Path(scratch).resolve() / "link"
            real.mkdir()
            link.symlink_to(real)
            name = str(real / "ansible" / "planted.yml")
            trace = f'101 openat(AT_FDCWD, "{name}", O_RDONLY|O_CLOEXEC) = 3<{name}>'
            self.assertEqual([name], outside_reads(trace, (TREE,), "/planted_tools/bin/tool", checkouts=(link,)))


class ComposePluginTest(unittest.TestCase):
    """Docker runs ``docker compose`` as the plugin ``docker-compose`` of the first of its plugin folders that holds one: the user's (``DOCKER_CONFIG``
    or ``~/.docker``) and then the system's, in the order of the Docker CLI's ``cli-plugins/manager``."""

    def test_the_plugin_is_the_first_docker_compose_of_docker_s_plugin_folders_by_its_name_and_its_real_path_and_never_another_one(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            user, system, later, store = (Path(scratch).resolve() / name for name in ("user", "system", "later", "store"))
            for folder in (system, later, store):
                folder.mkdir()
            (store / "docker-compose").write_text("")
            (system / "docker-compose").symlink_to(store / "docker-compose")
            (later / "docker-compose").write_text("")
            self.assertEqual({str(system / "docker-compose"), str(store / "docker-compose")}, read_audit.compose_plugin((user, system, later)))
            user.mkdir()
            (user / "docker-compose").write_text("")
            self.assertEqual({str(user / "docker-compose")}, read_audit.compose_plugin((user, system, later)))
        self.assertEqual(set(), read_audit.compose_plugin((Path("/planted_missing"),)))

    def test_docker_s_plugin_folders_are_the_user_s_folder_of_the_call_s_environment_and_then_the_system_s(self) -> None:
        system = [
            "/usr/local/lib/docker/cli-plugins",
            "/usr/local/libexec/docker/cli-plugins",
            "/usr/lib/docker/cli-plugins",
            "/usr/libexec/docker/cli-plugins",
        ]
        self.assertEqual(
            ["/planted_config/cli-plugins", *system], [str(f) for f in read_audit.plugin_folders({"DOCKER_CONFIG": "/planted_config", "HOME": "/x"})]
        )
        self.assertEqual(["/planted_home/.docker/cli-plugins", *system], [str(f) for f in read_audit.plugin_folders({"HOME": "/planted_home"})])

    def test_an_audited_call_allows_the_plugin_that_docker_runs_and_no_file_beside_it(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            config = Path(scratch).resolve()
            (config / "cli-plugins").mkdir()
            (config / "cli-plugins" / "docker-compose").write_text("")
            plugin, sibling = config / "cli-plugins" / "docker-compose", "/planted_outside/cli-plugins/docker-compose"
            trace = "\n".join(f'101 execve("{name}", ["docker-compose"], 0x7ffd /* 0 vars */) = 0' for name in (plugin, sibling))
            self.assertEqual([sibling], outside_reads(trace, (TREE,), "/planted_tools/bin/docker", env={"DOCKER_CONFIG": str(config)}))

    def test_the_plugin_is_allowed_only_for_a_call_of_docker_and_any_other_tool_that_opens_it_reads_outside(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            config = Path(scratch).resolve()
            (config / "cli-plugins").mkdir()
            plugin = config / "cli-plugins" / "docker-compose"
            plugin.write_text("")
            trace = f'123 openat(AT_FDCWD</planted_tree>, "{plugin}", O_RDONLY) = 3<{plugin}>'
            env = {"DOCKER_CONFIG": str(config)}
            self.assertEqual([], outside_reads(trace, (TREE,), "/planted_tools/bin/docker", env=env))
            for program in ("/planted_tools/bin/ansible-inventory", "/planted_tools/bin/docker-planted", "/planted_tools/bin/python"):
                with self.subTest(program):
                    self.assertEqual([str(plugin)], outside_reads(trace, (TREE,), program, env=env))


class TraceFormTest(unittest.TestCase):
    """The line forms that ``strace -f -y`` writes: its ``open.c`` decodes the folder descriptor of ``openat`` and ``openat2`` as
    ``AT_FDCWD<cwd>`` or ``N<folder>`` under ``-y``; older forms write a plain ``AT_FDCWD``."""

    def test_an_open_with_a_decorated_plain_or_numeric_folder_descriptor_is_read_and_the_real_vm_line_is_named(self) -> None:
        trace = "\n".join(
            [
                VM_LINE,
                '1172950 openat(AT_FDCWD, "/planted_outside/plain", O_RDONLY) = 4</planted_outside/plain>',
                '1172950 openat(5</planted_outside>, "numeric", O_RDONLY|O_CLOEXEC) = 6</planted_outside/numeric>',
                '1172950 openat2(AT_FDCWD</planted_tree>, "/planted_outside/two", {flags=O_RDONLY|O_CLOEXEC, resolve=0}, 24) = 7</planted_outside/two>',
                '1172950 openat2(7</planted_outside>, "listing", {flags=O_RDONLY|O_DIRECTORY, resolve=0}, 24) = 8</planted_outside/listing>',
                '1172950 openat(AT_FDCWD</planted_tree>, "/planted_outside/folder", O_RDONLY|O_NONBLOCK|O_CLOEXEC|O_DIRECTORY) = 9</planted_outside/folder>',
                '1172950 openat(AT_FDCWD</planted_tree>, "/planted_outside/missing", O_RDONLY) = -1 ENOENT (No such file or directory)',
            ]
        )
        named = [VM_LINE.split('"')[1], "/planted_outside/plain", "/planted_outside/numeric", "/planted_outside/two"]
        self.assertEqual(named, opened_files(trace))
        self.assertEqual(named, outside_reads(trace, (TREE,), "/planted_tools/bin/tool"))

    def test_a_split_open_keeps_the_flags_of_its_own_unfinished_line_in_every_folder_descriptor_form(self) -> None:
        trace = "\n".join(
            [
                '201 openat(AT_FDCWD</planted_tree>, "/planted_listing", O_RDONLY|O_CLOEXEC|O_DIRECTORY <unfinished ...>',
                '202 openat(AT_FDCWD</planted_tree>, "/planted_outside/a", O_RDONLY|O_CLOEXEC <unfinished ...>',
                '203 openat2(4</planted_tree>, "b", {flags=O_RDONLY|O_DIRECTORY, resolve=0}, 24 <unfinished ...>',
                '204 openat(AT_FDCWD</planted_tree>, "/planted_outside/failed", O_RDONLY <unfinished ...>',
                "202 <... openat resumed>) = 5</planted_outside/a>",
                "201 <... openat resumed>) = 6</planted_listing>",
                "204 <... openat resumed>) = -1 ENOENT (No such file or directory)",
                "203 <... openat2 resumed>) = 7</planted_tree/b>",
            ]
        )
        self.assertEqual(["/planted_outside/a"], opened_files(trace))

    def test_an_open_whose_descriptor_strace_marks_deleted_or_an_anonymous_o_tmpfile_open_is_a_read_of_its_file(self) -> None:
        """strace's ``util.c`` writes a descriptor whose file is gone as ``N</path>(deleted)``; an ``O_TMPFILE`` open makes an unnamed file in its
        folder, which strace may write with ``O_DIRECTORY`` because the flag holds that bit."""
        trace = "\n".join(
            [
                '701 openat(AT_FDCWD</planted_tree>, "/planted_outside/check.txt", O_RDONLY) = 3</planted_outside/check.txt>(deleted)',
                '701 openat(AT_FDCWD</planted_tree>, "/planted_outside", O_RDWR|O_TMPFILE, 0600) = 4</planted_outside/#123>(deleted)',
                '701 openat(AT_FDCWD</planted_tree>, "/planted_outside", O_RDWR|O_DIRECTORY|O_TMPFILE, 0600) = 5</planted_outside/#124>(deleted)',
                '701 openat2(AT_FDCWD</planted_tree>, "/planted_outside", {flags=O_RDWR|O_TMPFILE, resolve=0}, 24) = 6</planted_outside/#125>(deleted)',
                '702 openat(AT_FDCWD</planted_tree>, "/planted_outside/split", O_RDONLY <unfinished ...>',
                "702 <... openat resumed>) = 7</planted_outside/split>(deleted)",
                '701 openat(AT_FDCWD</planted_tree>, "/planted_tree/snapshot/gone", O_RDONLY) = 8</planted_tree/snapshot/gone>(deleted)',
            ]
        )
        named = ["/planted_outside/check.txt", "/planted_outside/#123", "/planted_outside/#124", "/planted_outside/#125", "/planted_outside/split"]
        self.assertEqual([*named, "/planted_tree/snapshot/gone"], opened_files(trace))
        self.assertEqual(named, outside_reads(trace, (TREE,), "/planted_tools/bin/tool"))

    def test_a_descriptor_or_folder_path_with_an_escaped_angle_bracket_is_read_as_its_file(self) -> None:
        """Under ``-y`` strace escapes ``<`` and ``>`` inside the path of a descriptor in octal (``\\74``, ``\\76``)."""
        trace = "\n".join(
            [
                '801 openat(AT_FDCWD</planted_tree>, "/planted_outside/a>b", O_RDONLY) = 3</planted_outside/a\\76b>',
                '801 execveat(4</planted_outside/interpr\\74eter/bin>, "helper", ["helper"], 0x7ffd /* 0 vars */, 0) = 0',
                '801 openat(5</planted_outside/c\\76d>, "e", O_RDONLY <unfinished ...>',
                "801 <... openat resumed>) = 6",
            ]
        )
        self.assertEqual(["/planted_outside/a>b", "/planted_outside/interpr<eter/bin/helper", "/planted_outside/c>d/e"], opened_files(trace))

    def test_each_successful_execve_and_execveat_is_a_read_of_its_program_and_a_failed_one_is_not(self) -> None:
        trace = "\n".join(
            [
                '301 execve("/planted_tools/bin/tool", ["tool", "x"], 0x7ffd /* 3 vars */) = 0',
                '302 execve("/planted_missing/bin/tool", ["tool"], 0x7ffd /* 3 vars */) = -1 ENOENT (No such file or directory)',
                '302 execve("/planted_outside/bin/run", ["run"], 0x7ffd /* 3 vars */ <unfinished ...>',
                "302 <... execve resumed>) = 0",
                '303 execveat(4</planted_outside/bin>, "helper", ["helper"], 0x7ffd /* 3 vars */, 0) = 0',
                '304 execveat(AT_FDCWD</planted_outside/work>, "relative", ["relative"], 0x7ffd /* 3 vars */, 0) = 0',
                '305 execveat(6</planted_outside/bin/fd_program>, "", ["fd"], 0x7ffd /* 3 vars */, AT_EMPTY_PATH) = 0',
            ]
        )
        executed = [
            "/planted_tools/bin/tool",
            "/planted_outside/bin/run",
            "/planted_outside/bin/helper",
            "/planted_outside/work/relative",
            "/planted_outside/bin/fd_program",
        ]
        self.assertEqual(executed, executed_files(trace))
        self.assertEqual(executed, opened_files(trace))
        self.assertEqual(executed[1:], outside_reads(trace, (TREE,), "/planted_tools/bin/tool"))

    def test_an_execve_whose_end_strace_writes_as_a_question_mark_is_no_start_but_still_a_read_of_its_program(self) -> None:
        trace = '306 execve("/planted_outside/bin/unconfirmed", ["unconfirmed"], 0x7ffd /* 3 vars */) = ?'
        self.assertEqual([], executed_files(trace))
        self.assertEqual(["/planted_outside/bin/unconfirmed"], outside_reads(trace, (TREE,), "/planted_tools/bin/tool"))

    def test_a_missing_or_empty_trace_or_one_without_the_program_s_execve_refuses_the_call(self) -> None:
        program = os.path.realpath(sys.executable)
        started = f'401 execve("{program}", ["python"], 0x7ffd /* 0 vars */) = 0'
        audit_trace(started, (TREE,), program)
        for name, trace, reason in (
            ("missing", None, "has no trace of the call"),
            ("empty", "", "has no trace of the call"),
            ("no execve", '401 openat(AT_FDCWD</planted_tree>, "/planted_tree/a", O_RDONLY) = 3</planted_tree/a>', "shows no start of the program"),
            ("failed execve", f'401 execve("{program}", ["python"], 0x7ffd /* 0 vars */) = -1 EACCES (Permission denied)', "shows no start of the program"),
            ("another program", '401 execve("/planted_tools/bin/other", ["other"], 0x7ffd /* 0 vars */) = 0', "shows no start of the program"),
            ("unconfirmed execve", f'401 execve("{program}", ["python"], 0x7ffd /* 0 vars */) = ?', "shows no start of the program"),
            ("unconfirmed resumed execve", f'401 execve("{program}", ["python"], 0x7ffd <unfinished ...>\n401 <... execve resumed>) = ?', "shows no start"),
        ):
            for form, checkouts in (("checker", ()), ("execution", (Path("/planted_checkout"),))):
                with self.subTest(name, form=form), self.assertRaisesRegex(ReadOutside, reason):
                    audit_trace(trace, (TREE,), program, checkouts=checkouts)

    def test_a_trace_file_is_whole_only_when_it_holds_the_end_of_the_program_that_it_starts_with(self) -> None:
        """The tracer outlives the program when a process that the program started still runs, and it writes the program's last lines to the file
        with the line of the program's end: a file without that line may lack a read, so it is no trace of the call."""
        start = (
            '77    execve("/planted_tools/bin/tool", ["tool"], 0x7ffd0 /* 3 vars */) = 0\n'
            '78    openat(AT_FDCWD</planted_tree>, "/planted_tree/a", O_RDONLY) = 3</planted_tree/a>\n'
        )
        ends = (("77    +++ exited with 2 +++\n", True), ("77    +++ killed by SIGKILL +++\n", True), ("78    +++ exited with 0 +++\n", False), ("", False))
        with tempfile.TemporaryDirectory() as scratch:
            trace = Path(scratch) / "trace"
            for end, whole in ends:
                trace.write_text(start + end)
                with self.subTest(end=end):
                    self.assertEqual(start + end if whole else None, read_audit.whole_trace(trace, 0.05))
            self.assertIsNone(read_audit.whole_trace(Path(scratch) / "missing", 0.05))

    def test_a_call_that_only_reads_runs_a_second_time_when_the_tracer_left_no_whole_trace_and_a_run_of_modules_never_does(self) -> None:
        """A tracer that ends early leaves a file without the program's end, about once in some thousand calls. A call that only reads is safe to repeat,
        so it gets one more try, and a second loss refuses it. The execution form changes something, so its first loss refuses it."""
        stand_in = (
            '#!/bin/sh\nwhile [ "$1" != -- ]; do [ "$1" = -o ] && trace=$2; shift; done\nshift\necho called >> {calls}\n'
            'printf \'77 execve("%s", ["tool"], 0x7ffd /* 0 vars */) = 0\\n\' "$1" > "$trace"\n'
            '[ "$(wc -l < {calls})" -gt {lost} ] && echo "77 +++ exited with 0 +++" >> "$trace"\n"$@"\n'
        )
        program = os.path.realpath("/bin/echo")
        for lost, checkouts, calls, answers in ((0, False, 1, True), (1, False, 2, True), (2, False, 2, False), (0, True, 1, True), (1, True, 1, False)):
            with self.subTest(lost=lost, execution=checkouts), tempfile.TemporaryDirectory() as scratch:
                folder = Path(scratch).resolve()
                (folder / "tracer").write_text(stand_in.format(calls=folder / "calls", lost=lost))
                (folder / "tracer").chmod(0o700)
                named = (folder / "checkout",) if checkouts else ()
                with (
                    mock.patch.object(read_audit, "TRACER", str(folder / "tracer")),
                    mock.patch.object(read_audit, "whole_trace", functools.partial(read_audit.whole_trace, seconds=0.05)),
                    contextlib.nullcontext() if answers else self.assertRaisesRegex(ReadOutside, "has no trace of the call"),
                ):
                    answer = run_tool(program, ["answered"], cwd=folder, env={"PATH": "/usr/bin:/bin"}, timeout=20, places=(folder,), checkouts=named)
                    self.assertEqual("answered", answer.stdout.strip())
                self.assertEqual(calls, len((folder / "calls").read_text().splitlines()))


class ToolSetupTest(unittest.TestCase):
    def test_the_interpreter_is_allowed_by_its_own_file_and_never_by_the_folder_that_holds_it(self) -> None:
        """A system's Python lies beside every other program (``/usr/bin``), so its folder would allow each program that a tool starts there, and refuse
        the same program where Python has a folder of its own, as on GitHub's runner."""
        interpreter = Path(sys.executable).resolve()
        found = read_audit.python_installs()
        self.assertIn(interpreter, found)
        self.assertNotIn(interpreter.parent, found)

    def test_the_ansible_programs_are_the_running_interpreter_s_own_entry_points_and_never_a_checkout_s_environment_folder(self) -> None:
        scripts = Path(sysconfig.get_path("scripts"))
        for module in (tool_answers, ansible_support):
            with self.subTest(module.__name__):
                self.assertEqual(scripts, module.PROGRAMS)
        for program in ("ansible-inventory", "ansible-playbook", "ansible"):
            self.assertTrue((scripts / program).is_file(), f"{program} is not an entry point of the running interpreter")
        self.assertEqual(sys.executable, ansible_support.environment(Path("/planted_run"), Path("/planted_roles"))["ANSIBLE_PYTHON_INTERPRETER"])

    def test_a_program_that_does_not_exist_is_reported_as_missing_before_any_trace_is_read_or_any_call_starts(self) -> None:
        absent = "/planted_tools/bin/absent"
        for trace in (None, "", '401 execve("/planted_tools/bin/absent", ["absent"], 0x7ffd /* 0 vars */) = 0'):
            with self.subTest(trace=trace), self.assertRaisesRegex(ReadOutside, r"^absent: the program does not exist"):
                audit_trace(trace, (TREE,), absent)
        with tempfile.TemporaryDirectory() as tree:
            for program in (absent, "absent_planted_program"):
                with self.subTest(program), self.assertRaisesRegex(ReadOutside, r"^absent\S*: the program does not exist"):
                    run_tool(program, [], cwd=Path(tree), env={"PATH": "/planted_tools/bin"}, timeout=10, places=())

    def test_a_call_whose_environment_sets_a_locale_beyond_the_character_type_is_refused_before_it_starts_and_the_character_type_alone_is_utf_8(self) -> None:
        reader = "import locale\nlocale.setlocale(locale.LC_ALL, '')\nprint(locale.getlocale()[1])\n"
        with tempfile.TemporaryDirectory() as tree:
            for name in ("LANG", "LC_ALL", "LC_MESSAGES", "LC_TIME", "LANGUAGE"):
                with (
                    self.subTest(name),
                    self.assertRaisesRegex(ValueError, rf"^python\S*: the call's environment sets a locale beyond the character type: {name}$"),
                ):
                    run_tool(sys.executable, ["-I", "-c", reader], cwd=Path(tree), env={name: "C.UTF-8"}, timeout=60, places=(Path(tree),))
            answer = run_tool(sys.executable, ["-I", "-c", reader], cwd=Path(tree), env={"LC_CTYPE": "C.UTF-8"}, timeout=60, places=(Path(tree),))
        self.assertEqual(0, answer.returncode)
        self.assertIn(answer.stdout.strip().lower(), ("utf-8", "utf8"), "Ansible needs a UTF-8 character type, which LC_CTYPE alone gives")

    def test_each_tool_runs_with_a_temporary_folder_inside_its_places_that_python_uses(self) -> None:
        """The Linux VM showed the tools' temporary files in ``/tmp`` (Ansible's module payloads, ``multiprocessing``'s ``pymp-`` folders and unnamed
        ``O_TMPFILE`` files): a call keeps the caller's ``TMPDIR`` only when it is an existing folder inside the call's places, else it gets its own
        new temporary folder, which is gone after the call; Python takes either as its temporary folder."""
        reader = "import os, tempfile\nprint(os.environ.get('TMPDIR', ''))\nprint(tempfile.gettempdir())\n"
        with tempfile.TemporaryDirectory() as tree, tempfile.TemporaryDirectory() as outside:
            (Path(tree) / "scratch").mkdir()
            for label, env in (
                ("no folder", {}),
                ("a folder that does not exist", {"TMPDIR": "/planted_outside"}),
                ("a folder outside the places", {"TMPDIR": outside}),
                ("a relative folder", {"TMPDIR": "scratch"}),
            ):
                with self.subTest(label):
                    answer = run_tool(sys.executable, ["-I", "-c", reader], cwd=Path(tree), env=env, timeout=60, places=(Path(tree),))
                    given, used = answer.stdout.splitlines()
                    self.assertEqual(given, used, "Python takes the call's temporary folder")
                    self.assertTrue(Path(used).parent.name.startswith("read_audit_"), "the temporary folder is the call's own")
                    self.assertFalse(Path(used).exists(), "the call's temporary folder is gone after the call")
            kept = str(Path(tree) / "scratch")
            answer = run_tool(sys.executable, ["-I", "-c", reader], cwd=Path(tree), env={"TMPDIR": kept}, timeout=60, places=(Path(tree),))
        self.assertEqual([kept, kept], answer.stdout.splitlines(), "a caller's folder inside the places is kept, and Python takes it")


class StartCheckTest(unittest.TestCase):
    """No slow test gets staged text (``staged_ansible``, ``ROLES``) while the checkout that the tests belong to differs from its index, so a read of the
    checkout gives the staged text too."""

    def setUp(self) -> None:
        self.checkout = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        for name in ("ansible/roles/planted/tasks/main.yml", "compose/limits.yml", "scripts/tool.py", "tests/e2e/tracked.py", "README.md"):
            self.write(name, "staged\n")
        self.write(".gitignore", "ignored.yml\n")
        git_in(self.checkout, "init", "--quiet")
        self.stage()
        self.enterContext(mock.patch.object(ansible_support, "CHECKOUT", self.checkout))

    def write(self, name: str, text: str) -> None:
        (self.checkout / name).parent.mkdir(parents=True, exist_ok=True)
        (self.checkout / name).write_text(text)

    def stage(self) -> None:
        git_in(self.checkout, "add", "--all", "--", ".")

    def refused(self, named: str) -> None:
        for label, take in (("staged_ansible", ansible_support.staged_ansible), ("ROLES", lambda: ansible_support.ROLES)):
            with self.subTest(label), self.assertRaisesRegex(ScanRefusal, rf"^{re.escape(named)}: .*differ from the index.*stage .*or remove"):
                take()

    def test_a_changed_file_of_the_checkout_that_is_not_staged_is_refused_by_its_name(self) -> None:
        self.write("ansible/roles/planted/tasks/main.yml", "changed\n")
        self.refused("ansible/roles/planted/tasks/main.yml")

    def test_a_file_that_was_staged_and_then_changed_again_is_refused_by_its_name(self) -> None:
        self.write("compose/limits.yml", "staged change\n")
        self.stage()
        self.write("compose/limits.yml", "later change\n")
        self.refused("compose/limits.yml")

    def test_a_deleted_file_and_a_file_that_only_the_index_lost_are_refused_by_their_names(self) -> None:
        (self.checkout / "scripts/tool.py").unlink()
        git_in(self.checkout, "rm", "--quiet", "--cached", "--", "compose/limits.yml")
        self.refused("compose/limits.yml, scripts/tool.py")

    def test_an_untracked_file_is_refused_and_more_than_five_files_are_counted(self) -> None:
        for number in range(8):
            self.write(f"scripts/new folder/{number}.py", "untracked\n")
        self.refused(", ".join(f"scripts/new folder/{number}.py" for number in range(5)) + " and 3 more")

    def test_a_tracked_runner_that_changed_is_refused_and_an_untracked_one_beside_it_is_not_named(self) -> None:
        self.write("tests/e2e/tracked.py", "changed\n")
        self.write("tests/e2e/untracked.py", "never staged\n")
        self.refused("tests/e2e/tracked.py")

    def test_a_staged_change_an_ignored_file_an_untracked_runner_and_a_file_of_the_root_folder_are_not_refused(self) -> None:
        self.write("ansible/roles/planted/tasks/main.yml", "staged change\n")
        self.stage()
        self.write("ansible/ignored.yml", "ignored\n")
        self.write("tests/e2e/untracked.py", "never staged\n")
        self.write("README.md", "changed\n")
        self.assertEqual(staged_tree() / "ansible" / "roles", ansible_support.ROLES)

    def test_an_unstaged_change_of_a_scratch_repository_in_root_s_place_is_not_judged(self) -> None:
        with tempfile.TemporaryDirectory() as base, ansible_support.staged_repository(Path(base).resolve()) as ansible:
            (ansible / "group_vars" / "all.yml").write_text("changed: true\n")
            self.assertNotEqual("changed: true\n", (ansible_support.staged_ansible() / "group_vars" / "all.yml").read_text())

    def test_a_playbook_inside_the_checkout_or_the_repository_in_root_s_place_is_refused_before_it_runs(self) -> None:
        """A relative name is one of the folder that the command runs in: the work folder, or the caller's ``cwd``."""
        play = "- hosts: localhost\n  gather_facts: false\n  tasks: []\n"
        self.write("ansible/planted.yml", play)
        self.stage()
        with tempfile.TemporaryDirectory() as folder, tempfile.TemporaryDirectory() as base, ansible_support.staged_repository(Path(base).resolve()) as ansible:
            (ansible / "planted.yml").write_text(play)
            work = Path(folder).resolve()
            (work / "own.yml").write_text(play)
            ran = self.enterContext(mock.patch.object(ansible_support, "ansible_command"))
            for label, playbook, cwd in (
                ("the checkout", self.checkout / "ansible" / "planted.yml", None),
                ("the repository in ROOT's place", ansible / "planted.yml", None),
                ("a relative name in the checkout", Path("planted.yml"), self.checkout / "ansible"),
                ("a relative name in the repository in ROOT's place", Path("planted.yml"), ansible),
            ):
                with self.subTest(label), self.assertRaisesRegex(ScanRefusal, r"planted\.yml: a playbook of the checkout"):
                    ansible_support.run_playbook(work, playbook, ["-i", "localhost,"], cwd=cwd)
            ran.assert_not_called()
            # A link and ``..``: the system follows the link first, Ansible drops both names. The play that was judged is the one that runs.
            (work / "roles").mkdir()
            (ansible / "roles_link").symlink_to(work / "roles")
            (ansible / "own.yml").write_text(play)
            ansible_support.run_playbook(work, Path("roles_link/../own.yml"), ["-i", "localhost,"], cwd=ansible)
            self.assertEqual(["-i", "localhost,", str(work / "own.yml")], ran.call_args.args[1])
            with contextlib.chdir(self.checkout / "ansible"):
                ansible_support.run_playbook(work, Path("own.yml"), ["-i", "localhost,"])
            self.assertEqual([work, work], ran.call_args.kwargs["places"])

    def test_a_slow_module_that_mixes_a_staged_module_with_a_helper_of_the_checkout_starts_only_when_the_helper_is_staged(self) -> None:
        """The real entry point in a whole scratch checkout: the module loads a staged role's module and imports the checkout's ``module_utils``."""
        with tempfile.TemporaryDirectory() as scratch:
            checkout = tracked_tree(TESTS.parent, Path(scratch).resolve())
            git_in(checkout, "init", "--quiet")
            git_in(checkout, "add", "--all", "--", ".")
            helper = Path("ansible/roles/secret_files/module_utils/secret_files.py")
            test = "tests.slow.test_secret_files.PasswordStoreTest.test_an_existing_password_is_kept"

            def run() -> tuple[int, str]:
                result = run_command(sys.executable, ["-m", "unittest", test], cwd=checkout, env=clean_git_env(), timeout=120)
                return result.returncode, result.stderr

            with (checkout / helper).open("a") as stream:
                stream.write("# planted\n")
            code, told = run()
            self.assertEqual(1, code, told)
            self.assertRegex(told, rf"{re.escape(str(helper))}: .*differ from the index")
            git_in(checkout, "add", "--", str(helper))
            code, told = run()
            self.assertEqual(0, code, told)
            self.assertRegex(told, r"Ran 1 test in ")


@unittest.skipUnless(TRACER, SKIP)
class AuditedRunTest(unittest.TestCase):
    def setUp(self) -> None:
        """These tests name the staged and the checkout's files themselves, so a file of the checkout that is not staged changes no answer of theirs. The
        start check of the slow tests (``require_staged_checkout``) would stop them, and with them each commit that is made beside an untracked file."""
        self.enterContext(mock.patch.object(ansible_support, "differing_files", return_value=[]))

    def test_a_python_tool_that_makes_temporary_files_and_locks_reads_nothing_outside(self) -> None:
        """The Linux VM refused each Ansible call by the temporary files and semaphores that it made: the call's own temporary folder and a new
        semaphore keep a call that makes them inside."""
        maker = "import multiprocessing, tempfile\ntempfile.TemporaryFile().close()\ntempfile.mkdtemp()\nmultiprocessing.Lock()\nprint('made')\n"
        with tempfile.TemporaryDirectory() as tree:
            answer = run_tool(sys.executable, ["-I", "-c", maker], cwd=Path(tree), env={}, timeout=60, places=(Path(tree),))
        self.assertEqual("made", answer.stdout.strip())

    def test_a_tool_that_opens_a_file_outside_the_snapshot_fails_by_a_fixed_reason_and_one_that_stays_inside_answers(self) -> None:
        with tempfile.TemporaryDirectory() as outside, tempfile.TemporaryDirectory() as tree:
            planted = Path(outside) / "planted.env"
            planted.write_text("plantedsecretvalue\n")
            (Path(tree) / "inside.txt").write_text("inside\n")
            reader = "import sys\nprint(open(sys.argv[1]).read())\n"
            answer = run_tool(sys.executable, ["-I", "-c", reader, "inside.txt"], cwd=Path(tree), env={}, timeout=60, places=(Path(tree),))
            self.assertEqual("inside\n", answer.stdout.strip() + "\n")
            with self.assertRaises(ReadOutside) as refused:
                run_tool(sys.executable, ["-I", "-c", reader, str(planted)], cwd=Path(tree), env={}, timeout=60, places=(Path(tree),))
        self.assertNotIn("plantedsecretvalue", str(refused.exception))
        self.assertIn(str(planted.resolve()), str(refused.exception), "the refusal names each file that the tool opened outside")

    def test_each_form_refuses_a_planted_read_of_the_checkout_and_only_the_checker_form_refuses_an_unknown_system_file(self) -> None:
        reader = "import sys\nprint(len(open(sys.argv[1], 'rb').read()))\n"
        unknown = [name for name in ("/etc/hostname", "/proc/version") if Path(name).is_file()]
        self.assertTrue(unknown, "this Linux has no system file outside the audit's lists to read")
        with tempfile.TemporaryDirectory() as checkout, tempfile.TemporaryDirectory() as tree:
            planted = Path(checkout) / "ansible" / "planted.yml"
            planted.parent.mkdir()
            planted.write_text("plantedsecretvalue\n")
            forms: dict[str, tuple[Path, ...]] = {"checker": (), "execution": (Path(checkout),)}

            def read(name: str, form: str) -> str:
                arguments = ["-I", "-c", reader, name]
                return run_tool(sys.executable, arguments, cwd=Path(tree), env={}, timeout=60, places=(Path(tree),), checkouts=forms[form]).stdout.strip()

            for form in forms:
                with self.subTest(form), self.assertRaises(ReadOutside) as refused:
                    read(str(planted), form)
                self.assertIn(str(planted.resolve()), str(refused.exception), "the refusal names the checkout's file")
                self.assertNotIn("plantedsecretvalue", str(refused.exception))
            for name in unknown:
                with self.subTest(name, form="checker"), self.assertRaisesRegex(ReadOutside, re.escape(name)):
                    read(name, "checker")
                with self.subTest(name, form="execution"):
                    self.assertTrue(read(name, "execution").isdigit(), "the execution form judges the checkout's files alone")

    def test_a_run_whose_program_leaves_a_child_behind_ends_with_the_program_and_its_own_read_of_the_checkout_is_still_refused(self) -> None:
        """``strace -f`` waits for every process that it traces, so a play whose module leaves a client running (the cases of a stop that fails) ran
        into its deadline on the Linux VM: the execution form ends with its program, as an untraced call does, and still judges what the program read."""
        leaver = (
            "import subprocess, sys\n"
            "quiet = subprocess.DEVNULL\n"
            "child = subprocess.Popen([sys.executable, '-I', '-c', sys.argv[2]], stdin=quiet, stdout=quiet, stderr=quiet, start_new_session=True)\n"
            "open('own_ids', 'a').write(f'{child.pid}\\n')\n"
            "print(len(open(sys.argv[1], 'rb').read()))\n"
        )
        with tempfile.TemporaryDirectory() as checkout, tempfile.TemporaryDirectory() as tree:
            planted, inside, release, ids = Path(checkout) / "planted.yml", Path(tree) / "inside.txt", Path(tree) / "release", Path(tree) / "own_ids"
            planted.write_text("planted\n")
            inside.write_text("inside\n")
            waiter = own_process.wait_for_release_python(release)

            def leave(read: Path) -> str:
                arguments = ["-I", "-c", leaver, str(read), waiter]
                return run_tool(sys.executable, arguments, cwd=Path(tree), env={}, timeout=20, places=(Path(tree),), checkouts=(Path(checkout),)).stdout.strip()

            try:
                size = leave(inside)
                alive = not own_process.gone_within(ids, 0)
                with self.assertRaisesRegex(ReadOutside, re.escape(str(planted.resolve()))):
                    leave(planted)
            finally:
                release.touch()
            self.assertEqual(
                ("7", True, True), (size, alive, own_process.gone_within(ids, 10)), "the output, the child alive at the call's end and gone on its release"
            )

    def test_a_call_that_is_stopped_at_its_time_limit_leaves_no_tracer_and_only_a_child_with_a_session_of_its_own_keeps_its_tracer(self) -> None:
        """The tracer runs detached (``-DDD``), so the stop of the call never signals it: it ends when the last process that it traces has ended. An
        ordinary child ends with its program here, by the end of its input. A child in a session of its own outlives an untraced call too, and its tracer
        lives as long as it does. The program names its tracer itself (``TracerPid``), and the tracer's command line holds the call's own trace path."""
        program = (
            "import os, pathlib, re, subprocess, sys, time\n"
            "own = sys.argv[2] == 'own session'\n"
            "child = subprocess.Popen([sys.executable, '-I', '-c', sys.argv[1]], stdin=subprocess.PIPE, start_new_session=own)\n"
            "tracer = re.search(r'TracerPid:\\s+(\\d+)', pathlib.Path('/proc/self/status').read_text())[1]\n"
            "words = pathlib.Path(f'/proc/{tracer}/cmdline').read_text().split(chr(0))\n"
            "pathlib.Path('traced').write_text(str(os.path.join(os.path.dirname(os.environ['TMPDIR']), 'trace') in words))\n"
            "for name, number in (('tracer', tracer), ('child', child.pid), ('program', os.getpid())):\n"
            "    pathlib.Path(name).write_text(f'{number}\\n')\n"
            "time.sleep(60)\n"
        )
        for session in ("the program's session", "own session"):
            with self.subTest(session), tempfile.TemporaryDirectory() as scratch:
                tree = Path(scratch)
                ends_with_its_program = "import sys\nsys.stdin.read()\n"
                child = own_process.wait_for_release_python(tree / "release") if session == "own session" else ends_with_its_program
                try:
                    with self.assertRaises(TimeoutExpired):
                        run_tool(sys.executable, ["-I", "-c", program, child, session], cwd=tree, env={}, timeout=5, places=(tree,))
                    self.assertEqual("True", (tree / "traced").read_text(), "the process that the test watches is the call's own tracer")
                    self.assertTrue(own_process.gone_within(tree / "program", 10), "the program is gone")
                    if session == "own session":
                        left = [name for name in ("child", "tracer") if not own_process.gone_within(tree / name, 1)]
                        self.assertEqual(["child", "tracer"], left, "the stated limit: this child outlives the call, and its tracer with it")
                finally:
                    (tree / "release").touch()
                for name in ("child", "tracer"):
                    self.assertTrue(own_process.gone_within(tree / name, 10), f"the {name} is gone")

    def test_a_strace_that_does_not_know_an_option_of_the_traced_run_is_not_a_working_tracer(self) -> None:
        """The check that strace works runs it with the options of the traced run, so an older strace leaves the tools untraced with the skip line
        instead of failing every call."""
        with tempfile.TemporaryDirectory() as scratch:
            for refused, works in (("--seccomp-bpf", False), ("-DDD", False), ("--no-such-option", True)):
                fake = Path(scratch) / "strace"
                fake.write_text(f'#!/bin/sh\nfor argument; do [ "$argument" = {refused} ] && exit 1; done\nexit 0\n')
                fake.chmod(0o700)
                with self.subTest(refused=refused), mock.patch.dict(os.environ, {"PATH": scratch}):
                    self.assertEqual(str(fake) if works else None, read_audit.working_tracer())

    def test_a_playbook_run_refuses_a_variables_file_of_a_checkout_and_runs_the_staged_one_with_a_system_program_and_a_scratch_file_it_did_not_name(
        self,
    ) -> None:
        """A slow test's play really runs its modules, so its audit is the execution form: the programs that a module starts and the test's own scratch
        files are not judged, and a file of the checkout that stands in place of the staged one stops the run, in this checkout and in a scratch
        repository whose staged files the helpers read."""
        play = (
            "- hosts: localhost\n  connection: local\n  gather_facts: false\n  vars_files: [{variables}]\n  tasks:\n    - ansible.builtin.command: {command}\n"
        )
        with tempfile.TemporaryDirectory() as scratch, tempfile.TemporaryDirectory() as other:
            folder, counted = Path(scratch), Path(other) / "counted.txt"
            counted.write_text("one\ntwo\n")
            playbook = folder / "check.yml"

            def run(variables: Path) -> str:
                playbook.write_text(play.format(variables=variables, command=f"awk 'END {{ print NR }}' {counted}"))
                result = ansible_support.run_playbook(folder, playbook, ["-v", "-i", "localhost,"])
                return f"{result.returncode} {result.stdout}"

            def only(refused: Path) -> str:
                return rf"file\(s\) of the checkout[^:]*: {re.escape(str(refused))}(, {re.escape(str(refused))})*$"

            self.assertRegex(run(ansible_support.staged_ansible() / "group_vars" / "all.yml"), r'(?s)^0 .*"stdout": "2"')
            with self.assertRaisesRegex(ReadOutside, only(GROUP_VARIABLES.resolve())):
                run(GROUP_VARIABLES)
            with tempfile.TemporaryDirectory() as base, ansible_support.staged_repository(Path(base).resolve()) as ansible:
                self.assertRegex(run(ansible_support.staged_ansible() / "group_vars" / "all.yml"), r'(?s)^0 .*"stdout": "2"')
                with self.assertRaisesRegex(ReadOutside, only(ansible / "group_vars" / "all.yml")):
                    run(ansible / "group_vars" / "all.yml")

    def test_a_checker_call_of_ansible_refuses_a_task_file_of_the_checkout_and_a_scratch_file_that_the_call_did_not_name(self) -> None:
        """A checker reads the staged files and runs nothing, so its audit keeps the exact lists: a file outside them stops the call, wherever it is."""
        tasks = Path("ansible") / "roles" / "docker" / "tasks" / "verify_log_rotation.yml"
        staged = ansible_support.staged_ansible().parent / tasks
        with tempfile.TemporaryDirectory() as scratch, tempfile.TemporaryDirectory() as other:
            folder, copied = Path(scratch), Path(other).resolve() / "copied.yml"
            copied.write_bytes(staged.read_bytes())
            playbook = folder / "check.yml"

            def check(imported: Path) -> int:
                playbook.write_text(
                    f"- hosts: localhost\n  connection: local\n  gather_facts: false\n  tasks:\n    - ansible.builtin.import_tasks: {imported}\n"
                )
                arguments = ["--syntax-check", "-i", "localhost,", str(playbook)]
                environment = ansible_support.environment(folder)
                return ansible_support.ansible_command("ansible-playbook", arguments, cwd=folder, env=environment, timeout=120, places=(folder,)).returncode

            self.assertEqual(0, check(staged), "the staged task file is read")
            for label, imported in (("checkout", (TESTS.parent / tasks).resolve()), ("scratch", copied)):
                with self.subTest(label), self.assertRaisesRegex(ReadOutside, re.escape(str(imported))):
                    check(imported)


Tables = dict[str, tuple[dict[str, str], dict[str, list[ast.expr]]]]
Where = Callable[[ast.expr], tuple[dict[str, str], dict[str, list[ast.expr]]]]
UNKNOWN = ast.Name(id="<unknown>", ctx=ast.Load())


def scope_name(scope: str, name: str) -> str:
    return name if scope == "<module>" else f"{scope}.{name}"


def scope_tables(node: ast.AST, scope: str = "<module>", tables: Tables | None = None, outer: dict[int, str] | None = None) -> Tables:
    """For each function or class of the module by its dotted name (``<module>`` at the top, as ``scoped_calls`` names them): each name that an
    absolute import there binds, with the module path it stands for (``import subprocess as sp`` gives ``sp`` as ``subprocess``; ``from
    scripts.process import run_command as start`` gives ``start`` as ``scripts.process.run_command``), and each value that it assigns to a plain name.
    Any other binding of a name there (``+=``, a loop, ``with ... as``, ``:=``, ``del`` or a ``match`` capture) adds a value that is never literal
    (``UNKNOWN``), so the name no longer stands for its assigned value. A part of a function or class that Python evaluates around it
    (``outer_parts``) binds in the scope around it."""
    tables = {} if tables is None else tables
    outer = {} if outer is None else outer
    imported, bound = tables.setdefault(scope, ({}, {}))
    for child in ast.iter_child_nodes(node):
        if outer.get(id(child), scope) != scope:
            scope_tables(child, outer[id(child)], tables, outer)
            continue
        if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            outer |= {id(part): scope for part in outer_parts(child)}
            scope_tables(child, scope_name(scope, child.name), tables, outer)
            continue
        if isinstance(child, ast.Import):
            imported |= {alias.asname or alias.name.split(".")[0]: alias.name if alias.asname else alias.name.split(".")[0] for alias in child.names}
        elif isinstance(child, ast.ImportFrom) and child.module and not child.level:
            imported |= {alias.asname or alias.name: f"{child.module}.{alias.name}" for alias in child.names}
        pairs = [(target, child.value) for target in child.targets] if isinstance(child, ast.Assign) else []
        pairs += [(child.target, child.value)] if isinstance(child, ast.AnnAssign) and child.value is not None else []
        for target, value in pairs:
            if isinstance(target, ast.Name):
                bound.setdefault(target.id, []).append(value)
        simple = isinstance(node, ast.Assign) and child in node.targets or isinstance(node, ast.AnnAssign) and node.value is not None and child is node.target
        if isinstance(child, ast.Name) and isinstance(child.ctx, ast.Store | ast.Del) and not simple:
            bound.setdefault(child.id, []).append(UNKNOWN)
        captured = child.name if isinstance(child, ast.MatchAs | ast.MatchStar) else child.rest if isinstance(child, ast.MatchMapping) else None
        if captured:
            bound.setdefault(captured, []).append(UNKNOWN)
        scope_tables(child, scope, tables)
    return tables


def class_scopes(node: ast.AST, scope: str = "<module>") -> set[str]:
    """The dotted name of each class under ``node``, as ``scope_tables`` names its scope."""
    found: set[str] = set()
    for child in ast.iter_child_nodes(node):
        inner = scope_name(scope, child.name) if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef) else scope
        found |= {inner} if isinstance(child, ast.ClassDef) else set()
        found |= class_scopes(child, inner)
    return found


def names_in(tables: Tables, scope: str, classes: frozenset[str] | set[str] = frozenset()) -> tuple[dict[str, str], dict[str, list[ast.expr]]]:
    """The imported and assigned names that a call in ``scope`` meets: the module's, then each enclosing function's, the innermost binding of a name
    winning, as Python resolves a name; never a binding of another function, and a class body's (of ``classes``) only in the class body itself."""
    parts = [] if scope == "<module>" else scope.split(".")
    imported: dict[str, str] = {}
    bound: dict[str, list[ast.expr]] = {}
    levels = [".".join(parts[: index + 1]) for index in range(len(parts))]
    for level in ["<module>", *(level for level in levels if level not in classes or level == scope)]:
        names, values = tables.get(level, ({}, {}))
        for name in {*names, *values}:
            imported.pop(name, None)
            bound.pop(name, None)
        imported |= names
        bound |= values
    return imported, bound


def called_name(expression: ast.expr, imported: dict[str, str], bound: dict[str, list[ast.expr]], depth: int = 0, where: Where | None = None) -> str | None:
    """The dotted name that a call's function stands for: an imported name by its module path, a plain name that the module binds once by that
    value's name, read with the names of the scope that assigned it (``where``, as Python reads it when the assignment runs), an attribute by its
    object's name; None for any other function."""
    match expression:
        case ast.Name(id=name) if name in imported:
            return imported[name]
        case ast.Name(id=name) if len(bound.get(name, [])) == 1 and depth < 8:
            value = bound[name][0]
            names = where(value) if where else (imported, bound)
            return called_name(value, *names, depth + 1, where)
        case ast.Name(id=name):
            return name
        case ast.Attribute(value=value, attr=attr):
            base = called_name(value, imported, bound, depth + 1, where)
            return f"{base}.{attr}" if base else None
    return None


def sequence(expression: ast.expr, bound: dict[str, list[ast.expr]]) -> bool:
    """Whether ``expression`` is an argument list: a list or tuple, or a plain name that the module binds only to lists or tuples."""
    if isinstance(expression, ast.List | ast.Tuple):
        return True
    values = bound.get(expression.id, []) if isinstance(expression, ast.Name) else []
    return bool(values) and all(isinstance(value, ast.List | ast.Tuple) for value in values)


def joined(parts: list[ast.expr], bound: dict[str, list[ast.expr]], depth: int) -> set[str] | None:
    """The texts of ``parts`` put end to end, each part by every name it can be (``program_names``). When a part is not literal, only the literal
    parts after the last such part count, and only when they hold a path separator (a folder that is not literal before a literal program name);
    otherwise None."""
    names = [program_names(part, bound, depth + 1) for part in parts]
    unknown = [index for index, found in enumerate(names) if found is None]
    texts = {""}
    for found in names[unknown[-1] + 1 :] if unknown else names:
        texts = {text + name for text in texts for name in found or ()}
        if len(texts) > 64:
            return None
    return None if unknown and not all("/" in text for text in texts) else texts


def program_names(expression: ast.expr | None, bound: dict[str, list[ast.expr]], depth: int = 0) -> set[str] | None:
    """The names that a launcher's program can be, from the literal text of ``expression``: a string, an f-string or a sum of strings put together
    (``joined``), the first item of an argument list (also of a sum of lists), the last part of a path (``str(ROOT / "bin" / "python")``),
    ``sys.executable``, both branches of a condition, and a plain name or its first item through every value the module binds to it. None when a
    part is not literal: such a call is refused."""
    if expression is None or depth > 8:
        return None
    match expression:
        case ast.Constant(value=str(text)):
            return {text}
        case ast.JoinedStr(values=values):
            return joined(values, bound, depth)
        case ast.FormattedValue(value=value):
            return program_names(value, bound, depth + 1)
        case ast.List(elts=[first, *_]) | ast.Tuple(elts=[first, *_]) | ast.Starred(value=first) | ast.Subscript(value=first, slice=ast.Constant(value=0)):
            return program_names(first, bound, depth + 1)
        case ast.Attribute(value=ast.Name(id="sys"), attr="executable"):
            return {"python"}
        case ast.BinOp(op=ast.Add(), left=left, right=right) if sequence(left, bound):
            empty = isinstance(left, ast.List | ast.Tuple) and not left.elts
            return program_names(right if empty else left, bound, depth + 1)
        case ast.BinOp(op=ast.Add(), left=left, right=right):
            return joined([left, right], bound, depth)
        case ast.Call(func=ast.Name(id="str" | "Path"), args=[first]) | ast.BinOp(op=ast.Div(), right=first):
            return program_names(first, bound, depth + 1)
        case ast.IfExp(body=body, orelse=orelse):
            names = [program_names(branch, bound, depth + 1) for branch in (body, orelse)]
            return None if None in names else {name for branch in names for name in branch or ()}
        case ast.Name(id=name) if name in bound:
            resolved = [program_names(value, bound, depth + 1) for value in bound[name]]
            return None if None in resolved else {found for value in resolved for found in value or ()}
    return None


def scoped_calls(node: ast.AST, scope: str = "<module>", outer: dict[int, str] | None = None) -> list[tuple[str, ast.Call]]:
    """Each call under ``node`` with the dotted name of the function or class that holds it (``<module>`` at the top); a call in a part that Python
    evaluates around a function or class (``outer_parts``) is held by the scope around it."""
    outer = {} if outer is None else outer
    found: list[tuple[str, ast.Call]] = []
    for child in ast.iter_child_nodes(node):
        here = outer.get(id(child), scope)
        if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            outer |= {id(part): here for part in outer_parts(child)}
            found += scoped_calls(child, scope_name(here, child.name), outer)
            continue
        if isinstance(child, ast.Call):
            found.append((here, child))
        found += scoped_calls(child, here, outer)
    return found


def launches(source: str) -> list[tuple[int, str | None]]:
    """Each launcher call of ``source`` that starts an Ansible program, or Docker with Compose, instead of ``run_tool`` (as its line and None), and each
    whose program is not literal (as its line and its key, ``<scope>: <function>(<program>)``, which ``NOT_LITERAL`` names). A launcher is the
    project's ``run_command`` (by any import of it, or by its plain name unless the module defines its own), a ``subprocess`` or ``os`` launcher or
    ``asyncio``'s, by any import or alias. The program is the first argument or the keyword that names it, and an ``executable`` keyword too."""
    tree = ast.parse(source)
    tables = scope_tables(tree)
    classes = class_scopes(tree)
    assigned = {id(value): level for level, (_, values) in tables.items() for each in values.values() for value in each}

    def where(value: ast.expr) -> tuple[dict[str, str], dict[str, list[ast.expr]]]:
        return names_in(tables, assigned.get(id(value), "<module>"), classes)

    local_runner = any(isinstance(node, ast.FunctionDef) and node.name == "run_command" for node in tree.body)
    found: list[tuple[int, str | None]] = []
    for scope, node in scoped_calls(tree):
        imported, bound = names_in(tables, scope, classes)
        name = called_name(node.func, imported, bound, where=where)
        if name not in LAUNCHERS and not (name == "run_command" and not local_runner):
            continue
        program = node.args[0] if node.args else next((keyword.value for keyword in node.keywords if keyword.arg in PROGRAM_KEYWORDS), None)
        programs = [program, *(keyword.value for keyword in node.keywords if keyword.arg == "executable")]
        names: set[str] = set()
        for expression in programs:
            if (found_names := program_names(expression, bound)) is None:
                key = None if expression is None else f"{scope}: {ast.unparse(node.func)}({ast.unparse(expression)})"
                found.append((node.lineno, key or f"{scope}: {ast.unparse(node.func)}()"))
            else:
                names |= found_names
        rest = " ".join(ast.unparse(argument) for argument in [*node.args, *(keyword.value for keyword in node.keywords)])
        text = f"{' '.join(names)} {rest} {' '.join(ast.unparse(value) for name in bound for value in bound[name] if name in rest)}"
        if any(re.search("ansible", name, re.IGNORECASE) for name in names) or (
            any(re.search("docker", name, re.IGNORECASE) for name in names) and "compose" in text
        ):
            found.append((node.lineno, None))
    return found


def line_of_text(text: str, needle: str) -> int:
    return text[: text.index(needle)].count("\n") + 1


def direct_launches(source: str, exempt: frozenset[str] = frozenset()) -> list[int]:
    """The line of each launcher call of ``source`` that starts Ansible or Compose, or whose program is not literal and whose key is not one of the
    ``exempt`` calls (``launches``) or is the key of more than one call, so an exception holds one exact call."""
    found = launches(source)
    keys = [key for _, key in found]
    return sorted({line for line, key in found if key is None or key not in exempt or keys.count(key) != 1})


def stale_exceptions(source: str, exempt: frozenset[str]) -> list[str]:
    """Each of the ``exempt`` call keys that matches no call of ``source`` whose program is not literal, or more than one."""
    keys = [key for _, key in launches(source) if key is not None]
    return sorted(entry for entry in exempt if keys.count(entry) != 1)


def launch_findings(base: Path, not_literal: dict[str, dict[str, str]]) -> list[str]:
    """Each launcher call of the fast and slow tests of the repository ``base`` that ``direct_launches`` finds, as ``file:line``, and each
    ``not_literal`` entry that is stale (``stale_exceptions``) or names a file that neither tree holds: first in the work tree, then in the extracted
    index (``staged_tree``) for each file whose staged text differs, marked ``(staged)``, because the commit takes the index."""
    found: list[str] = []
    staged = staged_tree(base)
    for root, mark in ((base, ""), (staged, " (staged)")):
        for path in sorted(path for folder in ("fast", "slow") for path in (root / "tests" / folder).rglob("*.py") if path.name != "read_audit.py"):
            name, text = str(path.relative_to(root)), path.read_text()
            if mark and (base / name).is_file() and (base / name).read_text() == text:
                continue
            exempt = frozenset(not_literal.get(name, {}))
            found += [f"{name}:{line}{mark}" for line in direct_launches(text, exempt)]
            found += [f"{name}: {entry}{mark}, a NOT_LITERAL entry that matches no call or more than one" for entry in stale_exceptions(text, exempt)]
    found += [f"{name}: a NOT_LITERAL file that neither tree holds" for name in not_literal if not (base / name).is_file() and not (staged / name).is_file()]
    return found


class LaunchTest(unittest.TestCase):
    def test_every_ansible_or_compose_call_of_the_fast_and_slow_tests_runs_through_the_read_audit(self) -> None:
        """The fast and slow tests run Ansible and Compose only on the extracted snapshot, so each such call goes through ``run_tool``, and each call
        whose program is not literal is named in ``NOT_LITERAL`` by its exact key, in the work tree and in the index; the runners under ``tests/e2e``
        drive a deployed stack and are not read here."""
        self.assertEqual(
            [], launch_findings(TESTS.parent, NOT_LITERAL), "an Ansible or Compose call that does not go through run_tool, or a program that is not literal"
        )

    def test_a_planted_direct_call_of_ansible_or_compose_is_found_and_a_call_through_the_audit_is_not(self) -> None:
        planted = (
            "run_command(str(PROGRAMS / 'ansible-playbook'), ['x'], timeout=1)\n"
            "subprocess.run(['docker', 'compose', 'config'])\n"
            "run_command('docker', ['compose', 'config'], timeout=1)\n"
            "run_tool(str(PROGRAMS / 'ansible'), ['x'], cwd=c, env={}, timeout=1, places=())\n"
            "run_command('docker', ['ps'], timeout=1)\n"
        )
        self.assertEqual([1, 2, 3], direct_launches(planted))

    def test_a_keyword_program_a_bound_argument_list_and_a_program_that_is_not_a_literal_are_found(self) -> None:
        planted = (
            "run_command(program='ansible-playbook', arguments=['x'], timeout=1)\n"
            "command = ['docker', 'compose', 'config']\n"
            "subprocess.run(command)\n"
            "def start(program):\n"
            "    run_command(program, ['x'], timeout=1)\n"
            "subprocess.Popen(planned())\n"
            "subprocess.run(args=['ansible', 'all'])\n"
            "run_command(sys.executable, ['-c', 'pass'], timeout=1)\n"
            "run_command(str(ROOT / '.venv' / 'bin' / 'python'), ['-c', 'pass'], timeout=1)\n"
            "run_command('docker', ['ps'], timeout=1)\n"
            "self.call(planned())\n"
        )
        self.assertEqual([1, 3, 5, 6, 7], direct_launches(planted))

    def test_an_alias_is_resolved_where_it_was_assigned_a_class_body_is_not_seen_by_its_methods_and_a_match_capture_rebinds(self) -> None:
        """The reviewer's forms, as Python resolves names: a module alias of ``run_command`` called in a function that binds the alias's source name to
        something else, a method's call of the module's ``run_command`` alias that a class body binds to something else, and a program that a
        ``match`` capture binds again (not literal)."""
        module_alias = (
            "from scripts.process import run_command as execute\n"
            "start = execute\n"
            "def inventory():\n"
            "    execute = str\n"
            "    return start('ansible-inventory', ['--list'], timeout=1)\n"
        )
        class_body = (
            "from scripts.process import run_command as execute\n"
            "class Inventory:\n"
            "    from time import perf_counter as execute\n"
            "    def show(self):\n"
            "        return execute('ansible-inventory', ['--list'], timeout=1)\n"
        )
        captured = (
            "import subprocess\n"
            "def check(selected):\n"
            "    program = 'python'\n"
            "    match selected:\n"
            "        case {'program': program}:\n"
            "            pass\n"
            "    return subprocess.run([program])\n"
        )
        self.assertEqual([5], direct_launches(module_alias))
        self.assertEqual([5], direct_launches(class_body))
        self.assertEqual([7], direct_launches(captured))

    def test_a_method_s_defaults_decorators_and_a_nested_class_s_bases_meet_the_class_body_s_names_where_python_evaluates_them(self) -> None:
        """The reviewer's form: a class body binds ``start`` to ``run_command`` and a method's default argument calls it with Ansible; Python evaluates
        a default, a decorator, an annotation and a class's bases and keywords in the scope around the function or class, the class body here, so on
        the code before the fix the scanner missed the call. The method's own body still never meets the class body's names."""
        forms = {
            "a default": "    def show(self, answer=start('ansible-inventory', ['--list'], timeout=1)):\n        return answer\n",
            "a keyword-only default": "    def show(self, *, answer=start('ansible-inventory', ['--list'], timeout=1)):\n        return answer\n",
            "a decorator": "    @start('ansible-inventory', ['--list'], timeout=1)\n    def show(self):\n        return None\n",
            "an annotation": "    def show(self, answer: start('ansible-inventory', ['--list'], timeout=1)):\n        return answer\n",
            "a nested class's base": "    class Show(start('ansible-inventory', ['--list'], timeout=1)):\n        pass\n",
            "a lambda's default": "    show = lambda self, answer=start('ansible-inventory', ['--list'], timeout=1): answer\n",
        }
        for form, member in forms.items():
            with self.subTest(form=form):
                source = f"from scripts.process import run_command\nclass Inventory:\n    start = run_command\n{member}"
                self.assertEqual([line_of_text(source, "ansible-inventory")], direct_launches(source))
        body = (
            "from scripts.process import run_command\nclass Inventory:\n    start = run_command\n"
            "    def show(self):\n        return start('ansible-inventory')\n"
        )
        self.assertEqual([], direct_launches(body), "a method's body met the class body's name")

    def test_a_launcher_alias_or_variable_is_judged_in_its_own_function_and_never_by_another_function_s_binding_of_the_name(self) -> None:
        """The reviewer's form: one function imports ``run_command`` as ``start`` and calls it with Ansible, and another imports ``perf_counter`` as
        ``start``; the same with a name that each function assigns. Each call is judged by the binding of its own function, and a name that the
        function binds again by ``+=`` or a loop stands for no literal program."""
        imported = (
            "def inventory():\n"
            "    from scripts.process import run_command as start\n"
            "    return start('ansible-inventory', ['--list'], timeout=1)\n"
            "def clock():\n"
            "    from time import perf_counter as start\n"
            "    return start()\n"
        )
        assigned = (
            "from scripts.process import run_command\n"
            "def inventory():\n"
            "    start = run_command\n"
            "    return start('ansible-playbook', ['x'], timeout=1)\n"
            "def clock():\n"
            "    start = print\n"
            "    return start('x')\n"
        )
        self.assertEqual([3], direct_launches(imported))
        self.assertEqual([4], direct_launches(assigned))
        self.assertEqual([], direct_launches(imported.replace("run_command as start", "run_tool as start")))
        changed = (
            "import subprocess\n"
            "def grown():\n"
            "    program = 'ans'\n"
            "    program += 'ible-playbook'\n"
            "    return subprocess.run([program])\n"
            "def looped():\n"
            "    program = 'python'\n"
            "    for program in ('ansible-playbook',):\n"
            "        pass\n"
            "    return subprocess.run([program])\n"
        )
        self.assertEqual([5, 10], direct_launches(changed), "a name that the function binds again by += or a loop is not literal")

    def test_a_qualified_or_imported_launcher_a_concatenated_program_and_an_executable_override_are_found(self) -> None:
        planted = (
            "import scripts.process\n"
            "import subprocess as sp\n"
            "from scripts import process\n"
            "from scripts.process import run_command as start\n"
            "from subprocess import run as launch\n"
            "scripts.process.run_command('ansible-playbook', ['x'], timeout=1)\n"
            "process.run_command('ansible', ['x'], timeout=1)\n"
            "start('ansible-inventory', ['x'], timeout=1)\n"
            "launch(['docker', 'compose', 'config'])\n"
            "sp.run(['docker', 'compose', 'config'])\n"
            "run_command('ansi' + 'ble-playbook', ['x'], timeout=1)\n"
            "run_command(f\"{'ansi'}ble\", ['x'], timeout=1)\n"
            "subprocess.run(['python', '-c', 'pass'], executable='/usr/bin/ansible-playbook')\n"
            "subprocess.run(['ansi' + 'ble'] + ['x'])\n"
            "spawn = sp.Popen\n"
            "spawn(['ansible', 'all'])\n"
            "start('docker', ['ps'], timeout=1)\n"
            "run_command(str(ROOT) + '/bin/python', ['-c', 'pass'], timeout=1)\n"
            "subprocess.run(['python'], executable=sys.executable)\n"
            "run_command(prefix + 'ble', ['x'], timeout=1)\n"
        )
        self.assertEqual([6, 7, 8, 9, 10, 11, 12, 13, 14, 16, 20], direct_launches(planted))

    def test_a_not_literal_exception_holds_only_its_own_call_and_one_that_matches_no_call_or_two_is_stale_even_when_its_expression_is_elsewhere(self) -> None:
        planted = (
            "def first(program):\n"
            "    run_command(program, ['x'], timeout=1)\n"
            "def second(program):\n"
            "    run_command(program, ['x'], timeout=1)\n"
            "class Runner:\n"
            "    def go(self, program):\n"
            "        subprocess.run([program])\n"
            "def both(program):\n"
            "    run_command(program, ['x'], timeout=1)\n"
            "    run_command(program, ['y'], timeout=1)\n"
        )
        exempt = frozenset({"first: run_command(program)", "Runner.go: subprocess.run([program])", "both: run_command(program)"})
        self.assertEqual([4, 9, 10], direct_launches(planted, exempt))
        self.assertEqual(["both: run_command(program)", "third: run_command(program)"], stale_exceptions(planted, exempt | {"third: run_command(program)"}))

    def test_a_call_that_only_the_staged_index_holds_is_found_by_its_place(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            base = Path(scratch).resolve()
            git_in(base, "init", "--quiet")
            module = base / "tests" / "fast" / "test_planted.py"
            module.parent.mkdir(parents=True)
            module.write_text("run_command('ansible-playbook', ['x'], timeout=1)\n")
            git_in(base, "add", "--", "tests/fast/test_planted.py")
            module.write_text("run_tool('ansible-playbook', ['x'], cwd=c, env={}, timeout=1, places=())\n")
            self.assertEqual(["tests/fast/test_planted.py:1 (staged)"], launch_findings(base, {}))
            module.write_text("run_command('docker', ['compose', 'up'], timeout=1)\n")
            self.assertEqual(["tests/fast/test_planted.py:1", "tests/fast/test_planted.py:1 (staged)"], launch_findings(base, {}))


if __name__ == "__main__":
    unittest.main()

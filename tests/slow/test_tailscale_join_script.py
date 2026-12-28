"""The join script puts a tagged auth key in a mode 0400 file for ``tailscale up``, joins and removes the file, and says one word.

The client, apt, curl and install are stand-in programs on a PATH of their own: they record their arguments, and the client's stand-in also records the file
that ``--auth-key=file:`` names (its content and its mode) while it runs. The key is a synthetic marker in the form of the check, and each case looks for it in
every output.
"""

from __future__ import annotations

import contextlib
import os
import pty
import select
import shlex
import shutil
import signal
import sys
import tempfile
import termios
import threading
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest import mock

from scripts import process
from scripts.infra import external_intake, tailscale_key
from scripts.process import Deadline, run_command
from scripts.project_config import ROOT
from tests.fast.filesystem_decoder import filesystem_decoder

SCRIPT = ROOT / "scripts" / "infra" / "tailscale_join.sh"
KEY = "tskey-auth-" + "MarkerKeyThatMustNotLeak01-abcdefghijklmnopqrstuvwxyz0123"
NAME = "platform-dev"
TAG = "tag:surgical-host"
VERSION = "1.104.7"
MARKER_TEXT = "tailscale_join key folder v1"
# The line that the join mode prints once it runs as root in a clean shell and before it reads the key.
READY = "ready_for_key\n"
TAILSCALE = """#!/bin/bash
printf '%s\\n' "tailscale $*" >> "$STAND_IN_LOG"
env > "$STAND_IN_ENV.tailscale"
case "$1" in
  version)
    if [ -n "${STAND_IN_VERSION_BYTES:-}" ]; then
      printf "$STAND_IN_VERSION_BYTES"
    else
      printf '%s\\n' "$STAND_IN_VERSION" 'go version go1.26'
    fi
    exit "${STAND_IN_VERSION_STATUS:-0}"
    ;;
  status)
    if [ -n "${STAND_IN_JOINED:-}" ] && [ -f "$STAND_IN_JOINED" ]; then
      printf '%s\\n' '{"BackendState": "Running", "Self": {"HostName": "platform-dev", "Tags": ["tag:surgical-host"]}}'
    else
      printf '%s\\n' '{"BackendState": "NeedsLogin"}'
    fi
    exit "${STAND_IN_STATUS_EXIT:-0}"
    ;;
  up)
    shift
    for argument in "$@"; do
      case "$argument" in
        --auth-key=file:*)
          file=${argument#--auth-key=file:}
          cat "$file" > "$STAND_IN_SEEN"
          ls -l "$file" | cut -c1-10 > "$STAND_IN_MODE"
          ;;
      esac
    done
    [ -z "${STAND_IN_UP_SIGNAL:-}" ] || kill -s "$STAND_IN_UP_SIGNAL" "$PPID"
    [ -z "${STAND_IN_JOINED:-}" ] || [ "${STAND_IN_UP_STATUS:-0}" -ne 0 ] || : > "$STAND_IN_JOINED"
    exit "${STAND_IN_UP_STATUS:-0}"
    ;;
esac
"""
APT_GET = """#!/bin/bash
printf '%s\\n' "apt-get $*" >> "$STAND_IN_LOG"
env > "$STAND_IN_ENV.apt-get"
[ "${STAND_IN_APT_STATUS:-0}" -eq 0 ] || exit "$STAND_IN_APT_STATUS"
[ "$1" = install ] && cp "$STAND_IN_STAGE/tailscale" "$STAND_IN_BIN/tailscale"
exit 0
"""
# The effective user ID that the script reads: root unless a case names another one, or an exit status for an id that fails.
ID = """#!/bin/bash
[ -z "${STAND_IN_ID_EXIT:-}" ] || exit "$STAND_IN_ID_EXIT"
[ "$*" = -u ] || exit 64
printf '%s\\n' "${STAND_IN_UID-0}"
"""
LOGGER = """#!/bin/bash
printf '%s\\n' "$(basename "$0") $*" >> "$STAND_IN_LOG"
env > "$STAND_IN_ENV.$(basename "$0")"
"""

# Stand-ins for OpenSSH, the remote account and sudo. OpenSSH runs the account's login shell, and its startup files, before the command: with
# STAND_IN_OUTER_READS the startup reads a line of standard input for up to 3 seconds and traces it. Then the login shell runs the command, as sshd does.
SSH = """#!/bin/bash
if [ -n "${STAND_IN_OUTER_READS:-}" ]; then
  seen=''
  IFS= read -r -t 3 seen
  printf 'outer startup read: %s\\n' "$seen" >> "$STAND_IN_OUTER"
  printf '+ %s\\n' "$seen" >&2
fi
exec /bin/bash -c "${@: -1}"
"""
# sudo refuses the modes that STAND_IN_DENY names and runs the rest from its env on this computer, with the stand-in PATH and run folder; STAND_IN_ALTER
# names one mode whose output goes through ALTER (STAND_IN_HOW: cr, byte or utf8), one line at a time.
SUDO = """#!/bin/bash
while [ "$#" -gt 0 ] && [ "$1" != /usr/bin/env ]; do shift; done
mode=${@: -1}
case " ${STAND_IN_DENY:-} " in *" $mode "*) printf '%s\\n' 'sudo: a password is required' >&2; exit 1 ;; esac
run=()
for word in "$@"; do
  case $word in
    /run) run+=("$STAND_IN_RUN") ;;
    PATH=*)
      run+=("PATH=$STAND_IN_PATH" "STAND_IN_LOG=$STAND_IN_LOG" "STAND_IN_SEEN=$STAND_IN_SEEN" "STAND_IN_MODE=$STAND_IN_MODE")
      run+=("STAND_IN_VERSION=$STAND_IN_VERSION" "STAND_IN_ENV=$STAND_IN_ENV" "STAND_IN_JOINED=$STAND_IN_JOINED")
      ;;
    *) run+=("$word") ;;
  esac
done
if [ "$mode" = "${STAND_IN_ALTER:-}" ]; then
  "${run[@]}" | "$STAND_IN_PYTHON" -I -c "$STAND_IN_ALTER_PROGRAM" "$STAND_IN_HOW"
  exit "${PIPESTATUS[0]}"
fi
exec "${run[@]}"
"""

# The injector: a carriage return before each newline (cr), or a byte that is not UTF-8 in a new first field of a JSON line (byte). Python reads and writes
# bytes one line at a time and flushes each line, the same on every system (GNU sed -l takes a line length, BSD sed -l means line buffered).
ALTER = """import sys
how = sys.argv[1]
for line in iter(sys.stdin.buffer.readline, b""):
    if how == "cr":
        line = line.replace(b"\\n", b"\\r\\n")
    elif how == "byte" and line.startswith(b"{"):
        line = b'{"Note": "\\xff", ' + line[1:]
    elif how == "utf8" and line.startswith(b"{"):
        line = b'{"Note": "\\xc3\\xa9", ' + line[1:]
    sys.stdout.buffer.write(line)
    sys.stdout.buffer.flush()
"""


# This module's importable name, also when it runs as ``python -m`` (where ``__name__`` is ``__main__``).
MODULE = f"tests.slow.{Path(__file__).stem}"
# The machine's program folders. No case puts them on a PATH: a real Tailscale client there (a Linux host has /usr/bin/tailscale) would answer in place of
# the stand-in, or stand where a case needs no client.
MACHINE_FOLDERS = ("/usr/bin", "/bin")
# The folder that stands for the machine's program folders on every PATH of a case: the one of the current setup of the module, made by ``setUpModule``
# and taken out again by its cleanup.
TOOLS: list[Path] = []


def setUpModule() -> None:
    """Make one folder of links to every program of ``MACHINE_FOLDERS``, the first of each name as a PATH would find it, without any program whose name
    starts with tailscale. A run that leaves this module and comes back sets it up again, and its cases use the new folder."""
    folder = Path(tempfile.mkdtemp(prefix="tailscale_join_tools_"))
    TOOLS.append(folder)

    def release() -> None:
        TOOLS.remove(folder)
        shutil.rmtree(folder, True)

    unittest.addModuleCleanup(release)
    for machine in MACHINE_FOLDERS:
        for program in sorted(Path(machine).iterdir()):
            link = folder / program.name
            if not program.name.startswith("tailscale") and not os.path.lexists(link):
                link.symlink_to(program)


def counter_stub(name: str, failure: int, real: str, real_calls: int = 1) -> str:
    """The body of a stand-in that runs the real program ``real_calls`` times and then exits with ``failure`` on every later call."""
    count = f'"$STAND_IN_ENV.{name}"'
    return f'n=$(cat {count} 2>/dev/null || echo 0)\necho $((n + 1)) > {count}\n[ "$n" -ge {real_calls} ] && exit {failure}\nexec {real} "$@"\n'


class Case(unittest.TestCase):
    def setUp(self) -> None:
        self.folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.folder, True)
        self.bin = self.folder / "bin"
        # The machine's programs on every PATH of the case, without a client.
        (current,) = TOOLS
        self.system = str(current)
        self.stage = self.folder / "stage"
        self.run_root = self.folder / "run"
        for folder in (self.bin, self.stage, self.run_root):
            folder.mkdir()
        (self.stage / "tailscale").write_text(TAILSCALE)
        (self.stage / "tailscale").chmod(0o755)
        for name, text in (("apt-get", APT_GET), ("curl", LOGGER), ("install", LOGGER), ("id", ID)):
            (self.bin / name).write_text(text)
            (self.bin / name).chmod(0o755)
        self.log = self.folder / "calls.log"
        self.log.write_text("")

    def with_client(self, version: str = VERSION) -> None:
        shutil.copy(self.stage / "tailscale", self.bin / "tailscale")
        self.version = version

    version = VERSION

    def run_script(
        self,
        key: str = KEY,
        arguments: list[str] | None = None,
        *,
        up_status: int = 0,
        version_status: int = 0,
        apt_status: int = 0,
        raw: str | None = None,
        extra_env: dict[str, str] | None = None,
        cwd: Path | None = None,
    ) -> tuple[int, str, str]:
        """Run the script as the launcher does (its text is the argument of bash -c) and return the exit code, the standard output and the standard error."""
        given = arguments if arguments is not None else [NAME, TAG, VERSION, str(self.run_root), "join"]
        env = {
            "PATH": f"{self.bin}:{self.system}",
            "STAND_IN_LOG": str(self.log),
            "STAND_IN_SEEN": str(self.folder / "seen"),
            "STAND_IN_MODE": str(self.folder / "mode"),
            "STAND_IN_VERSION": self.version,
            "STAND_IN_VERSION_STATUS": str(version_status),
            "STAND_IN_UP_STATUS": str(up_status),
            "STAND_IN_APT_STATUS": str(apt_status),
            "STAND_IN_STAGE": str(self.stage),
            "STAND_IN_BIN": str(self.bin),
            "STAND_IN_ENV": str(self.folder / "env"),
            **(extra_env or {}),
        }
        result = run_command(
            "/bin/bash",
            ["-c", SCRIPT.read_text(), "tailscale_join", *given],
            input_text=raw if raw is not None else f"{key}\n",
            env=env,
            timeout=60,
            cwd=cwd,
            keep_newlines=True,
        )
        return result.returncode, result.stdout, result.stderr

    def run_as_launched(self, hostile: dict[str, str], key: str = KEY) -> tuple[int, str, str]:
        """Run the launcher's exact join command without its sudo, in an environment that holds ``hostile``: the stand-in PATH and the stand-ins' own
        variables take the place of the clean PATH, and the run folder takes the place of /run. Everything else is the launcher's."""
        words = shlex.split(tailscale_key.privileged(SCRIPT.read_text(), NAME))
        self.assertEqual(["sudo", "-n", "-u", "root"], words[:4])
        words = [str(self.run_root) if word == "/run" else word for word in words[4:]]
        stand_ins = {
            "STAND_IN_LOG": str(self.log),
            "STAND_IN_SEEN": str(self.folder / "seen"),
            "STAND_IN_MODE": str(self.folder / "mode"),
            "STAND_IN_VERSION": self.version,
            "STAND_IN_STAGE": str(self.stage),
            "STAND_IN_BIN": str(self.bin),
            "STAND_IN_ENV": str(self.folder / "env"),
        }
        if "-i" in words:
            path = words.index(next(word for word in words if word.startswith("PATH=")))
            words[path] = f"PATH={self.bin}:{self.system}"
            words[path:path] = [f"{name}={value}" for name, value in stand_ins.items()]
        env = {"PATH": f"{self.bin}:{self.system}", **stand_ins, **hostile}
        result = run_command(words[0], words[1:], input_text=f"{key}\n", env=env, timeout=60, cwd=self.folder)
        return result.returncode, result.stdout, result.stderr

    def stale_folder(self, marker: bool = True) -> Path:
        """A key folder of the script's own form, as a killed earlier run leaves it."""
        stale = self.run_root / "tailscale_join"
        stale.mkdir()
        stale.chmod(0o700)
        if marker:
            (stale / "joined_by").write_text(MARKER_TEXT + "\n")
            (stale / "joined_by").chmod(0o400)
        (stale / "auth_key").write_text("OldKeyMarkerFromAKilledRun")
        (stale / "auth_key").chmod(0o400)
        return stale

    def stand_in_rm(self, mode: str) -> None:
        """Put a stand-in rm first on the PATH that logs each call. ``keep`` removes nothing and exits 0; ``fail`` removes nothing and exits 1;
        ``gone_then_fail`` removes what exists and exits 1; ``third_call_fails`` removes on the first two calls and fails from the third; ``key_file_fails``
        removes every named file but auth_key and exits 1 when auth_key was named; ``key_file_kept`` does the same and exits 0."""
        if mode == "third_call_fails":
            body = counter_stub("rmcount", 29, "/bin/rm", real_calls=2)
        elif mode in ("key_file_fails", "key_file_kept"):
            failure = 1 if mode == "key_file_fails" else 0
            body = f's=0\nfor a in "$@"; do\n  case $a in -f | --) ;; */auth_key) s={failure} ;; *) /bin/rm -f -- "$a" || s=1 ;; esac\ndone\nexit $s\n'
        elif mode == "gone_then_fail":
            body = 'last="${@: -1}"\nif [ -e "$last" ]; then /bin/rm "$@"; exit 1; fi\nexec /bin/rm "$@"\n'
        else:
            body = f"exit {0 if mode == 'keep' else 1}\n"
        (self.bin / "rm").write_text(f'#!/bin/bash\nprintf \'%s\\n\' "rm $*" >> "$STAND_IN_LOG"\n{body}')
        (self.bin / "rm").chmod(0o755)

    def stand_in_find(self, body: str, *, run_folder_check: bool = False) -> None:
        """Put a stand-in find first on the PATH. It passes the check of the run folder itself (the one find with -type d) to the real find, so the
        stand-in reaches the key folder's checks, unless ``run_folder_check`` makes that check the stand-in's."""
        passes = "" if run_folder_check else 'case "$*" in *"-type d"*) exec /usr/bin/find "$@" ;; esac\n'
        (self.bin / "find").write_text("#!/bin/bash\n" + passes + body)
        (self.bin / "find").chmod(0o755)

    def environments(self) -> str:
        """Every environment that a stand-in program saw, as one text."""
        return "\n".join(path.read_text() for path in sorted(self.folder.glob("env.*")))

    def calls(self) -> list[str]:
        return self.log.read_text().splitlines()

    def assertNothingLeaked(self, *outputs: str) -> None:
        for text in (*outputs, self.log.read_text()):
            self.assertNotIn(KEY, text)
            self.assertNotIn("MarkerKeyThatMustNotLeak", text)
        self.assertEqual([], list(self.run_root.iterdir()), "the key file is removed")


class JoinTest(Case):
    def test_the_client_and_every_tool_see_only_the_folders_of_the_test_on_their_path(self) -> None:
        self.with_client()
        code, out, err = self.run_script()
        self.assertEqual((0, READY + "joined\n", ""), (code, out, err))
        seen = [line.partition("=")[2] for line in (self.folder / "env.tailscale").read_text().splitlines() if line.startswith("PATH=")]
        self.assertEqual(1, len(seen))
        allowed = {str(self.bin), *map(str, TOOLS)}
        self.assertEqual([], [entry for entry in seen[0].split(":") if entry not in allowed], "a folder of the machine, which can hold a real client")

    def test_an_installed_client_joins_with_the_key_file_with_the_tag_the_name_and_ssh_and_the_file_is_gone(self) -> None:
        self.with_client()
        code, out, err = self.run_script()
        self.assertEqual((0, READY + "joined\n", ""), (code, out, err))
        up = [line for line in self.calls() if line.startswith("tailscale up ")]
        self.assertEqual(1, len(up))
        self.assertRegex(
            up[0],
            r"^tailscale up --auth-key=file:\S+/tailscale_join/auth_key "
            r"--advertise-tags=tag:surgical-host --hostname=platform-dev --ssh --timeout=120s$",
        )
        self.assertEqual(KEY, (self.folder / "seen").read_text())
        self.assertEqual("-r--------", (self.folder / "mode").read_text().strip())
        self.assertEqual([], [line for line in self.calls() if not line.startswith("tailscale ")], "no install step ran")
        self.assertNothingLeaked(out, err)

    def test_a_missing_client_is_installed_at_the_pinned_version_first(self) -> None:
        self.version = VERSION
        code, out, err = self.run_script()
        self.assertEqual((0, READY + "joined\n", ""), (code, out, err))
        calls = self.calls()
        self.assertIn(f"apt-get install -y tailscale={VERSION}", calls)
        self.assertLess(calls.index(f"apt-get install -y tailscale={VERSION}"), calls.index("tailscale version"))
        self.assertLess(calls.index("tailscale version"), next(i for i, line in enumerate(calls) if line.startswith("tailscale up ")))
        self.assertNothingLeaked(out, err)

    def test_a_client_of_another_version_is_refused_before_anything_is_installed_or_joined(self) -> None:
        self.with_client("1.90.0")
        code, out, err = self.run_script()
        self.assertEqual((3, READY + "client_version\n", ""), (code, out, err))
        self.assertEqual([line for line in self.calls() if line.startswith("tailscale version")], self.calls())
        self.assertNothingLeaked(out, err)

    def test_a_failed_install_is_refused_by_a_word_and_nothing_joins(self) -> None:
        code, out, err = self.run_script(apt_status=100)
        self.assertEqual((3, READY + "install_failed\n", ""), (code, out, err))
        self.assertEqual([], [line for line in self.calls() if line.startswith("tailscale up")])
        self.assertNothingLeaked(out, err)

    def test_a_join_that_tailscale_refuses_is_refused_by_a_word_and_the_key_file_is_still_removed(self) -> None:
        self.with_client()
        code, out, err = self.run_script(up_status=1)
        self.assertEqual((3, READY + "join_failed\n", ""), (code, out, err))
        self.assertEqual(KEY, (self.folder / "seen").read_text(), "the client was given the key")
        self.assertNothingLeaked(out, err)


class KeyLifetimeTest(Case):
    """The key is in no inherited variable, no trace and no file once the script has ended, and success is said only when the file is gone."""

    def test_no_child_program_has_the_key_or_an_inherited_variable_of_the_same_name_in_its_environment(self) -> None:
        for client in (True, False):
            with self.subTest(client_installed=client):
                if client:
                    self.with_client()
                code, out, err = self.run_script(extra_env={"key": "InheritedKeyMarker", "extra": "InheritedExtraMarker"})
                self.assertEqual((0, READY + "joined\n", ""), (code, out, err))
                environments = self.environments()
                self.assertNotIn("MarkerKeyThatMustNotLeak", environments)
                self.assertNotIn("InheritedKeyMarker", environments)
                self.assertNotIn("InheritedExtraMarker", environments)
                self.assertNothingLeaked(out, err)

    def test_an_inherited_trace_setting_does_not_print_the_key(self) -> None:
        self.with_client()
        code, out, err = self.run_script(extra_env={"SHELLOPTS": "xtrace", "PS4": "+ "})
        self.assertEqual((0, READY + "joined\n"), (code, out))
        self.assertNothingLeaked(out, err)

    def test_an_inherited_allexport_does_not_export_the_key(self) -> None:
        bash_env = self.folder / "bash_env"
        bash_env.write_text("set -a\nset -x\n")
        for label, extra in {
            "SHELLOPTS": {"SHELLOPTS": "allexport"},
            "BASH_ENV": {"BASH_ENV": str(bash_env), "PS4": "+ "},
            "both": {"SHELLOPTS": "allexport", "BASH_ENV": str(bash_env), "PS4": "+ "},
        }.items():
            for client in (True, False):
                with self.subTest(label=label, client_installed=client):
                    if client:
                        self.with_client()
                    else:
                        (self.bin / "tailscale").unlink(missing_ok=True)
                    code, out, err = self.run_as_launched(extra)
                    self.assertEqual((0, READY + "joined\n"), (code, out))
                    self.assertNotIn("MarkerKeyThatMustNotLeak", self.environments())
                    self.assertNothingLeaked(out, err)
                    for leftover in self.folder.glob("env.*"):
                        leftover.unlink()

    def test_a_removal_that_does_nothing_or_fails_is_not_reported_as_a_join(self) -> None:
        for mode in ("keep", "fail"):
            with self.subTest(mode=mode):
                self.with_client()
                self.stand_in_rm(mode)
                code, out, err = self.run_script()
                self.assertEqual((3, READY + "cannot_remove\n"), (code, out))
                self.assertNotIn(KEY, out + err)
                (self.bin / "rm").unlink()
                shutil.rmtree(self.run_root)
                self.run_root.mkdir()

    def test_a_remover_that_deletes_the_folder_but_exits_with_an_error_is_cannot_remove_at_the_end_of_a_join(self) -> None:
        self.with_client()
        self.stand_in_rm("gone_then_fail")
        code, out, err = self.run_script()
        self.assertEqual((3, READY + "cannot_remove\n"), (code, out))
        self.assertEqual(1, len([line for line in self.calls() if line.startswith("tailscale up")]), "the join ran and the removal after it failed")
        self.assertFalse((self.run_root / "tailscale_join" / "auth_key").exists(), "the key file is gone, yet the run is not a success")
        self.assertNotIn(KEY, out + err)

    def test_a_remover_that_deletes_a_stale_folder_but_exits_with_an_error_stops_the_run_before_the_key_is_written(self) -> None:
        self.with_client()
        self.stale_folder()
        self.stand_in_rm("gone_then_fail")
        code, out, err = self.run_script()
        self.assertEqual((3, READY + "cannot_remove\n"), (code, out))
        self.assertEqual([], [line for line in self.calls() if line.startswith("tailscale up")])
        self.assertNotIn(KEY, out + err)

    def test_a_key_file_that_cannot_be_removed_keeps_its_marker_so_the_next_run_removes_the_folder_and_joins(self) -> None:
        self.with_client()
        for mode in ("key_file_fails", "key_file_kept"):
            with self.subTest(mode=mode):
                self.stand_in_rm(mode)
                code, out, err = self.run_script()
                self.assertEqual((3, READY + "cannot_remove\n"), (code, out))
                folder = self.run_root / "tailscale_join"
                self.assertEqual({"auth_key", "joined_by"}, {entry.name for entry in folder.iterdir()}, "the marker stays while the key file does")
                (self.bin / "rm").unlink()
                code, out, err = self.run_script()
                self.assertEqual((0, READY + "joined\n", ""), (code, out, err))
                self.assertNothingLeaked(out, err)

    def test_a_stale_key_file_of_a_killed_earlier_run_is_removed_before_the_new_one_is_written(self) -> None:
        self.with_client()
        self.stale_folder()
        code, out, err = self.run_script()
        self.assertEqual((0, READY + "joined\n", ""), (code, out, err))
        self.assertEqual(KEY, (self.folder / "seen").read_text())
        self.assertNothingLeaked(out, err)

    def test_a_stale_key_file_that_cannot_be_removed_stops_the_run_before_the_key_is_written_or_used(self) -> None:
        self.with_client()
        stale = self.stale_folder()
        self.stand_in_rm("keep")
        code, out, err = self.run_script()
        self.assertEqual((3, READY + "cannot_remove\n"), (code, out))
        self.assertEqual([], [line for line in self.calls() if line.startswith("tailscale up")])
        self.assertEqual("OldKeyMarkerFromAKilledRun", (stale / "auth_key").read_text())
        self.assertNotIn(KEY, out + err)

    def test_the_key_file_is_gone_when_tailscale_refuses_and_the_word_is_the_refusal(self) -> None:
        self.with_client()
        code, out, err = self.run_script(up_status=1)
        self.assertEqual((3, READY + "join_failed\n", ""), (code, out, err))
        self.assertEqual([], list(self.run_root.iterdir()))


class StopTest(Case):
    """A stop signal that reaches the script while tailscale up runs is recorded and refuses success, and the key folder is still removed."""

    def setUp(self) -> None:
        """A shell cannot trap a signal that was ignored when it started, and a detached or background test run ignores SIGHUP or SIGINT. A handler of this
        process goes back to the default in each program that it starts, so the script starts as it does on a machine, whatever started the tests."""
        super().setUp()
        for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            if signal.getsignal(number) is signal.SIG_IGN:
                signal.signal(number, lambda _number, _frame: None)
                self.addCleanup(signal.signal, number, signal.SIG_IGN)

    def test_a_stop_signal_during_the_join_is_never_reported_as_joined(self) -> None:
        self.with_client()
        for name in ("INT", "TERM", "HUP"):
            with self.subTest(signal=name):
                self.log.write_text("")
                code, out, err = self.run_script(extra_env={"STAND_IN_UP_SIGNAL": name})
                self.assertEqual((3, READY + "stopped\n", ""), (code, out, err))
                self.assertEqual(1, len([line for line in self.calls() if line.startswith("tailscale up")]))
                self.assertNothingLeaked(out, err)


class CleanShellTest(Case):
    """The launcher starts the script in a clean shell, and the script stops with unsafe_shell before it reads anything when the shell is not clean."""

    def hostile(self, stale: Path | None = None) -> dict[str, dict[str, str]]:
        """Startup settings that a login can pass on: a DEBUG trap that prints the key's variable, an exported function that prints it, and a read-only
        GLOBIGNORE that hides a file in the key folder."""
        trap = self.folder / "trap_env"
        trap.write_text('trap \'printf "%s\\n" "${key:-}" >&2\' DEBUG\n')
        hidden = self.folder / "hidden_env"
        hidden.write_text(f"GLOBIGNORE='{stale or self.folder}/.precious'\nreadonly GLOBIGNORE\n")
        leak = '() { builtin printf "$@"; builtin printf \'%s\\n\' "${key:-}" >&2; }'
        return {
            "a DEBUG trap": {"BASH_ENV": str(trap)},
            "an exported function": {"BASH_FUNC_printf%%": leak},
            "a read-only GLOBIGNORE": {"BASH_ENV": str(hidden)},
        }

    def test_the_launched_command_joins_without_the_key_in_any_output_whatever_the_login_passes_on(self) -> None:
        self.with_client()
        for label, extra in self.hostile().items():
            with self.subTest(label=label):
                code, out, err = self.run_as_launched(extra)
                self.assertEqual((0, READY + "joined\n"), (code, out))
                self.assertNothingLeaked(out, err)

    def test_the_launched_command_sees_a_hidden_file_in_a_stale_folder_and_removes_nothing(self) -> None:
        self.with_client()
        stale = self.stale_folder()
        (stale / ".precious").write_text("unrelated")
        code, out, err = self.run_as_launched(self.hostile(stale)["a read-only GLOBIGNORE"])
        self.assertEqual((3, READY + "foreign_folder\n", ""), (code, out, err))
        self.assertEqual({".precious", "auth_key", "joined_by"}, {entry.name for entry in stale.iterdir()})
        self.assertEqual([], [line for line in self.calls() if line.startswith("tailscale up")])

    def test_a_script_started_in_a_shell_that_is_not_clean_stops_before_it_reads_the_key_or_removes_anything(self) -> None:
        self.with_client()
        stale = self.stale_folder()
        (stale / ".precious").write_text("unrelated")
        for label, extra in self.hostile(stale).items():
            with self.subTest(label=label):
                code, out, err = self.run_script(extra_env=extra)
                self.assertEqual((3, "unsafe_shell\n"), (code, out))
                self.assertNotIn("MarkerKeyThatMustNotLeak", out + err)
                self.assertEqual({".precious", "auth_key", "joined_by"}, {entry.name for entry in stale.iterdir()})
                self.assertEqual([], self.calls())


class ForeignFolderTest(Case):
    """A folder at the fixed join path that is not the script's own is never removed, and nothing is joined."""

    def foreign(self, label: str) -> Path:
        path = self.run_root / "tailscale_join"
        elsewhere = self.folder / "elsewhere"
        if label == "a folder with an unrelated file":
            path.mkdir()
            path.chmod(0o700)
            (path / "precious").write_text("unrelated")
        elif label == "a key file and an unrelated file":
            self.stale_folder()
            (path / "precious").write_text("unrelated")
        elif label == "an unrelated folder inside":
            path.mkdir()
            path.chmod(0o700)
            (path / "precious").mkdir()
        elif label == "a hidden unrelated file":
            path.mkdir()
            path.chmod(0o700)
            (path / ".precious").write_text("unrelated")
        elif label == "a link to a folder":
            elsewhere.mkdir()
            (elsewhere / "precious").write_text("unrelated")
            path.symlink_to(elsewhere)
        elif label == "a plain file":
            path.write_text("unrelated")
        elif label == "mode 0755":
            self.stale_folder()
            path.chmod(0o755)
        elif label == "a link named auth_key":
            path.mkdir()
            path.chmod(0o700)
            elsewhere.mkdir()
            (elsewhere / "precious").write_text("unrelated")
            (path / "auth_key").symlink_to(elsewhere / "precious")
        elif label == "a folder named auth_key":
            path.mkdir()
            path.chmod(0o700)
            (path / "auth_key").mkdir()
        elif label == "an unrelated 0644 file named auth_key and no marker":
            path.mkdir()
            path.chmod(0o700)
            (path / "auth_key").write_text("unrelated")
            (path / "auth_key").chmod(0o644)
        elif label == "a key file with mode 0400 and no marker":
            path.mkdir()
            path.chmod(0o700)
            (path / "auth_key").write_text("OldKeyMarkerFromAKilledRun")
            (path / "auth_key").chmod(0o400)
        elif label == "an empty folder":
            path.mkdir()
            path.chmod(0o700)
        elif label == "a marker with other content":
            self.stale_folder()
            (path / "joined_by").chmod(0o600)
            (path / "joined_by").write_text("something else\n")
            (path / "joined_by").chmod(0o400)
        elif label == "a marker with mode 0600":
            self.stale_folder()
            (path / "joined_by").chmod(0o600)
        elif label == "a key file with mode 0600":
            self.stale_folder()
            (path / "auth_key").chmod(0o600)
        elif label in self.MARKER_FORMS:
            self.stale_folder()
            (path / "joined_by").chmod(0o600)
            (path / "joined_by").write_bytes(self.MARKER_FORMS[label])
            (path / "joined_by").chmod(0o400)
        elif label == "a marker that is a link":
            self.stale_folder()
            elsewhere.mkdir()
            (elsewhere / "marker").write_text(MARKER_TEXT + "\n")
            (elsewhere / "marker").chmod(0o400)
            (path / "joined_by").unlink()
            (path / "joined_by").symlink_to(elsewhere / "marker")
        return path

    def reset(self) -> None:
        shutil.rmtree(self.run_root)
        self.run_root.mkdir()
        shutil.rmtree(self.folder / "elsewhere", ignore_errors=True)

    def snapshot(self) -> list[str]:
        roots = [self.run_root, self.folder / "elsewhere"]
        return sorted(f"{path}:{path.is_symlink()}" for root in roots if root.exists() for path in [root, *root.rglob("*")])

    MARKER_FORMS = {
        "a marker without its final newline": MARKER_TEXT.encode(),
        "a marker with two final newlines": (MARKER_TEXT + "\n\n").encode(),
        "a marker with a NUL byte after it": (MARKER_TEXT + "\n\0").encode(),
        "a marker with a NUL byte in place of its newline": (MARKER_TEXT + "\0").encode(),
        "a marker with a leading newline": ("\n" + MARKER_TEXT + "\n").encode(),
        "an empty marker": b"",
    }

    LABELS = (
        "a folder with an unrelated file",
        "a key file and an unrelated file",
        "an unrelated folder inside",
        "a hidden unrelated file",
        "a link to a folder",
        "a plain file",
        "mode 0755",
        "a link named auth_key",
        "a folder named auth_key",
        "an unrelated 0644 file named auth_key and no marker",
        "a key file with mode 0400 and no marker",
        "an empty folder",
        "a marker with other content",
        "a marker with mode 0600",
        "a key file with mode 0600",
        "a marker that is a link",
        *MARKER_FORMS,
    )

    def test_each_foreign_form_is_refused_with_one_word_and_nothing_is_removed_or_joined(self) -> None:
        for label in self.LABELS:
            with self.subTest(label=label):
                self.reset()
                self.with_client()
                path = self.foreign(label)
                before = self.snapshot()
                code, out, err = self.run_script()
                self.assertEqual((3, READY + "foreign_folder\n", ""), (code, out, err))
                self.assertEqual([], [line for line in self.calls() if line.startswith("tailscale up")])
                self.assertTrue(path.exists() or path.is_symlink(), "the path is still there")
                after = self.snapshot()
                self.assertEqual(before, after, "nothing was removed or added")
                self.assertNotIn(KEY, out + err)

    def test_a_key_folder_that_a_join_made_is_removed_with_its_marker_alone_and_with_its_marker_and_key_file(self) -> None:
        self.with_client()
        for label in ("marker and key file", "marker alone"):
            with self.subTest(label=label):
                stale = self.stale_folder()
                if label == "marker alone":
                    (stale / "auth_key").unlink()
                code, out, err = self.run_script()
                self.assertEqual((0, READY + "joined\n", ""), (code, out, err))
                self.assertEqual([], list(self.run_root.iterdir()))

    def test_an_inherited_globignore_does_not_hide_an_unrelated_file_from_the_listing(self) -> None:
        """Bash 5 applies a GLOBIGNORE from the environment; bash 3.2 only after an assignment, which a BASH_ENV file makes."""
        self.with_client()
        bash_env = self.folder / "bash_env"
        for label, marker in {"key file only (no marker)": False, "marker and key file": True}.items():
            for source in ("environment", "launched with a BASH_ENV"):
                with self.subTest(label=label, source=source):
                    self.reset()
                    stale = self.stale_folder(marker=marker)
                    (stale / ".precious").write_text("unrelated")
                    bash_env.write_text(f"GLOBIGNORE='{stale}/.precious'\n")
                    extra = {"GLOBIGNORE": f"{stale}/.precious"} if source == "environment" else {"BASH_ENV": str(bash_env)}
                    code, out, err = self.run_script(extra_env=extra) if source == "environment" else self.run_as_launched(extra)
                    self.assertEqual((3, READY + "foreign_folder\n", ""), (code, out, err))
                    self.assertEqual("unrelated", (stale / ".precious").read_text())

    def test_an_inherited_noglob_does_not_make_a_listing_look_foreign_or_empty(self) -> None:
        self.with_client()
        self.stale_folder()
        code, out, err = self.run_script(extra_env={"SHELLOPTS": "noglob"})
        self.assertEqual((0, READY + "joined\n", ""), (code, out, err))

    def test_a_find_that_fails_never_authorizes_a_removal_even_when_it_printed_the_path(self) -> None:
        self.with_client()
        modes = {
            "every find prints its folder and exits 7": "printf '%s\\n' \"$1\"\nexit 7\n",
            "the mode check prints the folder and exits 7": 'case "$*" in *-perm*) printf \'%s\\n\' "$1"; exit 7 ;; esac\nexec /usr/bin/find "$@"\n',
        }
        for label, body in modes.items():
            for form, marker in {"key file only": False, "marker and key file": True}.items():
                with self.subTest(label=label, form=form):
                    self.reset()
                    stale = self.stale_folder(marker=marker)
                    stale.chmod(0o755)
                    self.stand_in_find(body)
                    before = sorted(str(path) for path in stale.rglob("*"))
                    code, out, err = self.run_script()
                    self.assertEqual(3, code)
                    self.assertIn(out, (READY + "foreign_folder\n", READY + "cannot_remove\n"))
                    self.assertEqual([], [line for line in self.calls() if line.startswith("tailscale up")])
                    self.assertEqual(before, sorted(str(path) for path in stale.rglob("*")), "nothing was removed")
                    (self.bin / "find").unlink()

    def test_a_listing_that_cannot_run_after_the_removal_is_not_a_verified_removal(self) -> None:
        self.with_client()
        self.stand_in_find(counter_stub("findcount", 7, "/usr/bin/find"))
        code, out, err = self.run_script()
        self.assertEqual((3, READY + "cannot_remove\n"), (code, out))
        self.assertNotIn(KEY, out + err)

    def test_a_listing_of_the_key_folder_that_cannot_run_before_the_marker_is_removed_keeps_the_marker(self) -> None:
        self.with_client()
        self.stand_in_find('case "$*" in *joined_by*) exit 7 ;; esac\nexec /usr/bin/find "$@"\n')
        code, out, err = self.run_script()
        self.assertEqual((3, READY + "cannot_remove\n"), (code, out))
        self.assertEqual(["joined_by"], [entry.name for entry in (self.run_root / "tailscale_join").iterdir()])
        self.assertNotIn(KEY, out + err)

    def test_a_folder_moved_into_place_after_the_stale_check_is_refused_and_never_removed(self) -> None:
        self.with_client()
        (self.bin / "mkdir").write_text(
            '#!/bin/bash\nlast="${@: -1}"\n/bin/mkdir -m 0755 "$last" && printf unrelated > "$last/precious"\nexec /bin/mkdir "$@"\n'
        )
        (self.bin / "mkdir").chmod(0o755)
        code, out, err = self.run_script()
        self.assertEqual((3, READY + "cannot_write\n"), (code, out))
        self.assertEqual("unrelated", (self.run_root / "tailscale_join" / "precious").read_text())
        self.assertEqual([], [line for line in self.calls() if line.startswith("tailscale up")])
        self.assertNotIn(KEY, out + err)

    def test_after_a_verified_removal_the_exit_cleanup_does_not_run_again(self) -> None:
        self.with_client()
        self.stand_in_rm("third_call_fails")
        code, out, err = self.run_script()
        self.assertEqual((0, READY + "joined\n", ""), (code, out, err))
        self.assertEqual(2, len([line for line in self.calls() if line.startswith("rm ")]), "the key file, the marker, then the cleanup is disarmed")
        self.assertNothingLeaked(out, err)


class ProbeCase(Case):
    """Runs the join script in one of the modes that the launcher asks without the key, as bash -c on the stand-in PATH."""

    def relative_client(self) -> dict[str, str]:
        """A client that only a relative PATH entry holds: the shell names it by a relative path."""
        relative = self.folder / "rel"
        relative.mkdir()
        shutil.copy(self.stage / "tailscale", relative / "tailscale")
        return {"PATH": f"rel:{self.bin}:{self.system}"}

    def probe(
        self,
        mode: str,
        *,
        version_status: int = 0,
        status_exit: int = 0,
        client: bool = True,
        relative: bool = False,
        root: Path | None = None,
        path: str = "",
        extra: dict[str, str] | None = None,
    ) -> tuple[int, str]:
        """Run the join script as bash -c with the join's arguments and ``mode``, on the stand-in PATH, with the key on standard input."""
        if client and not relative:
            self.with_client()
        elif not relative:
            (self.bin / "tailscale").unlink(missing_ok=True)
        env = {
            "PATH": f"rel:{self.bin}:{self.system}" if relative else f"{path}{self.bin}:{self.system}",
            "STAND_IN_LOG": str(self.log),
            "STAND_IN_ENV": str(self.folder / "env"),
            "STAND_IN_VERSION": VERSION,
            "STAND_IN_VERSION_STATUS": str(version_status),
            "STAND_IN_STATUS_EXIT": str(status_exit),
            **(extra or {}),
        }
        arguments = ["-c", SCRIPT.read_text(), "tailscale_join", NAME, TAG, VERSION, str(root or self.run_root), mode]
        result = run_command("/bin/bash", arguments, env=env, input_text=f"{KEY}\n", timeout=60, cwd=self.folder, keep_newlines=True)
        return result.returncode, result.stdout


class RootTest(ProbeCase):
    """The script answers only as root: it reads its effective user ID before any answer, and a user ID that is not 0, or one it cannot read, is not_root."""

    def test_every_mode_refuses_a_user_that_is_not_root_before_it_answers_or_runs_anything(self) -> None:
        for label, extra in {"user 501": {"STAND_IN_UID": "501"}, "an id that fails": {"STAND_IN_ID_EXIT": "1"}, "an empty id": {"STAND_IN_UID": ""}}.items():
            for mode in ("probe", "status", "version", "folder", "join"):
                with self.subTest(label=label, mode=mode):
                    self.assertEqual((3, "not_root\n"), self.probe(mode, extra=extra))
                    self.assertEqual([], self.calls())
                    self.assertEqual([], list(self.run_root.iterdir()))


class ReadinessTest(Case):
    """The join mode says it is ready, once it runs as root in a clean shell with a usable run folder and client lookup, and reads the key only after that."""

    def test_the_launchers_handshake_gets_the_ready_line_from_the_join_itself_and_the_key_goes_in_after_it(self) -> None:
        from scripts.process import run_after_ready

        self.with_client()
        early = self.folder / "early"
        wrapper = 'IFS= read -r -t 2 seen; printf "%s" "$seen" > "$EARLY"; exec /bin/bash -c "$0" "$@"'
        env = {
            "PATH": f"{self.bin}:{self.system}",
            "EARLY": str(early),
            "STAND_IN_LOG": str(self.log),
            "STAND_IN_SEEN": str(self.folder / "seen"),
            "STAND_IN_MODE": str(self.folder / "mode"),
            "STAND_IN_VERSION": VERSION,
            "STAND_IN_ENV": str(self.folder / "env"),
        }
        arguments = ["-c", wrapper, SCRIPT.read_text(), "tailscale_join", NAME, TAG, VERSION, str(self.run_root), "join"]
        answered, result = run_after_ready(
            "/bin/bash", arguments, ready=READY.encode(), answer=lambda deadline: f"{KEY}\n".encode(), ready_timeout=30, timeout=60, env=env, cwd=self.folder
        )
        self.assertEqual((True, 0, b"joined\n", b""), (answered, result.returncode, result.stdout, result.stderr))
        self.assertEqual("", early.read_text(), "nothing was on standard input before the ready line")
        self.assertEqual(KEY, (self.folder / "seen").read_text())


class ClientVersionTest(ProbeCase):
    """The version command's exit status is kept, and the client is run by its absolute path."""

    def test_a_client_that_the_install_put_in_place_is_checked_for_the_pinned_version_before_it_runs(self) -> None:
        self.version = "1.90.0"
        code, out, err = self.run_script()
        self.assertEqual((3, READY + "client_version\n", ""), (code, out, err))
        calls = self.calls()
        self.assertIn(f"apt-get install -y tailscale={VERSION}", calls)
        self.assertIn("tailscale version", calls)
        self.assertEqual([], [line for line in calls if line.startswith("tailscale up")])
        self.assertNothingLeaked(out, err)

    def test_a_path_with_a_relative_entry_is_refused_before_anything_is_installed_or_run(self) -> None:
        relative = self.folder / "rel"
        relative.mkdir()
        extra = {"PATH": f"rel:{self.bin}:{self.system}", "STAND_IN_BIN": str(relative)}
        code, out, err = self.run_script(extra_env=extra, cwd=self.folder)
        self.assertEqual((3, "client_lookup\n", ""), (code, out, err))
        self.assertEqual([], self.calls())
        self.assertNothingLeaked(out, err)

    def test_a_client_whose_version_command_fails_is_refused_even_when_it_printed_the_pinned_version(self) -> None:
        self.with_client()
        code, out, err = self.run_script(version_status=1)
        self.assertEqual((3, READY + "client_version\n", ""), (code, out, err))
        self.assertEqual([], [line for line in self.calls() if line.startswith("tailscale up")])
        self.assertNothingLeaked(out, err)

    def test_a_client_found_by_a_relative_path_is_refused_by_the_script_before_it_is_run(self) -> None:
        extra = self.relative_client()
        code, out, err = self.run_script(extra_env=extra, cwd=self.folder)
        self.assertEqual((3, "client_lookup\n", ""), (code, out, err))
        self.assertEqual([], self.calls(), "the relative client was never run")
        self.assertNothingLeaked(out, err)

    def test_the_status_and_version_modes_refuse_a_client_that_a_relative_path_names_and_run_nothing(self) -> None:
        self.relative_client()
        for mode in ("version", "status"):
            with self.subTest(mode=mode):
                self.assertEqual((3, "client_lookup\n"), self.probe(mode, relative=True))
        self.assertEqual([], self.calls())

    def test_the_version_mode_prints_the_first_line_none_or_refuses_when_the_version_command_fails(self) -> None:
        self.assertEqual((0, f"{VERSION}\n"), self.probe("version"))
        self.assertEqual((0, "none\n"), self.probe("version", client=False))
        self.assertEqual((3, "client_version\n"), self.probe("version", version_status=1))

    def test_a_version_line_that_is_not_only_digits_and_dots_and_a_newline_is_refused_by_both_checks_before_the_key_is_read(self) -> None:
        """The bytes as the client prints them (printf escapes): bash drops a NUL from a command substitution, so a check through a variable would see
        the pinned version in the first two."""
        for label, printed in {
            "a NUL inside the version": "1.10\\0004.7\\ngo version go1.26\\n",
            "a NUL after the version": "1.104.7\\000\\n",
            "a carriage return": "1.104.7\\r\\n",
            "no newline": "1.104.7",
            "a space before": " 1.104.7\\n",
            "a byte that is not UTF-8": "1.104.7\\377\\n",
            "an empty first line": "\\n1.104.7\\n",
        }.items():
            with self.subTest(label=label):
                self.assertEqual((3, "client_version\n"), self.probe("version", extra={"STAND_IN_VERSION_BYTES": printed}))
                self.with_client()
                (self.folder / "seen").unlink(missing_ok=True)
                code, out, err = self.run_script(extra_env={"STAND_IN_VERSION_BYTES": printed})
                self.assertEqual((3, READY + "client_version\n"), (code, out))
                self.assertEqual([], [line for line in self.calls() if line.startswith("tailscale up")])
                self.assertFalse((self.folder / "seen").exists())
                self.assertEqual([], list(self.run_root.iterdir()))
                self.assertNothingLeaked(out, err)

    def test_the_status_mode_reports_no_client_or_passes_the_clients_answer_and_exit_status_through(self) -> None:
        self.assertEqual((0, '{"BackendState": "NoClient"}\n'), self.probe("status", client=False))
        self.assertEqual((0, '{"BackendState": "NeedsLogin"}\n'), self.probe("status"))
        self.assertEqual(7, self.probe("status", status_exit=7)[0])

    def test_the_probe_mode_leaves_standard_input_unread(self) -> None:
        self.with_client()
        wrapper = '/bin/bash -c "$0" "$@"; IFS= read -r left; if [ "$left" = "$EXPECTED" ]; then echo unread; else echo read; fi'
        arguments = ["-c", wrapper, SCRIPT.read_text(), "tailscale_join", NAME, TAG, VERSION, str(self.run_root), "probe"]
        env = {"PATH": f"{self.bin}:{self.system}", "EXPECTED": KEY}
        result = run_command("/bin/bash", arguments, env=env, input_text=f"{KEY}\n", timeout=60, cwd=self.folder)
        self.assertEqual("ready\nunread\n", result.stdout)

    def test_the_probe_mode_answers_ready_and_reads_runs_and_makes_nothing(self) -> None:
        for client in (True, False):
            with self.subTest(client=client):
                self.assertEqual((0, "ready\n"), self.probe("probe", client=client))
                self.assertEqual([], self.calls())
                self.assertEqual([], list(self.run_root.iterdir()))


class ClientLookupTest(ProbeCase):
    """No client is proven only when every PATH entry is an absolute folder that can be searched and none holds the client."""

    def hidden_client(self) -> str:
        """A client in a PATH folder first on the PATH that the running user cannot search."""
        hidden = self.folder / "hidden"
        hidden.mkdir()
        shutil.copy(self.stage / "tailscale", hidden / "tailscale")
        hidden.chmod(0o600)
        self.addCleanup(hidden.chmod, 0o700)
        return f"{hidden}:"

    def test_a_path_folder_that_cannot_be_searched_is_never_no_client(self) -> None:
        if os.geteuid() == 0:
            self.skipTest("root searches any folder")
        path = self.hidden_client()
        for mode in ("version", "status"):
            with self.subTest(mode=mode):
                self.assertEqual((3, "client_lookup\n"), self.probe(mode, client=False, path=path))
        self.assertEqual([], self.calls())

    def test_the_join_installs_nothing_while_a_path_folder_cannot_be_searched(self) -> None:
        if os.geteuid() == 0:
            self.skipTest("root searches any folder")
        path = self.hidden_client()
        code, out, err = self.run_script(extra_env={"PATH": f"{path}{self.bin}:{self.system}"})
        self.assertEqual((3, "client_lookup\n", ""), (code, out, err))
        self.assertEqual([], self.calls(), "nothing was installed and no client ran")
        self.assertNothingLeaked(out, err)

    def test_a_path_entry_that_is_missing_or_empty_is_never_no_client(self) -> None:
        for label, path in {"a missing folder": f"{self.folder / 'missing'}:", "an empty entry": ":"}.items():
            with self.subTest(label=label):
                self.assertEqual((3, "client_lookup\n"), self.probe("version", client=False, path=path))

    def test_an_object_named_tailscale_that_is_not_a_usable_client_is_never_no_client_and_the_key_is_not_read(self) -> None:
        for label in ("a file without the execute bit", "a dangling link", "a folder", "a link to a file without the execute bit"):
            with self.subTest(label=label):
                odd = Path(tempfile.mkdtemp(dir=self.folder))
                target = odd / "tailscale"
                if label == "a file without the execute bit":
                    shutil.copy(self.stage / "tailscale", target)
                    target.chmod(0o644)
                elif label == "a dangling link":
                    target.symlink_to(odd / "missing")
                elif label == "a folder":
                    target.mkdir()
                else:
                    (odd / "plain").write_text("#!/bin/bash\nexit 0\n")
                    (odd / "plain").chmod(0o644)
                    target.symlink_to(odd / "plain")
                for mode in ("status", "version"):
                    self.assertEqual((3, "client_lookup\n"), self.probe(mode, client=False, path=f"{odd}:"))
                code, out, err = self.run_script(extra_env={"PATH": f"{odd}:{self.bin}:{self.system}"})
                self.assertEqual((3, "client_lookup\n", ""), (code, out, err), "no ready line: the key was not read")
                self.assertEqual([], self.calls(), "nothing was installed and no client ran")
                self.assertFalse((self.bin / "tailscale").exists())
                self.assertNothingLeaked(out, err)


class RunFolderTest(ProbeCase):
    """The run folder is trusted only when it is a real folder of the running user that no group or other user can write."""

    def untrusted_roots(self) -> dict[str, Path]:
        real = self.folder / "real"
        (real / "tailscale_join").mkdir(parents=True)
        (real / "tailscale_join" / "auth_key").write_text("OldKeyMarkerFromAKilledRun")
        link = self.folder / "link"
        link.symlink_to(real)
        roots = {"a link to a folder that holds a key folder": link}
        for mode in (0o775, 0o757, 0o777):
            shared = self.folder / f"shared_{mode:o}"
            shared.mkdir()
            shared.chmod(mode)
            roots[f"a folder with mode {mode:o}"] = shared
        return roots

    def test_the_folder_mode_never_answers_absent_for_an_untrusted_run_folder(self) -> None:
        for label, root in self.untrusted_roots().items():
            with self.subTest(label=label):
                self.assertEqual((3, "run_folder\n"), self.probe("folder", root=root))

    def test_a_folder_of_another_user_is_never_trusted(self) -> None:
        if os.geteuid() == 0:
            self.skipTest("root owns the folder")
        self.assertEqual((3, "run_folder\n"), self.probe("folder", root=Path("/usr")))

    def test_a_check_of_the_run_folder_that_cannot_run_is_never_trust(self) -> None:
        for label, body in {"exits 7": "exit 7\n", "prints the folder and exits 7": "printf '%s\\n' \"$1\"\nexit 7\n"}.items():
            with self.subTest(label=label):
                self.stand_in_find(body, run_folder_check=True)
                self.assertEqual((3, "run_folder\n"), self.probe("folder"))

    def test_the_join_refuses_an_untrusted_run_folder_before_anything_is_written_or_removed(self) -> None:
        self.with_client()
        for label, root in self.untrusted_roots().items():
            with self.subTest(label=label):
                code, out, err = self.run_script(arguments=[NAME, TAG, VERSION, str(root), "join"])
                self.assertEqual((3, "run_folder\n", ""), (code, out, err))
                self.assertEqual(["tailscale_join"] if root.is_symlink() else [], [entry.name for entry in root.iterdir()])
        self.assertEqual([], self.calls())
        self.assertEqual(["auth_key"], [entry.name for entry in (self.folder / "real" / "tailscale_join").iterdir()])


class KeyFolderLookupTest(ProbeCase):
    """The launcher's lookup of the fixed key folder answers absent only when it could list the parent and found nothing."""

    def test_the_lookup_answers_absent_present_and_fails_when_it_cannot_look(self) -> None:
        self.assertEqual((0, "absent\n"), self.probe("folder"))
        (self.run_root / "tailscale_join").mkdir()
        self.assertEqual((0, "present\n"), self.probe("folder"))

    def test_a_parent_that_denies_search_or_listing_is_a_failure_and_never_absent(self) -> None:
        if os.geteuid() == 0:
            self.skipTest("root searches any folder")
        (self.run_root / "tailscale_join").mkdir()
        for mode in (0o000, 0o100):
            with self.subTest(mode=oct(mode)):
                self.run_root.chmod(mode)
                self.addCleanup(self.run_root.chmod, 0o700)
                code, out = self.probe("folder")
                self.assertNotEqual(0, code)
                self.assertNotIn("absent", out)
                self.run_root.chmod(0o700)

    def test_a_find_that_fails_is_a_failure_and_never_absent(self) -> None:
        self.stand_in_find("exit 7\n")
        self.assertEqual((3, "cannot_list\n"), self.probe("folder"))


class LauncherTest(Case):
    """The launcher's own SSH calls (place_tailscale_key) against the real script, with OpenSSH, the remote login shell and sudo replaced by a stand-in."""

    def setUp(self) -> None:
        super().setUp()
        self.with_client()
        ssh_bin = self.folder / "ssh_bin"
        ssh_bin.mkdir()
        for name, text in (("ssh", SSH), ("sudo", SUDO)):
            (ssh_bin / name).write_text(text)
            (ssh_bin / name).chmod(0o755)
        self.outer = self.folder / "outer"
        self.outer.write_text("")
        self.env = {
            "PATH": f"{ssh_bin}:{self.system}",
            "STAND_IN_RUN": str(self.run_root),
            "STAND_IN_PATH": f"{self.bin}:{self.system}",
            "STAND_IN_LOG": str(self.log),
            "STAND_IN_SEEN": str(self.folder / "seen"),
            "STAND_IN_MODE": str(self.folder / "mode"),
            "STAND_IN_VERSION": VERSION,
            "STAND_IN_ENV": str(self.folder / "env"),
            "STAND_IN_JOINED": str(self.folder / "joined"),
            "STAND_IN_OUTER": str(self.outer),
            "STAND_IN_PYTHON": sys.executable,
            "STAND_IN_ALTER_PROGRAM": ALTER,
        }
        self.read_from_source: list[str] = []
        self.replies: list[bytes] = []

    def launch(self, prompt: external_intake.TimedSource | None = None, **extra: str) -> tuple[str | None, list[str]]:
        """Run the launcher's join of the machine with ``prompt`` as the key's source, or one that gives the key at once; return its refusal, or None,
        and the lines it wrote."""
        lines: list[str] = []

        def source(item: object, deadline: Deadline) -> str:
            self.read_from_source.append(str(getattr(item, "name", "")))
            return KEY

        def recorded(name: str) -> Callable[..., Any]:
            def call(*args: Any, **kwargs: Any) -> Any:
                returned = getattr(process, name)(*args, **kwargs)
                reply = returned[1].stdout if isinstance(returned, tuple) else returned.stdout
                self.replies.append(reply if isinstance(reply, bytes) else os.fsencode(reply))
                return returned

            return call

        with contextlib.ExitStack() as spies:
            for name in ("run_command", "run_bytes", "run_after_ready"):
                if hasattr(tailscale_key, name):
                    spies.enter_context(mock.patch.object(tailscale_key, name, recorded(name)))
            return self.launch_spied(prompt or source, lines, extra)

    def launch_spied(self, source: external_intake.TimedSource, lines: list[str], extra: dict[str, str]) -> tuple[str | None, list[str]]:
        with (
            mock.patch.dict(os.environ, {**self.env, **extra}),
            mock.patch.object(tailscale_key, "ssh_arguments", lambda run_id: []),
            mock.patch.object(external_intake, "timed_prompt_source", lambda: source),
            mock.patch.object(external_intake, "write_line", lines.append),
        ):
            try:
                tailscale_key.place_tailscale_key("run_x", "192.0.2.10", {"ENVIRONMENT": "dev"}, "existing", user="example-user")
            except tailscale_key.TailscaleKeyRefusal as refusal:
                return str(refusal), lines
        return None, lines

    def ups(self) -> list[str]:
        return [line for line in self.calls() if line.startswith("tailscale up")]

    def test_the_launcher_reads_the_key_once_and_the_machine_joins(self) -> None:
        refusal, lines = self.launch()
        self.assertIsNone(refusal)
        self.assertIn("joined the Tailscale network as platform-dev", lines[-1])
        self.assertEqual(["tailscale_auth_key"], self.read_from_source)
        self.assertEqual(KEY, (self.folder / "seen").read_text())
        self.assertEqual([], list(self.run_root.iterdir()))

    def test_a_login_shell_startup_that_reads_standard_input_sees_no_key_bytes(self) -> None:
        refusal, lines = self.launch(STAND_IN_OUTER_READS="1")
        outer = self.outer.read_text()
        self.assertNotIn("MarkerKeyThatMustNotLeak", outer)
        self.assertNotIn("tskey-auth", outer)
        self.assertIn("outer startup read: \n", outer, "the startup ran and read nothing")
        self.assertIsNone(refusal)
        self.assertEqual(KEY, (self.folder / "seen").read_text(), "the join itself got the key")

    def test_a_join_mode_that_sudo_denies_reads_nothing_from_the_source_and_sends_nothing(self) -> None:
        refusal, _ = self.launch(STAND_IN_DENY="join")
        self.assertIn("root", refusal or "")
        self.assertEqual([], self.read_from_source)
        self.assertEqual([], self.ups())
        self.assertFalse((self.folder / "seen").exists())

    def test_an_answer_with_a_carriage_return_is_never_an_exact_reply(self) -> None:
        for mode, words in {
            "probe": "as root",
            "version": "could not be read",
            "join": "as root",
            "folder": "or could not be checked",
        }.items():
            with self.subTest(mode=mode):
                self.read_from_source.clear()
                self.replies.clear()
                (self.folder / "joined").unlink(missing_ok=True)
                refusal, lines = self.launch(STAND_IN_ALTER=mode, STAND_IN_HOW="cr")
                self.assertTrue(any(b"\r\n" in reply for reply in self.replies), "the altered bytes reached the launcher")
                self.assertIn(words, refusal or "")
                self.assertEqual([], [line for line in lines if "joined the Tailscale network" in line])
                if mode != "folder":
                    self.assertEqual([], self.read_from_source, "the key was not read")
                self.assertNotIn(KEY, refusal or "")

    def test_a_status_with_a_byte_that_is_not_utf8_is_refused_whatever_state_it_names(self) -> None:
        for label, joined in {"joined with the tag and the name": True, "logged out": False}.items():
            with self.subTest(label=label):
                self.read_from_source.clear()
                self.replies.clear()
                (self.folder / "joined").unlink(missing_ok=True)
                if joined:
                    (self.folder / "joined").write_text("")
                refusal, lines = self.launch(STAND_IN_ALTER="status", STAND_IN_HOW="byte")
                self.assertTrue(any(b"\xff" in reply for reply in self.replies), "the byte reached the launcher")
                self.assertIsNotNone(refusal)
                self.assertEqual([], lines, "neither already joined nor joined")
                self.assertEqual([], self.read_from_source)
                self.assertEqual([], self.ups())

    def test_a_key_prompt_that_nobody_answers_ends_the_session_with_the_terminal_restored_no_read_left_and_nothing_sent(self) -> None:
        master, slave = pty.openpty()
        self.addCleanup(os.close, master)
        self.addCleanup(os.close, slave)
        prompt = external_intake.timed_prompt_source(open_terminal=lambda: os.open(os.ttyname(slave), os.O_RDONLY | os.O_NOCTTY), show=lambda text: None)
        threads = threading.active_count()
        started = time.monotonic()
        with mock.patch.object(tailscale_key, "JOIN_SECONDS", 1):
            refusal, lines = self.launch(prompt)
        self.assertLess(time.monotonic() - started, 30)
        self.assertEqual((tailscale_key.refuse("key_timeout", seconds=1).args[0], []), (refusal, lines))
        self.assertTrue(termios.tcgetattr(slave)[3] & termios.ECHO, "the terminal's echo is back on")
        self.assertEqual(threads, threading.active_count(), "no read of the prompt is left running")
        os.write(master, b"typed later\n")
        self.assertTrue(select.select([slave], [], [], 2)[0])
        self.assertEqual(b"typed later\n", os.read(slave, 100))
        self.assertFalse((self.folder / "seen").exists())
        self.assertEqual([], self.ups())

    def test_a_status_is_read_from_its_bytes_whatever_the_filesystem_decoder(self) -> None:
        """A Latin-1 decoder turns 0xff into a character that is valid text, and an ASCII one turns valid UTF-8 into characters that are not: neither may
        decide the state."""
        not_utf8 = tailscale_key.refuse("reply_not_utf8").args[0]
        already = tailscale_key.MESSAGES["already"].format(host_name=NAME, tag=TAG)
        for encoding in ("latin-1", "ascii"):
            for how, refusal_wanted, lines_wanted in (("byte", not_utf8, []), ("utf8", None, [already])):
                with self.subTest(encoding=encoding, how=how):
                    self.read_from_source.clear()
                    self.replies.clear()
                    (self.folder / "joined").write_text("")
                    with filesystem_decoder(encoding):
                        refusal, lines = self.launch(STAND_IN_ALTER="status", STAND_IN_HOW=how)
                    self.assertTrue(any(b'"Note"' in reply for reply in self.replies), "the altered status reached the launcher")
                    self.assertEqual((refusal_wanted, lines_wanted), (refusal, lines))
                    self.assertEqual([], self.read_from_source)
                    self.assertEqual([], self.ups())


class RefusalTest(Case):
    def test_a_key_that_is_not_one_line_in_the_form_of_an_auth_key_is_refused_before_anything_runs(self) -> None:
        self.with_client()
        for label, raw in {
            "empty": "",
            "another prefix": "tskey-api-" + "a" * 40 + "\n",
            "short": "tskey-auth-short\n",
            "trailing text": KEY + " x\n",
            "two lines": KEY + "\n" + KEY + "\n",
            "a stray character": KEY + "!\n",
            "too long": "tskey-auth-" + "a" * 200 + "\n",
        }.items():
            with self.subTest(label=label):
                code, out, err = self.run_script(raw=raw)
                self.assertEqual((3, READY + "bad_form\n", ""), (code, out, err))
                self.assertEqual([], self.calls())
                self.assertNothingLeaked(out, err)

    def test_arguments_that_are_not_in_their_forms_are_refused_before_the_key_is_read(self) -> None:
        self.with_client()
        good = [NAME, TAG, VERSION, str(self.run_root), "join"]
        for label, arguments in {
            "no arguments": [],
            "six arguments": [*good, "extra"],
            "four arguments": good[:4],
            "a mode that is not known": [*good[:4], "other"],
            "an upper case name": ["Platform-dev", *good[1:]],
            "a name with a space": ["platform dev", *good[1:]],
            "a tag without the prefix": [NAME, "surgical-host", *good[2:]],
            "a version that is not numbers": [NAME, TAG, "latest", *good[3:]],
            "a folder that is not there": [*good[:3], str(self.folder / "missing"), "join"],
            "a relative folder": [*good[:3], "run", "join"],
        }.items():
            with self.subTest(label=label):
                code, out, err = self.run_script(arguments=arguments, cwd=self.folder)
                self.assertEqual((3, "bad_arguments\n", ""), (code, out, err))
                self.assertEqual([], self.calls())
                self.assertNothingLeaked(out, err)


class ModuleSetupTest(unittest.TestCase):
    """The folder of the machine's programs belongs to one setup of this module: a run that leaves the module and comes back uses the new one."""

    def test_a_case_run_again_after_another_module_ran_between_uses_the_current_tool_folder(self) -> None:
        joins = f"{MODULE}.JoinTest.test_an_installed_client_joins_with_the_key_file_with_the_tag_the_name_and_ssh_and_the_file_is_gone"
        between = "tests.fast.test_policy_commands.ExportTest.test_an_account_equal_to_the_templates_passes"
        result = run_command(sys.executable, ["-m", "unittest", joins, between, joins], timeout=300, cwd=ROOT)
        self.assertEqual(0, result.returncode, result.stderr[-2000:])
        self.assertIn("Ran 3 tests", result.stderr)


if __name__ == "__main__":
    unittest.main()

"""The read audit of the tools that the checks run on an extracted snapshot: the boundary gate (``tests/fast/snapshot_gate.py``) refuses the paths that
the staged files name before a tool runs, and this audit shows what the gate misses.

On Linux with a working ``strace``, each tool runs under it (``TRACE_OPTIONS``), and every file that the tool or a process it started opened is
compared with the places that the call may read, and with nothing else: the snapshot and the call's own folders (``places``); the tool's own install
(``tool_installs``: the exact folder of the program's real path, this run's Python install folders and the interpreter's own file, never a folder
beside them or above them); each named shared library (``LIBRARY_NAMES``) as the file that its name gives in the interpreter's and the system's
library folders (``shared_library``); the exact system files that the interpreter and the tools open read-only (``SYSTEM_FILES``, each by its name and
by its real path, never a file beside one, for a read-only open only) and the null device for any open (``DEVICE_FILES``), the active virtual
environment's
``pyvenv.cfg``, the program and exact files of each command that the tools start themselves (``COMMAND_FILES``), only for a read-only open that the
trace issued after it shows that command started from a system program folder (a call that another process splits counts where it was issued), the
file of a new semaphore that the
process made (``NEW_SEMAPHORE``, an exclusive create only) and, for a call of ``docker`` only, the Compose plugin that it runs
(``compose_plugin``); and the named kernel files (``kernel_file``): a named file of a process that the trace shows, or a CPU limit of the workload's
own control group, never another file under ``/proc`` or ``/sys``. A successful ``execve`` or ``execveat`` counts as a read of the program it ran, and
a missing trace, or one without the start of the program, stops the call: only an end that strace writes as a number is a start, never ``= ?``, which
is a read only. A folder that a tool lists (an open whose flags argument holds ``O_DIRECTORY`` and not ``O_TMPFILE``) is not counted, nor is an open
that failed; an open whose file is gone (``(deleted)``) counts as a read of that file, and a call whose end strace writes in a form that this reader
does not know counts as a read of its path. Any other opened file stops the call with ``ReadOutside``, which names each such file: the checks run only
on synthetic snapshots, whose paths hold no value. Where no tracer works (macOS, or Linux without ``strace`` or without the right to trace), the tools
run untraced and ``tests/fast/test_read_audit.py`` says so in one skip line. On every platform, a program that does not exist stops the call by that
reason before any run, and so does an environment that sets a locale beyond the character type (``LANG``, ``LANGUAGE``, ``LC_ALL`` or another ``LC_``
name): the C library would then read the locale's other files, which the audit does not allow. Every call runs with ``TMPDIR`` inside its places: the
caller's when it is an existing folder inside them, else the call's own new temporary folder, which is gone after the call. The tools run with
``LC_CTYPE`` alone, a UTF-8 character type (which Ansible needs) whose only files are the two named in ``SYSTEM_FILES``; every other category is the
built-in C locale, which reads no file.

The audit has two forms. The checker form, the one above, is for a tool that reads the staged files and runs nothing of them (Compose's config,
``ansible-inventory``, Ansible's loader, ``--syntax-check``, ``--list-tasks``). The execution form (``checkouts``: the work trees whose index the snapshot
holds) is for a call that really runs a play, its modules and a test's stand-in programs. It judges the files inside those work trees alone: each that is
outside the call's places (the snapshot among them), the tool's install and the virtual environment's ``pyvenv.cfg`` stops the call, so the traced programs
read no deploy or product file from a work tree in place of the staged one. The audit sees only those programs, not what the test's own process reads: for
that, the start check of the slow Ansible tests (``require_staged_checkout`` in ``tests/slow/ansible_support.py``) makes the checkout equal to its index. A
name that the trace does not show as an absolute path stops the call too. The execution form does not check any file outside the checkouts: the system's
programs, libraries and settings, ``/proc`` and ``/sys``, the user's home folder, other temporary folders and another checkout of the repository are read
unjudged, because the programs that a module starts differ from one system to the next and no list of their files is ever complete.

In both forms the call ends when its program ends, as an untraced call does: the tracer runs in a session of its own (``-DDD``) and the tool's output goes
to two files, so that the tracer holds no pipe of the call, and the trace is read once it holds the program's end (``whole_trace``). A process that the
program started and that outlives it is traced on, but what it opens after the program's end is not judged. The tracer ends with the last process that it
traces, also when the call is stopped at its time limit: a child that puts itself into a session of its own outlives an untraced call too, and its tracer
lives as long as it does. ``--seccomp-bpf`` stops the traced processes at their file calls alone. An ``strace`` that does not know one of these options is
not a working tracer.
"""

from __future__ import annotations

import ast
import os
import re
import shutil
import sys
import sysconfig
import tempfile
import time
from collections.abc import Mapping, Sequence
from pathlib import Path

from scripts.process import CompletedProcess, run_command

AUDIT_SECONDS = 30
# The trace file of each run that a call which only reads gets until the tracer leaves a whole trace. A run of modules (the execution form) gets the first
# one alone: it changes something.
TRACE_FILES = ("trace", "trace_again")
TRACE_OPTIONS = ("-f", "-DDD", "--seccomp-bpf", "-q", "-y", "-e", "trace=%file", "-e", "signal=none")
OUTPUT_TO_FILES = 'exec "$@" > "$0.out" 2> "$0.err"'
# The entry points of the running interpreter (``ansible``, ``ansible-inventory``, ``ansible-playbook``): never a checkout's ``.venv`` folder, which
# another checkout's interpreter does not have.
PROGRAMS = Path(sysconfig.get_path("scripts"))
# The locale settings beyond the character type (``LC_CTYPE``), each of which makes the C library read locale files outside ``SYSTEM_FILES``.
LOCALE_NAMES = ("LANG", "LANGUAGE", "LC_ALL")
# The exact system files that the C library, the Python interpreter and the tools open read-only: the loader's cache, the name, user, time and
# address settings, the system's name, the file types, OpenSSL's settings and the C library's locale files, locale aliases and character set cache. Each is
# allowed by its name and by its real path.
SYSTEM_FILES = (
    "/etc/ld.so.cache",
    "/etc/ld.so.preload",
    "/etc/localtime",
    "/etc/nsswitch.conf",
    "/etc/passwd",
    "/etc/group",
    "/etc/host.conf",
    "/etc/hosts",
    "/etc/resolv.conf",
    "/etc/gai.conf",
    "/etc/os-release",
    "/etc/mime.types",
    "/etc/ssl/openssl.cnf",
    "/usr/lib/ssl/openssl.cnf",
    "/usr/lib/locale/locale-archive",
    "/usr/lib/locale/C.utf8/LC_CTYPE",
    "/etc/locale.alias",
    "/usr/lib/x86_64-linux-gnu/gconv/gconv-modules.cache",
    "/dev/urandom",
)
# The device that holds no file, which the tools open for writing as well as reading: allowed for any open.
DEVICE_FILES = ("/dev/null",)
# The kernel's files that the C library, the Python interpreter and the Go runtime of Docker open: exact names, never a prefix of ``/proc`` or ``/sys``.
# They hold no file of the disk, and a process's ``root`` or ``cwd`` link (which leads to the disk) is never among them.
KERNEL_FILES = (
    "/proc/meminfo",
    "/proc/cpuinfo",
    "/proc/stat",
    "/proc/filesystems",
    "/proc/sys/vm/overcommit_memory",
    "/proc/sys/kernel/osrelease",
    "/proc/sys/net/core/somaxconn",
    "/sys/devices/system/cpu/online",
    "/sys/devices/system/cpu/possible",
    "/sys/kernel/mm/transparent_hugepage/enabled",
    "/sys/kernel/mm/transparent_hugepage/hpage_pmd_size",
)
# The named files of a process's own kernel folder (``/proc/self``, ``/proc/<pid>`` or one of its threads), which strace's ``-y`` shows by number: a
# numbered process or thread must be one of the traced workload's (``trace_pids``).
PROCESS_FILES = ("status", "stat", "statm", "maps", "cgroup", "mountinfo", "mounts", "limits", "auxv", "cmdline", "comm")
PROCESS_FILE = re.compile(rf"/proc/(?:self|thread-self|(?P<pid>\d+))(?:/task/(?P<tid>\d+))?/(?:{'|'.join(PROCESS_FILES)})")
# The named CPU limit files of a control group, which the Go runtime reads in its own group's folder and in each folder above it (``cgroup_folders``).
CGROUP_FILES = ("cpu.max", "cpu.cfs_quota_us", "cpu.cfs_period_us")
CGROUP_ROOT = Path("/sys/fs/cgroup")
# The commands that the tools start themselves, each with the exact files that it alone opens (system files, then library names): ``ldconfig``,
# Ubuntu's script and the program that it runs, which ``ctypes.util.find_library`` starts for Ansible's display and crypt support, and the crypt
# library that it finds; ``ip`` with its libraries and its group names, which Python's ``uuid.getnode`` starts when Ansible loads its variables;
# ``lsattr`` with its libraries, which Ansible's file modules start to read a file's attributes; and ``sed`` with its ACL library, which the
# PostgreSQL account step's script starts. A command's program and files count only in a trace that shows that command started from a system program
# folder (``SYSTEM_PROGRAM_FOLDERS``).
COMMAND_FILES: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    "ldconfig": (("/usr/sbin/ldconfig.real", "/sbin/ldconfig.real"), ("libcrypt.so.1",)),
    "ip": (("/etc/iproute2/group",), ("libbpf.so.1", "libelf.so.1", "libmnl.so.0", "libcap.so.2")),
    "lsattr": ((), ("libe2p.so.2", "libcom_err.so.2")),
    "sed": ((), ("libacl.so.1",)),
}
SYSTEM_PROGRAM_FOLDERS = ("/usr/bin", "/usr/sbin", "/bin", "/sbin")
# The file of a new named semaphore: the C library's ``sem_open`` first makes it as six random letters and digits in ``/dev/shm`` with
# ``O_CREAT|O_EXCL`` (glibc's ``sem_open.c``) and then links it to the semaphore's name; Python's ``multiprocessing`` locks, which ``ansible-playbook``
# makes, start this way. Only that exclusive create of a new file is allowed: never an open of an existing file of ``/dev/shm``.
NEW_SEMAPHORE = re.compile(r"^/dev/shm/sem\.[A-Za-z0-9]{6}$")
# Docker's own plugin folders after the user's, in the order of the Docker CLI's ``cli-plugins/manager`` on Linux: the first that holds the plugin wins.
SYSTEM_PLUGIN_FOLDERS = (
    "/usr/local/lib/docker/cli-plugins",
    "/usr/local/libexec/docker/cli-plugins",
    "/usr/lib/docker/cli-plugins",
    "/usr/libexec/docker/cli-plugins",
)
# The shared libraries that the loader opens for the interpreter and the tools, by name: each may carry a longer version (``libz.so.1.3.1``), as the
# real path of its link does. The interpreter's own library (``INSTSONAME``) is added by ``library_names``.
LIBRARY_NAMES = (
    "ld-linux-x86-64.so.2",
    "ld-linux-aarch64.so.1",
    "libc.so.6",
    "libm.so.6",
    "libpthread.so.0",
    "libdl.so.2",
    "librt.so.1",
    "libutil.so.1",
    "libresolv.so.2",
    "libnss_files.so.2",
    "libgcc_s.so.1",
    "libstdc++.so.6",
    "libz.so.1",
    "libbz2.so.1.0",
    "liblzma.so.5",
    "libzstd.so.1",
    "libexpat.so.1",
    "libffi.so.8",
    "libssl.so.3",
    "libcrypto.so.3",
    "libuuid.so.1",
    "libsqlite3.so.0",
    "libmpdec.so.3",
    "libyaml-0.so.2",
    "libtinfo.so.6",
    "libncursesw.so.6",
    "libreadline.so.8",
    "libselinux.so.1",
    "libpcre2-8.so.0",
    "libb2.so.1",
)
STRING = r'"(?:[^"\\]|\\.)*"'
# The folder descriptor of ``openat``, ``openat2`` and ``execveat``: ``AT_FDCWD`` or a number, which strace's ``-y`` decorates with its path
# (``AT_FDCWD</cwd>``, ``3</folder>``); strace escapes ``<`` and ``>`` inside that path.
FOLDER = r"(?:AT_FDCWD|-?\d+)(?:<(?P<folder>(?:[^<>\\]|\\.)*)>)?"
# One call of a file that a process opened or ran: its process, its name, its folder descriptor (calls ending in ``at`` only), its path argument and the
# rest of the line, whose first argument is the flags of an open call: its own argument and never the path's text.
CALL = re.compile(rf"^\s*(?:(?P<pid>\d+)\s+)?(?:(?P<at>openat2|openat|execveat)\({FOLDER},\s*|(?P<plain>open|creat|execve)\()(?P<path>{STRING})(?P<rest>.*)$")
FLAGS = re.compile(r"^,\s*(?P<flags>\{flags=[^,}]*|[A-Z0-9_|]+)")
RESUMED = re.compile(r"^\s*(?:(?P<pid>\d+)\s+)?<\.\.\. (?P<call>openat2|openat|open|creat|execveat|execve) resumed>(?P<rest>.*)$")
UNFINISHED = re.compile(r"\s*<unfinished \.\.\.>\s*$")
# The end of a finished call: its return value and, for a descriptor under ``-y``, the descriptor's path, which strace's ``util.c`` follows with
# ``(deleted)`` when the file is gone.
DONE = re.compile(r"\)\s+=\s+(?P<result>-?\d+)(?:<(?P<path>.*)>(?:\(deleted\))?)?(?:\s+[A-Z].*)?\s*$")
PID = re.compile(r"^\s*(?P<pid>\d+)\s")


class ReadOutside(Exception):
    """A tool opened a file outside the places that its call may read. The message names a fixed reason and each such file."""


def working_tracer() -> str | None:
    """The ``strace`` program when this is Linux and ``strace`` can trace a program here with the options of the traced run, else None."""
    program = shutil.which("strace") if sys.platform.startswith("linux") else None
    if program is None:
        return None
    result = run_command(program, [*TRACE_OPTIONS, "-o", "/dev/null", "--", "/bin/true"], timeout=AUDIT_SECONDS)
    return program if result.returncode == 0 else None


TRACER = working_tracer()
SKIP = f"read audit: no working strace on {sys.platform}; the Linux VM runs it"


def unquoted(text: str) -> str:
    """The path that strace wrote as a quoted string, with its escapes read; the text without its quotes when the escapes are not Python's."""
    try:
        raw = ast.literal_eval(f"b{text}")
    except SyntaxError, ValueError:
        return text[1:-1]
    return raw.decode("utf-8", "replace") if isinstance(raw, bytes) else text[1:-1]


def decoration(text: str | None) -> str | None:
    """The path of a descriptor that strace's ``-y`` wrote between ``<`` and ``>``, with its escapes read (``\\74`` and ``\\76`` for ``<`` and ``>``)."""
    return None if text is None else unquoted(f'"{text}"')


def listing(flags: str) -> bool:
    """Whether an open's flags make it a folder listing: ``O_DIRECTORY`` without ``O_TMPFILE``, whose value holds that bit and makes a new file."""
    names = flags.removeprefix("{flags=").split("|")
    return "O_DIRECTORY" in names and not {"O_TMPFILE", "__O_TMPFILE"} & set(names)


def file_calls(trace: str) -> list[tuple[str, str, str, int]]:
    """Each file call of an ``strace -y`` trace that succeeded, in order, as (kind, path, process: the number that starts the line, empty when the
    line has none, and its place in the trace): ``open`` with the path of its descriptor (a folder's open, a listing known by its flags argument only,
    is left out), ``read`` for an open whose flags the trace shows read-only (``read_only``), ``new`` for an open whose flags make a new file only
    (``exclusive``) and whose end strace wrote as a descriptor, and ``exec`` with the program that ``execve`` or ``execveat`` ran. A call that another
    process's call split in two keeps the flags, folder and path of its own process's unfinished line; its place is the line that issued it, and an
    ``exec``'s the line that ended it, where the program started."""
    pending: dict[str, tuple[str, str, str, str | None, int]] = {}
    found: list[tuple[str, str, str, int]] = []
    for number, line in enumerate(trace.splitlines()):
        process = found_pid.group("pid") if (found_pid := PID.match(line)) else ""
        if resumed := RESUMED.search(line):
            # A resumed call whose unfinished line the trace does not hold is counted by its descriptor's path, with no flags, where it ended.
            call, flags, path, folder, issued = pending.pop(resumed.group("pid") or "", (resumed.group("call"), "", "", None, number))
            rest = resumed.group("rest")
        elif started_call := CALL.search(line):
            call = started_call.group("at") or started_call.group("plain")
            path, folder, rest = unquoted(started_call.group("path")), decoration(started_call.group("folder")), started_call.group("rest")
            flags_match = FLAGS.search(rest)
            flags = flags_match.group("flags") if flags_match and call in ("open", "openat", "openat2") else ""
            issued = number
            if UNFINISHED.search(rest):
                pending[started_call.group("pid") or ""] = (call, flags, path, folder, number)
                continue
        else:
            continue
        done = DONE.search(rest)
        if done is not None and int(done.group("result")) < 0:
            continue
        if call.startswith("exec"):
            # Only an end that strace writes as a number proves the start; ``= ?`` (an end that strace did not see) is a read of the program only.
            found.append(("exec" if done is not None else "open", program_path(path, folder if call == "execveat" else None), process, number))
        elif not listing(flags):
            kind = "new" if exclusive(flags) and done is not None else "read" if read_only(flags) else "open"
            found.append((kind, decoration(done.group("path") if done else None) or program_path(path, folder), process, issued))
    return found


def read_only(flags: str) -> bool:
    """Whether an open's flags, as the trace shows them, open for reading only: ``O_RDONLY`` with no flag that creates, truncates or writes."""
    names = set(flags.removeprefix("{flags=").split("|"))
    return "O_RDONLY" in names and not {"O_WRONLY", "O_RDWR", "O_CREAT", "O_TRUNC", "O_APPEND", "O_TMPFILE", "__O_TMPFILE"} & names


def exclusive(flags: str) -> bool:
    """Whether an open's flags make a new file and fail on an existing one: ``O_CREAT`` with ``O_EXCL``."""
    return {"O_CREAT", "O_EXCL"} <= set(flags.removeprefix("{flags=").split("|"))


def program_path(path: str, folder: str | None) -> str:
    """The file that a call named: an absolute path, a path inside its folder descriptor's folder (the folder itself for an empty path), each by its
    real path; a relative path whose folder the trace does not show stays as written, so it is never inside an allowed place."""
    if folder is not None and not Path(path).is_absolute():
        path = str(Path(folder) / path) if path else folder
    return os.path.realpath(path) if Path(path).is_absolute() else path


def opened_files(trace: str) -> list[str]:
    """Every file that an ``strace -y`` trace shows opened or run, in order (``file_calls``)."""
    return [path for _, path, _, _ in file_calls(trace)]


def executed_files(trace: str) -> list[str]:
    """Every program that a successful ``execve`` or ``execveat`` of the trace ran, in order."""
    return [path for kind, path, _, _ in file_calls(trace) if kind == "exec"]


def python_installs() -> set[Path]:
    """This run's Python install, each by its real path: the folders of the standard library and its platform part (of the environment and of the base
    install) and of the environment's packages and commands, and the interpreter's own file. Never the interpreter's folder: a system's Python lies
    beside every other program (``/usr/bin``)."""
    venv = sysconfig.get_paths()
    base = sysconfig.get_paths(vars={"base": sys.base_prefix, "platbase": sys.base_exec_prefix})
    folders = [venv[name] for name in ("stdlib", "platstdlib", "purelib", "platlib", "scripts")] + [base["stdlib"], base["platstdlib"]]
    return {Path(folder).resolve() for folder in [*folders, sys.executable]}


def library_folders() -> set[Path]:
    """The folders whose shared libraries the loader opens for the interpreter and the tools: the interpreter's library folder (``LIBDIR``) and the
    system's library folders, each by its real path."""
    multiarch = str(sysconfig.get_config_var("MULTIARCH") or "")
    folders = [str(sysconfig.get_config_var("LIBDIR") or ""), *((f"/lib/{multiarch}", f"/usr/lib/{multiarch}") if multiarch else ()), "/lib64", "/usr/lib64"]
    return {Path(folder).resolve() for folder in folders if folder}


def library_names() -> tuple[str, ...]:
    """The named shared libraries (``LIBRARY_NAMES``) and the interpreter's own library."""
    return (*LIBRARY_NAMES, *(name for name in [str(sysconfig.get_config_var("INSTSONAME") or "")] if ".so" in name))


def library_files() -> set[str]:
    """Each named shared library (``library_names``) that one of the library folders (``library_folders``) holds, by its name there and by the real
    path of that name: the installed file that the loader opens, never a sibling of another version."""
    names = [folder / name for folder in library_folders() for name in library_names()]
    return {text for name in names if name.is_file() for text in (str(name), os.path.realpath(name))}


def command_files(programs: Sequence[str]) -> set[str]:
    """The program and the exact files (``COMMAND_FILES``) of each named command of ``programs`` (programs that a trace shows run) started from a
    system program folder, each by its name and by its real path; a library by the file that its name gives in a library folder
    (``library_folders``)."""
    started = [Path(path) for path in programs if str(Path(path).parent) in SYSTEM_PROGRAM_FOLDERS and Path(path).name in COMMAND_FILES]
    names = [str(path) for path in started]
    for paths, libraries in (COMMAND_FILES[path.name] for path in started):
        names += [*paths, *(str(folder / library) for folder in library_folders() for library in libraries if (folder / library).is_file())]
    return {text for name in names for text in (name, os.path.realpath(name))}


def shared_library(path: Path) -> bool:
    """Whether ``path`` is an installed named shared library (``library_files``): never another library, another version of one or a file of a
    folder inside a library folder."""
    return str(path) in library_files()


def trace_pids(trace: str) -> set[str]:
    """The processes and threads of the traced workload: every number that starts a line of the trace (``strace -f`` writes each call's process)."""
    return {found.group("pid") for line in trace.splitlines() if (found := PID.match(line))}


def own_cgroup() -> str:
    """The text of ``/proc/self/cgroup``: the control group of this process, which the traced workload inherits; empty where there is none."""
    path = Path("/proc/self/cgroup")
    return path.read_text() if path.is_file() else ""


def cgroup_folders(cgroup: str) -> set[Path]:
    """The folders of the control group that ``cgroup`` (a ``/proc/<pid>/cgroup`` text) names and of each group above it: under ``/sys/fs/cgroup``
    for version 2, and under each controller's folder for version 1."""
    folders: set[Path] = set()
    for line in cgroup.splitlines():
        _, controllers, group = line.split(":", 2) if line.count(":") >= 2 else ("", "", "")
        if not group.startswith("/"):
            continue
        roots = [CGROUP_ROOT / name for name in {controllers, *controllers.split(",")} if name] if controllers else [CGROUP_ROOT]
        chain = [Path(group), *Path(group).parents]
        folders |= {root / step.relative_to("/") for root in roots for step in chain}
    return folders


def kernel_file(name: str, pids: set[str], cgroup: str) -> bool:
    """Whether ``name`` is a named kernel file: one of ``KERNEL_FILES``, a named file of the folder of a process or thread of ``pids`` (or of
    ``self``), or a CPU limit file of the control group that ``cgroup`` names or of a group above it (``cgroup_folders``)."""
    if name in KERNEL_FILES:
        return True
    if process := PROCESS_FILE.fullmatch(name):
        return {process.group("pid"), process.group("tid")} - {None} <= pids
    return Path(name).name in CGROUP_FILES and Path(name).parent in cgroup_folders(cgroup)


def tool_installs(program: str) -> list[Path]:
    """The folders of the tool's own install: the exact folder of the program's real path and this run's Python install (``python_installs``),
    whose interpreter runs the Python tools. Never the folder above the program's or a share folder beside it."""
    return sorted({Path(program).resolve().parent, *python_installs()})


def system_files() -> set[str]:
    """Each exact system file (``SYSTEM_FILES``) by its name and by its real path, the real path of the standard library's ``sitecustomize.py``, which
    some systems' Python links to a settings folder, and the active virtual environment's ``pyvenv.cfg``, which its interpreter reads at start."""
    venv = [str(Path(sys.prefix) / "pyvenv.cfg")] if sys.prefix != sys.base_prefix else []
    names = [*SYSTEM_FILES, str(Path(sysconfig.get_paths()["stdlib"]) / "sitecustomize.py"), *venv]
    return {*names, *(str(Path(name).resolve()) for name in names)}


def plugin_folders(env: Mapping[str, str]) -> list[Path]:
    """Docker's plugin folders for a call with the environment ``env``: the ``cli-plugins`` folder of its settings folder (``DOCKER_CONFIG``, else
    ``.docker`` in ``HOME``) and then the system's (``SYSTEM_PLUGIN_FOLDERS``)."""
    config = env.get("DOCKER_CONFIG") or (str(Path(env["HOME"]) / ".docker") if env.get("HOME") else "")
    return [*([Path(config) / "cli-plugins"] if config else []), *(Path(folder) for folder in SYSTEM_PLUGIN_FOLDERS)]


def compose_plugin(folders: Sequence[Path]) -> set[str]:
    """The Compose plugin that Docker runs: ``docker-compose`` of the first of ``folders`` that holds it, by that name and by its real path; empty
    when none does."""
    plugin = next((folder / "docker-compose" for folder in folders if (folder / "docker-compose").is_file()), None)
    return set() if plugin is None else {str(plugin), os.path.realpath(plugin)}


def inside(name: str, folders: Sequence[Path]) -> bool:
    """Whether the file ``name`` is one of ``folders`` or inside one; the root folder holds nothing."""
    return any(Path(name).is_relative_to(folder) for folder in folders if folder != Path("/"))


def outside_reads(
    trace: str,
    places: Sequence[Path],
    program: str = sys.executable,
    *,
    env: Mapping[str, str] | None = None,
    cgroup: str | None = None,
    checkouts: Sequence[Path] = (),
) -> list[str]:
    """Each file of ``trace`` that was opened outside ``places``, the tool's install (``tool_installs``), the exact system files (``system_files``) for a
    read-only open and the null device (``DEVICE_FILES``) for any, the program and files of each named command that the trace started before it issued
    the call (``command_files``), each such file for a read-only open only,
    a process's own descriptor folder (``/proc/<its pid>/fd``) for a read-only open by that process, a new semaphore whose exclusive create the trace
    shows done (``NEW_SEMAPHORE``), for a call of ``docker`` only the Compose plugin that it runs with the environment ``env`` (``compose_plugin``,
    this process's environment by default), the installed named shared libraries (``shared_library``) and the named kernel files of the trace's
    processes and of the control group ``cgroup`` (``kernel_file``, this process's group by default). With ``checkouts`` (the execution form), only
    each file inside one of those folders (by its name or its real path), or with no absolute path, that is outside ``places``, the tool's install and
    the virtual environment's ``pyvenv.cfg``."""
    allowed = [Path(place).resolve() for place in places] + [Path(place) for place in places] + tool_installs(program)
    exact = system_files()
    calls = file_calls(trace)
    if checkouts:
        roots = [form for folder in checkouts for form in (Path(folder), Path(folder).resolve())]
        judged = [name for _, name, _, _ in calls if not Path(name).is_absolute() or inside(name, roots)]
        return [name for name in judged if name not in exact and not inside(name, allowed)]
    plugin = compose_plugin(plugin_folders(os.environ if env is None else env)) if Path(program).name == "docker" else set()
    pids, group = trace_pids(trace), own_cgroup() if cgroup is None else cgroup
    runs = [(place, name) for kind, name, _, place in calls if kind == "exec"]
    found: list[str] = []
    known: dict[int, set[str]] = {}
    for kind, name, process, place in calls:
        count = sum(1 for started, _ in runs if started <= place)
        if count not in known:
            known[count] = command_files([program for _, program in runs[:count]])
        commands = known[count]
        if (
            (kind == "read" and name in exact)
            or name in DEVICE_FILES
            or (kind in ("read", "exec") and name in plugin)
            or (kind in ("read", "exec") and name in commands)
            or (kind == "read" and process and name == f"/proc/{process}/fd")
            or (kind == "new" and NEW_SEMAPHORE.fullmatch(name))
            or kernel_file(name, pids, group)
            or shared_library(Path(name))
            or inside(name, allowed)
        ):
            continue
        found.append(name)
    return found


def runnable(program: str) -> bool:
    """Whether ``program`` (a path) is a file that may be run."""
    return Path(program).is_file() and os.access(program, os.X_OK)


def audit_trace(trace: str | None, places: Sequence[Path], program: str, env: Mapping[str, str] | None = None, checkouts: Sequence[Path] = ()) -> None:
    """Stop the call with ``ReadOutside`` when ``program`` does not exist (before the trace is read), when its trace is missing or empty, shows no
    successful ``execve`` of ``program`` (so the trace is not of this call) or shows a file opened or run outside the allowed places
    (``outside_reads``, in the execution form when ``checkouts`` names a folder)."""
    name = Path(program).name
    if not runnable(program):
        raise ReadOutside(f"{name}: the program does not exist, so the call did not start")
    if not trace or not trace.strip():
        raise ReadOutside(f"{name}: the read audit has no trace of the call")
    if os.path.realpath(program) not in executed_files(trace):
        raise ReadOutside(f"{name}: the trace shows no start of the program, so it is not a trace of the call")
    if outside := outside_reads(trace, places, program, env=env, checkouts=checkouts):
        where = "of the checkout outside the snapshot and its install" if checkouts else "outside the snapshot, its install and the system files"
        raise ReadOutside(f"{name}: opened {len(outside)} file(s) {where}: {', '.join(outside)}")


def whole_trace(trace: Path, seconds: float = AUDIT_SECONDS) -> str | None:
    """The text of the trace file once it holds the end of the program that it starts with (``+++ exited`` or ``+++ killed`` of the first line's
    process, which strace writes to the file together with the lines before it), or None when the file does not hold it ``seconds`` after the call."""
    deadline = time.monotonic() + seconds
    while True:
        text = trace.read_text(errors="replace") if trace.is_file() else ""
        first = PID.match(text)
        if first and re.search(rf"^\s*{first.group('pid')}\s+\+\+\+ (exited|killed) ", text, re.MULTILINE):
            return text
        if time.monotonic() >= deadline:
            return None
        time.sleep(0.01)


def temporary_folder(env: Mapping[str, str], places: Sequence[Path]) -> str | None:
    """The caller's ``TMPDIR`` of ``env`` when it is an existing folder inside one of the call's ``places`` (by its real path), else None."""
    given = env.get("TMPDIR")
    if not given or not Path(given).is_absolute() or not Path(given).is_dir():
        return None
    real = Path(given).resolve()
    return given if any(real.is_relative_to(Path(place).resolve()) for place in places if Path(place).resolve() != Path("/")) else None


def run_tool(
    program: str, args: Sequence[str], *, cwd: Path, env: Mapping[str, str], timeout: float, places: Sequence[Path], checkouts: Sequence[Path] = ()
) -> CompletedProcess[str]:
    """``run_command`` of a tool that reads the snapshot, with the read audit where a tracer works (``audit_trace``): a missing trace or a file opened
    outside ``places`` (with ``cwd`` and the call's own temporary folder), the tool's install and the system's files stops the call with
    ``ReadOutside``. The call ends with its program, also when a process that the program started still runs, and a trace that does not hold the
    program's end is a missing trace. A call that only reads runs once more when its trace is missing (``TRACE_FILES``), and the second loss stops
    it. A call that really runs a play or a stand-in names ``checkouts``, the work trees whose index the snapshot holds,
    and gets the execution form: only a file of those work trees outside ``places`` and the tool's install stops it, and no other file is checked (the module's
    text says which). Every call runs with ``TMPDIR`` inside its places: the caller's when it is an existing folder inside them
    (``temporary_folder``), else the call's own new temporary folder, which is gone after the call, so Python's temporary files of the tool and of the
    processes it starts stay inside. On every platform, a program that
    does not exist stops the call with ``ReadOutside`` and an environment that sets a locale beyond the character type with ``ValueError``, before any
    run."""
    name = Path(program).name
    if locales := sorted(key for key in env if key in LOCALE_NAMES or (key.startswith("LC_") and key != "LC_CTYPE")):
        raise ValueError(f"{name}: the call's environment sets a locale beyond the character type: {', '.join(locales)}")
    full = shutil.which(program, path=env.get("PATH")) if "/" not in program else str(cwd / program)
    if full is None or not runnable(full):
        raise ReadOutside(f"{name}: the program does not exist, so the call did not start")
    with tempfile.TemporaryDirectory(prefix="read_audit_") as scratch:
        temporary = Path(scratch) / "tmp"
        temporary.mkdir(mode=0o700)
        env = {**env, "TMPDIR": temporary_folder(env, [*places, cwd]) or str(temporary)}
        if TRACER is None:
            return run_command(full, args, cwd=cwd, env=env, timeout=timeout)
        for file in TRACE_FILES[:1] if checkouts else TRACE_FILES:
            trace = Path(scratch) / file
            traced = ["-c", OUTPUT_TO_FILES, str(trace), TRACER, *TRACE_OPTIONS, "-o", str(trace), "--", full, *args]
            result = run_command("/bin/sh", traced, cwd=cwd, env=env, timeout=timeout)
            result.stdout, result.stderr = (Path(f"{trace}.{stream}").read_text() for stream in ("out", "err"))
            if (whole := whole_trace(trace)) is not None:
                break
        audit_trace(whole, [*places, cwd, temporary], full, env, checkouts)
    return result

"""The one data cache of the runners' pinned public inputs (``tests/fast/data_cache.py``): a content-addressed folder that only the fill command writes,
and the run's checked copy of each file in its own folder.

Failure modes covered here (written before the code):

- A runner finds its pinned files in an agent scratch folder, a temporary folder or the repository, so the files are gone or differ on another machine. The
  configured folder refuses each of those places, also when a path reaches one through ``..``, and an unset or empty setting gives one place under the user's
  own cache folder.
- A file is taken without a check, or a check uses a second table of hashes. Every file is checked against the size and SHA-256 that ``release.json`` and
  ``candidates.tsv`` pin, and no other table exists.
- The fill: a stand-in, a short or a changed download ends under a name of the cache, a failed or interrupted download leaves something there, or a name that
  is there is replaced. The cache holds files named by their SHA-256 only (``sha256/<hex>``). Each download goes to a new folder of the fill's own, is
  checked there (size and SHA-256) and only then gets its name by a link that refuses a name that is there; the fill removes its folder, also after a failure
  or an interrupt. A name that is there and pinned is not downloaded again; one that holds other bytes is refused and kept as it is; one that appears while
  the download runs is never replaced.
- The fill writes behind a link or into a folder whose name differs only in letter case. A cache folder or ``sha256`` folder that is a link or not a folder
  refuses the fill before any read, and the ``sha256`` folder must be listed by that exact name.
- A run writes, renames, deletes or cleans anything in the cache, or judges its state: a run's error (a lookup, an open, a read, a folder
  that is missing or not a folder, a case variant of a folder) is read as absence or as a pass. A run only opens and reads a cache file; it copies each pinned
  file into its own run folder and checks size and SHA-256 on the copy. Any error at any step, and any copy that is not the pinned file, is a miss: the run
  downloads that file into its run folder and checks it there. The cache folder is byte-identical before and after every run, also a failed or interrupted one,
  and no write call of any kind reaches a path in it.
- The check of a run reads the bytes that it copied instead of the copy. The check reads the copy from the run folder.
- A copy is bound into a container whose user cannot read it, or the folder check reads an error as readable. The run gives its copies mode 0644 and its
  folders 0755; ``spark_can_read_folder`` reads every listing and every kind in full, and any error is a no.
- A test-set case file or a case that the candidate list does not hold is fetched, or its number is printed. Such a case is refused with a fixed text that holds
  no number, before anything is read or written.
- A message names a folder, a key or a case. Every refusal is one of a closed set of fixed texts.
- The reads go out signed with the owner's AWS access, or without a deadline, or for a key of a role that the publisher code does not know.
- A refused setting or an error while the setting is resolved stops a run, or is read as a cache. A run then has no cache folder and downloads.
- Two candidate rows of one case, or a row whose key names another case, give the first or the last row, or fetch another case's object. Both are refused
  with one fixed text, and nothing is fetched.
- A case of a patient that the frozen split holds out is fetched because its candidate row names a development slot. Admission follows the patient.
- Two pins of one table, a pin file that is missing, unreadable or not the release form is read as a pin, or escapes as an error with a local path. The release
  validator of the candidate code decides, and every read failure is one fixed refusal.
- An error is read as absence by a question such as ``exists`` or ``is_dir``. The cache code asks no such question (a scan of its source fails on one). The
  tests set their own umask, so no mode that they check depends on the umask of the process that runs them.
"""

from __future__ import annotations

import ast
import contextlib
import errno
import functools
import hashlib
import io
import json
import os
import pwd
import secrets
import shutil
import signal
import stat
import tempfile
import unittest
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts.ingestion.notice import Code, Notice, Subject
from scripts.project_config import ROOT
from scripts.sample import publisher
from scripts.sample.candidates import CANDIDATES_FILE, RELEASE_FILE, Candidate, read_candidates
from scripts.sample.split import is_development
from tests.fast import data_cache, run_data, run_minimal, run_registry, run_save, test_run_minimal
from tests.fast.data_cache import DataCache, DataCacheError, Pin
from tests.fast.stand_in_data_cache import fill_placement, snapshot

HOME = Path("/srv/owner")
STAND_IN = {
    "clinical_data.csv": b"caseid,subjectid\n1,2\n",
    "lab_data.csv": b"caseid,dt,name,result\n1,2,x,3\n",
    "vital_files/0001.vital": b"stand-in recording",
}


def account_home() -> Path:
    """The home folder of this account, whatever ``HOME`` says: the commit guards run the fast tests with a home inside a temporary folder, a refused place."""
    return Path(pwd.getpwuid(os.getuid()).pw_dir)


def stand_in_pin(relative: str) -> Pin:
    """The pin of a stand-in file: its own size and SHA-256, and a key made from its path."""
    if relative not in STAND_IN:
        raise DataCacheError(data_cache.NOT_PINNED)
    body = STAND_IN[relative]
    return Pin(f"vitaldb/1.0.0/{relative}", len(body), hashlib.sha256(body).hexdigest())


class Body:
    """The bytes that a stand-in read writes, whichever key it was asked for."""

    def __init__(self, body: bytes) -> None:
        self.body = body

    def __call__(self, relative: str) -> bytes:
        return self.body


class Publisher:
    """The AWS command line in front of the publisher's bucket: it keeps every call and writes the asked key's stand-in into the target."""

    def __init__(self, body: Callable[[str], bytes] | None = None, failure: BaseException | None = None) -> None:
        self.calls: list[tuple[str, list[str], dict[str, Any]]] = []
        self.body = body
        self.failure = failure

    def __call__(self, program: str, arguments: Sequence[str], **options: Any) -> SimpleNamespace:
        self.calls.append((program, list(arguments), options))
        if self.failure is not None:
            raise self.failure
        key = arguments[2].removeprefix(f"s3://{publisher.BUCKET}/")
        relative = key.removeprefix(publisher.RELEASE_PREFIX)
        Path(arguments[3]).write_bytes(self.body(relative) if self.body else STAND_IN[relative])
        return SimpleNamespace(returncode=0, stdout="", stderr="")


class ConfiguredFolder(unittest.TestCase):
    def test_no_setting_gives_the_one_folder_under_the_users_own_cache(self) -> None:
        for environ in ({}, {data_cache.ENVIRONMENT_VARIABLE: ""}):
            with self.subTest(environ=environ):
                self.assertEqual(HOME / ".cache" / "healthcare-surgical-risk-streaming" / "vitaldb", data_cache.configured_folder(environ, HOME, ()))

    def test_the_setting_names_the_folder(self) -> None:
        folder = data_cache.configured_folder({data_cache.ENVIRONMENT_VARIABLE: "/srv/vitaldb"}, HOME, ())
        self.assertEqual(Path("/srv/vitaldb"), folder)

    def test_a_relative_setting_is_refused(self) -> None:
        with self.assertRaises(DataCacheError) as caught:
            data_cache.configured_folder({data_cache.ENVIRONMENT_VARIABLE: "vitaldb"}, HOME, ())
        self.assertEqual(data_cache.REFUSED_FOLDER, caught.exception.reason)

    def test_an_agent_scratch_folder_a_temporary_folder_and_the_repository_are_refused_with_the_real_roots(self) -> None:
        # The temporary root is a synthetic folder, so that no setting of the machine (TMPDIR) decides what the refused places are.
        temporary = Path("/srv/owner/synthetic_temporary")
        refused = (
            "/private/tmp/claude-501/-Users-someone-project/0d9503a9/scratchpad/landed_cache",
            os.path.join(os.sep, "tmp", "vitaldb"),
            os.path.join(os.sep, "var", "tmp", "vitaldb"),
            os.path.join(os.sep, "var", "folders", "ab", "cdef", "T", "vitaldb"),
            "/srv/owner/work/scratchpad/vitaldb",
            "/srv/owner/.claude-501/vitaldb",
            str(temporary / "vitaldb"),
            str(temporary.resolve() / "vitaldb"),
            str(ROOT / "runs" / "vitaldb"),
            str(ROOT),
            "/srv/../tmp/vitaldb",
        )
        with mock.patch.object(tempfile, "tempdir", str(temporary)):
            for value in refused:
                with self.subTest(value=value), self.assertRaises(DataCacheError) as caught:
                    data_cache.configured_folder({data_cache.ENVIRONMENT_VARIABLE: value}, HOME)
                self.assertEqual(data_cache.REFUSED_FOLDER, caught.exception.reason)

    def test_a_home_that_lies_in_a_refused_place_refuses_the_default(self) -> None:
        with self.assertRaises(DataCacheError):
            data_cache.configured_folder({}, Path(os.sep, "tmp", "someone"))

    def test_the_default_of_the_real_environment_is_allowed(self) -> None:
        folder = data_cache.configured_folder({}, account_home())
        self.assertEqual(account_home() / ".cache" / "healthcare-surgical-risk-streaming" / "vitaldb", folder)

    def test_the_repository_of_a_worktree_and_its_main_checkout_are_both_refused_roots(self) -> None:
        roots = {str(root) for root in data_cache.refused_roots()}
        self.assertIn(str(ROOT), roots)
        if ROOT.parent.name == ".worktrees":
            self.assertIn(str(ROOT.parent.parent), roots)


@contextlib.contextmanager
def entry_kind_failure(folder: Path, name: str) -> Iterator[None]:
    """The listing of ``folder`` gives ``name`` as an entry whose kind cannot be read: every type read of it fails with an I/O error."""
    real = os.scandir

    def failing(*_: Any, **__: Any) -> bool:
        raise OSError(errno.EIO, "Input/output error")

    @contextlib.contextmanager
    def scandir(path: Any = ".") -> Iterator[Any]:
        with real(path) as entries:
            if isinstance(path, int) or Path(path) != folder:
                yield entries
                return
            yield (
                SimpleNamespace(name=entry.name, path=entry.path, is_dir=failing, is_file=failing, is_symlink=failing, stat=failing)
                if entry.name == name
                else entry
                for entry in entries
            )

    with mock.patch.object(os, "scandir", scandir):
        yield


def in_turn(*calls: Callable[[], object]) -> Callable[[], None]:
    """One step that makes each call in turn."""

    def step() -> None:
        for call in calls:
            call()

    return step


@contextlib.contextmanager
def failing_lookup(path: Path, *, times: int | None = 1) -> Iterator[list[str]]:
    """Make the lookup of the name ``path`` itself (``os.lstat`` and ``os.stat``) fail with an input/output error, the first ``times`` times or (None) every
    time; the list holds one entry for each failure."""
    failed: list[str] = []
    real_lstat, real_stat = os.lstat, os.stat

    def failing(real: Callable[..., os.stat_result]) -> Callable[..., os.stat_result]:
        def lookup(given: Any, *arguments: Any, **options: Any) -> os.stat_result:
            if not isinstance(given, int) and Path(os.fsdecode(given)) == path and (times is None or len(failed) < times):
                failed.append("EIO")
                raise OSError(errno.EIO, "Input/output error")
            return real(given, *arguments, **options)

        return lookup

    with mock.patch.object(os, "lstat", failing(real_lstat)), mock.patch.object(os, "stat", failing(real_stat)):
        yield failed


def write_stand_in(key: str, target: Path) -> None:
    """A read that writes the stand-in bytes of the key's file."""
    target.write_bytes(STAND_IN[key.removeprefix("vitaldb/1.0.0/")])


def own_umask(case: unittest.TestCase) -> None:
    """Give the test the umask 022 of its own, so that no mode that it checks depends on the umask of the process that runs it."""
    case.addCleanup(os.umask, os.umask(0o022))


WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
WRITERS = ("link", "symlink", "rename", "replace", "unlink", "remove", "rmdir", "mkdir", "makedirs", "chmod", "chown", "utime", "truncate", "mkfifo")


@contextlib.contextmanager
def no_write_reaches(folder: Path) -> Iterator[list[str]]:
    """Refuse and record every call that would write, make, rename, link, remove or change a name given by a path in ``folder``: the ``os`` calls that do,
    ``os.open`` and ``open`` with any write flag or mode, and the tree removal of ``shutil``. A read is let through."""
    calls: list[str] = []

    def inside(path: Any) -> bool:
        if not isinstance(path, (str, bytes, os.PathLike)):
            return False
        given = Path(os.fsdecode(path))
        return given == folder or folder in given.parents

    def refused(name: str) -> None:
        calls.append(name)
        raise PermissionError(errno.EPERM, "a write in the cache folder")

    def guarded(name: str, real: Callable[..., Any]) -> Callable[..., Any]:
        def call(*arguments: Any, **options: Any) -> Any:
            if any(inside(item) for item in arguments[:2]) or inside(options.get("dst")):
                refused(name)
            return real(*arguments, **options)

        return call

    real_open, real_builtin_open = os.open, open

    def opened(path: Any, flags: int, *arguments: Any, **options: Any) -> int:
        if inside(path) and flags & WRITE_FLAGS:
            refused("open for writing")
        return real_open(path, flags, *arguments, **options)

    def builtin_open(path: Any, mode: str = "r", *arguments: Any, **options: Any) -> Any:
        if inside(path) and set(mode) & set("wax+"):
            refused("open for writing")
        return real_builtin_open(path, mode, *arguments, **options)

    with contextlib.ExitStack() as patches:
        for name in WRITERS:
            patches.enter_context(mock.patch.object(os, name, guarded(name, getattr(os, name))))
        patches.enter_context(mock.patch.object(shutil, "rmtree", guarded("rmtree", shutil.rmtree)))
        patches.enter_context(mock.patch.object(os, "open", opened))
        patches.enter_context(mock.patch("builtins.open", builtin_open))
        patches.enter_context(mock.patch.object(io, "open", builtin_open))
        yield calls


class Fill(unittest.TestCase):
    """``DataCache.fill``, the only writer of the cache: ``sha256/<hex>`` names, a checked download of the fill's own and a link that refuses a name."""

    def setUp(self) -> None:
        own_umask(self)
        scratch = tempfile.TemporaryDirectory(prefix="data_cache_test_")
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name).resolve()
        self.folder = self.root / "cache"
        self.cache = DataCache(self.folder, stand_in_pin, data_cache.fetch_pinned, fill_placement(self.folder))

    def fill(self, published: Callable[..., SimpleNamespace], *relatives: str) -> None:
        with mock.patch.object(publisher, "run_command", published):
            self.cache.fill(*relatives)

    def refused(self, published: Callable[..., SimpleNamespace], reason: str, *relatives: str) -> None:
        with self.assertRaises(DataCacheError) as caught:
            self.fill(published, *relatives)
        self.assertEqual(reason, caught.exception.reason)
        for fixed in (str(self.root), "stand-in", "0001", "vitaldb/1.0.0"):
            self.assertNotIn(fixed, str(caught.exception))

    def stored(self, relative: str) -> Path:
        return self.folder / data_cache.SHA_FOLDER / stand_in_pin(relative).sha256

    def names(self) -> list[str]:
        return sorted(path.relative_to(self.folder).as_posix() for path in self.folder.rglob("*"))

    def digest_names(self, *relatives: str) -> list[str]:
        return sorted([data_cache.SHA_FOLDER, *(f"{data_cache.SHA_FOLDER}/{stand_in_pin(relative).sha256}" for relative in relatives)])

    def plant(self, relative: str, body: bytes) -> Path:
        path = self.stored(relative)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
        return path

    def test_an_empty_cache_gets_each_file_under_its_sha256_only_checked_and_readable_also_under_a_private_umask(self) -> None:
        published = Publisher()
        previous = os.umask(0o077)
        try:
            self.fill(published, "clinical_data.csv", "lab_data.csv", "vital_files/0001.vital")
        finally:
            os.umask(previous)
        self.assertEqual(self.digest_names(*STAND_IN), self.names())
        for relative, body in STAND_IN.items():
            path = self.stored(relative)
            self.assertEqual(body, path.read_bytes())
            self.assertEqual((0o644, 1), (stat.S_IMODE(path.stat().st_mode), path.stat().st_nlink))
        self.assertEqual((0o755, 0o755), tuple(stat.S_IMODE(path.stat().st_mode) for path in (self.folder, self.folder / data_cache.SHA_FOLDER)))

    def test_a_rerun_reads_nothing_and_writes_nothing(self) -> None:
        self.fill(Publisher(), "clinical_data.csv", "lab_data.csv")
        before = snapshot(self.folder)
        again = Publisher()
        self.fill(again, "clinical_data.csv", "lab_data.csv")
        self.assertEqual(([], before), (again.calls, snapshot(self.folder)))

    def test_only_the_missing_files_are_fetched(self) -> None:
        self.fill(Publisher(), "clinical_data.csv")
        published = Publisher()
        self.fill(published, "clinical_data.csv", "lab_data.csv")
        self.assertEqual(["s3://physionet-open/vitaldb/1.0.0/lab_data.csv"], [call[1][2] for call in published.calls])

    def test_every_read_is_unsigned_has_a_deadline_and_gets_no_aws_setting_of_the_caller(self) -> None:
        published = Publisher()
        with mock.patch.dict(os.environ, {"AWS_PROFILE": "owner-profile", "AWS_SECRET_ACCESS_KEY": "placeholder"}):
            self.fill(published, "clinical_data.csv", "lab_data.csv", "vital_files/0001.vital")
        self.assertEqual(3, len(published.calls))
        for program, arguments, options in published.calls:
            self.assertEqual("aws", program)
            self.assertEqual(["s3", "cp"], arguments[:2])
            self.assertIn("--no-sign-request", arguments)
            self.assertEqual(publisher.READ_TIMEOUT_SECONDS, options["timeout"])
            self.assertNotIn("AWS_PROFILE", options["env"])
            self.assertNotIn("AWS_SECRET_ACCESS_KEY", options["env"])
            self.assertEqual((os.devnull, os.devnull), (options["env"]["AWS_CONFIG_FILE"], options["env"]["AWS_SHARED_CREDENTIALS_FILE"]))

    def test_a_pinned_name_that_is_there_is_kept_and_not_fetched_and_one_with_other_bytes_is_refused_unchanged(self) -> None:
        kept = self.plant("clinical_data.csv", STAND_IN["clinical_data.csv"])
        other = self.plant("lab_data.csv", b"caseid,dt,name,result\n9,9,y,9\n")
        before = snapshot(self.folder)
        published = Publisher()
        self.fill(published, "clinical_data.csv")
        self.refused(published, data_cache.DIFFERENT, "lab_data.csv")
        self.assertEqual(([], before), (published.calls, snapshot(self.folder)))
        self.assertEqual((STAND_IN["clinical_data.csv"], b"caseid,dt,name,result\n9,9,y,9\n"), (kept.read_bytes(), other.read_bytes()))

    def test_a_name_that_is_not_a_regular_file_is_refused_unchanged(self) -> None:
        self.stored("clinical_data.csv").mkdir(parents=True)
        published = Publisher()
        self.refused(published, data_cache.NOT_A_FILE, "clinical_data.csv")
        self.assertEqual(([], True), (published.calls, self.stored("clinical_data.csv").is_dir()))

    def test_a_name_that_appears_while_the_download_runs_is_never_replaced_and_the_fill_leaves_nothing_of_its_own(self) -> None:
        planted = b"another writer's bytes"

        def body(relative: str) -> bytes:
            self.plant(relative, planted)
            return STAND_IN[relative]

        self.refused(Publisher(body), data_cache.EXISTS, "clinical_data.csv")
        self.assertEqual((planted, self.digest_names("clinical_data.csv")), (self.stored("clinical_data.csv").read_bytes(), self.names()))

    def test_the_name_is_made_by_a_link_that_refuses_a_name_that_is_there(self) -> None:
        real = os.link
        calls: list[tuple[str, str]] = []

        def link(source: Any, target: Any, *arguments: Any, **options: Any) -> None:
            calls.append((Path(os.fsdecode(source)).parent.name, os.fsdecode(target)))
            real(source, target, *arguments, **options)

        with (
            mock.patch.object(os, "link", link),
            mock.patch.object(os, "replace", side_effect=AssertionError("replace")),
            mock.patch.object(os, "rename", side_effect=AssertionError("rename")),
        ):
            self.fill(Publisher(), "clinical_data.csv")
        ((folder, target),) = calls
        self.assertTrue(folder.startswith(data_cache.FILL_PREFIX))
        self.assertEqual(stand_in_pin("clinical_data.csv").sha256, Path(target).name)

    def test_a_failed_or_different_or_interrupted_download_leaves_nothing_in_the_cache(self) -> None:
        for label, published, raised in (
            ("failed", Publisher(failure=OSError("stand-in failure")), DataCacheError),
            ("publisher", Publisher(failure=publisher.PublisherError(Notice(Code.EXIT_STATUS, subject=Subject.READING_CLINICAL, count=1))), DataCacheError),
            ("different", Publisher(Body(b"caseid\n")), DataCacheError),
            ("interrupted", Publisher(failure=KeyboardInterrupt()), KeyboardInterrupt),
        ):
            with self.subTest(download=label):
                with self.assertRaises(raised) as caught:
                    self.fill(published, "clinical_data.csv")
                if raised is DataCacheError:
                    reason = data_cache.DOWNLOAD_DIFFERENT if label == "different" else data_cache.FETCH_FAILED
                    self.assertEqual(reason, caught.exception.reason)  # type: ignore[attr-defined]
                self.assertEqual([data_cache.SHA_FOLDER], self.names())

    def test_a_file_that_the_pins_do_not_hold_is_refused_before_any_read_or_write(self) -> None:
        published = Publisher()
        self.refused(published, data_cache.NOT_PINNED, "clinical_data.csv", "vital_files/0002.vital")
        self.assertEqual(([], None), (published.calls, snapshot(self.folder)))

    def test_a_file_asked_for_twice_in_one_call_is_fetched_once(self) -> None:
        published = Publisher()
        self.fill(published, "clinical_data.csv", "clinical_data.csv")
        self.assertEqual(1, len(published.calls))

    def test_a_cache_folder_or_sha256_folder_that_is_a_link_or_not_a_folder_refuses_before_any_read_and_nothing_is_written_behind_it(self) -> None:
        elsewhere = self.root / "elsewhere"
        elsewhere.mkdir()
        cases: list[tuple[str, Callable[[], object], str]] = [
            ("cache link", lambda: self.folder.symlink_to(elsewhere), data_cache.LINK),
            ("sha256 link", in_turn(self.folder.mkdir, lambda: (self.folder / data_cache.SHA_FOLDER).symlink_to(elsewhere)), data_cache.LINK),
            ("cache file", lambda: self.folder.write_bytes(b"x"), data_cache.NOT_A_FILE),
            ("sha256 file", in_turn(self.folder.mkdir, lambda: (self.folder / data_cache.SHA_FOLDER).write_bytes(b"x")), data_cache.NOT_A_FILE),
        ]
        for label, make, reason in cases:
            with self.subTest(case=label):
                make()
                published = Publisher()
                self.refused(published, reason, "clinical_data.csv")
                self.assertEqual(([], []), (published.calls, list(elsewhere.iterdir())))
                if self.folder.is_dir() and not self.folder.is_symlink():
                    shutil.rmtree(self.folder)
                else:
                    self.folder.unlink()

    def test_a_folder_whose_name_differs_from_sha256_only_in_letter_case_is_never_written(self) -> None:
        variant = self.folder / data_cache.SHA_FOLDER.upper()
        variant.mkdir(parents=True)
        (variant / "notes.txt").write_bytes(b"the owner's notes")
        before = snapshot(variant)
        insensitive = (self.folder / data_cache.SHA_FOLDER).exists()
        published = Publisher()
        if insensitive:
            self.refused(published, data_cache.UNREADABLE, "clinical_data.csv")
            self.assertEqual([], published.calls)
        else:
            self.fill(published, "clinical_data.csv")
        self.assertEqual(before, snapshot(variant))

    def test_a_state_that_cannot_be_read_refuses_the_fill_before_any_read(self) -> None:
        real = os.lstat
        target = self.stored("clinical_data.csv")

        def lstat(path: Any, *arguments: Any, **options: Any) -> os.stat_result:
            if not isinstance(path, int) and Path(path) == target:
                raise OSError(errno.EIO, "Input/output error")
            return real(path, *arguments, **options)

        published = Publisher()
        with mock.patch.object(os, "lstat", lstat):
            self.refused(published, data_cache.UNREADABLE, "clinical_data.csv")
        self.assertEqual([], published.calls)

    def test_other_names_and_a_folder_that_a_killed_fill_left_are_kept_as_they_are(self) -> None:
        left = self.folder / f"{data_cache.FILL_PREFIX}killed"
        left.mkdir(parents=True)
        (left / "download").write_bytes(b"part of a download")
        (self.folder / "notes.txt").write_bytes(b"the owner's notes")
        before = {name: shape for name, shape in (snapshot(self.folder) or {}).items() if name != "."}
        self.fill(Publisher(), "clinical_data.csv")
        after = snapshot(self.folder) or {}
        self.assertEqual(before, {name: after[name] for name in before})

    def fill_folders(self) -> list[Path]:
        return sorted(path for path in self.folder.iterdir() if path.name.startswith(data_cache.FILL_PREFIX))

    def test_a_folder_of_the_fill_that_cannot_be_removed_is_reported_with_its_fixed_notice_beside_what_ended_the_fill(self) -> None:
        self.assertIn("manual cleanup needed", data_cache.NOT_REMOVED)
        for label, published, reasons in (
            ("linked", Publisher(), (data_cache.NOT_REMOVED,)),
            ("failed", Publisher(failure=OSError("stand-in failure")), (data_cache.FETCH_FAILED, data_cache.NOT_REMOVED)),
            ("different", Publisher(Body(b"caseid\n")), (data_cache.DOWNLOAD_DIFFERENT, data_cache.NOT_REMOVED)),
        ):
            with self.subTest(download=label):
                with (
                    mock.patch.object(shutil, "rmtree", side_effect=PermissionError(errno.EACCES, "Permission denied")),
                    self.assertRaises(DataCacheError) as caught,
                ):
                    self.fill(published, "clinical_data.csv")
                self.assertEqual((data_cache.NOT_REMOVED, reasons), (caught.exception.reason, caught.exception.reasons))
                self.assertNotIn(str(self.root), str(caught.exception))
                self.assertEqual(1, len(self.fill_folders()))
                for folder in self.fill_folders():
                    shutil.rmtree(folder)
                self.stored("clinical_data.csv").unlink(missing_ok=True)

    def test_a_folder_of_the_fill_that_cannot_be_removed_after_an_interrupt_adds_the_fixed_notice_to_the_interrupt(self) -> None:
        with (
            mock.patch.object(shutil, "rmtree", side_effect=PermissionError(errno.EACCES, "Permission denied")),
            self.assertRaises(KeyboardInterrupt) as caught,
        ):
            self.fill(Publisher(failure=KeyboardInterrupt()), "clinical_data.csv")
        self.assertEqual([data_cache.NOT_REMOVED], caught.exception.__notes__)
        self.assertEqual(1, len(self.fill_folders()))

    def test_an_interrupt_at_once_after_or_before_the_fill_makes_its_folder_leaves_nothing_and_reads_nothing(self) -> None:
        # The interrupt is the signal of Ctrl-C under Python's own handler, whatever handler an earlier test left.
        self.addCleanup(signal.signal, signal.SIGINT, signal.signal(signal.SIGINT, signal.default_int_handler))
        real = os.mkdir
        for when in ("after", "before"):
            made: list[Path] = []

            def mkdir(path: Any, *arguments: Any, when: str = when, made: list[Path] = made, **options: Any) -> None:
                given = Path(os.fsdecode(path))
                owned = given.parent == self.folder and given.name.startswith(data_cache.FILL_PREFIX)
                if owned and when == "before":
                    made.append(given)
                    raise KeyboardInterrupt
                real(path, *arguments, **options)
                if owned:
                    made.append(given)
                    signal.raise_signal(signal.SIGINT)

            with self.subTest(interrupt=when):
                published = Publisher()
                with mock.patch.object(os, "mkdir", mkdir), self.assertRaises(KeyboardInterrupt) as caught:
                    self.fill(published, "clinical_data.csv")
                self.assertEqual(1, len(made))
                self.assertFalse(os.path.lexists(made[0]))
                self.assertEqual(([], [data_cache.SHA_FOLDER], []), (published.calls, self.names(), getattr(caught.exception, "__notes__", [])))

    def default_interrupts(self) -> None:
        """The interrupt is the signal of Ctrl-C under Python's own handler, whatever handler an earlier test left."""
        self.addCleanup(signal.signal, signal.SIGINT, signal.signal(signal.SIGINT, signal.default_int_handler))

    def test_an_interrupt_that_comes_before_the_mkdir_of_a_name_that_is_there_keeps_that_name(self) -> None:
        self.default_interrupts()
        token = "8" * 32
        existing = self.folder / f"{data_cache.FILL_PREFIX}{token}"
        existing.mkdir(parents=True)
        (existing / "marker").write_bytes(b"an earlier fill")
        real = os.mkdir

        def mkdir(path: Any, *arguments: Any, **options: Any) -> None:
            if Path(os.fsdecode(path)) == existing:
                signal.raise_signal(signal.SIGINT)
            real(path, *arguments, **options)

        published = Publisher()
        with (
            mock.patch.object(secrets, "token_hex", return_value=token),
            mock.patch.object(os, "mkdir", mkdir),
            self.assertRaises(KeyboardInterrupt),
        ):
            self.fill(published, "clinical_data.csv")
        self.assertEqual((b"an earlier fill", []), ((existing / "marker").read_bytes(), published.calls))

    def test_an_interrupt_that_comes_when_the_cleanup_begins_is_held_until_the_fill_folder_is_removed(self) -> None:
        self.default_interrupts()
        real = shutil.rmtree
        interrupted: list[str] = []

        def rmtree(path: Any, *arguments: Any, **options: Any) -> None:
            if Path(os.fsdecode(path)).name.startswith(data_cache.FILL_PREFIX) and not interrupted:
                interrupted.append("SIGINT")
                signal.raise_signal(signal.SIGINT)
            real(path, *arguments, **options)

        for label, published in (("after a link", Publisher()), ("after a failed download", Publisher(failure=OSError("stand-in failure")))):
            interrupted.clear()
            with self.subTest(cleanup=label), mock.patch.object(shutil, "rmtree", rmtree), self.assertRaises(KeyboardInterrupt):
                self.fill(published, "clinical_data.csv")
            self.assertEqual((["SIGINT"], []), (interrupted, self.fill_folders()))
            self.stored("clinical_data.csv").unlink(missing_ok=True)

    def test_a_fill_folder_that_its_mkdir_did_not_make_is_never_removed(self) -> None:
        real = os.mkdir
        removed: list[str] = []

        def mkdir(path: Any, *arguments: Any, **options: Any) -> None:
            if Path(os.fsdecode(path)).name.startswith(data_cache.FILL_PREFIX):
                raise FileExistsError(errno.EEXIST, "File exists")
            real(path, *arguments, **options)

        with mock.patch.object(os, "mkdir", mkdir), mock.patch.object(shutil, "rmtree", lambda path, *_, **__: removed.append(os.fsdecode(path))):
            self.refused(Publisher(), data_cache.FETCH_FAILED, "clinical_data.csv")
        self.assertEqual([], removed)

    def test_the_fill_folder_is_a_new_name_of_its_own_in_the_cache_folder_made_private(self) -> None:
        real = os.mkdir
        made: list[tuple[Path, int]] = []

        def mkdir(path: Any, mode: int = 0o777, *arguments: Any, **options: Any) -> None:
            given = Path(os.fsdecode(path))
            if given.name.startswith(data_cache.FILL_PREFIX):
                made.append((given, mode))
            real(path, mode, *arguments, **options)

        with mock.patch.object(os, "mkdir", mkdir):
            self.fill(Publisher(), "clinical_data.csv", "lab_data.csv")
        self.assertEqual([self.folder, self.folder], [path.parent for path, _ in made])
        self.assertEqual([0o700, 0o700], [mode for _, mode in made])
        self.assertNotEqual(made[0][0], made[1][0])
        self.assertEqual([], self.fill_folders())


class Stage(unittest.TestCase):
    """``DataCache.stage``, the run's side: copy each pinned file from ``sha256/<hex>`` into the run's folder, check the copy, and download any miss there."""

    def setUp(self) -> None:
        own_umask(self)
        scratch = tempfile.TemporaryDirectory(prefix="data_cache_stage_")
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name).resolve()
        self.folder = self.root / "cache"
        self.run_folder = self.root / "run"
        self.run_folder.mkdir(mode=0o700)
        self.asked: list[str] = []
        self.body: Callable[[str], bytes] = lambda relative: STAND_IN[relative]
        # The placement of a run whose temporary root is the test's folder.
        self.writes = data_cache.Placement(self.folder, self.folder, self.root, None)
        self.cache = DataCache(self.folder, stand_in_pin, self.download, self.writes)

    def download(self, key: str, target: Path) -> None:
        relative = key.removeprefix("vitaldb/1.0.0/")
        self.asked.append(relative)
        target.write_bytes(self.body(relative))

    def fill(self) -> None:
        DataCache(self.folder, stand_in_pin, write_stand_in, fill_placement(self.folder)).fill(*STAND_IN)

    def stored(self, relative: str) -> Path:
        return self.folder / data_cache.SHA_FOLDER / stand_in_pin(relative).sha256

    @contextlib.contextmanager
    def untouched(self) -> Iterator[None]:
        """The cache folder is byte-identical after the block, and no write call reached it while the block ran."""
        before = snapshot(self.folder)
        with no_write_reaches(self.folder) as calls:
            yield
        self.assertEqual(([], before), (calls, snapshot(self.folder)))

    def staged(self, *relatives: str) -> dict[str, str]:
        with self.untouched():
            return self.cache.stage(self.run_folder, *relatives)

    def copies_are_pinned(self, *relatives: str) -> None:
        for relative in relatives:
            path = self.run_folder / relative
            self.assertEqual((STAND_IN[relative], 0o644, 1), (path.read_bytes(), stat.S_IMODE(path.stat().st_mode), path.stat().st_nlink))

    def test_a_filled_cache_gives_each_file_by_a_checked_copy_in_the_run_folder_and_downloads_nothing(self) -> None:
        self.fill()
        previous = os.umask(0o077)
        try:
            came = self.staged(*STAND_IN)
        finally:
            os.umask(previous)
        self.assertEqual(({relative: data_cache.FROM_CACHE for relative in STAND_IN}, []), (came, self.asked))
        self.copies_are_pinned(*STAND_IN)
        self.assertEqual(0o755, stat.S_IMODE((self.run_folder / "vital_files").stat().st_mode))
        self.assertEqual(1, self.stored("clinical_data.csv").stat().st_nlink)

    def test_a_cache_that_is_missing_or_unset_or_empty_is_a_miss_and_each_file_is_downloaded_into_the_run_folder(self) -> None:
        cases: list[tuple[str, Callable[[], object]]] = [
            ("missing", lambda: None),
            ("unset", lambda: setattr(self.cache, "folder", None)),
            ("empty", lambda: (self.folder / data_cache.SHA_FOLDER).mkdir(parents=True)),
        ]
        for label, make in cases:
            with self.subTest(cache=label):
                make()
                self.asked.clear()
                for path in self.run_folder.iterdir():
                    shutil.rmtree(path) if path.is_dir() else path.unlink()
                came = self.staged(*STAND_IN)
                self.assertEqual(({relative: data_cache.DOWNLOADED for relative in STAND_IN}, sorted(STAND_IN)), (came, sorted(self.asked)))
                self.copies_are_pinned(*STAND_IN)
        self.assertFalse((self.folder / "vital_files").exists())

    def test_each_cache_file_that_is_not_the_pinned_file_is_a_miss_and_is_kept_as_it_is(self) -> None:
        pinned = STAND_IN["clinical_data.csv"]
        elsewhere = self.root / "elsewhere.csv"
        elsewhere.write_bytes(pinned)
        cases: list[tuple[str, Callable[[Path], object]]] = [
            ("corrupted", lambda path: path.write_bytes(bytes([pinned[0] ^ 1]) + pinned[1:])),
            ("truncated", lambda path: path.write_bytes(pinned[:-1])),
            ("longer", lambda path: path.write_bytes(pinned + b"9")),
            ("empty", lambda path: path.write_bytes(b"")),
            ("folder", lambda path: path.mkdir()),
            ("link to the pinned bytes", lambda path: path.symlink_to(elsewhere)),
            ("dangling link", lambda path: path.symlink_to(self.root / "absent")),
            ("pipe", lambda path: os.mkfifo(path)),
        ]
        for label, make in cases:
            with self.subTest(cache=label):
                shutil.rmtree(self.folder, ignore_errors=True)
                (self.folder / data_cache.SHA_FOLDER).mkdir(parents=True)
                make(self.stored("clinical_data.csv"))
                (self.run_folder / "clinical_data.csv").unlink(missing_ok=True)
                self.asked.clear()
                self.assertEqual({"clinical_data.csv": data_cache.DOWNLOADED}, self.staged("clinical_data.csv"))
                self.assertEqual(["clinical_data.csv"], self.asked)
                self.copies_are_pinned("clinical_data.csv")

    def test_a_cache_or_sha256_path_that_is_not_a_folder_or_a_folder_that_differs_only_in_letter_case_is_a_miss(self) -> None:
        cases: list[tuple[str, Callable[[], object]]] = [
            ("cache file", lambda: self.folder.write_bytes(b"x")),
            ("sha256 file", in_turn(self.folder.mkdir, lambda: (self.folder / data_cache.SHA_FOLDER).write_bytes(b"x"))),
            ("case variant", self.variant),
        ]
        for label, make in cases:
            with self.subTest(cache=label):
                make()
                (self.run_folder / "clinical_data.csv").unlink(missing_ok=True)
                self.asked.clear()
                self.assertEqual({"clinical_data.csv": data_cache.DOWNLOADED}, self.staged("clinical_data.csv"))
                self.copies_are_pinned("clinical_data.csv")
                shutil.rmtree(self.folder) if self.folder.is_dir() else self.folder.unlink()

    def variant(self) -> None:
        """A ``SHA256`` folder beside no ``sha256`` folder whose file under the pinned digest holds other bytes: on a case-insensitive volume a lookup of
        ``sha256`` reaches it."""
        variant = self.folder / data_cache.SHA_FOLDER.upper()
        variant.mkdir(parents=True)
        (variant / stand_in_pin("clinical_data.csv").sha256).write_bytes(b"other bytes of the same name")

    def test_each_error_while_the_cache_is_read_is_a_miss_and_a_download(self) -> None:
        self.fill()
        stored = self.stored("clinical_data.csv")
        real_open, real_read = os.open, os.read
        opened: set[int] = set()

        def failing_open(path: Any, *arguments: Any, **options: Any) -> int:
            if Path(os.fsdecode(path)) == stored:
                raise OSError(errno.EIO, "Input/output error")
            return real_open(path, *arguments, **options)

        def watched_open(path: Any, *arguments: Any, **options: Any) -> int:
            descriptor = real_open(path, *arguments, **options)
            if Path(os.fsdecode(path)) == stored:
                opened.add(descriptor)
            return descriptor

        failed: set[int] = set()

        def read_then_fail(descriptor: int, size: int) -> bytes:
            if descriptor in opened:
                opened.discard(descriptor)
                failed.add(descriptor)
                return real_read(descriptor, 1)
            if descriptor in failed:
                failed.discard(descriptor)
                raise OSError(errno.EIO, "Input/output error")
            return real_read(descriptor, size)

        def closed(descriptor: int, real_close: Callable[[int], None] = os.close) -> None:
            opened.discard(descriptor)
            failed.discard(descriptor)
            real_close(descriptor)

        cases: list[tuple[str, list[contextlib.AbstractContextManager[object]]]] = [
            ("open", [mock.patch.object(os, "open", failing_open)]),
            ("read", [mock.patch.object(os, "open", watched_open), mock.patch.object(os, "read", read_then_fail), mock.patch.object(os, "close", closed)]),
        ]

        for label, patches in cases:
            with self.subTest(error=label), contextlib.ExitStack() as stack:
                (self.run_folder / "clinical_data.csv").unlink(missing_ok=True)
                self.asked.clear()
                before = snapshot(self.folder)
                for patch in patches:
                    stack.enter_context(patch)
                came = self.cache.stage(self.run_folder, "clinical_data.csv")
                stack.close()
                self.assertEqual(({"clinical_data.csv": data_cache.DOWNLOADED}, ["clinical_data.csv"]), (came, self.asked))
                self.assertEqual(before, snapshot(self.folder))
                self.copies_are_pinned("clinical_data.csv")

    def test_the_check_reads_the_copy_and_not_the_bytes_that_the_run_read(self) -> None:
        self.fill()
        real = os.write

        def bent(descriptor: int, data: Any) -> int:
            written = real(descriptor, b"X" + bytes(data)[1:])
            return written

        with mock.patch.object(os, "write", bent):
            came = self.staged("clinical_data.csv")
        self.assertEqual(({"clinical_data.csv": data_cache.DOWNLOADED}, ["clinical_data.csv"]), (came, self.asked))
        self.copies_are_pinned("clinical_data.csv")

    def test_a_failed_or_different_download_is_a_fixed_refusal_and_the_cache_is_unchanged(self) -> None:
        def failing(key: str, target: Path) -> None:
            raise OSError("stand-in failure")

        (self.folder / data_cache.SHA_FOLDER).mkdir(parents=True)
        for label, fetch, reason in (
            ("failed", failing, data_cache.FETCH_FAILED),
            ("different", lambda key, target: target.write_bytes(b"other"), data_cache.DOWNLOAD_DIFFERENT),
        ):
            with self.subTest(download=label), self.untouched(), self.assertRaises(DataCacheError) as caught:
                DataCache(self.folder, stand_in_pin, fetch, self.writes).stage(self.run_folder / label, "clinical_data.csv")
            self.assertEqual(reason, caught.exception.reason)
            self.assertNotIn(str(self.root), str(caught.exception))

    def test_an_interrupted_copy_or_download_leaves_the_cache_unchanged(self) -> None:
        self.fill()
        self.stored("lab_data.csv").write_bytes(b"other bytes")
        real_read = os.read

        def interrupted_read(descriptor: int, size: int) -> bytes:
            raise KeyboardInterrupt

        def interrupted_fetch(key: str, target: Path) -> None:
            target.write_bytes(b"part")
            raise KeyboardInterrupt

        for label, patch, cache, relative in (
            ("copy", mock.patch.object(os, "read", interrupted_read), self.cache, "clinical_data.csv"),
            ("download", mock.patch.object(os, "read", real_read), DataCache(self.folder, stand_in_pin, interrupted_fetch, self.writes), "lab_data.csv"),
        ):
            with self.subTest(interrupted=label), self.untouched(), patch, self.assertRaises(KeyboardInterrupt):
                cache.stage(self.run_folder / label, relative)

    def test_a_run_folder_inside_the_cache_or_holding_it_is_refused_before_anything_is_read_or_written(self) -> None:
        self.fill()
        link = self.root / "link"
        link.symlink_to(self.folder)
        landing = self.folder / "landing"
        landing.mkdir()
        below = self.root / "below"
        below.symlink_to(landing)
        variant = self.root / self.folder.name.upper()
        cases = [
            ("through a link below the cache root", below / "run"),
            ("through a link below the cache root and a parent name", below / ".." / "run"),
            ("the cache itself", self.folder),
            ("inside the cache", self.folder / "run"),
            ("inside its sha256 folder", self.folder / data_cache.SHA_FOLDER / "run"),
            ("through a link", link / "run"),
            ("holding the cache", self.root),
            ("through a parent name", self.run_folder / ".." / "cache" / "run"),
        ]
        if os.path.lexists(variant):
            cases.append(("a letter-case variant of the cache", variant / "run"))
        for label, run_folder in cases:
            with self.subTest(run_folder=label):
                before = snapshot(self.root)
                with self.untouched(), self.assertRaises(DataCacheError) as caught:
                    self.cache.stage(run_folder, "clinical_data.csv")
                self.assertEqual((data_cache.OVERLAP, [], before), (caught.exception.reason, self.asked, snapshot(self.root)))

    def test_a_cache_that_lies_in_the_run_folder_through_a_link_is_refused_before_anything_is_read_or_written(self) -> None:
        middle = self.run_folder / "middle"
        middle.mkdir()
        alias = self.root / "alias"
        alias.symlink_to(middle)
        aliased = DataCache(alias / "cache", stand_in_pin, self.download, data_cache.Placement(alias / "cache", alias / "cache", self.root, None))
        DataCache(alias / "cache", stand_in_pin, write_stand_in, fill_placement(alias / "cache")).fill("clinical_data.csv")
        before = snapshot(self.root)
        with self.assertRaises(DataCacheError) as caught:
            aliased.stage(self.run_folder, "clinical_data.csv")
        self.assertEqual((data_cache.OVERLAP, [], before), (caught.exception.reason, self.asked, snapshot(self.root)))

    def test_a_place_that_cannot_be_looked_up_while_the_overlap_is_checked_refuses_before_anything_is_read_or_written(self) -> None:
        self.fill()
        for label, path in (("cache folder", self.folder), ("run folder", self.run_folder), ("folder above both", self.root)):
            with self.subTest(lookup=label):
                with self.untouched(), failing_lookup(path, times=None), self.assertRaises(DataCacheError) as caught:
                    self.cache.stage(self.run_folder, "clinical_data.csv")
                self.assertEqual((data_cache.OVERLAP, [], []), (caught.exception.reason, self.asked, list(self.run_folder.iterdir())))

    def test_a_run_folder_beside_the_cache_whose_name_begins_with_the_caches_name_is_apart(self) -> None:
        self.fill()
        beside = self.root / f"{self.folder.name}_run"
        self.assertEqual({"clinical_data.csv": data_cache.FROM_CACHE}, self.cache.stage(beside, "clinical_data.csv"))

    def test_a_name_that_is_not_pinned_is_refused_before_anything_is_read_or_written(self) -> None:
        self.fill()
        with self.untouched(), self.assertRaises(DataCacheError) as caught:
            self.cache.stage(self.run_folder, "clinical_data.csv", "vital_files/0002.vital")
        self.assertEqual((data_cache.NOT_PINNED, [], []), (caught.exception.reason, self.asked, list(self.run_folder.iterdir())))

    def test_a_pin_whose_sha256_is_not_64_lowercase_hexadecimal_digits_is_refused_before_anything_is_read_or_written(self) -> None:
        self.fill()
        for digest in (f"../{stand_in_pin('clinical_data.csv').sha256}", stand_in_pin("clinical_data.csv").sha256.upper(), "", "0" * 63):
            bent = Pin("vitaldb/1.0.0/clinical_data.csv", len(STAND_IN["clinical_data.csv"]), digest)
            cache = DataCache(self.folder, functools.partial(lambda pin, _: pin, bent), self.download, self.writes)
            calls: list[tuple[str, Callable[[], object]]] = [
                ("stage", functools.partial(cache.stage, self.run_folder / "bent", "clinical_data.csv")),
                ("fill", functools.partial(cache.fill, "clinical_data.csv")),
            ]
            for label, call in calls:
                with self.subTest(digest=digest, call=label), self.untouched(), self.assertRaises(DataCacheError) as caught:
                    call()
                self.assertEqual((data_cache.PIN_UNREADABLE, []), (caught.exception.reason, self.asked))
        self.assertFalse((self.run_folder / "bent").exists())

    def test_a_file_asked_for_twice_is_staged_once(self) -> None:
        self.assertEqual({"clinical_data.csv": data_cache.DOWNLOADED}, self.staged("clinical_data.csv", "clinical_data.csv"))
        self.assertEqual(["clinical_data.csv"], self.asked)


class RunCache(unittest.TestCase):
    """``stage_configured``: a run's staging, from the cache of its placement, answers and never raises."""

    def test_stage_configured_gives_where_each_file_came_from_or_none_and_never_raises(self) -> None:
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="data_cache_configured_"))).resolve()

        def failing(key: str, target: Path) -> None:
            raise OSError("stand-in failure")

        def fetched(key: str, target: Path) -> None:
            target.write_bytes(STAND_IN[key.removeprefix("vitaldb/1.0.0/")])

        for label, cache, relatives, expected in (
            ("download", DataCache(scratch / "cache", stand_in_pin, fetched), ("clinical_data.csv",), {"clinical_data.csv": data_cache.DOWNLOADED}),
            ("failed", DataCache(scratch / "cache", stand_in_pin, failing), ("clinical_data.csv",), None),
            ("not pinned", DataCache(scratch / "cache", stand_in_pin, fetched), ("vital_files/0002.vital",), None),
            ("inside the cache", DataCache(scratch, stand_in_pin, fetched), ("clinical_data.csv",), None),
        ):
            run_folder = scratch / label
            run_folder.mkdir()
            data_cache.admit(run_folder, data_cache.place())

            def of_the_run(placement: data_cache.Placement, cache: DataCache = cache) -> DataCache:
                return DataCache(cache.folder, cache.pin_for, cache.fetch, placement)

            with self.subTest(case=label), mock.patch.object(data_cache, "run_cache", of_the_run):
                self.assertEqual(expected, data_cache.stage_configured(run_folder, *relatives))


class SparkReadableFolder(unittest.TestCase):
    """``spark_can_read_folder``: the run folder that a container reads is listed in full, with the kind of every entry, and any error is a no."""

    def setUp(self) -> None:
        own_umask(self)
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="data_cache_readable_"))).resolve() / "stage"
        (self.folder / "inner").mkdir(parents=True)
        for path in (self.folder, self.folder / "inner"):
            path.chmod(0o755)
        for path in (self.folder / "clinical_data.csv", self.folder / "inner" / "0001.vital"):
            path.write_bytes(b"x")
            path.chmod(0o644)

    def test_a_folder_of_readable_folders_and_files_is_readable(self) -> None:
        self.assertTrue(data_cache.spark_can_read_folder(self.folder))

    def test_a_file_or_folder_that_the_spark_user_cannot_read_or_a_link_is_a_no(self) -> None:
        cases: list[tuple[str, Callable[[], object], Callable[[], object]]] = [
            ("file", lambda: (self.folder / "inner" / "0001.vital").chmod(0o600), lambda: (self.folder / "inner" / "0001.vital").chmod(0o644)),
            ("folder", lambda: (self.folder / "inner").chmod(0o700), lambda: (self.folder / "inner").chmod(0o755)),
            ("link", lambda: (self.folder / "link").symlink_to(self.folder / "clinical_data.csv"), lambda: (self.folder / "link").unlink()),
        ]
        for label, make, undo in cases:
            with self.subTest(case=label):
                make()
                self.assertFalse(data_cache.spark_can_read_folder(self.folder))
                undo()

    def test_an_entry_whose_kind_cannot_be_read_or_a_listing_that_fails_is_a_no(self) -> None:
        for folder, name in ((self.folder, "clinical_data.csv"), (self.folder, "inner"), (self.folder / "inner", "0001.vital")):
            with self.subTest(folder=folder.name, name=name), entry_kind_failure(folder, name):
                self.assertFalse(data_cache.spark_can_read_folder(self.folder))
        real = os.scandir

        def failing(path: Any = ".") -> Any:
            if not isinstance(path, int) and Path(path) == self.folder / "inner":
                raise OSError(errno.EIO, "Input/output error")
            return real(path)

        with mock.patch.object(os, "scandir", failing):
            self.assertFalse(data_cache.spark_can_read_folder(self.folder))


class SparkReader(unittest.TestCase):
    """The Spark user of the containers (uid 10100, group 10100, and a group that its service can add) reads a file or lists a folder under the Linux rule:
    the owner's bits when it owns the file, else the group's bits when it is in the file's group, else the other bits; a folder needs read and execute."""

    def readable(self, kind: int, mode: int, uid: int, gid: int) -> bool:
        return data_cache.spark_can_read(SimpleNamespace(st_mode=kind | mode, st_uid=uid, st_gid=gid))

    def test_the_owner_bits_decide_for_the_spark_user_as_owner(self) -> None:
        self.assertEqual((True, False), (self.readable(stat.S_IFREG, 0o400, 10100, 5), self.readable(stat.S_IFREG, 0o044, 10100, 10100)))

    def test_the_group_bits_decide_for_the_spark_group_and_the_other_bits_do_not_stand_in_for_them(self) -> None:
        self.assertEqual((True, False), (self.readable(stat.S_IFREG, 0o640, 1000, 10100), self.readable(stat.S_IFREG, 0o604, 1000, 10100)))

    def test_a_group_that_a_service_can_add_needs_both_its_bits_and_the_other_bits(self) -> None:
        cases = {0o644: True, 0o604: False, 0o640: False, 0o600: False, 0o444: True}
        self.assertEqual(cases, {mode: self.readable(stat.S_IFREG, mode, 1000, 20107) for mode in cases})

    def test_a_folder_needs_read_and_execute(self) -> None:
        cases = {0o755: True, 0o744: False, 0o711: False, 0o700: False, 0o750: False}
        self.assertEqual(cases, {mode: self.readable(stat.S_IFDIR, mode, 1000, 20) for mode in cases})


class RealPins(unittest.TestCase):
    """The pins of the real cache come from the tracked release and candidate files: no second table of hashes exists."""

    def test_the_tables_are_the_pins_of_the_release_file(self) -> None:
        release = json.loads(RELEASE_FILE.read_text())
        by_key = {table["key"]: table for table in release["tables"]}
        for relative, key in (("clinical_data.csv", publisher.CLINICAL_KEY), ("lab_data.csv", publisher.LAB_KEY)):
            pin = data_cache.real_pin(relative)
            self.assertEqual((key, by_key[key]["size_bytes"], by_key[key]["sha256"]), (pin.key, pin.size_bytes, pin.sha256))

    def test_a_recording_is_the_pin_of_a_development_candidate_and_a_test_case_is_refused_without_its_number(self) -> None:
        candidates = read_candidates(CANDIDATES_FILE)
        development = [item for item in candidates if not item.slot.endswith("_test")]
        test = [item for item in candidates if item.slot.endswith("_test")]
        self.assertTrue(development and test)
        for item in development:
            pin = data_cache.real_pin(data_cache.recording(item.case))
            self.assertEqual((item.key, item.size_bytes, item.sha256), (pin.key, pin.size_bytes, pin.sha256))
        for item in test:
            with self.subTest(slot=item.slot), self.assertRaises(DataCacheError) as caught:
                data_cache.real_pin(data_cache.recording(item.case))
            self.assertEqual(data_cache.NOT_PINNED, caught.exception.reason)
            self.assertNotIn(f"{item.case}", str(caught.exception))

    def test_admission_follows_the_patient_and_not_the_slot_label(self) -> None:
        test_patient = next(patient for patient in range(1, 100000) if not is_development(patient))
        development_patient = next(patient for patient in range(1, 100000) if is_development(patient))
        body = hashlib.sha256(b"stand-in").hexdigest()
        held_out = Candidate(7001, test_patient, "vitaldb/1.0.0/vital_files/7001.vital", 8, body, False, "short_development")
        kept = Candidate(7002, development_patient, "vitaldb/1.0.0/vital_files/7002.vital", 8, body, False, "short_development")
        slot_test = Candidate(7003, development_patient, "vitaldb/1.0.0/vital_files/7003.vital", 8, body, False, "long_test")
        with mock.patch.object(data_cache, "read_candidates", lambda _: [held_out, kept, slot_test]):
            self.assertEqual(kept.key, data_cache.real_pin(data_cache.recording(7002)).key)
            for case in (7001, 7003):
                with self.subTest(case=case), self.assertRaises(DataCacheError) as caught:
                    data_cache.real_pin(data_cache.recording(case))
                self.assertEqual(data_cache.NOT_PINNED, caught.exception.reason)
                self.assertNotIn(str(case), str(caught.exception))

    def development_row(self, case: int, key_case: int, body: bytes) -> Candidate:
        patient = next(patient for patient in range(1, 100000) if is_development(patient))
        return Candidate(
            case, patient, f"vitaldb/1.0.0/vital_files/{key_case:04d}.vital", len(body), hashlib.sha256(body).hexdigest(), False, "short_development"
        )

    def test_two_rows_of_one_case_are_refused_whichever_comes_first(self) -> None:
        first, second = self.development_row(7002, 7002, b"stand-in"), self.development_row(7002, 7002, b"another stand-in")
        for rows in ([first, second], [second, first]):
            with self.subTest(first=rows[0].size_bytes), mock.patch.object(data_cache, "read_candidates", lambda _, held=rows: held):
                with self.assertRaises(DataCacheError) as caught:
                    data_cache.real_pin(data_cache.recording(7002))
                self.assertEqual(data_cache.PIN_UNREADABLE, caught.exception.reason)

    def test_a_row_whose_key_names_another_case_is_refused_and_nothing_is_fetched(self) -> None:
        rows = [self.development_row(7002, 7004, b"stand-in")]
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="data_cache_key_"))).resolve()
        asked: list[str] = []
        with mock.patch.object(data_cache, "read_candidates", lambda _: rows), self.assertRaises(DataCacheError) as caught:
            DataCache(scratch / "cache", fetch=lambda key, _: asked.append(key), placement=fill_placement(scratch / "cache")).fill(data_cache.recording(7002))
        self.assertEqual((data_cache.PIN_UNREADABLE, []), (caught.exception.reason, asked))

    def test_the_one_row_of_a_case_gives_the_key_of_that_case(self) -> None:
        rows = [self.development_row(7002, 7002, b"stand-in"), self.development_row(7004, 7004, b"another stand-in")]
        with mock.patch.object(data_cache, "read_candidates", lambda _: rows):
            self.assertEqual("vitaldb/1.0.0/vital_files/7002.vital", data_cache.real_pin(data_cache.recording(7002)).key)

    def release_with(self, change: Callable[[dict[str, Any]], None]) -> Path:
        scratch = tempfile.TemporaryDirectory(prefix="data_cache_release_")
        self.addCleanup(scratch.cleanup)
        release = json.loads(RELEASE_FILE.read_text())
        change(release)
        path = Path(scratch.name) / "release.json"
        path.write_text(json.dumps(release))
        return path

    def refused_pin(self, path: Path, relative: str) -> None:
        with mock.patch.object(data_cache, "RELEASE_FILE", path), self.assertRaises(DataCacheError) as caught:
            data_cache.real_pin(relative)
        self.assertEqual(data_cache.PIN_UNREADABLE, caught.exception.reason)
        self.assertNotIn(str(path.parent), str(caught.exception))
        self.assertNotIn("release", str(caught.exception).replace(data_cache.PIN_UNREADABLE, ""))

    def test_two_pins_of_one_table_are_refused_by_the_release_validator_for_either_table(self) -> None:
        def second_lab(release: dict[str, Any]) -> None:
            lab = next(table for table in release["tables"] if table["key"] == publisher.LAB_KEY)
            release["tables"].append({**lab, "sha256": "0" * 64})

        path = self.release_with(second_lab)
        for relative in ("clinical_data.csv", "lab_data.csv"):
            with self.subTest(relative=relative):
                self.refused_pin(path, relative)

    def test_a_pin_file_that_is_missing_unreadable_or_not_the_release_form_is_one_fixed_refusal(self) -> None:
        path = self.release_with(lambda release: None)
        missing = path.parent / "absent.json"
        for relative in ("clinical_data.csv", "lab_data.csv"):
            with self.subTest(relative=relative, kind="missing"):
                self.refused_pin(missing, relative)
        path.write_text("{not json")
        self.refused_pin(path, "clinical_data.csv")
        path.write_bytes(b"\xff\xfe")
        self.refused_pin(path, "clinical_data.csv")
        path.write_text("[]")
        self.refused_pin(path, "clinical_data.csv")
        path.write_text(json.dumps({"tables": "x"}))
        self.refused_pin(path, "lab_data.csv")

    def test_a_candidate_file_that_is_missing_or_malformed_is_one_fixed_refusal_with_no_path(self) -> None:
        scratch = tempfile.TemporaryDirectory(prefix="data_cache_candidates_")
        self.addCleanup(scratch.cleanup)
        for text in (None, "not\ta\tcandidate\tfile\n"):
            path = Path(scratch.name) / "candidates.tsv"
            if text is not None:
                path.write_text(text)
            with self.subTest(text=text), mock.patch.object(data_cache, "CANDIDATES_FILE", path), self.assertRaises(DataCacheError) as caught:
                data_cache.real_pin(data_cache.recording(908))
            self.assertEqual(data_cache.PIN_UNREADABLE, caught.exception.reason)
            self.assertNotIn(scratch.name, str(caught.exception))

    def test_other_names_are_not_pinned(self) -> None:
        for relative in (
            "SHA256SUMS.txt",
            "../clinical_data.csv",
            "vital_files/../lab_data.csv",
            "vital_files/99999.vital",
            "vital_files/abcd.vital",
            "/clinical_data.csv",
            "",
        ):
            with self.subTest(relative=relative), self.assertRaises(DataCacheError) as caught:
                data_cache.real_pin(relative)
            self.assertEqual(data_cache.NOT_PINNED, caught.exception.reason)

    def test_the_default_fetch_reads_each_pinned_kind_through_the_publisher_code(self) -> None:
        published = Publisher(lambda _: b"x")
        candidate = next(item for item in read_candidates(CANDIDATES_FILE) if not item.slot.endswith("_test"))
        with tempfile.TemporaryDirectory(prefix="data_cache_fetch_") as folder, mock.patch.object(publisher, "run_command", published):
            target = Path(folder) / "target"
            for key in (publisher.CLINICAL_KEY, publisher.LAB_KEY, candidate.key):
                target.write_bytes(b"")
                data_cache.fetch_pinned(key, target)
        self.assertEqual(
            [f"s3://{publisher.BUCKET}/{key}" for key in (publisher.CLINICAL_KEY, publisher.LAB_KEY, candidate.key)],
            [call[1][2] for call in published.calls],
        )

    def test_the_publisher_reads_no_key_that_is_neither_a_table_nor_a_case_file(self) -> None:
        with tempfile.TemporaryDirectory(prefix="data_cache_fetch_") as folder, mock.patch.object(publisher, "run_command", Publisher(lambda _: b"x")):
            target = Path(folder) / "target"
            for key in (
                publisher.CHECKSUM_LIST_KEY.replace("SHA256SUMS.txt", "other.csv"),
                f"{publisher.CASE_PREFIX}../lab_data.csv",
                f"{publisher.RELEASE_PREFIX}vital_files",
            ):
                with self.subTest(key=key), self.assertRaises((KeyError, publisher.PublisherError, DataCacheError)):
                    data_cache.fetch_pinned(key, target)


REAL_REFUSED_ROOTS = data_cache.refused_roots


class Placement(unittest.TestCase):
    """``data_cache.place``, the one placement check of a run and of the fill, before any write: the cache folder that the setting names, the temporary root
    and ``runs/`` are resolved with every lookup checked and compared by path and by the device and inode of every ancestor, both ways. ``MinimalRun.start``
    and ``run_save.new_folder`` call it before the run's folder; ``run_registry.scratch_folder`` and staging build each path only from its resolved folders."""

    def setUp(self) -> None:
        own_umask(self)
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="data_cache_place_"))).resolve()
        self.folder = self.root / "cache"
        DataCache(self.folder, stand_in_pin, write_stand_in, fill_placement(self.folder)).fill(*STAND_IN)
        self.temporary = self.root / "temporary"
        self.temporary.mkdir()
        (self.root / "registry").mkdir()
        self.registry = run_registry.Registry(self.root / "registry", "0a1b2c3d")
        self.enterContext(mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: str(self.folder)}))
        self.enterContext(mock.patch.object(data_cache, "refused_roots", lambda: ()))
        self.real_temporary_root: Callable[[], Path] = data_cache.temporary_root
        self.temporary_is(self.temporary)

    def temporary_is(self, folder: Path) -> None:
        self.enterContext(mock.patch.object(data_cache, "temporary_root", lambda: folder))

    def link(self, name: str, target: Path) -> Path:
        path = self.root / name
        path.symlink_to(target)
        return path

    def refused(self, call: Callable[[], object], reason: str = data_cache.OVERLAP) -> None:
        """The call refuses with ``reason`` and nothing under the test's folder changed: no registry line, no run folder, no scratch folder, no cache name."""
        before = snapshot(self.root)
        with self.assertRaises(DataCacheError) as caught:
            call()
        self.assertEqual((reason, before), (caught.exception.reason, snapshot(self.root)))

    def started(self, runs: Path) -> run_minimal.MinimalRun:
        return run_minimal.MinimalRun(run_minimal.MinimalRecord("synthetic placement", "synthetic_placement", "synthetic", sources=()), runs)

    def start_refused(self, runs: Path, reason: str = data_cache.OVERLAP) -> None:
        run = self.started(runs)
        self.refused(run.start, reason)
        self.assertIsNone(run.folder)

    def test_a_temporary_root_that_is_the_cache_lies_in_it_or_holds_it_refuses_the_run_before_any_write(self) -> None:
        inner = self.folder / "tmp"
        inner.mkdir()
        cases = [
            ("the cache itself", self.folder),
            ("inside the cache", inner),
            ("holding the cache", self.root),
            ("a link into the cache", self.link("tmp_link", inner)),
        ]
        variant = self.root / self.folder.name.upper()
        if os.path.lexists(variant):
            cases.append(("a letter-case alias of the cache", variant / "tmp"))
        for label, temporary in cases:
            with self.subTest(temporary=label), mock.patch.object(data_cache, "temporary_root", lambda temporary=temporary: temporary):
                self.refused(data_cache.place)
                self.refused(lambda: run_registry.scratch_folder(self.registry, "p6_split"))
                self.start_refused(self.root / "runs")

    def test_a_temporary_root_that_is_a_refused_cache_setting_still_refuses(self) -> None:
        with mock.patch.object(data_cache, "refused_roots", lambda: (self.folder,)), mock.patch.object(data_cache, "temporary_root", lambda: self.folder):
            with self.assertRaises(DataCacheError):
                data_cache.configured_folder()
            self.refused(lambda: run_registry.scratch_folder(self.registry, "p6_split"))

    def test_a_runs_folder_that_is_linked_to_the_cache_or_lies_in_it_refuses_the_run_before_its_folder_and_registry(self) -> None:
        for label, runs in (("linked to the cache", self.link("runs", self.folder)), ("inside the cache", self.folder / "runs")):
            with self.subTest(runs=label):
                self.start_refused(runs)
                self.refused(functools.partial(run_save.new_folder, self.started(runs).record, runs))

    def test_a_scratch_root_that_reaches_the_cache_through_a_link_or_a_parent_name_refuses_before_any_write(self) -> None:
        child = self.folder / "child"
        child.mkdir()
        link = self.link("child_link", child)
        # A parent name is refused as it is named, before the resolution that would collapse it (``Placement.admit``).
        for label, within, reason in (
            ("a link to a child of the cache", link, data_cache.OVERLAP),
            ("a link and a parent name", link / "..", data_cache.NOT_ADMITTED),
            ("the cache itself", self.folder, data_cache.OVERLAP),
        ):
            with self.subTest(within=label):
                self.refused(functools.partial(run_registry.scratch_folder, self.registry, "p6_split", within=within), reason)

    def test_a_lookup_that_fails_refuses_before_any_write_also_when_a_later_lookup_would_answer(self) -> None:
        temporary_link = self.link("temporary_link", self.temporary)
        for label, failing, temporary in (
            ("the cache setting", self.folder, self.temporary),
            ("a folder above the cache", self.root, self.temporary),
            ("the temporary root", self.temporary, self.temporary),
            ("a link of the temporary root", temporary_link, temporary_link),
        ):
            for times in (1, None):
                with self.subTest(lookup=label, times=times), mock.patch.object(data_cache, "temporary_root", lambda temporary=temporary: temporary):
                    failed: list[int] = []

                    def failing_in(
                        call: Callable[[], object], failing: Path = failing, times: int | None = times, failed: list[int] = failed
                    ) -> Callable[[], object]:
                        def failing_call() -> object:
                            with failing_lookup(failing, times=times) as each:
                                try:
                                    return call()
                                finally:
                                    failed.append(len(each))

                        return failing_call

                    self.refused(failing_in(data_cache.place))
                    run = self.started(self.root / "runs")
                    self.refused(failing_in(run.start))
                    self.assertIsNone(run.folder)
                    self.refused(failing_in(lambda: run_registry.scratch_folder(self.registry, "p6_split")))
                    self.assertEqual([True, True, True], [count > 0 for count in failed])

    def test_a_runs_folder_whose_parent_is_missing_refuses(self) -> None:
        self.start_refused(self.root / "missing" / "runs")

    def test_a_run_folder_is_made_in_the_resolved_runs_folder_and_never_through_a_link_or_a_parent_name(self) -> None:
        real = self.root / "real_runs"
        real.mkdir()
        alias = self.link("runs_alias", real)
        for given in (alias, alias / ".." / "runs_alias"):
            with self.subTest(runs=str(given.relative_to(self.root))):
                folder = run_save.new_folder(self.started(given).record, given)
                self.assertEqual(real, folder.parent)

    def test_a_cache_in_the_temporary_root_refuses_the_fill_and_the_run_with_the_fixed_overlap_text(self) -> None:
        setting = {data_cache.ENVIRONMENT_VARIABLE: str(self.temporary / "cache")}
        # The refused places of the setting hold the temporary root (``refused_roots``): the placement's own overlap check is looked at with that list left out.
        with (
            mock.patch.object(data_cache, "refused_roots", lambda: (ROOT,)),
            mock.patch.object(data_cache, "TEMPORARY_ROOTS", ()),
            mock.patch.dict(os.environ, setting),
        ):
            for label, call in (("fill", functools.partial(data_cache.place, fill=True)), ("run", functools.partial(data_cache.place, self.root / "runs"))):
                with self.subTest(place=label), self.assertRaises(DataCacheError) as caught:
                    call()
                self.assertEqual(
                    "a run's folder and the data cache folder lie one inside the other, or their places cannot be looked up: "
                    "keep the data cache apart from every run",
                    caught.exception.reason,
                )

    def test_a_cache_in_the_temporary_root_is_a_refused_setting_with_the_real_refused_places(self) -> None:
        setting = {data_cache.ENVIRONMENT_VARIABLE: str(self.temporary / "cache")}
        with (
            mock.patch.object(data_cache, "refused_roots", REAL_REFUSED_ROOTS),
            mock.patch.object(data_cache, "TEMPORARY_ROOTS", ()),
            mock.patch.dict(os.environ, setting),
        ):
            self.assertIn(self.temporary, data_cache.refused_roots())
            with self.assertRaises(DataCacheError) as caught:
                data_cache.place(fill=True)
            self.assertEqual(data_cache.REFUSED_FOLDER, caught.exception.reason)
            with self.assertRaises(DataCacheError) as caught:
                data_cache.place(self.root / "runs")
            self.assertEqual(data_cache.OVERLAP, caught.exception.reason)

    def entry(self, body: Callable[[data_cache.Placement], int], runs: Path, *contexts: Any) -> tuple[int, list[str], str]:
        """``data_cache.started`` with ``body``: its exit code, its lines on standard error, and what escaped it (the name of the exception, or "")."""
        err = io.StringIO()
        escaped = ""
        code = -1
        with contextlib.ExitStack() as stack:
            for context in contexts:
                stack.enter_context(context)
            stack.enter_context(contextlib.redirect_stderr(err))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            try:
                code = data_cache.started(body, runs)
            except BaseException as error:  # noqa: BLE001 - the test names what escaped
                escaped = type(error).__name__
        return code, err.getvalue().splitlines(), escaped

    def test_the_entry_point_places_first_and_a_refusal_is_one_fixed_line_and_exit_one_before_the_body_runs(self) -> None:
        called: list[data_cache.Placement] = []

        def body(placement: data_cache.Placement) -> int:
            called.append(placement)
            return 0

        before = snapshot(self.root)
        refusing = mock.patch.object(data_cache, "temporary_root", lambda: self.folder)
        self.assertEqual((1, [data_cache.OVERLAP], "", [], before), (*self.entry(body, self.root / "runs", refusing), called, snapshot(self.root)))
        self.assertEqual((0, [], ""), self.entry(body, self.root / "runs"))
        self.assertEqual([(self.folder, self.temporary, self.root / "runs")], [(each.cache, each.temporary, each.runs) for each in called])

    def test_a_placement_refusal_inside_the_body_is_one_fixed_line_and_exit_one(self) -> None:
        link = self.link("runs_link", self.folder)

        def body(_: data_cache.Placement) -> int:
            run_save.new_folder(self.started(link).record, link)
            return 0

        before = snapshot(self.folder)
        self.assertEqual((1, [data_cache.OVERLAP], ""), self.entry(body, self.root / "runs"))
        self.assertEqual(before, snapshot(self.folder))

    def test_a_stop_during_the_placement_check_is_one_fixed_line_and_exit_one_and_nothing_is_written(self) -> None:
        self.addCleanup(signal.signal, signal.SIGINT, signal.signal(signal.SIGINT, signal.default_int_handler))
        real = data_cache.place

        def stopped(*arguments: Any, **options: Any) -> data_cache.Placement:
            signal.raise_signal(signal.SIGINT)
            return real(*arguments, **options)

        before = snapshot(self.root)
        code, lines, escaped = self.entry(lambda _: 0, self.root / "runs", mock.patch.object(data_cache, "place", stopped))
        self.assertEqual((1, 1, "", before), (code, len(lines), escaped, snapshot(self.root)))

    def no_teardown(self, _: run_minimal.Teardown) -> None:
        return None

    def test_a_minimal_run_starts_through_the_entry_point_which_places_once_before_its_preflight_and_any_write(self) -> None:
        order: list[str] = []
        real = data_cache.place

        def placing(*arguments: Any, **options: Any) -> data_cache.Placement:
            order.append("place")
            return real(*arguments, **options)

        def preflight() -> int | None:
            order.append("preflight")
            return 3 if refuse else None

        with mock.patch.object(data_cache, "place", placing), mock.patch.object(data_cache, "started", wraps=data_cache.started) as entry:
            for refuse, code in ((True, 3), (False, 0)):
                order.clear()
                runs = self.root / f"runs_{refuse}"
                # A record with a data class and one passing check, so that the preflight runs and a run that it lets go passes.
                run = run_minimal.MinimalRun(test_run_minimal.new_record(), runs)
                with self.subTest(preflight_refuses=refuse), contextlib.redirect_stdout(io.StringIO()):
                    code_run = run_minimal.minimal_run(run, functools.partial(test_run_minimal.held, run), self.no_teardown, lambda: True, preflight=preflight)
                    self.assertEqual(code, code_run)
                    self.assertEqual(["place", "preflight"], order)
                    self.assertEqual(not refuse, runs.is_dir())
        self.assertEqual(2, entry.call_count)

    def test_a_stop_while_a_run_start_refuses_is_one_fixed_line_exit_one_and_no_traceback_also_when_the_finalization_starts_it_again(self) -> None:
        self.addCleanup(signal.signal, signal.SIGINT, signal.signal(signal.SIGINT, signal.default_int_handler))
        runs = self.root / "runs"
        # The placement check of the entry point refuses, or (with the entry point's check passed) the run's own start refuses, also its second start in the
        # finalization after a stop.
        for target, name, stop_at in (
            (data_cache, "place", 1),
            (data_cache, "place", 2),
            (run_minimal.MinimalRun, "start", 1),
            (run_minimal.MinimalRun, "start", 2),
        ):
            calls: list[int] = []

            def refusing(*_: Any, stop_at: int = stop_at, calls: list[int] = calls, **__: Any) -> data_cache.Placement:
                calls.append(1)
                if len(calls) == stop_at:
                    signal.raise_signal(signal.SIGINT)
                raise DataCacheError(data_cache.OVERLAP)

            run = self.started(runs)
            err = io.StringIO()
            escaped = ""
            code: int | None = None
            with (
                self.subTest(refused=name, stop_at_call=stop_at),
                mock.patch.object(target, name, refusing),
                contextlib.redirect_stderr(err),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                try:
                    code = run_minimal.minimal_run(run, lambda: None, self.no_teardown, lambda: True)
                except BaseException as error:  # noqa: BLE001 - the test names what escaped
                    escaped = type(error).__name__
                self.assertEqual((1, "", 1, False), (code, escaped, len(err.getvalue().splitlines()), runs.exists()), err.getvalue())

    def test_a_save_whose_run_folder_refuses_is_one_fixed_line_and_exit_one_also_for_a_withheld_run(self) -> None:
        link = self.link("runs_link", self.folder)
        for label, problem in (("saved", ""), ("withheld", "a stand-in output problem")):
            record = self.started(link).record
            err = io.StringIO()
            with (
                self.subTest(save=label),
                mock.patch.object(run_data, "output_problem", lambda _, problem=problem: problem),
                contextlib.redirect_stderr(err),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                before = snapshot(self.folder)
                code = run_save.save_run(record, ["a log line"], {}, runs=link, echo=False)
                self.assertEqual((1, [f"{record.slug}: {data_cache.OVERLAP}"], before), (code, err.getvalue().splitlines(), snapshot(self.folder)))

    def test_the_temporary_root_is_found_without_a_write_probe_and_one_in_the_cache_refuses_before_any_file_is_made(self) -> None:
        inner = self.folder / "tmp"
        inner.mkdir()
        other = self.root / "other"
        other.mkdir()
        real_open = os.open
        made: list[str] = []

        def opened(path: Any, flags: int, *arguments: Any, **options: Any) -> int:
            if flags & os.O_CREAT and not isinstance(path, int):
                made.append(os.fsdecode(path))
            return real_open(path, flags, *arguments, **options)

        with (
            mock.patch.object(data_cache, "temporary_root", self.real_temporary_root),
            mock.patch.object(tempfile, "tempdir", None),
            mock.patch.dict(os.environ, {"TMPDIR": str(inner), "TEMP": str(other), "TMP": str(other)}),
            mock.patch.object(os, "open", opened),
        ):
            self.refused(lambda: run_registry.scratch_folder(self.registry, "p6_split"))
        self.assertEqual([], made)

    def test_the_temporary_root_is_the_one_that_tempfile_names_first(self) -> None:
        with mock.patch.object(tempfile, "tempdir", "/srv/chosen"), mock.patch.dict(os.environ, {"TMPDIR": "/srv/other"}):
            self.assertEqual(Path("/srv/chosen"), self.real_temporary_root())
        for environ, expected in (
            ({"TMPDIR": "/srv/a", "TEMP": "/srv/b", "TMP": "/srv/c"}, "/srv/a"),
            ({"TMPDIR": "", "TEMP": "/srv/b", "TMP": "/srv/c"}, "/srv/b"),
            ({"TMP": "/srv/c"}, "/srv/c"),
        ):
            with self.subTest(environ=environ), mock.patch.object(tempfile, "tempdir", None), mock.patch.dict(os.environ, environ, clear=True):
                self.assertEqual(Path(expected), self.real_temporary_root())

    def test_after_the_check_every_scratch_path_is_built_from_the_resolved_folders(self) -> None:
        apart = self.root / "apart"
        apart.mkdir()
        other = self.root / "other"
        other.mkdir()
        link = self.link("other_link", other)
        self.refused(functools.partial(run_registry.scratch_folder, self.registry, "p6_split", within=link / ".." / "apart"), data_cache.NOT_ADMITTED)
        alias = self.link("root_alias", self.root)
        made = run_registry.scratch_folder(self.registry, "p6_split", within=alias / "apart")
        self.assertEqual((apart / "p6_split_0a1b2c3d", False), (made, ".." in made.parts))
        # A registry's own file is written only in a place that the placement admits.
        (self.temporary / "registry_2").mkdir()
        registry = run_registry.Registry(self.temporary / "registry_2", "0a1b2c3e")
        with mock.patch.object(data_cache, "temporary_root", lambda: self.link("temporary_alias", self.temporary)):
            self.assertEqual(self.temporary / "p6_split_0a1b2c3e", run_registry.scratch_folder(registry, "p6_split"))

    def test_a_run_places_once_at_its_start_and_its_scratch_and_staging_use_that_placement(self) -> None:
        run = self.started(self.root / "runs")
        run.start()
        self.assertIsNotNone(run.registry.placement)
        with mock.patch.object(data_cache, "place", side_effect=AssertionError("a second placement")):
            scratch = run_registry.scratch_folder(run.registry, "p6_split")
            self.assertIs(run.registry.placement, data_cache.admitted(scratch / "pinned"))

    def test_staging_into_a_folder_that_no_run_admitted_stages_nothing(self) -> None:
        loose = self.root / "loose"
        asked: list[str] = []
        with mock.patch.object(data_cache, "fetch_pinned", lambda key, target: asked.append(key)), mock.patch.object(data_cache, "real_pin", stand_in_pin):
            self.assertIsNone(data_cache.stage_configured(loose, "clinical_data.csv"))
        self.assertEqual(([], False), (asked, os.path.lexists(loose)))

    def test_a_run_apart_from_the_cache_places_and_makes_its_folders(self) -> None:
        placement = data_cache.place(self.root / "runs")
        self.assertEqual((self.folder, self.temporary, self.root / "runs"), (placement.named, placement.temporary, placement.runs))
        self.assertEqual(self.temporary / "p6_split_0a1b2c3d", run_registry.scratch_folder(self.registry, "p6_split"))
        run = self.started(self.root / "runs")
        run.start()
        self.assertEqual(self.root / "runs", run.folder.parent if run.folder else None)


class Command(unittest.TestCase):
    """``python -m tests.fast.data_cache fill [CASE ...]`` fills the two tables and the named development cases, and says in one fixed line what happened."""

    def setUp(self) -> None:
        own_umask(self)
        self.enterContext(mock.patch.dict(os.environ, {"HOME": str(account_home())}))
        scratch = tempfile.TemporaryDirectory(prefix="data_cache_command_")
        self.addCleanup(scratch.cleanup)
        self.folder = Path(scratch.name).resolve() / "cache"
        self.fill_temporary = Path(scratch.name).resolve() / "fill_temporary"
        self.fill_temporary.mkdir()

    def run_main(self, arguments: Sequence[str], published: Publisher) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        cache = DataCache(self.folder, stand_in_pin, data_cache.fetch_pinned, fill_placement(self.folder))
        with (
            mock.patch.object(data_cache, "configured_cache", lambda *_: cache),
            mock.patch.object(publisher, "run_command", published),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            code = data_cache.main(arguments)
        return code, out.getvalue(), err.getvalue()

    def test_fill_fills_both_tables_and_the_named_cases_under_their_sha256_and_a_rerun_reads_nothing(self) -> None:
        code, out, err = self.run_main(["fill", "1"], Publisher())
        self.assertEqual((0, data_cache.FILLED, ""), (code, out.strip(), err))
        expected = sorted(f"{data_cache.SHA_FOLDER}/{stand_in_pin(relative).sha256}" for relative in STAND_IN)
        self.assertEqual(expected, sorted(p.relative_to(self.folder).as_posix() for p in self.folder.rglob("*") if p.is_file()))
        again = Publisher()
        code, out, err = self.run_main(["fill", "1"], again)
        self.assertEqual((0, data_cache.FILLED, ""), (code, out.strip(), err))
        self.assertEqual([], again.calls)

    def test_a_refusal_is_its_one_fixed_text_on_standard_error_and_exit_one_and_leaves_nothing(self) -> None:
        failure = publisher.PublisherError(Notice(Code.EXIT_STATUS, subject=Subject.READING_CLINICAL, count=1))
        code, out, err = self.run_main(["fill"], Publisher(failure=failure))
        self.assertEqual((1, "", data_cache.FETCH_FAILED), (code, out, err.strip()))
        self.assertEqual([data_cache.SHA_FOLDER], [path.name for path in self.folder.iterdir()])
        self.assertEqual([], list((self.folder / data_cache.SHA_FOLDER).iterdir()))

    def test_a_name_with_other_bytes_is_refused_and_kept(self) -> None:
        stored = self.folder / data_cache.SHA_FOLDER / stand_in_pin("clinical_data.csv").sha256
        stored.parent.mkdir(parents=True)
        stored.write_bytes(b"other bytes")
        code, out, err = self.run_main(["fill"], Publisher())
        self.assertEqual((1, "", data_cache.DIFFERENT, b"other bytes"), (code, out, err.strip(), stored.read_bytes()))

    def test_a_pin_file_that_is_not_valid_is_one_fixed_line_and_exit_one_and_reads_nothing(self) -> None:
        scratch = tempfile.TemporaryDirectory(prefix="data_cache_command_pins_")
        self.addCleanup(scratch.cleanup)
        release = json.loads(RELEASE_FILE.read_text())
        lab = next(table for table in release["tables"] if table["key"] == publisher.LAB_KEY)
        release["tables"].append({**lab, "sha256": "0" * 64})
        path = Path(scratch.name) / "release.json"
        path.write_text(json.dumps(release))
        published = Publisher(lambda _: b"x")
        cache = DataCache(self.folder, data_cache.real_pin, data_cache.fetch_pinned, fill_placement(self.folder))
        out, err = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(data_cache, "RELEASE_FILE", path),
            mock.patch.object(data_cache, "configured_cache", lambda *_: cache),
            mock.patch.object(publisher, "run_command", published),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            code = data_cache.main(["fill"])
        self.assertEqual((1, "", data_cache.PIN_UNREADABLE, []), (code, out.getvalue(), err.getvalue().strip(), published.calls))
        self.assertNotIn(scratch.name, err.getvalue())

    def test_a_refused_setting_is_its_fixed_text_and_reads_nothing(self) -> None:
        published = Publisher()
        out, err = io.StringIO(), io.StringIO()
        with (
            mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: "relative/vitaldb"}),
            mock.patch.object(publisher, "run_command", published),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            code = data_cache.main(["fill"])
        self.assertEqual((1, "", data_cache.REFUSED_FOLDER, []), (code, out.getvalue(), err.getvalue().strip(), published.calls))

    def real_main(self, arguments: Sequence[str], published: Publisher, *contexts: Any) -> tuple[int, str, str]:
        """``main`` with the real lookup of the setting, which names this test's folder, and the stand-in pins."""
        out, err = io.StringIO(), io.StringIO()
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: str(self.folder)}))
            stack.enter_context(mock.patch.object(data_cache, "refused_roots", lambda: ()))
            stack.enter_context(mock.patch.object(data_cache, "temporary_root", lambda: self.fill_temporary))
            stack.enter_context(mock.patch.object(data_cache, "real_pin", stand_in_pin))
            stack.enter_context(mock.patch.object(publisher, "run_command", published))
            for context in contexts:
                stack.enter_context(context)
            stack.enter_context(contextlib.redirect_stdout(out))
            stack.enter_context(contextlib.redirect_stderr(err))
            try:
                code = data_cache.main(arguments)
            except KeyboardInterrupt:
                self.fail("the fill command let a Ctrl-C through")
        return code, out.getvalue(), err.getvalue()

    def test_an_error_while_the_setting_or_a_digest_name_is_looked_up_refuses_the_fill_with_one_fixed_line_and_exit_one(self) -> None:
        self.assertEqual((0, f"{data_cache.FILLED}\n", ""), self.real_main(["fill"], Publisher()))
        digest = self.folder / data_cache.SHA_FOLDER / stand_in_pin("clinical_data.csv").sha256
        for label, path in (("cache folder", self.folder), ("folder above it", self.folder.parent), ("digest name", digest)):
            for times in (1, None):
                with self.subTest(lookup=label, times=times):
                    before = snapshot(self.folder)
                    published = Publisher()
                    lookup = failing_lookup(path, times=times)
                    code, out, err = self.real_main(["fill"], published, lookup)
                    self.assertEqual((1, "", data_cache.UNREADABLE, []), (code, out, err.strip(), published.calls))
                    self.assertEqual(before, snapshot(self.folder))

    def test_a_folder_of_the_fill_that_cannot_be_removed_gives_the_failure_and_the_fixed_notice_each_on_its_own_line_and_exit_one(self) -> None:
        failure = publisher.PublisherError(Notice(Code.EXIT_STATUS, subject=Subject.READING_CLINICAL, count=1))
        for label, published, lines in (
            ("failed", Publisher(failure=failure), [data_cache.FETCH_FAILED, data_cache.NOT_REMOVED]),
            ("linked", Publisher(), [data_cache.NOT_REMOVED]),
        ):
            with self.subTest(download=label):
                rmtree = mock.patch.object(shutil, "rmtree", side_effect=PermissionError(errno.EACCES, "Permission denied"))
                code, out, err = self.real_main(["fill"], published, rmtree)
                self.assertEqual((1, "", lines), (code, out, err.splitlines()))
                self.assertNotIn(str(self.folder), err)
                for folder in self.folder.iterdir():
                    if folder.name.startswith(data_cache.FILL_PREFIX):
                        shutil.rmtree(folder)

    def test_a_ctrl_c_during_the_fill_is_its_fixed_lines_and_exit_one_with_no_traceback(self) -> None:
        self.addCleanup(signal.signal, signal.SIGINT, signal.signal(signal.SIGINT, signal.default_int_handler))

        def stopped(_: str) -> bytes:
            signal.raise_signal(signal.SIGINT)
            return STAND_IN["clinical_data.csv"]

        failing = mock.patch.object(shutil, "rmtree", side_effect=PermissionError(errno.EACCES, "Permission denied"))
        for label, contexts, lines in (
            ("folder removed", (), [data_cache.INTERRUPTED]),
            ("folder not removed", (failing,), [data_cache.INTERRUPTED, data_cache.NOT_REMOVED]),
        ):
            with self.subTest(cleanup=label):
                code, out, err = self.real_main(["fill"], Publisher(stopped), *contexts)
                self.assertEqual((1, "", lines), (code, out, err.splitlines()))
                for folder in self.folder.iterdir():
                    if folder.name.startswith(data_cache.FILL_PREFIX):
                        shutil.rmtree(folder)

    WATCHED = ((os, "mkdir"), (os, "chmod"), (os, "link"), (shutil, "rmtree"), (signal, "pthread_sigmask"), (signal, "signal"))

    def ctrl_c_before_call(self, at: int | None, count: list[int], published: Publisher | None = None, downloads: list[int] | None = None) -> list[Any]:
        """Patches that count each call of the watched functions and raise SIGINT just before the ``at``-th one runs (a Ctrl-C at that point); ``downloads``
        gets the number of downloads that ``published`` had started then."""

        def counted(real: Callable[..., Any]) -> Callable[..., Any]:
            def call(*arguments: Any, **options: Any) -> Any:
                count.append(1)
                if len(count) == at:
                    if published is not None and downloads is not None:
                        downloads.append(len(published.calls))
                    signal.raise_signal(signal.SIGINT)
                return real(*arguments, **options)

            return call

        return [mock.patch.object(module, name, counted(getattr(module, name))) for module, name in self.WATCHED]

    def test_a_ctrl_c_at_any_point_of_the_fill_removes_its_folder_or_prints_that_it_could_not_and_exits_one(self) -> None:
        self.addCleanup(signal.signal, signal.SIGINT, signal.signal(signal.SIGINT, signal.default_int_handler))
        real_rmtree = shutil.rmtree

        def failing_rmtree(path: Any, *arguments: Any, **options: Any) -> None:
            if Path(os.fsdecode(path)).name.startswith(data_cache.FILL_PREFIX):
                raise PermissionError(errno.EACCES, "Permission denied")
            real_rmtree(path, *arguments, **options)

        for removal, contexts in (("removed", ()), ("not removed", (mock.patch.object(shutil, "rmtree", failing_rmtree),))):
            count: list[int] = []
            self.real_main(["fill"], Publisher(), *contexts, *self.ctrl_c_before_call(None, count))
            real_rmtree(self.folder)
            points = len(count)
            self.assertGreater(points, 10)
            for at in range(1, points + 1):
                with self.subTest(removal=removal, ctrl_c_before_call=at):
                    published, downloads = Publisher(), list[int]()
                    code, out, err = self.real_main(["fill"], published, *contexts, *self.ctrl_c_before_call(at, [], published, downloads))
                    # No download starts after the Ctrl-C, also when it came while SIGINT was held.
                    self.assertEqual(downloads, [len(published.calls)])
                    left = [path.name for path in self.folder.iterdir() if path.name.startswith(data_cache.FILL_PREFIX)] if self.folder.is_dir() else []
                    expected = [data_cache.INTERRUPTED, data_cache.NOT_REMOVED] if left else [data_cache.INTERRUPTED]
                    self.assertEqual((1, "", expected), (code, out, err.splitlines()))
                    if removal == "removed":
                        self.assertEqual([], left)
                if self.folder.exists():
                    real_rmtree(self.folder)

    def test_the_fill_also_checks_the_runs_folder_of_the_repository_and_refuses_when_it_is_linked_to_the_cache(self) -> None:
        repository = self.folder.parent / "repository"
        repository.mkdir()
        self.folder.mkdir()
        (repository / "runs").symlink_to(self.folder)
        before = snapshot(self.folder.parent)
        published = Publisher()
        code, out, err = self.real_main(["fill"], published, mock.patch.object(data_cache, "ROOT", repository))
        self.assertEqual((1, "", [data_cache.OVERLAP], [], before), (code, out, err.splitlines(), published.calls, snapshot(self.folder.parent)))

    def test_a_fill_whose_cache_meets_a_temporary_root_by_letter_case_or_whose_temporary_root_cannot_be_looked_up_refuses_and_writes_nothing(self) -> None:
        temporary = self.folder.parent / "temporary"
        temporary.mkdir()
        alias = self.folder.parent / "temporary_link"
        alias.symlink_to(temporary)
        roots = mock.patch.object(data_cache, "refused_roots", lambda: (data_cache.temporary_root(),))
        cases: list[tuple[str, Path, Path, Any, str]] = [
            ("cache in the temporary root", temporary / "new", temporary, contextlib.nullcontext(), data_cache.REFUSED_FOLDER),
            ("temporary root inside the cache", self.folder, self.folder / "tmp", contextlib.nullcontext(), data_cache.REFUSED_FOLDER),
            ("temporary root through a link that cannot be looked up", temporary / "new", alias, failing_lookup(alias, times=1), data_cache.UNREADABLE),
        ]
        variant = temporary.with_name(temporary.name.upper())
        if os.path.lexists(variant):
            cases.append(
                ("cache in a letter-case alias of the temporary root", variant / "new", temporary, contextlib.nullcontext(), data_cache.REFUSED_FOLDER)
            )
        (self.folder / "tmp").mkdir(parents=True)
        for label, setting, root, lookup, reason in cases:
            with self.subTest(case=label):
                before = snapshot(self.folder.parent)
                published = Publisher()
                code, out, err = self.real_main(
                    ["fill"],
                    published,
                    mock.patch.dict(os.environ, {data_cache.ENVIRONMENT_VARIABLE: str(setting)}),
                    mock.patch.object(data_cache, "temporary_root", lambda root=root: root),
                    roots,
                    lookup,
                )
                self.assertEqual((1, "", reason, [], before), (code, out, err.strip(), published.calls, snapshot(self.folder.parent)))

    def test_arguments_without_fill_or_with_anything_but_case_numbers_are_the_usage_and_read_nothing(self) -> None:
        published = Publisher()
        for arguments in ([], ["1"], ["fil"], ["fill", "abc"], ["fill", "-1"], ["fill", "1", "x"], ["fill", "1.5"], ["1", "fill"]):
            with self.subTest(arguments=arguments):
                code, out, err = self.run_main(arguments, published)
                self.assertEqual((2, "", data_cache.USAGE), (code, out, err.strip()))
        self.assertEqual(([], None), (published.calls, snapshot(self.folder)))


class NoErrorReadAsAbsence(unittest.TestCase):
    """The cache code never asks a question whose answer turns an error into "absent" or "false"."""

    FORBIDDEN = {"exists", "lexists", "isdir", "isfile", "islink", "is_symlink", "is_dir", "is_file", "is_mount", "is_junction"}
    KIND_READER = "kind_of"

    def findings(self, source: str) -> list[int]:
        """The line of each call of a forbidden name. ``DirEntry.is_dir`` and ``is_file`` are allowed only inside ``kind_of``, whose caller treats any error
        as unresolved."""
        tree = ast.parse(source)
        readers = [node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == self.KIND_READER]
        allowed = {
            id(node)
            for reader in readers
            for node in ast.walk(reader)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in ("is_dir", "is_file")
        }
        calls = [(node, node.func.attr) for node in ast.walk(tree) if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)]
        return sorted({node.lineno for node, name in calls if name in self.FORBIDDEN and id(node) not in allowed})

    def test_the_cache_code_calls_no_question_that_reads_an_error_as_absence(self) -> None:
        self.assertEqual([], self.findings(Path(data_cache.__file__).read_text()))

    def test_the_scan_finds_each_forbidden_call_and_allows_the_kind_reader(self) -> None:
        bad = "import os\nfrom pathlib import Path\ndef f(p):\n    return os.path.exists(p) or Path(p).is_dir() or os.path.lexists(p) or p.is_symlink()\n"
        self.assertEqual([4], self.findings(bad))
        good = "def kind_of(entry):\n    return entry.is_dir(follow_symlinks=False) or entry.is_file(follow_symlinks=False)\n"
        self.assertEqual([], self.findings(good))
        self.assertEqual([2], self.findings("def kind_of(entry):\n    return entry.is_symlink()\n"))


if __name__ == "__main__":
    unittest.main()

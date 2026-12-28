"""The secret files of a local run: each has the owner and mode that the host's deploy gives the same file, and the run proves it before a service reads one.

Failure modes (written before the code), each with the case that closes it:

- A local run writes its secret files as its own user with mode 0600, so on Linux the container that reads one gets "Permission denied" and exits at once.
  The cases below make the plan from the host's own lists and code and fail when a file's owner, group or mode differs from the host's for the same service.
- A second table of owners in a runner, which would drift from ``compose/openbao_services.txt``. The plan is built from the tracked lists, and a changed list
  changes it.
- The one-off container that gives the files to their owners changes something that is not a secret file of the run: a path with ``..``, an absolute path, a
  link, a folder or a malformed line. The script refuses the whole list before it changes anything.
- The container is not registered before it runs, or an exit that says nothing (a signal, a lost answer) proves its creation.
- A container that exits 0 and changes nothing (Docker Desktop on macOS ignores the owner of a bind mount) passes the run. The run reads the owner and mode
  on the host and fails on any difference.
- A secret value reaches a command line, the standard input of the container or a record.
- A file that the runner can no longer read (its owner is another user) is read again for the provisioning input.
- A runner writes the password files of PostgreSQL and Nessie itself, as its own user, and mounts them (stack_nessie, the catalog proof and the runners that
  share its setup, and the Bronze decode): on Linux Nessie logs "cat: /run/secrets/nessie_database_password: Permission denied". Each
  runner names the accounts of its plan, and the plan must give an owner to every secret file that the Compose files of its services mount.
- A runner of Kafka's registry, OpenBao, the monitoring services or Dagster writes the files that these services mount as its own user (uid 1000, mode 0400):
  on Linux the registry (10002), OpenBao (100), Grafana (472) and Dagster (10001) answer "Permission denied". Each runner names its files, and they include
  the ones that are no PostgreSQL password: Grafana's password, OpenBao's admin secret ID and its unlock key, which the runner itself names in the settings.
- A runner whose role step still reads a file on this computer gives that file away: the run gives a copy, and the role's own file stays the runner's.
- A runner of the whole deploy (stack_joined, the local mode of secret_sinks) lets the role's own files be mounted: they belong to the runner's user, and
  on Linux no service can read them. The same rule holds for these two, with every service that they start.
- A stand-in for a file of k3s, Airbyte or AIStor that a service mounts is missing, or is made private by the umask, so the service does not start.
- A runner mounts a data folder that only it can read (the Bronze clinical and laboratory run wrote its stand-in tables straight into its 0700 scratch
  folder and mounted that at /data), so on Linux the helper container (user 10100) gets "Permission denied" on /data/clinical_data.csv. A folder for a
  read-only mount is made 0755 with files 0644 whatever the umask, and the run fails at setup, naming the file, when a user who is not the runner cannot
  read one.
- A service writes a file in the run's folder with mode 0640 as its own user (the replay: 10003), and the runner, which is neither that user nor in its group,
  gets "Permission denied" reading it. The run's folder has the runner's group and the setgid bit, so on Linux the service's files take that group.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import stat
import unittest
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock

import yaml

from scripts.process import run_command
from scripts.project_config import ROOT
from tests.fast import admitted_launch, local_secrets, run_minimal, run_registry
from tests.fast.ansible_paths import group_variables
from tests.fast.launch_stand_in import launched
from tests.fast.runner_import import import_runner, present
from tests.fast.temporary_folders import own_folder
from tests.fast.test_run_registry import Engine as RegistryEngine
from tests.fast.test_run_registry import inspect_reply

RUN = "0a1b2c3d"
PROJECT = f"p6-test-{RUN}"
LABEL = f"{run_registry.COMPOSE_LABEL}={PROJECT}"
IMAGE = f"surgical-risk-spark:p6-test-{RUN}"
SKIPPED = "the runners are Git-ignored and not in this checkout"
NOT_ROOT = "the cases that follow make files for the user of this test, who is not root"
RUNNERS = ("silver_patient_split", "silver_labels", "silver_reconcile", "bronze_clinical_lab")
RUN_FOLDER_RUNNERS = ("stack_replay", "stream_features")
# The runners that start PostgreSQL and Nessie from the Compose files with password files of their own run.
PASSWORD_FILE_NAME = re.compile(r"\.password\b(?!\()")
SECRET_FILE_RUNNERS = (
    "stack_nessie",
    "catalog_proof",
    "retention_stack",
    "bronze_decode",
    "stack_kafka",
    "stack_openbao",
    "stack_monitoring",
    "stack_dagster",
    "stack_groups",
    "stack_jobs_records",
    "stack_joined",
    "secret_sinks",
)
# The services that a runner starts, where they have another name than ``SCRATCH_SERVICES`` in it.
STARTED = {"stack_joined": "ALWAYS_ON", "secret_sinks": "LOCAL_SERVICES"}
# The name of a value of the live host in a runner's search, which is no path that the runner builds.
HOST_LABEL = "value of secrets/postgres/airbyte.password"


def folder_of(case: unittest.TestCase) -> Path:
    return own_folder(case, "local_secrets_")


def scratch_of(case: unittest.TestCase, registry: run_registry.Registry) -> Path:
    """A folder that the run created and recorded, the way a runner makes its scratch folder: inside a folder of this test, with the run's token in its name."""
    return run_registry.scratch_folder(registry, "local_secrets", within=folder_of(case))


def own_owner() -> str:
    return f"{os.getuid()}:{os.getgid()}"


def services_text(owner: str = "") -> str:
    """The tracked service list, or the same list with the owner of Nessie's line replaced."""
    text = (ROOT / "compose" / "openbao_services.txt").read_text()
    return re.sub(r"(?m)^nessie .*$", f"nessie {owner}", text) if owner else text


def tools_text() -> str:
    return (ROOT / "compose" / "postgres_tools.txt").read_text()


def plan_for_this_user(directory: Path, accounts: tuple[str, ...] = ("nessie",)) -> list[local_secrets.Secret]:
    """The plan of the host's own function with this user as the owner of every file: the one owner that a test that is not root can give."""
    return local_secrets.plan_from(tools_text(), services_text(own_owner()), own_owner(), directory, accounts)


def started_services(names: tuple[str, ...]) -> list[str]:
    """``names`` and every service that they wait for (``depends_on``), read here from the tracked Compose files: an ``up`` starts all of them."""
    defined: dict[str, Any] = {}
    for path in sorted((ROOT / "compose" / "services").glob("*.yml")):
        defined.update(yaml.safe_load(path.read_text()).get("services") or {})
    wanted: set[str] = set()
    pending = list(names)
    while pending:
        service = pending.pop()
        if service not in wanted:
            wanted.add(service)
            pending.extend(defined[service].get("depends_on") or [])
    return sorted(wanted)


def mounted_name(stand_in: str) -> str:
    """What the Compose files mount for ``stand_in``: the file, or for AIStor's state its folder."""
    return "aistor_state" if stand_in == "aistor_state/state" else stand_in


class HostPlan(unittest.TestCase):
    def test_each_file_has_the_owner_of_its_line_in_the_service_list_and_mode_0400(self) -> None:
        # The expected owners are read from the tracked text with a pattern of this test, not with the host's parser that the plan uses.
        nessie = re.search(r"(?m)^nessie\s+([0-9]+):([0-9]+)\s*(?:#.*)?$", services_text())
        root = re.fullmatch(r"([0-9]+):([0-9]+)", str(group_variables()["secret_files_root_owner"]))
        if nessie is None or root is None:
            self.fail("the tracked lists give no owner")
        plan = local_secrets.host_plan(Path("/s"), ("nessie",))
        self.assertEqual(
            [
                ("postgres", "postgres/postgres.password", (int(root[1]), int(root[2])), 0o400),
                ("nessie", "postgres/nessie.password", (int(nessie[1]), int(nessie[2])), 0o400),
            ],
            [(item.account, item.relative, item.owner, item.mode) for item in plan],
        )
        self.assertEqual([Path("/s/postgres/postgres.password"), Path("/s/postgres/nessie.password")], [item.path for item in plan])

    def test_a_changed_service_list_changes_the_plan(self) -> None:
        plan = local_secrets.plan_from(tools_text(), services_text("10009:10008"), "0:0", Path("/s"), ("nessie",))
        self.assertEqual((10009, 10008), {item.account: item.owner for item in plan}["nessie"])

    def test_a_changed_root_owner_changes_the_administrator_file(self) -> None:
        plan = local_secrets.plan_from(tools_text(), services_text(), "5:6", Path("/s"), ("nessie",))
        self.assertEqual((5, 6), {item.account: item.owner for item in plan}["postgres"])

    def test_a_tool_with_no_line_in_the_service_list_is_refused(self) -> None:
        without = "\n".join(line for line in services_text().splitlines() if not line.startswith("nessie"))
        with self.assertRaises(local_secrets.LocalSecretsError):
            local_secrets.plan_from(tools_text(), without, "0:0", Path("/s"), ("nessie",))

    def test_an_account_that_is_no_tool_of_the_host_is_refused(self) -> None:
        with self.assertRaises(local_secrets.LocalSecretsError):
            local_secrets.host_plan(Path("/s"), ("no_such_tool",))

    def test_each_file_of_a_service_that_is_no_postgresql_tool_has_the_owner_of_its_group_variable(self) -> None:
        plan = local_secrets.service_plan(Path("/s"), ("grafana", "openbao", "openbao_unlock_key"))
        variables = group_variables()
        grafana, openbao = (tuple(int(number) for number in str(variables[name]).split(":")) for name in ("grafana_user", "openbao_user"))
        self.assertEqual(
            [
                ("grafana", "grafana/admin.password", grafana, 0o400),
                ("openbao", "openbao/bootstrap.secret_id", openbao, 0o400),
                ("openbao_unlock_key", "openbao/unlock.env", openbao, 0o400),
            ],
            [(item.account, item.relative, item.owner, item.mode) for item in plan],
        )
        self.assertEqual({Path("/s")}, {item.folder for item in plan})
        self.assertEqual("/s/grafana/admin.password", local_secrets.password_path("/s", "grafana"))
        with self.assertRaises(local_secrets.LocalSecretsError):
            local_secrets.service_plan(Path("/s"), ("no_such_service",))

    def test_the_owner_of_each_service_file_is_the_user_of_the_service_s_container(self) -> None:
        # Grafana's Compose file names no user: its image's own user is the one of the group variable (a fast test of the deploy checks the variable).
        openbao = yaml.safe_load((ROOT / "compose" / "services" / "openbao.yml").read_text())["services"]["openbao"]["user"]
        owners = {f"{item.owner[0]}:{item.owner[1]}" for item in local_secrets.service_plan(Path("/s"), ("openbao", "openbao_unlock_key"))}
        self.assertEqual({openbao}, owners)


@unittest.skipIf(os.getuid() == 0, NOT_ROOT)
class Differences(unittest.TestCase):
    """``LocalSecrets.differing`` reads each file's owner, group and mode on the host, with the host's own comparison, and never reads a value."""

    def made(self) -> tuple[local_secrets.LocalSecrets, Path]:
        directory = folder_of(self)
        secrets = local_secrets.LocalSecrets.create(directory, plan_for_this_user(directory))
        return secrets, directory

    def finish(self, secrets: local_secrets.LocalSecrets) -> None:
        for item in secrets.plan:
            item.path.chmod(item.mode)

    def test_files_with_the_hosts_owner_and_mode_do_not_differ(self) -> None:
        secrets, _ = self.made()
        self.assertEqual(["postgres", "nessie"], secrets.differing())
        self.finish(secrets)
        self.assertEqual([], secrets.differing())

    def test_every_mode_but_0400_differs(self) -> None:
        secrets, _ = self.made()
        self.finish(secrets)
        for mode in (0o600, 0o440, 0o444, 0o640, 0o644, 0o200, 0o000, 0o4400):
            with self.subTest(mode=oct(mode)):
                secrets.plan[1].path.chmod(mode)
                self.assertEqual(["nessie"], secrets.differing())
        secrets.plan[1].path.chmod(0o400)
        self.assertEqual([], secrets.differing())

    def test_a_file_owned_by_another_user_or_group_than_the_hosts_for_that_service_differs(self) -> None:
        secrets, directory = self.made()
        self.finish(secrets)
        for owner in (f"{os.getuid() + 1}:{os.getgid()}", f"{os.getuid()}:{os.getgid() + 1}"):
            with self.subTest(expected=owner):
                plan = local_secrets.plan_from(tools_text(), services_text(owner), own_owner(), directory, ("nessie",))
                self.assertEqual(["nessie"], local_secrets.LocalSecrets(plan, {}).differing())

    def test_files_made_by_the_runner_differ_from_the_hosts_for_the_same_service(self) -> None:
        # The real plan, from the tracked lists: Nessie's file belongs to 10000:10001 on the host and the runner's own user does not own it.
        if os.getuid() == 10000:
            self.skipTest("this user is the host's owner of the file")
        directory = folder_of(self)
        secrets = local_secrets.LocalSecrets.create(directory, local_secrets.host_plan(directory, ("nessie",)))
        for item in secrets.plan:
            item.path.chmod(0o400)
        self.assertIn("nessie", secrets.differing())

    def test_a_file_with_another_hard_link_differs_even_with_the_right_owner_and_mode(self) -> None:
        secrets, directory = self.made()
        self.finish(secrets)
        extra = directory / "postgres" / "extra"
        os.link(secrets.plan[1].path, extra)
        self.assertEqual(["nessie"], secrets.differing(), "the file has two names")
        extra.unlink()
        self.assertEqual([], secrets.differing())

    def test_a_missing_file_a_link_and_a_folder_differ(self) -> None:
        secrets, _ = self.made()
        self.finish(secrets)
        path = secrets.plan[1].path
        saved = path.with_name("kept")
        path.rename(saved)
        self.assertEqual(["nessie"], secrets.differing())
        path.symlink_to(saved)
        self.assertEqual(["nessie"], secrets.differing(), "a link to a file with the right owner and mode is no such file")
        path.unlink()
        path.mkdir()
        path.chmod(0o400)
        self.assertEqual(["nessie"], secrets.differing())
        path.rmdir()
        saved.rename(path)
        self.assertEqual([], secrets.differing())


@unittest.skipIf(os.getuid() == 0, NOT_ROOT)
class Creation(unittest.TestCase):
    def test_each_file_is_new_private_and_holds_its_own_password(self) -> None:
        directory = folder_of(self)
        secrets = local_secrets.LocalSecrets.create(directory, plan_for_this_user(directory))
        values = [secrets.value(account) for account in ("postgres", "nessie")]
        self.assertEqual(2, len(set(values)))
        for item, value in zip(secrets.plan, values, strict=True):
            self.assertGreaterEqual(len(value), 32)
            self.assertEqual(0o600, stat.S_IMODE(item.path.stat().st_mode))
            self.assertTrue(value == item.path.read_text(), "the text with the password is not the wanted one")

    def test_a_file_whose_text_the_runner_has_holds_that_text_and_the_others_a_new_password(self) -> None:
        directory = folder_of(self)
        secrets = local_secrets.LocalSecrets.create(directory, plan_for_this_user(directory), {"nessie": "synthetic text\n"})
        self.assertTrue((directory / "postgres" / "nessie.password").read_text() == "synthetic text\n", "the text with the password is not the wanted one")
        self.assertTrue(secrets.value("nessie") == "synthetic text\n", "the text with the password is not the wanted one")
        self.assertGreaterEqual(len(secrets.value("postgres")), 32)
        with self.assertRaises(local_secrets.LocalSecretsError):
            local_secrets.LocalSecrets.create(folder_of(self), [], {"nessie": "synthetic text"})

    def test_copies_hold_the_text_of_the_role_s_files_which_stay_as_they_are(self) -> None:
        source, directory = folder_of(self), folder_of(self)
        (source / "postgres").mkdir()
        for account in ("postgres", "nessie"):
            (source / "postgres" / f"{account}.password").write_text(f"synthetic {account}")
            (source / "postgres" / f"{account}.password").chmod(0o400)
        copies = local_secrets.LocalSecrets.copies(directory, plan_for_this_user(directory), source)
        for account in ("postgres", "nessie"):
            made, kept = directory / "postgres" / f"{account}.password", source / "postgres" / f"{account}.password"
            same = (f"synthetic {account}",) * 3 == (copies.value(account), made.read_text(), kept.read_text())
            self.assertTrue(same, "the copy, the file that was made and the role's file do not hold the one made-up value")
            self.assertNotEqual(made.stat().st_ino, kept.stat().st_ino, "a second name of the role's file would change its owner too")
            self.assertEqual(0o400, stat.S_IMODE(kept.stat().st_mode))

    def test_the_stand_ins_of_k3s_airbyte_and_aistor_are_readable_by_any_user_whatever_the_umask_and_hold_no_secret(self) -> None:
        previous = os.umask(0o077)
        self.addCleanup(os.umask, previous)
        directory = folder_of(self)
        local_secrets.place_stand_ins(directory, local_secrets.CODE_LOCATION_STAND_INS)
        self.assertEqual({name: True for name in local_secrets.CODE_LOCATION_STAND_INS}, self.readable(directory))
        self.assertTrue(
            {local_secrets.STAND_IN_TEXT} == {(directory / name).read_text() for name in local_secrets.CODE_LOCATION_STAND_INS}, "a stand-in holds another text"
        )
        mounted = local_secrets.mounted_files(ROOT / "compose", ("dagster_code_location",))
        self.assertEqual(sorted(map(mounted_name, local_secrets.CODE_LOCATION_STAND_INS)), [name for name in mounted if not name.startswith("postgres/")])

    def readable(self, directory: Path) -> dict[str, bool]:
        directory.chmod(0o755)
        return local_secrets.readable_files(directory, local_secrets.CODE_LOCATION_STAND_INS)

    def test_an_existing_file_is_refused_and_kept(self) -> None:
        directory = folder_of(self)
        plan = plan_for_this_user(directory)
        plan[1].path.parent.mkdir(parents=True)
        plan[1].path.write_text("earlier")
        with self.assertRaises(local_secrets.LocalSecretsError):
            local_secrets.LocalSecrets.create(directory, plan)
        self.assertTrue(plan[1].path.read_text() == "earlier", "the file that was there was changed")

    def test_the_provisioning_input_needs_no_file_to_be_readable(self) -> None:
        directory = folder_of(self)
        secrets = local_secrets.LocalSecrets.create(directory, plan_for_this_user(directory))
        for item in secrets.plan:
            item.path.chmod(0)
        text = secrets.provision_input()
        self.assertTrue(secrets.value("postgres") in text, "the text with the password is not the wanted one")
        self.assertTrue(secrets.value("nessie") in text, "the text with the password is not the wanted one")
        self.assertTrue(
            f"127.0.0.1:5432:postgres:postgres:{secrets.value('postgres')}\n"
            f"create role nessie login password '{secrets.value('nessie')}';\ncreate database nessie owner nessie;\n" == text,
            "the text with the password is not the wanted one",
        )

    def test_an_unknown_account_has_no_value(self) -> None:
        directory = folder_of(self)
        secrets = local_secrets.LocalSecrets.create(directory, plan_for_this_user(directory))
        with self.assertRaises(local_secrets.LocalSecretsError):
            secrets.value("airbyte")


class Script(unittest.TestCase):
    """The script of the one-off container, run here with the real shell on a folder of this test, with the owner of this user (the one that a user who is not
    root may give)."""

    def run_script(self, directory: Path, lines: str) -> int:
        done = run_command("sh", ["-c", local_secrets.GIVE_SCRIPT, "sh", str(directory)], input_text=lines, timeout=20)
        return done.returncode

    def folder(self) -> Path:
        directory = folder_of(self)
        (directory / "postgres").mkdir()
        for name in ("a", "b"):
            (directory / "postgres" / f"{name}.password").write_text("x")
            (directory / "postgres" / f"{name}.password").chmod(0o600)
        return directory

    def mode(self, directory: Path, name: str) -> int:
        return stat.S_IMODE((directory / "postgres" / f"{name}.password").stat().st_mode)

    def test_it_gives_each_listed_file_its_mode(self) -> None:
        directory = self.folder()
        self.assertEqual(0, self.run_script(directory, f"{own_owner()} 0400 postgres/a.password\n{own_owner()} 0400 postgres/b.password\n"))
        self.assertEqual((0o400, 0o400), (self.mode(directory, "a"), self.mode(directory, "b")))

    def test_it_gives_openbao_s_two_files_and_no_other_name_of_their_kinds(self) -> None:
        directory = self.folder()
        (directory / "openbao").mkdir()
        for name in ("bootstrap.secret_id", "unlock.env", "nessie.secret_id", "other.env"):
            (directory / "openbao" / name).write_text("x")
            (directory / "openbao" / name).chmod(0o600)
        for name, code in (("bootstrap.secret_id", 0), ("unlock.env", 0), ("nessie.secret_id", 64), ("other.env", 64)):
            with self.subTest(name=name):
                self.assertEqual(code, self.run_script(directory, f"{own_owner()} 0400 openbao/{name}\n"))
                self.assertEqual(0o600 if code else 0o400, stat.S_IMODE((directory / "openbao" / name).stat().st_mode))

    def test_it_gives_each_stand_in_file_and_no_other_name_beside_them(self) -> None:
        directory = self.folder()
        given = [item.relative for item in local_secrets.stand_in_plan(directory)]
        self.assertEqual([name for name in local_secrets.CODE_LOCATION_STAND_INS if name != "aistor_state/state"], given)
        for name in [*given, "k3s/other.crt", "airbyte_api/other", "aistor_state/state"]:
            path = directory / name
            path.parent.mkdir(exist_ok=True)
            path.write_text("x")
            path.chmod(0o600)
            with self.subTest(name=name):
                self.assertEqual(0 if name in given else 64, self.run_script(directory, f"{own_owner()} 0400 {name}\n"))
                self.assertEqual(0o400 if name in given else 0o600, stat.S_IMODE(path.stat().st_mode))

    @unittest.skipIf(os.getuid() == 0, NOT_ROOT)
    def test_it_changes_nothing_when_any_line_is_refused(self) -> None:
        directory = self.folder()
        (directory / "postgres" / "link.password").symlink_to("a.password")
        (directory / "postgres" / "folder.password").mkdir()
        good = f"{own_owner()} 0400 postgres/a.password\n"
        for bad in (
            f"{own_owner()} 0400 ../x.password",
            f"{own_owner()} 0400 /etc/passwd",
            f"{own_owner()} 0400 postgres/../postgres/b.password",
            f"{own_owner()} 0400 postgres/link.password",
            f"{own_owner()} 0400 postgres/folder.password",
            f"{own_owner()} 0400 postgres/missing.password",
            f"{own_owner()} 0400 postgres/b.password extra",
            f"{own_owner()} 0400 postgres/b",
            f"{own_owner()} 0400 postgres/B.password",
            f"{own_owner()} 4755 postgres/b.password",
            f"{own_owner()} 0400 postgres/b.password;id",
            "root:root 0400 postgres/b.password",
            f"{os.getuid()} 0400 postgres/b.password",
            f"{own_owner()} 0400 -R postgres/b.password",
        ):
            with self.subTest(bad=bad):
                self.assertNotEqual(0, self.run_script(directory, good + bad + "\n"))
                self.assertEqual((0o600, 0o600), (self.mode(directory, "a"), self.mode(directory, "b")), "the first line was applied before the refusal")

    def test_it_refuses_a_file_with_another_hard_link_and_changes_nothing(self) -> None:
        directory = self.folder()
        outside = folder_of(self) / "outside"
        outside.write_text("x")
        outside.chmod(0o640)
        (directory / "postgres" / "b.password").unlink()
        os.link(outside, directory / "postgres" / "b.password")
        lines = f"{own_owner()} 0400 postgres/a.password\n{own_owner()} 0400 postgres/b.password\n"
        self.assertNotEqual(0, self.run_script(directory, lines))
        self.assertEqual(0o640, stat.S_IMODE(outside.stat().st_mode), "the file outside the folder was changed through its other name")
        self.assertEqual(0o600, self.mode(directory, "a"), "the first line was applied before the refusal")

    def test_an_empty_list_is_refused(self) -> None:
        self.assertNotEqual(0, self.run_script(self.folder(), ""))

    def test_it_lists_what_it_will_change_in_its_own_command_form(self) -> None:
        lines = local_secrets.script_input(
            [
                SimpleNamespace(owner=(10000, 10001), mode=0o400, relative="postgres/nessie.password"),
                SimpleNamespace(owner=(0, 0), mode=0o400, relative="postgres/postgres.password"),
            ]
        )
        self.assertEqual("10000:10001 0400 postgres/nessie.password\n0:0 0400 postgres/postgres.password\n", lines)


class Engine:
    """A stand-in for the engine of the one-off: it records each ``docker run`` and its standard input and answers with the exit code it is given. It answers
    the read of the image's declared volumes with ``volumes`` and records it in ``reads``, as it does the reads of the one-off's name: a resource of that name
    with the one-off's label when the name is ``taken``, else none before the run (``admitted_launch.launched_one_off``); with ``unsure`` each read of the
    name also writes an error text. With ``lost`` the one-off's process starts and its reply is lost, as for a client that timed out; with ``survives`` that
    run also leaves its container there with its name and label."""

    def __init__(
        self,
        registry: run_registry.Registry,
        exit_code: int = 0,
        applies: list[local_secrets.Secret] | None = None,
        *,
        taken: bool = False,
        lost: bool = False,
        unsure: bool = False,
        volumes: dict[str, object] | None = None,
        survives: bool = False,
    ) -> None:
        self.registry, self.exit_code, self.applies = registry, exit_code, applies or []
        self.taken, self.lost, self.unsure = taken, lost, unsure
        self.volumes, self.survives = volumes, survives
        self.sent: list[tuple[list[str], str]] = []
        self.reads: list[list[str]] = []
        self.registered_before: list[str] = []
        self.survivor: list[str] = []

    def __call__(self, words: list[str], stdin: str) -> tuple[int, str, str]:
        if words[:2] == ["image", "inspect"]:
            self.reads.append(words)
            return 0, json.dumps(self.volumes) + "\n", ""
        if words[:2] == ["container", "inspect"]:
            self.reads.append(words)
            error = "synthetic warning\n" if self.unsure else ""
            if self.taken or words[-1] in self.survivor:
                return 0, inspect_reply(words, {LABEL.partition("=")[0]: LABEL.partition("=")[2]}), error
            return 1, "", error
        if words[0] == "ps":
            self.reads.append(words)
            return 0, "".join(f"{name}\n" for name in self.survivor), "synthetic warning\n" if self.unsure else ""
        if words[:2] == ["volume", "ls"]:
            return 0, "", ""
        self.sent.append((words, stdin))
        if self.lost:
            launched()
            raise TimeoutError("no answer")
        name = words[words.index("--name") + 1] if "--name" in words else ""
        self.registered_before = [entry.name for entry in self.registry.entries("container")]
        if name not in self.registered_before:
            return 125, "", ""
        if self.survives:
            self.survivor.append(name)
            launched()
            raise TimeoutError("no answer")
        for item in self.applies:
            item.path.chmod(item.mode)
        return self.exit_code, "", ""


@unittest.skipIf(os.getuid() == 0, NOT_ROOT)
class Giving(unittest.TestCase):
    def setUp(self) -> None:
        self.registry = run_registry.Registry(folder_of(self), RUN)
        self.scratch = scratch_of(self, self.registry)
        self.directory = self.scratch / "platform" / "secrets"
        self.plan = plan_for_this_user(self.directory)
        self.secrets = local_secrets.LocalSecrets.create(self.directory, self.plan)

    def give(self, engine: local_secrets.Run) -> tuple[int, list[str]]:
        return self.secrets.give(self.registry, project=PROJECT, label=LABEL, image=IMAGE, run=engine)

    def test_the_container_is_registered_before_it_runs_and_is_the_run_s_by_its_exit_0(self) -> None:
        engine = Engine(self.registry, 0, self.plan)
        self.assertEqual((0, []), self.give(engine))
        ((words, stdin),) = engine.sent
        self.assertEqual([f"{PROJECT}-secrets"], engine.registered_before)
        (entry,) = self.registry.entries("container")
        self.assertEqual((f"{PROJECT}-secrets", LABEL), (entry.name, entry.label))
        self.assertTrue(self.registry.owns(entry))
        self.assertEqual(
            [
                "run",
                "--rm",
                "--name",
                f"{PROJECT}-secrets",
                "--label",
                LABEL,
                "-i",
                "--user",
                "0:0",
                "--entrypoint",
                "sh",
                "--volume",
                f"{self.directory}:/s",
                IMAGE,
            ]
            + ["-c", local_secrets.GIVE_SCRIPT, "sh", "/s"],
            words,
        )
        self.assertTrue(local_secrets.script_input(self.plan) == stdin, "the text with the password is not the wanted one")

    def test_no_secret_value_is_in_the_command_or_the_input(self) -> None:
        engine = Engine(self.registry, 0, self.plan)
        self.give(engine)
        ((words, stdin),) = engine.sent
        for account in ("postgres", "nessie"):
            self.assertTrue(self.secrets.value(account) not in " ".join(words) + stdin, "a password is in the command or its input")

    def test_only_the_run_s_secret_folder_is_mounted(self) -> None:
        engine = Engine(self.registry, 0, self.plan)
        self.give(engine)
        ((words, _),) = engine.sent
        mounts = [words[index + 1] for index, word in enumerate(words) if word == "--volume"]
        self.assertEqual([f"{self.directory}:/s"], mounts)

    def test_an_exit_of_its_own_ends_the_creation_and_a_signal_exit_leaves_it_pending(self) -> None:
        self.assertEqual(1, self.give(Engine(self.registry, 1))[0])
        (entry,) = self.registry.entries("container")
        self.assertFalse(self.registry.owns(entry))
        self.assertNotIn(entry, self.registry.unresolved())

    def test_a_signal_exit_proves_nothing(self) -> None:
        self.assertEqual(-9, self.give(Engine(self.registry, -9))[0])
        (entry,) = self.registry.entries("container")
        self.assertFalse(self.registry.owns(entry))
        self.assertIn(entry, self.registry.unresolved())

    def test_a_command_that_raises_leaves_the_container_pending_and_gives_a_lost_exit(self) -> None:
        def lost(words: list[str], stdin: str) -> tuple[int, str, str]:
            if words[:2] == ["image", "inspect"]:
                return 0, "null\n", ""
            if words[:2] == ["volume", "ls"]:
                return 0, "", ""
            raise TimeoutError("no answer")

        self.assertEqual(-1, self.give(lost)[0])
        (entry,) = self.registry.entries("container")
        self.assertIn(entry, self.registry.unresolved())

    def test_a_reply_lost_after_the_process_started_keeps_the_mark_that_the_teardown_step_proves(self) -> None:
        self.assertEqual(-1, self.give(Engine(self.registry, lost=True))[0])
        (entry,) = self.registry.entries("container")
        self.assertEqual((True, [entry]), (self.registry.sent(entry), self.registry.unresolved()))

    def test_a_one_off_whose_name_is_taken_is_never_launched_or_marked(self) -> None:
        engine = Engine(self.registry, 0, self.plan, taken=True)
        with self.assertRaises(admitted_launch.NameTaken):
            self.give(engine)
        (entry,) = self.registry.entries("container")
        self.assertEqual(([], False), (engine.sent, self.registry.sent(entry)))

    def test_a_name_read_that_wrote_an_error_text_is_no_answer_and_nothing_is_launched_or_marked(self) -> None:
        engine = Engine(self.registry, 0, self.plan, unsure=True)
        with self.assertRaises(admitted_launch.NameTaken):
            self.give(engine)
        (entry,) = self.registry.entries("container")
        self.assertEqual(([], False), (engine.sent, self.registry.sent(entry)))

    def test_each_volume_that_the_image_declares_is_covered_by_a_tmpfs_so_the_engine_makes_no_anonymous_volume(self) -> None:
        # The PostgreSQL image declares VOLUME /var/lib/postgresql: with no mount over it the engine makes a volume with no label, which no read-back sees.
        engine = Engine(self.registry, 0, self.plan, volumes={"/var/lib/postgresql": {}, "/b": {}})
        self.assertEqual((0, []), self.give(engine))
        ((words, _),) = engine.sent
        self.assertEqual([["image", "inspect", "--format", "{{json .Config.Volumes}}", IMAGE]], [read for read in engine.reads if read[0] == "image"])
        covered = [words[index + 1] for index, word in enumerate(words) if word == "--tmpfs"]
        self.assertEqual(["/b", "/var/lib/postgresql"], covered)
        self.assertLess(words.index("--tmpfs"), words.index(IMAGE))

    def test_an_image_whose_volumes_cannot_be_read_is_refused_before_anything_runs(self) -> None:
        for answer in ((1, "", ""), (0, "[]\n", ""), (0, '{"relative": {}}\n', ""), (0, "not json\n", ""), (0, "null\n", "synthetic warning\n")):
            with self.subTest(answer=answer):
                sent: list[list[str]] = []

                def engine(words: list[str], stdin: str, answer: tuple[int, str, str] = answer, sent: list[list[str]] = sent) -> tuple[int, str, str]:
                    sent.append(words)
                    return answer if words[:2] == ["image", "inspect"] else (0, "", "")

                with self.assertRaises(local_secrets.LocalSecretsError):
                    self.give(engine)
                self.assertNotIn("run", [words[0] for words in sent])
                self.assertEqual([], self.registry.entries("container"))

    def test_a_one_off_that_gave_no_answer_and_is_still_there_with_its_name_and_label_is_the_run_s_to_remove(self) -> None:
        # A client that timed out leaves the container running; teardown removes only what the run owns, so the launch is marked before it runs and the
        # survivor is proved by its exact name and label right after.
        engine = Engine(self.registry, 0, survives=True)
        self.assertEqual(local_secrets.LOST, self.give(engine)[0])
        (entry,) = self.registry.entries("container")
        self.assertTrue(self.registry.owns(entry))
        self.assertIn(run_registry.owner_words("container", entry.name), engine.reads)

    def test_a_one_off_that_gave_no_answer_and_is_gone_stays_pending(self) -> None:
        # The cleaner reads the exact name with "container inspect" and, when the engine holds none, with "ps --all" filtered by that name: both answer, and
        # the empty listing is what keeps the entry pending.
        reads: list[list[str]] = []
        name = f"{PROJECT}-secrets"
        listing = ["ps", "--all", "--filter", f"name=^/{name}$", "--format", "{{.Names}}"]

        def lost(words: list[str], stdin: str) -> tuple[int, str, str]:
            if words[:2] == ["image", "inspect"]:
                return 0, "null\n", ""
            if words[:2] == ["volume", "ls"]:
                return 0, "", ""
            if words[:2] == ["container", "inspect"] or words[:2] == ["ps", "--all"]:
                reads.append(words)
                return (1, "", "") if words[1] == "inspect" else (0, "", "")
            launched()
            raise TimeoutError("no answer")

        self.assertEqual(local_secrets.LOST, self.give(lost)[0])
        # The first pair reads the name free before the launch, the second looks for a survivor after it.
        free, survivor = run_registry.inspect_words("container", name), run_registry.owner_words("container", name)
        self.assertEqual([free, listing, survivor, listing], reads)
        (entry,) = self.registry.entries("container")
        self.assertFalse(self.registry.owns(entry))
        self.assertIn(entry, self.registry.unresolved())

    def test_an_image_that_is_not_on_this_computer_is_refused_by_name_and_never_pulled(self) -> None:
        # A locally built image that an inspection misses would be looked for in a registry: the setup refuses, naming the image, and sends no pull.
        sent: list[list[str]] = []

        def engine(words: list[str], stdin: str) -> tuple[int, str, str]:
            sent.append(words)
            pulled = any(item[:2] == ["image", "pull"] for item in sent)
            return ((0, "null\n", "") if pulled else (1, "", "")) if words[:2] == ["image", "inspect"] else (0, "", "")

        with self.assertRaises(local_secrets.LocalSecretsError) as refused:
            self.give(engine)
        self.assertEqual([], [words for words in sent if words[:2] == ["image", "pull"]], "the setup pulled the image")
        self.assertIn(IMAGE, str(refused.exception))
        self.assertEqual([], [words for words in sent if words[:1] == ["run"]])

    def test_a_container_that_exits_0_and_changes_nothing_does_not_pass(self) -> None:
        # The engine ignores the owner of a bind mount (Docker Desktop on macOS): exit 0, and the files stay as the runner made them.
        code, differing = self.give(Engine(self.registry, 0))
        self.assertEqual((0, ["postgres", "nessie"]), (code, differing))

    def refused(self, secrets: local_secrets.LocalSecrets, engine: Engine) -> None:
        with self.assertRaises(local_secrets.LocalSecretsError):
            secrets.give(self.registry, project=PROJECT, label=LABEL, image=IMAGE, run=engine)
        self.assertEqual([], engine.sent, "the one-off ran")
        self.assertEqual([], self.registry.entries("container"), "the one-off was registered")

    def test_a_folder_that_the_run_did_not_create_and_record_is_refused_before_anything_runs(self) -> None:
        outside = folder_of(self) / "secrets"
        secrets = local_secrets.LocalSecrets.create(outside, plan_for_this_user(outside))
        self.refused(secrets, Engine(self.registry, 0, secrets.plan))

    def test_a_recorded_folder_that_the_run_did_not_make_is_refused(self) -> None:
        # The entry is written before ``mkdir`` and proved only after it: a folder that was there already stays pending.
        other = folder_of(self) / f"kept_{RUN}"
        other.mkdir()
        self.registry.add("folder", str(other))
        secrets = local_secrets.LocalSecrets.create(other / "secrets", plan_for_this_user(other / "secrets"))
        self.refused(secrets, Engine(self.registry, 0, secrets.plan))

    def test_a_folder_that_only_shares_the_start_of_a_recorded_name_is_refused(self) -> None:
        beside = self.scratch.with_name(f"{self.scratch.name}_beside")
        beside.mkdir()
        secrets = local_secrets.LocalSecrets.create(beside, plan_for_this_user(beside))
        self.refused(secrets, Engine(self.registry, 0, secrets.plan))

    def test_a_folder_that_is_reached_through_a_link_is_refused(self) -> None:
        link = self.scratch / "link"
        link.symlink_to(self.directory)
        plan = plan_for_this_user(link)
        secrets = local_secrets.LocalSecrets(plan, {})
        self.refused(secrets, Engine(self.registry, 0, plan))

    def test_a_folder_in_a_recorded_folder_that_is_a_link_is_refused(self) -> None:
        # The recorded folder itself is a link to a folder that the run did not make: the engine would mount what the link names.
        link = folder_of(self) / f"scratch_{RUN}"
        link.mkdir()
        self.registry.created(self.registry.add("folder", str(link)))
        secrets = local_secrets.LocalSecrets.create(link / "secrets", plan_for_this_user(link / "secrets"))
        # No write goes through a link, so the folder becomes one after its files are there.
        target = folder_of(self) / "moved"
        link.rename(target)
        link.symlink_to(target)
        self.refused(secrets, Engine(self.registry, 0, secrets.plan))

    def test_the_recorded_folder_itself_and_a_folder_in_it_are_accepted(self) -> None:
        for directory in (self.scratch, self.directory):
            with self.subTest(directory=directory):
                plan = plan_for_this_user(directory)
                (directory / "postgres").mkdir(exist_ok=True)
                for item in plan:
                    item.path.unlink(missing_ok=True)
                secrets = local_secrets.LocalSecrets.create(directory, plan)
                self.assertEqual(
                    0, secrets.give(self.registry, project=f"{PROJECT}-{len(directory.parts)}", label=LABEL, image=IMAGE, run=Engine(self.registry, 0))[0]
                )

    def test_a_secret_file_with_another_hard_link_differs_and_does_not_pass(self) -> None:
        engine = Engine(self.registry, 0, self.plan)
        os.link(self.plan[1].path, self.directory / "postgres" / "extra")
        self.assertEqual((0, ["nessie"]), self.give(engine))

    def test_a_registry_that_cannot_write_runs_nothing(self) -> None:
        engine = Engine(self.registry, 0, self.plan)
        self.registry.path.unlink()
        self.registry.path.mkdir()
        with self.assertRaises(run_registry.RegistryWriteError):
            self.give(engine)
        self.assertEqual([], engine.sent)


ANONYMOUS = "f" * 64


class Survivors(RegistryEngine):
    """A stand-in engine that holds resources with their labels (the registry tests' engine) and runs the one-off as ``outcome`` says: ``exit 0``; ``exit
    125``, ``interrupt`` and ``no answer`` each leave the container running with its name and label, as a client that the engine refused after the create, a
    Ctrl-C or a lost answer does; ``late`` gives no answer and makes the container only after the one-off's own read. ``first_read_fails`` fails the first
    read of a container's owner; ``plants`` leaves a volume with no label, as an image that declares a volume that no mount covers does."""

    def __init__(self, outcome: str, *, first_read_fails: bool = False, plants: bool = False) -> None:
        super().__init__()
        self.outcome, self.first_read_fails, self.plants = outcome, first_read_fails, plants
        self.launched: list[str] = []
        self.pulled: list[list[str]] = []

    def run(self, words: list[str], stdin: str) -> tuple[int, str, str]:
        if words[:2] == ["image", "inspect"]:
            return 0, "null\n", ""
        if words[:2] == ["image", "pull"]:
            self.pulled.append(words)
            return 0, "", ""
        if words[:1] == ["run"]:
            name = words[words.index("--name") + 1]
            self.launched.append(name)
            launched()
            if self.plants:
                self.held[("volume", ANONYMOUS)] = {}
            if self.outcome in ("exit 125", "interrupt", "no answer"):
                self.add("container", name, LABEL, running=True)
            if self.outcome == "exit 125":
                return 125, "", ""
            if self.outcome == "interrupt":
                raise KeyboardInterrupt
            if self.outcome in ("no answer", "late"):
                raise TimeoutError("no answer")
            return 0, "", ""
        if self.first_read_fails and words == run_registry.owner_words("container", words[-1]):
            self.first_read_fails = False
            raise TimeoutError("no answer")
        return self.apart(words)


class Steps(run_minimal.Teardown):
    """The teardown's steps as ``run_minimal.remove_registered`` takes them, with no run or journal: each action runs at once, and its result is kept by the
    step's name."""

    def __init__(self) -> None:
        self.held: dict[str, bool] = {}
        self.journal_failed = False
        # The run of the shared removal step takes the registry for its report of what stays.
        self.run: Any = SimpleNamespace(take=lambda *_: None)

    def remove(self, step: str, action: Callable[[], object]) -> bool:
        self.held[step] = action() is True
        return self.held[step]


@unittest.skipIf(os.getuid() == 0, NOT_ROOT)
class Teardown(unittest.TestCase):
    """What the teardown of a run does with the one-off that gave the secret files, after each way its launch can end."""

    def setUp(self) -> None:
        self.registry = run_registry.Registry(folder_of(self), RUN)
        self.scratch = scratch_of(self, self.registry)
        self.directory = self.scratch / "platform" / "secrets"
        self.secrets = local_secrets.LocalSecrets.create(self.directory, plan_for_this_user(self.directory))

    def give(self, engine: Survivors) -> None:
        with contextlib.suppress(KeyboardInterrupt):
            self.secrets.give(self.registry, project=PROJECT, label=LABEL, image=IMAGE, run=engine.run)

    def tear_down(self, engine: Survivors) -> tuple[Steps, bool]:
        """The local runners' removal order, then the read-back."""
        steps = Steps()
        cleaner = run_registry.Cleaner(self.registry, engine)
        run_minimal.remove_registered(steps, cleaner, ("container", "network", "volume", "folder"))
        return steps, cleaner.read_back()

    def test_a_survivor_of_each_launch_that_proved_nothing_is_removed_before_the_folders(self) -> None:
        name = f"{PROJECT}-secrets"
        for outcome, first_read_fails in (("exit 125", False), ("interrupt", False), ("no answer", True), ("late", False)):
            with self.subTest(outcome=outcome, first_read_fails=first_read_fails):
                self.setUp()
                engine = Survivors(outcome, first_read_fails=first_read_fails)
                self.give(engine)
                if outcome == "late":
                    engine.add("container", name, LABEL, running=True)
                _, clean = self.tear_down(engine)
                self.assertNotIn(("container", name), engine.held, "the one-off that survived is still there")
                self.assertEqual([name], engine.removed())
                self.assertFalse(self.scratch.exists())
                self.assertTrue(clean)

    def test_a_survivor_whose_removal_is_not_confirmed_keeps_the_folders_and_fails_the_read_back_with_its_name(self) -> None:
        engine = Survivors("exit 125")
        engine.removal_code = 1
        self.give(engine)
        steps, clean = self.tear_down(engine)
        self.assertTrue(self.scratch.exists(), "the folder that the survivor mounts was removed")
        self.assertFalse(steps.held[run_minimal.REMOVAL_STEPS["folder"]])
        self.assertFalse(clean)
        (entry,) = self.registry.not_gone()
        self.assertEqual(f"{PROJECT}-secrets", entry.name)
        self.assertEqual(run_minimal.UNSETTLED["secrets"], run_minimal.unsettled_case(RUN, entry.name))

    def test_a_container_that_the_run_keeps_is_not_noted_as_one_that_could_not_be_confirmed_gone(self) -> None:
        engine = Survivors("exit 0")
        kept = self.registry.add("container", f"{PROJECT}-kept", LABEL)
        self.registry.created(kept)
        engine.add(kept.kind, kept.name, LABEL)
        cleaner = run_registry.Cleaner(self.registry, engine)
        run_minimal.remove_registered(Steps(), cleaner, ("container", "folder"), keep=(kept,))
        # A container that is there can still use the run's folders (rule M4.1(d)), so they stay with it.
        self.assertEqual((True, True), (self.scratch.exists(), (kept.kind, kept.name) in engine.held))
        self.assertEqual([], self.registry.not_gone())
        self.assertTrue(cleaner.read_back(keep=(kept, *self.registry.entries("folder"))))

    def test_each_one_off_s_role_is_the_last_word_of_its_name_so_the_wrong_password_one_off_is_the_secrets_role(self) -> None:
        # stack_nessie's wrong password case gives its files through a project that ends "-wrong", so its one-off is "<project>-wrong-secrets".
        for name, role in (
            (f"{PROJECT}-wrong-secrets", "secrets"),
            (f"{PROJECT}-secrets", "secrets"),
            (f"{PROJECT}-chown", "chown"),
            (f"{PROJECT}-volume-3", "volume"),
            (f"{PROJECT}-run-12", "run"),
        ):
            with self.subTest(name=name):
                self.assertEqual(run_minimal.UNSETTLED[role], run_minimal.unsettled_case(RUN, name))
        self.assertEqual(run_minimal.UNSETTLED_OTHER, run_minimal.unsettled_case(RUN, f"{PROJECT}-nessie-1"))

    def test_a_container_of_the_run_s_name_with_another_label_is_never_removed_and_keeps_the_folders(self) -> None:
        engine = Survivors("exit 125")
        self.give(engine)
        engine.held[("container", f"{PROJECT}-secrets")] = {"other": "label"}
        self.tear_down(engine)
        self.assertEqual([], engine.removed())
        self.assertTrue(self.scratch.exists())

    def test_a_volume_that_the_one_off_left_with_no_label_fails_the_read_back_and_is_kept(self) -> None:
        engine = Survivors("exit 0", plants=True)
        engine.held[("volume", "e" * 64)] = {}
        self.give(engine)
        _, clean = self.tear_down(engine)
        self.assertFalse(clean, "a volume that the one-off left passed the read-back")
        self.assertTrue(self.registry.new_volumes)
        self.assertIn(("volume", ANONYMOUS), engine.held)
        self.assertEqual([], [words for words in engine.commands if words[:2] == ["volume", "rm"]])

    def test_a_volume_that_was_there_before_the_one_off_passes_the_read_back(self) -> None:
        engine = Survivors("exit 0")
        engine.held[("volume", "e" * 64)] = {}
        self.give(engine)
        _, clean = self.tear_down(engine)
        self.assertTrue(clean)
        self.assertIn(("volume", "e" * 64), engine.held)

    def test_a_one_off_that_cannot_list_the_volumes_first_is_not_launched(self) -> None:
        engine = Survivors("exit 0")
        engine.broken_listing = True
        self.give(engine)
        self.assertEqual([], engine.launched)
        (entry,) = self.registry.entries("container")
        self.assertNotIn(entry, self.registry.unresolved())
        self.assertFalse(self.registry.owns(entry))


@unittest.skipIf(os.getuid() == 0, NOT_ROOT)
class Placing(unittest.TestCase):
    """``place`` is the one call of a runner: the container, the host's read of the files and one fixed-text check of the record."""

    def record(self) -> run_minimal.MinimalRecord:
        return run_minimal.MinimalRecord(feature="test", slug="local_secrets", rerun="none", sources=(Path(__file__), Path(local_secrets.__file__)))

    def place(self, exit_code: int, applies: bool) -> tuple[bool, run_minimal.MinimalRecord]:
        registry = run_registry.Registry(folder_of(self), RUN)
        directory = scratch_of(self, registry) / "secrets"
        plan = plan_for_this_user(directory)
        secrets = local_secrets.LocalSecrets.create(directory, plan)
        record = self.record()
        engine = Engine(registry, exit_code, plan if applies else None)
        return secrets.place(record, registry, project=PROJECT, label=LABEL, image=IMAGE, run=engine), record

    def test_the_check_holds_when_every_file_has_the_hosts_owner_and_mode(self) -> None:
        held, record = self.place(0, True)
        self.assertTrue(held)
        self.assertEqual([True], [item.passed for item in record.observations])
        self.assertFalse(run_minimal.form_problem(record))

    def test_the_check_fails_when_the_container_failed_or_changed_nothing(self) -> None:
        for exit_code, applies in ((1, True), (0, False), (-9, True)):
            with self.subTest(exit_code=exit_code, applies=applies):
                held, record = self.place(exit_code, applies)
                self.assertFalse(held)
                self.assertEqual([False], [item.passed for item in record.observations])
                self.assertFalse(run_minimal.form_problem(record))


class MountedFiles(unittest.TestCase):
    """The secret files that the Compose files mount into each service, as paths inside the secrets folder (``SECRETS_DIR``)."""

    def test_each_service_mounts_the_files_its_compose_file_names(self) -> None:
        self.assertEqual(["postgres/postgres.password"], local_secrets.mounted_files(ROOT / "compose", ("postgres",)))
        self.assertEqual(["postgres/nessie.password", "postgres/postgres.password"], local_secrets.mounted_files(ROOT / "compose", ("postgres", "nessie")))

    def test_a_service_with_no_secret_mounts_none(self) -> None:
        self.assertEqual([], local_secrets.mounted_files(ROOT / "compose", ("trino",)))

    def test_a_file_outside_the_secrets_folder_or_an_unknown_service_is_refused(self) -> None:
        # OpenBao's unlock key is a setting of its own (OPENBAO_UNLOCK_KEY_FILE): no plan of the secrets folder gives it.
        for services in (("openbao",), ("no_such_service",)):
            with self.subTest(services=services), self.assertRaises(local_secrets.LocalSecretsError):
                local_secrets.mounted_files(ROOT / "compose", services)

    def test_a_file_setting_that_the_runner_points_into_the_secrets_folder_is_listed_by_its_path_there(self) -> None:
        settings = {"OPENBAO_UNLOCK_KEY_FILE": "openbao/unlock.env"}
        self.assertEqual(["openbao/bootstrap.secret_id", "openbao/unlock.env"], local_secrets.mounted_files(ROOT / "compose", ("openbao",), settings))
        with self.assertRaises(local_secrets.LocalSecretsError):
            local_secrets.mounted_files(ROOT / "compose", ("openbao",), {"ANOTHER_FILE": "openbao/unlock.env"})

    def test_a_changed_compose_file_changes_the_list(self) -> None:
        folder = folder_of(self)
        shutil.copytree(ROOT / "compose", folder / "compose")
        nessie = folder / "compose" / "services" / "nessie.yml"
        nessie.write_text(nessie.read_text().replace("/postgres/nessie.password", "/postgres/other.password"))
        self.assertEqual(["postgres/other.password", "postgres/postgres.password"], local_secrets.mounted_files(folder / "compose", ("postgres", "nessie")))

    def test_the_one_off_image_is_the_pinned_image_of_a_service_of_the_stack(self) -> None:
        self.assertRegex(local_secrets.compose_image("postgres"), r"^postgres:[0-9.]+@sha256:[0-9a-f]{64}$")
        with self.assertRaises(local_secrets.LocalSecretsError):
            local_secrets.compose_image("no_such_service")

    def test_a_password_file_path_is_the_host_s_store_path_in_the_given_folder(self) -> None:
        self.assertEqual("/opt/platform/secrets/postgres/nessie.password", local_secrets.password_path("/opt/platform/secrets", "nessie"))
        plan = local_secrets.host_plan(Path("/run_folder/secrets"), ("nessie",))
        self.assertEqual({str(item.path) for item in plan}, {local_secrets.password_path(Path("/run_folder/secrets"), item.account) for item in plan})


class ReadableMounts(unittest.TestCase):
    """A folder that a container's user, who is not the runner, reads through a read-only bind mount."""

    def setUp(self) -> None:
        # The strictest umask a runner can have: nothing for the group or others unless the rule gives it.
        previous = os.umask(0o077)
        self.addCleanup(os.umask, previous)

    def test_a_new_folder_and_its_files_are_readable_by_others_and_writable_by_the_runner_alone(self) -> None:
        parent = folder_of(self)
        parent.chmod(0o700)
        folder = local_secrets.readable_folder(parent, "tables")
        (folder / "clinical_data.csv").write_text("x")
        (folder / "cases").mkdir()
        (folder / "cases" / "1.csv").write_text("x")
        self.assertEqual([], local_secrets.share_for_reading(folder))
        self.assertEqual(0o755, stat.S_IMODE(folder.stat().st_mode))
        self.assertEqual(0o644, stat.S_IMODE((folder / "clinical_data.csv").stat().st_mode))
        self.assertEqual(0o755, stat.S_IMODE((folder / "cases").stat().st_mode))
        self.assertEqual(0o644, stat.S_IMODE((folder / "cases" / "1.csv").stat().st_mode))
        self.assertEqual(0o700, stat.S_IMODE(parent.stat().st_mode), "the run's own folder above stays private")

    def test_an_existing_folder_is_refused_and_kept(self) -> None:
        parent = folder_of(self)
        (parent / "tables").mkdir(mode=0o700)
        with self.assertRaises(FileExistsError):
            local_secrets.readable_folder(parent, "tables")
        self.assertEqual(0o700, stat.S_IMODE((parent / "tables").stat().st_mode))

    def test_a_link_or_a_file_with_another_hard_link_is_refused_and_no_file_is_changed(self) -> None:
        # A link, or a file with a second name, would give mode 0644 to a file outside the folder: the folder is refused by path before any change.
        for kind in ("symbolic link to a file", "symbolic link to a folder", "hard link", "folder is a link"):
            with self.subTest(kind=kind):
                base = folder_of(self)
                outside = base / "outside"
                outside.mkdir(mode=0o700)
                (outside / "private.csv").write_text("x")
                (outside / "private.csv").chmod(0o600)
                folder = local_secrets.readable_folder(base, "tables")
                (folder / "own.csv").write_text("x")
                (folder / "own.csv").chmod(0o600)
                target = folder
                if kind == "symbolic link to a file":
                    (folder / "link.csv").symlink_to(outside / "private.csv")
                elif kind == "symbolic link to a folder":
                    (folder / "link").symlink_to(outside)
                elif kind == "hard link":
                    os.link(outside / "private.csv", folder / "second.csv")
                else:
                    target = base / "tables_link"
                    target.symlink_to(outside)
                with self.assertRaises(local_secrets.LocalSecretsError):
                    local_secrets.share_for_reading(target)
                self.assertEqual(0o600, stat.S_IMODE((outside / "private.csv").stat().st_mode))
                self.assertEqual(0o700, stat.S_IMODE(outside.stat().st_mode))
                self.assertEqual(0o600, stat.S_IMODE((folder / "own.csv").stat().st_mode), "a file was changed before the refusal")

    @unittest.skipIf(os.getuid() == 0, NOT_ROOT)
    def test_a_folder_that_cannot_be_listed_is_refused_before_any_mode_changes(self) -> None:
        # A 0300 folder hides what it holds from a scan: here a hard link to a private file outside. Sharing would widen both folders and return nothing.
        base = folder_of(self)
        outside = base / "outside"
        outside.mkdir(mode=0o700)
        (outside / "private.csv").write_text("x")
        (outside / "private.csv").chmod(0o600)
        folder = local_secrets.readable_folder(base, "tables")
        folder.chmod(0o700)
        hidden = folder / "hidden"
        hidden.mkdir()
        os.link(outside / "private.csv", hidden / "second.csv")
        hidden.chmod(0o300)
        self.addCleanup(hidden.chmod, 0o700)
        with self.assertRaises(local_secrets.LocalSecretsError):
            local_secrets.share_for_reading(folder)
        self.assertEqual((0o700, 0o300), (stat.S_IMODE(folder.stat().st_mode), stat.S_IMODE(hidden.stat().st_mode)))
        self.assertEqual(0o600, stat.S_IMODE((outside / "private.csv").stat().st_mode))

    def test_what_another_user_cannot_read_is_named(self) -> None:
        folder = local_secrets.readable_folder(folder_of(self), "tables")
        for name, mode in (("readable.csv", 0o644), ("private.csv", 0o600), ("group.csv", 0o640)):
            (folder / name).write_text("x")
            (folder / name).chmod(mode)
        (folder / "link.csv").symlink_to(folder / "readable.csv")
        (folder / "closed").mkdir(mode=0o700)
        self.assertEqual(["closed", "group.csv", "link.csv", "private.csv"], local_secrets.unreadable(folder))
        folder.chmod(0o700)
        self.assertEqual(["."], local_secrets.unreadable(folder))
        self.assertEqual(["."], local_secrets.unreadable(folder / "missing"))
        self.assertEqual(["."], local_secrets.unreadable(folder / "readable.csv"))


@unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
class ClinicalDataFolder(unittest.TestCase):
    """The folder that the Bronze clinical and laboratory run mounts at /data for its helper container."""

    def test_the_stand_in_tables_are_readable_by_the_container_s_user_although_the_run_s_folder_is_private(self) -> None:
        previous = os.umask(0o077)
        self.addCleanup(os.umask, previous)
        module: Any = import_runner("bronze_clinical_lab")
        source = folder_of(self)
        (source / "clinical_data.csv").write_text("caseid,preop_cr\r\n1,0.9\r\n", encoding="utf-8")
        (source / "lab_data.csv").write_text("caseid,dt,name,result\r\n1,0,cr,0.9\r\n", encoding="utf-8")
        scratch = folder_of(self) / "run_scratch"
        scratch.mkdir(mode=0o700)
        mounted = Path(module.Source.stand_in_tables(source, scratch, "full"))
        self.assertEqual([], local_secrets.unreadable(mounted), "what the helper container's user cannot read in the folder mounted at /data")
        self.assertEqual(0o700, stat.S_IMODE(scratch.stat().st_mode), "the run's own folder stays private")


@unittest.skipUnless(present("bronze_clinical_lab"), SKIPPED)
class ClinicalDataCheck(unittest.TestCase):
    """The setup check of the folder that the Bronze clinical and laboratory run mounts at /data: each expected table is there and readable through every
    folder on its path by a user who is not the runner."""

    def check(self, folder: Path) -> tuple[bool, dict[str, bool]]:
        module: Any = import_runner("bronze_clinical_lab")
        record = run_minimal.MinimalRecord(feature="test", slug="local_secrets", rerun="none", sources=(Path(__file__), Path(module.__file__)))
        held = module.readable_data(record, folder)
        (item,) = record.observations
        self.assertIsInstance(item, run_minimal.MinimalObservation)
        self.assertFalse(run_minimal.form_problem(record))
        return held, dict(cast(run_minimal.MinimalObservation, item).values["flags"])

    def tables(self, *names: str) -> Path:
        folder = local_secrets.readable_folder(folder_of(self), "tables")
        for name in names:
            (folder / name).write_text("x")
            (folder / name).chmod(0o644)
        return folder

    def test_both_tables_readable_pass(self) -> None:
        held, flags = self.check(self.tables("clinical_data.csv", "lab_data.csv"))
        self.assertTrue(held)
        self.assertTrue(all(flags.values()), flags)

    def test_a_missing_table_fails_and_is_named(self) -> None:
        held, flags = self.check(self.tables("clinical_data.csv"))
        self.assertFalse(held, "the check passed with lab_data.csv missing")
        self.assertEqual((True, False), (flags["clinical_data.csv is readable"], flags["lab_data.csv is readable"]))

    def test_a_table_in_a_folder_that_others_cannot_search_is_not_readable(self) -> None:
        folder = self.tables("clinical_data.csv", "lab_data.csv")
        folder.chmod(0o700)
        held, flags = self.check(folder)
        self.assertFalse(held)
        self.assertEqual((False, False), (flags["clinical_data.csv is readable"], flags["lab_data.csv is readable"]), "a table under a 0700 folder")


class RunnerPlans(unittest.TestCase):
    """Each runner that mounts secret files of its own run gives every one of them the host's owner and mode through the helper."""

    def test_each_runner_s_plan_gives_an_owner_to_every_secret_file_its_services_mount(self) -> None:
        for name in SECRET_FILE_RUNNERS:
            if not present(name):
                continue
            with self.subTest(runner=name):
                module: Any = import_runner(name)
                accounts = getattr(module, "SECRET_ACCOUNTS", ())
                planned = {item.relative for item in local_secrets.host_plan(Path("/run_folder/secrets"), accounts)}
                planned |= {item.relative for item in local_secrets.service_plan(Path("/run_folder/secrets"), getattr(module, "SECRET_FILES", ()))}
                planned |= set(map(mounted_name, getattr(module, "SECRET_STAND_INS", ())))
                settings = getattr(module, "SECRET_SETTINGS", {})
                mounted = local_secrets.mounted_files(
                    ROOT / "compose", started_services(tuple(getattr(module, STARTED.get(name, "SCRATCH_SERVICES")))), settings
                )
                self.assertEqual([], sorted(set(mounted) - planned), "secret files that the runner mounts with no owner of the host's")

    def test_no_runner_writes_or_reads_a_password_file_itself(self) -> None:
        for name in SECRET_FILE_RUNNERS:
            if not present(name):
                continue
            with self.subTest(runner=name):
                source = (ROOT / "tests" / "e2e" / f"{name}.py").read_text().replace(HOST_LABEL, "")
                # The names of the checks of the placed markers hold a path below the host's secrets folder: each whole entry is a label and opens no file.
                for relative, case in getattr(import_runner(name), "MARKER_CASES", {}).items():
                    source = source.replace(f'    "{relative}": "{case}",\n', "")
                # A file name ends in ``.password``; ``stack.password(account)`` and ``passwords`` are the run's values, not files.
                self.assertEqual([], PASSWORD_FILE_NAME.findall(source), "the runner names a password file")
                self.assertTrue("local_secrets" in source, "the runner does not use the helper")


class Runners(unittest.TestCase):
    """The local runners that start PostgreSQL and Nessie give their secret files through the helper and read no value from a file after the owners change."""

    def test_no_runner_writes_a_password_file_itself(self) -> None:
        # The helper writes, gives and checks the files; a runner that writes ``*.password`` with its own mode has a second table of owners and modes.
        for name in RUNNERS:
            if not present(name):
                continue
            with self.subTest(runner=name):
                source = (ROOT / "tests" / "e2e" / f"{name}.py").read_text()
                self.assertFalse(".password" in source, "the runner names a password file")
                self.assertEqual([], re.findall(r"\b(?:NESSIE_USER|OWNED_FILE_VOLUME|PLACE_PASSWORD_SCRIPT|SERVICE_FILE_EDITS)\b", source))
                self.assertTrue("local_secrets" in source, "the runner does not use the helper")


@unittest.skipIf(os.getuid() == 0, NOT_ROOT)
@unittest.skipUnless(present("stack_replay"), SKIPPED)
class RunFolder(unittest.TestCase):
    """``service_run_folder`` of the replay runner (the streaming runner uses it too): the folder that a service writes in and the runner reads."""

    def make(self, path: Path) -> Path:
        module: Any = import_runner("stack_replay")
        return Path(module.service_run_folder(path))

    def refused(self) -> type[Exception]:
        module: Any = import_runner("stack_replay")
        blocked: type[Exception] = module.Blocked
        return blocked

    def test_a_file_that_the_runner_cannot_read_fails_the_plain_read(self) -> None:
        # The old way: a 0777 folder and a plain read. A test that is not root cannot make a file for another user, so a file with no read right for its owner
        # stands in for the replay's file (user 10003, mode 0640) as the runner (uid 1000) sees it.
        folder = folder_of(self) / "run"
        folder.mkdir(mode=0o777)
        for mode in (0o200, 0o000):
            with self.subTest(mode=oct(mode)):
                stand_in = folder / f"observed_{mode:o}.json"
                stand_in.write_text("{}")
                stand_in.chmod(mode)
                with self.assertRaises(PermissionError):
                    stand_in.read_text()

    def test_the_folder_is_the_runner_s_with_its_group_the_setgid_bit_and_the_services_write_right(self) -> None:
        folder = self.make(folder_of(self) / "run")
        status = folder.lstat()
        self.assertEqual((0o2777, os.getuid(), os.getgid()), (stat.S_IMODE(status.st_mode), status.st_uid, status.st_gid))
        self.assertTrue(stat.S_ISDIR(status.st_mode))

    def test_a_file_the_runner_makes_in_it_keeps_the_runner_s_group(self) -> None:
        folder = self.make(folder_of(self) / "run")
        (folder / "made.json").write_text("{}")
        self.assertEqual(os.getgid(), (folder / "made.json").stat().st_gid)

    def test_an_existing_folder_or_link_is_refused_and_kept(self) -> None:
        base = folder_of(self)
        (base / "there").mkdir(mode=0o700)
        (base / "link").symlink_to(base / "there")
        for name in ("there", "link"):
            with self.subTest(name=name), self.assertRaises(self.refused()):
                self.make(base / name)
        self.assertEqual(0o700, stat.S_IMODE((base / "there").stat().st_mode))

    def test_a_folder_whose_result_differs_from_the_plan_is_refused(self) -> None:
        # The planted defects: the setgid bit is not set, or the group is one that the runner is not in.
        base = folder_of(self)
        with mock.patch.object(Path, "chmod", lambda *_, **__: None), self.assertRaises(self.refused()):
            self.make(base / "no_bit")
        with mock.patch.object(os, "getgid", lambda: 65533), self.assertRaises(self.refused()):
            self.make(base / "other_group")


class RunFolderRunners(unittest.TestCase):
    def test_the_replay_and_streaming_runners_make_their_run_folder_through_the_helper(self) -> None:
        for name in RUN_FOLDER_RUNNERS:
            if not present(name):
                continue
            with self.subTest(runner=name):
                source = (ROOT / "tests" / "e2e" / f"{name}.py").read_text()
                self.assertFalse("chmod(0o777)" in source, "the runner makes its own 0777 run folder")
                self.assertTrue("service_run_folder" in source, "the runner does not use the helper")


if __name__ == "__main__":
    unittest.main()

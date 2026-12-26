"""The root steps of the AIStor accounts against the real server and client of the pinned image: a heavy run, not part of the Mac's targeted checks.

Run it where a Docker engine holds the pinned image: ``AISTOR_REAL_SERVER=1 .venv/bin/python -m unittest tests.slow.test_aistor_real_server``. The image is
the one of ``compose/services/aistor.yml``, read from that file, and is never pulled (``--pull=never``): an engine without it fails the case.

Each case has a server of its own, in a container that the case alone makes and removes, by the rules of ``tests/slow/test_docker_read_back.py``: a random
name (``aistor-real-<token>``) that an exact-name listing proves free, the ID that its create answered, a removal only by that ID after an inspect shows the
label that the case gave it, and a listing by that label that shows the ID before the removal and not after. The container has no network and no published
port, and its root pair is made up for the case and lies in the case's own temporary folder. It runs the service's own command without the license, which
no test holds. Every docker command has a deadline.

The steps are the modules' own (``aistor_project_user.reconcile``, ``aistor_workload_users.reconcile``) through each module's own runner. The runner's
command is ``docker compose exec -T <service>`` on a host; here ``exec_in`` sends the same script, arguments and standard input through ``docker exec`` into
the case's container, and that is the only difference. OpenBao, the marker and the record of a first bootstrap are the stand-ins of the fast tests.

A server without a license refuses every S3 and STS call (``AccessDenied``), so no sign-in that needs one can be read from it. ``SignIns`` is the named
stand-in for exactly those calls (``sign_in``, ``location`` and ``sts``) at the runner: it answers as a licensed server does for the user's state, which it
reads from the real server as root (the user is there and enabled) and from the passwords that the real server acknowledged for each create. Every other
call, the audit identity's reads included, is the real server's answer.

Failure modes covered here:

- A form of an answer that the real client prints is not the declared one, so the first write's answer stops the first bootstrap.
- The order of the writes is one that the real server refuses (a policy attached to a disabled user), so no bootstrap or repair ends.
- A second run changes something.
- A host whose first bootstrap stopped after it made the project user cannot be finished by the approved repair.
- A repair takes a policy or a group away from an account, or enables a disabled user that holds another policy or is in a group, where it must stop
  before any write; a user that the owner removed by hand is not made again by the next approved repair.
- A repair writes a policy's document again while a second user or a group holds that policy, or the real answer for the holders of a policy is not the
  declared one.
- The advice of the notice about a shared policy does not work on the real server for a holder that is disabled (a user, a group), or a policy name
  that does not exist can get a holder there while the module's text says that it cannot.
- A case leaves its container behind, or removes one that it did not make.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar

from scripts.process import TimeoutExpired, run_command
from scripts.stack.yaml_text import load_yaml
from tests.fast import test_aistor_project_user as project
from tests.fast import test_aistor_workload_users as workload
from tests.slow import docker_read_back
from tests.slow.docker_read_back import EngineRefused

ROOT = Path(__file__).resolve().parents[2]
SERVICE: Any = load_yaml((ROOT / "compose" / "services" / "aistor.yml").read_text())
AISTOR = SERVICE["services"]["aistor"]
LABEL = "surgical-risk.aistor_real"
CONTAINER_ID = re.compile(r"[0-9a-f]{64}")
ENGINE_SECONDS = 60
READY_SECONDS = 90
READY_PAUSE_SECONDS = 0.5
GROUP = "example_group"
FOREIGN = "readonly"
SECOND = "second_holder"
SECOND_VALUE = "example-second-password-0123456789abcdef"
bootstrap, users = project.bootstrap, workload.users
COMMAND_FAILED = "a Docker command that makes, reads or removes the case's server failed"
TIMED_OUT = f"a Docker command of the case ran past its deadline of {ENGINE_SECONDS} seconds"
NOT_WHOLE_ANSWER = "the create of the case's server answered with something other than its one whole ID"
NAME_TAKEN = "the name of the case's server is taken or was not proven free, so nothing was made"
NOT_OWN = "a container could not be proven to be the case's own by a whole inspect of its label, so nothing was removed"
NOT_LISTED = "the engine did not list the case's server by its ID before its removal, so a read-back by ID after it proves nothing"
STILL_THERE = "the case's server was still listed by its ID after its removal"
NOT_READY = f"the case's server did not answer as root within {READY_SECONDS} seconds"
NOT_A_CALL = "a command of the module is not an exec into the case's server"
SETUP_FAILED = "a root call that sets up the case's state failed"


def docker(arguments: list[str], data: str | None = None) -> tuple[int, str, str]:
    """The exit status and the exact output of one real docker command, with ``data`` on its standard input."""
    try:
        done = run_command("docker", arguments, timeout=ENGINE_SECONDS, input_text=data, keep_newlines=True)
    except TimeoutExpired:
        raise AssertionError(TIMED_OUT) from None
    except OSError, ValueError:
        raise EngineRefused(docker_read_back.REFUSAL) from None
    return done.returncode, done.stdout, done.stderr


def must(arguments: list[str]) -> str:
    code, out, _ = docker(arguments)
    if code != 0:
        raise AssertionError(COMMAND_FAILED)
    return out


class Server:
    """One real server for one case: the container that the case makes from the pinned image and removes by its ID."""

    def __init__(self, case: unittest.TestCase) -> None:
        engine = docker_read_back.engine()
        docker_read_back.require_engine(engine)
        token = secrets.token_hex(8)
        name = f"aistor-real-{token}"
        if docker_read_back.listing(engine, "container", [docker_read_back.exact("container", name)]):
            raise AssertionError(NAME_TAKEN)
        folder = Path(case.enterContext(tempfile.TemporaryDirectory(prefix="aistor_real_")))
        folder.chmod(0o755)
        (mounted,) = {str(Path(path).parent) for path in bootstrap.ROOT_PAIR_FILES}
        for path, value in zip(bootstrap.ROOT_PAIR_FILES, (f"real{secrets.token_hex(8)}", secrets.token_hex(20)), strict=True):
            (folder / Path(path).name).write_text(value)
            (folder / Path(path).name).chmod(0o644)
        settings = [word for key, value in AISTOR["environment"].items() for word in ("--env", f"{key}={value}")]
        words = ["container", "create", "--pull=never", "--platform", AISTOR["platform"], "--name", name, "--label", f"{LABEL}={token}", "--network", "none"]
        out = must([*words, "--volume", f"{folder}:{mounted}:ro", *settings, AISTOR["image"], *AISTOR["command"][:2]])
        if not out.endswith("\n") or out.count("\n") != 1 or CONTAINER_ID.fullmatch(out[:-1]) is None:
            raise AssertionError(NOT_WHOLE_ANSWER)
        self.ident = out[:-1]
        case.addCleanup(self.remove, token)
        must(["container", "start", self.ident])
        self.wait_ready()

    def remove(self, token: str) -> None:
        engine = docker_read_back.engine()
        code, out, err = docker(["container", "inspect", "--format", '{{index .Config.Labels "' + LABEL + '"}}', self.ident])
        if code != 0 or err or out != f"{token}\n":
            raise AssertionError(NOT_OWN)
        label = f"{LABEL}={token}"
        listed = not docker_read_back.absent(engine, "container", self.ident, label)
        must(["container", "rm", "--force", "--volumes", self.ident])
        if not docker_read_back.absent(engine, "container", self.ident, label):
            raise AssertionError(STILL_THERE)
        if not listed:
            raise AssertionError(NOT_LISTED)

    def wait_ready(self) -> None:
        """Wait, with a deadline, until the server answers its own health check and a read as root."""
        health = ["exec", self.ident, "sh", "-c", AISTOR["healthcheck"]["test"][1]]
        listing = bootstrap.command_line([], self.ident, bootstrap.Call("read", ("admin", "user", "list", bootstrap.ALIAS)))[3:]
        deadline = time.monotonic() + READY_SECONDS
        while time.monotonic() < deadline:
            if docker(health)[0] == 0 and docker(["exec", self.ident, *listing])[0] == 0:
                return
            time.sleep(READY_PAUSE_SECONDS)
        raise AssertionError(NOT_READY)

    def exec_in(self, arguments: list[str], *, data: str | None, **options: Any) -> tuple[int, Any, Any]:
        """Ansible's command runner for the modules: the module's ``exec -T <service>`` command as ``docker exec`` into this server. Ansible ends the text
        that it sends with a new line, and gives bytes when the module asks for no decoding."""
        if arguments[:4] != ["docker", "exec", "-T", self.ident]:
            raise AssertionError(NOT_A_CALL)
        sent = None if data is None else data if options.get("binary_data") else data + "\n"
        code, out, err = docker(["exec", "--interactive", self.ident, *arguments[4:]], sent)
        if "encoding" in options and options["encoding"] is None:
            return code, os.fsencode(out), os.fsencode(err)
        return code, out, err


class SignIns:
    """The named stand-in for the calls that a server without a license refuses (module docstring): ``sign_in`` and ``location`` of the project user's
    module and ``sts`` of the workload users' module. A user signs in when the real server reads back as there and enabled, and the password is the one
    that the real server acknowledged for the user's last create; it is refused as an unknown key when it is not there or not enabled, and for its
    signature when the password is another one. Every other call goes to the real server."""

    def __init__(self, server: Server) -> None:
        self.root = bootstrap.module_runner(SimpleNamespace(run_command=server.exec_in), ["docker"], server.ident)
        self.real = {bootstrap.Call: self.root, users.Call: users.module_runner(SimpleNamespace(run_command=server.exec_in), ["docker"], server.ident)}
        self.passwords: dict[str, str] = {}
        self.asked: list[str] = []

    def __call__(self, call: Any) -> Any:
        if call.kind in ("sign_in", "location", "sts"):
            self.asked.append(call.kind)
            return self.answer(call, self.refusal(call.arguments[0], call.stdin.rstrip("\n")))
        answer = self.real[type(call)](call)
        if call.kind == "user_add" and answer.status == 0:
            self.passwords[call.arguments[0]] = call.stdin.rstrip("\n")
        return answer

    def refusal(self, user: str, password: str) -> str | None:
        """Why the sign-in is refused, as the name of the licensed server's answer for it (``workload.LICENSED``), or None when the user signs in."""
        read = self.root(bootstrap.Call("read", ("admin", "user", "info", bootstrap.ALIAS, user)))
        if read.status != 0:
            return "sts_absent"
        if bootstrap.parse_user_info(read.output, user)[0] != "enabled":
            return "sts_disabled"
        return None if self.passwords.get(user) == password else "sts_wrong"

    # The S3 code of the listing and of the location read for each refusal (a licensed server of the pinned image, Dec 26 2026).
    S3_CODE: ClassVar[dict[str, str]] = {"sts_absent": project.AUTH_ERROR, "sts_disabled": project.AUTH_ERROR, "sts_wrong": "SignatureDoesNotMatch"}

    @staticmethod
    def answer(call: Any, refusal: str | None) -> Any:
        if call.kind == "sign_in":
            return project.no_bucket_answer(call.arguments[1]) if refusal is None else project.s3_client_error(SignIns.S3_CODE[refusal])
        if call.kind == "location":
            return project.xml_error("NoSuchBucket", 404, call.arguments[1]) if refusal is None else project.xml_error(SignIns.S3_CODE[refusal], 403)
        if refusal is None:
            return users.Result(0, f"{workload.STS_REPLY}\n200")
        return users.Result(0, workload.LICENSED[refusal])


@unittest.skipUnless(os.environ.get("AISTOR_REAL_SERVER") == "1", "a heavy run: set AISTOR_REAL_SERVER=1 where a Docker engine holds the pinned image")
class RealServerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = Server(self)
        self.runner = SignIns(self.server)
        self.world = project.World(airbyte=True)
        self.host = workload.Host()

    def deploy(self, *, repair: bool = False) -> list[str]:
        """The project user's step of one deploy: the project user, the audit identity and the Airbyte account."""
        return self.world.run(repair=repair, runner=self.runner)

    def deploy_workload(self, *, first: bool = False, repair: bool = False) -> list[str]:
        """The workload users' step of one deploy, for the first workload of the grants file. ``first`` is the stack step's record of a first bootstrap."""
        if first:
            self.host.pending.exists = True
        one = self.host.workloads()[:1]
        actions: list[str] = users.reconcile(self.runner, self.host.marker, self.host.pending, one, self.host.audit, repair=repair, check_only=False)
        return actions

    def as_root(self, *words: str) -> Any:
        """One call of the case's own as root, to set up a state or to read it."""
        return self.runner.root(bootstrap.Call("read", ("admin", *words)))

    def set_up(self, *words: str) -> None:
        if self.as_root(*words).status != 0:
            raise AssertionError(SETUP_FAILED)

    def state(self, user: str) -> tuple[str, list[str], list[str]]:
        """The status, the policies and the groups of a user as the real server gives them to root."""
        read = self.as_root("user", "info", bootstrap.ALIAS, user)
        self.assertEqual(0, read.status, "the read of a user as root failed")
        found: tuple[str, list[str], list[str]] = bootstrap.parse_user_info(read.output, user)
        return found

    def assert_ready(self, *accounts: tuple[str, str]) -> None:
        for user, policy in accounts:
            with self.subTest(user):
                self.assertEqual(("enabled", [policy], []), self.state(user))

    ACCOUNTS = ((project.USER, project.POLICY), (project.AUDIT_USER, project.AUDIT_POLICY), (project.AIRBYTE_USER, project.AIRBYTE_POLICY))

    def workload_account(self) -> tuple[str, str]:
        one = self.host.workloads()[0]
        return one.user, one.policy

    def test_a_first_bootstrap_makes_each_account_with_its_own_policy_and_a_second_run_changes_nothing(self) -> None:
        self.assertEqual(project.FIRST_ACTIONS[:6], self.deploy()[:6])
        self.assertTrue(self.world.marker.exists)
        self.assertTrue(self.deploy_workload(first=True))
        self.assertTrue(self.host.marker.exists)
        self.assert_ready(*self.ACCOUNTS, self.workload_account())
        self.assertEqual({"sign_in", "location", "sts"}, set(self.runner.asked))
        self.assertEqual(([], []), (self.deploy(), self.deploy_workload()))
        self.assert_ready(*self.ACCOUNTS, self.workload_account())

    def test_a_host_whose_first_bootstrap_stopped_after_the_project_user_is_refused_unapproved_and_finished_by_the_approved_repair(self) -> None:
        added = self.runner(bootstrap.Call("user_add", (project.USER,), project.PROJECT_VALUE + "\n"))
        self.assertEqual(0, added.status, SETUP_FAILED)
        self.assertEqual(("enabled", [], []), self.state(project.USER))
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            self.deploy()
        self.assertIn(project.APPROVAL, caught.exception.notice or "")
        self.assertEqual((("enabled", [], []), False), (self.state(project.USER), self.world.marker.exists))
        self.assertNotEqual(0, self.as_root("policy", "info", bootstrap.ALIAS, project.POLICY).status)
        self.assertTrue(self.deploy(repair=True))
        self.assertTrue(self.world.marker.exists)
        self.assert_ready(*self.ACCOUNTS)
        self.assertTrue(self.deploy_workload(first=True))
        self.assert_ready(self.workload_account())
        self.assertEqual(([], []), (self.deploy(), self.deploy_workload()))

    def states(self, accounts: Any) -> list[tuple[str, list[str], list[str]]]:
        return [self.state(user) for user, _ in accounts]

    def stopped_project(self, label: str, notice: str) -> None:
        """The approved repair of the project user's step stops with the notice of the account ``label``."""
        with self.assertRaises(bootstrap.BootstrapError) as caught:
            self.deploy(repair=True)
        self.assertEqual(notice.format(label=label, policy_label="the project policy"), caught.exception.notice)

    def stopped_workload(self, message: str) -> None:
        with self.assertRaises(users.WorkloadError) as caught:
            self.deploy_workload(repair=True)
        self.assertEqual(message.format(name=self.host.workloads()[0].name), caught.exception.notice)

    def document_is(self, policy: str, document: dict[str, Any]) -> bool | None:
        found: bool | None = bootstrap.parse_policy_info(self.as_root("policy", "info", bootstrap.ALIAS, policy), document, policy)
        return found

    def write_policy(self, policy: str, document: dict[str, Any]) -> None:
        if self.runner.root(bootstrap.Call("policy_create", (policy,), json.dumps(document))).status != 0:
            raise AssertionError(SETUP_FAILED)

    def test_a_foreign_policy_and_a_group_stop_the_repair_before_any_write_and_a_user_removed_by_hand_is_made_again(self) -> None:
        self.deploy()
        self.deploy_workload(first=True)
        accounts = (self.ACCOUNTS[0], self.ACCOUNTS[1], self.workload_account())
        for user, policy in accounts:
            self.set_up("policy", "attach", bootstrap.ALIAS, FOREIGN, "--user", user)
            self.set_up("group", "add", bootstrap.ALIAS, GROUP, user)
            status, held, groups = self.state(user)
            self.assertEqual(("enabled", sorted([policy, FOREIGN]), [GROUP]), (status, sorted(held), groups))
        for index, label in enumerate(("the project user", "the audit user")):
            before = self.states(accounts[index:])
            self.stopped_project(label, bootstrap.FOREIGN_NOTICE)
            self.assertEqual(before, self.states(accounts[index:]), "the repair that stopped changed an account")
            self.set_up("user", "rm", bootstrap.ALIAS, accounts[index][0])
        self.assertTrue(self.deploy(repair=True))
        before = self.states(accounts[2:])
        self.stopped_workload(users.FOREIGN)
        self.assertEqual(before, self.states(accounts[2:]))
        self.set_up("user", "rm", bootstrap.ALIAS, accounts[2][0])
        self.assertTrue(self.deploy_workload(repair=True))
        self.assert_ready(*accounts, self.ACCOUNTS[2])
        self.assertEqual(([], []), (self.deploy(), self.deploy_workload()))

    def test_a_disabled_account_in_a_group_stops_the_repair_and_is_enabled_only_after_the_owner_took_it_out_of_the_group(self) -> None:
        self.deploy()
        self.deploy_workload(first=True)
        accounts = (self.ACCOUNTS[0], self.workload_account())
        for user, policy in accounts:
            self.set_up("group", "add", bootstrap.ALIAS, GROUP, user)
            self.set_up("user", "disable", bootstrap.ALIAS, user)
            self.assertEqual(("disabled", [policy], [GROUP]), self.state(user))
        before = self.states(accounts)
        self.stopped_project("the project user", bootstrap.FOREIGN_NOTICE)
        self.stopped_workload(users.FOREIGN)
        self.assertEqual(before, self.states(accounts), "the repair that stopped changed an account")
        for user, _ in accounts:
            self.set_up("group", "remove", bootstrap.ALIAS, GROUP, user)
        self.assertTrue(self.deploy(repair=True))
        self.assertTrue(self.deploy_workload(repair=True))
        self.assert_ready(*accounts)
        self.assertEqual(([], []), (self.deploy(), self.deploy_workload()))

    def test_a_disabled_account_that_holds_a_foreign_policy_stops_the_repair_before_any_write_and_stays_disabled(self) -> None:
        self.deploy()
        self.deploy_workload(first=True)
        accounts = (self.ACCOUNTS[0], self.workload_account())
        for user, _ in accounts:
            self.set_up("policy", "attach", bootstrap.ALIAS, FOREIGN, "--user", user)
            self.set_up("user", "disable", bootstrap.ALIAS, user)
        before = self.states(accounts)
        self.stopped_project("the project user", bootstrap.FOREIGN_NOTICE)
        self.stopped_workload(users.FOREIGN)
        self.assertEqual(before, self.states(accounts))
        self.assertEqual(["disabled", "disabled"], [found[0] for found in before])

    def test_a_policy_that_a_second_user_or_a_group_holds_is_not_written_again_and_is_once_the_owner_took_it_off_them(self) -> None:
        self.deploy()
        self.deploy_workload(first=True)
        one = self.host.workloads()[0]
        wanted, drifted = bootstrap.policy_document(project.BUCKET), bootstrap.airbyte_policy_document(project.BUCKET, project.AIRBYTE_PREFIX)
        added = self.runner.root(bootstrap.Call("user_add", (SECOND,), SECOND_VALUE + "\n"))
        self.assertEqual(0, added.status, SETUP_FAILED)
        self.write_policy(project.POLICY, drifted)
        self.write_policy(one.policy, drifted)
        self.set_up("policy", "attach", bootstrap.ALIAS, project.POLICY, "--user", SECOND)
        self.set_up("group", "add", bootstrap.ALIAS, GROUP, SECOND)
        self.set_up("policy", "attach", bootstrap.ALIAS, one.policy, "--group", GROUP)
        holders = self.as_root("policy", "entities", bootstrap.ALIAS, "--policy", project.POLICY)
        held, grouped_by = bootstrap.parse_policy_holders(holders, project.POLICY)
        self.assertEqual((sorted([project.USER, SECOND]), []), (sorted(held), grouped_by))
        grouped = self.as_root("policy", "entities", bootstrap.ALIAS, "--policy", one.policy)
        self.assertEqual(([one.user], [GROUP]), users.parse_holders(grouped.output, one.policy))
        before = self.states((self.ACCOUNTS[0], self.workload_account(), (SECOND, "")))
        self.stopped_project("the project user", bootstrap.SHARED_NOTICE)
        self.stopped_workload(users.SHARED)
        self.assertEqual((True, True), (self.document_is(project.POLICY, drifted), self.document_is(one.policy, drifted)), "a held policy was written again")
        self.assertEqual(before, self.states((self.ACCOUNTS[0], self.workload_account(), (SECOND, ""))))
        self.set_up("policy", "detach", bootstrap.ALIAS, project.POLICY, "--user", SECOND)
        self.set_up("policy", "detach", bootstrap.ALIAS, one.policy, "--group", GROUP)
        self.assertIn("create the policy", self.deploy(repair=True))
        self.assertTrue(self.deploy_workload(repair=True))
        # The server keeps a statement's one resource as a list of that one, so the workload's document is compared in the form that it is stored in.
        self.assertEqual((True, True), (self.document_is(project.POLICY, wanted), self.document_is(one.policy, workload.as_stored(one.document))))
        self.assert_ready(*self.ACCOUNTS, self.workload_account())
        self.assertEqual(("enabled", [], [GROUP]), self.state(SECOND), "the repair changed the user that held the policy")
        self.assertEqual(([], []), (self.deploy(), self.deploy_workload()))

    def test_the_advice_about_a_shared_policy_works_for_a_disabled_user_and_a_disabled_group_and_a_missing_policy_name_gets_no_holder(self) -> None:
        self.deploy()
        self.deploy_workload(first=True)
        one, alias = self.host.workloads()[0], bootstrap.ALIAS
        wanted, drifted = bootstrap.policy_document(project.BUCKET), bootstrap.airbyte_policy_document(project.BUCKET, project.AIRBYTE_PREFIX)
        self.assertEqual(0, self.runner.root(bootstrap.Call("user_add", (SECOND,), SECOND_VALUE + "\n")).status, SETUP_FAILED)
        self.write_policy(project.POLICY, drifted)
        self.write_policy(one.policy, drifted)
        self.set_up("policy", "attach", alias, project.POLICY, "--user", SECOND)
        self.set_up("user", "disable", alias, SECOND)
        self.set_up("group", "add", alias, GROUP, SECOND)
        self.set_up("policy", "attach", alias, one.policy, "--group", GROUP)
        self.set_up("group", "disable", alias, GROUP)
        self.stopped_project("the project user", bootstrap.SHARED_NOTICE)
        self.stopped_workload(users.SHARED)
        # The server refuses the detach for a holder that is disabled, a user as a group. The notice's advice: enable it first.
        self.assertEqual(bootstrap.NO_SUCH_USER, bootstrap.error_code(self.as_root("policy", "detach", alias, project.POLICY, "--user", SECOND)))
        self.assertNotEqual(0, self.as_root("policy", "detach", alias, one.policy, "--group", GROUP).status)
        self.set_up("group", "enable", alias, GROUP)
        self.set_up("policy", "detach", alias, one.policy, "--group", GROUP)
        self.assertTrue(self.deploy_workload(repair=True))
        self.set_up("user", "enable", alias, SECOND)
        self.set_up("policy", "detach", alias, project.POLICY, "--user", SECOND)
        self.assertIn("create the policy", self.deploy(repair=True))
        self.assertEqual((True, True), (self.document_is(project.POLICY, wanted), self.document_is(one.policy, workload.as_stored(one.document))))
        # A policy name that does not exist gets no holder: an attach to it is refused, for a user as for a group, and so is the removal of a policy
        # that a user holds. The answer for the holders of a missing name is the whole answer with nobody.
        missing = "example_missing_policy"
        for holder in (("--user", project.USER), ("--group", GROUP)):
            self.assertEqual(bootstrap.NO_SUCH_POLICY, bootstrap.error_code(self.as_root("policy", "attach", alias, missing, *holder)))
        self.assertEqual(([], []), bootstrap.parse_policy_holders(self.as_root("policy", "entities", alias, "--policy", missing), missing))
        self.assertEqual(([], []), users.parse_holders(self.as_root("policy", "entities", alias, "--policy", missing).output, missing))
        # The notice's other advice for a user: the removal of a disabled user ends its hold.
        self.set_up("policy", "attach", alias, project.POLICY, "--user", SECOND)
        self.set_up("user", "disable", alias, SECOND)
        self.write_policy(project.POLICY, drifted)
        self.stopped_project("the project user", bootstrap.SHARED_NOTICE)
        self.set_up("user", "rm", alias, SECOND)
        self.assertEqual(
            ([project.USER], []), bootstrap.parse_policy_holders(self.as_root("policy", "entities", alias, "--policy", project.POLICY), project.POLICY)
        )
        self.assertIn("create the policy", self.deploy(repair=True))
        self.assert_ready(*self.ACCOUNTS, self.workload_account())
        # The removal of a policy that a user holds is refused too, so a name does not go missing under its holder.
        self.assertNotEqual(0, self.as_root("policy", "rm", alias, project.POLICY).status)
        self.assertIs(True, self.document_is(project.POLICY, wanted))
        self.assertEqual(([], []), (self.deploy(), self.deploy_workload()))


if __name__ == "__main__":
    unittest.main()

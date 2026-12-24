"""The launcher sends each external secret to the host on standard input of one SSH command, and takes its source from .env.

The SSH sessions are replaced by a recorder that answers like the host's script and makes each document as the launcher does, after its ready line. The cases
search every argument list for the markers. ``test_infra_credential_handshake.py`` runs the real launcher against the real scripts.
"""

from __future__ import annotations

import hashlib
import io
import json
import re
import tempfile
import time
import unittest
from collections.abc import Sequence
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.infra import external_intake, host, terraform_wrapper
from scripts.infra.host import HostError
from scripts.process import CompletedProcess, Deadline
from tests.fast.external_intake_constants import NAME, SCRIPT, VALUE

ADDRESS = "platform-dev.example.ts.net"
POLICY_DIGEST = hashlib.sha256(host.INTAKE_POLICY_SOURCE.read_bytes()).hexdigest()
STOPPED = "the intake of the external secrets stopped and sent nothing more; its reason is in the run's raw folder as external_intake_failure.txt"


def configuration(source: str | None = None) -> dict[str, str]:
    return {"AWS_PROFILE": "example_project_dev", "AWS_REGION": "us-west-2", "ENVIRONMENT": "dev"} | ({"EXTERNAL_SECRETS_SOURCE": source} if source else {})


class Hosts:
    """Stands in for the policy check and for the SSH sessions: each session answers from a list, and the document of each is made as the launcher makes it."""

    def __init__(self, replies: list[tuple[bool, int, str]], policy: str = POLICY_DIGEST) -> None:
        self.replies, self.policy = list(replies), policy
        self.documents: list[str] = []
        self.commands: list[list[str]] = []

    def run_command(self, program: str, args: Sequence[str], **options: Any) -> CompletedProcess[str]:
        return CompletedProcess(args=[program], returncode=0, stdout=f"{self.policy}  {host.INTAKE_SUDOERS}\n", stderr="")

    def session(self, run_id: str, address: str, command: list[str], ready: str, answer: Any, seconds: float, connection: object = None) -> host.Session:
        self.commands.append(command)
        self.documents.append(answer(Deadline(time.monotonic() + 5)).decode())
        return host.Session(*self.replies.pop(0))


class SendTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="intake_root_")))
        for module in (terraform_wrapper, host):
            self.enterContext(mock.patch.object(module, "ROOT", self.root))

    def kept(self) -> str:
        """The reason that the intake kept in the run's raw folder."""
        return (self.root / "runs" / "run1" / "raw" / host.INTAKE_FAILURE_FILE).read_text()

    def place(self, hosts: Hosts, source: str | None = "openbao", value: str = VALUE) -> str:
        output = io.StringIO()
        with (
            mock.patch.object(host, "run_command", hosts.run_command),
            mock.patch.object(host, "secret_session", hosts.session),
            mock.patch.object(external_intake, "openbao_source", return_value=lambda item: value),
            mock.patch.object(external_intake, "timed_prompt_source", return_value=lambda item, deadline: value),
            redirect_stdout(output),
        ):
            host.place_external_secrets("run1", ADDRESS, configuration(source))
        return output.getvalue()

    def test_the_value_is_in_the_document_of_the_one_session_that_writes_and_that_session_runs_the_installed_script(self) -> None:
        hosts = Hosts([(True, 0, "empty\n"), (True, 0, "written\n")])
        printed = self.place(hosts)
        status_document, write_document = hosts.documents
        for command in hosts.commands:
            self.assertEqual(host.INTAKE_COMMAND, command)
            self.assertNotIn(VALUE, " ".join(command))
        self.assertEqual({"name": NAME, "value": None}, json.loads(status_document))
        self.assertEqual({"name": NAME, "value": VALUE}, json.loads(write_document))
        self.assertNotIn(VALUE, printed)
        self.assertIn(NAME, printed)

    def test_a_filled_path_sends_no_value_and_never_asks_the_source(self) -> None:
        hosts = Hosts([(True, 0, "present\n")])
        with mock.patch.object(external_intake, "openbao_source") as chosen:
            self.place(hosts)
        chosen.return_value.assert_not_called()
        self.assertEqual(1, len(hosts.documents))

    def test_the_default_source_is_the_prompt_and_openbao_is_chosen_by_name(self) -> None:
        for source, function in (("openbao", "openbao_source"), ("prompt", "timed_prompt_source"), (None, "timed_prompt_source")):
            with self.subTest(source=source):
                hosts = Hosts([(True, 0, "present\n")])
                with (
                    mock.patch.object(host, "run_command", hosts.run_command),
                    mock.patch.object(host, "secret_session", hosts.session),
                    mock.patch.object(external_intake, function, wraps=getattr(external_intake, function)) as chosen,
                    redirect_stdout(io.StringIO()),
                ):
                    host.place_external_secrets("run1", ADDRESS, configuration(source))
                chosen.assert_called_once()

    def test_a_sudo_policy_that_differs_stops_the_intake_before_any_session_and_any_value_is_read(self) -> None:
        hosts = Hosts([], policy="0" * 64)
        with mock.patch.object(external_intake, "openbao_source") as chosen, self.assertRaises(HostError) as caught:
            self.place(hosts)
        chosen.assert_not_called()
        self.assertIn("sudo policy", str(caught.exception))
        self.assertEqual([], hosts.documents)

    def test_a_session_that_times_out_is_a_fixed_message_that_names_the_secret_and_holds_no_value(self) -> None:
        with self.assertRaises(HostError) as caught:
            self.place(Hosts([(False, external_intake.TIMED_OUT, "")]))
        self.assertEqual(STOPPED, str(caught.exception))
        self.assertIn(NAME, self.kept())
        self.assertNotIn(VALUE, str(caught.exception) + self.kept())

    def test_a_script_that_never_says_it_is_ready_is_a_fixed_message_that_names_the_secret_and_no_value_was_made(self) -> None:
        hosts = Hosts([(True, 0, "empty\n"), (False, 1, "")])
        with self.assertRaises(HostError) as caught:
            self.place(hosts)
        self.assertEqual(STOPPED, str(caught.exception))
        self.assertIn(NAME, self.kept())
        self.assertIn("ready", self.kept())

    def test_a_refusal_of_the_intake_is_a_host_error_with_the_fixed_message(self) -> None:
        with self.assertRaises(HostError) as caught:
            self.place(Hosts([(True, 0, "empty\n"), (True, 3, "bad_form\n")]))
        self.assertEqual(STOPPED, str(caught.exception))
        self.assertIn(NAME, self.kept())
        self.assertNotIn(VALUE, str(caught.exception) + self.kept())

    def test_a_value_that_is_not_in_the_form_of_its_check_is_refused_in_the_session_and_nothing_is_sent(self) -> None:
        hosts = Hosts([(True, 0, "empty\n"), (True, 3, "not_json\n")])
        with self.assertRaises(HostError) as caught:
            self.place(hosts, value="not-a-token")
        self.assertEqual(STOPPED, str(caught.exception))
        self.assertIn("not in the form", self.kept())
        self.assertEqual("", hosts.documents[1], "the script was given an empty document, which it refuses")


class InstalledFormTest(unittest.TestCase):
    """The command line that the launcher runs is the one that the role installs and the sudoers drop-in names, so input recording is off for exactly it."""

    def test_the_drop_in_turns_every_recording_off_for_the_one_command_line_that_the_launcher_runs(self) -> None:
        text = host.INTAKE_POLICY_SOURCE.read_text()
        alias = re.search(r"^Cmnd_Alias (\w+) = (.+)$", text, re.MULTILINE)
        if alias is None:
            self.fail("the drop-in has no command alias")
        self.assertEqual(" ".join(host.INTAKE_COMMAND), alias[2].strip())
        defaults = re.search(rf"^Defaults!{alias[1]} (.+)$", text, re.MULTILINE)
        if defaults is None:
            self.fail("the drop-in has no defaults line for the alias")
        self.assertEqual(
            {"!log_input", "!log_output", "!log_stdin", "!log_stdout", "!log_stderr", "!log_ttyin", "!log_ttyout"},
            {item.strip() for item in defaults[1].split(",")},
        )

    def test_the_role_installs_the_script_and_the_drop_in_where_the_launcher_expects_them(self) -> None:
        from tests.fast.test_host_budget import variables

        found = variables()
        self.assertEqual(host.INTAKE_SCRIPT, f"{found['airbyte_bin_directory']}/external_secret_intake")
        self.assertEqual(host.INTAKE_SUDOERS, found["openbao_intake_sudoers"])

    def test_the_launcher_and_the_script_agree_on_the_codes_that_name_a_refusal(self) -> None:
        codes = set(re.findall(r'Refusal\("(\w+)"\)', SCRIPT.read_text())) - {"unchanged"}
        known = {key.removeprefix("script_") for key in external_intake.MESSAGES if key.startswith("script_")}
        self.assertEqual(set(), codes - known, "every refusal code of the script has a fixed message in the launcher")


if __name__ == "__main__":
    unittest.main()

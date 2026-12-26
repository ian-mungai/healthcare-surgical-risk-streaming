"""The settings of the raw copy's Airbyte client: the address file and the client credential files that the code location mounts.

Failure modes covered here, each with a passing control:

- The credentials go to an address other than a private IPv4 literal with a port, or the address comes from the environment in place of the deploy's file.
- A secret file is read before the address is checked.
- A setting or a file that is missing, blank, empty or not UTF-8 text ends in a traceback, or a message shows a value or a path.
"""

from __future__ import annotations

import contextlib
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scripts.ingestion import raw_copy
from scripts.ingestion.raw_copy import api_from_environment
from scripts.ingestion.record_run import SettingsError
from tests.fast.locale_support import non_utf_8_locale

ROOT = Path(__file__).resolve().parents[2]

CLIENT_ID = "client-id-value-1"
CLIENT_VALUE = "client-value-2"
SECRET_FILES = ("AIRBYTE_CLIENT_ID_FILE", "AIRBYTE_CLIENT_SECRET_FILE")
FILES = (*SECRET_FILES, "AIRBYTE_API_URL_FILE")


class EnvironmentCase(unittest.TestCase):
    """A container environment with its secret files and its address file in a folder of its own."""

    def setUp(self) -> None:
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="raw_copy_settings_test_")))
        self.environment: dict[str, str] = {}
        for name, value in (
            ("AIRBYTE_CLIENT_ID_FILE", CLIENT_ID),
            ("AIRBYTE_CLIENT_SECRET_FILE", CLIENT_VALUE),
            ("AIRBYTE_API_URL_FILE", "http://10.42.0.1:8001"),
        ):
            path = self.folder / name.lower()
            path.write_text(value + "\n")
            self.environment[name] = str(path)

    def refused(self, environment: dict[str, str]) -> str:
        with self.assertRaises(SettingsError) as raised:
            api_from_environment(environment)
        message = str(raised.exception)
        for hidden in (str(self.folder), CLIENT_ID, CLIENT_VALUE):
            self.assertNotIn(hidden, message)
        return message


class SettingsTest(EnvironmentCase):
    def test_control_the_client_takes_the_address_and_the_credentials_from_the_files_without_their_newline(self) -> None:
        api = api_from_environment(self.environment)
        self.assertEqual(("10.42.0.1", 8001), (api.host, api.port))
        self.assertEqual({"client_id": CLIENT_ID, "client_secret": CLIENT_VALUE}, api.credentials)

    def test_a_missing_or_blank_setting_is_named(self) -> None:
        for name in FILES:
            for value in (None, "", "  "):
                with self.subTest(name=name, value=value):
                    changed = {key: item for key, item in self.environment.items() if key != name} | ({} if value is None else {name: value})
                    self.assertIn(name, self.refused(changed))

    def test_a_secret_file_that_is_missing_or_empty_is_named_by_its_setting(self) -> None:
        for name in SECRET_FILES:
            path = Path(self.environment[name])
            for change in ("missing", "empty"):
                with self.subTest(name=name, change=change):
                    original = path.read_text()
                    path.unlink() if change == "missing" else path.write_text("\n")
                    try:
                        self.assertIn(name, self.refused(self.environment))
                    finally:
                        path.write_text(original)

    def test_a_file_of_invalid_utf_8_is_named_by_its_setting_like_a_missing_one(self) -> None:
        """``UnicodeDecodeError`` is not an ``OSError``, so a file of invalid UTF-8 could end in a traceback."""
        for name in FILES:
            path = Path(self.environment[name])
            original = path.read_bytes()
            # Under Latin-1 ``0xff`` is a letter and ``0x85`` after an address is white space that ``strip`` removes: only the encoding refuses them.
            invalid = original.rstrip(b"\n") + b"\x85\n" if name.endswith("_URL_FILE") else b"\xff\xfe\n"
            for locale_name, locale in (("UTF-8", contextlib.nullcontext()), ("ISO8859-1", non_utf_8_locale())):
                with self.subTest(name=name, locale=locale_name), locale:
                    path.write_bytes(invalid)
                    try:
                        self.assertEqual(f"the file named by {name} cannot be read", self.refused(self.environment))
                    finally:
                        path.write_bytes(original)


class ApiAddressTest(EnvironmentCase):
    """The Airbyte address is read from the file that the deploy wrote beside the credentials, and never from the environment. It is checked before any
    secret file is read, because the credentials go to it."""

    def test_the_address_comes_from_the_file_and_an_environment_value_for_it_is_ignored(self) -> None:
        api = api_from_environment({**self.environment, "AIRBYTE_API_URL": "http://8.8.8.8:80"})
        self.assertEqual("10.42.0.1", api.host)

    def test_each_address_that_could_send_a_credential_elsewhere_is_refused_before_any_secret_file_is_read(self) -> None:
        for text in (
            "http://airbyte.example:8001",
            "http://8.8.8.8:8001",
            "http://u:p@10.42.0.1:8001",
            "http://10.42.0.1:8001/x",
            "http://[fd00::1]:8001",
            "https://10.42.0.1:8001",
            "",
        ):
            with self.subTest(text):
                Path(self.environment["AIRBYTE_API_URL_FILE"]).write_text(text + "\n")
                broken = {**self.environment, **{name: str(self.folder / "absent") for name in SECRET_FILES}}
                message = self.refused(broken)
                self.assertIn("AIRBYTE_API_URL_FILE", message)
                for hidden in (*SECRET_FILES, "8.8.8.8", "airbyte.example"):
                    self.assertNotIn(hidden, message)

    def test_a_missing_address_file_is_named_by_its_setting_and_a_secret_file_is_still_not_read(self) -> None:
        Path(self.environment["AIRBYTE_API_URL_FILE"]).unlink()
        message = self.refused({**self.environment, "AIRBYTE_CLIENT_ID_FILE": str(self.folder / "absent")})
        self.assertIn("AIRBYTE_API_URL_FILE", message)
        self.assertNotIn("AIRBYTE_CLIENT_ID_FILE", message)


class EndpointTest(EnvironmentCase):
    """The endpoints that the destination and the source must have are read from the files that the deploy wrote from the saved bridge record, so a route
    port other than the default is the one that is required. Each is plain HTTP to the API address's host and a port, and nothing else."""

    ENDPOINT_FILES = ("AIRBYTE_AISTOR_ENDPOINT_FILE", "AIRBYTE_PUBLISHER_ENDPOINT_FILE")

    def setUp(self) -> None:
        super().setUp()
        self.place("http://10.42.0.1:9000", "http://10.42.0.1:9100")

    def place(self, aistor: str, publisher: str) -> None:
        for name, value in zip(self.ENDPOINT_FILES, (aistor, publisher), strict=True):
            path = self.folder / name.lower()
            path.write_text(value + "\n")
            self.environment[name] = str(path)

    def endpoints(self) -> object:
        with mock.patch.dict("os.environ", self.environment, clear=True):
            return raw_copy.open_endpoints()

    def test_both_endpoints_come_from_the_deploys_files_and_a_saved_port_other_than_the_default_is_kept(self) -> None:
        self.assertEqual(raw_copy.Endpoints("http://10.42.0.1:9000", "http://10.42.0.1:9100"), self.endpoints())
        self.place("http://10.42.0.1:19000", "http://10.42.0.1:29100")
        self.assertEqual(raw_copy.Endpoints("http://10.42.0.1:19000", "http://10.42.0.1:29100"), self.endpoints())

    def test_the_deploy_writes_both_files_from_the_saved_bridge_record(self) -> None:
        tasks = (ROOT / "ansible" / "roles" / "airbyte" / "tasks" / "record_client_files.yml").read_text()
        self.assertIn('{name: aistor_endpoint, value: "http://{{ airbyte_bridge_address }}:{{ airbyte_aistor_port }}"}', tasks)
        self.assertIn('{name: publisher_endpoint, value: "http://{{ airbyte_bridge_address }}:{{ airbyte_publisher_proxy_port }}"}', tasks)
        bridge = (ROOT / "ansible" / "roles" / "airbyte" / "tasks" / "saved_bridge.yml").read_text()
        for name in ("airbyte_aistor_port", "airbyte_publisher_proxy_port"):
            self.assertIn(f'{name}: "{{{{ record.split()', bridge, "the ports are the saved record's")

    def test_an_endpoint_that_is_missing_blank_or_of_another_form_or_host_is_refused_and_named_without_its_value(self) -> None:
        for name in self.ENDPOINT_FILES:
            for label, text in (
                ("blank", ""),
                ("a public address", "http://8.8.8.8:9000"),
                ("a host name", "http://aistor.example:9000"),
                ("no port", "http://10.42.0.1"),
                ("a path", "http://10.42.0.1:9000/"),
                ("TLS", "https://10.42.0.1:9000"),
                ("port 0", "http://10.42.0.1:0"),
                ("a port above 65535", "http://10.42.0.1:70000"),
                ("another host than Airbyte's address", "http://10.42.9.1:9000"),
                ("a second line", "http://10.42.0.1:9000\nhttp://10.42.0.1:9001"),
            ):
                with self.subTest(name=name, label=label):
                    original = Path(self.environment[name]).read_text()
                    Path(self.environment[name]).write_text(text + "\n")
                    try:
                        with mock.patch.dict("os.environ", self.environment, clear=True), self.assertRaises(SettingsError) as caught:
                            raw_copy.open_endpoints()
                    finally:
                        Path(self.environment[name]).write_text(original)
                    self.assertIn(name, str(caught.exception))
                    for hidden in ("8.8.8.8", "aistor.example", "10.42.9.1", str(self.folder)):
                        self.assertNotIn(hidden, str(caught.exception))
            with self.subTest(name=name, label="missing setting"):
                missing = {key: value for key, value in self.environment.items() if key != name}
                with mock.patch.dict("os.environ", missing, clear=True), self.assertRaises(SettingsError) as caught:
                    raw_copy.open_endpoints()
                self.assertIn(name, str(caught.exception))


if __name__ == "__main__":
    unittest.main()

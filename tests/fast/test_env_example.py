"""``.env.example`` is the exact key list of ``.env``: the same keys in the same order, one ``KEY=value`` line each, no comment and no blank line, and each
value a placeholder that the project's validator accepts.

Failure modes listed before the change:

- A key of ``.env`` is missing from the example, is there only as a comment, or stands in another order, so a copy of the example is not the owner's file.
- A comment or a blank line is left in the example, so the two files differ beyond their values.
- A placeholder is one that the validator refuses, so a copy that only fills in the values fails for a reason that the example itself caused.
- A setting that only the process environment or the host's ``host.env`` reads (``STACK_*``, ``COMPOSE_PROJECT_NAME``, ``VITALDB_DATA_CACHE``) is listed in
  the example, which ``.env`` does not hold.
"""

from __future__ import annotations

import re
import unittest

from scripts.project_config import OPTIONAL_PATTERNS, PATTERNS, ROOT, load_configuration

EXAMPLE = ROOT / ".env.example"
KEYS = (
    "AWS_REGION",
    "AWS_PROFILE",
    "AWS_ACCOUNT_ID",
    "PROJECT_NAME",
    "ENVIRONMENT",
    "TAILSCALE_CLIENT_ID",
    "TAILSCALE_AUDIENCE",
    "EVIDENCE_VERIFIER_KEY",
    "S3_BUCKET",
    "IMAGE_REPOSITORY",
    "EXTERNAL_SECRETS_SOURCE",
)
LINE = re.compile(r"([A-Z][A-Z0-9_]*)=(\S+)")


class ExampleFile(unittest.TestCase):
    def lines(self) -> list[str]:
        text = EXAMPLE.read_text()
        self.assertTrue(text.endswith("\n") and not text.endswith("\n\n"), "the file ends with one line break")
        return text.removesuffix("\n").split("\n")

    def test_the_keys_are_the_keys_of_env_in_its_order(self) -> None:
        keys = [line.partition("=")[0] for line in self.lines()]
        self.assertEqual(list(KEYS), keys)

    def test_every_line_is_one_key_and_its_value_with_no_comment_or_blank_line(self) -> None:
        for number, line in enumerate(self.lines(), 1):
            with self.subTest(line=number):
                self.assertIsNotNone(LINE.fullmatch(line), "a line of the form KEY=value, with no comment mark, blank or space")

    def test_each_value_is_a_placeholder_that_the_validator_accepts(self) -> None:
        self.assertEqual(set(KEYS), set(PATTERNS) | set(OPTIONAL_PATTERNS), "the validator reads exactly these keys")
        for line in self.lines():
            key, _, value = line.partition("=")
            with self.subTest(key=key):
                pattern = PATTERNS.get(key) or OPTIONAL_PATTERNS.get(key)
                self.assertIsNotNone(pattern, "a key that the validator reads")
                self.assertIsNotNone(pattern and pattern.fullmatch(value), "a placeholder that the validator accepts")

    def test_every_value_that_names_an_owner_resource_is_marked_as_a_placeholder(self) -> None:
        # A real value passes the validator too, so each value that names one of the owner's own resources must carry a placeholder mark: "example" or
        # "your", or all zeros for AWS_ACCOUNT_ID alone. ENVIRONMENT, EXTERNAL_SECRETS_SOURCE and AWS_REGION hold a choice, not the owner's resource.
        choices = {"ENVIRONMENT", "EXTERNAL_SECRETS_SOURCE", "AWS_REGION"}
        for line in self.lines():
            key, _, value = line.partition("=")
            if key in choices:
                continue
            with self.subTest(key=key):
                self.assertTrue("example" in value or "your" in value or (key == "AWS_ACCOUNT_ID" and set(value) == {"0"}), "a value marked as a placeholder")

    def test_a_copy_of_the_example_loads_with_every_key(self) -> None:
        self.assertEqual(set(KEYS), set(load_configuration(EXAMPLE)))


if __name__ == "__main__":
    unittest.main()

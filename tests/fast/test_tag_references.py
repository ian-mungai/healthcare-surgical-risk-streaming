"""A reference listing counts only when each reference, of any kind, names itself by text and points at a commit hash (rule R4: exact JSON types).

Failure modes covered here:
- A tag whose hash is null, a number or text that is not a commit hash is turned into text ("None", "1") and later compared as if it were a commit.
- A tag with no name or no hash raises ``KeyError``, which the callers that catch ``NessieError`` do not catch.
- Two references of the kind with the same name: the later one silently replaces the earlier one.
"""

from __future__ import annotations

import unittest
from typing import Any
from unittest import mock

from scripts.stack import tags
from scripts.stack.nessie import NessieError

GOOD = "a" * 64


def listed(*items: dict[str, Any]) -> dict[str, str]:
    with mock.patch.object(tags, "paged", return_value=list(items)):
        return tags.list_tags(mock.Mock())


class TagReferences(unittest.TestCase):
    def test_a_tag_with_its_name_and_a_commit_hash_is_listed(self) -> None:
        self.assertEqual({"run-a": GOOD}, listed({"type": "TAG", "name": "run-a", "hash": GOOD}, {"type": "BRANCH", "name": "main", "hash": "b" * 64}))

    def test_a_reference_whose_name_or_hash_is_missing_or_of_another_form_is_a_nessie_error(self) -> None:
        cases: list[dict[str, Any]] = [
            {"type": "BRANCH", "name": "main", "hash": None},
            {"type": "TAG", "name": "run-a", "hash": None},
            {"type": "TAG", "name": "run-a", "hash": 1},
            {"type": "TAG", "name": "run-a", "hash": "not-a-hash"},
            {"type": "TAG", "name": "run-a"},
            {"type": "TAG", "hash": GOOD},
            {"type": "TAG", "name": 7, "hash": GOOD},
            {"type": "TAG", "name": "", "hash": GOOD},
        ]
        for item in cases:
            with self.subTest(item=item), self.assertRaises(NessieError):
                listed(item)

    def test_two_tags_with_one_name_are_a_nessie_error(self) -> None:
        with self.assertRaises(NessieError):
            listed({"type": "TAG", "name": "run-a", "hash": GOOD}, {"type": "TAG", "name": "run-a", "hash": "b" * 64})


if __name__ == "__main__":
    unittest.main()

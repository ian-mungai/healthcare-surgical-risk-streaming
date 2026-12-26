"""Class of round 5: a reply that a launch reads for evidence counts only whole: a complete final line, one strict JSON document, no key twice and no
number that JSON lacks. Each case is offline and every value is synthetic."""

from __future__ import annotations

import unittest
from subprocess import CompletedProcess

from scripts.stack import spark_slot
from tests.fast import run_registry

OWNER = "0123456789abcdef0123456789abcdef"
LABEL = run_registry.COMPOSE_LABEL


class Replies(unittest.TestCase):
    """Class of round 5: a reply read for evidence counts only whole: a complete final line, strict JSON, no repeated key and no number that JSON lacks."""

    OWNER_ROW = f"{'1' * 64}|running|{OWNER}\n"

    def listing(self, out: str) -> spark_slot.SlotContainer | None:
        return spark_slot.slot_container(lambda *_: CompletedProcess([], 0, out, ""))

    def test_a_slot_listing_cut_inside_its_owner_label_is_no_answer(self) -> None:
        self.assertEqual(spark_slot.SlotContainer("1" * 64, "running", OWNER), self.listing(self.OWNER_ROW))
        for cut in (self.OWNER_ROW[:-1], self.OWNER_ROW[:-3], f"{'1' * 64}|running|", f"{'1' * 64}|running"):
            with self.subTest(cut=cut), self.assertRaises(spark_slot.SlotError):
                self.listing(cut)
        self.assertIsNone(self.listing(""))

    def test_the_owner_proof_of_a_registered_resource_takes_a_whole_reply_only(self) -> None:
        entry = run_registry.Entry(1, "volume", "synthetic_volume", f"{LABEL}=synthetic")
        whole = '{"Name":"synthetic_volume","Labels":{"com.docker.compose.project":"synthetic"}}\n'
        self.assertTrue(run_registry.owner_shown(entry, 0, whole, ""))
        for case, reply in {
            "a key twice": '{"Name":"synthetic_volume","Labels":{"com.docker.compose.project":"x","com.docker.compose.project":"synthetic"}}\n',
            "not a number": '{"Name":"synthetic_volume","Labels":{"com.docker.compose.project":"synthetic"},"n":NaN}\n',
            "no line break": whole.rstrip("\n"),
            "two lines": whole + whole,
            "the label with no name": '{"com.docker.compose.project":"synthetic"}\n',
        }.items():
            with self.subTest(case=case):
                self.assertFalse(run_registry.owner_shown(entry, 0, reply, ""))


if __name__ == "__main__":
    unittest.main()

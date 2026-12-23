"""No workload in the environment's variable file is granted more than the design declares for it: its prefixes and its modes. None reads the publisher.

Terraform builds each workload's role from ``workloads`` in ``infra/environments/dev.tfvars``, and its tests check how a role is built from an entry, not
which entries the file holds. So a widened entry, such as a write mode for a reader, would reach the plan unnoticed. ``DECLARED`` is the design's least
privilege for each workload. The file is read by a small reader of the one form it uses, which refuses any other form, so a grant written another way fails
too. The planted cases widen one grant at a time.
"""

from __future__ import annotations

import json
import re
import unittest
from pathlib import Path
from typing import Any

from scripts.infra.host import PROJECT_WORKLOAD_GIDS

TFVARS = Path(__file__).resolve().parents[2] / "infra" / "environments" / "dev.tfvars"
# The design's grants (Airbyte has none: its connectors take AIStor's own key and read the publisher with none); the checksum check reads the copy and
# writes the manifests; each Spark layer workload
# reads what its layer is built from and writes its own layer's folder of the warehouse (Bronze also reads the copy, the manifests and the loaded tables,
# which it checks and cannot change; Silver reads the loaded tables and Bronze; Gold reads Silver and Bronze); the records identity, which only the record job
# runs as, reads and puts the read copies under records_input and writes the loaded tables, with no delete in either; the streaming job writes its own two
# folders; the maintenance job reads the whole warehouse for its tag checks and writes the files
# of every layer and of the catalog proof's namespace, never raw_records, and deletes nothing; Trino reads the tables; the replay reads the copy and the
# manifests; the orchestrator's record load reads the copy and the manifests and makes, reads and deletes the versions of its own read copies under
# records_input.
DECLARED: dict[str, dict[str, Any]] = {
    "ingestion_check": {"access": {"landing": {"read"}, "manifests": {"read", "write"}}},
    "records": {"access": {"records_input": {"read", "write"}, "warehouse/raw_records": {"read", "write"}}},
    "bronze": {
        "access": {
            "landing": {"read"},
            "manifests": {"read"},
            "warehouse/raw_records": {"read"},
            "warehouse/bronze": {"read", "write", "delete"},
        },
    },
    "silver": {
        "access": {"warehouse/raw_records": {"read"}, "warehouse/bronze": {"read"}, "warehouse/silver": {"read", "write", "delete"}},
    },
    "gold": {
        "access": {"warehouse/bronze": {"read"}, "warehouse/silver": {"read"}, "warehouse/gold": {"read", "write", "delete"}},
    },
    "stream": {"access": {"warehouse/feature": {"read", "write", "delete"}, "warehouse/stream": {"read", "write", "delete"}}},
    "maintenance": {
        "access": {
            "warehouse": {"read"},
            "warehouse/bronze": {"write"},
            "warehouse/silver": {"write"},
            "warehouse/gold": {"write"},
            "warehouse/feature": {"write"},
            "warehouse/stream": {"write"},
            "warehouse/catalog_proof": {"write"},
        },
    },
    "trino": {"access": {"warehouse": {"read"}}},
    "replay": {"access": {"landing": {"read"}, "manifests": {"read"}}},
    "orchestrator": {"access": {"landing": {"read"}, "manifests": {"read"}, "records_input": {"read", "write", "delete"}}},
}
TOKEN = re.compile(r'\s*(?:(?P<name>[a-z_][a-z0-9_]*)|(?P<text>"[^"\\\n]*")|(?P<mark>[{}\[\]=,]))')


# Every declared workload as an entry of ``workloads``, in the file's own form: the text that the planted cases widen, now that the real file grants none.
WORKLOADS = """workloads = {
  ingestion_check = {
    access = { landing = ["read"], manifests = ["read", "write"] }
  }
  records = {
    access = {
      records_input           = ["read", "write"]
      "warehouse/raw_records" = ["read", "write"]
    }
  }
  bronze = {
    access = {
      landing                 = ["read"]
      manifests               = ["read"]
      "warehouse/raw_records" = ["read"]
      "warehouse/bronze"      = ["read", "write", "delete"]
    }
  }
  silver = {
    access = {
      "warehouse/raw_records" = ["read"]
      "warehouse/bronze"      = ["read"]
      "warehouse/silver"      = ["read", "write", "delete"]
    }
  }
  gold = {
    access = {
      "warehouse/bronze" = ["read"]
      "warehouse/silver" = ["read"]
      "warehouse/gold"   = ["read", "write", "delete"]
    }
  }
  stream = {
    access = {
      "warehouse/feature" = ["read", "write", "delete"]
      "warehouse/stream"  = ["read", "write", "delete"]
    }
  }
  maintenance = {
    access = {
      warehouse                 = ["read"]
      "warehouse/bronze"        = ["write"]
      "warehouse/silver"        = ["write"]
      "warehouse/gold"          = ["write"]
      "warehouse/feature"       = ["write"]
      "warehouse/stream"        = ["write"]
      "warehouse/catalog_proof" = ["write"]
    }
  }
  trino = {
    access = { warehouse = ["read"] }
  }
  replay = {
    access = { landing = ["read"], manifests = ["read"] }
  }
  orchestrator = {
    access = { landing = ["read"], manifests = ["read"], records_input = ["read", "write", "delete"] }
  }
}
"""


def planted_file() -> str:
    """The real variable file with each declared workload in its empty ``workloads``."""
    text = TFVARS.read_text()
    if text.count("workloads = {}\n") != 1:
        raise AssertionError("the variable file does not hold one empty workloads mapping")
    return text.replace("workloads = {}\n", WORKLOADS)


class FormError(ValueError):
    """The text is not the one form of the variable file that the reader knows."""


def tokens(text: str) -> list[str]:
    found, position = [], 0
    text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
    while position < len(text.rstrip()):
        match = TOKEN.match(text, position)
        if match is None:
            raise FormError(f"unknown text at character {position}")
        found.append(match.group(match.lastgroup or ""))
        position = match.end()
    return found


def value(items: list[str]) -> Any:
    head = items.pop(0)
    if head == "{":
        document: dict[str, Any] = {}
        while items[0] != "}":
            name, equals = items.pop(0), items.pop(0)
            if name.startswith('"') and re.fullmatch(r'"[a-z_]+(/[a-z_]+)?"', name):
                name = name.strip('"')
            if equals != "=" or not re.fullmatch(r"[a-z_][a-z0-9_/]*", name) or name in document:
                raise FormError(f"not one name = value at {name}")
            document[name] = value(items)
            if items[0] == ",":
                items.pop(0)
        items.pop(0)
        return document
    if head == "[":
        listed = []
        while items[0] != "]":
            entry = items.pop(0)
            if not entry.startswith('"'):
                raise FormError("a list holds text only")
            listed.append(entry.strip('"'))
            if items[0] == ",":
                items.pop(0)
        items.pop(0)
        return listed
    if head in ("true", "false"):
        return head == "true"
    if head.startswith('"'):
        return head.strip('"')
    raise FormError(f"unknown value {head}")


def read_workloads(text: str) -> dict[str, Any]:
    """The ``workloads`` setting of a variable file whose every line is one ``name = value`` of the known form, read to its end."""
    items = ["{", *tokens(text), "}"]
    settings = value(items)
    if items:
        raise FormError("text after the last setting")
    document = settings.get("workloads")
    if not isinstance(document, dict):
        raise FormError("the file sets no workloads mapping")
    return document


def excess(workloads: dict[str, Any]) -> list[str]:
    """Each grant of the file beyond the declared one, as ``workload: what``."""
    found = []
    for name, entry in sorted(workloads.items()):
        declared = DECLARED.get(name)
        if declared is None:
            found.append(f"{name}: a workload the design does not declare")
            continue
        unknown = set(entry) - {"access"}
        if unknown:
            found.append(f"{name}: unknown fields {sorted(unknown)}")
        for prefix, modes in sorted((entry.get("access") or {}).items()):
            wider = set(modes) - declared["access"].get(prefix, set())
            if wider:
                found.append(f"{name}: {prefix} {sorted(wider)} beyond the declared {sorted(declared['access'].get(prefix, set()))}")
    return found


class RealFileTest(unittest.TestCase):
    def test_the_file_holds_no_workload_with_an_aws_role_and_no_grant_beyond_the_design(self) -> None:
        """The ten workloads take AIStor keys (``compose/workload_grants.json``), and Airbyte writes with the static key of its own AIStor account."""
        workloads = read_workloads(TFVARS.read_text())
        self.assertEqual({}, workloads)
        self.assertEqual([], excess(workloads))

    def test_no_workload_is_granted_more_than_the_design_declares(self) -> None:
        """The control of the planted cases: every declared workload in the file's own form is within the design."""
        workloads = read_workloads(planted_file())
        self.assertEqual(sorted(DECLARED), sorted(workloads))
        self.assertEqual([], excess(workloads))

    def test_the_ten_moved_workloads_are_the_whole_difference_with_the_workloads_of_the_design(self) -> None:
        """The owner's apply destroys exactly the roles of these ten, and Airbyte's, and leaves the host and its other resources as they are."""
        moved = sorted(set(DECLARED) - set(read_workloads(TFVARS.read_text())))
        self.assertEqual(
            sorted(("ingestion_check", "records", "bronze", "silver", "gold", "stream", "maintenance", "trino", "replay", "orchestrator")),
            moved,
        )

    def test_airbyte_has_no_aws_workload_and_no_workload_reads_the_publishers_bucket(self) -> None:
        text = TFVARS.read_text()
        self.assertNotIn("airbyte", read_workloads(text))
        self.assertNotIn("publisher_read", text)
        self.assertNotIn("physionet", text)


class HostFolderTest(unittest.TestCase):
    def test_every_workload_with_a_credential_folder_has_its_own_fixed_group_so_the_host_makes_it(self) -> None:
        """The host makes ``/run/workload_access/<name>/`` for each workload of the grants file, with the workload's own group. Airbyte takes no such folder."""
        grants = json.loads((TFVARS.parents[2] / "compose" / "workload_grants.json").read_text())["workloads"]
        self.assertEqual(sorted((*grants, *read_workloads(TFVARS.read_text()))), sorted(PROJECT_WORKLOAD_GIDS))
        self.assertEqual(len(PROJECT_WORKLOAD_GIDS), len(set(PROJECT_WORKLOAD_GIDS.values())))


class PlantedGrantTest(unittest.TestCase):
    def planted(self, old: str, new: str) -> list[str]:
        text = planted_file()
        self.assertEqual(1, text.count(old))
        return excess(read_workloads(text.replace(old, new)))

    def test_a_wider_mode_another_prefix_the_publisher_or_another_workload_is_named(self) -> None:
        replay = 'replay = {\n    access = { landing = ["read"], manifests = ["read"] }\n  }'
        cases = {
            "a write mode for a reader": (replay, replay.replace('landing = ["read"]', 'landing = ["read", "write"]'), "replay: landing ['write']"),
            "another prefix": (replay, replay.replace('manifests = ["read"]', 'manifests = ["read"], warehouse = ["read"]'), "replay: warehouse ['read']"),
            "the publisher": (replay, replay.replace("}\n  }", "}\n    publisher_read = true\n  }"), "replay: unknown fields ['publisher_read']"),
            "another workload": (replay, replay + '\n  extra = {\n    access = { landing = ["read"] }\n  }', "extra: a workload the design"),
        }
        for label, (old, new, named) in cases.items():
            with self.subTest(label):
                found = self.planted(old, new)
                self.assertEqual(1, len(found), found)
                self.assertTrue(found[0].startswith(named), found)

    def test_a_wider_grant_of_the_orchestrator_is_named(self) -> None:
        block = 'orchestrator = {\n    access = { landing = ["read"], manifests = ["read"], records_input = ["read", "write", "delete"] }\n  }'
        cases = {
            "a write mode on landing": (block.replace('landing = ["read"]', 'landing = ["read", "write"]'), "orchestrator: landing ['write']"),
            "a delete mode on landing": (block.replace('landing = ["read"]', 'landing = ["read", "delete"]'), "orchestrator: landing ['delete']"),
            "a write mode on manifests": (block.replace('manifests = ["read"]', 'manifests = ["read", "write"]'), "orchestrator: manifests ['write']"),
            "the warehouse": (block.replace("records_input =", 'warehouse = ["read"], records_input ='), "orchestrator: warehouse ['read']"),
            "the publisher": (block.replace("}\n  }", "}\n    publisher_read = true\n  }"), "orchestrator: unknown fields ['publisher_read']"),
        }
        for label, (new, named) in cases.items():
            with self.subTest(label):
                found = self.planted(block, new)
                self.assertEqual(1, len(found), found)
                self.assertTrue(found[0].startswith(named), found)

    def test_a_layer_workload_that_reaches_another_layer_or_the_raw_prefixes_is_named(self) -> None:
        silver = '"warehouse/bronze"      = ["read"]\n      "warehouse/silver"      = ["read", "write", "delete"]'
        gold = '"warehouse/bronze" = ["read"]\n      "warehouse/silver" = ["read"]\n      "warehouse/gold"   = ["read", "write", "delete"]'
        bronze = '"warehouse/bronze"      = ["read", "write", "delete"]'
        cases = {
            "silver writes bronze": (
                silver,
                silver.replace('"warehouse/bronze"      = ["read"]', '"warehouse/bronze"      = ["read", "write"]'),
                "silver: warehouse/bronze ['write']",
            ),
            "silver deletes bronze": (
                silver,
                silver.replace('"warehouse/bronze"      = ["read"]', '"warehouse/bronze"      = ["read", "delete"]'),
                "silver: warehouse/bronze ['delete']",
            ),
            "gold reads landing": (gold, gold + '\n      landing = ["read"]', "gold: landing ['read']"),
            "gold reads manifests": (gold, gold + '\n      manifests = ["read"]', "gold: manifests ['read']"),
            "gold writes silver": (
                gold,
                gold.replace('"warehouse/silver" = ["read"]', '"warehouse/silver" = ["read", "write"]'),
                "gold: warehouse/silver ['write']",
            ),
            "bronze writes gold": (bronze, bronze + '\n      "warehouse/gold" = ["read", "write"]', "bronze: warehouse/gold ['read', 'write']"),
            "records deletes raw_records": (
                '"warehouse/raw_records" = ["read", "write"]',
                '"warehouse/raw_records" = ["read", "write", "delete"]',
                "records: warehouse/raw_records ['delete']",
            ),
            "records deletes the read copies": (
                'records_input           = ["read", "write"]',
                'records_input           = ["read", "write", "delete"]',
                "records: records_input ['delete']",
            ),
            "bronze reaches the read copies": (bronze, bronze + '\n      records_input = ["read"]', "bronze: records_input ['read']"),
            "bronze writes raw_records": (
                '"warehouse/raw_records" = ["read"]\n      ' + bronze,
                '"warehouse/raw_records" = ["read", "write"]\n      ' + bronze,
                "bronze: warehouse/raw_records ['write']",
            ),
            "silver writes raw_records": (
                '"warehouse/raw_records" = ["read"]\n      ' + silver,
                '"warehouse/raw_records" = ["read", "write"]\n      ' + silver,
                "silver: warehouse/raw_records ['write']",
            ),
            "maintenance deletes": (
                '"warehouse/silver"        = ["write"]',
                '"warehouse/silver"        = ["write", "delete"]',
                "maintenance: warehouse/silver ['delete']",
            ),
            "maintenance writes the whole warehouse": (
                'warehouse                 = ["read"]',
                'warehouse                 = ["read", "write"]',
                "maintenance: warehouse ['write']",
            ),
            "trino writes": (
                'trino = {\n    access = { warehouse = ["read"] }',
                'trino = {\n    access = { warehouse = ["read", "write"] }',
                "trino: warehouse ['write']",
            ),
        }
        for label, (old, new, named) in cases.items():
            with self.subTest(label):
                found = self.planted(old, new)
                self.assertEqual(1, len(found), found)
                self.assertTrue(found[0].startswith(named), found)

    def test_airbyte_as_an_aws_workload_is_named_with_and_without_the_publisher_read(self) -> None:
        for more in ("", "\n    publisher_read = true", "\n    publisher_read = false"):
            with self.subTest(more=more):
                entry = f'workloads = {{\n  airbyte = {{\n    access = {{ landing = ["write"] }}{more}\n  }}\n}}\n'
                self.assertEqual(
                    ["airbyte: a workload the design does not declare"], excess(read_workloads(TFVARS.read_text().replace("workloads = {}\n", entry)))
                )

    def test_a_moved_workload_that_comes_back_into_the_file_is_not_the_empty_set(self) -> None:
        entry = 'workloads = {\n  replay = {\n    access = { landing = ["read"], manifests = ["read"] }\n  }\n}\n'
        self.assertEqual(["replay"], sorted(read_workloads(TFVARS.read_text().replace("workloads = {}\n", entry))))

    def test_a_grant_written_in_another_form_is_refused(self) -> None:
        for old, new in (('landing = ["read"], manifests', "landing = local.read, manifests"), ('manifests = ["read"] }\n  }', 'manifests = ["read"] }\n  }}')):
            with self.subTest(new=new), self.assertRaises((FormError, IndexError)):
                text = planted_file()
                self.assertIn(old, text)
                read_workloads(text.replace(old, new, 1))


if __name__ == "__main__":
    unittest.main()
